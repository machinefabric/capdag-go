package bifaci

// The switch, the host and discovery, replayed against the proved model's
// scripts of what a host announces, of one cartridge at its host, and of where
// an installed cartridge stands (formal/CapDAG/Bifaci/Announce.lean, Hosted.lean,
// Registry/Standing.lean). See conformance_test.go.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
	lungo "github.com/machinefabric/lungo-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wiredSwitch is a switch with one host joined whose connection is a buffer: a
// test plays the host, frame by frame, and no clock runs.
type wiredSwitch struct {
	sw   *RelaySwitch
	sent *bytes.Buffer
	// asked is the last question put through each cartridge.
	asked map[string]*Frame
}

func newWiredSwitch() *wiredSwitch {
	never := hostClock{askNext: time.Hour, silence: time.Hour}
	w := &wiredSwitch{sw: emptySwitch(HostPolicy{Network: NetworkPolicyFull}, never), sent: &bytes.Buffer{}, asked: make(map[string]*Frame)}
	w.sw.masters = []*MasterConnection{{id: "host", socketWriter: newMasterWriter(NewFrameWriter(w.sent)), limits: DefaultLimits(), host: newHostState()}}
	return w
}

// newlyAsked is the cartridges asked since it was last called.
func (w *wiredSwitch) newlyAsked(t *testing.T) []string {
	t.Helper()
	var asked []string
	reader := NewFrameReader(w.sent)
	for {
		frame, err := reader.ReadFrame()
		if err == io.EOF {
			return asked
		}
		require.NoError(t, err)
		if frame.FrameType == FrameTypeReq {
			target, named, err := takeTargetCartridge(frame)
			require.NoError(t, err)
			require.True(t, named)
			w.asked[target.Id] = frame
			asked = append(asked, target.Id)
		}
	}
}

func (w *wiredSwitch) hears(frame *Frame) error {
	_, err := w.sw.handleMasterFrame(0, frame)
	return err
}

// announces has the host announce cartridges of these ids as attached, beside
// one it refuses.
func (w *wiredSwitch) announces(t *testing.T, ids []string) {
	t.Helper()
	rows := []InstalledCartridgeRecord{{
		Id: "refused", Channel: "release", Version: "1.0.0", Sha256: "00",
		AttachmentError: attachmentErrorNow(CartridgeAttachmentErrorKindDisabled, "the operator disabled it"),
	}}
	for _, id := range ids {
		stats := NotRunning()
		rows = append(rows, InstalledCartridgeRecord{
			Id: id, Channel: "release", Version: "1.0.0", Sha256: "00",
			CapGroups: capGroupsFromUrns(t, []string{ownCap(id)}), RuntimeStats: &stats,
		})
	}
	payload, err := json.Marshal(RelayNotifyCapabilitiesPayload{Discovered: true, InstalledCartridges: rows})
	require.NoError(t, err)
	limits := DefaultLimits()
	require.NoError(t, w.hears(NewRelayNotify(payload, limits.MaxFrame, limits.MaxChunk, limits.MaxReorderBuffer, limits.InitialCredit)))
}

// answers has the host answer the last question put through a cartridge: with
// the echo, or with an ERR of a code.
func (w *wiredSwitch) answers(t *testing.T, id, code string) {
	t.Helper()
	question, asked := w.asked[id]
	if !asked {
		return
	}
	var frames []*Frame
	if code == hostEchoes {
		chunk := identityProbeFrames(question.Id, *question.RoutingId)[2]
		frames = []*Frame{chunk, NewEnd(question.Id, nil)}
	} else {
		// A peer may send an ERR that names no code; NewErr makes none.
		err := NewErr(question.Id, "ANY", AttributionClassEnvironment, "why", nil)
		err.Meta["code"] = code
		frames = []*Frame{err}
	}
	for _, frame := range frames {
		frame.RoutingId = question.RoutingId
		require.NoError(t, w.hears(frame))
	}
}

func (w *wiredSwitch) routes() []string {
	routes := []string{}
	for _, entry := range w.sw.capTable {
		routes = append(routes, entry.Cartridge.Id)
	}
	return routes
}

// TEST25153: the switch asks a host, believes it, and routes to it as the model
// does, at every step of every script: announcements, one that cannot be read,
// answers of each kind, and time passing.
func Test25153_the_switch_follows_the_model_of_what_a_host_announces(t *testing.T) {
	type row struct {
		Kind   string `json:"kind"`
		Code   string `json:"code"`
		Proves bool   `json:"proves"`
		Ops    []struct {
			Op        string   `json:"op"`
			Attached  []string `json:"attached"`
			Cartridge string   `json:"cartridge"`
			Answered  bool     `json:"answered"`
		} `json:"ops"`
		Steps []struct {
			Ask    *string  `json:"ask"`
			Ready  bool     `json:"ready"`
			Silent bool     `json:"silent"`
			Timed  bool     `json:"timed"`
			Routes []string `json:"routes"`
		} `json:"steps"`
	}
	rows := bifaciRows[row](t, "announce")
	var wrong []string
	scripts := 0
	for n, r := range rows {
		w := newWiredSwitch()
		master := w.sw.masters[0]
		if r.Kind == "proves" {
			w.announces(t, []string{"a"})
			w.newlyAsked(t)
			w.answers(t, "a", r.Code)
			if master.ready() != r.Proves {
				wrong = append(wrong, fmt.Sprintf("an ERR '%s' proves its host: %v, and the model says %v", r.Code, master.ready(), r.Proves))
			}
			w.sw.forgetHostLocked(0)
			continue
		}
		scripts++
		for i, op := range r.Ops {
			switch op.Op {
			case "announce":
				w.announces(t, op.Attached)
			case "malformed":
				limits := DefaultLimits()
				require.Error(t, w.hears(NewRelayNotify([]byte(`{"discovered":true}`), limits.MaxFrame, limits.MaxChunk, limits.MaxReorderBuffer, limits.InitialCredit)))
			case "answer":
				// Both answers the model counts, and two it does not.
				code := []string{"PROTOCOL_VIOLATION", "CARTRIDGE_RETIRED"}[(n+i)%2]
				if op.Answered {
					code = []string{hostEchoes, "CARTRIDGE_UNAVAILABLE"}[(n+i)%2]
				}
				w.answers(t, op.Cartridge, code)
			case "tick":
				// Time passes for a host as long as its clock runs.
				if master.host.tick != nil {
					master.host.tick.Stop()
					master.host.tick = nil
					w.sw.hostTickLocked(0)
				}
			default:
				t.Fatalf("the script has an operation '%s'", op.Op)
			}
			expected, asked := r.Steps[i], w.newlyAsked(t)
			var ask []string
			if expected.Ask != nil {
				ask = []string{*expected.Ask}
			}
			silent := decided(model.HostSilent(master.host.view))
			timed := master.host.tick != nil
			if !reflect.DeepEqual(asked, ask) || master.ready() != expected.Ready || silent != expected.Silent || timed != expected.Timed || !reflect.DeepEqual(w.routes(), expected.Routes) {
				wrong = append(wrong, fmt.Sprintf("script %d, step %d (%s): asked %v, ready %v, silent %v, timed %v, routes %v; the model: %v, %v, %v, %v, %v",
					n, i, op.Op, asked, master.ready(), silent, timed, w.routes(), ask, expected.Ready, expected.Silent, expected.Timed, expected.Routes))
				break
			}
			if (master.waitingReason() == "") != expected.Ready {
				wrong = append(wrong, fmt.Sprintf("script %d, step %d: a host is either ready or says why not: '%s'", n, i, master.waitingReason()))
				break
			}
		}
		w.sw.forgetHostLocked(0)
		if live := len(w.sw.requests.KeysWhere(func(*RequestState) bool { return true })); live != 0 {
			wrong = append(wrong, fmt.Sprintf("script %d leaves %d questions in the request table", n, live))
		}
	}
	require.NotZero(t, scripts)
	conclude(t, "announcement", len(rows), wrong)
}

// hostedScript plays a cartridge at a real host: its calls and what comes of
// them by the host's own frames, its standing by rosters.
type hostedScript struct {
	host *CartridgeHost
	spec RegisteredDirSpec
	out  *relayOutbound
	// starts are the starts the host began.
	starts []*cartridgeStart
	// serving is the calls the cartridge was given and has not ended, kept
	// those that wait for its start.
	serving, kept []*Frame
}

// does one operation and says what the host was seen to do.
func (s *hostedScript) does(t *testing.T, op string, atOnce bool) string {
	t.Helper()
	c := s.host.cartridges[0]
	before, starts := c.process, len(s.starts)
	errsFor := func(calls []*Frame) bool {
		_, errs := lastAnnounced(t, s.out)
		if len(errs) != len(calls) {
			t.Errorf("%s: %d calls are told why, of %d", op, len(errs), len(calls))
			return false
		}
		told := make(map[string]bool)
		for _, err := range errs {
			told[err.Id.ToString()] = true
		}
		for _, call := range calls {
			if !told[call.Id.ToString()] {
				t.Errorf("%s: a call is not told why", op)
				return false
			}
		}
		return true
	}
	reqs := func(process *cartridgeProcess) []string {
		var ids []string
		for len(process.writerCh) > 0 {
			if frame := <-process.writerCh; frame.FrameType == FrameTypeReq {
				ids = append(ids, frame.Id.ToString())
			}
		}
		return ids
	}
	ids := func(calls []*Frame) []string {
		var ids []string
		for _, call := range calls {
			ids = append(ids, call.Id.ToString())
		}
		return ids
	}
	stopped := func() string {
		if before != nil && c.process == nil {
			if !errsFor(s.serving) {
				return "stop without telling its calls"
			}
			s.serving = nil
			return "stop"
		}
		if before != nil && c.drainingSince != nil && (op == "refuse" || op == "retire") {
			return "drain"
		}
		return "nothing"
	}
	switch op {
	case "call":
		call := callTo(t, s.host, 0, s.out)
		if c.start != nil && (starts == 0 || c.start != s.starts[starts-1]) {
			s.starts = append(s.starts, c.start)
		}
		switch {
		case len(s.starts) > starts:
			s.kept = append(s.kept, call)
			return "start"
		case c.starting() && len(s.out.ch) == 0:
			s.kept = append(s.kept, call)
			return "keep"
		case c.process != nil && reflect.DeepEqual(reqs(c.process), ids([]*Frame{call})):
			s.serving = append(s.serving, call)
			return "deliver"
		case errsFor([]*Frame{call}):
			return "refuse_call"
		}
		return "none of a call's"
	case "ended":
		call := s.serving[0]
		s.serving = s.serving[1:]
		endCall(s.host, 0, call, s.out)
		return stopped()
	case "started":
		process := &cartridgeProcess{limits: DefaultLimits(), poolStates: make(PoolStates), capGroups: s.spec.CapGroups}
		s.host.startEndedLocked(0, &startOutcome{start: c.start, process: process}, s.out)
		kept := s.kept
		s.kept = nil
		if c.process == process {
			if !reflect.DeepEqual(reqs(process), ids(kept)) {
				return "deliver the kept calls out of order"
			}
			s.serving = kept
			return "deliver_kept"
		}
		if errsFor(kept) {
			return "stop_and_refuse_kept"
		}
	case "kept_cancelled":
		call := s.kept[0]
		s.kept = s.kept[1:]
		cancel := NewCancelFrame(call.Id, CancelReason{})
		cancel.RoutingId = call.RoutingId
		if err := s.host.handleRelayFrame(cancel, s.out); err != nil {
			t.Error(err)
		}
		if errsFor([]*Frame{call}) {
			return "end_kept"
		}
	case "start_failed":
		s.host.startEndedLocked(0, &startOutcome{start: c.start, refused: &Refusal{Kind: CartridgeAttachmentErrorKindHandshakeFailed, Message: "no greeting"}}, s.out)
		kept := s.kept
		s.kept = nil
		if errsFor(kept) {
			return "refuse_kept"
		}
	case "died":
		s.host.handleCartridgeDeath(0, c.generation, streamEnd{kind: streamClosed}, s.out)
		if c.process == nil && errsFor(s.serving) {
			s.serving = nil
			return "nothing"
		}
	case "attach":
		s.host.syncRoster(Roster{Attached: []RegisteredDirSpec{s.spec}}, s.out)
		return stopped()
	case "refuse":
		kind := CartridgeAttachmentErrorKindNotListed
		if atOnce {
			kind = CartridgeAttachmentErrorKindDisabled
		}
		s.host.syncRoster(Roster{Refused: []RefusedCartridge{refusedAs(s.spec, kind)}}, s.out)
		return stopped()
	case "retire":
		s.host.syncRoster(Roster{}, s.out)
		return stopped()
	case "again":
		s.host.tryAgain(nil, s.out)
		if c.start != nil && (starts == 0 || c.start != s.starts[starts-1]) {
			s.starts = append(s.starts, c.start)
			return "start"
		}
		return stopped()
	case "expired":
		s.host.expireDrainsLocked(time.Now().Add(retireDrainTimeout), s.out)
		return stopped()
	default:
		t.Fatalf("the script has an operation '%s'", op)
	}
	return "none of " + op + "'s"
}

// TEST25154: the host starts a cartridge, keeps and delivers its calls, lets it
// finish and stops it as the model does, at every step of every script.
func Test25154_the_host_follows_the_model_of_a_cartridge(t *testing.T) {
	type row struct {
		Attached bool `json:"attached"`
		Ops      []struct {
			Op     string `json:"op"`
			AtOnce bool   `json:"at_once"`
		} `json:"ops"`
		Steps []struct {
			Act     string `json:"act"`
			Place   string `json:"place"`
			InUse   bool   `json:"in_use"`
			Process string `json:"process"`
			Serving uint64 `json:"serving"`
			Kept    int    `json:"kept"`
		} `json:"steps"`
	}
	rows := bifaciRows[row](t, "hosted")
	groups := capGroupsFromUrns(t, []string{rosteredCap})
	over := make(chan struct{})
	defer close(over)
	var wrong []string
	for n, r := range rows {
		s := &hostedScript{
			host: newTestHost(),
			spec: RegisteredDirSpec{EntryPoint: "/cartridge/bin", VersionDir: "/cartridge", Id: "cartridge", Channel: CartridgeChannelRelease, Version: "1.0.0", Sha256: "aa", CapGroups: groups},
			out:  &relayOutbound{ch: make(chan *Frame, 256)},
		}
		s.host.startCartridge = func(startSpec, *cartridgeStart) startOutcome { <-over; return startOutcome{} }
		close(s.host.ended)
		s.host.TakeRoster(Roster{Attached: []RegisteredDirSpec{s.spec}})
		if !r.Attached {
			s.host.TakeRoster(Roster{Refused: []RefusedCartridge{refusedAs(s.spec, CartridgeAttachmentErrorKindNotListed)}})
		}
		for i, op := range r.Ops {
			act := s.does(t, op.Op, op.AtOnce)
			expected, c := r.Steps[i], s.host.cartridges[0]
			place, process := "refused", "stopped"
			if c.attached() {
				place = "attached"
			} else if c.retired() {
				place = "retired"
			}
			if c.running() {
				process = "running"
			} else if c.starting() {
				process = "starting"
			}
			kept := 0
			for _, frame := range c.kept {
				if frame.FrameType == FrameTypeReq {
					kept++
				}
			}
			inUse := false
			for _, record := range s.host.Announcement().InstalledCartridges {
				inUse = inUse || record.AttachmentError == nil
			}
			if act != expected.Act || place != expected.Place || inUse != expected.InUse || process != expected.Process || count(c.hosted.Serving) != expected.Serving || kept != expected.Kept ||
				uint64(len(s.serving)) != expected.Serving || (c.process != nil) != (process == "running") || len(s.host.cartridges) != 1 {
				wrong = append(wrong, fmt.Sprintf("script %d %v, step %d (%s): %s, %s, in use %t, %s, serving %s, keeping %d; the model: %+v",
					n, r.Ops, i, op.Op, act, place, inUse, process, c.hosted.Serving, kept, expected))
				break
			}
			drainFrames(s.out)
		}
	}
	conclude(t, "cartridge", len(rows), wrong)
}

// statedPolicy says of every cartridge what a row of the model's table says.
type statedPolicy struct {
	copied, quarantined, disabled bool
	listing                       Listing
}

func said(refuses bool, why string) *string {
	if !refuses {
		return nil
	}
	return &why
}

func (p statedPolicy) CopyOfOwn(*FoundCartridge) *string { return said(p.copied, "a copy") }
func (p statedPolicy) Quarantined(*FoundCartridge, string) *string {
	return said(p.quarantined, "quarantined")
}
func (p statedPolicy) Disabled(*FoundCartridge) *string { return said(p.disabled, "disabled") }
func (p statedPolicy) Listing(*FoundCartridge) Listing  { return p.listing }

// TEST25155: discovery decides where an installed cartridge stands as the model
// does, for everything a host can know of it; what a registry's answer says of
// a version, and which artifacts are twins, are the model's too.
func Test25155_discovery_follows_the_model_of_where_a_cartridge_stands(t *testing.T) {
	type row struct {
		Kind        string   `json:"kind"`
		Copy        bool     `json:"copy"`
		Faulty      bool     `json:"faulty"`
		Quarantined bool     `json:"quarantined"`
		Disabled    bool     `json:"disabled"`
		Voucher     string   `json:"voucher"`
		Greeting    string   `json:"greeting"`
		Standing    string   `json:"standing"`
		Former      *string  `json:"former"`
		Same        bool     `json:"same"`
		Callable    bool     `json:"callable"`
		Now         string   `json:"now"`
		Stays       bool     `json:"stays"`
		Held        *string  `json:"held"`
		Lists       bool     `json:"lists"`
		Since       bool     `json:"since"`
		Then        *string  `json:"then"`
		Identities  []string `json:"identities"`
		Twins       []int    `json:"twins"`
	}
	kinds := map[CartridgeAttachmentErrorKind]string{
		CartridgeAttachmentErrorKindDuplicate: "copy", CartridgeAttachmentErrorKindManifestInvalid: "faulty",
		CartridgeAttachmentErrorKindQuarantined: "quarantined", CartridgeAttachmentErrorKindDisabled: "disabled",
		CartridgeAttachmentErrorKindNotListed: "not_listed", CartridgeAttachmentErrorKindRegistryUnverified: "awaits_registry",
		CartridgeAttachmentErrorKindAwaitsGreeting:  "awaits_greeting",
		CartridgeAttachmentErrorKindHandshakeFailed: "no_greeting",
	}
	standings := map[string]model.Standing{
		"attached": model.StandingAttached{}, "awaits_registry": model.StandingHeldBack{Awaits: model.HeldForRegistry{}},
		"awaits_greeting": model.StandingHeldBack{Awaits: model.HeldForGreeting{}}, "copy": model.StandingRefused{Why: model.RefusedForCopy{}},
		"faulty": model.StandingRefused{Why: model.RefusedForFaulty{}}, "quarantined": model.StandingRefused{Why: model.RefusedForQuarantined{}},
		"disabled": model.StandingRefused{Why: model.RefusedForDisabled{}}, "not_listed": model.StandingRefused{Why: model.RefusedForNotListed{}},
		"no_greeting": model.StandingRefused{Why: model.RefusedForNoGreeting{}},
	}
	listings := map[string]Listing{"nobody": Listed(), "listed": Listed(), "not_listed": NotListed("not listed"), "unanswered": NoAnswer("not asked yet")}
	groups := capGroupsFromUrns(t, []string{rosteredCap})
	dir := t.TempDir()
	// Its program is there, and cannot be started.
	for _, file := range []string{"cartridge.json", "no-program"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file), []byte("{}"), 0o644))
	}
	listing := func(name *string) lungo.Option[model.RegistryListing] {
		switch {
		case name == nil:
			return lungo.None[model.RegistryListing]()
		case *name == "listed":
			return lungo.Some[model.RegistryListing](model.RegistryListingListed{})
		default:
			return lungo.Some[model.RegistryListing](model.RegistryListingNotListed{})
		}
	}
	rows := bifaciRows[row](t, "standing")
	var wrong []string
	for n, r := range rows {
		switch r.Kind {
		case "decide":
			found := &scannedCartridge{
				found:        FoundCartridge{VersionDir: dir, Id: "c", Channel: CartridgeChannelRelease, Version: "1.0.0", Sha256: hashOf(dir)},
				cartridge:    &CartridgeJson{Entry: "no-program"},
				installation: installationOf(dir, filepath.Join(dir, "no-program")),
			}
			if r.Faulty {
				found.fault = attachmentErrorNow(CartridgeAttachmentErrorKindManifestInvalid, "unreadable")
			}
			greetings := NewGreetings()
			switch r.Greeting {
			case "greeted":
				greetings.keep(found.greetsAs(), keptGreeting{capGroups: groups})
			case "failed":
				// Its program cannot be started, so it does not greet.
				greetCartridge(found, greetings, time.Second)
			}
			stands := decideStanding(found, "", statedPolicy{r.Copy, r.Quarantined, r.Disabled, listings[r.Voucher]}, greetings)
			standing := "attached"
			if stands.Error != nil {
				standing = kinds[stands.Error.Kind]
			}
			if standing != r.Standing {
				wrong = append(wrong, fmt.Sprintf("row %d %+v: %s", n, r, standing))
			}
		case "stays":
			now := []DiscoveredCartridge{{Id: "c", Version: "2", Sha256: "bb", standing: standings[r.Now]}}
			var before []DiscoveredCartridge
			if r.Former != nil {
				former := DiscoveredCartridge{Id: "c", Version: "1", Sha256: "aa", standing: standings[*r.Former]}
				if r.Same {
					former.Version, former.Sha256 = now[0].Version, now[0].Sha256
				}
				former.VersionDir = "former"
				before = append(before, former)
			}
			picture := besideFormer(before, now, func(*DiscoveredCartridge) bool { return r.Callable })
			if stays := picture[0].VersionDir == "former"; stays != r.Stays {
				wrong = append(wrong, fmt.Sprintf("row %d %+v: %v", n, r, stays))
			}
		case "answer":
			then := decided(model.VerdictAfter(listing(r.Held), decided(model.ListingOf(r.Lists, r.Since))))
			if !reflect.DeepEqual(then, listing(r.Then)) {
				wrong = append(wrong, fmt.Sprintf("row %d %+v: %v is held then", n, r, then))
			}
		case "twins":
			addresses := make([]CartridgeAddress, len(r.Identities))
			for i, identity := range r.Identities {
				addresses[i] = CartridgeAddress{Id: identity, Channel: CartridgeChannelRelease, Version: "1.0.0", Sha256: "aa"}
			}
			at := []int{}
			for _, twin := range twinsAmong(addresses, func(at int) string { return fmt.Sprint("place ", at) }) {
				at = append(at, twin.at)
			}
			sort.Ints(at)
			if !reflect.DeepEqual(at, r.Twins) {
				wrong = append(wrong, fmt.Sprintf("row %d: of %v the twins are %v, and %v in the model", n, r.Identities, at, r.Twins))
			}
		default:
			t.Fatalf("the table has a row of kind '%s'", r.Kind)
		}
	}
	conclude(t, "standing", len(rows), wrong)
	assert.NotEmpty(t, rows)
}
