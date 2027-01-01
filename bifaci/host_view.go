package bifaci

// What a switch makes of what a host announces (14.2 §Joining).
//
// The host that holds a cartridge decides whether it may be used, and announces
// all it holds, whole: its last announcement is what is so. The switch decides
// one thing, whether the host answers, and writes down nothing about a
// cartridge. It asks by calling the identity capability of a cartridge the host
// attaches, over the relay's own routing, as any other request. Which one it
// asks, when it asks the next as well, what counts as an answer and where calls
// go is the proved model's (formal/CapDAG/Bifaci/Announce.lean). This file
// sends the questions, keeps the clock and the reasons, and asks it.

import (
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
	"github.com/machinefabric/capdag-go/standard"
)

// identityProbeAnswerTimeout is how long a cartridge's answer to the identity
// probe is waited for once it is running.
const identityProbeAnswerTimeout = 10 * time.Second

// IdentityProbeTimeout is how long a question put to a host waits for its
// answer. It is addressed to a cartridge, and a host starts a cartridge that is
// not running to answer it, so it waits as long as a host gives a start
// (CartridgeStartTimeout) and then for the answer. Mirrors the reference
// IDENTITY_PROBE_TIMEOUT.
const IdentityProbeTimeout = CartridgeStartTimeout + identityProbeAnswerTimeout

// HostAskInterval is how long a host is given to answer before the next of its
// attached cartridges is asked as well, and, once all were asked and none
// answered, before the questions begin again.
const HostAskInterval = 10 * time.Second

// hostClock is the times a switch asks its hosts by.
type hostClock struct {
	// askNext is HostAskInterval, and silence IdentityProbeTimeout.
	askNext, silence time.Duration
}

var standardHostClock = hostClock{askNext: HostAskInterval, silence: IdentityProbeTimeout}

// hostQuestion is a question put to a host: its identity request in the
// switch's request table, and what has come of the echo.
type hostQuestion struct {
	masterIdx int
	cartridge CartridgeAddress
	key       RequestKey
	echo      identityEcho
	// silence ends the question when nothing has answered it in time.
	silence *time.Timer
}

// unanswered is a cartridge whose question came to no answer, with why.
type unanswered struct {
	cartridge string
	why       string
}

// hostState is what the switch holds of a host on its present connection.
type hostState struct {
	view model.HostView
	// questions are the open ones, by the cartridge asked.
	questions map[string]*hostQuestion
	// noAnswers are the cartridges asked that gave no answer, in the order
	// they were asked; empty once the host has answered.
	noAnswers []unanswered
	// malformed says why the last announcement could not be read.
	malformed string
	// tick is when the host is next asked though an answer may still come, and
	// ticks tells a tick that was put off from the one that stands.
	tick  *time.Timer
	ticks uint64
}

func newHostState() hostState {
	return hostState{view: decided(model.HostOpened()), questions: make(map[string]*hostQuestion)}
}

// ready reports whether calls go to this host: its connection is open, its
// last announcement could be read, and it has answered or attaches nothing.
func (m *MasterConnection) ready() bool {
	return !m.detached && decided(model.HostReady(m.host.view))
}

// routed is the cartridges calls go to on this host, by their addresses.
func (m *MasterConnection) routed() map[string]struct{} {
	routed := make(map[string]struct{})
	if m.detached {
		return routed
	}
	for _, cartridge := range decided(model.HostRoutes(m.host.view)) {
		routed[cartridge] = struct{}{}
	}
	return routed
}

// waitingReason is why no call goes to this host yet; empty when it is ready.
func (m *MasterConnection) waitingReason() string {
	if m.ready() {
		return ""
	}
	if m.detached {
		return fmt.Sprintf("the connection to host '%s' is closed", m.id)
	}
	if m.host.view.Unreadable {
		return m.host.malformed
	}
	var reasons []string
	for _, none := range m.host.noAnswers {
		reasons = append(reasons, fmt.Sprintf("%s: %s", none.cartridge, none.why))
	}
	if !decided(model.HostSilent(m.host.view)) {
		reasons = append(reasons, fmt.Sprintf("host '%s' was asked whether it answers, and has not answered yet", m.id))
	}
	return strings.Join(reasons, "; ")
}

// announcement is what a RelayNotify says of its host.
type announcement struct {
	payload    *RelayNotifyCapabilitiesPayload
	capacities []admissionCapacities
}

// readAnnouncement reads what a host announces. An error says why it is no
// announcement.
func (sw *RelaySwitch) readAnnouncement(masterIdx int, manifest []byte) (*announcement, error) {
	payload, err := parseRelayNotifyPayload(manifest)
	if err != nil {
		return nil, err
	}
	capacities, err := masterAdmission(masterIdx, payload.InstalledCartridges)
	if err != nil {
		return nil, err
	}
	return &announcement{payload: payload, capacities: capacities}, nil
}

// hostAnnouncedLocked takes what a host announces, whole: it replaces what the
// host announced before. One that cannot be read leaves the host's cartridges
// in the inventory and routes to none of them, until it announces again; the
// error says why. Caller holds sw.mu.
func (sw *RelaySwitch) hostAnnouncedLocked(masterIdx int, manifest []byte, limits Limits) error {
	master := sw.masters[masterIdx]
	said, err := sw.readAnnouncement(masterIdx, manifest)
	if err != nil {
		return sw.hostMalformedLocked(masterIdx, err)
	}
	master.installedCartridges = said.payload.InstalledCartridges
	master.discovered = said.payload.Discovered
	master.hostProtocolStats = said.payload.HostProtocolStats
	master.limits = limits
	sw.configureMasterAdmissionLocked(masterIdx, said.capacities)

	var attached []string
	for i := range master.installedCartridges {
		if record := &master.installedCartridges[i]; record.AttachmentError == nil {
			attached = append(attached, CartridgeAddressOf(record).String())
		}
	}
	// What was said of a cartridge the host no longer attaches is forgotten
	// with its question.
	var noAnswers []unanswered
	for _, none := range master.host.noAnswers {
		for _, cartridge := range attached {
			if cartridge == none.cartridge {
				noAnswers = append(noAnswers, none)
			}
		}
	}
	master.host.malformed, master.host.noAnswers = "", noAnswers
	sw.hostViewedLocked(masterIdx, decided(model.HostAnnounced(master.host.view, attached)))
	return nil
}

// hostMalformedLocked takes an announcement that could not be read, for why: its
// host is not ready until it announces again. It gives why, naming the host.
// Caller holds sw.mu.
func (sw *RelaySwitch) hostMalformedLocked(masterIdx int, why error) error {
	master := sw.masters[masterIdx]
	refused := notifyRefused(fmt.Sprintf("master '%s'", master.id), why)
	master.host.malformed = refused.Error()
	master.host.noAnswers = nil
	sw.hostViewedLocked(masterIdx, model.HostStep{View: decided(model.HostMalformed(master.host.view))})
	return refused
}

// hostViewedLocked carries out a step of the model on a host: questions it no
// longer waits for are dropped, the one it asks is sent, the clock is set, and
// what is routed follows. Caller holds sw.mu.
func (sw *RelaySwitch) hostViewedLocked(masterIdx int, step model.HostStep) {
	master := sw.masters[masterIdx]
	wasSilent := decided(model.HostSilent(master.host.view))
	asked := false
	for {
		master.host.view = step.View
		open := make(map[string]struct{})
		for _, question := range step.View.Asked {
			if question.Opened {
				open[question.Cartridge] = struct{}{}
			}
		}
		for cartridge, question := range master.host.questions {
			if _, waits := open[cartridge]; !waits {
				sw.closeQuestionLocked(question)
			}
		}
		cartridge, asks := step.Ask.Value, step.Ask.Valid
		if !asks {
			break
		}
		asked = true
		err := sw.askHostLocked(masterIdx, cartridge)
		if err == nil {
			break
		}
		master.host.noAnswer(cartridge, err.Error())
		step = decided(model.HostAnswered(master.host.view, cartridge, false))
	}
	if step.View.Heard {
		master.host.noAnswers = nil
	}
	sw.setHostTickLocked(masterIdx, asked || (!wasSilent && decided(model.HostSilent(step.View))))
	sw.rebuildRoutingLocked()
}

// noAnswer records why cartridge gave none.
func (h *hostState) noAnswer(cartridge, why string) {
	for i := range h.noAnswers {
		if h.noAnswers[i].cartridge == cartridge {
			h.noAnswers[i].why = why
			return
		}
	}
	h.noAnswers = append(h.noAnswers, unanswered{cartridge, why})
}

// setHostTickLocked keeps the clock of a host that is still to be heard: it
// runs while there is one to ask, also, where the host attaches nothing for now,
// until what it was asked before is cleared; and begins anew when one was just
// asked, or when the last of them gave no answer. Caller holds sw.mu.
func (sw *RelaySwitch) setHostTickLocked(masterIdx int, anew bool) {
	master := sw.masters[masterIdx]
	waits := !master.detached && !master.host.view.Unreadable && (!master.ready() || len(master.host.view.Asked) > 0)
	if master.host.tick != nil && (anew || !waits) {
		master.host.tick.Stop()
		master.host.tick = nil
	}
	if !waits || master.host.tick != nil {
		return
	}
	master.host.ticks++
	connection, tick := master.connection, master.host.ticks
	master.host.tick = time.AfterFunc(sw.clock.askNext, func() {
		sw.mu.Lock()
		defer sw.mu.Unlock()
		master := sw.masters[masterIdx]
		if master.connection != connection || master.host.tick == nil || master.host.ticks != tick {
			return
		}
		master.host.tick = nil
		sw.hostTickLocked(masterIdx)
	})
}

// hostTickLocked is HostAskInterval having passed without an answer. Caller
// holds sw.mu.
func (sw *RelaySwitch) hostTickLocked(masterIdx int) {
	sw.hostViewedLocked(masterIdx, decided(model.HostTick(sw.masters[masterIdx].host.view)))
}

// askHostLocked asks a host whether it answers, by calling the identity
// capability of cartridge, one it attaches. The request is registered in the
// request table as any other (L7), carrying its question, so what comes back
// is routed by the one table. Caller holds sw.mu.
func (sw *RelaySwitch) askHostLocked(masterIdx int, cartridge string) error {
	master := sw.masters[masterIdx]
	var target *CartridgeAddress
	for i := range master.installedCartridges {
		if address := CartridgeAddressOf(&master.installedCartridges[i]); address.String() == cartridge {
			target = &address
			break
		}
	}
	if target == nil {
		panic(fmt.Sprintf("BUG: host '%s' is asked through %s, which it does not hold", master.id, cartridge))
	}
	question := &hostQuestion{
		masterIdx: masterIdx,
		cartridge: *target,
		key:       RequestKey{Xid: NewMessageIdFromUint(atomic.AddUint64(&sw.xidCounter, 1)), Rid: NewMessageIdRandom()},
	}
	probeCap := standard.CapIdentity
	state := NewRequestState(
		RequestRoutingEntry{SourceMasterIdx: nil, DestinationMasterIdx: masterIdx},
		nil, nil, false,
		sw.masterInitialCreditLocked(masterIdx),
	).WithCapUrn(&probeCap).withHostQuestion(question)
	if err := sw.requests.Register(question.key, state); err != nil {
		return fmt.Errorf("the identity request could not be registered: %w", err)
	}
	master.host.questions[cartridge] = question

	frames := identityProbeFrames(question.key.Rid, question.key.Xid)
	target.Stamp(frames[0])
	for _, frame := range frames {
		if err := master.socketWriter.WriteFrame(frame); err != nil {
			return fmt.Errorf("the identity request could not be sent: %w", err)
		}
	}
	question.silence = time.AfterFunc(sw.clock.silence, func() {
		sw.mu.Lock()
		defer sw.mu.Unlock()
		if sw.masters[masterIdx].host.questions[cartridge] != question {
			return
		}
		sw.hostAnsweredLocked(question, false, fmt.Sprintf("no answer within %v", sw.clock.silence))
	})
	return nil
}

// closeQuestionLocked ends a question: its request leaves the table, and what
// still comes for it is a straggler. Caller holds sw.mu.
func (sw *RelaySwitch) closeQuestionLocked(question *hostQuestion) {
	if question.silence != nil {
		question.silence.Stop()
	}
	sw.requests.Terminate(question.key, TerminalKindEnd)
	questions := sw.masters[question.masterIdx].host.questions
	if cartridge := question.cartridge.String(); questions[cartridge] == question {
		delete(questions, cartridge)
	}
}

// hostAnsweredLocked is what came of a question: whether the host answered,
// and if not, why that was no answer. Caller holds sw.mu.
func (sw *RelaySwitch) hostAnsweredLocked(question *hostQuestion, answered bool, why string) {
	host := &sw.masters[question.masterIdx].host
	cartridge := question.cartridge.String()
	if !answered {
		host.noAnswer(cartridge, why)
	}
	sw.hostViewedLocked(question.masterIdx, decided(model.HostAnswered(host.view, cartridge, answered)))
}

// questionFrameLocked takes a frame that answers a question. The echo is an
// answer, and so is the host's refusal of that cartridge (provesHost): either
// way the whole path to the host works. Any other error, or a wrong echo, is
// none. Caller holds sw.mu.
func (sw *RelaySwitch) questionFrameLocked(question *hostQuestion, frame *Frame) {
	done, err := question.echo.accept(frame)
	switch {
	case done:
		sw.hostAnsweredLocked(question, true, "")
	case err != nil:
		refused := frame.FrameType == FrameTypeErr && decided(model.ProvesHost(frame.ErrorCode()))
		sw.hostAnsweredLocked(question, refused, err.Error())
	}
}

// forgetHostLocked ends what was under way on a host's connection, which is
// gone. Caller holds sw.mu.
func (sw *RelaySwitch) forgetHostLocked(masterIdx int) {
	host := &sw.masters[masterIdx].host
	for _, question := range host.questions {
		sw.closeQuestionLocked(question)
	}
	if host.tick != nil {
		host.tick.Stop()
	}
	*host = newHostState()
}

// readOpening reads the first frame of a host's connection: the RelayNotify it
// opens with.
func readOpening(reader *FrameReader, who string) (manifest []byte, limits Limits, err error) {
	refused := func(why string) error {
		return &RelaySwitchError{Type: RelaySwitchErrorTypeProtocol, Message: fmt.Sprintf("%s: %s", who, why)}
	}
	frame, err := reader.ReadFrame()
	if err != nil {
		return nil, limits, err
	}
	if frame == nil {
		return nil, limits, refused("relay connection closed before receiving RelayNotify")
	}
	if frame.FrameType != FrameTypeRelayNotify {
		return nil, limits, refused(fmt.Sprintf("expected RelayNotify, got %d", frame.FrameType))
	}
	if manifest, err = frame.RelayNotifyManifest(); err != nil {
		return nil, limits, refused(err.Error())
	}
	if limits, err = frame.RelayNotifyLimits(); err != nil {
		return nil, limits, refused(err.Error())
	}
	return manifest, limits, nil
}
