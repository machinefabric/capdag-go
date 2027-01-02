package bifaci

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/machinefabric/capdag-go/cap"
	model "github.com/machinefabric/capdag-go/formal"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
)

// ResponseChunk represents a response chunk from a cartridge (matches Rust ResponseChunk)
type ResponseChunk struct {
	Payload []byte
	Seq     uint64
	Offset  *uint64
	Len     *uint64
	IsEof   bool
}

// CartridgeResponseType indicates whether a response is single or streaming
type CartridgeResponseType int

const (
	CartridgeResponseTypeSingle CartridgeResponseType = iota
	CartridgeResponseTypeStreaming
)

// CartridgeResponse represents a complete response from a cartridge
type CartridgeResponse struct {
	Type      CartridgeResponseType
	Single    []byte
	Streaming []*ResponseChunk
}

// FinalPayload gets the final payload
func (pr *CartridgeResponse) FinalPayload() []byte {
	switch pr.Type {
	case CartridgeResponseTypeSingle:
		return pr.Single
	case CartridgeResponseTypeStreaming:
		if len(pr.Streaming) > 0 {
			return pr.Streaming[len(pr.Streaming)-1].Payload
		}
		return nil
	default:
		return nil
	}
}

// Concatenated concatenates all payloads into a single buffer
func (pr *CartridgeResponse) Concatenated() []byte {
	switch pr.Type {
	case CartridgeResponseTypeSingle:
		result := make([]byte, len(pr.Single))
		copy(result, pr.Single)
		return result
	case CartridgeResponseTypeStreaming:
		totalLen := 0
		for _, chunk := range pr.Streaming {
			totalLen += len(chunk.Payload)
		}
		result := make([]byte, 0, totalLen)
		for _, chunk := range pr.Streaming {
			result = append(result, chunk.Payload...)
		}
		return result
	default:
		return nil
	}
}

// HostError represents errors from the cartridge host
type HostError struct {
	Type    HostErrorType
	Message string
	Code    string
}

type HostErrorType int

const (
	HostErrorTypeCbor HostErrorType = iota
	HostErrorTypeIo
	HostErrorTypeCartridgeError
	HostErrorTypeUnexpectedFrameType
	HostErrorTypeProcessExited
	HostErrorTypeHandshake
	HostErrorTypeClosed
	HostErrorTypeSendError
	HostErrorTypeRecvError
	HostErrorTypePeerInvokeNotSupported
)

func (e *HostError) Error() string {
	switch e.Type {
	case HostErrorTypeCbor:
		return fmt.Sprintf("CBOR error: %s", e.Message)
	case HostErrorTypeIo:
		return fmt.Sprintf("I/O error: %s", e.Message)
	case HostErrorTypeCartridgeError:
		return fmt.Sprintf("Cartridge returned error: [%s] %s", e.Code, e.Message)
	case HostErrorTypeUnexpectedFrameType:
		return fmt.Sprintf("Unexpected frame type: %s", e.Message)
	case HostErrorTypeProcessExited:
		return "Cartridge process exited unexpectedly"
	case HostErrorTypeHandshake:
		return fmt.Sprintf("Handshake failed: %s", e.Message)
	case HostErrorTypeClosed:
		return "Host is closed"
	case HostErrorTypeSendError:
		return "Send error: channel closed"
	case HostErrorTypeRecvError:
		return "Receive error: channel closed"
	case HostErrorTypePeerInvokeNotSupported:
		return fmt.Sprintf("Peer invoke not supported: %s", e.Message)
	default:
		return fmt.Sprintf("Unknown error: %s", e.Message)
	}
}

// =========================================================================
// Multi-cartridge host
// =========================================================================

// cartridgeEvent is an internal event from a cartridge reader goroutine.
type cartridgeEvent struct {
	cartridgeIdx int
	generation   uint64
	frame        *Frame
	isDeath      bool
	// streamEnd is how the cartridge's output ended, on a death.
	streamEnd streamEnd
	// started is what the cartridge's start came to, when that is the event.
	started *startOutcome
}

// rxidKey composes the (XID, RID) tuple used to route incoming
// requests from the relay. Mirrors the Rust host's
// `incoming_rxids: HashMap<(MessageId, MessageId), usize>` — XID
// (routing_id, assigned by the RelaySwitch) plus RID (the
// engine-side request id) together identify a request body
// uniquely. Composing them as a single string lets us use Go's
// map[string] without a separate hash impl.
//
// We deliberately do NOT lose the typed MessageId values: the lookup
// key is just a string, but the map VALUE carries the original IDs so
// `handleCartridgeDeath` can synthesize an ERR with the correct rid
// and re-stamp the original xid without re-parsing the key (which
// would fail for the uint MessageId variant — UUIDs are not the only
// legal id form, and silently dropping non-UUID entries would mean a
// pending request that never gets its terminal ERR).
type rxidKey struct {
	xid string
	rid string
}

func makeRxidKey(xid, rid MessageId) rxidKey {
	return rxidKey{xid: xid.ToString(), rid: rid.ToString()}
}

// retireDrainTimeout bounds how long a cartridge that may no longer be used
// keeps running to finish the requests it is already serving.
//
// Refusing or retiring one means "stop giving this install NEW work", not
// "destroy the work it is doing". It takes no call from then on, and is stopped
// when the last it serves has ended. This bound is a backstop for a cartridge
// that never finishes. Mirrors Rust RETIRE_DRAIN_TIMEOUT.
const retireDrainTimeout = 600 * time.Second

// CartridgeStartTimeout is how long a cartridge the host starts has to greet
// it (HELLO) and pass its identity check, from the spawn. A process that ends before then is seen at once,
// by the end of its output, and reported as having ended while starting; this
// bounds only a process that is alive and says nothing. Everything that waits
// on a start (the switch's identity probe among them) waits at least this
// long, so the host's verdict comes first. Mirrors the reference
// CARTRIDGE_START_TIMEOUT.
const CartridgeStartTimeout = 60 * time.Second

// incomingRoute is the value stored in `incomingRxids`: which cartridge
// is handling the request, plus the original typed XID/RID needed to
// synthesize a terminal ERR frame on cartridge death.
type incomingRoute struct {
	cartridgeIdx int
	xid          MessageId
	rid          MessageId
	// ended marks a request whose answer has ended while its body has not:
	// the cartridge no longer serves it.
	ended bool
}

// outgoingRoute is the value stored in `outgoingRids`: which cartridge
// initiated the peer request, plus the typed RID for the same reason.
type outgoingRoute struct {
	cartridgeIdx int
	rid          MessageId
}

// ManagedCartridge represents a cartridge managed by the CartridgeHost.
type ManagedCartridge struct {
	path string
	// interpreter is the absolute path a dev install recorded for its script
	// entry (CartridgeJson.Interpreter): the entry is started under it. Empty
	// for an entry that runs itself or runs under the interpreter PATH holds.
	interpreter string
	// hosted is where the cartridge stands with this host, its process and
	// the calls it serves (hosted.go): one state, decided by the model.
	hosted model.Hosted
	// process is the running one; nil while none runs.
	process *cartridgeProcess
	// start is the start under way, and kept every frame that came for the
	// cartridge meanwhile, in order.
	start *cartridgeStart
	kept  []*Frame
	// drainingSince is when a cartridge that may no longer be used was left
	// to finish the calls it serves.
	drainingSince *time.Time
	limits        Limits
	// capGroups is the cartridge's manifest cap-groups, parsed at
	// HELLO time. This is the source of truth on the wire; the engine
	// reads `installed_cartridges[*].cap_groups` and computes its own
	// flat list.
	capGroups []CapGroup
	// generation identifies the process currently occupying this cartridge
	// slot. Reader events are rejected unless they match, so a delayed EOF
	// from a process that was stopped cannot tear down its replacement.
	generation               uint64
	LastHeartbeatUnixSeconds *int64
	RestartCount             uint64
	// protocolDropsTotal is the cumulative protocol drop count
	// self-reported by the cartridge as `drops_total` in heartbeat
	// response meta (writer-gate post-terminal drops, closed-channel
	// sends, …). nil until the first heartbeat round-trip carries the
	// counter. Survives across readings (each heartbeat carries the
	// cartridge's running total). Mirrors Rust protocol_drops_total.
	protocolDropsTotal *uint64
	// poolStates is the cartridge's last-known concurrency-pool state map
	// (see pools.go): captured at HELLO and refreshed by every heartbeat
	// reply. This IS the capacity surface; there is no scalar.
	poolStates PoolStates
	// pendingDesired holds operator `configured` values queued for
	// delivery on the next heartbeat probe (the heartbeat is the config
	// channel). Cleared when a probe carries them.
	pendingDesired DesiredCapacities
	// pendingHeartbeats tracks health probes this host has sent to the
	// cartridge (id string → sent time), so a later HEARTBEAT frame from
	// the cartridge can be told apart from a cartridge-initiated
	// heartbeat. Mirrors Rust ManagedCartridge::pending_heartbeats.
	pendingHeartbeats map[string]time.Time
	// installedIdentity is the resolvable (registry_url, channel, id,
	// version) identity of the cartridge. Every registration path stamps
	// one: RegisterCartridgeDir from the directory-tree hash,
	// RegisterCartridge from the binary hash, and AttachCartridge from the
	// HELLO manifest. It gates this cartridge's appearance in the
	// RelayNotify inventory — a nil identity (binary unreadable / manifest
	// unparseable) means the cartridge is dropped from advertisement rather
	// than exposed under a fabricated id.
	installedIdentity *InstalledCartridgeRecord
	// cartridgeDir is the version directory a dir-registered cartridge
	// was created from (empty for binary/attached cartridges). Its
	// presence marks a cartridge as roster-managed.
	cartridgeDir string
	// bundled says that it is a bundled cartridge: its directory is held to
	// its identity's hash, the one its build's signed bundle manifest records,
	// each time it is started, and one that was changed is refused there.
	bundled bool
	// filesGone says that its directory holds other files by now, those of an
	// update that has not greeted yet: no process is started from it.
	filesGone bool
	// twin says that the host itself refused it, as one of two artifacts of
	// one identity (refuseTwinsLocked): it is attached again when the other
	// has gone. A copy a discovery refused is not one.
	twin bool
	// startFailure is why its last start failed, until one succeeds; nil when it
	// did not. A look leaves it.
	startFailure *CartridgeAttachmentError
}

// refusedFor records why the roster, or the host itself for a twin, refuses the
// cartridge; nil when neither does. Every announcement carries it until the host
// looks again. That a start failed is apart from it (startFailure).
func (c *ManagedCartridge) refusedFor(why *CartridgeAttachmentError) {
	if c.installedIdentity == nil {
		// Every registration path stamps an identity; only an ad-hoc attach
		// has none, and it never reaches the engine's inventory. Synthesizing
		// one here would invent a channel, so this is a bug, said loudly.
		panic(fmt.Sprintf(
			"BUG: a cartridge without an InstalledCartridgeRecord was refused (path '%s'). "+
				"Channels are part of identity; we never synthesize one without channel info.",
			c.path,
		))
	}
	c.installedIdentity.AttachmentError = why
}

// installedCartridgeRecord returns the cartridge's resolvable identity, or nil
// if it has none (e.g. an attached/internal cartridge with no on-disk anchor).
func (c *ManagedCartridge) installedCartridgeRecord() *InstalledCartridgeRecord {
	return c.installedIdentity
}

// refusalSaid is what a call addressed to a cartridge refused for why is told.
// One that did not greet, or has not yet, or that cannot be started at all, is
// CARTRIDGE_UNAVAILABLE; one the host refused — a twin of another artifact of
// its identity, a failed identity check, a disabled, misplaced or changed
// install — is CARTRIDGE_REFUSED. Either way with the refusal's words.
func refusalSaid(why *CartridgeAttachmentError) (code, message string) {
	switch why.Kind {
	case CartridgeAttachmentErrorKindHandshakeFailed, CartridgeAttachmentErrorKindAwaitsGreeting, CartridgeAttachmentErrorKindManifestInvalid,
		CartridgeAttachmentErrorKindIncompatible, CartridgeAttachmentErrorKindEntryPointMissing:
		return "CARTRIDGE_UNAVAILABLE", why.Message
	}
	return "CARTRIDGE_REFUSED", why.Message
}

// location is where the cartridge at idx is, as a refusal names it: its
// version directory, else its binary, else its attached connection.
func (c *ManagedCartridge) location(idx int) string {
	switch {
	case c.cartridgeDir != "":
		return c.cartridgeDir
	case c.path != "":
		return c.path
	default:
		return fmt.Sprintf("attached connection %d", idx)
	}
}

// refuseTwinsLocked leaves unattached every cartridge another artifact of whose
// full identity (registry, channel, id, version and directory SHA-256) is on
// this host: which those are is the model's (formal/CapDAG/Registry/Standing.lean,
// twinsOf). A call is addressed to a cartridge by its identity, so two of one
// identity cannot be addressed apart: each carries the attachment error
// Duplicate, naming the identity and where each is, and none of their caps is
// advertised. Only those the host would attach are asked about: one refused for
// a reason of its own keeps that reason. A cartridge whose twin has gone is
// attached again. Run after every change to the cartridges; caller must hold h.mu.
func (h *CartridgeHost) refuseTwinsLocked(out *relayOutbound) {
	var held []int
	var addresses []CartridgeAddress
	for idx, c := range h.cartridges {
		if (c.attached() || c.twin) && !c.retired() && c.installedIdentity != nil {
			held = append(held, idx)
			addresses = append(addresses, CartridgeAddressOf(c.installedIdentity))
		}
	}
	twins := make(map[int]string)
	for _, twin := range twinsAmong(addresses, func(at int) string { return h.cartridges[held[at]].location(held[at]) }) {
		twins[held[twin.at]] = twin.message
	}
	for _, idx := range held {
		cartridge := h.cartridges[idx]
		message, isTwin := twins[idx]
		switch {
		case isTwin:
			if !cartridge.twin || cartridge.installedIdentity.AttachmentError.Message != message {
				cartridge.refusedFor(attachmentErrorNow(CartridgeAttachmentErrorKindDuplicate, message))
			}
			cartridge.twin = true
			if cartridge.attached() {
				h.hostedOnLocked(idx, model.HostedEventRefuse{AtOnce: false}, out)
			}
		case cartridge.twin:
			cartridge.twin = false
			cartridge.refusedFor(nil)
			h.hostedOnLocked(idx, model.HostedEventAttach{}, out)
		}
	}
}

// capURNsFromGroups is the flat de-duplicated cap-URN view derived from a
// cartridge's cap_groups, preserving manifest declaration order.
func capURNsFromGroups(groups []CapGroup) []string {
	seen := make(map[string]struct{})
	out := make([]string, 0)
	for _, group := range groups {
		for _, c := range group.Caps {
			u := c.Urn.String()
			if u == "" {
				continue
			}
			if _, ok := seen[u]; ok {
				continue
			}
			seen[u] = struct{}{}
			out = append(out, u)
		}
	}
	return out
}

// CartridgeHost manages N cartridge binaries with cap-based routing.
//
// Cartridges are either registered (for on-demand spawning) or attached
// (pre-connected). REQ frames from the relay are routed to the correct
// cartridge by cap URN. Continuation frames (STREAM_START, CHUNK,
// STREAM_END, END) are routed by request ID.
type CartridgeHost struct {
	cartridges []*ManagedCartridge

	// policy is what this host allows its cartridges to do (12.2 §Policy):
	// given by the relay's Policy frames, or by SetPolicy for a host its
	// builder tells directly. Sent to each cartridge before anything is
	// routed to it; nil until the first one, and no routed request is
	// served then. (matches Rust CartridgeHostRuntime.policy)
	policy *HostPolicy

	// Routing tables — mirror of the Rust `CartridgeHostRuntime`
	// design (capdag/src/bifaci/host_runtime.rs). Two independent
	// maps so self-loop peer requests (where the requesting and
	// answering cartridge are behind the same relay connection)
	// can be routed correctly:
	//
	//   outgoingRids[rid]            = cartridge that SENT the peer REQ.
	//                                  Keyed by RID alone — the relay
	//                                  hasn't assigned an XID for
	//                                  cartridge-initiated requests.
	//                                  Used to deliver the peer
	//                                  RESPONSE (frames coming back
	//                                  from the relay) to the
	//                                  requester.
	//
	//   incomingRxids[(xid, rid)]    = cartridge that RECEIVED a
	//                                  request from the relay.
	//                                  Keyed by (XID, RID) because
	//                                  for self-loop peers the same
	//                                  RID also exists in
	//                                  outgoingRids; the XID from
	//                                  the RelaySwitch disambiguates.
	//                                  Used to deliver the request
	//                                  BODY (continuation frames
	//                                  from the relay) to the
	//                                  handler.
	//
	// Phase tracking: when the request body END arrives from the
	// relay, the `incomingRxids` entry is removed — subsequent
	// frames with the same (XID, RID) fall through to
	// `outgoingRids` and are routed as peer responses. Frame
	// ordering on a single socket guarantees END is last for the
	// body phase, so the transition is unambiguous.
	outgoingRids  map[string]outgoingRoute  // rid string → route (carries typed RID)
	incomingRxids map[rxidKey]incomingRoute // (xid, rid) → route (carries typed XID/RID)
	// recentReleasedRids is a bounded ring of RIDs whose routing entries were
	// released by an OBSERVED terminal — a completed request, a completed
	// peer response, or a cartridge death (which synthesizes the ERR terminal
	// itself). This is the discriminator between the two ways a frame can
	// arrive with no routing entry: a hit means the frame crossed its
	// request's terminal in flight (the ordinary teardown race of
	// credit-based flow control — counted as a benign straggler), a miss means the
	// host never routed this RID within the ring's horizon (no_route, a
	// genuine anomaly). GC evictions are deliberately NOT recorded here: an
	// evicted entry never saw its terminal, so a frame for it is real routing
	// loss and stays no_route beside routingGcEvictedTotal.
	recentReleasedRids []string

	// incomingBodyDone marks keys in incomingRxids whose REQUEST BODY has
	// completed (body END routed to the handler) but whose RESPONSE has
	// not yet terminated. The current protocol keeps the incomingRxids entry alive
	// through this phase — engine→cartridge CREDIT grants for the
	// handler's OUTPUT arrive throughout it (removing the entry at body
	// END, as earlier code did, silently kills every output grant and
	// deadlocks any response larger than the initial window). Data
	// frames arriving from the relay during this phase are self-loop
	// peer responses and fall through to outgoingRids as before. Cleared
	// with the entry. Mirrors Rust incoming_body_done.
	incomingBodyDone map[rxidKey]struct{}
	// incomingResponseDone marks keys whose handler RESPONSE terminal
	// already passed outbound while the request body was still open
	// (response-first race). When the body END later arrives, the entry
	// is released immediately instead of being marked body-done. Cleared
	// with the entry. Mirrors Rust incoming_response_done.
	incomingResponseDone map[rxidKey]struct{}

	// drops is the dropped-frame accounting (L8): unroutable
	// continuations and frames for dead cartridges are counted drops,
	// never silent losses. Mirrors Rust CartridgeHostRuntime.drops.
	drops *DropCounters
	// stragglers counts benign post-terminal stragglers (the expected
	// teardown race) per frame type — never drops, nothing went wrong.
	stragglers *StragglerCounters

	// refused are the records of the roster's cartridges this host was never
	// given to run: those it refuses or holds back, each with its
	// AttachmentError. Announced with the others, each time.
	// Mirrors Rust CartridgeHostRuntime.refused.
	refused []InstalledCartridgeRecord

	// discovered says whether what this host holds is the outcome of a look
	// at what is installed. False only on a host made by
	// NewAwaitingCartridgeHost, until its first roster.
	discovered bool

	// incomingToPeerRids is which peer requests a request a cartridge serves
	// has made: they are cancelled with it. Mirrors Rust incoming_to_peer_rids.
	incomingToPeerRids map[rxidKey][]MessageId
	// outgoingMaxSeq is the last sequence number a cartridge sent on each flow
	// that has not ended: the ERR this host ends a flow with, for a cartridge
	// that no longer can, is the next. Mirrors Rust outgoing_max_seq.
	outgoingMaxSeq map[FlowKey]uint64

	// Routing-table GC bookkeeping — mirror of the Rust runtime's
	// touch-sequence-based garbage collector
	// (capdag/src/bifaci/host_runtime.rs). The `*Touched` maps stamp
	// each routing entry with a monotonic touch sequence so the GC can
	// evict the oldest entries first when a table crosses its soft
	// watermark, keeping the routing tables bounded under a runaway
	// producer without dropping fresh (still-streaming) flows.
	incomingRxidsTouched      map[rxidKey]uint64
	outgoingRidsTouched       map[string]uint64
	incomingToPeerRidsTouched map[rxidKey]uint64
	outgoingMaxSeqTouched     map[FlowKey]uint64
	routingTouchSeq           uint64
	routingGcRunsTotal        uint64
	routingGcEvictedTotal     uint64

	capabilities []byte
	eventCh      chan cartridgeEvent
	// commandCh delivers HostCommands (e.g. SyncRoster) from external
	// callers into the Run loop, where they are applied under the host
	// mutex alongside relay/cartridge events. Buffered so a caller's
	// send never blocks the caller for the common single-command case.
	commandCh chan hostCommand
	mu        sync.Mutex
	// out is the relay while Run is under way; nil before.
	out *relayOutbound
	// ended is closed when Run has ended: what a reader or a start still has
	// to say then is nobody's.
	ended chan struct{}
	// startCartridge starts one (startHosted).
	startCartridge func(spec startSpec, start *cartridgeStart) startOutcome

	// Observer receives lifecycle notifications for cartridges.
	// May be nil.
	Observer CartridgeHostObserver
}

// NewAwaitingCartridgeHost is a host whose cartridges are still being looked
// for: it announces nothing installed and that it has not looked, until it is
// given its roster.
func NewAwaitingCartridgeHost() *CartridgeHost {
	host := NewCartridgeHost()
	host.discovered = false
	return host
}

// NewCartridgeHost creates a new multi-cartridge host.
func NewCartridgeHost() *CartridgeHost {
	return &CartridgeHost{
		outgoingRids:              make(map[string]outgoingRoute),
		incomingRxids:             make(map[rxidKey]incomingRoute),
		incomingRxidsTouched:      make(map[rxidKey]uint64),
		outgoingRidsTouched:       make(map[string]uint64),
		incomingToPeerRids:        make(map[rxidKey][]MessageId),
		incomingToPeerRidsTouched: make(map[rxidKey]uint64),
		outgoingMaxSeq:            make(map[FlowKey]uint64),
		outgoingMaxSeqTouched:     make(map[FlowKey]uint64),
		incomingBodyDone:          make(map[rxidKey]struct{}),
		incomingResponseDone:      make(map[rxidKey]struct{}),
		drops:                     NewDropCounters(),
		stragglers:                NewStragglerCounters(),
		eventCh:                   make(chan cartridgeEvent, 256),
		commandCh:                 make(chan hostCommand, 16),
		discovered:                true,
		ended:                     make(chan struct{}),
		startCartridge:            startHosted,
	}
}

// Routing-table GC tuning constants — mirror of the Rust runtime
// (capdag/src/bifaci/host_runtime.rs). The routing maps are bounded by
// ROUTING_TABLE_HARD_CAP; the GC fires when a table crosses the soft
// watermark and evicts the oldest ROUTING_TABLE_GC_EVICTION_FRACTION by
// touch-sequence, with a secondary hard-cap pass for extreme runaway.
const (
	// ROUTING_TABLE_HARD_CAP — the absolute ceiling for any routing
	// table. ~14× the ~568 entries observed across a long session.
	RoutingTableHardCap = 8192
	// ROUTING_TABLE_SOFT_WATERMARK — when an insertion brings a table
	// at or above this size, the GC fires. ~80% of the hard cap.
	RoutingTableSoftWatermark = 6553
	// ROUTING_TABLE_GC_EVICTION_FRACTION — fraction of entries to drop
	// in one GC pass.
	RoutingTableGcEvictionFraction = 0.25
)

// touchIncomingRxid stamps key in incomingRxidsTouched with a fresh touch
// sequence. Called both on insert and on every read that hits the entry, so a
// still-streaming flow stays "fresh" for the GC. Caller must hold h.mu.
func (h *CartridgeHost) touchIncomingRxid(key rxidKey) {
	h.routingTouchSeq++
	h.incomingRxidsTouched[key] = h.routingTouchSeq
}

// touchOutgoingRid stamps rid in outgoingRidsTouched with a fresh touch
// sequence. Caller must hold h.mu.
// RecentReleasedRidsCap is how many terminal-released RIDs the
// discrimination ring retains (mirrors the Rust host's
// RECENT_RELEASED_RIDS_CAP).
const RecentReleasedRidsCap = 64

// noteReleasedRid records that rid's routing entry was released by an
// observed terminal (see recentReleasedRids). Deduplicated; bounded at
// RecentReleasedRidsCap. Caller holds the host lock.
func (h *CartridgeHost) noteReleasedRid(rid string) {
	for _, r := range h.recentReleasedRids {
		if r == rid {
			return
		}
	}
	if len(h.recentReleasedRids) == RecentReleasedRidsCap {
		h.recentReleasedRids = append(h.recentReleasedRids[:0], h.recentReleasedRids[1:]...)
	}
	h.recentReleasedRids = append(h.recentReleasedRids, rid)
}

// recentlyReleasedRid reports whether rid's routing entry was recently
// released by a terminal — the benign-straggler / no_route discriminator for
// unroutable frames. Caller holds the host lock.
func (h *CartridgeHost) recentlyReleasedRid(rid string) bool {
	for _, r := range h.recentReleasedRids {
		if r == rid {
			return true
		}
	}
	return false
}

// accountUnroutedFrame accounts a frame that found no routing entry, for
// what the proved model says it is: a benign straggler when its entry was
// released by a terminal lately (counted per frame type, never a drop), a
// no_route drop otherwise. Caller holds the host lock.
func (h *CartridgeHost) accountUnroutedFrame(frame *Frame) {
	switch DispositionOf(false, h.recentlyReleasedRid(frame.Id.ToString())) {
	case DispositionStraggler:
		h.stragglers.Record(frame.FrameType)
	case DispositionNoRoute:
		h.drops.Record(DropReasonNoRoute, frame.FrameType)
	case DispositionRoute:
		panic("BUG: a frame with no routing entry cannot be routed")
	}
}

func (h *CartridgeHost) touchOutgoingRid(rid string) {
	h.routingTouchSeq++
	h.outgoingRidsTouched[rid] = h.routingTouchSeq
}

// noteSeq records the sequence number a cartridge sent a flow's frame with.
// Caller must hold h.mu.
func (h *CartridgeHost) noteSeq(frame *Frame) {
	flow := FlowKeyFromFrame(frame)
	h.outgoingMaxSeq[flow] = frame.Seq
	h.routingTouchSeq++
	h.outgoingMaxSeqTouched[flow] = h.routingTouchSeq
}

// endFlow forgets a flow, and gives the sequence number that would have come
// next on it. Caller must hold h.mu.
func (h *CartridgeHost) endFlow(flow FlowKey) uint64 {
	last, sent := h.outgoingMaxSeq[flow]
	delete(h.outgoingMaxSeq, flow)
	delete(h.outgoingMaxSeqTouched, flow)
	if !sent {
		return 0
	}
	return last + 1
}

// gcRoutingTablesIfNeeded runs the GC if any routing table has crossed its soft
// watermark. Each table is GC'd independently (their key sets don't overlap so
// there's no benefit to ganging them). Caller must hold h.mu. Mirrors the Rust
// gc_routing_tables_if_needed.
func (h *CartridgeHost) gcRoutingTablesIfNeeded() {
	if len(h.incomingRxids) >= RoutingTableSoftWatermark {
		gcRoutingTable(h.incomingRxids, h.incomingRxidsTouched, &h.routingGcRunsTotal, &h.routingGcEvictedTotal,
			func(key rxidKey) { h.callEndedLocked(key, h.out) })
	}
	if len(h.outgoingRids) >= RoutingTableSoftWatermark {
		gcRoutingTable(h.outgoingRids, h.outgoingRidsTouched, &h.routingGcRunsTotal, &h.routingGcEvictedTotal, func(string) {})
	}
	if len(h.incomingToPeerRids) >= RoutingTableSoftWatermark {
		gcRoutingTable(h.incomingToPeerRids, h.incomingToPeerRidsTouched, &h.routingGcRunsTotal, &h.routingGcEvictedTotal, func(rxidKey) {})
	}
	if len(h.outgoingMaxSeq) >= RoutingTableSoftWatermark {
		gcRoutingTable(h.outgoingMaxSeq, h.outgoingMaxSeqTouched, &h.routingGcRunsTotal, &h.routingGcEvictedTotal, func(FlowKey) {})
	}
}

// gcRoutingTable runs a single GC pass: drop the oldest
// ROUTING_TABLE_GC_EVICTION_FRACTION of primary (and its matching touched
// entries) by touch-sequence ascending. Keys missing from touched are treated
// as oldest (sequence = 0). A secondary hard-cap pass evicts more aggressively
// if the table somehow remains at or above the hard cap. Mirrors the Rust
// generic gc_routing_table. The runs counter is bumped once per primary pass;
// the evicted counter accumulates across both passes. evicting is told of each
// key while its entry is still there.
func gcRoutingTable[K comparable, V any](primary map[K]V, touched map[K]uint64, runsTotal, evictedTotal *uint64, evicting func(K)) {
	beforeCount := len(primary)
	evictCount := int(float64(beforeCount) * RoutingTableGcEvictionFraction)
	if evictCount < 1 {
		evictCount = 1
	}

	evictOldest(primary, touched, evictCount, evicting)
	*runsTotal++
	*evictedTotal += uint64(evictCount)

	// Secondary "hard cap" pass: if still at or above the hard cap
	// (extreme runaway), evict more aggressively until back under the
	// soft watermark. Bounded loop — runs at most a couple of
	// iterations even at pathological growth.
	for len(primary) >= RoutingTableHardCap {
		extraEvict := len(primary) - RoutingTableSoftWatermark
		if extraEvict < 1 {
			extraEvict = 1
		}
		evictOldest(primary, touched, extraEvict, evicting)
		*evictedTotal += uint64(extraEvict)
	}
}

// evictOldest removes the n entries with the smallest touch sequence from
// primary (and their touched entries). Keys missing from touched sort as 0
// (oldest).
func evictOldest[K comparable, V any](primary map[K]V, touched map[K]uint64, n int, evicting func(K)) {
	type cand struct {
		key K
		at  uint64
	}
	candidates := make([]cand, 0, len(primary))
	for k := range primary {
		candidates = append(candidates, cand{key: k, at: touched[k]})
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].at < candidates[j].at
	})
	if n > len(candidates) {
		n = len(candidates)
	}
	for _, c := range candidates[:n] {
		evicting(c.key)
		delete(primary, c.key)
		delete(touched, c.key)
	}
}

// RegisteredDirSpec describes a directory-registered cartridge in a roster sync.
// Mirrors the parameters of RegisterCartridgeDir so a caller can describe the
// full desired registered-dir set without reaching into host internals.
type RegisteredDirSpec struct {
	EntryPoint string
	// Interpreter is the interpreter its install recorded for a script entry
	// (DiscoveredCartridge's Interpreter); empty for none.
	Interpreter string
	VersionDir  string
	Id          string
	Channel     CartridgeChannel
	RegistryURL *string
	Version     string
	CapGroups   []CapGroup
	// Sha256 is the SHA-256 of the directory, part of the cartridge's
	// identity: the same version with other bytes is another cartridge.
	Sha256 string
	// Bundled says that it is a bundled cartridge, whose directory is held to
	// Sha256 each time it is started.
	Bundled bool
	// FilesGone says that its folder holds other files by now, those of an update
	// that has not greeted yet, or is gone: a process it has goes on being
	// called, and none is started for it.
	FilesGone bool
}

// Address is the cartridge's full identity.
func (s *RegisteredDirSpec) Address() CartridgeAddress {
	return CartridgeAddress{RegistryURL: s.RegistryURL, Channel: s.Channel, Id: s.Id, Version: s.Version, Sha256: s.Sha256}
}

// Roster is what one discovery found, whole: everything installed, each
// attached or with why it is not. A host takes it in place of the one before
// (CartridgeHost.TakeRoster, CartridgeProcessHandle.SyncRoster).
type Roster struct {
	// Attached are the cartridges the host attaches, started when they are
	// called.
	Attached []RegisteredDirSpec
	// Refused is each one refused or held back: never started, and announced with
	// why.
	Refused []RefusedCartridge
}

// RefusedCartridge is an installed cartridge that is refused or held back.
type RefusedCartridge struct {
	// Record is what is announced of it, with its AttachmentError.
	Record InstalledCartridgeRecord
	// VersionDir is its folder, which tells it from a copy: both have one address.
	VersionDir string
}

// RosterOf is the roster of what a discovery found.
func RosterOf(discovered []DiscoveredCartridge) Roster {
	var roster Roster
	for _, found := range discovered {
		if found.Kind == DiscoveredCartridgeDirectory {
			roster.Attached = append(roster.Attached, RegisteredDirSpec{
				EntryPoint:  found.EntryPoint,
				Interpreter: found.Interpreter,
				VersionDir:  found.VersionDir,
				Id:          found.Id,
				Channel:     found.Channel,
				RegistryURL: found.RegistryURL,
				Version:     found.Version,
				CapGroups:   found.CapGroups,
				Sha256:      found.Sha256,
				Bundled:     found.Bundled,
				FilesGone:   found.filesGone,
			})
			continue
		}
		roster.Refused = append(roster.Refused, RefusedCartridge{VersionDir: found.VersionDir, Record: InstalledCartridgeRecord{
			RegistryURL:     found.RegistryURL,
			Channel:         string(found.Channel),
			Id:              found.Id,
			Version:         found.Version,
			Sha256:          found.Sha256,
			AttachmentError: found.Error,
			DeclaredCaps:    found.DeclaredCaps,
		}})
	}
	return roster
}

// hostCommand is a command applied inside the Run loop: a roster to take, or, when
// there is none, to try again the cartridges whose start failed, only one or all.
type hostCommand struct {
	roster *Roster
	only   *CartridgeAddress
}

// CartridgeProcessHandle is a thread-safe handle for sending commands to a
// running CartridgeHost. Obtained via ProcessHandle() before calling Run().
type CartridgeProcessHandle struct {
	host *CartridgeHost
}

// ProcessHandle returns a handle for sending commands (e.g. SyncRoster) to this
// host while its Run loop is executing.
func (h *CartridgeHost) ProcessHandle() *CartridgeProcessHandle {
	return &CartridgeProcessHandle{host: h}
}

// SyncRoster replaces everything the host holds of the installed cartridges
// (see syncRoster). Blocks until the command is accepted by the Run loop, or the
// host has ended.
func (p *CartridgeProcessHandle) SyncRoster(roster Roster) {
	p.send(hostCommand{roster: &roster})
}

// TryAgain starts at once the cartridge of this identity, or every one when only is
// nil, whose last start failed and that nothing else refuses. Until that start has
// ended it stays not in use, with why, and calls that come are kept; then it is
// used, or refused anew. It does nothing to any other cartridge. Blocks as
// SyncRoster does.
func (p *CartridgeProcessHandle) TryAgain(only *CartridgeAddress) {
	p.send(hostCommand{only: only})
}

func (p *CartridgeProcessHandle) send(command hostCommand) {
	select {
	case p.host.commandCh <- command:
	case <-p.host.ended:
	}
}

// Runs reports whether the cartridge of this identity has a process.
func (p *CartridgeProcessHandle) Runs(cartridge CartridgeAddress) bool {
	p.host.mu.Lock()
	defer p.host.mu.Unlock()
	for _, c := range p.host.cartridges {
		if c.installedIdentity != nil && c.running() && cartridge.Names(c.installedIdentity) {
			return true
		}
	}
	return false
}

// TakeRoster gives a host that is not running yet what discovery found.
// CartridgeProcessHandle.SyncRoster gives it to a running one.
func (h *CartridgeHost) TakeRoster(roster Roster) {
	h.mu.Lock()
	out := h.out
	h.mu.Unlock()
	if out != nil {
		panic("BUG: TakeRoster on a running host; its handle's SyncRoster gives it a roster in its own loop")
	}
	h.syncRoster(roster, nil)
}

// HostProtocolStats is the host runtime's protocol observability snapshot
// (L8): per-reason drop counters and routing-table sizes. Field names are
// the mirror contract. Mirrors Rust HostProtocolStats / Swift's
// HostProtocolStats.
type HostProtocolStats struct {
	Drops DropSnapshot `json:"drops"`
	// Stragglers are benign post-terminal frames — the expected teardown
	// crossing, counted per frame type. Separate from Drops: nothing went
	// wrong.
	Stragglers            StragglerSnapshot `json:"stragglers"`
	OutgoingRids          int               `json:"outgoing_rids"`
	IncomingRxids         int               `json:"incoming_rxids"`
	IncomingToPeerRids    int               `json:"incoming_to_peer_rids"`
	OutgoingMaxSeq        int               `json:"outgoing_max_seq"`
	RoutingGcRunsTotal    uint64            `json:"routing_gc_runs_total"`
	RoutingGcEvictedTotal uint64            `json:"routing_gc_evicted_total"`
}

// ProtocolStats returns the protocol observability snapshot (L8): drop
// counters and routing-table sizes for this host.
func (h *CartridgeHost) ProtocolStats() HostProtocolStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.protocolStatsLocked()
}

// protocolStatsLocked builds the snapshot. Caller must hold h.mu.
func (h *CartridgeHost) protocolStatsLocked() HostProtocolStats {
	return HostProtocolStats{
		Drops:                 h.drops.Snapshot(),
		Stragglers:            h.stragglers.Snapshot(),
		OutgoingRids:          len(h.outgoingRids),
		IncomingRxids:         len(h.incomingRxids),
		IncomingToPeerRids:    len(h.incomingToPeerRids),
		OutgoingMaxSeq:        len(h.outgoingMaxSeq),
		RoutingGcRunsTotal:    h.routingGcRunsTotal,
		RoutingGcEvictedTotal: h.routingGcEvictedTotal,
	}
}

// installedCartridgeRecordFromBinary builds the install identity for a
// cartridge registered by binary path (on-demand spawn). The identity tuple
// (registry_url, channel, id, version) comes from the cartridge's manifest
// (supplied by the caller — the binary path has no bearing on them); the
// sha256 is taken over the binary bytes. Mirrors the reference
// installed_cartridge_record_from_binary. Returns nil if the binary is
// unreadable (the cartridge is then dropped from advertisement rather than
// advertised without a resolvable identity).
func installedCartridgeRecordFromBinary(path, name, version string, channel CartridgeChannel, registryURL *string) *InstalledCartridgeRecord {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	digest := sha256.Sum256(data)
	return &InstalledCartridgeRecord{
		RegistryURL: registryURL,
		Id:          name,
		Channel:     string(channel),
		Version:     version,
		Sha256:      hex.EncodeToString(digest[:]),
	}
}

// RegisterCartridge registers a cartridge binary for on-demand spawning.
// The cartridge is not spawned until a REQ arrives for one of its caps.
//
// The install identity is stamped from the binary: (name, version, channel,
// registryURL) come from the cartridge's own manifest and the sha256 is over
// the binary bytes. Mirrors the reference register_cartridge /
// new_registered_binary — advertisement is identity-gated, so a cartridge with
// no resolvable identity is dropped from every RelayNotify, never silently
// advertised under a synthetic id.
//
// capGroups is the cartridge's manifest cap-group structure (captured at
// probe-time HELLO during discovery); the flat cap-URN routing view is derived
// from it, so no parallel knownCaps list is kept.
func (h *CartridgeHost) RegisterCartridge(path, name, version string, channel CartridgeChannel, registryURL *string, capGroups []CapGroup) {
	h.mu.Lock()
	defer h.mu.Unlock()

	cartridge := &ManagedCartridge{
		path:              path,
		capGroups:         capGroups,
		hosted:            decided(model.HostedTaken(true)),
		limits:            DefaultLimits(),
		installedIdentity: installedCartridgeRecordFromBinary(path, name, version, channel, registryURL),
		pendingHeartbeats: make(map[string]time.Time),
		poolStates:        make(PoolStates),
		pendingDesired:    make(DesiredCapacities),
	}
	h.cartridges = append(h.cartridges, cartridge)
	h.refuseTwinsLocked(h.out)
}

// RegisterCartridgeDir registers a cartridge discovered as a version directory
// for on-demand spawning, stamping its full (registry_url, channel, id,
// version) identity so it appears in the engine's RelayNotify with the
// (registry, channel) provenance preserved end-to-end. The cartridge is not
// spawned until a REQ arrives for one of its caps; its cap_groups (already
// probed during discovery) are registered into the cap table immediately.
//
// The directory's hash is the one discovery took (spec.Sha256), or, for a
// bundled cartridge (spec.Bundled), the one its build's signed bundle
// manifest records, which its directory is held to each time the cartridge is
// started (startHosted).
func (h *CartridgeHost) RegisterCartridgeDir(spec RegisteredDirSpec) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.registerCartridgeDirLocked(spec)
	h.refuseTwinsLocked(h.out)
}

func (h *CartridgeHost) registerCartridgeDirLocked(spec RegisteredDirSpec) {
	if spec.Sha256 == "" {
		panic(fmt.Sprintf("BUG: cartridge '%s' at '%s' is registered without the hash of its directory, which is part of its identity", spec.Id, spec.VersionDir))
	}
	h.cartridges = append(h.cartridges, &ManagedCartridge{
		path:              spec.EntryPoint,
		interpreter:       spec.Interpreter,
		cartridgeDir:      spec.VersionDir,
		capGroups:         spec.CapGroups,
		hosted:            decided(model.HostedTaken(true)),
		limits:            DefaultLimits(),
		pendingHeartbeats: make(map[string]time.Time),
		poolStates:        make(PoolStates),
		pendingDesired:    make(DesiredCapacities),
		bundled:           spec.Bundled,
		filesGone:         spec.FilesGone,
		installedIdentity: &InstalledCartridgeRecord{
			RegistryURL: spec.RegistryURL,
			Id:          spec.Id,
			Channel:     string(spec.Channel),
			Version:     spec.Version,
			Sha256:      spec.Sha256,
		},
	})
}

// installedCartridgeRecordFromManifest builds the install identity for a
// cartridge attached over raw streams (no on-disk anchor: the
// dev/host-embedded/interop path).
//
// Advertisement is identity-gated — a cartridge with no installedIdentity is
// silently dropped from every RelayNotify (see buildInstalledCartridgeIdentities),
// so an attached cartridge MUST carry a resolvable identity or the host
// advertises an empty inventory and the engine can never route to it. An
// attached cartridge has already completed HELLO + identity verification by the
// time this is called; its identity is
// sourced from the manifest it sent during HELLO (the same
// (registry_url, channel, id, version) tuple a registered install carries), with
// the sha256 taken over the manifest bytes (the only stable artefact available
// without a file on disk). Mirrors the reference
// installed_cartridge_record_from_manifest. Returns nil if the manifest does not
// parse, or declares a cap definition that breaks a definition rule (the
// caller still attaches; the record is honestly absent): an identity is not
// made out of a manifest nobody could take.
func installedCartridgeRecordFromManifest(manifest []byte) *InstalledCartridgeRecord {
	parsed, err := CapManifestFromAdvertised(manifest)
	if err != nil {
		return nil
	}
	digest := sha256.Sum256(manifest)
	return &InstalledCartridgeRecord{
		RegistryURL: parsed.RegistryURL,
		Id:          parsed.Name,
		Channel:     parsed.Channel,
		Version:     parsed.Version,
		Sha256:      hex.EncodeToString(digest[:]),
	}
}

// ApplyDesiredCapacities validates and delivers operator `configured`
// values for one cartridge's pools. The heartbeat is the config channel:
// values are queued on the cartridge and ride an IMMEDIATE out-of-cycle
// probe when the process is running; a cold cartridge keeps them queued
// for delivery at attach time. Validated hard against the cartridge's
// last-known pool map: an unknown cartridge or pool name is refused with
// the offender named, and nothing is queued. (matches Rust
// apply_desired_capacities)
func (h *CartridgeHost) ApplyDesiredCapacities(cartridgeID string, desired DesiredCapacities) error {
	h.mu.Lock()
	idx := -1
	for i, cartridge := range h.cartridges {
		if cartridge.retired() || cartridge.installedIdentity == nil {
			continue
		}
		if cartridge.installedIdentity.Id != cartridgeID {
			continue
		}
		if idx != -1 {
			h.mu.Unlock()
			return fmt.Errorf("cartridge id '%s' is ambiguous on this host", cartridgeID)
		}
		idx = i
	}
	if idx == -1 {
		h.mu.Unlock()
		return fmt.Errorf("desired capacities address cartridge '%s', which this host does not carry", cartridgeID)
	}
	cartridge := h.cartridges[idx]
	for pool := range desired {
		if _, ok := cartridge.poolStates[pool]; !ok {
			h.mu.Unlock()
			return fmt.Errorf("desired capacities name pool '%s', which cartridge '%s' does not declare", pool, cartridgeID)
		}
	}
	for pool, configured := range desired {
		cartridge.pendingDesired[pool] = configured
	}
	// Immediate out-of-cycle probe when the process is up; a cold
	// cartridge keeps the values queued for the attach-time probe.
	var probe *Frame
	if cartridge.running() {
		probeID := NewMessageIdRandom()
		probe = NewHeartbeatWithDesired(probeID, cartridge.pendingDesired)
		cartridge.pendingDesired = make(DesiredCapacities)
		cartridge.pendingHeartbeats[probeID.ToString()] = time.Now()
	}
	h.mu.Unlock()
	if probe != nil {
		return h.sendToCartridge(idx, probe)
	}
	return nil
}

// AttachCartridge attaches a pre-connected cartridge (already running).
// Performs HELLO handshake immediately and returns the cartridge index.
func (h *CartridgeHost) AttachCartridge(cartridgeRead io.Reader, cartridgeWrite io.Writer) (int, error) {
	reader := NewFrameReader(cartridgeRead)
	writer := NewFrameWriter(cartridgeWrite)

	manifest, limits, poolStates, err := HandshakeInitiate(reader, writer)
	if err != nil {
		return -1, fmt.Errorf("handshake failed: %w", err)
	}

	reader.SetLimits(limits)
	writer.SetLimits(limits)

	capGroups, err := parseCapGroupsFromManifest(manifest)
	if err != nil {
		return -1, fmt.Errorf("failed to parse manifest: %w", err)
	}

	// Verify identity — proves the protocol stack works end-to-end before
	// the cartridge is considered live. Mirrors Rust attach_cartridge,
	// which runs verify_identity after the manifest parse and before the
	// cartridge is recorded as running. A failure rejects the cartridge:
	// it is never appended to the host and the error is returned.
	if err := VerifyIdentity(reader, writer); err != nil {
		return -1, fmt.Errorf("Identity verification failed: %w", err)
	}

	h.mu.Lock()
	cartridgeIdx := len(h.cartridges)

	cartridge := &ManagedCartridge{
		hosted: decided(model.HostedTaken(true)),
		// Derive the install identity from the HELLO manifest. Advertisement
		// is identity-gated, so without this the attached cartridge is
		// silently excluded from every RelayNotify and the engine can never
		// route to it (the dev/interop relay path).
		installedIdentity: installedCartridgeRecordFromManifest(manifest),
		pendingHeartbeats: make(map[string]time.Time),
		pendingDesired:    make(DesiredCapacities),
	}
	h.cartridges = append(h.cartridges, cartridge)
	// It comes started and checked: its start is over, and no call waited.
	// The identity check above is the only request a cartridge serves before
	// its policy; it is given the policy before anything is routed.
	h.hostedOnLocked(cartridgeIdx, model.HostedEventCall{}, h.out)
	h.hostedOnLocked(cartridgeIdx, model.HostedEventStarted{Kept: nat(0)}, h.out)
	h.takeProcessLocked(cartridgeIdx, &cartridgeProcess{
		reader: reader, writer: writer,
		manifest: manifest, limits: limits, poolStates: poolStates, capGroups: capGroups,
	}, 0)
	h.refuseTwinsLocked(h.out)
	h.rebuildCapabilities()
	h.mu.Unlock()

	return cartridgeIdx, nil
}

// SetPolicy gives this host its policy (12.2 §Policy) and passes it to every
// cartridge it has connected. A host behind a relay is given it by the
// switch's Policy frames instead; this is for the builder of a host that is
// told directly, before or instead of a relay.
func (h *CartridgeHost) SetPolicy(policy HostPolicy) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.setPolicyLocked(policy)
}

func (h *CartridgeHost) setPolicyLocked(policy HostPolicy) {
	h.policy = &policy
	for idx := range h.cartridges {
		h.givePolicyLocked(idx)
	}
}

// givePolicyLocked sends the current policy to one connected cartridge.
// Nothing to send before the host has one; a cartridge not connected has no
// writer and is given it when it connects.
func (h *CartridgeHost) givePolicyLocked(cartridgeIdx int) {
	if h.policy == nil {
		return
	}
	process := h.cartridges[cartridgeIdx].process
	if process == nil {
		return
	}
	process.writerCh <- NewPolicyFrame(*h.policy)
}

// Capabilities returns the aggregate capabilities of all running cartridges as JSON.
func (h *CartridgeHost) Capabilities() []byte {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.capabilities
}

// relayOutbound is an async sink for frames the host sends to the relay. A
// dedicated writer goroutine drains the buffered channel, so the host event
// loop never blocks on relay-read backpressure when it publishes a frame
// (errors, forwarded cartridge frames, RelayNotify inventory). This mirrors the
// reference runtime's unbounded `outbound_tx` mpsc channel — decoupling event
// processing from relay write latency keeps frame ordering deterministic and
// prevents head-of-line blocking from perturbing request/death routing.
type relayOutbound struct {
	ch chan *Frame
}

// WriteFrame enqueues a frame for the relay. Drops the frame only if the writer
// goroutine has already exited (relay closed) — there is nothing to send to.
func (o *relayOutbound) WriteFrame(frame *Frame) {
	if o == nil {
		panic(fmt.Sprintf("BUG: a %v frame for the relay of a host that has none: nothing can be under way before Run", frame.FrameType))
	}
	defer func() { _ = recover() }() // send on closed channel after relay teardown
	o.ch <- frame
}

// Run runs the main event loop, reading from relay and cartridges.
// Blocks until relay closes or a fatal error occurs.
func (h *CartridgeHost) Run(relayRead io.Reader, relayWrite io.Writer, resourceFn func() []byte) error {
	relayReader := NewFrameReader(relayRead)
	relayWriter := NewFrameWriter(relayWrite)

	relayCh := make(chan *Frame, 64)
	relayDone := make(chan error, 1)
	go func() {
		for {
			frame, err := relayReader.ReadFrame()
			if err != nil {
				if err == io.EOF {
					relayDone <- nil
				} else {
					relayDone <- err
				}
				close(relayCh)
				return
			}
			relayCh <- frame
		}
	}()

	// Async outbound writer: drains queued frames to the relay so the event
	// loop never blocks behind a slow relay reader.
	out := &relayOutbound{ch: make(chan *Frame, 256)}
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for frame := range out.ch {
			if err := relayWriter.WriteFrame(frame); err != nil {
				// Relay closed mid-write. Drain remaining queued frames
				// without writing so WriteFrame senders never block, then
				// exit when the channel is closed at teardown.
				for range out.ch {
				}
				return
			}
		}
	}()

	// Send the initial RelayNotify so the relay/engine knows about
	// pre-registered cartridges (and an empty inventory when none are
	// registered yet), exactly like the reference run loop. Without this
	// a SyncRoster-added cartridge would be the engine's FIRST
	// RelayNotify, hiding the "absent → present" transition.
	h.mu.Lock()
	h.out = out
	h.rebuildCapabilitiesLocked(out)
	h.mu.Unlock()

	// Periodic RelayNotify republish. The initial advertisement above (and
	// the one the RelaySlave injects on connect) is consumed by the relay
	// switch during its identity-verification handshake, so the engine only
	// learns the live inventory from a RelayNotify republished *after* the
	// switch finishes initializing. Republishing on a timer guarantees one
	// lands post-handshake (and keeps request/heartbeat stats fresh
	// thereafter). Only fires when a cartridge is running, keeping idle hosts
	// quiet. Mirrors the reference run loop's stats_interval
	// (capdag/src/bifaci/host_runtime.rs).
	statsTicker := time.NewTicker(2 * time.Second)
	defer statsTicker.Stop()

	for {
		select {
		case frame, ok := <-relayCh:
			if !ok {
				err := <-relayDone
				h.endAll()
				close(out.ch)
				<-writerDone
				return err
			}
			if ferr := h.handleRelayFrame(frame, out); ferr != nil {
				h.endAll()
				close(out.ch)
				<-writerDone
				return ferr
			}

		case event := <-h.eventCh:
			h.handleEvent(event, out)

		case cmd := <-h.commandCh:
			if cmd.roster != nil {
				h.syncRoster(*cmd.roster, out)
			} else {
				h.tryAgain(cmd.only, out)
			}

		case <-statsTicker.C:
			h.mu.Lock()
			h.expireDrainsLocked(time.Now(), out)
			anyRunning := false
			for _, c := range h.cartridges {
				anyRunning = anyRunning || c.running()
			}
			if anyRunning {
				h.rebuildCapabilitiesLocked(out)
			}
			h.mu.Unlock()
		}
	}
}

// handleEvent takes an event of a cartridge: a frame, its death, or the end of
// its start. One of a process the cartridge no longer has is nobody's.
func (h *CartridgeHost) handleEvent(event cartridgeEvent, out *relayOutbound) {
	h.mu.Lock()
	if event.started != nil {
		h.startEndedLocked(event.cartridgeIdx, event.started, out)
		h.mu.Unlock()
		return
	}
	isCurrent := event.cartridgeIdx >= 0 && event.cartridgeIdx < len(h.cartridges) &&
		h.cartridges[event.cartridgeIdx].generation == event.generation
	h.mu.Unlock()
	if !isCurrent {
		return
	}
	if event.isDeath {
		h.handleCartridgeDeath(event.cartridgeIdx, event.generation, event.streamEnd, out)
	} else if event.frame != nil {
		h.handleCartridgeFrame(event.cartridgeIdx, event.frame, out)
	}
}

// syncRoster makes what a look at the installed cartridges came to what this
// host holds, whole and in one step, and announces it once. An installed
// cartridge is the same one when its full identity, its directory and its bytes
// are: the same version with other bytes is another, which is started anew
// while the old one finishes its calls.
//
// A cartridge that may be used is attached, and keeps a process it has; one that
// was refused may be started again, unless its last start failed: that stays so,
// with why, until it is tried again (tryAgain). One that may not be used takes no new call
// and stops when its last has ended, a disabled one at once. One that is gone
// does the same and leaves the announcement. Only cartridges registered from a
// directory take part; attached connections do not.
func (h *CartridgeHost) syncRoster(roster Roster, out *relayOutbound) {
	h.mu.Lock()
	defer h.mu.Unlock()

	type rosterKey struct {
		identity string
		dir      string
	}
	usable := make(map[rosterKey]*RegisteredDirSpec, len(roster.Attached))
	for i := range roster.Attached {
		spec := &roster.Attached[i]
		usable[rosterKey{spec.Address().String(), spec.VersionDir}] = spec
	}
	refused := make(map[rosterKey]*InstalledCartridgeRecord, len(roster.Refused))
	for i := range roster.Refused {
		record := &roster.Refused[i].Record
		if record.AttachmentError == nil {
			panic(fmt.Sprintf("BUG: cartridge %s is refused in the roster without why", CartridgeAddressOf(record)))
		}
		refused[rosterKey{CartridgeAddressOf(record).String(), roster.Refused[i].VersionDir}] = record
	}

	held := make(map[rosterKey]struct{})
	shown := make(map[rosterKey]struct{})
	for idx, cartridge := range h.cartridges {
		if cartridge.installedIdentity == nil || cartridge.cartridgeDir == "" {
			continue
		}
		key := rosterKey{CartridgeAddressOf(cartridge.installedIdentity).String(), cartridge.cartridgeDir}
		if spec, ok := usable[key]; ok {
			held[key] = struct{}{}
			// How it is started is in its cartridge.json, which its identity
			// leaves out: its next start is as it is installed now.
			cartridge.path, cartridge.interpreter, cartridge.filesGone = spec.EntryPoint, spec.Interpreter, spec.FilesGone
			if !cartridge.running() {
				cartridge.capGroups = spec.CapGroups
			}
			// One refused as a twin is attached again when its twin has gone
			// (refuseTwinsLocked).
			if !cartridge.attached() && (cartridge.retired() || !cartridge.twin) {
				cartridge.twin = false
				cartridge.refusedFor(nil)
				h.hostedOnLocked(idx, model.HostedEventAttach{}, out)
			}
			continue
		}
		if record, ok := refused[key]; ok {
			shown[key] = struct{}{}
			cartridge.twin = false
			cartridge.refusedFor(record.AttachmentError)
			h.hostedOnLocked(idx, model.HostedEventRefuse{
				AtOnce: record.AttachmentError.Kind == CartridgeAttachmentErrorKindDisabled,
			}, out)
			continue
		}
		if !cartridge.retired() {
			h.hostedOnLocked(idx, model.HostedEventRetire{}, out)
		}
	}
	for i := range roster.Attached {
		spec := &roster.Attached[i]
		if _, ok := held[rosterKey{spec.Address().String(), spec.VersionDir}]; !ok {
			h.registerCartridgeDirLocked(*spec)
		}
	}
	h.refused = nil
	for _, each := range roster.Refused {
		if _, ok := shown[rosterKey{CartridgeAddressOf(&each.Record).String(), each.VersionDir}]; !ok {
			h.refused = append(h.refused, each.Record)
		}
	}
	h.discovered = true
	h.refuseTwinsLocked(out)
	h.rebuildCapabilitiesLocked(out)
}

// tryAgain starts the cartridges whose last start failed (see
// CartridgeProcessHandle.TryAgain). It announces nothing: what each start comes to is
// announced when it ends.
func (h *CartridgeHost) tryAgain(only *CartridgeAddress, out *relayOutbound) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for idx, cartridge := range h.cartridges {
		if only != nil && (cartridge.installedIdentity == nil || !only.Names(cartridge.installedIdentity)) {
			continue
		}
		if cartridge.filesGone {
			// Its directory holds the files of another by now.
			continue
		}
		if _, starts := h.hostedOnLocked(idx, model.HostedEventAgain{}, out).(model.HostedActStart); starts {
			h.beginStartLocked(idx)
		}
	}
}

// calledLocked is the cartridge a call naming target is for: the attached one,
// which a refused or retired artifact of the same identity does not shut out;
// else one that is refused, else one that is retired, for what the call is told
// (unusable). Two artifacts of one identity are never both attached. -1 when the
// host holds none. Caller holds h.mu.
func (h *CartridgeHost) calledLocked(target CartridgeAddress) int {
	refused, retired := -1, -1
	for idx, c := range h.cartridges {
		if c.installedIdentity == nil || !target.Names(c.installedIdentity) {
			continue
		}
		switch {
		case c.attached():
			return idx
		case !c.retired():
			if refused < 0 {
				refused = idx
			}
		case retired < 0:
			retired = idx
		}
	}
	if refused >= 0 {
		return refused
	}
	return retired
}

// handleRelayFrame routes an incoming frame from the relay to the
// correct cartridge. Mirrors the Rust `handle_relay_frame` design
// in capdag/src/bifaci/host_runtime.rs.
//
// PATH B (REQ from relay): cap dispatch picks a cartridge, the
// (XID, RID) → cartridge_idx mapping is recorded in
// `incomingRxids`, and the frame is forwarded to the cartridge
// (still carrying the XID).
//
// PATH C (continuation frames from relay): route by checking
// `incomingRxids[(xid, rid)]` first (request body phase) and
// falling back to `outgoingRids[rid]` (peer response phase). For
// self-loop peer requests the same RID exists in both maps; the
// XID disambiguates because the body's END (which removes
// `incomingRxids[(xid, rid)]`) always precedes the peer response's
// frames on a single ordered relay socket.
func (h *CartridgeHost) handleRelayFrame(frame *Frame, relayWriter *relayOutbound) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	switch frame.FrameType {
	case FrameTypeReq:
		// All frames from the relay carry an XID assigned by the
		// RelaySwitch. Cartridge-bound REQs without one are a
		// protocol error from upstream.
		if frame.RoutingId == nil {
			return fmt.Errorf("REQ from relay missing XID — RelaySwitch must stamp routing_id")
		}
		xid := *frame.RoutingId

		capUrn := ""
		if frame.Cap != nil {
			capUrn = *frame.Cap
		}

		// Nothing is routed before the host has a policy to give the
		// cartridge first (12.2 §Policy). The switch sends one before
		// anything else, so this is a peer that skipped it.
		if h.policy == nil {
			errFrame := NewErr(frame.Id, "PROTOCOL_VIOLATION", AttributionClassInternal,
				fmt.Sprintf("request for '%s' reached a host that has not been given a policy; the switch sends Policy before it routes anything", capUrn), nil)
			errFrame.RoutingId = frame.RoutingId
			relayWriter.WriteFrame(errFrame)
			h.noteReleasedRid(frame.Id.ToString())
			return nil
		}

		// The switch names the cartridge every call is addressed to, by its
		// full identity, the identity probe included; the host delivers the
		// call there and chooses nothing of its own. A REQ naming none, or
		// naming one in words that are no address, did not come from a
		// switch: it is refused and routed nowhere.
		target, named, err := takeTargetCartridge(frame)
		if err != nil || !named {
			why := fmt.Sprintf("names no cartridge ('%s')", TargetCartridgeMeta)
			if err != nil {
				why = err.Error()
			}
			errFrame := NewErr(frame.Id, "PROTOCOL_VIOLATION", AttributionClassInternal,
				fmt.Sprintf("request for '%s' %s: the switch addresses every call to its cartridge", capUrn, why), nil)
			errFrame.RoutingId = frame.RoutingId
			relayWriter.WriteFrame(errFrame)
			h.noteReleasedRid(frame.Id.ToString())
			return nil
		}

		cartridgeIdx := h.calledLocked(target)
		refuse := func(code, message string) error {
			errFrame := NewErr(frame.Id, code, AttributionClassEnvironment, message, nil)
			errFrame.RoutingId = frame.RoutingId
			relayWriter.WriteFrame(errFrame)
			// The call has ended: the rest of its frames are stragglers.
			h.noteReleasedRid(frame.Id.ToString())
			return nil
		}
		if cartridgeIdx < 0 {
			// One the last roster refuses, and that was never taken up, is
			// told why as well.
			for i := range h.refused {
				if target.Names(&h.refused[i]) {
					return refuse(refusalSaid(h.refused[i].AttachmentError))
				}
			}
			return refuse("CARTRIDGE_NOT_FOUND", fmt.Sprintf("Cartridge '%s' not found on this host", target))
		}
		if called := h.cartridges[cartridgeIdx]; called.inUse() && called.filesGone && !called.running() {
			// It would have to be started, and its files are not there: the call
			// is not kept for the update, which is another cartridge.
			return refuse("CARTRIDGE_UNAVAILABLE", fmt.Sprintf("%s %s is being replaced by an update. Try again in a moment.",
				called.installedIdentity.Id, called.installedIdentity.Version))
		}
		act := h.hostedOnLocked(cartridgeIdx, model.HostedEventCall{}, relayWriter)
		if _, refused := act.(model.HostedActRefuseCall); refused {
			return refuse(h.cartridges[cartridgeIdx].unusable())
		}
		if _, starts := act.(model.HostedActStart); starts {
			h.beginStartLocked(cartridgeIdx)
		}

		// Record (XID, RID) → cartridge for routing the request
		// body's continuation frames. The cartridge receives the
		// REQ with XID intact so its response frames carry the
		// same XID back to the relay.
		key := makeRxidKey(xid, frame.Id)
		h.incomingRxids[key] = incomingRoute{
			cartridgeIdx: cartridgeIdx,
			xid:          xid,
			rid:          frame.Id,
		}
		h.touchIncomingRxid(key)
		h.gcRoutingTablesIfNeeded()
		if err := h.sendToCartridge(cartridgeIdx, frame); err != nil {
			// Cartridge died between dispatch and delivery. Synthesize
			// a terminal ERR back to the relay so the engine doesn't
			// wait forever, and tear down the routing entry we just
			// created — `handleCartridgeDeath` won't see it because
			// the death event may already have been processed.
			// Mirrors Rust host_runtime.rs:1438.
			h.callEndedLocked(key, relayWriter)
			h.releaseIncomingLocked(key)
			// A dead cartridge process is a runtime-environment failure —
			// Environment (docs/failure-taxonomy.md).
			errFrame := NewErr(frame.Id, "CARTRIDGE_DIED", AttributionClassEnvironment, err.Error(), nil)
			errFrame.RoutingId = frame.RoutingId
			relayWriter.WriteFrame(errFrame)
		}

	case FrameTypeStreamStart, FrameTypeChunk, FrameTypeStreamEnd, FrameTypeEnd, FrameTypeErr, FrameTypeCredit:
		// Continuation frame from the relay. CREDIT rides the same route
		// as data continuations (protocol v4, L11): it targets whichever
		// cartridge is sending the credited stream — the handler
		// cartridge for a normal request (via incomingRxids) or the
		// requester cartridge for a peer call's argument streams (via
		// outgoingRids). Two possibilities for data/terminal frames:
		//   1. Body phase — `incomingRxids[(xid, rid)]` says which
		//      cartridge is handling the original request. Body END no
		//      longer drops the entry (v4) — see incomingBodyDone below.
		//   2. Response phase — `outgoingRids[rid]` says which
		//      cartridge sent the peer REQ; the relay is now
		//      delivering the response back. END/ERR here marks
		//      the end of the response and drops the entry.
		//
		// MUST have XID. Frames from the relay without XID are a
		// protocol violation upstream.
		if frame.RoutingId == nil {
			return fmt.Errorf("%v from relay missing XID — all frames from relay must have XID", frame.FrameType)
		}
		xid := *frame.RoutingId
		key := makeRxidKey(xid, frame.Id)

		// Route selection:
		//   - CREDIT routes by its mandatory direction (L11): a
		//     `response` grant credits the HANDLER's output → incoming
		//     side; a `request` grant credits the REQUESTER's argument
		//     streams → outgoing side. The (xid, rid) key alone cannot
		//     distinguish these for self-loop peer calls.
		//   - Data/terminal frames prefer the incoming side while the
		//     request body is still flowing; after body END they are
		//     self-loop peer responses and fall through to outgoing.
		var preferIncoming bool
		if frame.FrameType == FrameTypeCredit {
			dir := frame.CreditDirectionValue()
			if dir == nil {
				// Dropped: v4 requires credit_dir on every CREDIT frame —
				// never a silent loss (no_route, L6/L8).
				h.drops.Record(DropReasonNoRoute, frame.FrameType)
				return nil
			}
			preferIncoming = *dir == CreditDirectionResponse
		} else {
			_, bodyDone := h.incomingBodyDone[key]
			preferIncoming = !bodyDone
		}

		var (
			cartridgeIdx      int
			routedViaIncoming bool
			haveRoute         bool
		)
		if preferIncoming {
			if route, ok := h.incomingRxids[key]; ok {
				h.touchIncomingRxid(key)
				cartridgeIdx = route.cartridgeIdx
				routedViaIncoming = true
				haveRoute = true
			}
		}
		if !haveRoute {
			if route, ok := h.outgoingRids[frame.Id.ToString()]; ok {
				h.touchOutgoingRid(frame.Id.ToString())
				cartridgeIdx = route.cartridgeIdx
				routedViaIncoming = false
				haveRoute = true
			}
		}
		if !haveRoute {
			// Fallback: no outgoing entry, so this cannot be a
			// self-loop peer response — route to the handler even
			// post-body-END (defensive; normal requests only ever
			// see CREDIT here, handled above).
			if route, ok := h.incomingRxids[key]; ok {
				h.touchIncomingRxid(key)
				cartridgeIdx = route.cartridgeIdx
				routedViaIncoming = true
				haveRoute = true
			}
		}
		if !haveRoute {
			// Discriminate the teardown race from real routing loss: a
			// RID released by an observed terminal is a BENIGN
			// post-terminal straggler (the ordinary END/Credit race —
			// nothing went wrong, counted separately from drops); a
			// RID this host never routed is a genuine anomaly
			// (no_route drop). Counted either way (L6/L8), never a
			// silent loss — and never conflated.
			h.accountUnroutedFrame(frame)
			return nil
		}

		isTerminal := frame.FrameType.IsTerminal()

		if err := h.sendToCartridge(cartridgeIdx, frame); err != nil {
			// Cartridge died while we were routing a body- or
			// response-phase continuation. Synthesize a terminal
			// ERR so the engine sees a defined outcome rather than
			// silently losing the in-flight request. Tear down the
			// matching routing entry whether or not this frame was
			// itself terminal — there is nothing left to route.
			// Mirrors Rust host_runtime.rs:1438-1465.
			if routedViaIncoming {
				h.callEndedLocked(key, relayWriter)
				h.releaseIncomingLocked(key)
			} else {
				h.releaseOutgoingLocked(frame.Id.ToString())
			}
			errFrame := NewErr(frame.Id, "CARTRIDGE_DIED", AttributionClassEnvironment, err.Error(), nil)
			errFrame.RoutingId = frame.RoutingId
			relayWriter.WriteFrame(errFrame)
			return nil
		}

		// Terminal bookkeeping.
		//   - Via incomingRxids: the REQUEST BODY completed. The entry
		//     STAYS — the handler's response is still flowing and its
		//     output CREDIT grants route through it (v4). It is removed
		//     when the handler's response terminal passes outbound
		//     (handleCartridgeFrame) or on cartridge death.
		//   - Via outgoingRids: a peer RESPONSE completed — clean up.
		if isTerminal {
			if routedViaIncoming {
				if _, responseAlreadyDone := h.incomingResponseDone[key]; responseAlreadyDone {
					// Response already terminated (response-first
					// race): the request is fully over — release.
					h.releaseIncomingLocked(key)
				} else {
					h.incomingBodyDone[key] = struct{}{}
				}
			} else {
				// Peer response phase done. Drop the requester's
				// entry so the next REQ with the same RID
				// (extremely unlikely with UUIDs but possible
				// with deterministic id allocators) starts fresh.
				h.releaseOutgoingLocked(frame.Id.ToString())
			}
		}

	case FrameTypeCancel:
		if frame.RoutingId == nil {
			return fmt.Errorf("Cancel from relay missing XID — all frames from relay must have XID")
		}
		h.cancelLocked(frame, relayWriter)
		return nil

	case FrameTypeCloseStream:
		// The tap-off (15.2 §Runs Stop): told to the cartridge that handles
		// the request, which closes the request's live inputs and ends it
		// itself, later. Never cascaded, and no routing state changes. For a
		// call kept for a start it is kept with the call.
		if frame.RoutingId == nil {
			return fmt.Errorf("CloseStream from relay missing XID — all frames from relay must have XID")
		}
		key := makeRxidKey(*frame.RoutingId, frame.Id)
		if route, ok := h.incomingRxids[key]; ok {
			h.touchIncomingRxid(key)
			_ = h.sendToCartridge(route.cartridgeIdx, frame)
		}
		return nil

	case FrameTypeHeartbeat:
		// Engine-level heartbeat — not forwarded to cartridges.
		return nil

	case FrameTypeHello:
		return fmt.Errorf("unexpected HELLO from relay")

	case FrameTypeRelayNotify, FrameTypeRelayState:
		return fmt.Errorf("relay frame %v reached cartridge host", frame.FrameType)

	case FrameTypePolicy:
		// The switch's policy: keep it and pass it to every connected
		// cartridge; one connected later is given it then.
		policy, _, err := frame.HostPolicy()
		if err != nil {
			return fmt.Errorf("policy frame: %w", err)
		}
		h.setPolicyLocked(policy)
		return nil

	case FrameTypeLog:
		// LOG frames from peer responses — route to the cartridge
		// that made the peer request, identified by
		// `outgoingRids[rid]`. Mirrors Rust handling. LOG is a
		// best-effort side channel: if the requesting cartridge has
		// died, the LOG line is simply lost — no terminal ERR is
		// synthesized for a LOG, since LOG is not part of the
		// request-lifecycle frame set.
		if route, ok := h.outgoingRids[frame.Id.ToString()]; ok {
			_ = h.sendToCartridge(route.cartridgeIdx, frame)
		} else {
			// A LOG that crossed its peer request's terminal is a benign
			// straggler (never a drop); one for a RID never routed here
			// is a genuine no_route drop — counted, never silent (L8).
			h.accountUnroutedFrame(frame)
		}
		return nil
	}

	return nil
}

// handleCartridgeFrame processes a frame from a cartridge. Mirrors the
// Rust `handle_cartridge_frame` design in capdag/src/bifaci/host_runtime.rs.
//
// PATH A (REQ from cartridge — peer invoke): MUST NOT carry an XID
// (cartridges never assign XIDs; the RelaySwitch does). Recorded in
// `outgoingRids[rid]` so the eventual peer response can be routed
// back to the requesting cartridge. Forwarded as-is.
//
// PATH A (continuation frames from cartridge): forwarded as-is. No
// routing-table cleanup happens here — `incomingRxids` is cleared
// only when the request BODY's END arrives from the relay (in
// `handleRelayFrame`), because cartridge response END and relay
// body END race independently.
func (h *CartridgeHost) handleCartridgeFrame(cartridgeIdx int, frame *Frame, relayWriter *relayOutbound) {
	h.mu.Lock()
	defer h.mu.Unlock()

	switch frame.FrameType {
	case FrameTypeHeartbeat:
		cartridge := h.cartridges[cartridgeIdx]
		probeKey := frame.Id.ToString()
		if _, isOurProbe := cartridge.pendingHeartbeats[probeKey]; isOurProbe {
			delete(cartridge.pendingHeartbeats, probeKey)
			// Response to our health probe — cartridge is alive.
			// Cumulative protocol drop counter (L8). The reading is the
			// cartridge's running total — stored as-is, never merged or
			// maxed. Mirrors Rust's ingestion of `drops_total` from
			// heartbeat response meta.
			if frame.Meta != nil {
				if v, ok := extractUint64FromMeta(frame.Meta, "drops_total"); ok {
					cartridge.protocolDropsTotal = &v
				}
			}
			// The pool-state map is MANDATORY on every heartbeat reply
			// (see pools.go): a missing or malformed map is a protocol
			// violation, never a default.
			poolBytes := frame.PoolStateBytes()
			if poolBytes == nil {
				h.brokeProtocolLocked(cartridgeIdx, "its heartbeat reply carries no concurrency-pool state map", relayWriter)
				return
			}
			replyPools, poolErr := DecodePoolStates(poolBytes)
			if poolErr != nil {
				h.brokeProtocolLocked(cartridgeIdx, fmt.Sprintf("its heartbeat reply's pool map cannot be read: %v", poolErr), relayWriter)
				return
			}
			cartridge.poolStates = replyPools
			// Stamp the round-trip completion timestamp so the
			// runtime-stats snapshot can surface heartbeat age to the UI.
			now := unixSecondsNow()
			cartridge.LastHeartbeatUnixSeconds = &now
		} else {
			// Cartridge-initiated heartbeat — respond immediately.
			// Best-effort: if the cartridge has already died, the
			// heartbeat reply is dropped and the death will surface on
			// the next reader-loop iteration.
			response := NewHeartbeat(frame.Id)
			_ = h.sendToCartridge(cartridgeIdx, response)
		}

	case FrameTypeHello:
		// HELLO post-handshake — protocol violation, ignore.
		return

	case FrameTypeRelayNotify, FrameTypeRelayState, FrameTypePolicy:
		// Cartridges must never send relay frames or a policy.
		return

	case FrameTypeReq:
		// PATH A: peer invoke. Must not carry XID.
		if frame.RoutingId != nil {
			return
		}
		h.outgoingRids[frame.Id.ToString()] = outgoingRoute{
			cartridgeIdx: cartridgeIdx,
			rid:          frame.Id,
		}
		h.touchOutgoingRid(frame.Id.ToString())
		// It is a child of the call it was made for, and is cancelled with it.
		if parent, ok := parentRidFromMeta(frame); ok {
			for key, route := range h.incomingRxids {
				if key.rid == parent.ToString() && route.cartridgeIdx == cartridgeIdx {
					h.incomingToPeerRids[key] = append(h.incomingToPeerRids[key], frame.Id)
					h.routingTouchSeq++
					h.incomingToPeerRidsTouched[key] = h.routingTouchSeq
					break
				}
			}
		}
		h.noteSeq(frame)
		h.gcRoutingTablesIfNeeded()
		relayWriter.WriteFrame(frame)

	default:
		// Continuation frames (StreamStart/Chunk/StreamEnd/End/Err/Log).
		// Forward as-is, with whatever XID the cartridge stamped (it
		// echoes back the XID it received on the inbound REQ).
		isTerminal := frame.FrameType.IsTerminal()
		if isTerminal {
			h.endFlow(FlowKeyFromFrame(frame))
		} else if frame.IsFlowFrame() {
			h.noteSeq(frame)
			h.gcRoutingTablesIfNeeded()
		}
		if isTerminal && frame.RoutingId != nil {
			// The handler's RESPONSE terminal is the request's true end
			// at this host (v4): once the body has completed too,
			// release the incoming routing entry and its body-done
			// marker. If the response terminates BEFORE the body END
			// arrives (response-first race), remember it so the body
			// END releases the entry immediately.
			key := makeRxidKey(*frame.RoutingId, frame.Id)
			relayWriter.WriteFrame(frame)
			h.callEndedLocked(key, relayWriter)
			if _, bodyDone := h.incomingBodyDone[key]; bodyDone {
				h.releaseIncomingLocked(key)
			} else if _, stillIncoming := h.incomingRxids[key]; stillIncoming {
				h.incomingResponseDone[key] = struct{}{}
			}
			return
		}
		relayWriter.WriteFrame(frame)
	}
}

// extractUint64FromMeta reads a non-negative integer from a frame meta map.
// CBOR decoders may surface integers through signed, unsigned, or float64
// representations, but negative, fractional, and out-of-range values are
// protocol-invalid rather than candidates for truncation or wrapping.
func extractUint64FromMeta(meta map[string]interface{}, key string) (uint64, bool) {
	v, ok := meta[key]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case int:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int64:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case uint64:
		return n, true
	case float64:
		const maxUint64Exclusive = 18446744073709551616.0
		if n < 0 || n >= maxUint64Exclusive || math.Trunc(n) != n {
			return 0, false
		}
		return uint64(n), true
	default:
		return 0, false
	}
}

// brokeProtocolLocked ends a cartridge that broke the protocol: its calls are
// told so, and the next call starts it again. Caller holds h.mu.
func (h *CartridgeHost) brokeProtocolLocked(idx int, how string, out *relayOutbound) {
	message := fmt.Sprintf("Cartridge %s broke the protocol, so it was stopped: %s.", h.cartridges[idx].path, how)
	fmt.Fprintf(os.Stderr, "[CartridgeHost] %s\n", message)
	h.hostedOnLocked(idx, model.HostedEventDied{}, out)
	h.loseProcessLocked(idx)
	h.endCallsLocked(idx, "CARTRIDGE_DIED", AttributionClassEnvironment, message, out)
	h.rebuildCapabilitiesLocked(out)
}

// handleCartridgeDeath is a cartridge's process having ended on its own: the
// host ends one itself without waiting to hear of it (loseProcessLocked).
func (h *CartridgeHost) handleCartridgeDeath(cartridgeIdx int, generation uint64, end streamEnd, relayWriter *relayOutbound) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if cartridgeIdx < 0 || cartridgeIdx >= len(h.cartridges) ||
		h.cartridges[cartridgeIdx].generation != generation {
		return
	}
	cartridge := h.cartridges[cartridgeIdx]
	process := cartridge.process

	// How the process ended. One whose output ended on its own is given time to
	// exit, since a crash closes its output before it is collected; one that
	// wrote something that is not a frame is ended now.
	ended := processEnd{kind: processNone}
	if process.cmd != nil && process.cmd.Process != nil {
		wait := time.Duration(0)
		if end.kind == streamClosed || end.kind == streamBroken {
			wait = exitWaitLimit
		}
		ended = awaitExit(process.cmd.Process, wait)
	}
	// The process has ended, so its stderr ends: what it wrote to the last
	// line is what the report quotes.
	reason := deathReport(cartridge.path, end, ended)
	if stderrTail := process.lastStderr(); stderrTail != "" {
		reason = fmt.Sprintf("%s stderr:\n%s", reason, stderrTail)
	}
	h.hostedOnLocked(cartridgeIdx, model.HostedEventDied{}, relayWriter)
	cartridge.process = nil
	cartridge.generation++
	clear(cartridge.pendingHeartbeats)
	close(process.writerCh)
	process.closePipes()

	// Every call the cartridge was serving, and every call it had made, ends
	// with an ERR carrying the id it came with (UUID or uint).
	h.endCallsLocked(cartridgeIdx, "CARTRIDGE_DIED", AttributionClassEnvironment, reason, relayWriter)

	// Republish the inventory so the engine sees the cartridge leave (and any
	// surviving cartridges' updated running state).
	h.rebuildCapabilitiesLocked(relayWriter)
}

// sendToCartridge sends a frame to a cartridge via its writer
// channel, or keeps it, in order, while the cartridge starts. Returns a non-nil
// error if the cartridge is unreachable: no process, or one that takes no more.
// The caller is responsible for synthesizing a terminal
// ERR back to the relay when this fails on a request-body frame —
// see `handleRelayFrame`. Mirrors the Rust `send_to_cartridge`
// semantics in capdag/src/bifaci/host_runtime.rs:1438.
func (h *CartridgeHost) sendToCartridge(cartridgeIdx int, frame *Frame) error {
	cartridge := h.cartridges[cartridgeIdx]
	if cartridge.starting() {
		cartridge.kept = append(cartridge.kept, frame)
		return nil
	}
	if cartridge.process == nil {
		return fmt.Errorf("cartridge %d is not running", cartridgeIdx)
	}
	select {
	case cartridge.process.writerCh <- frame:
		return nil
	default:
		// Channel full and stuck — treat as dead so the engine sees
		// a terminal ERR rather than waiting forever for a frame
		// that will never be processed.
		return fmt.Errorf("cartridge %d writer channel full", cartridgeIdx)
	}
}

// writerLoop reads frames from the channel and writes them to the cartridge.
func (h *CartridgeHost) writerLoop(writer *FrameWriter, ch chan *Frame) {
	for frame := range ch {
		if err := writer.WriteFrame(frame); err != nil {
			return
		}
	}
}

// readerLoop reads frames from a cartridge and sends events to the event channel.
// Once the host has ended, what the cartridge still says is nobody's.
func (h *CartridgeHost) readerLoop(cartridgeIdx int, generation uint64, reader *FrameReader) {
	for {
		event := cartridgeEvent{cartridgeIdx: cartridgeIdx, generation: generation}
		frame, err := reader.ReadFrame()
		if err != nil {
			event.isDeath = true
			event.streamEnd = streamEndFromReadError(err)
		} else {
			event.frame = frame
		}
		select {
		case h.eventCh <- event:
		case <-h.ended:
			return
		}
		if err != nil {
			return
		}
	}
}

// buildInstalledCartridgeIdentities builds the installed-cartridge inventory
// the host advertises to the engine: everything it holds, each attached or not,
// with why. Cartridges with no resolvable installedIdentity are left out —
// identity gates advertisement, mirroring the reference
// build_installed_cartridge_identities. Every registration path
// (RegisterCartridge / RegisterCartridgeDir / AttachCartridge) now stamps a
// real (registry_url, channel, id, version) identity, so a nil identity here
// means a genuinely anchorless cartridge that is correctly dropped rather than
// advertised under a fabricated id. The base identity is overlaid with the live
// cap_groups + runtime stats before emission.
func (h *CartridgeHost) buildInstalledCartridgeIdentities() []InstalledCartridgeRecord {
	activeCounts := make(map[int]uint64)
	for _, route := range h.incomingRxids {
		activeCounts[route.cartridgeIdx]++
	}
	peerCounts := make(map[int]uint64)
	for _, route := range h.outgoingRids {
		peerCounts[route.cartridgeIdx]++
	}

	installed := []InstalledCartridgeRecord{}
	for idx, cartridge := range h.cartridges {
		// Retired installs are gone from the inventory entirely —
		// retirement is not a failure, there is nothing to report.
		// Mirrors the reference build_installed_cartridge_identities.
		if cartridge.retired() {
			continue
		}

		// cap_groups is the manifest-derived source of truth, captured at
		// probe-time HELLO for both the dir-registered and binary-registered
		// paths.
		capGroups := cartridge.capGroups

		stats := &CartridgeRuntimeStats{
			Pools:                    cartridge.poolStates,
			Running:                  cartridge.running(),
			ActiveRequestCount:       activeCounts[idx],
			PeerRequestCount:         peerCounts[idx],
			LastHeartbeatUnixSeconds: cartridge.LastHeartbeatUnixSeconds,
			RestartCount:             cartridge.RestartCount,
			ProtocolDropsTotal:       cartridge.protocolDropsTotal,
		}
		if process := cartridge.process; process != nil && process.cmd != nil && process.cmd.Process != nil {
			pid := uint32(process.cmd.Process.Pid)
			stats.PID = &pid
		}

		// Identity gates advertisement. A cartridge with no resolvable
		// installedIdentity is NOT part of the inventory the engine can route
		// to and is dropped — mirroring the reference
		// build_installed_cartridge_identities. (Attached cartridges get a
		// manifest-derived identity at attach time, so a nil identity here
		// means a genuinely anchorless cartridge; we expose that by dropping
		// it rather than fabricating a synthetic `cartridge-N` record that
		// would hide the gap.)
		rec := cartridge.installedCartridgeRecord()
		if rec == nil {
			continue
		}
		// Copy the base identity and overlay the runtime stats.
		out := *rec
		out.RuntimeStats = stats

		// One that may not be used stays IN the inventory with why — never
		// silently absent — and carries no cap_groups, so it is never
		// routable: the caps the host knows of it are named beside.
		if !cartridge.inUse() {
			out.AttachmentError = cartridge.refusal()
			out.CapGroups = nil
			out.DeclaredCaps = capURNsFromGroups(capGroups)
			installed = append(installed, out)
			continue
		}

		out.CapGroups = capGroups
		installed = append(installed, out)
	}
	// Those the host was never given to run are announced with the others, each
	// time.
	installed = append(installed, h.refused...)
	return installed
}

// Announcement is what the host announces: everything it knows to be
// installed, each attached or with why it is not.
func (h *CartridgeHost) Announcement() RelayNotifyCapabilitiesPayload {
	h.mu.Lock()
	defer h.mu.Unlock()
	return RelayNotifyCapabilitiesPayload{Discovered: h.discovered, InstalledCartridges: h.buildInstalledCartridgeIdentities()}.
		WithHostProtocolStats(h.protocolStatsLocked())
}

// rebuildCapabilities rebuilds the aggregate capabilities JSON without
// publishing a RelayNotify frame (the initialization path — mirrors the
// reference rebuild_capabilities(None)).
func (h *CartridgeHost) rebuildCapabilities() {
	h.rebuildCapabilitiesLocked(nil)
}

// rebuildCapabilitiesLocked rebuilds the aggregate capabilities JSON and, when
// relayWriter is non-nil, publishes a RelayNotify frame so the relay/engine
// tracks capability changes dynamically as cartridges connect / disconnect /
// fail / are roster-synced. Caller must hold h.mu.
func (h *CartridgeHost) rebuildCapabilitiesLocked(relayWriter *relayOutbound) {
	installed := h.buildInstalledCartridgeIdentities()

	payload := RelayNotifyCapabilitiesPayload{Discovered: h.discovered, InstalledCartridges: installed}.
		WithHostProtocolStats(h.protocolStatsLocked())
	capsJSON, err := json.Marshal(payload)
	if err != nil {
		panic(fmt.Sprintf("BUG: what a host announces must serialize: %v", err))
	}
	h.capabilities = nil
	if len(installed) > 0 {
		h.capabilities = capsJSON
	}

	if relayWriter == nil {
		return
	}
	// Publish a RelayNotify so the engine sees the current inventory. An empty
	// one is published as an empty installed_cartridges list (not skipped)
	// so the engine can observe a cartridge being retired.
	// Advertise the host's REAL aggregate limits — the element-wise minimum
	// over every running cartridge's negotiated handshake limits. Sending
	// defaults here would clobber genuine negotiations on every republish.
	// Mirrors Rust CartridgeHostRuntime::rebuild_capabilities.
	limits := h.aggregateLimits()
	frame := NewRelayNotify(capsJSON, limits.MaxFrame, limits.MaxChunk, limits.MaxReorderBuffer, limits.InitialCredit)
	relayWriter.WriteFrame(frame)
}

// aggregateLimits computes the element-wise minimum over the negotiated
// limits of every running cartridge; defaults when none are running. This is
// what the host is actually able to honor across its fleet. Caller must hold
// h.mu. Mirrors Rust CartridgeHostRuntime::aggregate_limits.
func (h *CartridgeHost) aggregateLimits() Limits {
	limits := DefaultLimits()
	for _, cartridge := range h.cartridges {
		if !cartridge.running() {
			continue
		}
		limits.MaxFrame = min(limits.MaxFrame, cartridge.limits.MaxFrame)
		limits.MaxChunk = min(limits.MaxChunk, cartridge.limits.MaxChunk)
		limits.MaxReorderBuffer = min(limits.MaxReorderBuffer, cartridge.limits.MaxReorderBuffer)
		limits.InitialCredit = min(limits.InitialCredit, cartridge.limits.InitialCredit)
	}
	return limits
}

// endAll ends every process and every start: Run has ended, and nobody is left
// to be told of their calls.
func (h *CartridgeHost) endAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	close(h.ended)
	h.out = nil
	for _, cartridge := range h.cartridges {
		if cartridge.start != nil {
			cartridge.start.abandon()
		}
		if cartridge.process != nil {
			cartridge.process.discard()
			cartridge.process = nil
		}
		cartridge.generation++
	}
}

// ParseCapsError is the reason a manifest was rejected by
// parseCapGroupsFromManifest. It carries the specific failure mode so the
// caller can pick the right CartridgeAttachmentErrorKind — ManifestInvalid when
// the JSON itself is malformed, Incompatible when the JSON parses but violates
// the cartridge schema (missing CAP_IDENTITY, old shape, etc.). Mirrors the
// Rust ParseCapsError enum in capdag/src/bifaci/host_runtime.rs.
type ParseCapsError struct {
	// Incompatible is true when the JSON parsed but the manifest is
	// structurally incompatible with the host's expectations (e.g.
	// missing CAP_IDENTITY). When false, the JSON itself failed to parse.
	Incompatible bool
	Message      string
}

func (e *ParseCapsError) Error() string {
	return e.Message
}

// AttachmentKind maps the parse failure to a CartridgeAttachmentErrorKind:
// ManifestInvalid for JSON-level failures, Incompatible for schema failures.
// Mirrors Rust ParseCapsError::attachment_kind.
func (e *ParseCapsError) AttachmentKind() CartridgeAttachmentErrorKind {
	if e.Incompatible {
		return CartridgeAttachmentErrorKindIncompatible
	}
	return CartridgeAttachmentErrorKindManifestInvalid
}

// parseCapGroupsFromManifest parses the cartridge's cap_groups from a
// JSON manifest. Returns the full CapGroup slice — the engine needs it
// to register adapter URNs per-cartridge, and the flat cap-urn list is
// derived from it.
//
// A manifest that does not parse as JSON is rejected as a JSON-level failure
// (ManifestInvalid); a manifest that parses but does not declare CAP_IDENTITY
// is rejected as Incompatible. Both are returned as *ParseCapsError so the
// caller can surface the right attachment-error kind. Mirrors the Rust
// parse_cap_groups_from_manifest.
func parseCapGroupsFromManifest(manifest []byte) ([]CapGroup, error) {
	if len(manifest) == 0 {
		return nil, nil
	}

	var parsed struct {
		CapGroups []CapGroup `json:"cap_groups"`
	}

	if err := json.Unmarshal(manifest, &parsed); err != nil {
		return nil, &ParseCapsError{
			Incompatible: false,
			Message:      fmt.Sprintf("Invalid CapManifest from cartridge: %v", err),
		}
	}

	if len(parsed.CapGroups) == 0 {
		return nil, &ParseCapsError{
			Incompatible: false,
			Message:      "manifest missing required cap_groups array",
		}
	}

	// The definitions the host is about to route by are held to the
	// definition rules here, not taken on the cartridge's word. A manifest
	// that parses and carries a definition breaking a rule is incompatible.
	for _, group := range parsed.CapGroups {
		for i := range group.Caps {
			if err := cap.ValidateCapDefinition(&group.Caps[i]); err != nil {
				return nil, &ParseCapsError{
					Incompatible: true,
					Message:      fmt.Sprintf("Cartridge manifest declares an invalid cap definition: %v", err),
				}
			}
		}
	}

	// The manifest must declare the standard identity cap. The host's
	// identity-verification handshake depends on it, and a manifest that
	// omits it is structurally incompatible (Incompatible, not
	// ManifestInvalid).
	identityUrn, err := urn.NewCapUrnFromString(standard.CapIdentity)
	if err != nil {
		panic(fmt.Sprintf("BUG: CAP_IDENTITY constant is invalid: %v", err))
	}
	hasIdentity := false
	for _, group := range parsed.CapGroups {
		for i := range group.Caps {
			capUrn := group.Caps[i].Urn
			if capUrn != nil && capUrn.IsEquivalent(identityUrn) {
				hasIdentity = true
				break
			}
		}
		if hasIdentity {
			break
		}
	}
	if !hasIdentity {
		return nil, &ParseCapsError{
			Incompatible: true,
			Message:      fmt.Sprintf("Cartridge manifest missing required CAP_IDENTITY (%s)", standard.CapIdentity),
		}
	}

	return parsed.CapGroups, nil
}
