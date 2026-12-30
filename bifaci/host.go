package bifaci

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/machinefabric/capdag-go/cap"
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
	// started is how the start of the cartridge ended; nil for every other
	// event.
	started *startEnded
}

// startEnded is how the start of a cartridge ended: ready, with its process and
// what it greeted with, or failure with the kind recorded against it.
type startEnded struct {
	failure    string
	kind       CartridgeAttachmentErrorKind
	manifest   []byte
	limits     Limits
	poolStates PoolStates
	capGroups  []CapGroup
	reader     *FrameReader
	writer     *FrameWriter
}

// startingCartridge is a cartridge being started, beside the host's loop: the
// frames addressed to it since, in the order they came. It is given them once
// it is ready.
type startingCartridge struct {
	kept []*Frame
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

// retireDrainTimeout bounds how long a retired cartridge may keep running to
// finish the requests it is already serving.
//
// Retirement means "stop giving this install NEW work", not "destroy the work
// it is doing". The cartridge is dropped from the cap table immediately (so
// nothing new routes to it) and killed only once its in-flight requests have
// terminated. This bound is a backstop for a cartridge that never finishes;
// heartbeat monitoring still applies during the drain. Mirrors Rust
// RETIRE_DRAIN_TIMEOUT.
const retireDrainTimeout = 600 * time.Second

// CartridgeStartTimeout is how long a cartridge the host starts has to greet
// it (HELLO), from the spawn. A process that ends before then is seen at once,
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
	cmd         *exec.Cmd
	writerCh    chan *Frame
	// stderrTail is the cartridge's stderr, drained CONTINUOUSLY by a
	// goroutine for the process's whole life (mirrors the reference host's
	// line-by-line forwarding). A pipe nobody reads fills its 64 KiB buffer
	// and then blocks the cartridge's next write — inside whatever it was
	// doing; /dev/null hides every complaint a living cartridge makes and
	// every crash message a dying one leaves. The bounded tail is what the
	// death report quotes.
	stderrMu   sync.Mutex
	stderrTail string
	// stderrDone is closed when the stderr drain has read the stream to its
	// end; the death report waits on it, bounded, for the last lines.
	stderrDone chan struct{}
	// pipes are this host's ends of the process's stdout and stderr, closed
	// once its death is handled. The process is waited for with
	// os.Process.Wait rather than exec.Cmd.Wait, which would close them
	// under the stderr drain.
	pipes    []io.Closer
	manifest []byte
	limits   Limits
	// caps is the flat URN view derived from capGroups (kept in sync
	// alongside it to avoid recomputing on every cap-table rebuild).
	caps []string
	// capGroups is the cartridge's manifest cap-groups, parsed at
	// HELLO time. This is the source of truth on the wire; the engine
	// reads `installed_cartridges[*].cap_groups` and computes its own
	// flat list.
	capGroups []CapGroup
	running   bool
	// starting is set while the cartridge is being started: it is not running
	// yet.
	starting *startingCartridge
	// generation identifies the process currently occupying this cartridge
	// slot. Reader events are rejected unless they match, so a delayed EOF
	// from a retired process cannot tear down its replacement.
	generation  uint64
	helloFailed bool
	// removed marks a cartridge retired by a roster sync (the install was
	// removed/replaced on disk). A removed cartridge disappears from the
	// inventory entirely — unlike helloFailed, which stays visible
	// carrying an attachment error. Cartridge slots are never physically
	// removed (routing state holds indices), so this flag is the
	// retirement mechanism. Mirrors Rust ManagedCartridge::removed /
	// Swift isRemoved.
	removed                  bool
	LastHeartbeatUnixSeconds *int64
	RestartCount             uint64
	// protocolDropsTotal is the cumulative protocol drop count
	// self-reported by the cartridge as `drops_total` in heartbeat
	// response meta (writer-gate post-terminal drops, closed-channel
	// sends, …). nil until the first heartbeat round-trip carries the
	// counter. Survives across readings (each heartbeat carries the
	// cartridge's running total). Mirrors Rust protocol_drops_total.
	protocolDropsTotal *uint64
	// retiringSince is set when a roster sync retired this cartridge while it
	// still had work in flight. It is already out of the cap table and the
	// inventory, so nothing new routes to it; the process stays alive until
	// its in-flight requests terminate or retireDrainTimeout expires.
	// Mirrors Rust ManagedCartridge::retiring_since.
	retiringSince *time.Time
	// retired is set before killing a retired cartridge so the death handler
	// attributes its pending work to the retirement rather than reporting an
	// unexpected crash. Mirrors Rust ShutdownReason::RosterRetired.
	retired bool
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
	// bundleSHA256 is, for a bundled cartridge, the directory hash its
	// build's signed bundle manifest records. The directory is held to it
	// each time the cartridge is started, and a cartridge that was changed
	// is refused there. nil for an installed, dev, binary or attached one.
	bundleSHA256 *string
}

// recordAttachmentError marks the cartridge permanently failed for this host
// and records why on its identity, so the inventory carries the reason.
// Mirrors the reference ManagedCartridge::record_attachment_error.
func (c *ManagedCartridge) recordAttachmentError(kind CartridgeAttachmentErrorKind, message string) {
	c.helloFailed = true
	if c.installedIdentity == nil {
		// Every registration path stamps an identity; only an ad-hoc attach
		// has none, and it never reaches the engine's inventory. Synthesizing
		// one here would invent a channel, so this is a bug, said loudly.
		panic(fmt.Sprintf(
			"BUG: recordAttachmentError fired on a cartridge without an InstalledCartridgeRecord (path '%s'). "+
				"Channels are part of identity; we never synthesize one without channel info.",
			c.path,
		))
	}
	c.installedIdentity.AttachmentError = &CartridgeAttachmentError{
		Kind:                  kind,
		Message:               message,
		DetectedAtUnixSeconds: unixSecondsNow(),
	}
}

// installedCartridgeRecord returns the cartridge's resolvable identity, or nil
// if it has none (e.g. an attached/internal cartridge with no on-disk anchor).
func (c *ManagedCartridge) installedCartridgeRecord() *InstalledCartridgeRecord {
	return c.installedIdentity
}

// isDuplicate reports whether the host left this cartridge unattached as a
// twin of another artifact of its identity.
func (c *ManagedCartridge) isDuplicate() bool {
	return c.installedIdentity != nil && c.installedIdentity.AttachmentError != nil &&
		c.installedIdentity.AttachmentError.Kind == CartridgeAttachmentErrorKindDuplicate
}

// namedRefusal is what a call addressed to this cartridge is told when the
// cartridge cannot serve it, or ok false when it can. One whose handshake
// failed, or that cannot be started at all, is CARTRIDGE_UNAVAILABLE; one the
// host refused — a twin of another artifact of its identity, a failed
// identity check, a misplaced or changed install — is CARTRIDGE_REFUSED with
// the refusal's words. Mirrors the reference ManagedCartridge::named_refusal.
func (c *ManagedCartridge) namedRefusal(target CartridgeAddress) (code, message string, ok bool) {
	if !c.helloFailed {
		return "", "", false
	}
	if code := c.refusalCode(); code == "CARTRIDGE_REFUSED" {
		return code, c.installedIdentity.AttachmentError.Message, true
	}
	return "CARTRIDGE_UNAVAILABLE", fmt.Sprintf("Cartridge '%s' failed handshake and cannot be spawned", target), true
}

// refusalCode is the code a request is refused with when this cartridge's start
// failed (namedRefusal).
func (c *ManagedCartridge) refusalCode() string {
	if c.installedIdentity == nil || c.installedIdentity.AttachmentError == nil {
		return "CARTRIDGE_UNAVAILABLE"
	}
	switch c.installedIdentity.AttachmentError.Kind {
	case CartridgeAttachmentErrorKindHandshakeFailed, CartridgeAttachmentErrorKindManifestInvalid,
		CartridgeAttachmentErrorKindIncompatible, CartridgeAttachmentErrorKindEntryPointMissing:
		return "CARTRIDGE_UNAVAILABLE"
	default:
		return "CARTRIDGE_REFUSED"
	}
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

// refuseDuplicatesLocked leaves unattached every cartridge another artifact
// of whose full identity (registry, channel, id, version and directory
// SHA-256) is on this host. A call is addressed to a cartridge by its
// identity, so two of one identity cannot be addressed apart: each carries
// the attachment error Duplicate, naming the identity and where each is, and
// none of their caps is advertised. One that is running drains its calls and
// is shut down, as a retired cartridge is. A cartridge whose twin has gone is
// attached again. Run after every change to the cartridges; caller must hold
// h.mu. Mirrors the reference refuse_duplicates.
func (h *CartridgeHost) refuseDuplicatesLocked() {
	addresses := make([]*CartridgeAddress, len(h.cartridges))
	for idx, c := range h.cartridges {
		if !c.removed && c.installedIdentity != nil {
			address := CartridgeAddressOf(c.installedIdentity)
			addresses[idx] = &address
		}
	}
	for idx, cartridge := range h.cartridges {
		address := addresses[idx]
		if address == nil {
			continue
		}
		var twins []int
		for other, otherAddress := range addresses {
			if otherAddress != nil && otherAddress.Equal(*address) {
				twins = append(twins, other)
			}
		}
		if len(twins) == 1 {
			if cartridge.isDuplicate() {
				cartridge.installedIdentity.AttachmentError = nil
				cartridge.helloFailed = false
				cartridge.retiringSince = nil
			}
			continue
		}
		places := make([]string, len(twins))
		for i, twin := range twins {
			places[i] = h.cartridges[twin].location(twin)
		}
		message := fmt.Sprintf(
			"cartridge %s is on this host %d times (%s): a call is addressed to a cartridge by its identity, so none of them is attached; remove all but one",
			*address, len(twins), strings.Join(places, ", "))
		if !cartridge.isDuplicate() || cartridge.installedIdentity.AttachmentError.Message != message {
			cartridge.recordAttachmentError(CartridgeAttachmentErrorKindDuplicate, message)
		}
		cartridge.helloFailed = true
		if cartridge.running && cartridge.retiringSince == nil {
			now := time.Now()
			cartridge.retiringSince = &now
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

	// staticInventoryRecords are inventory records this host does NOT
	// manage as processes — discovery outcomes such as incompatible
	// installs (verdict-rejected, wrong manifest version, quarantined).
	// Merged into every capabilities advertisement so a host-originated
	// RelayNotify can never erase them from the engine's inventory.
	// Mirrors Rust CartridgeHostRuntime.static_inventory_records.
	staticInventoryRecords []InstalledCartridgeRecord

	// Routing-table GC bookkeeping — mirror of the Rust runtime's
	// touch-sequence-based garbage collector
	// (capdag/src/bifaci/host_runtime.rs). The `*Touched` maps stamp
	// each routing entry with a monotonic touch sequence so the GC can
	// evict the oldest entries first when a table crosses its soft
	// watermark, keeping the routing tables bounded under a runaway
	// producer without dropping fresh (still-streaming) flows.
	incomingRxidsTouched  map[rxidKey]uint64
	outgoingRidsTouched   map[string]uint64
	routingTouchSeq       uint64
	routingGcRunsTotal    uint64
	routingGcEvictedTotal uint64

	capabilities []byte
	eventCh      chan cartridgeEvent
	// commandCh delivers HostCommands (e.g. SyncRoster) from external
	// callers into the Run loop, where they are applied under the host
	// mutex alongside relay/cartridge events. Buffered so a caller's
	// send never blocks the caller for the common single-command case.
	commandCh chan hostCommand
	mu        sync.Mutex

	// Observer receives lifecycle notifications for cartridges.
	// May be nil.
	Observer CartridgeHostObserver
}

// NewCartridgeHost creates a new multi-cartridge host.
func NewCartridgeHost() *CartridgeHost {
	return &CartridgeHost{
		outgoingRids:         make(map[string]outgoingRoute),
		incomingRxids:        make(map[rxidKey]incomingRoute),
		incomingRxidsTouched: make(map[rxidKey]uint64),
		outgoingRidsTouched:  make(map[string]uint64),
		incomingBodyDone:     make(map[rxidKey]struct{}),
		incomingResponseDone: make(map[rxidKey]struct{}),
		drops:                NewDropCounters(),
		stragglers:           NewStragglerCounters(),
		eventCh:              make(chan cartridgeEvent, 256),
		commandCh:            make(chan hostCommand, 16),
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

// gcRoutingTablesIfNeeded runs the GC if any routing table has crossed its soft
// watermark. Each table is GC'd independently (their key sets don't overlap so
// there's no benefit to ganging them). Caller must hold h.mu. Mirrors the Rust
// gc_routing_tables_if_needed.
func (h *CartridgeHost) gcRoutingTablesIfNeeded() {
	if len(h.incomingRxids) >= RoutingTableSoftWatermark {
		gcRoutingTable(h.incomingRxids, h.incomingRxidsTouched, &h.routingGcRunsTotal, &h.routingGcEvictedTotal)
	}
	if len(h.outgoingRids) >= RoutingTableSoftWatermark {
		gcRoutingTable(h.outgoingRids, h.outgoingRidsTouched, &h.routingGcRunsTotal, &h.routingGcEvictedTotal)
	}
}

// gcRoutingTable runs a single GC pass: drop the oldest
// ROUTING_TABLE_GC_EVICTION_FRACTION of primary (and its matching touched
// entries) by touch-sequence ascending. Keys missing from touched are treated
// as oldest (sequence = 0). A secondary hard-cap pass evicts more aggressively
// if the table somehow remains at or above the hard cap. Mirrors the Rust
// generic gc_routing_table. The runs counter is bumped once per primary pass;
// the evicted counter accumulates across both passes.
func gcRoutingTable[K comparable, V any](primary map[K]V, touched map[K]uint64, runsTotal, evictedTotal *uint64) {
	beforeCount := len(primary)
	evictCount := int(float64(beforeCount) * RoutingTableGcEvictionFraction)
	if evictCount < 1 {
		evictCount = 1
	}

	evictOldest(primary, touched, evictCount)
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
		evictOldest(primary, touched, extraEvict)
		*evictedTotal += uint64(extraEvict)
	}
}

// evictOldest removes the n entries with the smallest touch sequence from
// primary (and their touched entries). Keys missing from touched sort as 0
// (oldest).
func evictOldest[K comparable, V any](primary map[K]V, touched map[K]uint64, n int) {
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
	// BundleSHA256 is, for a bundled cartridge, the directory hash its
	// build's signed bundle manifest records (DiscoveredCartridge's
	// BundleSHA256); nil for an installed or dev one.
	BundleSHA256 *string
}

// hostCommand is a command applied inside the Run loop. Exactly one field is set.
type hostCommand struct {
	syncRoster []RegisteredDirSpec
	isSync     bool
}

// CartridgeProcessHandle is a thread-safe handle for sending commands to a
// running CartridgeHost. Obtained via ProcessHandle() before calling Run().
type CartridgeProcessHandle struct {
	commandCh chan hostCommand
}

// ProcessHandle returns a handle for sending commands (e.g. SyncRoster) to this
// host while its Run loop is executing.
func (h *CartridgeHost) ProcessHandle() *CartridgeProcessHandle {
	return &CartridgeProcessHandle{commandCh: h.commandCh}
}

// SyncRoster replaces the live registered-dir roster (see syncRegisteredRoster).
// Blocks until the command is accepted by the Run loop. Returns an error only
// if the host's Run loop is not consuming commands.
func (p *CartridgeProcessHandle) SyncRoster(cartridges []RegisteredDirSpec) error {
	p.commandCh <- hostCommand{syncRoster: cartridges, isSync: true}
	return nil
}

// SetStaticInventoryRecords provides inventory records for cartridges this
// host does NOT manage as processes — discovery outcomes such as
// incompatible installs, carrying their AttachmentError. They are merged
// into every capabilities advertisement (initial and republished), so the
// engine's inventory — and therefore the UI — always shows every on-disk
// cartridge with its status. Mirrors Rust set_static_inventory_records.
func (h *CartridgeHost) SetStaticInventoryRecords(records []InstalledCartridgeRecord) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.staticInventoryRecords = records
}

// HostProtocolStats is the host runtime's protocol observability snapshot
// (L8): per-reason drop counters and routing-table sizes. Field names are
// the mirror contract. Mirrors Rust HostProtocolStats / Swift's
// HostProtocolStats.
//
// Go's CartridgeHost does not maintain incoming_to_peer_rids (peer-call
// cancel-cascade linkage) or outgoing_max_seq (per-flow max-seen-seq
// bookkeeping) — those routing tables don't exist in this simpler,
// channel-based routing design, so the two corresponding Rust/Swift fields
// have no honest value to report here and are omitted rather than
// fabricated as a permanent zero.
type HostProtocolStats struct {
	Drops DropSnapshot `json:"drops"`
	// Stragglers are benign post-terminal frames — the expected teardown
	// crossing, counted per frame type. Separate from Drops: nothing went
	// wrong.
	Stragglers            StragglerSnapshot `json:"stragglers"`
	OutgoingRids          int               `json:"outgoing_rids"`
	IncomingRxids         int               `json:"incoming_rxids"`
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
		// On-demand binary: not yet probed/verified at registration time.
		Lifecycle: CartridgeLifecycleDiscovered,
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
// from it via ManagedCartridge.cap_urns, so no parallel knownCaps list is kept.
func (h *CartridgeHost) RegisterCartridge(path, name, version string, channel CartridgeChannel, registryURL *string, capGroups []CapGroup) {
	h.mu.Lock()
	defer h.mu.Unlock()

	cartridge := &ManagedCartridge{
		path:              path,
		capGroups:         capGroups,
		caps:              capURNsFromGroups(capGroups),
		running:           false,
		limits:            DefaultLimits(),
		installedIdentity: installedCartridgeRecordFromBinary(path, name, version, channel, registryURL),
		pendingHeartbeats: make(map[string]time.Time),
		poolStates:        make(PoolStates),
		pendingDesired:    make(DesiredCapacities),
	}
	h.cartridges = append(h.cartridges, cartridge)
	h.refuseDuplicatesLocked()
}

// RegisterCartridgeDir registers a cartridge discovered as a version directory
// for on-demand spawning, stamping its full (registry_url, channel, id,
// version) identity so it appears in the engine's RelayNotify with the
// (registry, channel) provenance preserved end-to-end. The cartridge is not
// spawned until a REQ arrives for one of its caps; its cap_groups (already
// probed during discovery) are registered into the cap table immediately.
//
// The version directory is hashed at registration time. If the directory is not
// hashable the cartridge is recorded with an EntryPointMissing attachment error
// and hello_failed so it drops out of the cap table / inventory — mirroring the
// reference new_registered_dir constructor.
//
// A bundled cartridge (spec.BundleSHA256 set) is not hashed here: its identity
// is the hash its build's signed bundle manifest records, and its directory is
// held to that hash each time the cartridge is started (startCartridge).
func (h *CartridgeHost) RegisterCartridgeDir(spec RegisteredDirSpec) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.registerCartridgeDirLocked(spec)
}

func (h *CartridgeHost) registerCartridgeDirLocked(spec RegisteredDirSpec) {
	cartridge := &ManagedCartridge{
		path:              spec.EntryPoint,
		interpreter:       spec.Interpreter,
		cartridgeDir:      spec.VersionDir,
		capGroups:         spec.CapGroups,
		caps:              capURNsFromGroups(spec.CapGroups),
		running:           false,
		limits:            DefaultLimits(),
		pendingHeartbeats: make(map[string]time.Time),
		poolStates:        make(PoolStates),
		pendingDesired:    make(DesiredCapacities),
		bundleSHA256:      spec.BundleSHA256,
	}

	// A bundled cartridge's identity is the hash its build recorded; its
	// directory is held to it when the cartridge is started, not here.
	var sha256 string
	var err error
	if spec.BundleSHA256 != nil {
		sha256 = *spec.BundleSHA256
	} else {
		sha256, err = HashCartridgeDirectory(spec.VersionDir)
	}
	if err != nil {
		detectedAt := unixSecondsNow()
		cartridge.helloFailed = true
		cartridge.installedIdentity = &InstalledCartridgeRecord{
			RegistryURL: spec.RegistryURL,
			Id:          spec.Id,
			Channel:     string(spec.Channel),
			Version:     spec.Version,
			Sha256:      "",
			AttachmentError: &CartridgeAttachmentError{
				Kind:                  CartridgeAttachmentErrorKindEntryPointMissing,
				Message:               fmt.Sprintf("Cartridge directory not hashable at '%s': %v", spec.VersionDir, err),
				DetectedAtUnixSeconds: detectedAt,
			},
			Lifecycle: CartridgeLifecycleDiscovered,
		}
	} else {
		cartridge.installedIdentity = &InstalledCartridgeRecord{
			RegistryURL: spec.RegistryURL,
			Id:          spec.Id,
			Channel:     string(spec.Channel),
			Version:     spec.Version,
			Sha256:      sha256,
			// Engine-spawned external cartridges are operational by
			// construction: discovery validated the install context and
			// probed the cartridge (or, for a bundled one, took its caps
			// from the signed bundle manifest) before this registration.
			// There is no separate inspecting/verifying phase on this path.
			Lifecycle: CartridgeLifecycleOperational,
		}
	}

	h.cartridges = append(h.cartridges, cartridge)
	h.refuseDuplicatesLocked()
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
// time this is called, so it is operational by construction; its identity is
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
		// Attached ⇒ HELLO + identity verification already succeeded.
		Lifecycle: CartridgeLifecycleOperational,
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
		if cartridge.removed || cartridge.installedIdentity == nil {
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
	if cartridge.running && cartridge.writerCh != nil {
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
	caps := flattenCapURNs(capGroups)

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

	writerCh := make(chan *Frame, 64)
	cartridge := &ManagedCartridge{
		writerCh:   writerCh,
		manifest:   manifest,
		limits:     limits,
		caps:       caps,
		capGroups:  capGroups,
		running:    true,
		generation: 1,
		poolStates: poolStates,
		// Derive the install identity from the HELLO manifest. Advertisement
		// is identity-gated, so without this the attached cartridge is
		// silently excluded from every RelayNotify and the engine can never
		// route to it (the dev/interop relay path).
		installedIdentity: installedCartridgeRecordFromManifest(manifest),
		pendingHeartbeats: make(map[string]time.Time),
		pendingDesired:    make(DesiredCapacities),
	}
	h.cartridges = append(h.cartridges, cartridge)
	h.refuseDuplicatesLocked()
	// The identity check above is the only request a cartridge serves
	// before its policy; it is given the policy before anything is routed.
	h.givePolicyLocked(cartridgeIdx)

	h.rebuildCapabilities()
	h.mu.Unlock()

	go h.writerLoop(writer, writerCh)
	go h.readerLoop(cartridgeIdx, cartridge.generation, reader)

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
	cartridge := h.cartridges[cartridgeIdx]
	if cartridge.writerCh == nil {
		return
	}
	cartridge.writerCh <- NewPolicyFrame(*h.policy)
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
				h.killAllCartridges()
				close(out.ch)
				<-writerDone
				return err
			}
			if ferr := h.handleRelayFrame(frame, out); ferr != nil {
				h.killAllCartridges()
				close(out.ch)
				<-writerDone
				return ferr
			}

		case event := <-h.eventCh:
			if event.started != nil {
				h.finishStart(event.cartridgeIdx, event.started, out)
				continue
			}
			h.mu.Lock()
			isCurrent := event.cartridgeIdx >= 0 && event.cartridgeIdx < len(h.cartridges) &&
				h.cartridges[event.cartridgeIdx].generation == event.generation
			h.mu.Unlock()
			if !isCurrent {
				continue
			}
			if event.isDeath {
				h.handleCartridgeDeath(event.cartridgeIdx, event.generation, event.streamEnd, out)
			} else if event.frame != nil {
				h.handleCartridgeFrame(event.cartridgeIdx, event.frame, out)
			}

		case cmd := <-h.commandCh:
			if cmd.isSync {
				h.syncRegisteredRoster(cmd.syncRoster, out)
			}

		case <-statsTicker.C:
			h.mu.Lock()
			// Retired-but-draining cartridges are reaped here: the tick is the
			// host's regular opportunity to notice that the last in-flight
			// request of a retired install has terminated.
			h.reapDrainedCartridgesLocked()
			anyRunning := false
			for _, c := range h.cartridges {
				if c.running {
					anyRunning = true
					break
				}
			}
			if anyRunning {
				h.rebuildCapabilitiesLocked(out)
			}
			h.mu.Unlock()
		}
	}
}

// syncRegisteredRoster replaces the live registered-dir roster with a
// freshly-discovered set and re-publishes RelayNotify, so the engine sees
// added/removed cartridges without reconnecting — the equivalent of the macOS
// XPC service's syncDiscoveryOutcomes after a rescan. Running cartridges no
// longer in the set are killed; survivors keep their live process and stats.
// Only dir-registered cartridges are touched; attached/internal cartridges are
// not part of a dir roster sync.
// inFlightCountLocked reports how many requests this cartridge is currently
// serving or awaiting a peer response for. Both directions count: killing
// mid-peer-call strands the caller just as surely as killing mid-request.
// Caller must hold h.mu. Mirrors Rust in_flight_count.
func (h *CartridgeHost) inFlightCountLocked(cartridgeIdx int) int {
	n := 0
	for _, route := range h.incomingRxids {
		if route.cartridgeIdx == cartridgeIdx {
			n++
		}
	}
	for _, route := range h.outgoingRids {
		if route.cartridgeIdx == cartridgeIdx {
			n++
		}
	}
	return n
}

// retireKillLocked kills a retired cartridge. Caller must hold h.mu.
// Mirrors Rust retire_kill.
func (h *CartridgeHost) retireKillLocked(cartridgeIdx int) {
	cartridge := h.cartridges[cartridgeIdx]
	cartridge.retiringSince = nil
	cartridge.retired = true
	if cartridge.writerCh != nil {
		close(cartridge.writerCh)
		cartridge.writerCh = nil
	}
	// Killed here and collected by the death its reader then reports.
	if cartridge.cmd != nil && cartridge.cmd.Process != nil {
		cartridge.cmd.Process.Kill()
	}
	cartridge.running = false
}

// reapDrainedCartridgesLocked kills retired cartridges that have finished
// draining, and any whose drain outlived retireDrainTimeout. Called on the
// host's periodic tick. Caller must hold h.mu. Mirrors Rust
// reap_drained_cartridges.
func (h *CartridgeHost) reapDrainedCartridgesLocked() {
	now := time.Now()
	for idx := range h.cartridges {
		cartridge := h.cartridges[idx]
		if cartridge.retiringSince == nil {
			continue
		}
		if !cartridge.running {
			cartridge.retiringSince = nil
			continue
		}
		drained := h.inFlightCountLocked(idx) == 0
		expired := now.Sub(*cartridge.retiringSince) >= retireDrainTimeout
		if drained || expired {
			h.retireKillLocked(idx)
		}
	}
}

func (h *CartridgeHost) syncRegisteredRoster(desired []RegisteredDirSpec, relayWriter *relayOutbound) {
	h.mu.Lock()
	defer h.mu.Unlock()

	// A registered install is keyed by its identity and its version
	// directory: two directories may hold one identity, and each is its own
	// install (a host attaches neither of two that are twins).
	type rosterKey struct {
		registryURL string
		hasURL      bool
		channel     CartridgeChannel
		id          string
		version     string
		dir         string
	}
	cartridgeKey := func(c *ManagedCartridge) (rosterKey, bool) {
		rec := c.installedCartridgeRecord()
		if rec == nil || c.cartridgeDir == "" {
			return rosterKey{}, false
		}
		key := rosterKey{channel: CartridgeChannel(rec.Channel), id: rec.Id, version: rec.Version, dir: c.cartridgeDir}
		if rec.RegistryURL != nil {
			key.registryURL = *rec.RegistryURL
			key.hasURL = true
		}
		return key, true
	}
	specKey := func(s *RegisteredDirSpec) rosterKey {
		key := rosterKey{channel: s.Channel, id: s.Id, version: s.Version, dir: s.VersionDir}
		if s.RegistryURL != nil {
			key.registryURL = *s.RegistryURL
			key.hasURL = true
		}
		return key
	}

	desiredKeys := make(map[rosterKey]struct{}, len(desired))
	for i := range desired {
		desiredKeys[specKey(&desired[i])] = struct{}{}
	}

	// Retire registered-dir cartridges no longer desired. Only
	// dir-registered cartridges with a resolvable identity take part;
	// attached/internal cartridges are not part of a dir roster sync.
	for idx := range h.cartridges {
		cartridge := h.cartridges[idx]
		if cartridge.removed {
			continue
		}
		key, ok := cartridgeKey(cartridge)
		if !ok {
			continue
		}
		if _, ok := desiredKeys[key]; ok {
			continue // still desired — keep, preserving any live process
		}
		// Retire = stop giving it NEW work. Dropping it from the cap table
		// and the inventory does that immediately; whether the process dies
		// now depends on whether it is mid-request.
		cartridge.removed = true     // retire: drop from cap table + inventory
		cartridge.helloFailed = true // keep out of dispatch/spawn paths
		// One being started is stopped, and the requests that wait for it are
		// told why.
		if cartridge.starting != nil {
			cartridge.starting = nil
			if cartridge.cmd != nil && cartridge.cmd.Process != nil {
				cartridge.cmd.Process.Kill()
			}
			cartridge.cmd = nil
			h.refuseKeptLocked(idx, "CARTRIDGE_UNAVAILABLE", "the cartridge was removed while it was being started", relayWriter)
		}
		if !cartridge.running {
			continue
		}
		if h.inFlightCountLocked(idx) == 0 {
			h.retireKillLocked(idx)
			continue
		}
		// DRAIN. Killing here would ERR every in-flight request of a
		// cartridge that is healthy and doing exactly what it was asked to
		// do. It finishes, then dies (see reapDrainedCartridgesLocked).
		now := time.Now()
		cartridge.retiringSince = &now
	}

	// A roster that flaps — retire, then restore the same identity moments
	// later, exactly what a transient registry outage produces — must find the
	// DRAINING process again rather than leave it to die and spawn a second one
	// beside it. Un-retiring keeps the live process, its warm model, and its
	// queue. Mirrors the reference's retirement-cancel pass.
	for idx := range h.cartridges {
		cartridge := h.cartridges[idx]
		if cartridge.retiringSince == nil {
			continue
		}
		key, ok := cartridgeKey(cartridge)
		if !ok {
			continue
		}
		if _, ok := desiredKeys[key]; !ok {
			continue
		}
		cartridge.retiringSince = nil
		cartridge.retired = false
		cartridge.removed = false
		cartridge.helloFailed = false
	}

	// Add newly-desired specs not already registered. A registered install
	// that failed is registered afresh, so a repaired one is tried again; the
	// failed slot leaves the inventory. Twins stay registered, each refused,
	// until one of them leaves the roster.
	presentKeys := make(map[rosterKey]struct{})
	for _, cartridge := range h.cartridges {
		if cartridge.removed || (cartridge.helloFailed && !cartridge.isDuplicate()) {
			continue
		}
		if key, ok := cartridgeKey(cartridge); ok {
			presentKeys[key] = struct{}{}
		}
	}
	for i := range desired {
		key := specKey(&desired[i])
		if _, ok := presentKeys[key]; ok {
			continue
		}
		for _, cartridge := range h.cartridges {
			if failedKey, ok := cartridgeKey(cartridge); ok && !cartridge.removed && cartridge.helloFailed && failedKey == key {
				cartridge.removed = true
			}
		}
		h.registerCartridgeDirLocked(desired[i])
	}
	h.refuseDuplicatesLocked()

	h.rebuildCapabilitiesLocked(relayWriter)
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
			return nil
		}

		// What a call naming a cartridge that cannot serve it is told
		// (namedRefusal). Two artifacts of one identity are both refused
		// (Duplicate), so a name matches one cartridge at most.
		cartridgeIdx := -1
		for idx, c := range h.cartridges {
			if !c.removed && c.installedIdentity != nil && target.Names(c.installedIdentity) {
				cartridgeIdx = idx
				break
			}
		}
		refuse := func(code, message string) error {
			errFrame := NewErr(frame.Id, code, AttributionClassEnvironment, message, nil)
			errFrame.RoutingId = frame.RoutingId
			relayWriter.WriteFrame(errFrame)
			return nil
		}
		if cartridgeIdx < 0 {
			return refuse("CARTRIDGE_NOT_FOUND", fmt.Sprintf("Cartridge '%s' not found on this host", target))
		}
		cartridge := h.cartridges[cartridgeIdx]
		if code, message, refused := cartridge.namedRefusal(target); refused {
			return refuse(code, message)
		}

		// Start it if it is not running. It is started beside this loop, and
		// given this request and what follows once it is ready; a start that
		// fails answers them (finishStart).
		if !cartridge.running && cartridge.starting == nil {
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
			delete(h.incomingRxids, key)
			delete(h.incomingRxidsTouched, key)
			// The synthesized ERR below terminates this request; stragglers
			// for it are benign stragglers, not routing anomalies.
			h.noteReleasedRid(frame.Id.ToString())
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
				delete(h.incomingRxids, key)
				delete(h.incomingRxidsTouched, key)
				delete(h.incomingBodyDone, key)
				delete(h.incomingResponseDone, key)
			} else {
				delete(h.outgoingRids, frame.Id.ToString())
				delete(h.outgoingRidsTouched, frame.Id.ToString())
			}
			// The synthesized ERR below terminates this request.
			h.noteReleasedRid(frame.Id.ToString())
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
					delete(h.incomingResponseDone, key)
					delete(h.incomingRxids, key)
					delete(h.incomingRxidsTouched, key)
					h.noteReleasedRid(frame.Id.ToString())
				} else {
					h.incomingBodyDone[key] = struct{}{}
				}
			} else {
				// Peer response phase done. Drop the requester's
				// entry so the next REQ with the same RID
				// (extremely unlikely with UUIDs but possible
				// with deterministic id allocators) starts fresh.
				delete(h.outgoingRids, frame.Id.ToString())
				delete(h.outgoingRidsTouched, frame.Id.ToString())
				h.noteReleasedRid(frame.Id.ToString())
			}
		}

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
				cartridge.running = false
				if cartridge.cmd != nil && cartridge.cmd.Process != nil {
					_ = cartridge.cmd.Process.Kill()
				}
				fmt.Fprintln(os.Stderr, "[CartridgeHost] protocol violation: heartbeat reply missing concurrency-pool state map")
				return
			}
			replyPools, poolErr := DecodePoolStates(poolBytes)
			if poolErr != nil {
				cartridge.running = false
				if cartridge.cmd != nil && cartridge.cmd.Process != nil {
					_ = cartridge.cmd.Process.Kill()
				}
				fmt.Fprintf(os.Stderr, "[CartridgeHost] protocol violation: heartbeat reply pool map: %v\n", poolErr)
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
		h.gcRoutingTablesIfNeeded()
		relayWriter.WriteFrame(frame)

	default:
		// Continuation frames (StreamStart/Chunk/StreamEnd/End/Err/Log).
		// Forward as-is, with whatever XID the cartridge stamped (it
		// echoes back the XID it received on the inbound REQ).
		isTerminal := frame.FrameType.IsTerminal()
		if isTerminal && frame.RoutingId != nil {
			// The handler's RESPONSE terminal is the request's true end
			// at this host (v4): once the body has completed too,
			// release the incoming routing entry and its body-done
			// marker. If the response terminates BEFORE the body END
			// arrives (response-first race), remember it so the body
			// END releases the entry immediately.
			key := makeRxidKey(*frame.RoutingId, frame.Id)
			if _, bodyDone := h.incomingBodyDone[key]; bodyDone {
				delete(h.incomingBodyDone, key)
				delete(h.incomingRxids, key)
				delete(h.incomingRxidsTouched, key)
				h.noteReleasedRid(frame.Id.ToString())
			} else if _, stillIncoming := h.incomingRxids[key]; stillIncoming {
				h.incomingResponseDone[key] = struct{}{}
			}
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

// handleCartridgeDeath processes a cartridge death event.
// stderrTailLimit bounds the stderr a cartridge's death report quotes.
const stderrTailLimit = 2000

func (c *ManagedCartridge) appendStderr(line string) {
	c.stderrMu.Lock()
	defer c.stderrMu.Unlock()
	c.stderrTail += line + "\n"
	if len(c.stderrTail) > stderrTailLimit {
		c.stderrTail = c.stderrTail[len(c.stderrTail)-stderrTailLimit:]
	}
}

func (c *ManagedCartridge) takeStderrTail() string {
	c.stderrMu.Lock()
	defer c.stderrMu.Unlock()
	tail := c.stderrTail
	c.stderrTail = ""
	return tail
}

// stderrDrainGrace is how long a stopped cartridge's drain is given to read
// the last lines it wrote.
const stderrDrainGrace = 500 * time.Millisecond

// stoppedStderr stops the cartridge's process (when it has one) and takes the
// end of what it wrote on stderr: the process's end ends the stream, and the
// drain is given stderrDrainGrace to read to its last line. A descendant
// still holding the pipe keeps it open; what was read by then is what is
// taken.
func (c *ManagedCartridge) stoppedStderr(cmd *exec.Cmd) string {
	if cmd != nil && cmd.Process != nil {
		cmd.Process.Kill()
	}
	if c.stderrDone != nil {
		select {
		case <-c.stderrDone:
		case <-time.After(stderrDrainGrace):
		}
	}
	return strings.TrimRight(c.takeStderrTail(), "\n")
}

// stderrSaid is what a failed start quotes of a cartridge's stderr:
// ". stderr:\n<tail>", or nothing when it wrote nothing.
func stderrSaid(tail string) string {
	if strings.TrimSpace(tail) == "" {
		return ""
	}
	return ". stderr:\n" + tail
}

// drainCartridgeStderr reads a cartridge's stderr line by line for its whole
// life, and returns at EOF (the process closed stderr, normally at death). A
// cartridge logs through LOG frames and writes nothing here itself, so what
// comes is a native library's print or a crash message: each line is logged
// at debug on the default slog logger, and the end of it is kept in the
// cartridge's bounded tail for a death report. Mirrors the reference host's
// stderr drain.
func drainCartridgeStderr(cartridge *ManagedCartridge, stderr io.Reader) {
	name := filepath.Base(cartridge.path)
	scanner := bufio.NewScanner(stderr)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			continue
		}
		slog.Debug("[cartridge stderr] "+line, slog.String("cartridge", name))
		cartridge.appendStderr(line)
	}
}

func (h *CartridgeHost) handleCartridgeDeath(cartridgeIdx int, generation uint64, end streamEnd, relayWriter *relayOutbound) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if cartridgeIdx < 0 || cartridgeIdx >= len(h.cartridges) ||
		h.cartridges[cartridgeIdx].generation != generation {
		return
	}
	cartridge := h.cartridges[cartridgeIdx]
	if cartridge.generation == math.MaxUint64 {
		panic("cartridge process generation exhausted")
	}
	cartridge.generation++
	cartridge.running = false
	clear(cartridge.pendingHeartbeats)

	if cartridge.writerCh != nil {
		close(cartridge.writerCh)
		cartridge.writerCh = nil
	}

	// How the process ended. A retired one is ended by the host; one whose
	// output ended on its own is given time to exit, since a crash closes its
	// output before it is collected; one that wrote something that is not a
	// frame is ended now.
	ended := processEnd{kind: processNone}
	if cartridge.cmd != nil && cartridge.cmd.Process != nil {
		wait := time.Duration(0)
		if !cartridge.retired && (end.kind == streamClosed || end.kind == streamBroken) {
			wait = exitWaitLimit
		}
		ended = awaitExit(cartridge.cmd.Process, wait)
	}
	cartridge.cmd = nil
	// The process has ended, so its stderr ends: what it wrote to the last
	// line is what the report quotes.
	stderrTail := cartridge.stoppedStderr(nil)
	cartridge.stderrDone = nil
	for _, pipe := range cartridge.pipes {
		pipe.Close()
	}
	cartridge.pipes = nil

	// Send ERR for all pending requests this cartridge was involved
	// in — both the request bodies it was handling (incomingRxids)
	// and the peer requests it had outstanding (outgoingRids).
	// Mirrors Rust's heartbeat-timeout cleanup in
	// capdag/src/bifaci/host_runtime.rs:1950. The typed XID/RID are
	// stored on the route struct so this path can synthesize a
	// terminal ERR with the correct id form (UUID or uint) without
	// re-parsing the lookup key — re-parsing would lose the uint
	// variant and silently drop the request, leaving the engine
	// blocked forever on a frame that never arrives.
	// A retirement is not a crash: the deployment said this install is no
	// longer wanted. Reporting it as CARTRIDGE_DIED would tell the operator a
	// healthy process crashed. Both are Environment — the cause is outside the
	// engine either way. Mirrors Rust ShutdownReason::RosterRetired.
	deathCode := "CARTRIDGE_DIED"
	deathReason := deathReport(cartridge.path, end, ended)
	if stderrTail != "" {
		deathReason = fmt.Sprintf("%s stderr:\n%s", deathReason, stderrTail)
	}
	if h.cartridges[cartridgeIdx].retired {
		deathCode = "CARTRIDGE_RETIRED"
		deathReason = fmt.Sprintf(
			"cartridge %d retired: it is no longer in the host's desired roster", cartridgeIdx)
	}

	var incomingKeys []rxidKey
	for key, route := range h.incomingRxids {
		if route.cartridgeIdx != cartridgeIdx {
			continue
		}
		errFrame := NewErr(route.rid, deathCode, AttributionClassEnvironment, deathReason, nil)
		xid := route.xid
		errFrame.RoutingId = &xid
		relayWriter.WriteFrame(errFrame)
		incomingKeys = append(incomingKeys, key)
	}
	for _, key := range incomingKeys {
		delete(h.incomingRxids, key)
		delete(h.incomingRxidsTouched, key)
		delete(h.incomingBodyDone, key)
		delete(h.incomingResponseDone, key)
		// The death sweep synthesized ERR terminals for these RIDs above;
		// frames for them classify as benign stragglers.
		h.noteReleasedRid(key.rid)
	}

	var outgoingKeys []string
	for key, route := range h.outgoingRids {
		if route.cartridgeIdx != cartridgeIdx {
			continue
		}
		errFrame := NewErr(route.rid, deathCode, AttributionClassEnvironment, deathReason, nil)
		relayWriter.WriteFrame(errFrame)
		outgoingKeys = append(outgoingKeys, key)
	}
	for _, key := range outgoingKeys {
		delete(h.outgoingRids, key)
		delete(h.outgoingRidsTouched, key)
		h.noteReleasedRid(key)
	}

	// Republish the inventory so the engine sees the cartridge leave (and any
	// surviving cartridges' updated running state).
	h.rebuildCapabilitiesLocked(relayWriter)
}

// sendToCartridge sends a frame to a cartridge via its writer
// channel, or keeps it for a cartridge that is being started. Returns a non-nil error if the cartridge is unreachable
// (already dead, never spawned, or writerCh closed by the death
// handler). The caller is responsible for synthesizing a terminal
// ERR back to the relay when this fails on a request-body frame —
// see `handleRelayFrame`. Mirrors the Rust `send_to_cartridge`
// semantics in capdag/src/bifaci/host_runtime.rs:1438.
func (h *CartridgeHost) sendToCartridge(cartridgeIdx int, frame *Frame) error {
	cartridge := h.cartridges[cartridgeIdx]
	if cartridge.starting != nil {
		cartridge.starting.kept = append(cartridge.starting.kept, frame)
		return nil
	}
	if cartridge.writerCh == nil || !cartridge.running {
		return fmt.Errorf("cartridge %d is not running", cartridgeIdx)
	}
	select {
	case cartridge.writerCh <- frame:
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
func (h *CartridgeHost) readerLoop(cartridgeIdx int, generation uint64, reader *FrameReader) {
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			h.eventCh <- cartridgeEvent{
				cartridgeIdx: cartridgeIdx,
				generation:   generation,
				isDeath:      true,
				streamEnd:    streamEndFromReadError(err),
			}
			return
		}
		h.eventCh <- cartridgeEvent{cartridgeIdx: cartridgeIdx, generation: generation, frame: frame}
	}
}

// beginStartLocked begins to start a registered cartridge (caller must hold
// mu). The start goes on beside the host's loop, on a goroutine of its own, and
// its end comes back as an event. Mirrors the reference begin_start.
func (h *CartridgeHost) beginStartLocked(cartridgeIdx int) {
	cartridge := h.cartridges[cartridgeIdx]
	cartridge.starting = &startingCartridge{}
	go func() {
		h.eventCh <- cartridgeEvent{cartridgeIdx: cartridgeIdx, started: h.startCartridge(cartridge)}
	}()
}

// startCartridge starts a registered cartridge: it holds a bundled one to its
// recorded hash, spawns its process and greets it. The host goes on meanwhile:
// mu is not held. Mirrors the reference start_cartridge.
func (h *CartridgeHost) startCartridge(cartridge *ManagedCartridge) *startEnded {
	failed := func(kind CartridgeAttachmentErrorKind, why string) *startEnded {
		return &startEnded{failure: why, kind: kind}
	}
	if cartridge.path == "" {
		return failed("", "cartridge has no path")
	}

	// A bundled cartridge is held to the hash its build recorded each time it
	// is started: discovery took its caps from the signed manifest and read
	// none of its bytes, so this is where a changed bundle is caught, just
	// before the bytes run. A refusal is permanent for this host.
	if cartridge.bundleSHA256 != nil && cartridge.cartridgeDir != "" {
		record := cartridge.installedCartridgeRecord()
		if record == nil {
			panic(fmt.Sprintf("BUG: the directory-registered cartridge at '%s' carries no identity; every directory registration stamps one", cartridge.cartridgeDir))
		}
		if refusal := VerifyBundledContent(record.Id, record.Version, cartridge.cartridgeDir, *cartridge.bundleSHA256); refusal != nil {
			msg := refusal.Error()
			fmt.Fprintf(os.Stderr, "[CartridgeHost] bundled cartridge refused: %s\n", msg)
			return failed(CartridgeAttachmentErrorKindMisplaced, msg)
		}
	}

	cmd := Command(cartridge.path, cartridge.interpreter)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return failed("", fmt.Sprintf("failed to create stdin pipe: %v", err))
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return failed("", fmt.Sprintf("failed to create stdout pipe: %v", err))
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return failed("", fmt.Sprintf("failed to create stderr pipe: %v", err))
	}

	// In a process group of its own, and ended with this process however it
	// ends (StartCartridge).
	if err := StartCartridge(cmd); err != nil {
		msg := fmt.Sprintf("failed to start cartridge: %v", err)
		return failed(CartridgeAttachmentErrorKindEntryPointMissing, msg)
	}
	// From here the host stops the process when it ends or gives the start up.
	// One it gave up meanwhile is stopped here.
	drained := make(chan struct{})
	h.mu.Lock()
	if cartridge.starting == nil {
		h.mu.Unlock()
		cmd.Process.Kill()
		awaitExit(cmd.Process, exitWaitLimit)
		return failed("", "its start was given up")
	}
	cartridge.cmd = cmd
	cartridge.pipes = []io.Closer{stdout, stderr}
	cartridge.stderrDone = drained
	h.mu.Unlock()
	cartridge.stderrMu.Lock()
	cartridge.stderrTail = ""
	cartridge.stderrMu.Unlock()
	go func() {
		defer close(drained)
		drainCartridgeStderr(cartridge, stderr)
	}()

	reader := NewFrameReader(stdout)
	writer := NewFrameWriter(stdin)

	// The greeting has one deadline from the spawn. A process that ends
	// before it greets ends its output, which ends the handshake at once.
	type greeting struct {
		manifest   []byte
		limits     Limits
		poolStates PoolStates
		err        error
	}
	greeted := make(chan greeting, 1)
	go func() {
		manifest, limits, poolStates, err := HandshakeInitiate(reader, writer)
		greeted <- greeting{manifest, limits, poolStates, err}
	}()
	deadline := time.NewTimer(CartridgeStartTimeout)
	defer deadline.Stop()
	var hello greeting
	select {
	case hello = <-greeted:
	case <-deadline.C:
		said := stderrSaid(cartridge.stoppedStderr(cmd))
		<-greeted // the process is stopped, so its output ends
		awaitExit(cmd.Process, exitWaitLimit)
		msg := fmt.Sprintf("Cartridge '%s' was started but did not greet its host within %d s, so it was stopped%s",
			cartridge.path, int(CartridgeStartTimeout/time.Second), said)
		return failed(CartridgeAttachmentErrorKindHandshakeFailed, msg)
	}
	manifest, limits, poolStates, err := hello.manifest, hello.limits, hello.poolStates, hello.err
	if err != nil {
		ended := "did not start"
		switch end := awaitExit(cmd.Process, exitWaitLimit); end.kind {
		case processExited:
			ended = fmt.Sprintf("ended while starting (%s)", describeExit(end.state))
		case processUnknown:
			ended = fmt.Sprintf("did not start, and whether it exited could not be read (%s)", end.err)
		}
		msg := fmt.Sprintf("Cartridge '%s' %s: HELLO failed: %v%s", cartridge.path, ended, err, stderrSaid(cartridge.stoppedStderr(cmd)))
		return failed(CartridgeAttachmentErrorKindHandshakeFailed, msg)
	}

	reader.SetLimits(limits)
	writer.SetLimits(limits)

	capGroups, parseErr := parseCapGroupsFromManifest(manifest)
	if parseErr != nil {
		return failed("", fmt.Sprintf("failed to parse manifest: %v%s", parseErr, stderrSaid(cartridge.stoppedStderr(cmd))))
	}

	return &startEnded{
		manifest: manifest, limits: limits, poolStates: poolStates, capGroups: capGroups, reader: reader, writer: writer,
	}
}

// finishStart takes the end of a cartridge's start. One that is ready is given
// the frames kept for it, after the policy; one that is not has the failure
// recorded against it, and each request kept for it is told that failure.
// Mirrors the reference finish_start.
func (h *CartridgeHost) finishStart(cartridgeIdx int, ended *startEnded, relayWriter *relayOutbound) {
	h.mu.Lock()
	defer h.mu.Unlock()
	cartridge := h.cartridges[cartridgeIdx]
	starting := cartridge.starting
	cartridge.starting = nil
	// One whose start was given up (its install was retired) has been stopped,
	// and its requests answered.
	if starting == nil {
		return
	}
	if ended.failure != "" {
		cartridge.helloFailed = true
		if ended.kind != "" {
			cartridge.recordAttachmentError(ended.kind, ended.failure)
		}
		cartridge.cmd = nil
		// The RelayNotify goes first: it carries the failure against the
		// cartridge, to a switch that reads the refusal next.
		h.rebuildCapabilitiesLocked(relayWriter)
		h.refuseKeptLocked(cartridgeIdx, cartridge.refusalCode(), ended.failure, relayWriter)
		return
	}
	if cartridge.generation == math.MaxUint64 {
		panic("BUG: a cartridge's process generation overflowed")
	}
	cartridge.manifest = ended.manifest
	cartridge.limits = ended.limits
	cartridge.poolStates = ended.poolStates
	cartridge.capGroups = ended.capGroups
	cartridge.caps = flattenCapURNs(ended.capGroups)
	cartridge.running = true
	cartridge.generation++
	// Room for the policy and what was kept, beside what follows.
	writerCh := make(chan *Frame, 64+1+len(starting.kept))
	cartridge.writerCh = writerCh
	// Given before the requests it was started for: the writer channel is
	// ordered, so the policy precedes them.
	h.givePolicyLocked(cartridgeIdx)
	for _, frame := range starting.kept {
		writerCh <- frame
	}
	h.rebuildCapabilitiesLocked(relayWriter)

	go h.writerLoop(ended.writer, writerCh)
	go h.readerLoop(cartridgeIdx, cartridge.generation, ended.reader)
}

// refuseKeptLocked answers every request that waits for a cartridge to be
// started with why it will not be, and forgets them (caller must hold mu). A
// cartridge that never ran has no other request, and has made none.
func (h *CartridgeHost) refuseKeptLocked(cartridgeIdx int, code, why string, relayWriter *relayOutbound) {
	for key, route := range h.incomingRxids {
		if route.cartridgeIdx != cartridgeIdx {
			continue
		}
		delete(h.incomingRxids, key)
		delete(h.incomingRxidsTouched, key)
		delete(h.incomingBodyDone, key)
		delete(h.incomingResponseDone, key)
		// What the switch still sends of it is a straggler.
		h.noteReleasedRid(key.rid)
		errFrame := NewErr(route.rid, code, AttributionClassEnvironment, why, nil)
		xid := route.xid
		errFrame.RoutingId = &xid
		relayWriter.WriteFrame(errFrame)
	}
}

// buildInstalledCartridgeIdentities builds the installed-cartridge inventory
// the host advertises to the engine. Cartridges that have permanently failed
// HELLO are filtered out, and so are cartridges with no resolvable
// installedIdentity — identity gates advertisement, mirroring the reference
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

	var installed []InstalledCartridgeRecord
	for idx, cartridge := range h.cartridges {
		// Retired installs are gone from the inventory entirely —
		// retirement is not a failure, there is nothing to report.
		// Mirrors the reference build_installed_cartridge_identities.
		if cartridge.removed {
			continue
		}

		// cap_groups is the manifest-derived source of truth, captured at
		// probe-time HELLO for both the dir-registered and binary-registered
		// paths.
		capGroups := cartridge.capGroups

		stats := &CartridgeRuntimeStats{
			Pools:                    cartridge.poolStates,
			Running:                  cartridge.running,
			ActiveRequestCount:       activeCounts[idx],
			PeerRequestCount:         peerCounts[idx],
			LastHeartbeatUnixSeconds: cartridge.LastHeartbeatUnixSeconds,
			RestartCount:             cartridge.RestartCount,
			ProtocolDropsTotal:       cartridge.protocolDropsTotal,
		}
		if cartridge.cmd != nil && cartridge.cmd.Process != nil {
			pid := uint32(cartridge.cmd.Process.Pid)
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

		// A cartridge whose HELLO permanently failed (e.g. a pre-v4 binary
		// hard-rejected by the version check) stays IN the inventory with
		// an attachment error — never silently absent. It carries no
		// cap_groups, so it is never routable. Mirrors the reference
		// build_installed_cartridge_identities.
		// The reason recorded against the cartridge (a host's refusal to start
		// it, for one) is the one advertised; only a cartridge with none
		// recorded is reported as a failed handshake.
		if cartridge.helloFailed {
			out.CapGroups = nil
			if out.AttachmentError == nil {
				out.AttachmentError = &CartridgeAttachmentError{
					Kind: CartridgeAttachmentErrorKindHandshakeFailed,
					Message: "HELLO handshake failed (protocol version mismatch or " +
						"malformed manifest) — rebuild the cartridge against the " +
						"current protocol",
					DetectedAtUnixSeconds: unixSecondsNow(),
				}
			}
			installed = append(installed, out)
			continue
		}

		// Healthy: overlay the live cap_groups (source of truth from HELLO).
		out.CapGroups = capGroups
		installed = append(installed, out)
	}
	// Discovery outcomes the host doesn't manage (incompatible installs)
	// ride every advertisement so no republish can erase them.
	installed = append(installed, h.staticInventoryRecords...)
	return installed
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

	if len(installed) == 0 {
		h.capabilities = nil
	} else {
		payload := RelayNotifyCapabilitiesPayload{InstalledCartridges: installed}
		capsJSON, err := json.Marshal(payload)
		if err != nil {
			h.capabilities = nil
		} else {
			h.capabilities = capsJSON
		}
	}

	if relayWriter == nil {
		return
	}
	// Publish a RelayNotify so the engine sees the current inventory. An empty
	// roster is published as an empty installed_cartridges list (not skipped)
	// so the engine can observe a cartridge being retired.
	payload := RelayNotifyCapabilitiesPayload{InstalledCartridges: installed}
	if installed == nil {
		payload.InstalledCartridges = []InstalledCartridgeRecord{}
	}
	notifyBytes, err := json.Marshal(payload)
	if err != nil {
		return
	}
	// Advertise the host's REAL aggregate limits — the element-wise minimum
	// over every running cartridge's negotiated handshake limits. Sending
	// defaults here would clobber genuine negotiations on every republish.
	// Mirrors Rust CartridgeHostRuntime::rebuild_capabilities.
	limits := h.aggregateLimits()
	frame := NewRelayNotify(notifyBytes, limits.MaxFrame, limits.MaxChunk, limits.MaxReorderBuffer, limits.InitialCredit)
	relayWriter.WriteFrame(frame)
}

// aggregateLimits computes the element-wise minimum over the negotiated
// limits of every running cartridge; defaults when none are running. This is
// what the host is actually able to honor across its fleet. Caller must hold
// h.mu. Mirrors Rust CartridgeHostRuntime::aggregate_limits.
func (h *CartridgeHost) aggregateLimits() Limits {
	limits := DefaultLimits()
	for _, cartridge := range h.cartridges {
		if !cartridge.running {
			continue
		}
		limits.MaxFrame = min(limits.MaxFrame, cartridge.limits.MaxFrame)
		limits.MaxChunk = min(limits.MaxChunk, cartridge.limits.MaxChunk)
		limits.MaxReorderBuffer = min(limits.MaxReorderBuffer, cartridge.limits.MaxReorderBuffer)
		limits.InitialCredit = min(limits.InitialCredit, cartridge.limits.InitialCredit)
	}
	return limits
}

// killAllCartridges stops all managed cartridges.
func (h *CartridgeHost) killAllCartridges() {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, cartridge := range h.cartridges {
		// One being started is stopped with it.
		cartridge.starting = nil
		if cartridge.writerCh != nil {
			close(cartridge.writerCh)
			cartridge.writerCh = nil
		}
		if cartridge.cmd != nil && cartridge.cmd.Process != nil {
			cartridge.cmd.Process.Kill()
		}
		cartridge.running = false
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

// flattenCapURNs walks a slice of CapGroups and returns the flat list of
// cap URN strings, preserving order.
func flattenCapURNs(groups []CapGroup) []string {
	var caps []string
	for _, group := range groups {
		for _, c := range group.Caps {
			urn := c.Urn.String()
			if urn != "" {
				caps = append(caps, urn)
			}
		}
	}
	return caps
}
