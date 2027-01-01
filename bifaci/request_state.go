package bifaci

// =============================================================================
// Unified per-request state for routing runtimes (protocol v4, L7/L8).
//
// One RequestState per in-flight request replaces the parallel routing maps
// (routing entry, origin, peer markers, parent->child links, response
// channel, rid->xid index) that previously had to be mutated consistently by
// hand. Registration and termination are single operations: a request is
// registered once and terminated once (End | Err | Cancelled | MasterDied);
// after Terminate returns, zero state for the key remains (L7).
//
// The table is also the observability substrate: per-stream flow counters,
// phase tracking, and a bounded ring of recently-terminated summaries feed
// the protocol stats snapshots (L8) without retaining routing state.
//
// (matches Rust src/bifaci/request_state.rs)
// =============================================================================

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"sync"
	"time"

	model "github.com/machinefabric/capdag-go/formal"
	lungo "github.com/machinefabric/lungo-go"
)

// RequestKey is (XID, RID) — the unique key of a routed request.
// MessageId is not comparable (it carries a byte slice), so RequestKey
// cannot be used directly as a Go map key; RequestTable derives a string key
// via RequestKey.mapKey, mirroring the FlowKey pattern already established
// in frame_helpers.go/frame.go.
type RequestKey struct {
	Xid MessageId
	Rid MessageId
}

// NewRequestKey builds a RequestKey from its XID and RID.
func NewRequestKey(xid, rid MessageId) RequestKey {
	return RequestKey{Xid: xid, Rid: rid}
}

// mapKey derives the comparable string form of the key used to index the
// table's internal maps.
func (k RequestKey) mapKey() string {
	return k.Xid.ToString() + "\x1f" + k.Rid.ToString()
}

// RequestRoutingEntry is where a request came from and where it is going, as
// master indices. Named RequestRoutingEntry (not RoutingEntry) because the
// bifaci Go package is a single flat namespace and relay_switch.go already
// declares an unrelated retired RoutingEntry for its own request routing
// map; Rust's module system lets request_state::RoutingEntry and
// relay_switch::RoutingEntry coexist, Go's flat package cannot.
// (matches Rust request_state::RoutingEntry)
type RequestRoutingEntry struct {
	// SourceMasterIdx is the master the request arrived from (nil = external
	// caller / engine).
	SourceMasterIdx *int
	// DestinationMasterIdx is the master the request was dispatched to.
	DestinationMasterIdx int
}

// TerminalKind is how a request's lifecycle ended. (matches Rust TerminalKind)
type TerminalKind uint8

const (
	TerminalKindEnd TerminalKind = iota
	TerminalKindErr
	TerminalKindCancelled
	TerminalKindMasterDied
)

// AsStr returns the stable snake_case name (matches Rust TerminalKind::as_str).
func (k TerminalKind) AsStr() string {
	switch k {
	case TerminalKindEnd:
		return "end"
	case TerminalKindErr:
		return "err"
	case TerminalKindCancelled:
		return "cancelled"
	case TerminalKindMasterDied:
		return "master_died"
	default:
		panic(fmt.Sprintf("BUG: TerminalKind %d not covered by AsStr", uint8(k)))
	}
}

// String implements fmt.Stringer.
func (k TerminalKind) String() string { return k.AsStr() }

// MarshalJSON serializes as the stable snake_case name — the snapshot shape
// is the mirror contract (TEST7087).
func (k TerminalKind) MarshalJSON() ([]byte, error) {
	return json.Marshal(k.AsStr())
}

// UnmarshalJSON parses the stable snake_case name.
func (k *TerminalKind) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	switch s {
	case "end":
		*k = TerminalKindEnd
	case "err":
		*k = TerminalKindErr
	case "cancelled":
		*k = TerminalKindCancelled
	case "master_died":
		*k = TerminalKindMasterDied
	default:
		return fmt.Errorf("unknown TerminalKind %q", s)
	}
	return nil
}

// TerminalKindOfFrame is the end a frame of this type is, if it is one: END
// or ERR. Cancellation and a dead master end a request without a frame of its
// flow. The proved model's decision (formal/CapDAG/Bifaci/Request.lean).
// (matches Rust TerminalKind::of_frame)
func TerminalKindOfFrame(frameType FrameType) (TerminalKind, bool) {
	terminal := decided(model.TerminalOf(frameType.model()))
	if !terminal.Valid {
		return 0, false
	}
	switch terminal.Value.(type) {
	case model.TerminalFinished:
		return TerminalKindEnd, true
	case model.TerminalFailed:
		return TerminalKindErr, true
	case model.TerminalCancelled:
		return TerminalKindCancelled, true
	case model.TerminalMasterDied:
		return TerminalKindMasterDied, true
	default:
		panic(fmt.Sprintf("BUG: unknown terminal %T", terminal.Value))
	}
}

// Disposition is where a routing runtime sends a frame (L6): to its request;
// nowhere, because it crossed its request's end in flight; or nowhere, because
// no such request is known — which is the one that means something went wrong.
// (matches Rust Disposition)
type Disposition uint8

const (
	DispositionRoute Disposition = iota
	// DispositionStraggler is a benign post-terminal straggler: counted,
	// never a drop.
	DispositionStraggler
	// DispositionNoRoute is a routing anomaly: a counted no_route drop.
	DispositionNoRoute
)

// DispositionOf is the model's decision, given whether the frame's request is
// live here and whether it ended lately.
func DispositionOf(live, endedLately bool) Disposition {
	switch disposition := decided(model.Dispose(live, endedLately)).(type) {
	case model.DispositionRoute:
		return DispositionRoute
	case model.DispositionStraggler:
		return DispositionStraggler
	case model.DispositionNoRoute:
		return DispositionNoRoute
	default:
		panic(fmt.Sprintf("BUG: unknown disposition %T", disposition))
	}
}

// RequestPhase is the live phase of a request. Terminated never appears in
// the active table — termination removes the entry (L7) and leaves a
// TerminatedSummary in the recent ring instead. (matches Rust RequestPhase)
type RequestPhase uint8

const (
	// RequestPhaseCreated: registered; no flow frames observed yet.
	RequestPhaseCreated RequestPhase = iota
	// RequestPhaseStreaming: at least one flow frame has moved through the runtime.
	RequestPhaseStreaming
)

// AsStr returns the stable snake_case name.
func (p RequestPhase) AsStr() string {
	switch p {
	case RequestPhaseCreated:
		return "created"
	case RequestPhaseStreaming:
		return "streaming"
	default:
		panic(fmt.Sprintf("BUG: RequestPhase %d not covered by AsStr", uint8(p)))
	}
}

// String implements fmt.Stringer.
func (p RequestPhase) String() string { return p.AsStr() }

// after is the phase once a frame of this type has moved: the model's.
func (p RequestPhase) after(frameType FrameType) RequestPhase {
	var phase model.Phase = model.PhaseCreated{}
	if p == RequestPhaseStreaming {
		phase = model.PhaseStreaming{}
	}
	switch next := decided(model.After(phase, frameType.model())).(type) {
	case model.PhaseCreated:
		return RequestPhaseCreated
	case model.PhaseStreaming:
		return RequestPhaseStreaming
	default:
		panic(fmt.Sprintf("BUG: unknown phase %T", next))
	}
}

// MarshalJSON serializes as the stable snake_case name.
func (p RequestPhase) MarshalJSON() ([]byte, error) {
	return json.Marshal(p.AsStr())
}

// UnmarshalJSON parses the stable snake_case name.
func (p *RequestPhase) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	switch s {
	case "created":
		*p = RequestPhaseCreated
	case "streaming":
		*p = RequestPhaseStreaming
	default:
		return fmt.Errorf("unknown RequestPhase %q", s)
	}
	return nil
}

// FrameDirection is the direction of a recorded frame relative to this
// runtime. (matches Rust FrameDirection)
type FrameDirection uint8

const (
	FrameDirectionInbound FrameDirection = iota
	FrameDirectionOutbound
)

// StreamKey is a comparable stand-in for Rust's Option<String> stream_id key
// (frames not tied to a specific stream — REQ, END, ERR, LOG — use the zero
// value with Present=false). Mirrors the creditGateKey pattern in credit.go.
type StreamKey struct {
	Present bool
	ID      string
}

// streamKeyFromPtr builds a StreamKey from a frame's *string stream id.
func streamKeyFromPtr(streamID *string) StreamKey {
	if streamID == nil {
		return StreamKey{}
	}
	return StreamKey{Present: true, ID: *streamID}
}

// ptr returns the *string form of this key (nil when not Present), for
// reconstructing snapshot stream_id fields.
func (k StreamKey) ptr() *string {
	if !k.Present {
		return nil
	}
	id := k.ID
	return &id
}

// StreamFlowStats is per-stream flow accounting. Keyed by stream_id (a
// StreamKey with Present=false = frames not tied to a specific stream: REQ,
// END, ERR, LOG). (matches Rust StreamFlowStats)
type StreamFlowStats struct {
	FramesIn  uint64 `json:"frames_in"`
	FramesOut uint64 `json:"frames_out"`
	BytesIn   uint64 `json:"bytes_in"`
	BytesOut  uint64 `json:"bytes_out"`
	ChunksIn  uint64 `json:"chunks_in"`
	ChunksOut uint64 `json:"chunks_out"`
	// CreditOutstanding is the stream's REMAINING credit window as observed
	// by this runtime: the negotiated initial window, plus credits granted
	// through this runtime, minus chunks that consumed them (in either
	// direction — a stream's chunks flow one way and its grants the other).
	// Non-negative in healthy operation; a negative value means the producer
	// overran its window. Diagnostic — the endpoints hold the authoritative
	// windows.
	CreditOutstanding int64 `json:"credit_outstanding"`
	// Unbounded: stream announced with unbounded=true (no length promise).
	Unbounded bool `json:"unbounded"`
	// Ended: STREAM_END observed.
	Ended bool `json:"ended"`
}

// RequestState is everything a routing runtime knows about one in-flight
// request. (matches Rust RequestState)
type RequestState struct {
	// admissionPermit is the process slot this request owns, released exactly
	// once when the request terminates. nil for requests that took no permit
	// (peer calls and relay-internal probes).
	admissionPermit *AdmissionPermit

	Routing RequestRoutingEntry
	// Origin is the master index the response must return to (nil = external caller).
	Origin *int
	// ExternalChannel is the response delivery channel for externally-registered
	// requests (nil if this request has none).
	ExternalChannel chan<- Frame
	// hostQuestion is the question this request puts to its host, for the
	// identity requests by which a switch asks a host whether it answers.
	hostQuestion *hostQuestion
	// IsPeer: whether this is a cartridge-initiated peer invocation.
	IsPeer bool
	// CapUrn is the cap URN of the originating REQ, when known at registration
	// — the request's nameable identity on the L8 surface. Without it a stats
	// snapshot shows only anonymous rids, making background chatter
	// indistinguishable from run traffic.
	CapUrn *string
	// Children: child peer calls spawned under this request (cancel cascade).
	Children []RequestKey
	Phase    RequestPhase
	// Streams: per-stream flow stats (StreamKey{Present:false} = non-stream frames).
	Streams map[StreamKey]*StreamFlowStats
	// InitialCredit is the NEGOTIATED initial credit window of this request's
	// destination — the ledger seed for every stream (see
	// StreamFlowStats.CreditOutstanding).
	InitialCredit uint64
	CreatedAt     time.Time
	LastActivity  time.Time
}

// NewRequestState creates a RequestState. (matches Rust RequestState::new)
func NewRequestState(routing RequestRoutingEntry, origin *int, externalChannel chan<- Frame, isPeer bool, initialCredit uint64) *RequestState {
	now := time.Now()
	return &RequestState{
		Routing:         routing,
		Origin:          origin,
		ExternalChannel: externalChannel,
		IsPeer:          isPeer,
		Phase:           RequestPhaseCreated,
		Streams:         make(map[StreamKey]*StreamFlowStats),
		InitialCredit:   initialCredit,
		CreatedAt:       now,
		LastActivity:    now,
	}
}

// WithCapUrn attaches the originating REQ's cap URN — the request's nameable
// identity in observability surfaces. Returns the receiver for chaining
// (matches Rust RequestState::with_cap_urn's builder style).
// WithAdmissionPermit attaches the admission permit this request owns. The
// request table releases it on Terminate, so a slot is returned exactly once —
// on End, Err, Cancel, or master death. Mirrors Rust
// RequestState::with_admission_permit.
func (s *RequestState) WithAdmissionPermit(permit *AdmissionPermit) *RequestState {
	s.admissionPermit = permit
	return s
}

// withHostQuestion marks the request as the one that puts question to its host.
func (s *RequestState) withHostQuestion(question *hostQuestion) *RequestState {
	s.hostQuestion = question
	return s
}

func (s *RequestState) WithCapUrn(capUrn *string) *RequestState {
	s.CapUrn = capUrn
	return s
}

// record accounts for one frame moving through the runtime for this request.
func (s *RequestState) record(direction FrameDirection, frame *Frame) {
	s.LastActivity = time.Now()
	s.Phase = s.Phase.after(frame.FrameType)
	key := streamKeyFromPtr(frame.StreamId)
	stats, ok := s.Streams[key]
	if !ok {
		// A fresh stream starts with the NEGOTIATED initial window (L10):
		// the producer may send that many chunks before any CREDIT frame
		// arrives, so a ledger that starts at zero reads every healthy
		// stream as negative by exactly the initial window.
		stats = &StreamFlowStats{CreditOutstanding: int64(s.InitialCredit)}
		s.Streams[key] = stats
	}
	bytes := uint64(len(frame.Payload))
	switch direction {
	case FrameDirectionInbound:
		stats.FramesIn++
		stats.BytesIn += bytes
		if frame.FrameType == FrameTypeChunk {
			stats.ChunksIn++
		}
	case FrameDirectionOutbound:
		stats.FramesOut++
		stats.BytesOut += bytes
		if frame.FrameType == FrameTypeChunk {
			stats.ChunksOut++
		}
	}
	// A chunk consumes one credit from ITS stream's window regardless of
	// which way it flows past this runtime — a stream's chunks all flow one
	// direction, and its grants flow the other. What a frame does to the
	// ledger is the model's decision: one less for a chunk, more by a grant,
	// and nothing otherwise.
	var granted uint64
	if cc := frame.CreditCount(); cc != nil {
		granted = *cc
	}
	ledger := decided(model.Ledger(big.NewInt(stats.CreditOutstanding), frame.FrameType.model(), nat(granted)))
	if !ledger.IsInt64() {
		panic(fmt.Sprintf("BUG: stream credit ledger %s does not fit an int64", ledger))
	}
	stats.CreditOutstanding = ledger.Int64()
	switch frame.FrameType {
	case FrameTypeStreamStart:
		if frame.IsUnbounded() {
			stats.Unbounded = true
		}
	case FrameTypeStreamEnd:
		stats.Ended = true
	}
}

// TerminatedSummary is a summary of a finished request, retained in a
// bounded ring for stats. (matches Rust TerminatedSummary)
type TerminatedSummary struct {
	Xid  string       `json:"xid"`
	Rid  string       `json:"rid"`
	Kind TerminalKind `json:"kind"`
	// CancelCode / CancelClass / CancelReason are WHY a Cancelled termination
	// happened — the Cancel's attribution in the ERR vocabulary (the terminal
	// code, always present for a cancelled kind; the class, absent for an
	// unattributed cancel; the reason). Never present for any other kind.
	// Surfaces read them to say "aborted — step X failed" instead of the one
	// word "cancelled".
	CancelCode   *string           `json:"cancel_code,omitempty"`
	CancelClass  *AttributionClass `json:"cancel_class,omitempty"`
	CancelReason *string           `json:"cancel_reason,omitempty"`
	IsPeer       bool              `json:"is_peer"`
	CapUrn       *string           `json:"cap_urn"`
	LifetimeMs   uint64            `json:"lifetime_ms"`
	FramesIn     uint64            `json:"frames_in"`
	FramesOut    uint64            `json:"frames_out"`
	BytesIn      uint64            `json:"bytes_in"`
	BytesOut     uint64            `json:"bytes_out"`
}

// RecentTerminatedCap is how many terminated-request summaries the ring
// retains. (matches Rust RECENT_TERMINATED_CAP)
const RecentTerminatedCap = 64

// TerminateObserver is called with every termination's summary, synchronously
// under the table's guard (whatever lock the owning runtime uses) —
// observers must be cheap and non-blocking (an engine aggregating per-run
// history, a test recorder). The bounded ring serves polling; this hook
// serves accumulation that must not miss terminations between polls (the
// ring evicts at RecentTerminatedCap).
type TerminateObserver func(*TerminatedSummary)

// requestEntry pairs a live RequestState with the RequestKey it was
// registered under, so RequestTable.Keys/KeysWhere can reconstruct the
// original (XID, RID) MessageId pair from the string-keyed internal map.
type requestEntry struct {
	key   RequestKey
	state *RequestState
}

// RequestTable is the unified request table (L7): one entry per in-flight
// request, one registration, one termination, plus the rid->xid secondary
// index and the recently-terminated ring.
//
// NOT internally synchronized — the owning runtime guards it with its own
// lock, mirroring the Rust reference (RequestTable is a plain struct wrapped
// externally in a lock) and the Swift/ObjC mirror. (matches Rust RequestTable)
type RequestTable struct {
	entries map[string]*requestEntry
	// ridIndex maps a RID's string form to the XID it is currently indexed
	// to — the secondary index for continuation frames arriving without a
	// full RequestKey.
	ridIndex         map[string]MessageId
	recentTerminated []TerminatedSummary
	// recentCapacity is how many ended requests the ring keeps:
	// RecentTerminatedCap, except in the model's scripts, which fill a small
	// ring to see the oldest forgotten.
	recentCapacity    int
	totalRegistered   uint64
	terminatedByKind  map[string]uint64
	terminateObserver TerminateObserver
}

// NewRequestTable creates an empty RequestTable. (matches Rust RequestTable::new)
func NewRequestTable() *RequestTable {
	return newRequestTableKeeping(RecentTerminatedCap)
}

// newRequestTableKeeping creates a table whose ring of ended requests keeps
// this many. (matches Rust RequestTable::with_recent_capacity)
func newRequestTableKeeping(recentCapacity int) *RequestTable {
	return &RequestTable{
		entries:          make(map[string]*requestEntry),
		ridIndex:         make(map[string]MessageId),
		recentCapacity:   recentCapacity,
		terminatedByKind: make(map[string]uint64),
	}
}

// Register registers a request. A request is registered exactly once (L7):
// re-registering a live key, or a RID already indexed to a different XID, is
// a protocol violation and is rejected. (matches Rust RequestTable::register)
func (t *RequestTable) Register(key RequestKey, state *RequestState) error {
	mk := key.mapKey()
	if _, exists := t.entries[mk]; exists {
		return fmt.Errorf(
			"request (%s, %s) already registered — a request is registered exactly once (L7)",
			key.Xid.ToString(), key.Rid.ToString(),
		)
	}
	ridKey := key.Rid.ToString()
	if existingXid, ok := t.ridIndex[ridKey]; ok {
		if !existingXid.Equals(key.Xid) {
			return fmt.Errorf(
				"rid %s already indexed to xid %s — cannot re-index to xid %s (L7)",
				ridKey, existingXid.ToString(), key.Xid.ToString(),
			)
		}
	}
	t.ridIndex[ridKey] = key.Xid
	t.entries[mk] = &requestEntry{key: key, state: state}
	t.totalRegistered++
	return nil
}

// Get returns the live state for key, or nil if not registered.
// (matches Rust RequestTable::get)
func (t *RequestTable) Get(key RequestKey) *RequestState {
	e, ok := t.entries[key.mapKey()]
	if !ok {
		return nil
	}
	return e.state
}

// Contains reports whether key is live. (matches Rust RequestTable::contains)
func (t *RequestTable) Contains(key RequestKey) bool {
	_, ok := t.entries[key.mapKey()]
	return ok
}

// XidForRid looks up the XID a bare RID belongs to (continuation frames
// arriving without routing IDs). (matches Rust RequestTable::xid_for_rid)
func (t *RequestTable) XidForRid(rid MessageId) (MessageId, bool) {
	xid, ok := t.ridIndex[rid.ToString()]
	return xid, ok
}

// Terminate terminates a request: removes the entry and its rid index
// atomically, records a summary, and returns the removed state (children for
// cancel cascades, the external channel for final delivery). After this
// returns, zero state for the key remains (L7). Returns nil if the key is
// not live (already terminated — termination happens exactly once).
// (matches Rust RequestTable::terminate)
//
// Cancelled terminations go through TerminateCancelled — a cancellation
// without a cause is not a state this table represents.
func (t *RequestTable) Terminate(key RequestKey, kind TerminalKind) *RequestState {
	if kind == TerminalKindCancelled {
		panic("RequestTable.Terminate: Cancelled terminations carry a cause — use TerminateCancelled")
	}
	return t.terminateWith(key, kind, nil, nil, nil)
}

// TerminateCancelled terminates a request as cancelled, recording WHY (the
// Cancel frame's cause and detail) on its summary.
// (matches Rust RequestTable::terminate_cancelled)
func (t *RequestTable) TerminateCancelled(key RequestKey, reason CancelReason) *RequestState {
	code := reason.TerminalCode()
	var class *AttributionClass
	if reason.Class != nil {
		c := *reason.Class
		class = &c
	}
	var message *string
	if reason.Message != nil {
		m := *reason.Message
		message = &m
	}
	return t.terminateWith(key, TerminalKindCancelled, &code, class, message)
}

func (t *RequestTable) terminateWith(key RequestKey, kind TerminalKind, cancelCode *string, cancelClass *AttributionClass, cancelReason *string) *RequestState {
	mk := key.mapKey()
	e, ok := t.entries[mk]
	if !ok {
		return nil
	}
	delete(t.entries, mk)
	// Only remove the rid index if it points at THIS xid — a re-used RID
	// under another XID (never valid per Register, but defensive against the
	// impossible) must not lose its index.
	ridKey := key.Rid.ToString()
	if existingXid, ok := t.ridIndex[ridKey]; ok && existingXid.Equals(key.Xid) {
		delete(t.ridIndex, ridKey)
	}

	state := e.state
	// Terminal state reached: give the cartridge its slot back. Exactly once —
	// Terminate removes the entry before this point, so no other path can
	// double-release.
	state.admissionPermit.Release()
	var framesIn, framesOut, bytesIn, bytesOut uint64
	for _, s := range state.Streams {
		framesIn += s.FramesIn
		framesOut += s.FramesOut
		bytesIn += s.BytesIn
		bytesOut += s.BytesOut
	}
	if len(t.recentTerminated) >= t.recentCapacity {
		// Evict oldest-first. Copies into a fresh backing array rather than
		// re-slicing in place so the bounded ring never pins an
		// ever-growing underlying array.
		t.recentTerminated = append([]TerminatedSummary{}, t.recentTerminated[1:]...)
	}
	summary := TerminatedSummary{
		Xid:          key.Xid.ToString(),
		Rid:          key.Rid.ToString(),
		Kind:         kind,
		CancelCode:   cancelCode,
		CancelClass:  cancelClass,
		CancelReason: cancelReason,
		IsPeer:       state.IsPeer,
		CapUrn:       state.CapUrn,
		LifetimeMs:   uint64(time.Since(state.CreatedAt).Milliseconds()),
		FramesIn:     framesIn,
		FramesOut:    framesOut,
		BytesIn:      bytesIn,
		BytesOut:     bytesOut,
	}
	t.recentTerminated = append(t.recentTerminated, summary)
	t.terminatedByKind[kind.AsStr()]++
	if t.terminateObserver != nil {
		t.terminateObserver(&t.recentTerminated[len(t.recentTerminated)-1])
	}
	return state
}

// SetTerminateObserver installs the termination observer (see
// TerminateObserver's docs). One observer; installing replaces any previous
// one. (matches Rust RequestTable::set_terminate_observer)
func (t *RequestTable) SetTerminateObserver(observer TerminateObserver) {
	t.terminateObserver = observer
}

// RecordFrame records a frame moving through the runtime for this request.
// Unknown keys are ignored — the caller decides whether that is a counted
// drop (it is, at the routing layer) — recording is accounting, not routing.
// (matches Rust RequestTable::record_frame)
// RecentlyTerminatedRid reports whether this RID belongs to a recently
// terminated request (the bounded recentTerminated ring).
//
// This is the discriminator between the two ways a frame can arrive with no
// routing state. A hit here means the frame CROSSED its request's terminal in
// flight — the ordinary teardown race of credit-based flow control (a grant
// or straggler emitted before the sender observed END/ERR) — which receivers
// count as a BENIGN post-terminal straggler (nothing went wrong; never a
// drop). A miss means the table has never known the RID
// within the ring's horizon: a genuine no_route anomaly worth alarming on.
// The ring holds the last RecentTerminatedCap terminations; the race window
// is milliseconds, so eviction cannot misclassify a real race, only age a
// pathologically late frame back into no_route — where something that stale
// belongs.
func (t *RequestTable) RecentlyTerminatedRid(rid MessageId) bool {
	ridStr := rid.ToString()
	for i := range t.recentTerminated {
		if t.recentTerminated[i].Rid == ridStr {
			return true
		}
	}
	return false
}

// Disposition is where a frame for rid goes: to its live request, nowhere as
// a benign straggler of a request that ended lately, or nowhere as a
// no_route anomaly. (matches Rust RequestTable::disposition)
func (t *RequestTable) Disposition(rid MessageId) Disposition {
	_, live := t.ridIndex[rid.ToString()]
	return DispositionOf(live, t.RecentlyTerminatedRid(rid))
}

// TotalRegistered is how many requests were ever registered here.
func (t *RequestTable) TotalRegistered() uint64 { return t.totalRegistered }

func (t *RequestTable) RecordFrame(key RequestKey, direction FrameDirection, frame *Frame) {
	if e, ok := t.entries[key.mapKey()]; ok {
		e.state.record(direction, frame)
	}
}

// LinkChild registers a child peer call under its parent (cancel cascade).
// (matches Rust RequestTable::link_child)
func (t *RequestTable) LinkChild(parent RequestKey, child RequestKey) {
	if e, ok := t.entries[parent.mapKey()]; ok {
		e.state.Children = append(e.state.Children, child)
	}
}

// Keys returns the keys of all live requests (for sweeps). A fresh slice, so
// the caller can mutate the table while iterating.
// (matches Rust RequestTable::keys)
func (t *RequestTable) Keys() []RequestKey {
	keys := make([]RequestKey, 0, len(t.entries))
	for _, e := range t.entries {
		keys = append(keys, e.key)
	}
	return keys
}

// KeysWhere returns the keys of live requests matching a predicate on their
// state. (matches Rust RequestTable::keys_where)
func (t *RequestTable) KeysWhere(pred func(*RequestState) bool) []RequestKey {
	var keys []RequestKey
	for _, e := range t.entries {
		if pred(e.state) {
			keys = append(keys, e.key)
		}
	}
	return keys
}

// Len returns the number of live requests. (matches Rust RequestTable::len)
func (t *RequestTable) Len() int {
	return len(t.entries)
}

// IsEmpty reports whether the table has no live requests.
// (matches Rust RequestTable::is_empty)
func (t *RequestTable) IsEmpty() bool {
	return len(t.entries) == 0
}

// StreamSnapshot is one stream's stats in a snapshot. Serializes stream_id
// alongside the flattened StreamFlowStats fields (Go's encoding/json has no
// serde(flatten) equivalent, so MarshalJSON does it by hand — mirrors the
// Swift port's manual Codable implementation for the same reason).
// (matches Rust StreamSnapshot)
type StreamSnapshot struct {
	StreamId *string
	Stats    StreamFlowStats
}

// MarshalJSON flattens Stats' fields alongside stream_id.
func (s StreamSnapshot) MarshalJSON() ([]byte, error) {
	type flattened struct {
		StreamId          *string `json:"stream_id"`
		FramesIn          uint64  `json:"frames_in"`
		FramesOut         uint64  `json:"frames_out"`
		BytesIn           uint64  `json:"bytes_in"`
		BytesOut          uint64  `json:"bytes_out"`
		ChunksIn          uint64  `json:"chunks_in"`
		ChunksOut         uint64  `json:"chunks_out"`
		CreditOutstanding int64   `json:"credit_outstanding"`
		Unbounded         bool    `json:"unbounded"`
		Ended             bool    `json:"ended"`
	}
	return json.Marshal(flattened{
		StreamId:          s.StreamId,
		FramesIn:          s.Stats.FramesIn,
		FramesOut:         s.Stats.FramesOut,
		BytesIn:           s.Stats.BytesIn,
		BytesOut:          s.Stats.BytesOut,
		ChunksIn:          s.Stats.ChunksIn,
		ChunksOut:         s.Stats.ChunksOut,
		CreditOutstanding: s.Stats.CreditOutstanding,
		Unbounded:         s.Stats.Unbounded,
		Ended:             s.Stats.Ended,
	})
}

// UnmarshalJSON un-flattens stream_id + StreamFlowStats fields.
func (s *StreamSnapshot) UnmarshalJSON(data []byte) error {
	type flattened struct {
		StreamId          *string `json:"stream_id"`
		FramesIn          uint64  `json:"frames_in"`
		FramesOut         uint64  `json:"frames_out"`
		BytesIn           uint64  `json:"bytes_in"`
		BytesOut          uint64  `json:"bytes_out"`
		ChunksIn          uint64  `json:"chunks_in"`
		ChunksOut         uint64  `json:"chunks_out"`
		CreditOutstanding int64   `json:"credit_outstanding"`
		Unbounded         bool    `json:"unbounded"`
		Ended             bool    `json:"ended"`
	}
	var f flattened
	if err := json.Unmarshal(data, &f); err != nil {
		return err
	}
	s.StreamId = f.StreamId
	s.Stats = StreamFlowStats{
		FramesIn:          f.FramesIn,
		FramesOut:         f.FramesOut,
		BytesIn:           f.BytesIn,
		BytesOut:          f.BytesOut,
		ChunksIn:          f.ChunksIn,
		ChunksOut:         f.ChunksOut,
		CreditOutstanding: f.CreditOutstanding,
		Unbounded:         f.Unbounded,
		Ended:             f.Ended,
	}
	return nil
}

// RequestSnapshot is one live request in a snapshot. (matches Rust RequestSnapshot)
type RequestSnapshot struct {
	Xid    string       `json:"xid"`
	Rid    string       `json:"rid"`
	Phase  RequestPhase `json:"phase"`
	IsPeer bool         `json:"is_peer"`
	// CapUrn is the cap URN of the originating REQ — the request's nameable
	// identity. Absent when unknown, never invented.
	CapUrn            *string          `json:"cap_urn"`
	OriginMaster      *int             `json:"origin_master"`
	DestinationMaster int              `json:"destination_master"`
	AgeMs             uint64           `json:"age_ms"`
	IdleMs            uint64           `json:"idle_ms"`
	Children          uint64           `json:"children"`
	Streams           []StreamSnapshot `json:"streams"`
}

// RequestTableSnapshot is the full table snapshot: the L8 observability
// surface for request state. (matches Rust RequestTableSnapshot)
type RequestTableSnapshot struct {
	Active           []RequestSnapshot   `json:"active"`
	RecentTerminated []TerminatedSummary `json:"recent_terminated"`
	TotalRegistered  uint64              `json:"total_registered"`
	TerminatedByKind map[string]uint64   `json:"terminated_by_kind"`
}

// Snapshot returns a serializable snapshot of the table: live requests +
// recent terminations + lifetime totals. Field names are the mirror
// contract (TEST7087). (matches Rust RequestTable::snapshot)
func (t *RequestTable) Snapshot() RequestTableSnapshot {
	active := make([]RequestSnapshot, 0, len(t.entries))
	for _, e := range t.entries {
		s := e.state
		streams := make([]StreamSnapshot, 0, len(s.Streams))
		for sk, stats := range s.Streams {
			streams = append(streams, StreamSnapshot{StreamId: sk.ptr(), Stats: *stats})
		}
		active = append(active, RequestSnapshot{
			Xid:               e.key.Xid.ToString(),
			Rid:               e.key.Rid.ToString(),
			Phase:             s.Phase,
			IsPeer:            s.IsPeer,
			CapUrn:            s.CapUrn,
			OriginMaster:      s.Origin,
			DestinationMaster: s.Routing.DestinationMasterIdx,
			AgeMs:             uint64(time.Since(s.CreatedAt).Milliseconds()),
			IdleMs:            uint64(time.Since(s.LastActivity).Milliseconds()),
			Children:          uint64(len(s.Children)),
			Streams:           streams,
		})
	}
	sort.Slice(active, func(i, j int) bool { return active[i].Rid < active[j].Rid })

	recent := make([]TerminatedSummary, len(t.recentTerminated))
	copy(recent, t.recentTerminated)

	terminatedByKind := make(map[string]uint64, len(t.terminatedByKind))
	for k, v := range t.terminatedByKind {
		terminatedByKind[k] = v
	}

	return RequestTableSnapshot{
		Active:           active,
		RecentTerminated: recent,
		TotalRegistered:  t.totalRegistered,
		TerminatedByKind: terminatedByKind,
	}
}

// String implements fmt.Stringer with a compact debug view (matches Rust's
// custom Debug impl: entry/recent-terminated counts + total registered,
// never the full contents).
func (t *RequestTable) String() string {
	return fmt.Sprintf(
		"RequestTable{entries: %d, recent_terminated: %d, total_registered: %d}",
		len(t.entries), len(t.recentTerminated), t.totalRegistered,
	)
}

// =============================================================================
// Admission control (mirrors Rust src/bifaci/request_state.rs).
//
// FIFO admission per cartridge install identity behind one relay master. The
// cartridge-side pool-chain gate (cartridge_runtime.go) bounds what one
// process runs at a time; THIS gate bounds what the switch dispatches to it, so
// work queues in the switch instead of piling up unacknowledged on the wire.
// =============================================================================

// AdmissionUnavailableGrace is how long a queued request waits for an admission
// target that has gone unavailable before it is failed.
//
// A cartridge disappearing from its host's inventory is not, by itself, a reason
// to fail work that has not started: the process may be respawning, the host may
// be re-publishing its roster, or a transient registry outage may have briefly
// retired and then restored the install. 17.2 requires that queued bodies are
// NOT assigned terminal failure from another body's process loss and that "once
// a replacement instance advertises capacity, subsequent queued work is admitted
// to that live instance" — this window is how long the queue is held open for
// that replacement to appear.
//
// It is a bound, not a retry: when it expires the wait fails hard and the
// failure is classified `environment`, so a target that is genuinely gone
// surfaces promptly instead of hanging the run.
const AdmissionUnavailableGrace = 60 * time.Second

// AdmissionKey is the stable admission identity for one cartridge behind one
// relay master.
type AdmissionKey struct {
	MasterIdx   int
	RegistryURL string
	HasRegistry bool
	Channel     string
	Id          string
	Version     string
	Sha256      string
}

// PoolKey is one admission domain: a pool on one install. (matches Rust
// request_state::PoolKey)
type PoolKey struct {
	Install AdmissionKey
	Pool    string
}

// installState is one install's admission state: the model's picture of its
// pools — each pool's limit, how many requests hold a slot in it, and the
// line of waiters in order of arrival — and its availability. Outages are an
// INSTALL-level fact — a process disappears whole, never one pool at a time.
// (matches Rust InstallState)
type installState struct {
	pools model.State
	// unavailableSince is nil while the target is available, and set from the
	// moment it went unavailable. Kept as an instant rather than a bool so the
	// grace window measures the OUTAGE, not the arrival time of each waiter — a
	// request that queues late into an outage does not get a fresh window.
	unavailableSince *time.Time
}

// markUnavailable marks the install unavailable, preserving the start of an
// outage already in progress.
func (s *installState) markUnavailable(now time.Time) {
	if s.unavailableSince == nil {
		t := now
		s.unavailableSince = &t
	}
}

// unavailableFor is how long the install has been unavailable, in
// milliseconds; none while it is available.
func (s *installState) unavailableFor(now time.Time) lungo.Option[*big.Int] {
	if s.unavailableSince == nil {
		return lungo.None[*big.Int]()
	}
	elapsed := now.Sub(*s.unavailableSince).Milliseconds()
	if elapsed < 0 {
		elapsed = 0
	}
	return lungo.Some(nat(uint64(elapsed)))
}

// AdmissionController is the engine-side pool admission gate (see pools.go):
// one availability state and one line per install. A dispatch acquires its
// cap's whole pool CHAIN atomically.
//
// Who is admitted, and when, is the proved model's decision
// (formal/CapDAG/Bifaci/Pools.lean): the request that has waited longest
// among those whose whole chain has room, in order of arrival across all of
// the install's caps. The controller keeps the installs, the outage clock,
// and the waiting and waking.
type AdmissionController struct {
	mu       sync.Mutex
	installs map[AdmissionKey]*installState
	// notify is closed and replaced whenever admission state changes, which is
	// how waiters are woken (the Go analog of Rust's tokio Notify).
	notify chan struct{}
	// grace is AdmissionUnavailableGrace in production. Tests shorten it to
	// drive the expiry path without sleeping through a real minute.
	grace time.Duration
}

// NewAdmissionController builds an empty controller with the production grace
// window.
func NewAdmissionController() *AdmissionController {
	return &AdmissionController{
		installs: make(map[AdmissionKey]*installState),
		notify:   make(chan struct{}),
		grace:    AdmissionUnavailableGrace,
	}
}

// notifyAllLocked wakes every waiter. Caller must hold c.mu.
func (c *AdmissionController) notifyAllLocked() {
	close(c.notify)
	c.notify = make(chan struct{})
}

// ConfigurePools advertises one install's full pool map: EFFECTIVE capacity
// per pool. A configure is the target advertising itself: it ENDS any
// outage, which is what releases waiters queued through a respawn or a
// roster round-trip. (matches Rust configure_pools)
func (c *AdmissionController) ConfigurePools(install AdmissionKey, pools map[string]uint64) {
	c.mu.Lock()
	state, ok := c.installs[install]
	if !ok {
		state = &installState{pools: decided(model.Empty())}
		c.installs[install] = state
	}
	state.unavailableSince = nil
	for _, pool := range sortedKeys(pools) {
		state.pools = decided(model.SetCapacity(state.pools, pool, nat(pools[pool])))
	}
	c.notifyAllLocked()
	c.mu.Unlock()
}

// ReconcileMaster marks every install of this master that is absent from the
// advertised set unavailable.
func (c *AdmissionController) ReconcileMaster(masterIdx int, available map[AdmissionKey]struct{}) {
	now := time.Now()
	c.mu.Lock()
	for install, state := range c.installs {
		if install.MasterIdx != masterIdx {
			continue
		}
		if _, ok := available[install]; !ok {
			state.markUnavailable(now)
		}
	}
	c.notifyAllLocked()
	c.mu.Unlock()
}

// DisableMaster marks every install of this master unavailable.
func (c *AdmissionController) DisableMaster(masterIdx int) {
	now := time.Now()
	c.mu.Lock()
	for install, state := range c.installs {
		if install.MasterIdx == masterIdx {
			state.markUnavailable(now)
		}
	}
	c.notifyAllLocked()
	c.mu.Unlock()
}

// Active is, per pool of an install, how many requests hold a slot in it
// (tests and diagnostics). (matches Rust AdmissionController::active)
func (c *AdmissionController) Active(install AdmissionKey) map[string]uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	active := make(map[string]uint64)
	if state, ok := c.installs[install]; ok {
		for _, pool := range state.pools.Pools {
			active[pool.Name] = count(pool.Active)
		}
	}
	return active
}

// Waiting is the tickets in an install's line, in order of arrival (tests
// and diagnostics).
func (c *AdmissionController) Waiting(install AdmissionKey) []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var tickets []uint64
	if state, ok := c.installs[install]; ok {
		for _, waiter := range state.pools.Queue {
			tickets = append(tickets, count(waiter.Ticket))
		}
	}
	return tickets
}

// AdmissionPermit is a set of actively owned pool slots — a dispatch's whole
// chain. Release exactly once.
type AdmissionPermit struct {
	controller *AdmissionController
	install    AdmissionKey
	chain      []string
	released   bool
}

// Release returns every chain slot. Idempotent.
func (p *AdmissionPermit) Release() {
	if p == nil || p.released {
		return
	}
	p.released = true
	c := p.controller
	c.mu.Lock()
	state, ok := c.installs[p.install]
	if !ok {
		c.mu.Unlock()
		panic(fmt.Sprintf("BUG: admission permit references an unknown install '%s'", p.install.Id))
	}
	state.pools = decided(model.Release(state.pools, p.chain))
	c.notifyAllLocked()
	c.mu.Unlock()
}

// chainOfOneInstall is the pool names of a chain, and the one install they
// all belong to.
func chainOfOneInstall(chain []PoolKey) (AdmissionKey, []string, error) {
	if len(chain) == 0 {
		return AdmissionKey{}, nil, errors.New("admission chain is empty — a dispatch always has at least its cap's own pool")
	}
	install := chain[0].Install
	names := make([]string, 0, len(chain))
	for _, key := range chain {
		if key.Install != install {
			return AdmissionKey{}, nil, fmt.Errorf(
				"admission chain spans two installs ('%s' and '%s') — a dispatch is admitted through one cartridge's pools",
				install.Id, key.Install.Id)
		}
		names = append(names, key.Pool)
	}
	return install, names, nil
}

// Acquire takes an admission slot across a cap's whole pool CHAIN, waiting
// for capacity. The chain's FIRST key is the cap's singleton pool; admission
// requires EVERY chain pool to have room, decided in one critical section
// (no half-admission), and goes to the request that has waited longest among
// those whose chain has room.
//
// An UNAVAILABLE target (an install-level fact) does not fail the caller
// immediately. The request stays queued for AdmissionUnavailableGrace
// measured from the start of the outage, so a cartridge that is respawning
// — or that a transient registry outage briefly retired — resumes serving
// its queue instead of terminally failing every body waiting on it (17.2:
// one body's process loss must not terminate unrelated queued bodies). Only
// when the window expires does the wait fail, and it fails hard.
//
// `cancel`, when non-nil, abandons the wait when closed (the caller gave
// up); the waiter leaves the line so it cannot strand the requests behind
// it. (matches Rust acquire)
func (c *AdmissionController) Acquire(chain []PoolKey, cancel <-chan struct{}) (*AdmissionPermit, error) {
	install, names, err := chainOfOneInstall(chain)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	state, ok := c.installs[install]
	if !ok {
		c.mu.Unlock()
		return nil, fmt.Errorf("cartridge '%s' has no configured admission pool '%s'", install.Id, names[0])
	}
	// Join the line even while unavailable: the loop below owns the grace
	// window, so a request arriving mid-outage gets the same treatment as one
	// that was already waiting when the outage began.
	var ticket *big.Int
	switch arrival := decided(model.Join(state.pools, names)).(type) {
	case model.PoolsArrivalQueued:
		state.pools = arrival.State
		ticket = arrival.Ticket
	case model.PoolsArrivalUnknownPool:
		c.mu.Unlock()
		return nil, fmt.Errorf("cartridge '%s' has no configured admission pool '%s'", install.Id, arrival.Name)
	default:
		c.mu.Unlock()
		panic(fmt.Sprintf("BUG: joining the line answered %T: admission is a turn taken from it", arrival))
	}
	c.mu.Unlock()

	// leave gives up this request's place in line.
	leave := func() {
		c.mu.Lock()
		state.pools = decided(model.Leave(state.pools, ticket))
		c.notifyAllLocked()
		c.mu.Unlock()
	}

	for {
		c.mu.Lock()
		unavailableFor := state.unavailableFor(time.Now())
		if !unavailableFor.Valid {
			if admitted := decided(model.Admit(state.pools, ticket)); admitted.Valid {
				state.pools = admitted.Value
				c.notifyAllLocked()
				c.mu.Unlock()
				return &AdmissionPermit{controller: c, install: install, chain: names}, nil
			}
		}
		patience := decided(model.PoolsPatience(unavailableFor, nat(uint64(c.grace.Milliseconds()))))
		wake := c.notify
		grace := c.grace
		c.mu.Unlock()

		switch patience := patience.(type) {
		case model.PatienceUnbounded:
			// The target is there: wait for this request's turn.
			select {
			case <-wake:
			case <-cancel:
				leave()
				return nil, fmt.Errorf("admission wait for '%s' was cancelled", install.Id)
			}
		case model.PatienceAtMost:
			// Outage still inside its window: wait, but no longer than what is
			// left of it. A timer expiry is not an error — the next iteration
			// asks again and decides.
			timer := time.NewTimer(time.Duration(count(patience.Remaining)) * time.Millisecond)
			select {
			case <-wake:
				timer.Stop()
			case <-timer.C:
			case <-cancel:
				timer.Stop()
				leave()
				return nil, fmt.Errorf("admission wait for '%s' was cancelled", install.Id)
			}
		case model.PatienceExhausted:
			// Outage outlived the window — the target is gone, not slow.
			leave()
			return nil, fmt.Errorf(
				"cartridge '%s' was unavailable for longer than %ds while this request waited for capacity",
				install.Id, int(grace/time.Second),
			)
		default:
			panic(fmt.Sprintf("BUG: unknown patience %T", patience))
		}
	}
}
