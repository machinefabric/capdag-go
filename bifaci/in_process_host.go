// In-Process Cartridge Host — Direct dispatch to FrameHandler implementations.
//
// Sits where CartridgeRuntime sits (connected to a RelaySlave via a local socket
// pair), but routes requests to FrameHandler implementations instead of cartridge
// binaries.
//
// # Architecture
//
//	RelaySlave ←→ InProcessCartridgeHost ←→ Handler A (streaming frames)
//	                                    ←→ Handler B (streaming frames)
//	                                    ←→ Handler C (streaming frames)
//
// # Design
//
// The host does NOT accumulate data. On REQ, it spawns a handler goroutine with
// channels for frame I/O. All continuation frames (STREAM_START, CHUNK,
// STREAM_END, END) are forwarded to the handler. The handler processes frames
// natively — streaming or accumulating as it sees fit.
//
// This matches how real cartridges work: CartridgeRuntime forwards frames to
// handlers, and each handler decides how to consume/produce data.
package bifaci

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"

	cborlib "github.com/fxamacker/cbor/v2"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
)

// =============================================================================
// FRAME HANDLER INTERFACE
// =============================================================================

// FrameHandler handles streaming frame-based requests.
//
// Handlers receive input frames (STREAM_START, CHUNK, STREAM_END, END) via a
// channel and send response frames via a ResponseWriter. The host never
// accumulates — handlers decide how to process input (stream or accumulate).
//
// Handlers can invoke other caps via peer (a PeerInvoker). For handlers that
// don't need streaming, use AccumulateInput to collect all input streams into
// []cap.CapArgumentValue.
type FrameHandler interface {
	// HandleRequest handles a streaming request.
	//
	// Called in a dedicated goroutine for each incoming request. The handler
	// reads input frames from input and sends response frames via output.
	// The handler can invoke other caps via peer.
	//
	// The REQ frame has already been consumed by the host. input receives:
	// STREAM_START, CHUNK, STREAM_END (per argument stream), then END.
	//
	// The handler MUST send a complete response: either response frames
	// (STREAM_START + CHUNK(s) + STREAM_END + END) or an error (via
	// output.EmitError).
	//
	// network is the host's live policy (12.2 §Policy): a handler that
	// reaches the network asks it before every call.
	HandleRequest(capUrn string, input <-chan Frame, output *ResponseWriter, peer PeerInvoker, network NetworkAccess)
}

// =============================================================================
// RESPONSE WRITER
// =============================================================================

// ResponseWriter wraps an output channel with automatic request_id and
// routing_id stamping.
//
// All frames sent via ResponseWriter get the correct request_id and routing_id
// for relay routing. Seq is left at 0 — the wire writer's SeqAssigner handles it.
//
// A response is labelled as a cartridge runtime labels it (13.2 §Response
// media labeling): by default with what the served cap's effect derives, and
// with a label the handler states only when it is inside the cap's declared
// output.
type ResponseWriter struct {
	requestId MessageId
	routingId *MessageId
	tx        chan<- Frame
	maxChunk  int
	// served is the cap the request is served with.
	served *urn.CapUrn
}

func newResponseWriter(requestId MessageId, routingId *MessageId, tx chan<- Frame, maxChunk int, served *urn.CapUrn) *ResponseWriter {
	return &ResponseWriter{
		requestId: requestId,
		routingId: routingId,
		tx:        tx,
		maxChunk:  maxChunk,
		served:    served,
	}
}

// responseLabel is the label a response opens with: the default the served
// cap's effect derives, or `label` when the cap lets a handler state it. The
// error says why it may not, naming both labels.
func (w *ResponseWriter) responseLabel(label *urn.MediaUrn) (string, error) {
	defaultLabel, err := DeriveResponseMedia(w.served.String())
	if err != nil {
		return "", err
	}
	if label == nil {
		return defaultLabel, nil
	}
	if err := labelRuleForMainOutput(w.served).check(defaultLabel, label); err != nil {
		return "", err
	}
	return label.String(), nil
}

// Send sends a frame, stamping it with the request_id and routing_id.
func (w *ResponseWriter) Send(frame Frame) {
	frame.Id = w.requestId
	frame.RoutingId = w.routingId
	frame.Seq = 0 // SeqAssigner handles this
	w.tx <- frame
}

// MaxChunk returns the max chunk size for this connection.
func (w *ResponseWriter) MaxChunk() int {
	return w.maxChunk
}

// EmitResponseWithMeta sends a complete data response with metadata on
// STREAM_START: STREAM_START + CBOR-encoded CHUNK(s) + STREAM_END + END.
//
// `label` is what the handler states the data is; nil sends the label the
// served cap's effect derives. A label the cap does not let the handler state
// (outside a declared cap's out=, or any label for an effect=none or
// effect=patch cap) sends ERR HANDLER_ERROR naming both labels, in place of
// the response.
func (w *ResponseWriter) EmitResponseWithMeta(label *urn.MediaUrn, data []byte, meta map[string]interface{}) {
	mediaUrn, err := w.responseLabel(label)
	if err != nil {
		w.EmitError("HANDLER_ERROR", err.Error())
		return
	}
	streamId := "result"

	scalar := false
	start := NewStreamStart(NewMessageIdFromUint(0), streamId, mediaUrn, &scalar)
	start.Meta = meta
	w.Send(*start)

	if len(data) == 0 {
		cborPayload, err := cborlib.Marshal([]byte{})
		if err != nil {
			panic(fmt.Sprintf("BUG: CBOR encode empty bytes: %v", err))
		}
		checksum := ComputeChecksum(cborPayload)
		w.Send(*NewChunk(NewMessageIdFromUint(0), streamId, 0, cborPayload, 0, checksum))
		w.Send(*NewStreamEnd(NewMessageIdFromUint(0), streamId, 1))
	} else {
		chunkCount := uint64((len(data) + w.maxChunk - 1) / w.maxChunk)
		idx := uint64(0)
		for offset := 0; offset < len(data); offset += w.maxChunk {
			end := offset + w.maxChunk
			if end > len(data) {
				end = len(data)
			}
			chunkData := data[offset:end]
			cborPayload, err := cborlib.Marshal(chunkData)
			if err != nil {
				panic(fmt.Sprintf("BUG: CBOR encode chunk bytes: %v", err))
			}
			checksum := ComputeChecksum(cborPayload)
			w.Send(*NewChunk(NewMessageIdFromUint(0), streamId, 0, cborPayload, idx, checksum))
			idx++
		}
		w.Send(*NewStreamEnd(NewMessageIdFromUint(0), streamId, chunkCount))
	}

	w.Send(*EndOk(NewMessageIdFromUint(0), nil))
}

// EmitResponse sends a complete data response: STREAM_START + CBOR-encoded
// CHUNK(s) + STREAM_END + END. `label` as EmitResponseWithMeta.
func (w *ResponseWriter) EmitResponse(label *urn.MediaUrn, data []byte) {
	w.EmitResponseWithMeta(label, data, nil)
}

// EmitError sends an error response.
func (w *ResponseWriter) EmitError(code, message string) {
	w.Send(*NewErr(NewMessageIdFromUint(0), code, AttributionClassInternal, message, nil))
}

// =============================================================================
// INPUT ACCUMULATION UTILITY
// =============================================================================

// AccumulateInput accumulates all input streams from a frame channel into
// CapArgumentValues.
//
// Reads frames until END. CBOR-decodes chunk payloads to extract raw bytes.
// For handlers that don't need streaming — they accumulate all input, process,
// then emit a response.
//
// Returns (args, meta) where meta is the stream metadata from the first input
// stream's STREAM_START frame. Returns an error on CBOR decode failure
// (protocol violation), and when the input does not reach its END: an ERR from
// upstream, or the host closing the input because the request was cancelled
// or its connection ended. Incomplete input is never returned as if it were
// the request's arguments.
func AccumulateInput(input <-chan Frame) ([]cap.CapArgumentValue, map[string]interface{}, error) {
	type streamEntry struct {
		mediaUrn string
		data     []byte
	}
	var streams []streamEntry
	active := make(map[string]int)
	var requestMeta map[string]interface{}

	for frame := range input {
		switch frame.FrameType {
		case FrameTypeStreamStart:
			sid := ""
			if frame.StreamId != nil {
				sid = *frame.StreamId
			}
			mediaUrn := ""
			if frame.MediaUrn != nil {
				mediaUrn = *frame.MediaUrn
			}
			// Capture meta from the first input stream
			if requestMeta == nil {
				requestMeta = frame.Meta
			}
			idx := len(streams)
			streams = append(streams, streamEntry{mediaUrn: mediaUrn})
			active[sid] = idx
		case FrameTypeChunk:
			sid := ""
			if frame.StreamId != nil {
				sid = *frame.StreamId
			}
			if idx, ok := active[sid]; ok {
				if frame.Payload != nil {
					// CBOR-decode chunk payload to extract raw bytes. Accept ONLY
					// Bytes/Text (the accumulate contract) and fail hard on any
					// other CBOR type — never coerce a number/bool to a string.
					// Mirrors the Rust accumulate_input inline match exactly.
					var value interface{}
					if err := cborlib.Unmarshal(frame.Payload, &value); err != nil {
						return nil, nil, fmt.Errorf(
							"chunk payload is not valid CBOR (stream=%s, %d bytes): %w",
							sid, len(frame.Payload), err)
					}
					switch v := value.(type) {
					case []byte:
						streams[idx].data = append(streams[idx].data, v...)
					case string:
						streams[idx].data = append(streams[idx].data, []byte(v)...)
					default:
						return nil, nil, fmt.Errorf(
							"unexpected CBOR type in chunk payload: %T", value)
					}
				}
			}
		case FrameTypeStreamEnd:
			// nothing to do
		case FrameTypeEnd:
			goto done
		case FrameTypeErr:
			return nil, nil, fmt.Errorf(
				"the request failed upstream before its input was complete: %s: %s",
				frame.ErrorCode(), frame.ErrorMessage())
		default:
			// ignore unexpected frame types
		}
	}
	return nil, nil, ErrInputEndedWithoutEnd
done:
	args := make([]cap.CapArgumentValue, 0, len(streams))
	for _, s := range streams {
		args = append(args, cap.NewCapArgumentValue(s.mediaUrn, s.data))
	}
	return args, requestMeta, nil
}

// ErrInputEndedWithoutEnd is why a request's input stopped before its END: the
// host closed it, because the request was cancelled or the connection ended.
// Its arguments are incomplete, and answering them would answer a request that
// no longer exists.
var ErrInputEndedWithoutEnd = fmt.Errorf(
	"the request's input ended before its END: the request was cancelled or its connection closed")

// =============================================================================
// BUILT-IN IDENTITY HANDLER
// =============================================================================

// identityHandler is a raw byte passthrough (no CBOR decode/encode).
//
// Echoes all accumulated chunk payloads back as-is. This is the protocol-level
// identity verification — it proves the transport works end-to-end.
type identityHandler struct{}

func (identityHandler) HandleRequest(_ string, input <-chan Frame, output *ResponseWriter, _ PeerInvoker, _ NetworkAccess) {
	// Accumulate raw payload bytes (no CBOR decode — identity is raw passthrough)
	var data []byte
	for frame := range input {
		switch frame.FrameType {
		case FrameTypeChunk:
			if frame.Payload != nil {
				data = append(data, frame.Payload...)
			}
		case FrameTypeEnd:
			goto done
		case FrameTypeErr:
			// The request failed upstream: it is over, and has no answer.
			return
		default:
			// STREAM_START, STREAM_END — skip
		}
	}
	// Input that stopped before its END belongs to a request that was
	// cancelled or whose connection closed: there is nothing to answer.
	return
done:
	// Echo back as a single stream (raw bytes, no CBOR encode)
	streamId := "identity"
	scalar := false
	output.Send(*NewStreamStart(NewMessageIdFromUint(0), streamId, "media:", &scalar))

	checksum := ComputeChecksum(data)
	output.Send(*NewChunk(NewMessageIdFromUint(0), streamId, 0, data, 0, checksum))

	output.Send(*NewStreamEnd(NewMessageIdFromUint(0), streamId, 1))
	output.Send(*EndOk(NewMessageIdFromUint(0), nil))
}

// =============================================================================
// IN-PROCESS CARTRIDGE HOST
// =============================================================================

// HandlerRegistration is a (name, caps, handler) tuple registered with an
// InProcessCartridgeHost.
type HandlerRegistration struct {
	Name    string
	Caps    []cap.Cap
	Handler FrameHandler
}

// handlerEntry is an entry for a registered in-process handler.
type handlerEntry struct {
	name    string
	caps    []cap.Cap
	handler FrameHandler
}

// InProcessHostIdentity declares the identity values an InProcessCartridgeHost
// advertises in its RelayNotify payload. The host has no on-disk cartridge
// directory, so the embedding application must supply the same four-tuple
// identity (registry_url, channel, id, version) it would have read from a
// cartridge.json — plus a content-derived sha256 so the engine treats the
// in-process cartridge indistinguishably from any other installed cartridge.
type InProcessHostIdentity struct {
	// RegistryURL the embedding binary was built for. nil ⇔ dev build.
	RegistryURL *string
	// Channel the embedding binary was built for.
	Channel CartridgeChannel
	// Id is the stable id for this host.
	Id string
	// Version of the embedding binary.
	Version string
	// Sha256 is a content-derived hash of the host. The engine asserts this is
	// non-empty.
	Sha256 string
}

// Address is the identity the switch addresses this host's calls to: an
// in-process host is one cartridge.
func (i InProcessHostIdentity) Address() CartridgeAddress {
	return CartridgeAddress{
		RegistryURL: i.RegistryURL,
		Channel:     i.Channel,
		Id:          i.Id,
		Version:     i.Version,
		Sha256:      i.Sha256,
	}
}

// InProcessHostIdentityForTest returns identity values for unit/integration
// tests. Carries a fixed-bytes sha256 so the engine's non-empty-hash assertion
// passes; channel and version are stable test defaults.
func InProcessHostIdentityForTest(id string) InProcessHostIdentity {
	return InProcessHostIdentity{
		RegistryURL: nil,
		Channel:     CartridgeChannelRelease,
		Id:          id,
		Version:     "0.0.0-test",
		Sha256:      "0000000000000000000000000000000000000000000000000000000000000000",
	}
}

// InProcessCartridgeHost is a cartridge host that dispatches to in-process
// FrameHandler implementations.
//
// Speaks the Frame protocol to a RelaySlave, but routes requests to FrameHandler
// implementations via frame channels — no accumulation at the host level,
// handlers own the streaming.
type InProcessCartridgeHost struct {
	identity InProcessHostIdentity
	handlers []handlerEntry
}

// NewInProcessCartridgeHost creates a new in-process cartridge host with the
// given handlers.
//
// identity declares the host's on-the-wire identity (the embedding binary
// supplies it; see InProcessHostIdentity). Each handler is a (name, caps,
// handler) registration.
func NewInProcessCartridgeHost(identity InProcessHostIdentity, handlers []HandlerRegistration) *InProcessCartridgeHost {
	entries := make([]handlerEntry, 0, len(handlers))
	for _, h := range handlers {
		entries = append(entries, handlerEntry{
			name:    h.Name,
			caps:    h.Caps,
			handler: h.Handler,
		})
	}
	return &InProcessCartridgeHost{
		identity: identity,
		handlers: entries,
	}
}

// inProcessIdentityCap constructs the canonical identity Cap definition that the
// manifest must advertise. Mirrors the Rust standard::caps::identity_cap().
func inProcessIdentityCap() cap.Cap {
	identityUrn, err := urn.NewCapUrnFromString(standard.CapIdentity)
	if err != nil {
		panic("BUG: failed to parse CAP_IDENTITY URN: " + err.Error())
	}
	return *cap.NewCap(identityUrn, "Identity", []string{"identity"})
}

// BuildManifest builds the aggregate RelayNotify manifest payload bytes.
//
// The host has no on-disk cartridge directory, but the embedder supplies an
// InProcessHostIdentity that mirrors a real cartridge install's identity tuple.
// We assemble one InstalledCartridgeRecord from that and put every
// handler-contributed cap into its lone cap group. The wire format is symmetric
// with out-of-process hosts: the engine reads cap_groups from
// installed_cartridges and derives the flat cap list itself.
func (h *InProcessCartridgeHost) BuildManifest() []byte {
	// Collect all handler caps; prepend the identity cap exactly once.
	identity := inProcessIdentityCap()
	caps := []cap.Cap{identity}
	for _, entry := range h.handlers {
		for _, c := range entry.caps {
			if !c.Urn.IsEquivalent(identity.Urn) {
				caps = append(caps, c)
			}
		}
	}

	capUrnList := make([]string, 0, len(caps))
	for _, c := range caps {
		capUrnList = append(capUrnList, c.Urn.String())
	}

	pid := uint32(os.Getpid())
	cartridge := InstalledCartridgeRecord{
		RegistryURL: h.identity.RegistryURL,
		Channel:     string(h.identity.Channel),
		Id:          h.identity.Id,
		Version:     h.identity.Version,
		Sha256:      h.identity.Sha256,
		CapGroups: []CapGroup{{
			Name:        h.identity.Id,
			Caps:        caps,
			AdapterUrns: []string{},
		}},
		RuntimeStats: &CartridgeRuntimeStats{
			Running: true,
			// In-process handlers are task-backed and have no fixed
			// concurrency ceiling: every pool is unlimited, at rest at
			// manifest-build time.
			Pools:              inProcessPoolStates(capUrnList, nil),
			PID:                &pid,
			ActiveRequestCount: 0,
			PeerRequestCount:   0,
			MemoryFootprintMB:  0,
			MemoryRSSMB:        0,
			RestartCount:       0,
		},
		// In-process cartridges have no on-disk presence to inspect and no
		// registry to verify against — the embedder constructed them directly.
		// They are operational from the moment the host advertises them.
		Lifecycle: CartridgeLifecycleOperational,
	}

	payload := RelayNotifyCapabilitiesPayload{
		InstalledCartridges: []InstalledCartridgeRecord{cartridge},
	}
	out, err := json.Marshal(payload)
	if err != nil {
		panic(fmt.Sprintf("BUG: InProcessCartridgeHost RelayNotify payload must serialize: %v", err))
	}
	return out
}

// registeredCaps returns every handler's caps as parsed values, in handler
// order and then each handler's cap order, with the owning handler's index at
// the same position.
func registeredCaps(handlers []handlerEntry) ([]*urn.CapUrn, []int) {
	var caps []*urn.CapUrn
	var owners []int
	for idx, entry := range handlers {
		for _, c := range entry.caps {
			caps = append(caps, c.Urn)
			owners = append(owners, idx)
		}
	}
	return caps, owners
}

// findHandlerForCap returns the index of the handler that serves request, and
// true, or 0 and false when no handler serves it. The proved selection
// (urn.Select): least ranking key; of equal keys, the first registered.
func findHandlerForCap(caps []*urn.CapUrn, owners []int, request *urn.CapUrn) (int, *urn.CapUrn, bool) {
	i, ok := urn.Select(caps, request)
	if !ok {
		return 0, nil, false
	}
	return owners[i], caps[i], true
}

// inProcessPoolStates is the host's full pool-state map: one at-rest
// singleton per advertised cap plus the mandatory `all` pool. In-process
// handlers are task-backed with no fixed concurrency ceiling, so every
// capacity is 0 (unlimited) and nothing ever queues; configured carries the
// operator overlay delivered via heartbeat probes (the ENGINE's admission
// enforces it — see the Rust in-process host). (matches Rust
// pool_states_snapshot)
func inProcessPoolStates(capUrns []string, configured map[string]uint64) PoolStates {
	states := make(PoolStates, len(capUrns)+1)
	for _, capUrn := range capUrns {
		state := PoolState{}
		if c, ok := configured[capUrn]; ok {
			state.Configured = c
		}
		states[capUrn] = state
	}
	all := PoolState{Caps: append([]string(nil), capUrns...)}
	if c, ok := configured[PoolAll]; ok {
		all.Configured = c
	}
	states[PoolAll] = all
	return states
}

// Run runs the host. Returns when the local connection closes.
//
// localRead / localWrite connect to the RelaySlave's local side.
func (h *InProcessCartridgeHost) Run(localRead io.Reader, localWrite io.Writer) error {
	reader := NewFrameReader(localRead)

	// Writer runs in a separate goroutine with SeqAssigner.
	writeTx := make(chan Frame, 256)
	var writerWg sync.WaitGroup
	// Handlers run in their own goroutines and write to `writeTx`. Shutdown
	// closes that channel, so it has to wait for them: a `send on closed
	// channel` panic in a cartridge host takes the process with it, and the
	// handler doing the sending has done nothing wrong.
	var handlerWg sync.WaitGroup
	writerWg.Add(1)
	go func() {
		defer writerWg.Done()
		// The cartridge runtime's writer, terminal gate and all: whether a
		// frame is written, and whether it ends its flow, is the proved
		// model's decision (L4). A handler still emitting after a Cancel's
		// ERR, or a Cancel arriving after the handler's END, produces
		// post-terminal frames, and those are suppressed, never written.
		writer := newSyncFrameWriter(NewFrameWriter(localWrite), NewDropCounters(), NewStragglerCounters())
		for frame := range writeTx {
			if err := writer.WriteFrame(&frame); err != nil {
				return
			}
		}
	}()

	// Send initial RelayNotify with aggregate caps.
	manifest := h.BuildManifest()
	limits := DefaultLimits()
	notify := NewRelayNotify(manifest, limits.MaxFrame, limits.MaxChunk, limits.MaxReorderBuffer, limits.InitialCredit)
	writeTx <- *notify

	caps, owners := registeredCaps(h.handlers)

	// Advertised caps (canonical URNs) — the singleton pool roster — and
	// the operator `configured` overlay delivered via heartbeat probes.
	advertisedCaps := []string{standard.CapIdentity}
	for _, entry := range h.handlers {
		for _, c := range entry.caps {
			capUrn := c.Urn.String()
			if !slices.Contains(advertisedCaps, capUrn) {
				advertisedCaps = append(advertisedCaps, capUrn)
			}
		}
	}
	configuredOverlay := make(DesiredCapacities)

	// Active request channels: request_id → input_tx for forwarding frames to
	// handler. Keyed by MessageId.ToString() because MessageId is not comparable.
	active := make(map[string]chan Frame)
	identity := identityHandler{}
	maxChunk := DefaultLimits().MaxChunk
	// The switch's latest policy (12.2 §Policy), read live by every handler;
	// empty until the switch sends the first.
	policy := NewLivePolicy()

	var runErr error
readLoop:
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			break
		}

		switch frame.FrameType {
		case FrameTypeReq:
			rid := frame.Id
			xid := frame.RoutingId
			if frame.Cap == nil {
				errFrame := NewErr(rid, "PROTOCOL_ERROR", AttributionClassInternal, "REQ missing cap URN", nil)
				errFrame.RoutingId = xid
				writeTx <- *errFrame
				continue
			}
			capUrn := *frame.Cap
			parsedCap, err := urn.NewCapUrnFromString(capUrn)
			if err != nil {
				errFrame := NewErr(rid, "INVALID_REQUEST", AttributionClassInternal,
					fmt.Sprintf("REQ cap '%s' is no cap URN: %v", capUrn, err), nil)
				errFrame.RoutingId = xid
				writeTx <- *errFrame
				continue
			}

			// The switch addresses every call to the cartridge it chose, the
			// identity probe included; this host is one, and serves only
			// calls addressed to it. A REQ naming none, or naming one in
			// words that are no address, did not come from a switch.
			target, named, err := takeTargetCartridge(frame)
			refusalCode, refusal := "", ""
			switch {
			case err != nil:
				refusalCode = "PROTOCOL_VIOLATION"
				refusal = fmt.Sprintf("request for '%s' %v: the switch addresses every call to its cartridge", capUrn, err)
			case !named:
				refusalCode = "PROTOCOL_VIOLATION"
				refusal = fmt.Sprintf("request for '%s' names no cartridge ('%s'): the switch addresses every call to its cartridge", capUrn, TargetCartridgeMeta)
			case !target.Equal(h.identity.Address()):
				refusalCode = "CARTRIDGE_NOT_FOUND"
				refusal = fmt.Sprintf("Cartridge '%s' not found on this host", target)
			}
			if refusalCode != "" {
				class := AttributionClassInternal
				if refusalCode == "CARTRIDGE_NOT_FOUND" {
					class = AttributionClassEnvironment
				}
				errFrame := NewErr(rid, refusalCode, class, refusal, nil)
				errFrame.RoutingId = xid
				writeTx <- *errFrame
				continue
			}

			// The identity cap, by equivalence.
			isIdentity := parsedCap.IsEquivalent(inProcessIdentityCap().Urn)

			// Nothing but the identity check is served before the switch's
			// policy (12.2 §Policy): the switch sends one before anything it
			// routes.
			if _, ok := policy.Current(); !ok && !isIdentity {
				errFrame := NewErr(rid, "PROTOCOL_VIOLATION", AttributionClassInternal,
					fmt.Sprintf("request for '%s' arrived before the switch sent its policy", capUrn), nil)
				errFrame.RoutingId = xid
				writeTx <- *errFrame
				continue
			}

			var handler FrameHandler
			// The cap the request is served with, which labels its response.
			var served *urn.CapUrn
			if isIdentity {
				handler = identity
				served = inProcessIdentityCap().Urn
			} else {
				idx, registered, ok := findHandlerForCap(caps, owners, parsedCap)
				if !ok {
					// No registered handler for a dispatched cap is a
					// deployment mismatch — Environment.
					errFrame := NewErr(rid, "NO_HANDLER", AttributionClassEnvironment, fmt.Sprintf("no handler for cap: %s", capUrn), nil)
					errFrame.RoutingId = xid
					writeTx <- *errFrame
					continue
				}
				handler = h.handlers[idx].handler
				served = registered
			}

			// Create channel for forwarding frames to handler.
			inputTx := make(chan Frame, 256)
			active[rid.ToString()] = inputTx

			output := newResponseWriter(rid, xid, writeTx, maxChunk, served)
			capUrnOwned := capUrn
			peer := PeerInvoker(&noPeerInvoker{})
			// Tracked, because the handler writes to `writeTx` and shutdown
			// closes it. Spawned untracked, a handler still mid-response when
			// the read loop ended sent on a closed channel and took the whole
			// process down with `panic: send on closed channel`.
			handlerWg.Add(1)
			go func() {
				defer handlerWg.Done()
				handler.HandleRequest(capUrnOwned, inputTx, output, peer, NewNetworkAccess(policy))
			}()

		case FrameTypePolicy:
			// The switch's policy: every handler reads it live.
			newPolicy, _, err := frame.HostPolicy()
			if err != nil {
				runErr = err
				break readLoop
			}
			policy.Set(newPolicy)

		case FrameTypeStreamStart, FrameTypeChunk, FrameTypeStreamEnd, FrameTypeLog:
			// Continuation frames: forward to active request.
			if tx, ok := active[frame.Id.ToString()]; ok {
				tx <- *frame
			}

		case FrameTypeEnd:
			key := frame.Id.ToString()
			if tx, ok := active[key]; ok {
				tx <- *frame
				close(tx)
				delete(active, key)
			}

		case FrameTypeErr:
			key := frame.Id.ToString()
			if tx, ok := active[key]; ok {
				tx <- *frame
				close(tx)
				delete(active, key)
			}

		case FrameTypeCloseStream:
			// An in-process handler holds no live feed taps: a CloseStream
			// has nothing to close and never aborts the request — it is
			// logged and the request continues.
			fmt.Fprintf(os.Stderr, "[InProcessHost] CloseStream for request %s with no live feed — nothing to close, request continues\n", frame.Id.ToString())

		case FrameTypeCancel:
			targetRid := frame.Id
			xid := frame.RoutingId
			key := targetRid.ToString()
			// The attribution rides in Meta like an ERR's; an unattributed
			// Cancel is still a cancel.
			reason, _ := frame.CancelReason()
			// Terminal ERR in the cancel's own attribution, queued BEFORE the
			// handler learns of the cancel: a handler that saw its input
			// close first could fail and queue its own ERR ahead of this one,
			// and the cancel's attribution would be the frame suppressed.
			// Whatever the stopping handler emits after it — or the whole
			// ERR, when the handler had already sent its END — is a
			// post-terminal frame the writer suppresses (L4).
			errFrame := NewErr(targetRid, reason.TerminalCode(), reason.TerminalClass(), reason.TerminalMessage(), nil)
			errFrame.RoutingId = xid
			writeTx <- *errFrame
			// Then drop the active sender → handler's input recv returns closed.
			if tx, ok := active[key]; ok {
				close(tx)
				delete(active, key)
			}

		case FrameTypeHeartbeat:
			// The heartbeat is the capacity CONFIG channel (see the
			// cartridge runtime): a probe may carry the operator's desired
			// configured values. Validate the whole batch against the pool
			// roster first — an unknown pool refuses it all with an ERR
			// naming it.
			if desiredBytes := frame.DesiredCapacityBytes(); desiredBytes != nil {
				desired, decodeErr := DecodeDesired(desiredBytes)
				if decodeErr != nil {
					errFrame := NewErr(frame.Id, "UNKNOWN_POOL", AttributionClassInternal, fmt.Sprintf("desired capacities refused: %v", decodeErr), nil)
					writeTx <- *errFrame
					continue
				}
				refused := false
				for name := range desired {
					if name != PoolAll && !slices.Contains(advertisedCaps, name) {
						errFrame := NewErr(frame.Id, "UNKNOWN_POOL", AttributionClassInternal, fmt.Sprintf("desired capacities refused: unknown pool '%s'", name), nil)
						writeTx <- *errFrame
						refused = true
						break
					}
				}
				if refused {
					continue
				}
				for name, configured := range desired {
					configuredOverlay[name] = configured
				}
			}
			response := NewHeartbeat(frame.Id)
			response.Meta = map[string]interface{}{
				MetaPools: EncodePoolStates(inProcessPoolStates(advertisedCaps, configuredOverlay)),
			}
			writeTx <- *response

		default:
			// RelayNotify, RelayState, etc. — not expected from relay side.
		}
	}

	// Drop all active channels to signal handlers to exit.
	for key, tx := range active {
		close(tx)
		delete(active, key)
	}

	// And WAIT for them, before closing what they write to. Closing their
	// inputs tells a handler to stop; it does not mean it has stopped, and one
	// part way through emitting a response still holds `writeTx`.
	handlerWg.Wait()

	close(writeTx)
	writerWg.Wait()
	return runErr
}
