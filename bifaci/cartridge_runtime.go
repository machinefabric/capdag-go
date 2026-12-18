package bifaci

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	cborlib "github.com/fxamacker/cbor/v2"

	"github.com/machinefabric/capdag-go/cap"
	model "github.com/machinefabric/capdag-go/formal"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
	lungo "github.com/machinefabric/lungo-go"
)

// MediaFilePath is the canonical file-path media URN. There is a single
// file-path media URN; cardinality (single file vs many) lives on the arg
// definition's is_sequence flag, not on URN tags. Matches Rust's
// MEDIA_FILE_PATH constant.
const MediaFilePath = "media:enc=utf8;file-path"

// StreamEmitter allows handlers to emit CBOR values and logs.
// Handlers emit CBOR values via EmitCbor() or logs via EmitLog().
// The value is CBOR-encoded once and sent as raw CBOR bytes in CHUNK frames.
// No double-encoding: one CBOR layer from handler to consumer.
type StreamEmitter interface {
	// StartUnbounded declares this response stream unbounded — no length
	// promise (protocol v4, L16). Must be called, if at all, before the
	// first EmitCbor/Write/EmitListItem call; returns an error if the stream
	// has already started (implicitly, via a prior emit, or explicitly).
	// close()/Finalize() on an unbounded stream sends STREAM_END without a
	// chunk_count. Without a call, the stream is bounded (the default):
	// STREAM_END carries the final chunk_count. (matches Rust
	// OutputStream::start_unbounded)
	StartUnbounded(isSequence bool) error
	// Label states what this stream gives, more exactly than its default
	// label: for example what detection reads back from the file a save
	// wrote. Its STREAM_START carries it in place of the default, and the
	// engine audits it and carries it on as the value's type (13.2 §Response
	// media labeling). Refused, naming the default label and mediaUrn, once
	// the stream has started; for an output whose type is fixed by its input
	// (the main output of an effect=none or effect=patch cap, an output that
	// carries the input); for the main output of a declared cap, unless
	// mediaUrn is inside the declared out= read complete; and for another
	// output, unless mediaUrn is inside its media URN. A sequence output
	// carries one label for the whole stream: the least type holding every
	// item (urn.LeastUpperBound). (matches Rust OutputStream::label)
	Label(mediaUrn string) error
	// EmitCbor emits a CBOR value as output.
	// The value is CBOR-encoded once and sent as raw CBOR bytes in CHUNK frames.
	EmitCbor(value interface{}) error
	// Write writes raw bytes as output, split into max_chunk-sized CHUNK frames.
	// Unlike EmitCbor which CBOR-encodes the value, this sends raw bytes directly.
	Write(data []byte) error
	// EmitListItem emits a single CBOR value as one item in an RFC 8742 CBOR sequence.
	// For list outputs: CBOR-encodes the value, then splits across chunk frames.
	// The receiver concatenates raw payloads to reconstruct the CBOR sequence.
	EmitListItem(value interface{}) error
	// EmitLog emits a log message at the given level.
	// Sends a LOG frame (side-channel, does not affect response stream).
	EmitLog(level string, class AttributionClass, message string, argUrn *string)
	// Progress emits a progress update with a human-readable status message,
	// which may be empty. The value is clamped to [0, 1]; NaN is refused with
	// an error naming it, and nothing is sent.
	Progress(progress float32, message string) error
	// Finish declares the request's terminal status (final progress + message),
	// delivered in the END frame's terminal metadata when the handler completes
	// successfully (protocol v4, L3/L5). Optional — without a call, a successful
	// END carries progress 1.0. The last call before the handler returns wins.
	// Do NOT emit a trailing 100% progress LOG frame; the END terminal metadata
	// IS the final progress event and cannot race END. (matches Rust
	// OutputStream::finish)
	Finish(progress float32, message string)
}

// PeerInvoker allows handlers to invoke caps on the peer (host).
// Spawns a goroutine that receives response frames and forwards them to a channel.
// Returns a channel that yields bare CBOR Frame objects (STREAM_START, CHUNK,
// STREAM_END, END, ERR) as they arrive from the host. The consumer processes
// frames directly - no decoding, no wrapper types.
type PeerInvoker interface {
	Invoke(capUrn string, arguments []cap.CapArgumentValue) (<-chan Frame, error)
}

// PeerResponseItem is a single item from a peer response — either decoded data or a LOG frame.
//
// PeerResponse.Recv() yields these interleaved in arrival order. Handlers
// match on each variant to decide how to react (e.g., forward progress, accumulate data).
type PeerResponseItem struct {
	// DataValue holds the decoded CBOR value (nil if this is a LOG item or error)
	DataValue interface{}
	// DataErr holds an error if this is a Data(Err) item
	DataErr error
	// LogFrame holds the LOG frame if this is a Log item (nil for Data items)
	LogFrame *Frame
	// IsDataItem is true if this is a Data item of the peer's MAIN output,
	// false for a Log item and for an item of another output.
	IsDataItem bool
	// Output is set on an item of an output OTHER than the peer's main one:
	// that output's media URN, as its stream named it. DataValue or DataErr
	// holds the item. A caller that wants only the cap's answer ignores
	// these; the collectors do.
	Output string
}

// PeerResponse yields both data items and LOG frames from a peer call.
//
// LOG frames are delivered in real-time as they arrive (not buffered until data starts).
// Collection helpers reject LOG frames so source diagnostics cannot be
// silently discarded. Callers that accept diagnostics must drain Recv().
type PeerResponse struct {
	ch <-chan PeerResponseItem
}

// Recv receives the next item (data or LOG) from the peer response.
// Returns the item and true, or zero-value and false when the stream ends.
func (pr *PeerResponse) Recv() (PeerResponseItem, bool) {
	item, ok := <-pr.ch
	return item, ok
}

// CollectBytesForwarding collects finite peer data while PRESERVING every peer
// side-channel frame.
//
// Progress is mapped into the caller's declared range: a peer reporting 0..1
// becomes progressBase..progressBase+progressWeight in this cartridge's own
// output, so a caller that delegates part of its work reports one continuous
// progression rather than restarting at zero. Non-progress LOG frames keep the
// SOURCE's level, attribution class and optional argument attribution — a
// diagnostic is never re-attributed to the forwarder.
//
// Use this whenever the peer may emit progress or diagnostics; CollectBytes
// REJECTS LOG frames rather than discarding them, because silently dropping a
// callee's diagnostics loses the only record of what it said.
//
// Mirrors the reference's `PeerResponse::collect_bytes_forwarding`.
func (pr *PeerResponse) CollectBytesForwarding(output StreamEmitter, progressBase, progressWeight float32) ([]byte, error) {
	var result []byte
	for item := range pr.ch {
		if item.LogFrame != nil {
			record, err := item.LogFrame.LogRecord()
			if err != nil {
				return nil, fmt.Errorf("the peer sent %w", err)
			}
			if record.IsProgress {
				// LogRecord holds the value within [0, 1].
				if err := output.Progress(progressBase+record.Progress*progressWeight, record.Message); err != nil {
					return nil, err
				}
			} else {
				output.EmitLog(record.Level, record.Class, record.Message, record.ArgUrn)
			}
			continue
		}
		// What went wrong on any output's stream is an error of the response.
		if item.DataErr != nil {
			return nil, item.DataErr
		}
		if item.Output != "" {
			continue // another output of the peer: not its answer
		}
		switch v := item.DataValue.(type) {
		case []byte:
			result = append(result, v...)
		case string:
			result = append(result, []byte(v)...)
		default:
			encoded, err := cborlib.Marshal(v)
			if err != nil {
				return nil, fmt.Errorf("failed to encode CBOR: %w", err)
			}
			result = append(result, encoded...)
		}
	}
	return result, nil
}

// CollectBytes collects all data chunks into a single byte slice and rejects
// unhandled LOG frames.
func (pr *PeerResponse) CollectBytes() ([]byte, error) {
	var result []byte
	for item := range pr.ch {
		if item.LogFrame != nil {
			return nil, errors.New("peer response emitted a LOG frame; collect with explicit diagnostic forwarding")
		}
		// What went wrong on any output's stream is an error of the response.
		if item.DataErr != nil {
			return nil, item.DataErr
		}
		if item.Output != "" {
			continue // another output of the peer: not its answer
		}
		switch v := item.DataValue.(type) {
		case []byte:
			result = append(result, v...)
		case string:
			result = append(result, []byte(v)...)
		default:
			encoded, err := cborlib.Marshal(v)
			if err != nil {
				return nil, fmt.Errorf("failed to encode CBOR: %w", err)
			}
			result = append(result, encoded...)
		}
	}
	return result, nil
}

// CollectValue requires exactly one data item and rejects LOG frames anywhere
// in the response.
func (pr *PeerResponse) CollectValue() (interface{}, error) {
	var value interface{}
	hasValue := false
	for item := range pr.ch {
		if item.LogFrame != nil {
			return nil, errors.New("peer response emitted a LOG frame; collect with explicit diagnostic forwarding")
		}
		// What went wrong on any output's stream is an error of the response.
		if item.DataErr != nil {
			return nil, item.DataErr
		}
		if item.Output != "" {
			continue // another output of the peer: not its answer
		}
		if hasValue {
			return nil, errors.New("peer response contained more than one value")
		}
		value = item.DataValue
		hasValue = true
	}
	if !hasValue {
		return nil, errors.New("peer response ended without data")
	}
	return value, nil
}

// peerStream is one stream of a peer response.
type peerStream struct {
	// output is the output the stream named. Empty: the main output's stream.
	output string
	// seq reassembles a stream started with is_sequence=true.
	seq *seqReassembly
}

// DemuxPeerResponse converts a raw Frame channel into a PeerResponse that yields
// PeerResponseItems (Data, Output or Log). Returns immediately so LOG frames can be consumed
// before data arrives (critical for keeping the engine's activity timer alive).
//
// A response has one stream per output the callee answers on. The stream that
// names no output is the callee's main output: its items are the response's
// data. A stream that names an output yields items tagged with it. The
// response ends at the request's END, not at a stream's end.
//
// A response STREAM_START carrying is_sequence=true means CHUNK payloads are
// raw RFC 8742 fragments of a CBOR-encoded item (the emit_list_item framing),
// not self-contained CBOR values — decoding per frame fails with a CBOR
// truncation error on any item larger than max_chunk. This demux buffers
// fragments and decodes at item granularity instead (see seqReassembly),
// delivering exactly one item per complete fragment run. A sequence ending
// mid-item (STREAM_END/END with a non-empty reassembly buffer) is surfaced as
// a hard decode error, never a silently dropped partial item.
func DemuxPeerResponse(rawFrames <-chan Frame) *PeerResponse {
	itemCh := make(chan PeerResponseItem, 256)

	go func() {
		defer close(itemCh)
		streams := map[string]*peerStream{}
		// item delivers one item of `stream`: data of the main output, or an
		// item tagged with the output its stream named.
		item := func(stream *peerStream, value interface{}, err error) {
			itemCh <- PeerResponseItem{
				IsDataItem: stream.output == "",
				Output:     stream.output,
				DataValue:  value,
				DataErr:    err,
			}
		}
		protocol := func(format string, args ...interface{}) {
			itemCh <- PeerResponseItem{IsDataItem: true, DataErr: fmt.Errorf(format, args...)}
		}
		// endOf closes one stream: a sequence that stopped mid-item is an error.
		endOf := func(stream *peerStream) {
			if stream.seq != nil {
				if err := stream.seq.atEnd(); err != nil {
					item(stream, nil, err)
				}
			}
		}
		for frame := range rawFrames {
			switch frame.FrameType {
			case FrameTypeStreamStart:
				// A frame that breaks the protocol ends the response: what
				// follows it cannot be read as any output's data.
				if frame.StreamId == nil {
					protocol("peer response STREAM_START has no stream_id")
					return
				}
				if _, started := streams[*frame.StreamId]; started {
					protocol("a second STREAM_START for stream '%s'", *frame.StreamId)
					return
				}
				stream := &peerStream{}
				if frame.Output != nil {
					stream.output = *frame.Output
				}
				if frame.IsSequence != nil && *frame.IsSequence {
					stream.seq = &seqReassembly{}
				}
				streams[*frame.StreamId] = stream
			case FrameTypeChunk:
				if frame.Payload == nil {
					continue
				}
				// A chunk belongs to the stream that was started under its
				// id; one for a stream that never started is not data of any
				// output.
				var stream *peerStream
				if frame.StreamId != nil {
					stream = streams[*frame.StreamId]
				}
				if stream == nil {
					id := "<none>"
					if frame.StreamId != nil {
						id = *frame.StreamId
					}
					protocol("peer response CHUNK for a stream that was not started: %s", id)
					return
				}
				if frame.Checksum == nil {
					item(stream, nil, errors.New("CHUNK frame missing required checksum field"))
					continue
				}
				if actual := ComputeChecksum(frame.Payload); actual != *frame.Checksum {
					item(stream, nil, fmt.Errorf("checksum mismatch: expected=%d, actual=%d", *frame.Checksum, actual))
					continue
				}
				if stream.seq != nil {
					feedErr := stream.seq.feed(frame.Payload, frame.Meta, func(itemBytes []byte, _ map[string]interface{}) {
						var value interface{}
						if decErr := cborlib.Unmarshal(itemBytes, &value); decErr != nil {
							item(stream, nil, fmt.Errorf("CBOR decode error: %w", decErr))
							return
						}
						item(stream, value, nil)
					})
					if feedErr != nil {
						// Hard decode error: surface it and stay in sequence
						// mode with the buffer cleared (feed already reset
						// it) — subsequent fragments keep reassembling.
						item(stream, nil, feedErr)
					}
					continue
				}
				var value interface{}
				if err := cborlib.Unmarshal(frame.Payload, &value); err != nil {
					item(stream, nil, fmt.Errorf("CBOR decode error: %w", err))
				} else {
					item(stream, value, nil)
				}
			case FrameTypeLog:
				f := frame // copy
				itemCh <- PeerResponseItem{LogFrame: &f}
			case FrameTypeStreamEnd:
				if frame.StreamId == nil {
					continue
				}
				if stream := streams[*frame.StreamId]; stream != nil {
					endOf(stream)
					delete(streams, *frame.StreamId)
				}
			case FrameTypeEnd:
				// The request is over. A stream still open stopped without
				// its STREAM_END: what it holds of an unfinished item is an
				// error, in a fixed order.
				open := make([]string, 0, len(streams))
				for id := range streams {
					open = append(open, id)
				}
				sort.Strings(open)
				for _, id := range open {
					endOf(streams[id])
				}
				return
			case FrameTypeErr:
				// Keep the peer's declared code/class/message structural
				// (docs/failure-taxonomy.md) — a handler propagating this
				// error keeps the origin's identity on its own ERR frame.
				itemCh <- PeerResponseItem{
					IsDataItem: true,
					DataErr:    errorFromErrFrame(&frame),
				}
				return
			}
		}
		// The response's frames stopped before its END: the peer call was
		// cancelled, or the connection ended. A cut-short response never
		// reads as complete.
		itemCh <- PeerResponseItem{IsDataItem: true, DataErr: ErrAbandoned}
	}()

	return &PeerResponse{ch: itemCh}
}

// ErrAbandoned is why frames stopped before their END: a request's input,
// closed by the runtime because the request was cancelled or the connection
// ended, or a peer's response, cut short the same way. Every reader of a
// handler's frames reports it — input cut short never looks like input that
// finished, so a handler cannot answer with whatever part had arrived.
var ErrAbandoned = errors.New(
	"the frames stopped before their END: the request was cancelled or its connection closed")

// ProgressSender is a detached progress/log emitter that can be used from goroutines.
//
// Holds a *syncFrameWriter and the request routing info needed to construct LOG frames.
// Thread-safe by construction (delegates to syncFrameWriter which has a mutex).
type ProgressSender struct {
	writer    *syncFrameWriter
	requestID MessageId
	routingId *MessageId
}

// Progress emits a progress update with a human-readable status message,
// which may be empty. The value is clamped to [0, 1]; NaN is refused with an
// error naming it, and nothing is sent.
func (ps *ProgressSender) Progress(progress float32, message string) error {
	value, err := wireProgress(progress)
	if err != nil {
		return err
	}
	frame := NewProgress(ps.requestID, value, message)
	frame.RoutingId = ps.routingId
	ps.writer.WriteFrame(frame)
	return nil
}

// wireProgress is the progress value a sender puts on a progress LOG:
// progress clamped to [0, 1], as a handler's own arithmetic can land a hair
// outside it. NaN is refused: it is no amount of progress, and a receiver
// refuses it. Mirrors the reference's `wire_progress`.
func wireProgress(progress float32) (float32, error) {
	if progress != progress {
		return 0, errors.New("the handler reported a progress of NaN: progress is a number within [0, 1]")
	}
	if progress < 0 {
		return 0, nil
	}
	if progress > 1 {
		return 1, nil
	}
	return progress, nil
}

// Log emits a log message.
func (ps *ProgressSender) Log(level string, class AttributionClass, message string, argUrn *string) {
	frame := NewLog(ps.requestID, level, class, message, argUrn)
	frame.RoutingId = ps.routingId
	ps.writer.WriteFrame(frame)
}

// StreamChunk removed - handlers now receive bare CBOR Frame objects directly

// HandlerFunc is the function signature for cap handlers.
// Receives bare CBOR Frame objects for both input arguments and peer responses.
// Handler has full streaming control - decides when to consume frames and when to produce output.
type HandlerFunc func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error

// poolMeta is the three numbers a pool carries on the wire, and its members.
type poolMeta struct {
	declared   uint64
	configured uint64
	// available is the cartridge self-report; nil = static (the normal
	// case). Written only through PoolHandle.Set.
	available *uint64
	// members lists member patterns (shared pools and `all`); singletons
	// empty.
	members []string
}

func (p *poolMeta) effective() uint64 {
	return EffectiveCapacity(p.configured, p.available)
}

// runtimePools is the runtime's materialized concurrency pools (see
// pools.go): one singleton pool per registered handler pattern, every
// declared shared pool from the manifest, and `all`.
//
// Who is admitted, and when, is the proved model's decision
// (formal/CapDAG/Bifaci/Pools.lean): state is its picture of this cartridge —
// each pool's limit and how many requests hold a slot in it, and the line of
// waiters in order of arrival. A request is admitted through EVERY pool in
// its chain or it waits, never half-admitted; and whenever anything changes,
// the first waiter whose whole chain has room goes next. This struct keeps
// what the model has no use for: the three numbers each pool carries on the
// wire, and the queued requests themselves. The owning poolsCell's mutex
// guards it all, so admission is one atomic decision. (matches Rust
// RuntimePools)
type runtimePools struct {
	state model.State
	// meta is each pool's wire numbers and members, by pool name.
	meta map[string]*poolMeta
	// chains maps registered handler pattern (canonical) → its pool chain
	// in admission order: singleton, declared pools containing it, `all`.
	chains map[string][]string
	// waiting is the requests in line, by the ticket the model gave each.
	waiting map[uint64]*liveHandlerRequest
}

// newRuntimePools materializes the pools from the registered handler
// patterns and the manifest's declarations. Hard errors, never coercion: an
// invalid registered pattern, or a declaration cap that matches no
// registered pattern, is a cartridge-author bug named precisely.
// (matches Rust RuntimePools::init)
func newRuntimePools(handlerPatterns []string, declarations *PoolDeclarations) (*runtimePools, error) {
	var patterns []string
	for _, raw := range handlerPatterns {
		parsed, err := urn.NewCapUrnFromString(raw)
		if err != nil {
			return nil, fmt.Errorf("registered handler pattern '%s' is not a valid cap URN: %w", raw, err)
		}
		canon := parsed.String()
		if slices.Contains(patterns, canon) {
			return nil, fmt.Errorf("handler pattern '%s' is registered twice", canon)
		}
		patterns = append(patterns, canon)
	}
	resolve := func(declaredCap string) (string, error) {
		parsed, err := urn.NewCapUrnFromString(declaredCap)
		if err != nil {
			return "", fmt.Errorf("pool declaration cap '%s' is not a valid cap URN: %w", declaredCap, err)
		}
		canon := parsed.String()
		if !slices.Contains(patterns, canon) {
			return "", fmt.Errorf(
				"pool declaration references cap '%s' but no handler is registered under it — pool declarations bind to the caps the runtime actually serves",
				canon)
		}
		return canon, nil
	}

	// Singletons in registration order, declared pools in name order, then
	// `all`: the order the pools are listed in everywhere after.
	var order []string
	meta := make(map[string]*poolMeta)
	for _, pattern := range patterns {
		declared := declarations.Capacities[pattern]
		meta[pattern] = &poolMeta{declared: declared, configured: declared}
		order = append(order, pattern)
	}
	var shared []lungo.Pair[string, []string]
	for _, name := range sortedKeys(declarations.Pools) {
		members := declarations.Pools[name]
		var resolved []string
		for _, member := range members {
			canon, err := resolve(member)
			if err != nil {
				return nil, err
			}
			resolved = append(resolved, canon)
		}
		declared := declarations.Capacities[name]
		meta[name] = &poolMeta{declared: declared, configured: declared, members: resolved}
		order = append(order, name)
		shared = append(shared, lungo.Pair[string, []string]{First: name, Second: resolved})
	}
	for key := range declarations.Capacities {
		if key == PoolAll {
			continue
		}
		if _, isPool := meta[key]; isPool {
			continue
		}
		if parsed, err := urn.NewCapUrnFromString(key); err == nil && slices.Contains(patterns, parsed.String()) {
			continue
		}
		return nil, fmt.Errorf(
			"declared capacity for '%s' names neither a registered cap, a declared pool, nor '%s'",
			key, PoolAll)
	}
	allDeclared := declarations.Capacities[PoolAll]
	meta[PoolAll] = &poolMeta{
		declared:   allDeclared,
		configured: allDeclared,
		members:    append([]string(nil), patterns...),
	}
	order = append(order, PoolAll)

	state := decided(model.Empty())
	for _, name := range order {
		state = decided(model.SetCapacity(state, name, nat(meta[name].effective())))
	}

	chains := make(map[string][]string)
	for _, pattern := range patterns {
		chains[pattern] = poolChain(pattern, shared)
	}

	return &runtimePools{
		state:   state,
		meta:    meta,
		chains:  chains,
		waiting: make(map[uint64]*liveHandlerRequest),
	}, nil
}

func (rp *runtimePools) chain(pattern string) []string {
	chain, ok := rp.chains[pattern]
	if !ok {
		panic(fmt.Sprintf("no pool chain for registered pattern '%s'", pattern))
	}
	return chain
}

// arrive is a request arriving: admitted at once through its cap's whole
// chain when every pool of it has room and nobody in line could go instead,
// and otherwise in line. position is its place (from 1) among the requests
// waiting on its own cap.
func (rp *runtimePools) arrive(request *liveHandlerRequest) (admitted bool, position int) {
	switch arrival := decided(model.StateArrive(rp.state, rp.chain(request.pattern))).(type) {
	case model.PoolsArrivalAdmitted:
		rp.state = arrival.State
		return true, 0
	case model.PoolsArrivalQueued:
		rp.state = arrival.State
		request.ticket = count(arrival.Ticket)
		rp.waiting[request.ticket] = request
		return false, int(count(arrival.Position))
	case model.PoolsArrivalUnknownPool:
		panic(fmt.Sprintf("BUG: a registered pattern's chain names only this runtime's pools, not '%s'", arrival.Name))
	default:
		panic(fmt.Sprintf("BUG: unknown answer to an arrival: %T", arrival))
	}
}

// release releases one dispatch of pattern across its chain.
func (rp *runtimePools) release(pattern string) {
	chain := rp.chain(pattern)
	for _, name := range chain {
		for _, pool := range rp.state.Pools {
			if pool.Name == name && pool.Active.Sign() == 0 {
				panic(fmt.Sprintf("pool '%s' released below zero active", name))
			}
		}
	}
	rp.state = decided(model.Release(rp.state, chain))
}

// admitNext admits whoever is next: the request that has waited longest
// among those whose whole chain has room — in order of arrival across all
// caps, never cap-biased. nil when nobody in line can be admitted.
func (rp *runtimePools) admitNext() *liveHandlerRequest {
	next := decided(model.AdmitNext(rp.state))
	if !next.Valid {
		return nil
	}
	rp.state = next.Value.Second
	ticket := count(next.Value.First.Ticket)
	request, ok := rp.waiting[ticket]
	if !ok {
		panic(fmt.Sprintf("BUG: ticket %d is in line but its request is not held", ticket))
	}
	delete(rp.waiting, ticket)
	return request
}

// removeQueued takes a request out of line — a cancel of a request whose
// handler has not started. It holds no pool slots, so nothing is released.
// nil when the request is not in line. (matches Rust RuntimePools::remove_queued)
func (rp *runtimePools) removeQueued(requestID MessageId) *liveHandlerRequest {
	for ticket, request := range rp.waiting {
		if request.requestID.Equals(requestID) {
			rp.state = decided(model.Leave(rp.state, nat(ticket)))
			delete(rp.waiting, ticket)
			return request
		}
	}
	return nil
}

// applyDesired applies an operator's desired configured values (heartbeat
// probe). The whole batch is validated first — an unknown pool refuses it
// all.
func (rp *runtimePools) applyDesired(desired DesiredCapacities) error {
	for name := range desired {
		if _, ok := rp.meta[name]; !ok {
			return fmt.Errorf("unknown pool '%s'", name)
		}
	}
	for _, name := range sortedKeys(desired) {
		rp.meta[name].configured = desired[name]
		rp.limitChanged(name)
	}
	return nil
}

// setAvailable is the cartridge self-report for one pool (see PoolHandle).
func (rp *runtimePools) setAvailable(pool string, available uint64) error {
	slot, ok := rp.meta[pool]
	if !ok {
		return fmt.Errorf("unknown pool '%s'", pool)
	}
	value := available
	slot.available = &value
	rp.limitChanged(pool)
	return nil
}

// limitChanged tells the model a pool's new limit, after one of its numbers
// changed.
func (rp *runtimePools) limitChanged(pool string) {
	rp.state = decided(model.SetCapacity(rp.state, pool, nat(rp.meta[pool].effective())))
}

// snapshot is the full wire-shaped state map. Queued counts each waiting
// request on its own singleton pool and on every chain pool that currently
// lacks room (its blockers) — so a shared pool's queued figure is the
// number of waiters it is actually holding back.
func (rp *runtimePools) snapshot() PoolStates {
	states := make(PoolStates, len(rp.state.Pools))
	for _, pool := range rp.state.Pools {
		meta := rp.meta[pool.Name]
		var available *uint64
		if meta.available != nil {
			value := *meta.available
			available = &value
		}
		states[pool.Name] = PoolState{
			Declared:   meta.declared,
			Configured: meta.configured,
			Available:  available,
			Active:     count(pool.Active),
			Queued:     count(decided(model.HeldBack(rp.state, pool.Name))),
			Caps:       append([]string(nil), meta.members...),
		}
	}
	return states
}

// poolsCell owns the runtime's pools behind one mutex — limits, active
// counts, and the line change together so admission is one atomic decision.
// pools is nil until runCBORModeIO materializes it at startup.
type poolsCell struct {
	mu    sync.Mutex
	pools *runtimePools
	// changed starts whoever in line can now go. Set by the running runtime;
	// nil before Run. Called WITHOUT mu held.
	changed func()
}

// PoolHandle is a shared handle for a pool's cartridge SELF-REPORT
// (`available` — see pools.go). Obtained from CartridgeRuntime.PoolHandle
// with a pool name (a registered cap URN for a single cap, a declared pool
// name, or `all`). Set(n) reports what the cartridge can serve right now
// from its OWN state (0 = unlimited); it never touches the operator's
// configured or the manifest's declared. A cartridge that never calls it is
// fully static — the normal case. (matches Rust PoolHandle)
type PoolHandle struct {
	cell *poolsCell
	name string
}

// Set reports the pool's current self-limit. Errors name the defect: an
// unmaterialized runtime (Set before Run) or an unknown pool name. A limit
// that rises may let a request in line go: it is started here, not at the
// host's next frame. (matches Rust PoolHandle::set)
func (h *PoolHandle) Set(available uint64) error {
	h.cell.mu.Lock()
	if h.cell.pools == nil {
		h.cell.mu.Unlock()
		return fmt.Errorf("pool handle '%s' used before the runtime materialized its pools (call Run first)", h.name)
	}
	err := h.cell.pools.setAvailable(h.name, available)
	changed := h.cell.changed
	h.cell.mu.Unlock()
	if err != nil {
		return err
	}
	if changed != nil {
		changed()
	}
	return nil
}

// CartridgeRuntime handles all I/O for cartridge binaries.
//
// Concurrency: the runtime materializes CONCURRENCY POOLS at Run (see
// pools.go) — one singleton pool per registered cap, every manifest-declared
// shared pool, and `all`. A request admits through its cap's whole pool
// chain; over capacity it queues on its cap's singleton queue and the
// runtime sends a LOG frame with level="queued" so the pipeline knows the
// request is alive but waiting; when a chain slot opens, the oldest
// admissible queued request (global arrival order) is dequeued (LOG
// level="dequeued") and dispatched. (matches
// Rust CartridgeRuntime pools)
type CartridgeRuntime struct {
	// handlers in registration order: of handlers that rank alike for a
	// request, the first registered serves
	handlers     []capHandler
	manifestData []byte
	manifest     *CapManifest
	limits       Limits
	mu           sync.RWMutex

	// pools is the runtime's concurrency-pool state (nil inside until Run
	// materializes it). One mutex guards admission atomically.
	pools *poolsCell

	// dropCounters is process-wide dropped-frame accounting (L8). Shared
	// with every counted drop site. Drops mean something went wrong.
	dropCounters *DropCounters

	// stragglerCounters counts benign post-terminal stragglers suppressed
	// by the writer's terminal gate (L4): late frames that crossed their
	// flow's END/ERR — the expected teardown race, indicated as benign,
	// never as drops.
	stragglerCounters *StragglerCounters

	// policy is the host's latest policy (12.2 §Policy): empty until the
	// first Policy frame, replaced by every later one, read live by every
	// handler through Network(). A cartridge run from a command line is
	// under `full` — the person running it decides for themselves.
	policy *LivePolicy
}

// isIdentityRequest says whether a request is the host's identity check
// (CAP_IDENTITY), the one request a cartridge serves before it has a policy
// (12.3).
func isIdentityRequest(capUrn string) bool {
	identity, err := urn.NewCapUrnFromString(standard.CapIdentity)
	if err != nil {
		panic(fmt.Sprintf("BUG: CAP_IDENTITY is not a cap URN: %v", err))
	}
	requested, err := urn.NewCapUrnFromString(capUrn)
	if err != nil {
		return false
	}
	return identity.IsEquivalent(requested)
}

// invalidManifest is the refusal of a manifest a runtime cannot be built
// with, naming the fault (matches Rust's refuse_invalid_manifest).
func invalidManifest(reason error) error {
	return fmt.Errorf("the cartridge's manifest is invalid: %w", reason)
}

// NewCartridgeRuntime creates a new cartridge runtime with the required
// manifest JSON. A manifest that does not parse, lacks a required field, or
// is invalid (CAP_IDENTITY missing among them) is refused before anything is
// sent: "the cartridge's manifest is invalid: <reason>".
func NewCartridgeRuntime(manifestJSON []byte) (*CartridgeRuntime, error) {
	var manifest CapManifest
	if err := json.Unmarshal(manifestJSON, &manifest); err != nil {
		return nil, invalidManifest(err)
	}
	return NewCartridgeRuntimeWithManifest(&manifest)
}

// NewCartridgeRuntimeWithManifest creates a new cartridge runtime with a
// pre-built CapManifest. A manifest that is invalid (CAP_IDENTITY missing
// among them) or cannot be serialized is refused before anything is sent:
// "the cartridge's manifest is invalid: <reason>".
func NewCartridgeRuntimeWithManifest(manifest *CapManifest) (*CartridgeRuntime, error) {
	if manifest == nil {
		return nil, invalidManifest(fmt.Errorf("no manifest was given"))
	}
	if err := manifest.Validate(); err != nil {
		return nil, invalidManifest(err)
	}

	if err := refuseAnotherBuiltInContract(manifest); err != nil {
		return nil, err
	}

	manifestData, err := json.Marshal(manifest)
	if err != nil {
		return nil, invalidManifest(fmt.Errorf("it cannot be serialized: %w", err))
	}

	runtime := &CartridgeRuntime{
		manifestData:      manifestData,
		manifest:          manifest,
		limits:            DefaultLimits(),
		pools:             &poolsCell{},
		dropCounters:      NewDropCounters(),
		stragglerCounters: NewStragglerCounters(),
		policy:            NewLivePolicy(),
	}

	// Auto-register identity handler if not already registered
	runtime.autoRegisterIdentity()

	// Auto-register discard handler if not already registered
	runtime.autoRegisterDiscard()

	// Auto-register adapter selection handler if not already registered
	runtime.autoRegisterAdapterSelection()

	return runtime, nil
}

// autoRegisterIdentity registers a default identity handler if none exists
func (pr *CartridgeRuntime) autoRegisterIdentity() {
	pr.mu.Lock()
	defer pr.mu.Unlock()

	// Check if identity handler already registered
	if !pr.hasEquivalentHandlerLocked(standard.CapIdentity) {
		// Register default identity handler (echo - returns input as-is)
		pr.registerLocked(standard.CapIdentity, func(input <-chan Frame, output StreamEmitter, peer PeerInvoker) error {
			// Collect all incoming frames
			var chunks []interface{}
			for frame := range input {
				switch frame.FrameType {
				case FrameTypeChunk:
					// Verify checksum (protocol v2 integrity check)
					if err := VerifyChunkChecksum(&frame); err != nil {
						return fmt.Errorf("corrupted data: %w", err)
					}
					if frame.Payload != nil {
						// Decode each chunk as CBOR
						var value interface{}
						if err := cborlib.Unmarshal(frame.Payload, &value); err != nil {
							return err
						}
						chunks = append(chunks, value)
					}
				case FrameTypeEnd:
					goto done
				}
			}
		done:
			// Echo back - emit single value or concatenated chunks
			if len(chunks) == 0 {
				return output.EmitCbor([]byte{})
			} else if len(chunks) == 1 {
				return output.EmitCbor(chunks[0])
			} else {
				// Multiple chunks - try to concatenate if bytes/string, otherwise array
				switch chunks[0].(type) {
				case []byte:
					var result []byte
					for _, chunk := range chunks {
						if b, ok := chunk.([]byte); ok {
							result = append(result, b...)
						}
					}
					return output.EmitCbor(result)
				case string:
					var result string
					for _, chunk := range chunks {
						if s, ok := chunk.(string); ok {
							result += s
						}
					}
					return output.EmitCbor(result)
				default:
					return output.EmitCbor(chunks)
				}
			}
		})
	}
}

// autoRegisterDiscard registers a default discard handler if none exists.
// The discard cap (cap:out=media:void) is the terminal morphism:
// it drains all input and produces nothing. Mirrors Rust's DiscardOp, which
// CartridgeRuntime auto-registers at CAP_DISCARD on construction.
func (pr *CartridgeRuntime) autoRegisterDiscard() {
	pr.mu.Lock()
	defer pr.mu.Unlock()

	if !pr.hasEquivalentHandlerLocked(standard.CapDiscard) {
		pr.registerLocked(standard.CapDiscard, func(input <-chan Frame, output StreamEmitter, peer PeerInvoker) error {
			// Drain all input frames, verifying chunk integrity as we go.
			for frame := range input {
				if frame.FrameType == FrameTypeChunk {
					if err := VerifyChunkChecksum(&frame); err != nil {
						return fmt.Errorf("Discard chunk error: %w", err)
					}
				}
			}
			// Terminal morphism — produce nothing.
			return nil
		})
	}
}

// autoRegisterAdapterSelection registers a default adapter-selection handler if
// none exists. The runtime serves the cap with its own definition
// (cap.AdapterSelectionCap), whose output is optional, whether or not the
// manifest declares it. The default handler drains its input and claims
// nothing: the output does not fire, and the request ends with an empty END,
// the one way to say "no claim". Cartridge authors can override it by calling
// Register after construction.
func (pr *CartridgeRuntime) autoRegisterAdapterSelection() {
	const capAdapterSelection = `cap:in="media:";out="media:adapter-selection;enc=utf8;fmt=json;record"`
	pr.mu.Lock()
	defer pr.mu.Unlock()

	if !pr.hasEquivalentHandlerLocked(capAdapterSelection) {
		pr.registerLocked(capAdapterSelection, func(input <-chan Frame, output StreamEmitter, peer PeerInvoker) error {
			// Drain input frames
			for range input {
			}
			// No claim: the optional output does not fire.
			return nil
		})
	}
}

// capHandler is a registered handler and the cap it was registered for.
type capHandler struct {
	urn     *urn.CapUrn
	handler HandlerFunc
}

// Register registers a handler for a cap URN.
//
// Panics if capUrn does not parse. Registering a cap equivalent to one
// already registered replaces its handler.
func (pr *CartridgeRuntime) Register(capUrn string, handler HandlerFunc) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	pr.registerLocked(capUrn, handler)
}

// registerLocked adds handler under capUrn, or replaces the handler of a
// registered cap equivalent to it, keeping that cap's place in registration
// order. The caller holds pr.mu.
func (pr *CartridgeRuntime) registerLocked(capUrn string, handler HandlerFunc) {
	registered := mustParseRegisteredCap(capUrn)
	for i := range pr.handlers {
		if pr.handlers[i].urn.IsEquivalent(registered) {
			pr.handlers[i].handler = handler
			return
		}
	}
	pr.handlers = append(pr.handlers, capHandler{urn: registered, handler: handler})
}

// hasEquivalentHandlerLocked says whether a cap equivalent to capUrn is
// registered. The caller holds pr.mu.
func (pr *CartridgeRuntime) hasEquivalentHandlerLocked(capUrn string) bool {
	registered := mustParseRegisteredCap(capUrn)
	for _, entry := range pr.handlers {
		if entry.urn.IsEquivalent(registered) {
			return true
		}
	}
	return false
}

func mustParseRegisteredCap(capUrn string) *urn.CapUrn {
	registered, err := urn.NewCapUrnFromString(capUrn)
	if err != nil {
		panic(fmt.Sprintf("cannot register a handler for '%s': %v", capUrn, err))
	}
	return registered
}

// PoolHandle returns a self-report handle for one pool (a registered cap
// URN, a declared pool name, or `all` — see pools.go). Set(n) on it writes
// the pool's `available` only. (matches Rust CartridgeRuntime::pool_handle)
func (pr *CartridgeRuntime) PoolHandle(pool string) *PoolHandle {
	return &PoolHandle{cell: pr.pools, name: pool}
}

// ProtocolDrops returns a snapshot of this runtime's dropped-frame counters
// (L8): closed-channel sends and credit-window violations — genuine losses.
// (matches Rust CartridgeRuntime::protocol_drops)
func (pr *CartridgeRuntime) ProtocolDrops() DropSnapshot {
	return pr.dropCounters.Snapshot()
}

// ProtocolStragglers returns a snapshot of the benign post-terminal
// stragglers the writer's terminal gate suppressed (L4), per frame type.
// Separate from drops — nothing went wrong.
// (matches Rust CartridgeRuntime::protocol_stragglers)
func (pr *CartridgeRuntime) ProtocolStragglers() StragglerSnapshot {
	return pr.stragglerCounters.Snapshot()
}

// Request bundles the handler's input frames, output emitter, and peer invoker into a
// single object. Struct-based handlers (CapOp) receive a *Request instead of the
// three separate HandlerFunc parameters. Mirrors the Rust capdag Request type.
type Request struct {
	frames  <-chan Frame
	emitter StreamEmitter
	peer    PeerInvoker
	network NetworkAccess
}

// Frames returns the input frame channel. The handler owns the channel and must consume
// all frames (including the terminal END frame) before returning.
func (r *Request) Frames() <-chan Frame { return r.frames }

// Output returns the StreamEmitter for producing output CBOR values and log messages.
func (r *Request) Output() StreamEmitter { return r.emitter }

// Peer returns the PeerInvoker for calling capabilities on the host.
func (r *Request) Peer() PeerInvoker { return r.peer }

// Network is the host's live network policy (12.2 §Policy). Code that reaches
// the network asks it before every call; it reads the runtime's current
// policy, never one taken when the request was dispatched.
func (r *Request) Network() NetworkAccess { return r.network }

// Network is the host's live network policy, for handlers registered as
// functions; it is the same one every Request's Network() reads.
func (pr *CartridgeRuntime) Network() NetworkAccess { return NewNetworkAccess(pr.policy) }

// CapOp is the interface for struct-based cartridge cap handlers. Implement Perform to handle
// a capability invocation. Mirrors the Rust Op<()> pattern: input/output/peer are accessed
// through *Request rather than as separate parameters.
type CapOp interface {
	Perform(req *Request) error
}

// RegisterOp registers a CapOp for a cap URN, as Register does.
// Bridges the struct-based CapOp interface to the function-based HandlerFunc.
func (pr *CartridgeRuntime) RegisterOp(capUrn string, op CapOp) {
	pr.Register(capUrn, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		return op.Perform(&Request{frames: frames, emitter: emitter, peer: peer, network: NewNetworkAccess(pr.policy)})
	})
}

// FindHandler finds a handler for a cap URN: nil when no registered cap
// serves it, an error when capUrn does not parse. See FindHandlerWithPattern.
// (matches Rust find_handler)
func (pr *CartridgeRuntime) FindHandler(capUrn string) (HandlerFunc, error) {
	handler, _, err := pr.FindHandlerWithPattern(capUrn)
	return handler, err
}

// FindHandlerWithPattern finds the best handler for a cap URN and returns
// it together with the CANONICAL registered pattern that won — the
// request's singleton pool and pool-chain key.
//
// The proved ranking chooses (urn.Select) among the registered caps that
// serve the request; of handlers that rank alike, the first registered
// serves. Only a cap with a definition is served — the runtime's own for its
// built-in caps, the manifest's for every other (definitionFor): a handler
// registered for a cap with neither is never chosen, and a request only it
// would serve has no handler. (matches Rust find_handler_with_pattern)
func (pr *CartridgeRuntime) FindHandlerWithPattern(capUrn string) (HandlerFunc, string, error) {
	request, err := urn.NewCapUrnFromString(capUrn)
	if err != nil {
		return nil, "", err
	}

	pr.mu.RLock()
	defer pr.mu.RUnlock()

	served := make([]capHandler, 0, len(pr.handlers))
	for _, entry := range pr.handlers {
		if definitionFor(pr.manifest, entry.urn) != nil {
			served = append(served, entry)
		}
	}
	caps := make([]*urn.CapUrn, len(served))
	for i, entry := range served {
		caps[i] = entry.urn
	}
	i, ok := urn.Select(caps, request)
	if !ok {
		return nil, "", nil
	}
	return served[i].handler, served[i].urn.String(), nil
}

// Run runs the cartridge runtime (automatic mode detection)
func (pr *CartridgeRuntime) Run() error {
	args := os.Args
	// What the cartridge logs through slog while it handles a request
	// becomes that request's LOG frames, at the level the host named
	// (cartridge_log.go). A level that names nothing stops it here, before
	// its handshake.
	level, err := LogLevelFromEnv()
	if err != nil {
		return err
	}
	InstallCartridgeLogging(level)

	// No CLI arguments at all → Cartridge CBOR mode
	if len(args) == 1 {
		return pr.runCBORMode()
	}

	// Any CLI arguments → CLI mode
	return pr.runCLIMode(args)
}

// incomingStream is the live demux state for one input stream of an incoming
// request (protocol v4 wire framing: STREAM_START → CHUNK(s) →
// STREAM_END). Unlike this mirror's former buffer-then-dispatch design,
// CHUNK payloads are never accumulated here — each validated CHUNK is
// forwarded immediately to the request's live frame channel (see
// pendingIncomingRequest.frames), so the handler observes items as they
// arrive rather than only after STREAM_END/END (protocol v4, L16).
type incomingStream struct {
	mediaUrn string
	complete bool
	// broken is set once a chunk beyond the window has broken this stream
	// (L12): its error has gone to the handler as a stream-scoped ERR, and
	// its later CHUNK and STREAM_END frames are not forwarded.
	broken bool

	// seq is non-nil for a sequence-mode stream (is_sequence=true on
	// STREAM_START). CHUNK payloads on such a stream are raw RFC 8742
	// fragments of a CBOR-encoded item, not self-contained CBOR values —
	// seq buffers fragments and forwards exactly one synthesized CHUNK frame
	// per complete item (see seqReassembly / TEST1300). nil for a
	// non-sequence stream, whose CHUNK payloads are forwarded to the handler
	// unchanged.
	seq *seqReassembly

	// window is this stream's input credit window (protocol v4, L10/L12): it
	// opens at the negotiated initial_credit and is extended by the batched
	// CREDIT grants this runtime sends back as chunks arrive (half the window,
	// at least 1). A CHUNK arriving with nothing left of it is a fatal
	// CREDIT_VIOLATION — the demux here never blocks, so accounting keeps
	// control frames flowing regardless of data pressure. It counts physical
	// wire frames (including sequence continuation fragments), independent of
	// how many logical items the live demux delivers to the handler for them
	// (see TEST1302). (matches Rust CreditWindow)
	window *CreditWindow
}

// liveHandlerRequest is an incoming request whose live frame channel (see
// unboundedFrameChan) is already being fed by the main read loop as
// STREAM_START/CHUNK/STREAM_END/END frames arrive, and whose handler
// goroutine is either started immediately or held in the capacity-bounded
// queue until a slot opens. Queueing only defers STARTING the handler
// goroutine — it never defers or buffers-to-completion the arrival of frames
// (protocol v4, L16): frames keep flowing into `frames` regardless of queue
// status. (matches Rust QueuedRequest, adapted to this mirror's live demux)
type liveHandlerRequest struct {
	requestID MessageId
	capUrn    string
	// pattern is the registered handler pattern (canonical) serving this
	// request — the singleton pool it queues on and the key of its chain.
	pattern string
	// ticket is the request's place in the order of arrival, given by the
	// model when it joins the line.
	ticket    uint64
	routingId *MessageId
	handler   HandlerFunc
	frames    *unboundedFrameChan
	// terminal decides who ends the request: its handler or a cancel.
	terminal *terminalClaim
}

// terminalClaim decides who ends a request: its handler or a cancel — exactly
// one of them.
//
// A request has one terminal frame. Its handler's completion sends END (or its
// ERR); a cancel's ERR is sent once the handler has exited. Without a decision
// both were sent: a handler that finished just as a cancel arrived had its END
// followed by the cancel's ERR, and a handler that noticed the cancel and
// failed had its own ERR followed by the cancel's. Whichever claims first ends
// the request; the other sends nothing. (matches Rust TerminalClaim)
type terminalClaim struct {
	state atomic.Uint32
}

const (
	terminalOpen uint32 = iota
	terminalByHandler
	terminalByCancel
)

// forHandler is the handler finishing: may it send its terminal?
func (c *terminalClaim) forHandler() bool {
	return c.state.CompareAndSwap(terminalOpen, terminalByHandler)
}

// forCancel is a cancel arriving: will its ERR be the terminal?
func (c *terminalClaim) forCancel() bool {
	return c.state.CompareAndSwap(terminalOpen, terminalByCancel)
}

// DeriveResponseMedia is the default label of a cap's main response
// STREAM_START, derived from the cap's declared effect over its declared main
// input — the label every engine-fed input stream carries (spec 13.2):
//
//   - effect=declared → the declared out=
//   - effect=none     → the declared in= (the type passes through)
//   - effect=patch    → the declared in= with the declared delta applied
//
// This is CapUrn.InferRuntimeOutputMedia over the declared input — the SAME
// inference the engine's effect audit checks emissions against
// (CapUrn.IsConformantRuntimeOutput), so a response the handler does not
// label is conformant by construction. A handler narrows it only by its own
// statement, inside the declared output (StreamEmitter.Label), and the engine
// audits what it states. (matches Rust derive_response_media)
func DeriveResponseMedia(capUrn string) (string, error) {
	parsed, err := urn.NewCapUrnFromString(capUrn)
	if err != nil {
		return "", fmt.Errorf("response media derivation: cap URN '%s' does not parse: %w", capUrn, err)
	}
	declaredIn, err := parsed.InMediaUrn()
	if err != nil {
		return "", fmt.Errorf("response media derivation: cap '%s' declared input is not a valid media URN: %w", capUrn, err)
	}
	out, err := parsed.InferRuntimeOutputMedia(declaredIn)
	if err != nil {
		return "", fmt.Errorf("response media derivation: cap '%s' effect could not be applied to its declared input: %w", capUrn, err)
	}
	return out.String(), nil
}

// runLiveHandler invokes a request's handler against its live frame channel
// (already receiving frames from the main read loop — see
// pendingIncomingRequest.frames) and writes the terminal ERR/END frame.
// Shared by both the immediate-dispatch and queue-drain paths in
// runCBORModeIO.
func runLiveHandler(qr *liveHandlerRequest, manifest *CapManifest, writer *syncFrameWriter, limits Limits, pendingPeerRequests *sync.Map, creditRouter *CreditRouter) {
	requestID := qr.requestID

	// One stream per output the cap declares, each naming its output, each
	// flow-controlled by the host's consumption (L9) and carrying the
	// request's routing id. The main output's label is DERIVED from the
	// cap's declared effect — not chosen by the handler — so an honest
	// lib-runtime cartridge satisfies the engine's effect audit by
	// construction. An underivable label is a broken cap declaration: fail
	// the request, never fall back.
	opened := 0
	// The handler was chosen for a cap with a definition
	// (FindHandlerWithPattern): the one its outputs are made from.
	chosen, patternErr := urn.NewCapUrnFromString(qr.pattern)
	if patternErr != nil {
		panic(fmt.Sprintf("BUG: the chosen handler's pattern '%s' does not parse: %v", qr.pattern, patternErr))
	}
	definition := definitionFor(manifest, chosen)
	if definition == nil {
		panic(fmt.Sprintf("BUG: a handler was chosen for '%s', which has no definition", qr.pattern))
	}
	// The response's streams are named from a prefix of their own: a request
	// id may be a number as well as a UUID.
	streamPrefix := "resp-" + NewMessageIdRandom().ToString()[:8]
	outputs, deriveErr := responseOutputsForCap(qr.capUrn, definition, implementationName(manifest), func(label string, output *string, rule labelRule) outputStream {
		streamID := fmt.Sprintf("%s-%d", streamPrefix, opened)
		opened++
		stream := newThreadSafeEmitter(writer, requestID, qr.routingId, streamID, label, limits.MaxChunk, creditRouter, uint64(limits.InitialCredit))
		stream.output = output
		stream.labelRule = rule
		return stream
	})
	if deriveErr != nil {
		slog.Error(fmt.Sprintf("response media derivation FAILED: cap=%s req_id=%s error=%v", qr.capUrn, requestID.ToString(), deriveErr))
		if !qr.terminal.forHandler() {
			return
		}
		errFrame := NewErr(requestID, "HANDLER_ERROR", AttributionClassInternal, deriveErr.Error(), nil)
		errFrame.RoutingId = qr.routingId
		if writeErr := writer.WriteFrame(errFrame); writeErr != nil {
			slog.Error(fmt.Sprintf("Failed to write error: %v", writeErr))
		}
		return
	}

	for _, output := range outputs.all() {
		output.stream.(*threadSafeEmitter).outputs = outputs
	}
	emitter := outputs.main.stream.(*threadSafeEmitter)
	peerInvoker := newPeerInvokerImpl(writer, pendingPeerRequests, limits.MaxChunk, creditRouter, uint64(limits.InitialCredit))
	peerInvoker.origin = requestID.ToString()

	slog.Debug(fmt.Sprintf("Invoking handler for cap=%s (req_id=%s)", qr.capUrn, requestID.ToString()))

	// Invoke handler directly against the live channel — frames are already
	// arriving (or queued in unboundedFrameChan's internal buffer if none
	// have been consumed yet) as the main read loop processes them; no replay
	// step, no accumulate-then-dispatch.
	err := qr.handler(qr.frames.Chan(), emitter, peerInvoker)
	// A cancel that claimed the request first ends it with its own ERR, sent
	// once this handler has returned.
	if !qr.terminal.forHandler() {
		slog.Debug(fmt.Sprintf("request was cancelled first — the handler's terminal is not sent: req_id=%s", requestID.ToString()))
		return
	}
	// Every output is ended — a required sequence the handler never wrote to
	// is sent empty, an optional output it never wrote to is not sent — and
	// then the request. A required single value it never wrote to fails the
	// request, HANDLER_ERROR, internal.
	if err == nil {
		err = outputs.finish()
	}
	if err != nil {
		errFrame := handlerErrFrame(requestID, err)
		errFrame.RoutingId = qr.routingId
		if writeErr := writer.WriteFrame(errFrame); writeErr != nil {
			slog.Error(fmt.Sprintf("Failed to write error: %v", writeErr))
		}
		return
	}

	if writeErr := writer.WriteFrame(emitter.endFrame()); writeErr != nil {
		slog.Error(fmt.Sprintf("Failed to write END: %v", writeErr))
	}
}

// HostGoneGrace is how long a cartridge whose host has gone (its stdin
// closed, or the host's process ended) waits for its cancelled handlers to
// return before it exits (docs 13.1, "When the host goes"). (matches the
// reference's HOST_GONE_GRACE)
const HostGoneGrace = 2 * time.Second

// runCBORMode runs in Cartridge CBOR mode - binary frame protocol via
// stdin/stdout. When the host has gone — its stdin closed, or the process
// HostPidEnv names ended — the process exits with status 0 once its handlers
// have returned or HostGoneGrace has passed.
func (pr *CartridgeRuntime) runCBORMode() error {
	hostPid, watched, err := HostPidFromEnv()
	if err != nil {
		return err
	}
	// Until the main loop serves (during the handshake) no handler runs, and
	// the host's end ends the process at once.
	var endInput atomic.Pointer[func()]
	if watched {
		WatchHost(hostPid, func() {
			if end := endInput.Load(); end != nil {
				(*end)()
				return
			}
			os.Exit(0)
		})
	}
	if err := pr.runCBORModeServing(os.Stdin, os.Stdout, func(end func()) { endInput.Store(&end) }); err != nil {
		return err
	}
	// Exits here rather than returning: a handler still running past the
	// grace would keep the process alive.
	os.Exit(0)
	return nil
}

// runCBORModeIO is runCBORMode parameterized over its wire I/O, so tests can
// drive the full protocol loop (handshake, capacity queueing, input credit
// windows, writer terminal gate) end-to-end against an in-memory pipe instead
// of the real stdin/stdout. It returns when the input ends, once the
// handlers have returned or HostGoneGrace has passed.
func (pr *CartridgeRuntime) runCBORModeIO(in io.Reader, out io.Writer) error {
	return pr.runCBORModeServing(in, out, nil)
}

// runCBORModeServing is runCBORModeIO, telling serving, once the main loop
// takes frames, how to end its input as the end of stdin does.
func (pr *CartridgeRuntime) runCBORModeServing(in io.Reader, out io.Writer, serving func(endInput func())) error {
	reader := NewFrameReader(in)
	rawWriter := NewFrameWriter(out)

	// Materialize the concurrency pools BEFORE the handshake — the HELLO
	// carries the full pool-state map (see pools.go), and a declaration
	// that does not resolve against the registered handlers is a
	// cartridge-author bug surfaced right here, at startup.
	pr.mu.RLock()
	patterns := make([]string, 0, len(pr.handlers))
	for _, entry := range pr.handlers {
		patterns = append(patterns, entry.urn.String())
	}
	pr.mu.RUnlock()
	declarations := &PoolDeclarations{}
	if pr.manifest.PoolDeclarations != nil {
		declarations = pr.manifest.PoolDeclarations
	}
	materialized, err := newRuntimePools(patterns, declarations)
	if err != nil {
		return fmt.Errorf("concurrency pools: %w", err)
	}
	pr.pools.mu.Lock()
	pr.pools.pools = materialized
	poolSnapshot := materialized.snapshot()
	pr.pools.mu.Unlock()

	// Perform handshake - send our manifest in the HELLO response
	// Handshake is single-threaded so raw writer is safe here
	negotiatedLimits, err := HandshakeAccept(
		reader, rawWriter, pr.manifestData, poolSnapshot,
	)
	if err != nil {
		return fmt.Errorf("handshake failed: %w", err)
	}

	reader.SetLimits(negotiatedLimits)
	rawWriter.SetLimits(negotiatedLimits)

	// Wrap writer for thread-safe concurrent access from handler goroutines
	writer := newSyncFrameWriter(rawWriter, pr.dropCounters, pr.stragglerCounters)

	pr.mu.Lock()
	pr.limits = negotiatedLimits
	pr.mu.Unlock()

	// Track pending peer requests (cartridge invoking host caps)
	// Key is MessageId.ToString() because MessageId contains []byte which is not comparable
	pendingPeerRequests := &sync.Map{} // map[string]*pendingPeerRequest

	// Track incoming requests whose handler is already live-consuming frames
	// (see incomingStream / liveHandlerRequest above). Keyed by stream_id so
	// STREAM_START/CHUNK/STREAM_END routing can find each stream's reassembly
	// + credit-window state; frames is the same unboundedFrameChan the
	// dispatched (or queued) handler goroutine reads from — CHUNK/STREAM_START/
	// STREAM_END/END are forwarded into it as they are validated below,
	// never accumulated to replay later (protocol v4, L16).
	type pendingIncomingRequest struct {
		capUrn    string
		routingId *MessageId                 // XID from the REQ frame (preserved for response routing)
		streams   map[string]*incomingStream // stream_id → live demux state
		frames    *unboundedFrameChan
		ended     bool // True after END frame - any stream activity after is FATAL
		// flow checks the call's frames in order with the proved model (12.4).
		flow *ReceivedFlow
	}
	pendingIncoming := make(map[string]*pendingIncomingRequest)
	pendingIncomingMu := &sync.Mutex{}

	// abortRequest fails an in-flight request hard: writes ERR directly
	// (claiming the flow's terminal slot — the writer gate then silently
	// drops anything the handler itself later tries to write), closes its
	// live frame channel so the handler goroutine's `for range frames` (or
	// queued dispatch) terminates naturally, and stops tracking it. Used for
	// protocol violations discovered after the handler may already be
	// running (live dispatch means we can no longer simply refuse to
	// dispatch — see FrameTypeStreamEnd's mid-item truncation check).
	abortRequest := func(rid MessageId, routingId *MessageId, req *pendingIncomingRequest, code, message string) {
		delete(pendingIncoming, rid.ToString())
		errFrame := NewErr(rid, code, AttributionClassInternal, message, nil)
		errFrame.RoutingId = routingId
		if err := writer.WriteFrame(errFrame); err != nil {
			slog.Error(fmt.Sprintf("Failed to write error: %v", err))
		}
		if req != nil && req.frames != nil {
			req.frames.Close()
		}
	}

	// creditRouter routes inbound CREDIT frames (grants from the host for our
	// OUTGOING response/peer-argument streams) to the CreditGate registered
	// for that stream. Gates register when an emitter starts a credited
	// stream (protocol v4, L9); closeRequest below releases waiters once a
	// handler finishes so a credit-blocked sender never hangs (L13).
	creditRouter := NewCreditRouter()

	// Track active handler goroutines for cleanup
	var activeHandlers sync.WaitGroup

	// running is every request whose handler has started and not yet
	// returned, by request id: what a cancel acts on. A cancel decides the
	// request's terminal through its claim; when it wins, cancelled holds its
	// reason and the cancel's ERR is sent once the handler returns. Handler
	// goroutines remove themselves, so the map is shared under runningMu.
	type runningRequest struct {
		terminal  *terminalClaim
		routingId *MessageId
		cancelled *CancelReason
	}
	running := make(map[string]*runningRequest)
	runningMu := &sync.Mutex{}

	// runHandlerNow spawns a handler goroutine for a ready-to-run request
	// immediately (its pool chain already admitted by the caller). Its live
	// frame channel (frames) is already being fed by the main loop below —
	// dispatch here only decides when the handler goroutine STARTS reading
	// it, never when frames start arriving. On completion it releases the
	// request's whole pool chain, releases its credit waiters (L13), and
	// self-drains the oldest admissible queued request across ALL singleton
	// queues (global arrival order) — the Go counterpart of the Rust main
	// loop's handler_done_rx-triggered queue drain, expressed as a
	// self-perpetuating chain instead of a central select loop.
	var runHandlerNow func(qr *liveHandlerRequest)

	// admitWaiting starts everyone in line who can now go, in the model's
	// order: the request that has waited longest among those whose whole
	// chain has room, then the next, until nobody in line can be admitted.
	// Called whenever anything changed — a handler finished, the operator
	// changed a limit, the cartridge reported what it can serve. One release
	// can free a slot for more than one waiter (two caps that shared nothing
	// but the pools the finished request held), so it admits until none is
	// left, never just one. (matches the Rust main loop's queue drain)
	admitWaiting := func() {
		for {
			pr.pools.mu.Lock()
			next := pr.pools.pools.admitNext()
			pr.pools.mu.Unlock()
			if next == nil {
				return
			}
			dequeuedLog := NewLog(next.requestID, "dequeued", AttributionClassInternal, "Request dequeued, handler starting", nil)
			dequeuedLog.RoutingId = next.routingId
			if err := writer.WriteFrame(dequeuedLog); err != nil {
				slog.Error(fmt.Sprintf("Failed to write dequeued LOG: %v", err))
			}
			runHandlerNow(next)
		}
	}
	pr.pools.mu.Lock()
	pr.pools.changed = admitWaiting
	pr.pools.mu.Unlock()
	defer func() {
		pr.pools.mu.Lock()
		pr.pools.changed = nil
		pr.pools.mu.Unlock()
	}()

	// runHandlerNow spawns a handler goroutine for a ready-to-run request
	// immediately (its pool chain already admitted by the caller). Its live
	// frame channel (frames) is already being fed by the main loop below —
	// dispatch here only decides when the handler goroutine STARTS reading
	// it, never when frames start arriving. On completion it releases the
	// request's whole pool chain, releases its credit waiters (L13), and
	// starts everyone in line who can now go.
	runHandlerNow = func(qr *liveHandlerRequest) {
		qr.terminal = &terminalClaim{}
		runningMu.Lock()
		running[qr.requestID.ToString()] = &runningRequest{terminal: qr.terminal, routingId: qr.routingId}
		runningMu.Unlock()
		activeHandlers.Add(1)
		go func() {
			defer activeHandlers.Done()
			defer func() {
				// A cancel that claimed the request ends it now that its
				// handler has returned.
				runningMu.Lock()
				done := running[qr.requestID.ToString()]
				delete(running, qr.requestID.ToString())
				runningMu.Unlock()
				if done.cancelled != nil {
					reason := *done.cancelled
					errFrame := NewErr(qr.requestID, reason.TerminalCode(), reason.TerminalClass(), reason.TerminalMessage(), nil)
					errFrame.RoutingId = qr.routingId
					if err := writer.WriteFrame(errFrame); err != nil {
						slog.Error(fmt.Sprintf("Failed to write cancel ERR: %v", err))
					}
				}
				pr.pools.mu.Lock()
				pr.pools.pools.release(qr.pattern)
				pr.pools.mu.Unlock()
				// Release this request's credit waiters (protocol v4, L13) —
				// a sender blocked on this request's response/peer-arg credit
				// gate must not hang once the handler is done.
				creditRouter.CloseRequest(qr.requestID, "END")
				admitWaiting()
			}()
			runLiveHandler(qr, pr.manifest, writer, negotiatedLimits, pendingPeerRequests, creditRouter)
		}()
	}

	// dispatchOrQueue is the pool-chain admission gate (see pools.go): when
	// every pool in the request's chain has room and nobody in line could go
	// instead, its handler goroutine starts immediately; otherwise it joins
	// the line and the caller is told via a LOG frame with level="queued" so
	// the pipeline knows the request is alive but waiting — frames keep
	// arriving into qr.frames regardless (L16). (matches Rust main loop's
	// chain admission at REQ dispatch)
	dispatchOrQueue := func(qr *liveHandlerRequest) {
		pr.pools.mu.Lock()
		admitted, queuePos := pr.pools.pools.arrive(qr)
		pr.pools.mu.Unlock()
		if !admitted {
			logFrame := NewLog(qr.requestID, "queued", AttributionClassInternal, fmt.Sprintf("Request queued (position %d on pool '%s')", queuePos, qr.pattern), nil)
			logFrame.RoutingId = qr.routingId
			if err := writer.WriteFrame(logFrame); err != nil {
				slog.Error(fmt.Sprintf("Failed to write queued LOG: %v", err))
			}
			// It waits behind whoever could already go: start them.
			admitWaiting()
			return
		}
		runHandlerNow(qr)
	}

	// The host's frames are read on a goroutine of their own, which also
	// answers heartbeats: see spawnFrameReader for why neither may wait on
	// this loop.
	feed := spawnFrameReader(reader, &heartbeatResponder{
		pools:             pr.pools,
		dropCounters:      pr.dropCounters,
		stragglerCounters: pr.stragglerCounters,
	}, writer)
	// A loop that returns early stops the reader too: nothing is left
	// answering for a runtime that has stopped.
	defer feed.stop()
	if serving != nil {
		serving(feed.hostGone)
	}

	// Main event loop
	for received := range feed.Frames() {
		frame := &received

		// Every call's frames are checked in order with the proved model
		// (12.4): a frame out of order breaks that call, naming what is
		// wrong — a handler's input is refused as a protocol error, and a
		// peer response reaches its caller as one.
		if frame.FrameType != FrameTypeReq && frame.IsFlowFrame() {
			idKey := frame.Id.ToString()
			pendingIncomingMu.Lock()
			if incoming, exists := pendingIncoming[idKey]; exists {
				if err := incoming.flow.Receive(frame); err != nil {
					abortRequest(frame.Id, incoming.routingId, incoming, "PROTOCOL_ERROR", err.Error())
					pendingIncomingMu.Unlock()
					continue
				}
				pendingIncomingMu.Unlock()
			} else {
				pendingIncomingMu.Unlock()
				if pending, ok := pendingPeerRequests.Load(idKey); ok {
					peer := pending.(*pendingPeerRequest)
					if err := peer.flow.Receive(frame); err != nil {
						pendingPeerRequests.Delete(idKey)
						peer.frames.Send(*NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, err.Error(), nil))
						peer.frames.Close()
						continue
					}
				}
			}
		}

		switch frame.FrameType {
		case FrameTypeReq:
			// Extract routing_id (XID) FIRST — all error paths must include it
			routingId := frame.RoutingId

			if frame.Cap == nil || *frame.Cap == "" {
				errFrame := NewErr(frame.Id, "INVALID_REQUEST", AttributionClassInternal, "Request missing cap URN", nil)
				errFrame.RoutingId = routingId
				if writeErr := writer.WriteFrame(errFrame); writeErr != nil {
					slog.Error(fmt.Sprintf("Failed to write error: %v", writeErr))
				}
				continue
			}

			capUrn := *frame.Cap
			rawPayload := frame.Payload

			// No routed request before the host's first policy: a cartridge
			// never serves work without knowing what it may do. The host's
			// identity check belongs to the handshake and comes before any
			// policy (12.3).
			if _, ok := pr.policy.Current(); !ok && !isIdentityRequest(capUrn) {
				errFrame := NewErr(frame.Id, "PROTOCOL_VIOLATION", AttributionClassInternal,
					fmt.Sprintf("request for '%s' arrived before the host sent its policy; a host sends Policy before it routes anything to a cartridge", capUrn), nil)
				errFrame.RoutingId = routingId
				if err := writer.WriteFrame(errFrame); err != nil {
					slog.Error(fmt.Sprintf("Failed to write PROTOCOL_VIOLATION: %v", err))
				}
				continue
			}

			// Protocol v2: REQ must have empty payload - arguments come as streams
			if len(rawPayload) > 0 {
				errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, "REQ frame must have empty payload - use STREAM_START for arguments", nil)
				errFrame.RoutingId = routingId
				if err := writer.WriteFrame(errFrame); err != nil {
					slog.Error(fmt.Sprintf("Failed to write PROTOCOL_ERROR: %v", err))
				}
				continue
			}

			// Find handler and the registered pattern that won — the
			// request's singleton pool and pool-chain key.
			handler, pattern, findErr := pr.FindHandlerWithPattern(capUrn)
			if findErr != nil {
				errFrame := NewErr(frame.Id, "INVALID_REQUEST", AttributionClassInternal, fmt.Sprintf("Request cap URN '%s' does not parse: %v", capUrn, findErr), nil)
				errFrame.RoutingId = routingId
				if writeErr := writer.WriteFrame(errFrame); writeErr != nil {
					slog.Error(fmt.Sprintf("Failed to write error: %v", writeErr))
				}
				continue
			}
			if handler == nil {
				// A dispatched cap this binary doesn't handle is a
				// deployment/manifest mismatch — Environment.
				errFrame := NewErr(frame.Id, "NO_HANDLER", AttributionClassEnvironment, fmt.Sprintf("No handler registered for cap: %s", capUrn), nil)
				errFrame.RoutingId = routingId
				if writeErr := writer.WriteFrame(errFrame); writeErr != nil {
					slog.Error(fmt.Sprintf("Failed to write error: %v", writeErr))
				}
				continue
			}

			// Start tracking this request and dispatch its handler
			// immediately (subject to capacity) — the live frame channel
			// below is fed as STREAM_START/CHUNK/STREAM_END/END arrive, so
			// the handler observes items as they stream in rather than only
			// after the whole request has been received (protocol v4, L16).
			// Under capacity pressure the handler goroutine's START is
			// deferred by dispatchOrQueue, but frames still flow into
			// liveFrames without blocking this read loop (unboundedFrameChan
			// never blocks on Send).
			incoming := &pendingIncomingRequest{
				capUrn:    capUrn,
				routingId: frame.RoutingId, // Preserve XID for response routing
				streams:   make(map[string]*incomingStream),
				ended:     false,
				flow:      NewReceivedFlow(),
			}
			// Input credit is granted as the handler TAKES each chunk, and
			// everything taken is flushed before the channel waits on an
			// empty queue (L10): the window, not this queue, bounds what the
			// sender may have in flight.
			requestID := frame.Id
			grant := func(streamID string, n uint64) {
				grantFrame := NewCredit(requestID, &streamID, n, CreditDirectionRequest)
				grantFrame.RoutingId = incoming.routingId
				if err := writer.WriteFrame(grantFrame); err != nil {
					slog.Error(fmt.Sprintf("Failed to write CREDIT grant: %v", err))
				}
			}
			liveFrames := newUnboundedFrameChanWith(
				func(taken Frame) {
					if taken.FrameType != FrameTypeChunk || taken.StreamId == nil {
						return
					}
					pendingIncomingMu.Lock()
					stream := incoming.streams[*taken.StreamId]
					pendingIncomingMu.Unlock()
					if stream == nil {
						return
					}
					if n := stream.window.Consumed(); n > 0 {
						grant(*taken.StreamId, n)
					}
				},
				func() {
					pendingIncomingMu.Lock()
					windows := make(map[string]*CreditWindow, len(incoming.streams))
					for id, stream := range incoming.streams {
						windows[id] = stream.window
					}
					pendingIncomingMu.Unlock()
					for id, window := range windows {
						if n := window.Flush(); n > 0 {
							grant(id, n)
						}
					}
				},
			)
			incoming.frames = liveFrames
			pendingIncomingMu.Lock()
			pendingIncoming[frame.Id.ToString()] = incoming
			pendingIncomingMu.Unlock()
			slog.Debug(fmt.Sprintf("REQ: req_id=%s cap=%s - dispatching live", frame.Id.ToString(), capUrn))
			dispatchOrQueue(&liveHandlerRequest{
				requestID: frame.Id,
				capUrn:    capUrn,
				pattern:   pattern,
				routingId: routingId,
				handler:   handler,
				frames:    liveFrames,
			})
			continue // Wait for STREAM_START/CHUNK/STREAM_END/END frames

		case FrameTypeHeartbeat:
			// ALREADY ANSWERED, by the reader's own goroutine (see
			// spawnFrameReader). It is passed on so this loop turns: a probe
			// may have raised a pool's capacity, and a limit that rose may
			// let requests in line go.
			admitWaiting()

		case FrameTypeHello:
			// Unexpected HELLO after handshake - protocol error
			errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, "Unexpected HELLO after handshake", nil)
			if err := writer.WriteFrame(errFrame); err != nil {
				return fmt.Errorf("failed to write error: %w", err)
			}

		case FrameTypeChunk:
			// Protocol v2: CHUNK must have stream_id
			if frame.StreamId == nil {
				errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, "CHUNK frame missing stream_id", nil)
				if err := writer.WriteFrame(errFrame); err != nil {
					slog.Error(fmt.Sprintf("Failed to write error: %v", err))
				}
				continue
			}

			// Verify checksum (protocol v2 integrity check)
			if err := VerifyChunkChecksum(frame); err != nil {
				errFrame := NewErr(frame.Id, "CORRUPTED_DATA", AttributionClassInternal, err.Error(), nil)
				if err := writer.WriteFrame(errFrame); err != nil {
					slog.Error(fmt.Sprintf("Failed to write error: %v", err))
				}
				continue
			}

			streamID := *frame.StreamId

			// Check if this is a chunk for an incoming request
			pendingIncomingMu.Lock()
			if pendingReq, exists := pendingIncoming[frame.Id.ToString()]; exists {
				// FAIL HARD: Request already ended
				if pendingReq.ended {
					delete(pendingIncoming, frame.Id.ToString())
					// The refused request's input ends here: its handler sees its
					// frames stop before END and returns, instead of waiting for
					// input that will never come.
					pendingReq.frames.Close()
					pendingIncomingMu.Unlock()
					errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, "CHUNK after request END", nil)
					if err := writer.WriteFrame(errFrame); err != nil {
						slog.Error(fmt.Sprintf("Failed to write error: %v", err))
					}
					continue
				}

				// FAIL HARD: Unknown or inactive stream
				foundStream := pendingReq.streams[streamID]

				if foundStream == nil {
					delete(pendingIncoming, frame.Id.ToString())
					// The refused request's input ends here: its handler sees its
					// frames stop before END and returns, instead of waiting for
					// input that will never come.
					pendingReq.frames.Close()
					pendingIncomingMu.Unlock()
					errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, fmt.Sprintf("CHUNK for unknown stream_id: %s", streamID), nil)
					if err := writer.WriteFrame(errFrame); err != nil {
						slog.Error(fmt.Sprintf("Failed to write error: %v", err))
					}
					continue
				}

				if foundStream.complete {
					delete(pendingIncoming, frame.Id.ToString())
					// The refused request's input ends here: its handler sees its
					// frames stop before END and returns, instead of waiting for
					// input that will never come.
					pendingReq.frames.Close()
					pendingIncomingMu.Unlock()
					errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, fmt.Sprintf("CHUNK for ended stream: %s", streamID), nil)
					if err := writer.WriteFrame(errFrame); err != nil {
						slog.Error(fmt.Sprintf("Failed to write error: %v", err))
					}
					continue
				}

				// A broken stream forwards nothing more: its error has been
				// delivered and the request goes on without it (L12).
				if foundStream.broken {
					pendingIncomingMu.Unlock()
					continue
				}

				// Credit-violation check (L12): a chunk arriving with nothing
				// left of its window is a CREDIT_VIOLATION: that stream is
				// broken and delivers the error to whoever reads it; the
				// request goes on. The handler reads raw frames, so the error
				// reaches it as an ERR scoped to the stream (StreamErr); the
				// request, its other streams and its pendingIncoming entry
				// stay, and no ERR is written to the host.
				if !foundStream.window.Arrive() {
					foundStream.broken = true
					total := pr.dropCounters.Record(DropReasonCreditViolation, frame.FrameType)
					slog.Warn(fmt.Sprintf("CREDIT_VIOLATION on stream %s (credit_violation_total=%d)", streamID, total))
					pendingReq.frames.Send(*NewStreamErr(
						frame.Id,
						streamID,
						"CREDIT_VIOLATION",
						fmt.Sprintf("chunk received beyond the granted window on stream %s (L12)", streamID),
					))
					pendingIncomingMu.Unlock()
					continue
				}

				// ✅ Valid chunk for active stream — forward live (protocol
				// v4, L16). Sequence-mode streams reassemble RFC 8742
				// fragments into item-granular synthetic CHUNK frames (see
				// seqReassembly / TEST1300); other streams forward the frame
				// unchanged.
				if frame.Payload != nil {
					if foundStream.seq != nil {
						completedItem := false
						feedErr := foundStream.seq.feed(frame.Payload, frame.Meta, func(itemBytes []byte, itemMeta map[string]interface{}) {
							completedItem = true
							checksum := ComputeChecksum(itemBytes)
							itemFrame := NewChunk(frame.Id, streamID, 0, itemBytes, 0, checksum)
							itemFrame.Meta = itemMeta
							pendingReq.frames.Send(*itemFrame)
						})
						if feedErr == nil && !completedItem {
							// A fragment that completes no item is credited back
							// at once: the handler takes items, so it never takes
							// this frame (Rust's InputGrantEmitter::continued).
							if n := foundStream.window.Continued(); n > 0 {
								grantFrame := NewCredit(frame.Id, &streamID, n, CreditDirectionRequest)
								grantFrame.RoutingId = pendingReq.routingId
								if err := writer.WriteFrame(grantFrame); err != nil {
									slog.Error(fmt.Sprintf("Failed to write CREDIT grant: %v", err))
								}
							}
						}
						if feedErr != nil {
							// Hard decode error (not valid CBOR at all, as
							// opposed to a mere fragment-boundary prefix) —
							// abort the whole request rather than deliver a
							// broken item.
							abortRequest(frame.Id, pendingReq.routingId, pendingReq, "DECODE_ERROR", feedErr.Error())
							pendingIncomingMu.Unlock()
							continue
						}
					} else {
						pendingReq.frames.Send(*frame)
					}
				}

				pendingIncomingMu.Unlock()
				continue // Wait for more chunks or STREAM_END
			}
			pendingIncomingMu.Unlock()

			// Not an incoming request chunk - must be a peer response chunk
			// Forward bare Frame object to handler - no wrapping, no decoding
			idKey := frame.Id.ToString()
			if pending, ok := pendingPeerRequests.Load(idKey); ok {
				pendingReq := pending.(*pendingPeerRequest)
				pendingReq.frames.Send(*frame)
			}

		case FrameTypeEnd:
			// Protocol v2: END frame marks the end of all streams for this
			// request. The handler was already dispatched (or queued) live
			// at REQ time (protocol v4, L16) — forward END into its frame
			// channel and close it so a drain-style handler (`for range
			// frames`) terminates.
			pendingIncomingMu.Lock()
			pendingReq, exists := pendingIncoming[frame.Id.ToString()]
			if exists {
				pendingReq.ended = true
				delete(pendingIncoming, frame.Id.ToString())
				pendingReq.frames.Send(*frame)
				pendingReq.frames.Close()
			}
			pendingIncomingMu.Unlock()

			if exists {
				continue
			}

			// Not an incoming request end - must be a peer response end.
			// The END itself is delivered before the channel closes: a
			// channel that closes without one is a response cut short.
			idKey := frame.Id.ToString()
			if pending, ok := pendingPeerRequests.LoadAndDelete(idKey); ok {
				pendingReq := pending.(*pendingPeerRequest)
				pendingReq.frames.Send(*frame)
				pendingReq.frames.Close()
			}
			// Release any credit waiters still parked on this peer request's
			// arg-stream gates (protocol v4, L13) — a peer call that ended
			// must not leave a credit-blocked arg sender hanging.
			creditRouter.CloseRequest(frame.Id, "END")

		// RES frame REMOVED - old protocol no longer supported
		// Peer invoke responses now use stream multiplexing (handled by END case above)

		case FrameTypeCancel:
			// The attribution rides in meta like an ERR's; a Cancel with
			// none is still a cancel (unattributed). (12.2 §Cancel; matches
			// the Rust runtime's Cancel arm)
			targetRid := frame.Id
			key := targetRid.ToString()
			reason, _ := frame.CancelReason()

			// Case 1: queued on its singleton pool — take it out of line (it
			// holds no pool slots) and answer with the cancel's ERR.
			pr.pools.mu.Lock()
			queued := pr.pools.pools.removeQueued(targetRid)
			pr.pools.mu.Unlock()
			if queued != nil {
				pendingIncomingMu.Lock()
				delete(pendingIncoming, key)
				pendingIncomingMu.Unlock()
				queued.frames.Discard()
				errFrame := NewErr(targetRid, reason.TerminalCode(), reason.TerminalClass(), reason.TerminalMessage()+" (while queued)", nil)
				errFrame.RoutingId = queued.routingId
				if err := writer.WriteFrame(errFrame); err != nil {
					slog.Error(fmt.Sprintf("Failed to write cancel ERR: %v", err))
				}
				continue
			}

			// Case 2: its handler is running — a cooperative cancel. The
			// handler may already have ended the request and not yet
			// returned: then a cancel's ERR would be a second terminal, and
			// the cancel adds nothing. Otherwise the cancel ends it: its
			// input closes (a reader of it gets ErrAbandoned), its credit
			// waiters and peer calls are released, and its ERR is sent when
			// the handler returns.
			runningMu.Lock()
			target, isRunning := running[key]
			claimed := isRunning && target.terminal.forCancel()
			if claimed {
				target.cancelled = &reason
			}
			runningMu.Unlock()
			if !isRunning {
				// Case 3: unknown — already ended, or never seen.
				slog.Debug(fmt.Sprintf("Cancel for unknown req_id=%s — ignoring", key))
				continue
			}
			if !claimed {
				slog.Debug(fmt.Sprintf("Cancel for req_id=%s whose handler already ended it — nothing to send", key))
				continue
			}
			pendingIncomingMu.Lock()
			if pendingReq, open := pendingIncoming[key]; open {
				delete(pendingIncoming, key)
				pendingReq.frames.Close()
			}
			pendingIncomingMu.Unlock()
			// A cancelled producer must not hang on credit (L13, L17).
			creditRouter.CloseRequest(targetRid, reason.TerminalCode())
			// Its peer calls end under the SAME reason — a peer of a
			// cancelled request is collateral of the same failure. Their
			// response channels close without an END, so a reader of one
			// gets ErrAbandoned.
			pendingPeerRequests.Range(func(peerKey, value any) bool {
				peer := value.(*pendingPeerRequest)
				if peer.origin != key {
					return true
				}
				if _, still := pendingPeerRequests.LoadAndDelete(peerKey); !still {
					return true
				}
				if err := writer.WriteFrame(NewCancelFrame(peer.rid, reason)); err != nil {
					slog.Error(fmt.Sprintf("Failed to write peer Cancel: %v", err))
				}
				peer.frames.Close()
				return true
			})
			slog.Info(fmt.Sprintf("Cancelled in-flight request (cooperative): req_id=%s", key))

		case FrameTypeErr:
			// Error frame from host - could be response to peer request
			// Forward bare ERR frame to handler - handler extracts error details
			idKey := frame.Id.ToString()
			if pending, ok := pendingPeerRequests.LoadAndDelete(idKey); ok {
				pendingReq := pending.(*pendingPeerRequest)
				pendingReq.frames.Send(*frame)
				pendingReq.frames.Close()
			}
			// Release any credit waiters still parked on this peer request's
			// arg-stream gates (protocol v4, L13) — an errored peer call must
			// not leave a credit-blocked arg sender hanging.
			creditRouter.CloseRequest(frame.Id, "ERR")

		case FrameTypeLog:
			// Route LOG frames to peer response channels.
			// During peer calls, the peer sends LOG frames (progress, status)
			// that the handler needs to receive in real-time for activity
			// timeout prevention and progress forwarding.
			idKey := frame.Id.ToString()
			if pending, ok := pendingPeerRequests.Load(idKey); ok {
				pendingReq := pending.(*pendingPeerRequest)
				pendingReq.frames.Send(*frame)
			}

		case FrameTypeStreamStart:
			// Protocol v2: A new stream is starting for a request
			if frame.StreamId == nil {
				errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, "STREAM_START missing stream_id", nil)
				if err := writer.WriteFrame(errFrame); err != nil {
					slog.Error(fmt.Sprintf("Failed to write error: %v", err))
				}
				continue
			}

			if frame.MediaUrn == nil {
				errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, "STREAM_START missing media_urn", nil)
				if err := writer.WriteFrame(errFrame); err != nil {
					slog.Error(fmt.Sprintf("Failed to write error: %v", err))
				}
				continue
			}

			streamID := *frame.StreamId
			mediaUrn := *frame.MediaUrn

			slog.Debug(fmt.Sprintf("STREAM_START: req_id=%s stream_id=%s media_urn=%s", frame.Id.ToString(), streamID, mediaUrn))

			// STRICT: Add stream with validation
			pendingIncomingMu.Lock()
			if pendingReq, exists := pendingIncoming[frame.Id.ToString()]; exists {
				// FAIL HARD: Request already ended
				if pendingReq.ended {
					delete(pendingIncoming, frame.Id.ToString())
					// The refused request's input ends here: its handler sees its
					// frames stop before END and returns, instead of waiting for
					// input that will never come.
					pendingReq.frames.Close()
					pendingIncomingMu.Unlock()
					errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, "STREAM_START after request END", nil)
					if err := writer.WriteFrame(errFrame); err != nil {
						slog.Error(fmt.Sprintf("Failed to write error: %v", err))
					}
					continue
				}

				// FAIL HARD: a request stream is an argument, identified by
				// its media URN alone. One that names an output is a
				// response stream where an argument belongs.
				if frame.Output != nil {
					delete(pendingIncoming, frame.Id.ToString())
					// The refused request's input ends here: its handler sees its
					// frames stop before END and returns, instead of waiting for
					// input that will never come.
					pendingReq.frames.Close()
					pendingIncomingMu.Unlock()
					errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal,
						fmt.Sprintf("request stream '%s' names an output ('%s'): a request stream is an argument", streamID, *frame.Output), nil)
					if err := writer.WriteFrame(errFrame); err != nil {
						slog.Error(fmt.Sprintf("Failed to write error: %v", err))
					}
					continue
				}

				// FAIL HARD: Duplicate stream_id
				if _, dup := pendingReq.streams[streamID]; dup {
					delete(pendingIncoming, frame.Id.ToString())
					// The refused request's input ends here: its handler sees its
					// frames stop before END and returns, instead of waiting for
					// input that will never come.
					pendingReq.frames.Close()
					pendingIncomingMu.Unlock()
					errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, fmt.Sprintf("Duplicate stream_id: %s", streamID), nil)
					if err := writer.WriteFrame(errFrame); err != nil {
						slog.Error(fmt.Sprintf("Failed to write error: %v", err))
					}
					continue
				}

				// ✅ Add new stream. window starts at the negotiated
				// initial_credit (protocol v4, L10/L12). A sequence-mode
				// stream (is_sequence=true) gets reassembly state so its
				// CHUNK fragments deliver item-granular to the handler (see
				// seqReassembly / TEST1300).
				var seq *seqReassembly
				if frame.IsSequence != nil && *frame.IsSequence {
					seq = &seqReassembly{}
				}
				pendingReq.streams[streamID] = &incomingStream{
					mediaUrn: mediaUrn,
					complete: false,
					seq:      seq,
					window:   NewCreditWindow(uint64(negotiatedLimits.InitialCredit)),
				}
				// Forward the REAL STREAM_START frame live — it carries
				// whatever meta/is_sequence/unbounded the sender declared,
				// unlike this mirror's former buffer-then-dispatch replay
				// which reconstructed a bare STREAM_START and lost them.
				pendingReq.frames.Send(*frame)
				pendingIncomingMu.Unlock()
				slog.Debug(fmt.Sprintf("Incoming stream started: %s", streamID))
				continue
			}
			pendingIncomingMu.Unlock()

			// Not an incoming request — check if it's a peer response stream
			idKey := frame.Id.ToString()
			if pending, ok := pendingPeerRequests.Load(idKey); ok {
				pendingReq := pending.(*pendingPeerRequest)
				pendingReq.streams[streamID] = mediaUrn
				// Forward bare STREAM_START frame to handler
				pendingReq.frames.Send(*frame)
			} else {
				slog.Warn(fmt.Sprintf("STREAM_START for unknown request_id: %s", frame.Id.ToString()))
			}

		case FrameTypeStreamEnd:
			// Protocol v2: A stream has ended for a request
			if frame.StreamId == nil {
				errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, "STREAM_END missing stream_id", nil)
				if err := writer.WriteFrame(errFrame); err != nil {
					slog.Error(fmt.Sprintf("Failed to write error: %v", err))
				}
				continue
			}

			streamID := *frame.StreamId
			slog.Debug(fmt.Sprintf("STREAM_END: stream_id=%s", streamID))

			// STRICT: Mark stream as complete with validation
			pendingIncomingMu.Lock()
			if pendingReq, exists := pendingIncoming[frame.Id.ToString()]; exists {
				foundStream := pendingReq.streams[streamID]

				if foundStream == nil {
					// FAIL HARD: STREAM_END for unknown stream
					delete(pendingIncoming, frame.Id.ToString())
					// The refused request's input ends here: its handler sees its
					// frames stop before END and returns, instead of waiting for
					// input that will never come.
					pendingReq.frames.Close()
					pendingIncomingMu.Unlock()
					errFrame := NewErr(frame.Id, "PROTOCOL_ERROR", AttributionClassInternal, fmt.Sprintf("STREAM_END for unknown stream_id: %s", streamID), nil)
					if err := writer.WriteFrame(errFrame); err != nil {
						slog.Error(fmt.Sprintf("Failed to write error: %v", err))
					}
					continue
				}

				foundStream.complete = true
				slog.Debug(fmt.Sprintf("Incoming stream marked complete: %s", streamID))

				// A broken stream ended with its error; its STREAM_END is
				// not forwarded (L12).
				if foundStream.broken {
					pendingIncomingMu.Unlock()
					continue
				}

				// A sequence stream ending mid-item is a truncation — surface
				// it as a hard decode error, never silently drop the partial
				// item (protocol v4; see seqReassembly.atEnd / TEST1301).
				// Live dispatch means the handler may already be running, so
				// this aborts the whole request rather than merely refusing
				// to build it.
				if foundStream.seq != nil {
					if err := foundStream.seq.atEnd(); err != nil {
						abortRequest(frame.Id, pendingReq.routingId, pendingReq, "DECODE_ERROR", err.Error())
						pendingIncomingMu.Unlock()
						continue
					}
				}

				// Forward the real STREAM_END frame live.
				pendingReq.frames.Send(*frame)
				pendingIncomingMu.Unlock()
				continue
			}
			pendingIncomingMu.Unlock()

			// Not an incoming request stream — check if it's a peer response stream end
			idKey := frame.Id.ToString()
			if pending, ok := pendingPeerRequests.Load(idKey); ok {
				pendingReq := pending.(*pendingPeerRequest)
				// Forward bare STREAM_END frame to handler
				pendingReq.frames.Send(*frame)
			} else {
				slog.Warn(fmt.Sprintf("STREAM_END for unknown request_id: %s", frame.Id.ToString()))
			}

		case FrameTypeCredit:
			// Flow-control grant for one of OUR outgoing streams (response or
			// peer-argument, protocol v4 L9/L14). Routes to the matching
			// CreditGate; an unmatched grant (request already finished, or
			// the stream is not credit-registered) is a correct no-op, since
			// grants only ever unblock a credit-waiting sender.
			creditRouter.Grant(frame)

		case FrameTypeRelayNotify, FrameTypeRelayState:
			// Relay-level frames must never reach a cartridge runtime.
			// If they do, it's a bug in the relay layer — fail hard.
			return fmt.Errorf("relay frame %v must not reach cartridge runtime", frame.FrameType)

		case FrameTypePolicy:
			// The host's new policy (12.2 §Policy): every handler's Network()
			// reads it at its next check, running ones too.
			policy, _, err := frame.HostPolicy()
			if err != nil {
				return fmt.Errorf("policy frame: %w", err)
			}
			pr.policy.Set(policy)
		}
	}
	// The host's frames have ended: every request whose input is still open,
	// and every peer call still waiting on its response, is cut short. Its
	// frames stop before their END, so its reader sees the input end
	// unfinished and returns, rather than waiting for frames that will never
	// come (as the Rust runtime drops each request's channel).
	pendingIncomingMu.Lock()
	for key, incoming := range pendingIncoming {
		incoming.frames.Close()
		delete(pendingIncoming, key)
	}
	pendingIncomingMu.Unlock()
	pendingPeerRequests.Range(func(key, value interface{}) bool {
		pendingPeerRequests.Delete(key)
		value.(*pendingPeerRequest).frames.Close()
		return true
	})

	if err := feed.Err(); err != nil {
		return err
	}

	// The host has closed stdin, or its process has ended (docs 13.1, "When
	// the host goes"): every running handler is cancelled as a Cancel does,
	// writing no frame — its input ended above, its peer calls went
	// unanswered, and a writer waiting for credit is released here. One
	// that does not return within the grace is not waited for.
	creditRouter.CloseAll("CANCELLED")
	returned := make(chan struct{})
	go func() {
		activeHandlers.Wait()
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(HostGoneGrace):
	}

	return nil
}

// runCLIMode runs in CLI mode - parse arguments and invoke handler
func (pr *CartridgeRuntime) runCLIMode(args []string) error {
	// No host: the person running the command decides for themselves
	// (12.2 §Policy), so a cartridge run from a command line is under `full`.
	pr.policy.Set(HostPolicy{Network: NetworkPolicyFull})

	// Handle --help at top level
	if len(args) == 2 && (args[1] == "--help" || args[1] == "-h") {
		pr.printHelp()
		return nil
	}

	subcommand := args[1]

	// Handle manifest subcommand (always provided by runtime)
	if subcommand == "manifest" {
		prettyJSON, err := json.MarshalIndent(pr.manifest, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to marshal manifest: %w", err)
		}
		fmt.Println(string(prettyJSON))
		return nil
	}

	// Handle subcommand --help
	if len(args) == 3 && (args[2] == "--help" || args[2] == "-h") {
		if cap := pr.findCapByAlias(subcommand); cap != nil {
			pr.printCapHelp(cap)
			return nil
		}
	}

	// Find cap by command name
	cap := pr.findCapByAlias(subcommand)
	if cap == nil {
		return fmt.Errorf("unknown subcommand '%s'. Run with --help to see available commands", subcommand)
	}

	// Find handler
	handler, err := pr.FindHandler(cap.UrnString())
	if err != nil {
		return fmt.Errorf("cap '%s' does not parse: %w", cap.UrnString(), err)
	}
	if handler == nil {
		return fmt.Errorf("no handler registered for cap '%s'", cap.UrnString())
	}

	// Build raw CBOR arguments payload (file-path values still raw strings).
	rawPayload, err := pr.buildPayloadFromCLI(cap, args[2:])
	if err != nil {
		return fmt.Errorf("failed to build payload: %w", err)
	}

	// CLI-mode foreach iteration. If any file-path arg with is_sequence=false
	// resolved to multiple files, this returns one per-iteration payload per
	// resolved file. Otherwise it returns the single original payload.
	iterations, err := buildCliForeachIterations(rawPayload, cap)
	if err != nil {
		return err
	}
	for _, perIter := range iterations {
		payload, err := extractEffectivePayload(perIter, "application/cbor", cap, true)
		if err != nil {
			return err
		}
		if err := pr.dispatchCliPayload(cap, handler, payload); err != nil {
			return err
		}
	}
	return nil
}

// dispatchCliPayload delivers one CLI-mode invocation: takes the (already
// file-path-resolved) CBOR arguments payload, builds simulated input frames,
// and runs the handler to completion.
//
// Mirrors capdag/src/bifaci/cartridge_runtime.rs::dispatch_cli_payload.
func (pr *CartridgeRuntime) dispatchCliPayload(capDef *cap.Cap, handler HandlerFunc, payload []byte) error {
	framesChan := make(chan Frame, 32)
	requestID := NewMessageIdDefault()

	go func() {
		defer close(framesChan)

		var arguments []interface{}
		if len(payload) > 0 {
			if err := cborlib.Unmarshal(payload, &arguments); err != nil {
				slog.Error(fmt.Sprintf("Failed to decode CBOR arguments: %v", err))
				return
			}
		}

		for i, arg := range arguments {
			argMap, ok := arg.(map[interface{}]interface{})
			if !ok {
				continue
			}

			var mediaUrn string
			var value interface{}
			for k, v := range argMap {
				key, ok := k.(string)
				if !ok {
					continue
				}
				if key == "media_urn" {
					if s, ok := v.(string); ok {
						mediaUrn = s
					}
				} else if key == "value" {
					value = v
				}
			}
			if mediaUrn == "" || value == nil {
				continue
			}

			streamID := fmt.Sprintf("arg-%d", i)

			startFrame := NewStreamStart(requestID, streamID, mediaUrn, nil)
			framesChan <- *startFrame

			cborValue, err := cborlib.Marshal(value)
			if err != nil {
				slog.Error(fmt.Sprintf("Failed to encode argument value: %v", err))
				continue
			}
			checksum := ComputeChecksum(cborValue)
			chunkFrame := NewChunk(requestID, streamID, 0, cborValue, 0, checksum)
			framesChan <- *chunkFrame

			endStreamFrame := NewStreamEnd(requestID, streamID, 1)
			framesChan <- *endStreamFrame
		}

		endFrame := NewEnd(requestID, nil)
		framesChan <- *endFrame
	}()

	// The same outputs as the wire path (runLiveHandler): the command line is
	// a debugging surface for the same contract. It has one standard output,
	// and that carries the cap's main output; another output is a stream the
	// handler may write to, and its data is not printed.
	outputs, err := responseOutputsForCap(capDef.UrnString(), capDef, implementationName(pr.manifest), func(label string, output *string, rule labelRule) outputStream {
		return &cliStreamEmitter{unprinted: output != nil, defaultLabel: label, labelRule: rule}
	})
	if err != nil {
		return err
	}
	for _, output := range outputs.all() {
		output.stream.(*cliStreamEmitter).outputs = outputs
	}
	emitter := outputs.main.stream
	peer := &noPeerInvoker{}

	if err := handler(framesChan, emitter, peer); err != nil {
		// CLI mode still owes the caller the real failure identity
		// (docs/failure-taxonomy.md): the declared code/attribution when the error
		// chain is classified, HANDLER_ERROR/internal otherwise.
		code, class, message, argUrn, hint := classifyHandlerError(err)
		errorFields := map[string]string{
			"error":             message,
			"code":              code,
			"attribution_class": class.String(),
		}
		if argUrn != nil {
			errorFields["arg_urn"] = *argUrn
		}
		if hint != nil {
			errorFields["hint"] = *hint
		}
		errorJSON, _ := json.Marshal(errorFields)
		fmt.Fprintln(os.Stderr, string(errorJSON))
		return err
	}
	return nil
}

// findCapByAlias finds a cap by one of its aliases (the CLI subcommand).
// Aliases are globally unique, so at most one cap matches.
func (pr *CartridgeRuntime) findCapByAlias(alias string) *cap.Cap {
	for i := range pr.manifest.CapGroups {
		for j := range pr.manifest.CapGroups[i].Caps {
			if pr.manifest.CapGroups[i].Caps[j].HasAlias(alias) {
				return &pr.manifest.CapGroups[i].Caps[j]
			}
		}
	}
	return nil
}

// printHelp prints help message showing all available subcommands
func (pr *CartridgeRuntime) printHelp() {
	fmt.Fprintf(os.Stderr, "%s v%s\n", pr.manifest.Name, pr.manifest.Version)
	fmt.Fprintf(os.Stderr, "%s\n\n", pr.manifest.Description)
	fmt.Fprintf(os.Stderr, "USAGE:\n")
	fmt.Fprintf(os.Stderr, "    %s <COMMAND> [OPTIONS]\n\n", pr.manifest.Name)
	fmt.Fprintf(os.Stderr, "COMMANDS:\n")
	fmt.Fprintf(os.Stderr, "    manifest    Output the cartridge manifest as JSON\n")

	for _, cap := range pr.manifest.AllCaps() {
		desc := cap.Title
		if cap.CapDescription != nil {
			desc = *cap.CapDescription
		}
		fmt.Fprintf(os.Stderr, "    %-12s %s\n", cap.PrimaryAlias(), desc)
	}

	fmt.Fprintf(os.Stderr, "\nRun '%s <COMMAND> --help' for more information on a command.\n", pr.manifest.Name)
}

// printCapHelp prints help for a specific cap
func (pr *CartridgeRuntime) printCapHelp(capDef *cap.Cap) {
	fmt.Fprintf(os.Stderr, "%s\n", capDef.Title)
	if capDef.CapDescription != nil {
		fmt.Fprintf(os.Stderr, "%s\n", *capDef.CapDescription)
	}
	fmt.Fprintf(os.Stderr, "\nUSAGE:\n")
	fmt.Fprintf(os.Stderr, "    cartridge %s [OPTIONS]\n\n", capDef.PrimaryAlias())
}

// extractEffectivePayload extracts the effective payload from a REQ frame.
//
// Mirrors capdag/src/bifaci/cartridge_runtime.rs::extract_effective_payload.
//
// When content_type is "application/cbor", decodes the CBOR arguments,
// performs file-path auto-conversion (reading file bytes and relabeling
// the arg's media_urn to the stdin source's target URN), validates that
// at least one argument matches the cap's declared in= spec (unless the
// cap takes media:void), and returns the re-serialized CBOR array.
func extractEffectivePayload(payload []byte, contentType string, capDef *cap.Cap, isCliMode bool) ([]byte, error) {
	// Not CBOR arguments - return raw payload
	if contentType != "application/cbor" {
		return payload, nil
	}

	// Parse cap URN to get expected input media URN
	capUrnParsed, err := urn.NewCapUrnFromString(capDef.UrnString())
	if err != nil {
		return nil, fmt.Errorf("Invalid cap URN: %w", err)
	}
	expectedInSpec := capUrnParsed.InSpec()
	var expectedMediaUrn *urn.MediaUrn
	if parsed, parseErr := urn.NewMediaUrnFromString(expectedInSpec); parseErr == nil {
		expectedMediaUrn = parsed
	}

	// Build an arg-definition lookup: parsed MediaUrn → (stdin target URN,
	// is_sequence flag). File-path conversion consults this to decide whether
	// to emit a single file's bytes or a sequence of files, and what URN to
	// relabel the stream with so downstream handlers see the target media
	// type rather than the raw `media:file-path` input.
	type argDefInfo struct {
		stdinTarget *string
		isSequence  bool
	}
	type argDefEntry struct {
		urn  *urn.MediaUrn
		info argDefInfo
	}
	var argDefs []argDefEntry
	for _, a := range capDef.GetArgs() {
		parsed, perr := urn.NewMediaUrnFromString(a.MediaUrn)
		if perr != nil {
			continue
		}
		var stdinTarget *string
		for i := range a.Sources {
			if a.Sources[i].Stdin != nil {
				s := *a.Sources[i].Stdin
				stdinTarget = &s
				break
			}
		}
		argDefs = append(argDefs, argDefEntry{
			urn: parsed,
			info: argDefInfo{
				stdinTarget: stdinTarget,
				isSequence:  a.IsSequence,
			},
		})
	}

	// Parse the CBOR payload as an array of argument maps
	var arguments []interface{}
	if err := cborlib.Unmarshal(payload, &arguments); err != nil {
		return nil, fmt.Errorf("Failed to parse CBOR arguments: %w", err)
	}

	// File-path auto-conversion.
	//
	// When an arg's media URN is a specialization of `media:file-path`, the
	// incoming value is treated as one or more filesystem paths (literal or
	// glob) that the runtime reads and turns into file-bytes.
	//
	// Cardinality is driven exclusively by the arg definition's `is_sequence`
	// flag — URN tags carry semantic shape only.
	//
	// - is_sequence = true  → emit a CBOR Array of file bytes.
	// - is_sequence = false → expand to exactly one file and emit a single
	//   CBOR Bytes. More than one resolved file is a configuration error
	//   at this layer — CLI-mode dispatch is responsible for iterating the
	//   handler when it detects a glob-to-many against a scalar arg.
	filePathBase, err := urn.NewMediaUrnFromString("media:file-path")
	if err != nil {
		return nil, fmt.Errorf("Invalid file-path base pattern: %w", err)
	}

	for argIdx, arg := range arguments {
		argMap, ok := arg.(map[interface{}]interface{})
		if !ok {
			continue
		}
		var urnStr string
		var value interface{}
		hasUrn := false
		hasValue := false
		for k, v := range argMap {
			key, ok := k.(string)
			if !ok {
				continue
			}
			switch key {
			case "media_urn":
				if s, ok := v.(string); ok {
					urnStr = s
					hasUrn = true
				}
			case "value":
				value = v
				hasValue = true
			}
		}
		if !hasUrn || !hasValue {
			continue
		}

		argUrn, parseErr := urn.NewMediaUrnFromString(urnStr)
		if parseErr != nil {
			return nil, fmt.Errorf("Invalid argument media URN '%s': %w", urnStr, parseErr)
		}

		if !argUrn.Satisfies(filePathBase) {
			continue
		}

		// Look up the cap's arg definition by URN equivalence (NOT string
		// compare) — the arg we received may carry the same tags in a
		// different textual order.
		var matchedInfo *argDefInfo
		for i := range argDefs {
			if argDefs[i].urn.IsEquivalent(argUrn) {
				matchedInfo = &argDefs[i].info
				break
			}
		}
		if matchedInfo == nil {
			// File-path arg with no matching definition: leave it alone.
			continue
		}

		// Args without a stdin source pass the path bytes through verbatim
		// — the handler reads them itself (rare but legal).
		if matchedInfo.stdinTarget == nil {
			continue
		}
		stdinTarget := *matchedInfo.stdinTarget

		paths, err := expandFilePathValue(value, urnStr, isCliMode)
		if err != nil {
			return nil, err
		}

		if !matchedInfo.isSequence {
			if len(paths) != 1 {
				return nil, fmt.Errorf(
					"File-path arg '%s' declared is_sequence=false resolved to %d files; "+
						"expected exactly 1. CLI-mode dispatch should have iterated the "+
						"handler across the expanded files before calling the runtime.",
					urnStr, len(paths))
			}
			fileBytes, err := os.ReadFile(paths[0])
			if err != nil {
				return nil, fmt.Errorf("Failed to read file '%s': %w", paths[0], err)
			}
			replaceArgValue(argMap, fileBytes, stdinTarget)
		} else {
			items := make([]interface{}, 0, len(paths))
			for _, p := range paths {
				fileBytes, err := os.ReadFile(p)
				if err != nil {
					return nil, fmt.Errorf("Failed to read file '%s': %w", p, err)
				}
				items = append(items, fileBytes)
			}
			replaceArgValue(argMap, items, stdinTarget)
		}

		_ = argIdx
	}

	// Validate: at least ONE argument must match the cap's declared in=spec,
	// unless the cap takes no input (in=media:void). After file-path
	// auto-conversion, an arg's media_urn may have been relabeled to the
	// arg-def's stdin-source target rather than the original
	// `media:file-path;...`, so we also accept any stdin-source target URN
	// as a valid match.
	voidUrn, err := urn.NewMediaUrnFromString("media:void")
	if err != nil {
		return nil, fmt.Errorf("Invalid void URN literal: %w", err)
	}
	isVoidInput := expectedMediaUrn != nil && expectedMediaUrn.IsEquivalent(voidUrn)

	if !isVoidInput {
		// Collect all valid target URNs: in_spec + every arg-def's stdin
		// source target.
		var validTargets []*urn.MediaUrn
		if expectedMediaUrn != nil {
			validTargets = append(validTargets, expectedMediaUrn)
		}
		for _, ad := range argDefs {
			if ad.info.stdinTarget != nil {
				if t, perr := urn.NewMediaUrnFromString(*ad.info.stdinTarget); perr == nil {
					validTargets = append(validTargets, t)
				}
			}
		}

		foundMatchingArg := false
		for _, arg := range arguments {
			argMap, ok := arg.(map[interface{}]interface{})
			if !ok {
				continue
			}
			for k, v := range argMap {
				key, ok := k.(string)
				if !ok || key != "media_urn" {
					continue
				}
				urnStr, ok := v.(string)
				if !ok {
					continue
				}
				argUrn, perr := urn.NewMediaUrnFromString(urnStr)
				if perr != nil {
					continue
				}
				for _, target := range validTargets {
					// Use is_comparable for discovery: are they on the same chain?
					if argUrn.IsComparable(target) {
						foundMatchingArg = true
						break
					}
				}
				if foundMatchingArg {
					break
				}
			}
			if foundMatchingArg {
				break
			}
		}

		if !foundMatchingArg {
			return nil, fmt.Errorf(
				"No argument found matching expected input media type '%s' in CBOR arguments",
				expectedInSpec)
		}
	}

	// After file-path conversion and validation, return the full CBOR array.
	// Handler will parse it and extract arguments by matching against in_spec.
	serialized, err := cborlib.Marshal(arguments)
	if err != nil {
		return nil, fmt.Errorf("Failed to serialize modified CBOR: %w", err)
	}
	return serialized, nil
}

// replaceArgValue replaces an argument map's "value" and "media_urn" entries
// in place. Used by extractEffectivePayload after reading file bytes so the
// downstream handler sees the post-conversion URN, not the original
// `media:file-path`. Mirrors Rust replace_arg_value.
func replaceArgValue(argMap map[interface{}]interface{}, newValue interface{}, newUrn string) {
	argMap["value"] = newValue
	argMap["media_urn"] = newUrn
}

// expandFilePathValue expands a file-path arg value into a concrete list of
// filesystem paths.
//
// Mirrors capdag/src/bifaci/cartridge_runtime.rs::expand_file_path_value.
//
// The incoming value may be:
//   - bytes/string containing a single path or a single glob pattern
//   - array of bytes/strings, each a path or a glob (CBOR mode only)
//
// Globs (detected via `*`, `?`, or `[`) are expanded and the results filtered
// to regular files. Literal paths must exist and point at a regular file.
// Returns at least one path on success; empty matches fail hard so the caller
// never has to guard against a silently-empty list.
func expandFilePathValue(value interface{}, urnStr string, isCliMode bool) ([]string, error) {
	var rawPaths []string
	switch v := value.(type) {
	case []byte:
		rawPaths = []string{string(v)}
	case string:
		rawPaths = []string{v}
	case []interface{}:
		if isCliMode {
			return nil, fmt.Errorf(
				"File-path arg '%s' received a CBOR Array value in CLI mode; CLI "+
					"dispatch must expand globs before calling into the runtime",
				urnStr)
		}
		rawPaths = make([]string, 0, len(v))
		for _, item := range v {
			switch s := item.(type) {
			case string:
				rawPaths = append(rawPaths, s)
			case []byte:
				rawPaths = append(rawPaths, string(s))
			default:
				return nil, fmt.Errorf(
					"File-path arg '%s' array contained an unsupported CBOR item: %T",
					urnStr, item)
			}
		}
	default:
		return nil, fmt.Errorf(
			"File-path arg '%s' value must be Bytes, Text, or (CBOR mode) Array — got %T",
			urnStr, value)
	}

	var resolved []string
	for _, raw := range rawPaths {
		isGlob := containsAny(raw, "*?[")
		if isGlob {
			matches, err := filepath.Glob(raw)
			if err != nil {
				return nil, fmt.Errorf("Invalid glob pattern '%s': %w", raw, err)
			}
			before := len(resolved)
			for _, p := range matches {
				info, err := os.Stat(p)
				if err != nil {
					continue
				}
				if info.Mode().IsRegular() {
					resolved = append(resolved, p)
				}
			}
			if len(resolved) == before {
				return nil, fmt.Errorf("No files matched glob pattern '%s'", raw)
			}
		} else {
			info, err := os.Stat(raw)
			if err != nil {
				if os.IsNotExist(err) {
					return nil, fmt.Errorf("File not found: '%s'", raw)
				}
				return nil, fmt.Errorf("Failed to stat '%s': %w", raw, err)
			}
			if !info.Mode().IsRegular() {
				return nil, fmt.Errorf("Path is not a regular file: '%s'", raw)
			}
			resolved = append(resolved, raw)
		}
	}

	return resolved, nil
}

// buildCliForeachIterations computes the per-iteration CBOR argument payloads
// for a CLI invocation.
//
// Mirrors capdag/src/bifaci/cartridge_runtime.rs::build_cli_foreach_iterations.
//
// The input is the raw payload produced by buildPayloadFromCLI — a CBOR array
// of {media_urn, value} maps where file-path values are still raw path or glob
// strings.
//
// Rules:
//   - An arg whose media URN specializes `media:file-path` is iterable iff its
//     arg-definition declares is_sequence = false AND its raw value expands to
//     more than one concrete file.
//   - Zero iterable args → return the payload unchanged (single iteration).
//   - One iterable arg → return one payload per expanded file, each with the
//     iterable arg's value replaced by that single path as a string value.
//     extractEffectivePayload then reads the single file and emits bytes.
//   - Two or more iterable args → hard error: the ForEach axis is ambiguous
//     and there is no user-specified policy for a cartesian product.
func buildCliForeachIterations(rawPayload []byte, capDef *cap.Cap) ([][]byte, error) {
	filePathBase, err := urn.NewMediaUrnFromString("media:file-path")
	if err != nil {
		return nil, fmt.Errorf("Invalid file-path base pattern: %w", err)
	}

	var arguments []interface{}
	if err := cborlib.Unmarshal(rawPayload, &arguments); err != nil {
		return nil, fmt.Errorf("Failed to parse CBOR arguments: %w", err)
	}

	type argDefEntry struct {
		urn        *urn.MediaUrn
		isSequence bool
	}
	var argDefs []argDefEntry
	for _, a := range capDef.GetArgs() {
		parsed, perr := urn.NewMediaUrnFromString(a.MediaUrn)
		if perr != nil {
			continue
		}
		argDefs = append(argDefs, argDefEntry{urn: parsed, isSequence: a.IsSequence})
	}

	type iterableEntry struct {
		idx   int
		paths []string
	}
	var iterable *iterableEntry

	for idx, arg := range arguments {
		argMap, ok := arg.(map[interface{}]interface{})
		if !ok {
			continue
		}
		var urnStr string
		var value interface{}
		hasUrn, hasValue := false, false
		for k, v := range argMap {
			key, ok := k.(string)
			if !ok {
				continue
			}
			switch key {
			case "media_urn":
				if s, ok := v.(string); ok {
					urnStr = s
					hasUrn = true
				}
			case "value":
				value = v
				hasValue = true
			}
		}
		if !hasUrn || !hasValue {
			continue
		}

		argUrn, parseErr := urn.NewMediaUrnFromString(urnStr)
		if parseErr != nil {
			return nil, fmt.Errorf("Invalid argument media URN '%s': %w", urnStr, parseErr)
		}
		if !argUrn.Satisfies(filePathBase) {
			continue
		}

		isSequenceArg := false
		for _, ad := range argDefs {
			if ad.urn.IsEquivalent(argUrn) {
				isSequenceArg = ad.isSequence
				break
			}
		}
		if isSequenceArg {
			// Sequence args take multiple files as-is; no ForEach iteration.
			continue
		}

		paths, err := expandFilePathValue(value, urnStr, true)
		if err != nil {
			return nil, err
		}
		if len(paths) <= 1 {
			continue
		}

		if iterable != nil {
			return nil, fmt.Errorf(
				"Multiple file-path arguments with is_sequence=false each resolved " +
					"to more than one file; the ForEach axis is ambiguous. Declare at " +
					"most one such arg as scalar, or mark additional args as " +
					"is_sequence=true.")
		}
		iterable = &iterableEntry{idx: idx, paths: paths}
	}

	if iterable == nil {
		return [][]byte{rawPayload}, nil
	}

	out := make([][]byte, 0, len(iterable.paths))
	for _, path := range iterable.paths {
		// Deep-clone the arguments slice and replace value at idx
		argsForIter := make([]interface{}, len(arguments))
		for i, a := range arguments {
			if i == iterable.idx {
				if origMap, ok := a.(map[interface{}]interface{}); ok {
					newMap := make(map[interface{}]interface{}, len(origMap))
					for k, v := range origMap {
						newMap[k] = v
					}
					newMap["value"] = path
					argsForIter[i] = newMap
					continue
				}
			}
			argsForIter[i] = a
		}
		buf, err := cborlib.Marshal(argsForIter)
		if err != nil {
			return nil, fmt.Errorf("Failed to re-encode iter payload: %w", err)
		}
		out = append(out, buf)
	}

	return out, nil
}

// heartbeatResponder is what a heartbeat reply is made from. All of it is
// shared state behind locks and atomics, so a reply can be built on any
// goroutine. (matches Rust HeartbeatResponder)
type heartbeatResponder struct {
	pools             *poolsCell
	dropCounters      *DropCounters
	stragglerCounters *StragglerCounters
}

// answer is the reply to one heartbeat probe — or the ERR that refuses it.
func (h *heartbeatResponder) answer(frame *Frame) *Frame {
	// The heartbeat is the capacity CONFIG channel: a probe may carry the
	// operator's desired configured values. The whole batch is validated
	// first — an unknown pool refuses it all with an ERR naming it, and the
	// probe gets that ERR instead of a reply, so the host's awaited apply
	// fails precisely rather than silently.
	if desiredBytes := frame.DesiredCapacityBytes(); desiredBytes != nil {
		desired, err := DecodeDesired(desiredBytes)
		if err == nil {
			h.pools.mu.Lock()
			err = h.pools.pools.applyDesired(desired)
			h.pools.mu.Unlock()
		}
		if err != nil {
			return NewErr(frame.Id, "UNKNOWN_POOL", AttributionClassInternal, fmt.Sprintf("desired capacities refused: %v", err), nil)
		}
	}
	h.pools.mu.Lock()
	snapshot := h.pools.pools.snapshot()
	h.pools.mu.Unlock()
	response := NewHeartbeat(frame.Id)
	// Protocol observability (L8): the dropped-frame total rides every
	// heartbeat so the host can surface it without a stats round-trip. The
	// benign straggler total rides alongside, under its own name —
	// stragglers are not drops. The pool map is MANDATORY: the host
	// hard-errors on a reply without it.
	response.Meta = map[string]interface{}{
		"drops_total":      h.dropCounters.Total(),
		"stragglers_total": h.stragglerCounters.Total(),
		MetaPools:          EncodePoolStates(snapshot),
	}
	return response
}

// frameFeed is what the frame reader hands the main loop: every frame the
// host sent, in order, and — once its channel has closed — why the input
// ended.
type frameFeed struct {
	frames *unboundedFrameChan
	// err is nil at the end of input, else the read or write failure that
	// ended it. Written before frames is closed; read only after.
	err error
	// stopped is set when the main loop has returned: the reader stops at
	// its next frame, answering nothing more.
	stopped atomic.Bool
	// hostEnded is set when the host's process ended: the input is over,
	// whatever the reader is still waiting on.
	hostEnded atomic.Bool
}

// stop tells the reader the main loop is gone and drops what it had queued.
func (f *frameFeed) stop() {
	f.stopped.Store(true)
	f.frames.Discard()
}

// Frames is the in-order delivery channel; it closes when the input ends.
func (f *frameFeed) Frames() <-chan Frame {
	return f.frames.Chan()
}

// Err is why the input ended: nil at its end, and when the host's process
// ended. Valid once Frames() has closed.
func (f *frameFeed) Err() error {
	if f.hostEnded.Load() {
		return nil
	}
	return f.err
}

// hostGone ends the input as the end of stdin does: the host's process has
// ended. What was already read is still delivered.
func (f *frameFeed) hostGone() {
	f.hostEnded.Store(true)
	f.frames.Close()
}

// spawnFrameReader reads the host's frames on a goroutine of its own, and
// answers its heartbeats from there.
//
// A HEARTBEAT ASKS WHETHER THE CARTRIDGE IS THERE, and the host gives it ten
// seconds to say so. The main loop read the frames and answered the probes
// itself, and it also handed each frame of a peer call's answer to its
// handler through a bounded channel: a handler busy with something else let
// that channel fill, the loop stopped reading, and the cartridge was declared
// dead in the middle of work it was doing correctly.
//
// The reader answers a heartbeat itself, straight to the writer, and passes
// every frame — heartbeats included — to the main loop in the order it
// arrived, through a queue that never makes the reader wait. Nothing between
// the probe arriving and the reply leaving waits on the main loop or on a
// handler.
//
// What this does NOT claim: that the handlers are making progress. That is
// what a request's own activity and stall tracking say. A heartbeat says the
// process is alive and reading its input. (matches Rust spawn_frame_reader)
func spawnFrameReader(reader *FrameReader, responder *heartbeatResponder, writer *syncFrameWriter) *frameFeed {
	feed := &frameFeed{frames: newUnboundedFrameChan()}
	go func() {
		defer feed.frames.Close()
		for {
			frame, err := reader.ReadFrame()
			if err != nil {
				if err != io.EOF {
					feed.err = fmt.Errorf("failed to read frame: %w", err)
				}
				return
			}
			if feed.stopped.Load() {
				return // The main loop is gone — shutting down
			}
			if frame.FrameType == FrameTypeHeartbeat {
				if err := writer.WriteFrame(responder.answer(frame)); err != nil {
					feed.err = fmt.Errorf("failed to write heartbeat response: %w", err)
					return
				}
			}
			feed.frames.Send(*frame)
		}
	}()
	return feed
}

// syncFrameWriter wraps FrameWriter with a mutex for concurrent access,
// centralized seq assignment, and the protocol v4 writer-thread terminal gate
// (L4). This is the runtime's single output serialization point — the Go
// counterpart of the Rust writer thread / Swift ChannelFrameSender. All
// frames pass through the SeqAssigner before writing, ensuring monotonically
// increasing seq per flow (RID + XID). Once a flow's END/ERR has been
// written, any later flow frame for the same FlowKey is post-terminal: it is
// dropped and counted (never written), which deterministically closes every
// detached-sender race (a ProgressSender goroutine still emitting after the
// handler returned). A write failure (host gone / broken pipe) is counted as
// a channel_closed drop — every dropped frame increments exactly one counter,
// never silently. (matches Rust CartridgeRuntime writer thread / write_gated,
// Swift ChannelFrameSender)
type syncFrameWriter struct {
	mu          sync.Mutex
	writer      *FrameWriter
	seqAssigner *SeqAssigner
	// terminated tracks flows whose END/ERR has already been written (L4).
	terminated *TerminatedFlows
	// drops is process-wide dropped-frame accounting (L8), shared with the
	// owning CartridgeRuntime. Drops mean something went wrong.
	drops *DropCounters
	// stragglers counts the benign post-terminal frames the gate
	// suppresses (L4) — the expected teardown race, never drops.
	stragglers *StragglerCounters
}

func newSyncFrameWriter(w *FrameWriter, drops *DropCounters, stragglers *StragglerCounters) *syncFrameWriter {
	return &syncFrameWriter{
		writer:      w,
		seqAssigner: NewSeqAssigner(),
		terminated:  NewTerminatedFlows(1024),
		drops:       drops,
		stragglers:  stragglers,
	}
}

// WriteFrame writes one frame through the terminal gate (L4). A post-terminal
// flow frame is a BENIGN straggler: suppressed, counted per frame type
// (never a drop — nothing went wrong), and returns nil — the gate correctly
// suppressing a late frame that crossed its flow's terminal. A real I/O
// failure (host gone) is counted as a ChannelClosed DROP and returned as an
// error so callers stop trying to write. Frames are never lost silently —
// every suppression and every drop increments its counter.
func (s *syncFrameWriter) WriteFrame(frame *Frame) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Whether the frame is written, and whether writing it ends the flow, is
	// the proved model's decision (formal/CapDAG/Bifaci/Request.lean).
	key := FlowKeyFromFrame(frame)
	ends := false
	switch write := decided(model.RequestWrite(s.terminated.Contains(key), frame.FrameType.model())).(type) {
	case model.WriteSend:
		ends = write.Ends
	case model.WriteSuppress:
		total := s.stragglers.Record(frame.FrameType)
		slog.Debug(fmt.Sprintf("writer: suppressed benign post-terminal straggler — END/ERR already written for this flow, the frame is moot (L4) type=%v rid=%s straggler_total=%d", frame.FrameType, frame.Id.ToString(), total))
		return nil
	default:
		panic(fmt.Sprintf("BUG: unknown answer to a write: %T", write))
	}

	// Centralized seq assignment — all flow frames get monotonic seq per flow
	s.seqAssigner.Assign(frame)
	err := s.writer.WriteFrame(frame)
	if err != nil {
		total := s.drops.Record(DropReasonChannelClosed, frame.FrameType)
		slog.Warn(fmt.Sprintf("frame dropped: output write failed (channel_closed_total=%d) type=%v rid=%s: %v", total, frame.FrameType, frame.Id.ToString(), err))
		return err
	}
	// Clean up flow tracking + mark terminal after terminal frames
	if ends {
		s.seqAssigner.Remove(key)
		s.terminated.Insert(key)
	}
	return nil
}

func (s *syncFrameWriter) SetLimits(limits Limits) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writer.SetLimits(limits)
}

// threadSafeEmitter implements StreamEmitter with thread-safe writes using stream multiplexing
type threadSafeEmitter struct {
	writer        *syncFrameWriter
	requestID     MessageId
	routingId     *MessageId // XID from incoming request (preserved for response routing)
	streamID      string     // Response stream ID
	mediaUrn      string     // Response media URN: the stream's default label
	streamStarted bool       // Track if STREAM_START was sent
	// labelRule is what the handler may state of what this stream gave
	// (Label). Set once, before the handler runs; the zero value takes no
	// stated label.
	labelRule labelRule
	// stated is the label the handler stated, which the STREAM_START carries
	// in place of mediaUrn; empty when none was. Guarded by seqMu.
	stated string
	// output is the output this stream names in its STREAM_START: the media
	// URN of an output other than the cap's main one. nil on the main
	// output's stream, which names none.
	output *string
	// outputs is the outputs of the request this stream belongs to, when the
	// runtime made it one of them. Set once, before the handler runs.
	outputs *responseOutputs
	// isSequence pins this stream's mode once started: false = write mode
	// (EmitCbor/Write — each chunk a complete CBOR value), true = sequence
	// mode (EmitListItem — chunks are RFC 8742 fragments of one CBOR-encoded
	// item). Set on the first ensureStreamStarted call; mismatched later
	// calls fail hard (matches Rust OutputStream::check_mode). Guarded by
	// seqMu.
	isSequence bool
	// coalesceBuf accumulates small EmitCbor([]byte) emissions (the
	// per-token path) so they ship as ONE CBOR-Bytes CHUNK per size/age
	// threshold instead of one frame per token (mirrors the Rust
	// CoalesceBuf). Chunk boundaries on a scalar stream are non-semantic —
	// every receiver decodes each CHUNK payload as one CBOR Bytes value and
	// concatenates the inner bytes — so coalescing is invisible to
	// consumers. Non-Bytes emissions and Finalize flush first, so nothing
	// overtakes buffered bytes and nothing is ever dropped. Guarded by
	// seqMu.
	coalesceBuf []byte
	// coalesceOldest is when the oldest buffered byte arrived (zero when the
	// buffer is empty). Guarded by seqMu.
	coalesceOldest time.Time
	// unbounded is set by StartUnbounded before the stream is started
	// (protocol v4, L16): the STREAM_START carries no length promise and
	// Finalize's STREAM_END omits chunk_count. Guarded by seqMu.
	unbounded  bool
	seq        uint64
	chunkIndex uint64 // Track chunk index (required by protocol)
	seqMu      sync.Mutex
	maxChunk   int

	// creditGate is this response stream's flow-control window (protocol v4,
	// L9). One credit is acquired per CHUNK before it is sent; the host
	// replenishes it with CREDIT frames routed through creditRouter. nil =
	// uncredited context (CLI mode, tests, in-process host) — writes never
	// wait. Go's emitter methods are already synchronous/blocking calls from
	// the handler goroutine, so — unlike the Rust reference's separate
	// async/blocking_* pairs — a single Acquire here serves both roles.
	// (matches Rust OutputStream::credit_gate / acquire_credit /
	// blocking_acquire_credit)
	creditGate *CreditGate
	// creditRouter is where creditGate registers on first STREAM_START so
	// inbound CREDIT frames can find it. Present iff creditGate is.
	creditRouter *CreditRouter

	// finalMu guards the handler-declared terminal status (protocol v4,
	// L3/L5), set via Finish and read by Finalize when stamping the END
	// frame's terminal metadata.
	finalMu       sync.Mutex
	finalProgress *float64
	finalMessage  *string
}

// newThreadSafeEmitter constructs a response-stream emitter. Pass a non-nil
// creditRouter to flow-control this stream's CHUNK sends against initialCredit
// (protocol v4, L9); pass nil for an uncredited emitter (CLI mode, tests)
// whose writes never wait.
func newThreadSafeEmitter(writer *syncFrameWriter, requestID MessageId, routingId *MessageId, streamID string, mediaUrn string, maxChunk int, creditRouter *CreditRouter, initialCredit uint64) *threadSafeEmitter {
	e := &threadSafeEmitter{
		writer:        writer,
		requestID:     requestID,
		routingId:     routingId,
		streamID:      streamID,
		mediaUrn:      mediaUrn,
		streamStarted: false,
		maxChunk:      maxChunk,
	}
	if creditRouter != nil {
		e.creditGate = NewCreditGate(initialCredit)
		e.creditRouter = creditRouter
	}
	return e
}

// acquireCredit acquires one chunk of credit, blocking the calling goroutine
// while the window is exhausted. Uncredited emitters (nil gate) return
// immediately. A closed gate (request terminated/cancelled) fails the write —
// the producer must stop (L13). (matches Rust OutputStream::acquire_credit)
func (e *threadSafeEmitter) acquireCredit() error {
	if e.creditGate == nil {
		return nil
	}
	if err := e.creditGate.Acquire(1); err != nil {
		return fmt.Errorf("credit acquire failed: %w", err)
	}
	return nil
}

// ensureStreamStarted sends STREAM_START on first use and registers this
// stream's credit gate (if any) so inbound CREDIT frames can find it.
// isSequence pins the stream's mode: false = write mode (EmitCbor/Write),
// true = sequence mode (EmitListItem). A stream already started in one mode
// cannot switch (matches Rust OutputStream::check_mode). If StartUnbounded
// was called first (e.unbounded), the STREAM_START carries no length promise
// (protocol v4, L16). Must be called while holding seqMu.
func (e *threadSafeEmitter) ensureStreamStarted(isSequence bool) error {
	if e.streamStarted {
		if e.isSequence != isSequence {
			return fmt.Errorf(
				"stream already started in %s mode, cannot use %s mode on the same stream",
				modeName(e.isSequence), modeName(isSequence))
		}
		return nil
	}
	e.streamStarted = true
	e.isSequence = isSequence
	if e.creditGate != nil && e.creditRouter != nil {
		streamID := e.streamID
		e.creditRouter.Register(e.requestID, &streamID, e.creditGate)
	}
	seq := isSequence
	label := e.mediaUrn
	if e.stated != "" {
		label = e.stated
	}
	var startFrame *Frame
	if e.unbounded {
		startFrame = NewStreamStartUnbounded(e.requestID, e.streamID, label, &seq)
	} else {
		startFrame = NewStreamStart(e.requestID, e.streamID, label, &seq)
	}
	if e.output != nil {
		startFrame.ForOutput(*e.output)
	}
	startFrame.RoutingId = e.routingId
	return e.writer.WriteFrame(startFrame)
}

// requestOutputs returns the outputs of the request this stream belongs to.
func (e *threadSafeEmitter) requestOutputs() *responseOutputs { return e.outputs }

// Label states what this stream gives, held to its labelRule; see
// StreamEmitter.Label.
func (e *threadSafeEmitter) Label(mediaUrn string) error {
	// Held while the label is checked and kept, so a concurrent first write
	// either sends it or this call sees the stream started.
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	if e.streamStarted {
		return fmt.Errorf("the stream labelled '%s' cannot be labelled '%s': the label is stated before the stream starts", e.mediaUrn, mediaUrn)
	}
	stated, err := parseStatedLabel(e.mediaUrn, mediaUrn)
	if err != nil {
		return err
	}
	if err := e.labelRule.check(e.mediaUrn, stated); err != nil {
		return err
	}
	e.stated = stated.String()
	return nil
}

// isStarted reports whether this stream's STREAM_START was sent.
func (e *threadSafeEmitter) isStarted() bool {
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	return e.streamStarted
}

// startDeclared opens the stream, empty, in the cardinality its output
// declares: what the runtime does for a required output the handler never
// wrote to.
func (e *threadSafeEmitter) startDeclared(isSequence bool) error {
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	return e.ensureStreamStarted(isSequence)
}

// closeStream ends a started stream: its coalesced tail, then its STREAM_END.
func (e *threadSafeEmitter) closeStream() error {
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	if !e.streamStarted {
		return fmt.Errorf("stream %s was never started", e.streamID)
	}
	// Coalesced tail bytes ship BEFORE the STREAM_END that promises the
	// chunk count — flushing here is what makes coalescing lossless.
	if err := e.flushCoalescedLocked(); err != nil {
		return fmt.Errorf("flushing the coalesced tail: %w", err)
	}
	// An unbounded stream (StartUnbounded was called, L16) made no length
	// promise, so its STREAM_END carries no chunk_count.
	var streamEndFrame *Frame
	if e.unbounded {
		streamEndFrame = NewStreamEndUnbounded(e.requestID, e.streamID)
	} else {
		streamEndFrame = NewStreamEnd(e.requestID, e.streamID, e.chunkIndex)
	}
	streamEndFrame.RoutingId = e.routingId
	return e.writer.WriteFrame(streamEndFrame)
}

// endFrame builds the END that closes the whole request. It carries the
// terminal metadata (L3/L5): the handler's declared final status from
// Finish(), or the 1.0 default when Finish was never called. Final progress
// rides IN the terminal frame — it cannot race it (do not emit a trailing
// 100% progress LOG frame instead).
func (e *threadSafeEmitter) endFrame() *Frame {
	e.finalMu.Lock()
	progress, message := e.finalProgress, e.finalMessage
	e.finalMu.Unlock()
	// The END frame always carries an explicit final progress, so the
	// success-END wire bytes are the same in every implementation.
	if progress == nil {
		one := 1.0
		progress = &one
	}
	end := EndOkWith(e.requestID, nil, progress, message)
	end.RoutingId = e.routingId
	return end
}

// modeName renders an OutputStream mode for error messages.
func modeName(isSequence bool) string {
	if isSequence {
		return "sequence"
	}
	return "write"
}

// StartUnbounded declares this response stream unbounded — no length promise
// (protocol v4, L16). Must be called before the first
// EmitCbor/Write/EmitListItem call. close()/Finalize() on an unbounded
// stream sends STREAM_END without a chunk_count. (matches Rust
// OutputStream::start_unbounded)
func (e *threadSafeEmitter) StartUnbounded(isSequence bool) error {
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	if e.streamStarted {
		return fmt.Errorf("stream already started")
	}
	e.unbounded = true
	return e.ensureStreamStarted(isSequence)
}

// CoalesceMaxBytes is the cap on bytes buffered before an EmitCbor([]byte)
// forces a flush (mirrors the Rust COALESCE_MAX_BYTES).
const CoalesceMaxBytes = 4096

// CoalesceMaxAge is the oldest buffered byte age that forces a flush on the
// next emission (mirrors the Rust COALESCE_MAX_AGE).
const CoalesceMaxAge = 20 * time.Millisecond

// appendCoalescedLocked appends data to the coalescing buffer and returns a
// batch that is DUE (size or age threshold crossed), or nil while the batch
// is still accumulating. Caller holds seqMu.
func (e *threadSafeEmitter) appendCoalescedLocked(data []byte) []byte {
	if len(e.coalesceBuf) == 0 {
		e.coalesceOldest = time.Now()
	}
	e.coalesceBuf = append(e.coalesceBuf, data...)
	if len(e.coalesceBuf) >= CoalesceMaxBytes || time.Since(e.coalesceOldest) >= CoalesceMaxAge {
		batch := e.coalesceBuf
		e.coalesceBuf = nil
		e.coalesceOldest = time.Time{}
		return batch
	}
	return nil
}

// takeCoalescedLocked takes whatever is buffered, unconditionally — the
// flush/close/ordering-barrier primitive. Caller holds seqMu.
func (e *threadSafeEmitter) takeCoalescedLocked() []byte {
	if len(e.coalesceBuf) == 0 {
		return nil
	}
	batch := e.coalesceBuf
	e.coalesceBuf = nil
	e.coalesceOldest = time.Time{}
	return batch
}

// writeCoalescedBatchLocked ships one coalesced batch: split at maxChunk,
// each piece one CBOR-Bytes CHUNK, one credit per chunk. Caller holds seqMu.
func (e *threadSafeEmitter) writeCoalescedBatchLocked(batch []byte) error {
	offset := 0
	for offset < len(batch) {
		chunkSize := len(batch) - offset
		if chunkSize > e.maxChunk {
			chunkSize = e.maxChunk
		}
		chunkBytes := batch[offset : offset+chunkSize]

		cborPayload, err := cborlib.Marshal(chunkBytes)
		if err != nil {
			return fmt.Errorf("failed to encode chunk: %w", err)
		}

		currentSeq := e.seq
		e.seq++
		currentIndex := e.chunkIndex
		e.chunkIndex++
		checksum := ComputeChecksum(cborPayload)

		frame := NewChunk(e.requestID, e.streamID, currentSeq, cborPayload, currentIndex, checksum)
		frame.RoutingId = e.routingId
		if err := e.acquireCredit(); err != nil {
			return err
		}
		if err := e.writer.WriteFrame(frame); err != nil {
			return fmt.Errorf("failed to write chunk: %w", err)
		}

		offset += chunkSize
	}
	return nil
}

// flushCoalescedLocked ships any buffered-but-unsent bytes now. Caller holds
// seqMu.
func (e *threadSafeEmitter) flushCoalescedLocked() error {
	if batch := e.takeCoalescedLocked(); batch != nil {
		return e.writeCoalescedBatchLocked(batch)
	}
	return nil
}

func (e *threadSafeEmitter) EmitCbor(value interface{}) error {
	e.seqMu.Lock()
	defer e.seqMu.Unlock()

	// CHUNK payloads = complete, independently decodable CBOR values
	//
	// Streams might never end (logs, video, real-time data), so each CHUNK must be
	// processable immediately without waiting for END frame.
	//
	// For []byte/string: split raw data, encode each chunk as complete value
	// For other types: encode once (typically small)
	//
	// Each CHUNK payload can be decoded independently: cbor2.loads(chunk.payload)

	// STREAM MULTIPLEXING: Send STREAM_START before first chunk (write mode)
	if err := e.ensureStreamStarted(false); err != nil {
		return fmt.Errorf("failed to write STREAM_START: %w", err)
	}

	// Split large byte/text data, encode each chunk as complete CBOR value
	if byteSlice, ok := value.([]byte); ok {
		// Byte emissions COALESCE (the per-token path): on a scalar stream
		// a CBOR-Bytes chunk is pure byte-stream continuation, so small
		// rapid emissions accumulate and ship as one chunk per size/age
		// threshold; Finalize flushes the tail before STREAM_END.
		if len(byteSlice) == 0 {
			return nil
		}
		if batch := e.appendCoalescedLocked(byteSlice); batch != nil {
			if err := e.writeCoalescedBatchLocked(batch); err != nil {
				return err
			}
		}
	} else if str, ok := value.(string); ok {
		// ORDERING BARRIER: a non-Bytes value must not overtake bytes still
		// sitting in the coalescing buffer.
		if err := e.flushCoalescedLocked(); err != nil {
			return err
		}
		// Split string BEFORE encoding, encode each chunk as string
		strBytes := []byte(str)
		offset := 0
		for offset < len(strBytes) {
			chunkSize := len(strBytes) - offset
			if chunkSize > e.maxChunk {
				chunkSize = e.maxChunk
			}
			// Ensure we split on UTF-8 character boundaries
			for chunkSize > 0 && offset+chunkSize < len(strBytes) && (strBytes[offset+chunkSize]&0xC0) == 0x80 {
				chunkSize--
			}
			if chunkSize == 0 {
				return fmt.Errorf("cannot split string on character boundary")
			}

			chunkStr := string(strBytes[offset : offset+chunkSize])

			// Encode as complete string - independently decodable
			cborPayload, err := cborlib.Marshal(chunkStr)
			if err != nil {
				return fmt.Errorf("failed to encode chunk: %w", err)
			}

			currentSeq := e.seq
			e.seq++
			currentIndex := e.chunkIndex
			e.chunkIndex++
			checksum := ComputeChecksum(cborPayload)

			frame := NewChunk(e.requestID, e.streamID, currentSeq, cborPayload, currentIndex, checksum)
			frame.RoutingId = e.routingId
			if err := e.acquireCredit(); err != nil {
				return err
			}
			if err := e.writer.WriteFrame(frame); err != nil {
				return fmt.Errorf("failed to write chunk: %w", err)
			}

			offset += chunkSize
		}
	} else if slice, ok := value.([]interface{}); ok {
		if err := e.flushCoalescedLocked(); err != nil {
			return err
		}
		// Array: send each element as independent CBOR chunk
		// Allows receiver to reconstruct elements without waiting for entire array
		for _, element := range slice {
			// Encode each element as complete CBOR value
			cborPayload, err := cborlib.Marshal(element)
			if err != nil {
				return fmt.Errorf("failed to encode array element: %w", err)
			}

			currentSeq := e.seq
			e.seq++
			currentIndex := e.chunkIndex
			e.chunkIndex++
			checksum := ComputeChecksum(cborPayload)

			frame := NewChunk(e.requestID, e.streamID, currentSeq, cborPayload, currentIndex, checksum)
			frame.RoutingId = e.routingId
			if err := e.acquireCredit(); err != nil {
				return err
			}
			if err := e.writer.WriteFrame(frame); err != nil {
				return fmt.Errorf("failed to write chunk: %w", err)
			}
		}
	} else if m, ok := value.(map[interface{}]interface{}); ok {
		if err := e.flushCoalescedLocked(); err != nil {
			return err
		}
		// Map: send each entry as independent CBOR chunk
		// Receiver must wait for all entries before reconstructing map
		for key, val := range m {
			// Encode each key-value pair as a 2-element array: [key, value]
			entry := []interface{}{key, val}
			cborPayload, err := cborlib.Marshal(entry)
			if err != nil {
				return fmt.Errorf("failed to encode map entry: %w", err)
			}

			currentSeq := e.seq
			e.seq++
			currentIndex := e.chunkIndex
			e.chunkIndex++
			checksum := ComputeChecksum(cborPayload)

			frame := NewChunk(e.requestID, e.streamID, currentSeq, cborPayload, currentIndex, checksum)
			frame.RoutingId = e.routingId
			if err := e.acquireCredit(); err != nil {
				return err
			}
			if err := e.writer.WriteFrame(frame); err != nil {
				return fmt.Errorf("failed to write chunk: %w", err)
			}
		}
	} else {
		if err := e.flushCoalescedLocked(); err != nil {
			return err
		}
		// For other types (int, float, bool, nil): encode as single chunk
		// These have single-value semantics and are typically small
		cborPayload, err := cborlib.Marshal(value)
		if err != nil {
			return fmt.Errorf("failed to CBOR-encode value: %w", err)
		}

		currentSeq := e.seq
		e.seq++
		currentIndex := e.chunkIndex
		e.chunkIndex++
		checksum := ComputeChecksum(cborPayload)

		frame := NewChunk(e.requestID, e.streamID, currentSeq, cborPayload, currentIndex, checksum)
		frame.RoutingId = e.routingId
		if err := e.acquireCredit(); err != nil {
			return err
		}
		if err := e.writer.WriteFrame(frame); err != nil {
			return fmt.Errorf("failed to write chunk: %w", err)
		}
	}

	return nil
}

func (e *threadSafeEmitter) Write(data []byte) error {
	e.seqMu.Lock()
	defer e.seqMu.Unlock()

	if err := e.ensureStreamStarted(false); err != nil {
		return fmt.Errorf("failed to write STREAM_START: %w", err)
	}
	// Raw-payload writes never coalesce; barrier-flush so they cannot
	// overtake buffered CBOR-Bytes emissions on the same stream.
	if err := e.flushCoalescedLocked(); err != nil {
		return err
	}

	offset := 0
	for offset < len(data) {
		chunkSize := len(data) - offset
		if chunkSize > e.maxChunk {
			chunkSize = e.maxChunk
		}
		chunkPayload := data[offset : offset+chunkSize]

		currentSeq := e.seq
		e.seq++
		currentIndex := e.chunkIndex
		e.chunkIndex++
		checksum := ComputeChecksum(chunkPayload)

		frame := NewChunk(e.requestID, e.streamID, currentSeq, chunkPayload, currentIndex, checksum)
		frame.RoutingId = e.routingId
		if err := e.acquireCredit(); err != nil {
			return err
		}
		if err := e.writer.WriteFrame(frame); err != nil {
			return fmt.Errorf("failed to write chunk: %w", err)
		}

		offset += chunkSize
	}

	return nil
}

func (e *threadSafeEmitter) EmitListItem(value interface{}) error {
	e.seqMu.Lock()
	defer e.seqMu.Unlock()

	if err := e.ensureStreamStarted(true); err != nil {
		return fmt.Errorf("failed to write STREAM_START: %w", err)
	}

	cborBytes, err := cborlib.Marshal(value)
	if err != nil {
		return fmt.Errorf("failed to encode CBOR: %w", err)
	}

	offset := 0
	for offset < len(cborBytes) {
		chunkSize := len(cborBytes) - offset
		if chunkSize > e.maxChunk {
			chunkSize = e.maxChunk
		}
		chunkPayload := cborBytes[offset : offset+chunkSize]

		currentSeq := e.seq
		e.seq++
		currentIndex := e.chunkIndex
		e.chunkIndex++
		checksum := ComputeChecksum(chunkPayload)

		frame := NewChunk(e.requestID, e.streamID, currentSeq, chunkPayload, currentIndex, checksum)
		frame.RoutingId = e.routingId
		if err := e.acquireCredit(); err != nil {
			return err
		}
		if err := e.writer.WriteFrame(frame); err != nil {
			return fmt.Errorf("failed to write chunk: %w", err)
		}

		offset += chunkSize
	}

	return nil
}

func (e *threadSafeEmitter) EmitLog(level string, class AttributionClass, message string, argUrn *string) {
	frame := NewLog(e.requestID, level, class, message, argUrn)
	frame.RoutingId = e.routingId
	if err := e.writer.WriteFrame(frame); err != nil {
		slog.Error(fmt.Sprintf("Failed to write log: %v", err))
	}
}

func (e *threadSafeEmitter) Progress(progress float32, message string) error {
	value, err := wireProgress(progress)
	if err != nil {
		return err
	}
	frame := NewProgress(e.requestID, value, message)
	frame.RoutingId = e.routingId
	if err := e.writer.WriteFrame(frame); err != nil {
		slog.Error(fmt.Sprintf("Failed to write progress: %v", err))
	}
	return nil
}

// Finish declares this request's terminal status (final progress + message).
// See StreamEmitter.Finish for the full contract. (matches Rust
// OutputStream::finish)
func (e *threadSafeEmitter) Finish(progress float32, message string) {
	e.finalMu.Lock()
	defer e.finalMu.Unlock()
	p := float64(progress)
	e.finalProgress = &p
	if message == "" {
		e.finalMessage = nil
	} else {
		m := message
		e.finalMessage = &m
	}
}

// NewProgressSender creates a detached progress sender that can be used from goroutines.
//
// The returned ProgressSender is safe for concurrent use and can emit progress
// and log frames from any goroutine without holding a reference to this emitter.
func (e *threadSafeEmitter) NewProgressSender() *ProgressSender {
	return &ProgressSender{
		writer:    e.writer,
		requestID: e.requestID,
		routingId: e.routingId,
	}
}

// cliStreamEmitter implements StreamEmitter for CLI mode
type cliStreamEmitter struct {
	// unprinted marks the stream of an output other than the cap's main one:
	// a command line has one standard output, and it carries the main
	// output. What a handler writes to another output is accepted and not
	// printed.
	unprinted bool
	// outputs is the outputs of the invocation this stream belongs to.
	outputs *responseOutputs
	// defaultLabel and labelRule hold a label the handler states to the same
	// rule as on the wire; a command line has no STREAM_START to carry it.
	defaultLabel string
	labelRule    labelRule
}

func (e *cliStreamEmitter) requestOutputs() *responseOutputs { return e.outputs }

// Label holds what the handler states to its output's rule, as the wire path
// does; with no stream framing there is nothing to carry it on.
func (e *cliStreamEmitter) Label(mediaUrn string) error {
	stated, err := parseStatedLabel(e.defaultLabel, mediaUrn)
	if err != nil {
		return err
	}
	return e.labelRule.check(e.defaultLabel, stated)
}

// A command line has no stream framing: there is nothing to open for an
// output nobody wrote to, and nothing to close for one somebody did. Every
// stream is as started as it will ever be.
func (e *cliStreamEmitter) isStarted() bool          { return true }
func (e *cliStreamEmitter) startDeclared(bool) error { return nil }
func (e *cliStreamEmitter) closeStream() error       { return nil }

// StartUnbounded has no framing to declare a length promise against in CLI
// mode: every data method here writes straight to stdout.
func (e *cliStreamEmitter) StartUnbounded(isSequence bool) error {
	return nil
}

func (e *cliStreamEmitter) EmitCbor(value interface{}) error {
	// In CLI mode: extract raw bytes/text from value and emit to stdout
	// Supported types: []byte, string, map (extract "value" field)
	// NO FALLBACK - fail hard if unsupported type
	if e.unprinted {
		return nil
	}

	switch v := value.(type) {
	case []byte:
		// Raw bytes - write directly
		os.Stdout.Write(v)
	case string:
		// Text - write as bytes
		os.Stdout.WriteString(v)
	case map[string]interface{}:
		// Map - extract "value" field
		if val, ok := v["value"]; ok {
			return e.EmitCbor(val) // Recursive call
		}
		return fmt.Errorf("Map value has no 'value' field in CLI mode")
	default:
		return fmt.Errorf("Unsupported type in CLI mode: %T (expected []byte, string, or map)", value)
	}
	return nil
}

func (e *cliStreamEmitter) Write(data []byte) error {
	if e.unprinted {
		return nil
	}
	_, err := os.Stdout.Write(data)
	return err
}

func (e *cliStreamEmitter) EmitListItem(value interface{}) error {
	// In CLI mode, emit list items as individual lines of JSON
	return e.EmitCbor(value)
}

func (e *cliStreamEmitter) EmitLog(level string, _ AttributionClass, message string, _ *string) {
	fmt.Fprintf(os.Stderr, "[%s] %s\n", level, message)
}

func (e *cliStreamEmitter) Progress(progress float32, message string) error {
	value, err := wireProgress(progress)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "[PROGRESS %.0f%%] %s\n", value*100, message)
	return nil
}

// Finish is a no-op in CLI mode: there is no END frame to carry terminal
// metadata (output goes straight to stdout).
func (e *cliStreamEmitter) Finish(progress float32, message string) {}

// pendingPeerRequest tracks a pending peer request.
// The reader loop forwards response frames to the channel.
type pendingPeerRequest struct {
	// frames carries the response frames to the calling handler, crediting
	// each response CHUNK back to the responder as the handler takes it (L10),
	// so the read loop never blocks on a slow consumer.
	frames *unboundedFrameChan
	// flow checks the response's frames in order with the proved model (12.4).
	flow    *ReceivedFlow
	streams map[string]string // stream_id → media_urn mapping
	ended   bool              // true after END frame (close channel)
	// rid is this call's own request id.
	rid MessageId
	// origin is the request whose handler made this call (its id's string);
	// a cancel of that request cancels the call. Empty outside a request.
	origin string

	// responseWindows batch the Response-direction CREDIT grants this
	// cartridge sends back to the responder as it consumes peer-response CHUNK
	// frames (L10/L14), one batcher per response stream: a grant once half
	// the window has been consumed, at least 1, so a large peer response
	// cannot stall the responding cartridge on credit. They batch only —
	// arrivals are not checked here, because the responder's window was
	// negotiated on another link. Taken from the frame channel's goroutine as
	// the handler consumes, so guarded by windowsMu. (matches Rust
	// PeerGrantSource::for_stream)
	windowsMu       sync.Mutex
	responseWindows map[string]*CreditWindow
}

// window is the grant batcher of one stream of the peer response, opened on
// that stream's first chunk at this link's negotiated initial credit.
func (p *pendingPeerRequest) window(streamID string, initialCredit uint64) *CreditWindow {
	p.windowsMu.Lock()
	defer p.windowsMu.Unlock()
	if p.responseWindows == nil {
		p.responseWindows = map[string]*CreditWindow{}
	}
	if p.responseWindows[streamID] == nil {
		p.responseWindows[streamID] = NewCreditWindow(initialCredit)
	}
	return p.responseWindows[streamID]
}

// peerInvokerImpl implements PeerInvoker
type peerInvokerImpl struct {
	writer          *syncFrameWriter
	pendingRequests *sync.Map
	maxChunk        int
	// origin is the request whose handler holds this invoker (its id's
	// string), recorded on every call it makes.
	origin string
	// creditRouter/initialCredit flow-control this cartridge's outgoing
	// peer-argument streams (protocol v4, L14 — peer args are credited too,
	// exactly like a handler's response stream). nil creditRouter = uncredited
	// context (CLI mode, tests) — arg writes never wait. (matches Rust
	// PeerInvokerImpl::credit_router / initial_credit)
	creditRouter  *CreditRouter
	initialCredit uint64
}

func newPeerInvokerImpl(writer *syncFrameWriter, pendingRequests *sync.Map, maxChunk int, creditRouter *CreditRouter, initialCredit uint64) *peerInvokerImpl {
	return &peerInvokerImpl{
		writer:          writer,
		pendingRequests: pendingRequests,
		maxChunk:        maxChunk,
		creditRouter:    creditRouter,
		initialCredit:   initialCredit,
	}
}

func (p *peerInvokerImpl) Invoke(capUrn string, arguments []cap.CapArgumentValue) (<-chan Frame, error) {
	// Generate a new message ID for this request
	requestID := NewMessageIdRandom()

	// Register the pending request before sending. Its response frames reach
	// the handler through an unbounded channel that credits each response
	// CHUNK back as the handler takes it, and flushes what it took before it
	// waits (L10). A Response grant carries no routing id and names its
	// stream (L11).
	pending := &pendingPeerRequest{
		rid:     requestID,
		origin:  p.origin,
		flow:    NewReceivedFlow(),
		streams: make(map[string]string),
		ended:   false,
	}
	grant := func(streamID string, n uint64) {
		grantFrame := NewCredit(requestID, &streamID, n, CreditDirectionResponse)
		if err := p.writer.WriteFrame(grantFrame); err != nil {
			slog.Error(fmt.Sprintf("Failed to write peer-response CREDIT grant: %v", err))
		}
	}
	pending.frames = newUnboundedFrameChanWith(
		func(taken Frame) {
			if taken.FrameType != FrameTypeChunk || taken.StreamId == nil {
				return
			}
			if n := pending.window(*taken.StreamId, p.initialCredit).Consumed(); n > 0 {
				grant(*taken.StreamId, n)
			}
		},
		func() {
			pending.windowsMu.Lock()
			windows := make(map[string]*CreditWindow, len(pending.responseWindows))
			for id, window := range pending.responseWindows {
				windows[id] = window
			}
			pending.windowsMu.Unlock()
			for id, window := range windows {
				if n := window.Flush(); n > 0 {
					grant(id, n)
				}
			}
		},
	)
	p.pendingRequests.Store(requestID.ToString(), pending)

	maxChunk := p.maxChunk

	// Protocol v2: REQ(empty) + STREAM_START + CHUNK(s) + STREAM_END + END per argument

	// 1. REQ with empty payload
	reqFrame := NewReq(requestID, capUrn, nil, "application/cbor")
	if err := p.writer.WriteFrame(reqFrame); err != nil {
		p.pendingRequests.Delete(requestID.ToString())
		return nil, fmt.Errorf("failed to send REQ frame: %w", err)
	}

	// 2. Each argument as an independent stream, flow-controlled by the
	// callee's consumption (protocol v4, L14) exactly like a handler's
	// response stream.
	for _, arg := range arguments {
		streamID := fmt.Sprintf("peer-%s", NewMessageIdRandom().ToString()[:8])

		// Each arg gets its own credit gate, registered under (requestID,
		// streamID) so inbound CREDIT frames from the callee find it. nil
		// creditRouter (uncredited context) means writes below never wait.
		var gate *CreditGate
		if p.creditRouter != nil {
			gate = NewCreditGate(p.initialCredit)
			sid := streamID
			p.creditRouter.Register(requestID, &sid, gate)
		}

		// STREAM_START
		startFrame := NewStreamStart(requestID, streamID, arg.MediaUrn, nil)
		if err := p.writer.WriteFrame(startFrame); err != nil {
			p.pendingRequests.Delete(requestID.ToString())
			return nil, fmt.Errorf("failed to send STREAM_START: %w", err)
		}

		// CHUNK(s): Send argument data as CBOR-encoded chunks
		// Each CHUNK payload MUST be independently decodable CBOR
		offset := 0
		seq := uint64(0)
		chunkIndex := uint64(0)
		for offset < len(arg.Value) {
			chunkSize := len(arg.Value) - offset
			if chunkSize > maxChunk {
				chunkSize = maxChunk
			}
			chunkBytes := arg.Value[offset : offset+chunkSize]

			// CBOR-encode chunk as []byte - independently decodable
			cborPayload, err := cborlib.Marshal(chunkBytes)
			if err != nil {
				p.pendingRequests.Delete(requestID.ToString())
				return nil, fmt.Errorf("failed to encode chunk: %w", err)
			}

			checksum := ComputeChecksum(cborPayload)
			chunkFrame := NewChunk(requestID, streamID, seq, cborPayload, chunkIndex, checksum)
			// Blocking credit acquisition (protocol v4, L9/L14) — waits if the
			// callee's granted window is exhausted; a closed gate (peer call
			// ended/errored) fails the send, the producer must stop (L13).
			if gate != nil {
				if err := gate.Acquire(1); err != nil {
					p.pendingRequests.Delete(requestID.ToString())
					return nil, fmt.Errorf("credit acquire failed for peer arg stream: %w", err)
				}
			}
			if err := p.writer.WriteFrame(chunkFrame); err != nil {
				p.pendingRequests.Delete(requestID.ToString())
				return nil, fmt.Errorf("failed to send CHUNK: %w", err)
			}
			offset += chunkSize
			seq++
			chunkIndex++
		}

		// STREAM_END
		endFrame := NewStreamEnd(requestID, streamID, chunkIndex)
		if err := p.writer.WriteFrame(endFrame); err != nil {
			p.pendingRequests.Delete(requestID.ToString())
			return nil, fmt.Errorf("failed to send STREAM_END: %w", err)
		}
	}

	// 3. END
	endFrame := NewEnd(requestID, nil)
	if err := p.writer.WriteFrame(endFrame); err != nil {
		p.pendingRequests.Delete(requestID.ToString())
		return nil, fmt.Errorf("failed to send END: %w", err)
	}

	return pending.frames.Chan(), nil
}

// noPeerInvoker is a no-op PeerInvoker that always returns an error
type noPeerInvoker struct{}

func (n *noPeerInvoker) Invoke(capUrn string, arguments []cap.CapArgumentValue) (<-chan Frame, error) {
	return nil, errors.New("peer invocation not supported in this context")
}

// Limits returns the current protocol limits
func (pr *CartridgeRuntime) Limits() Limits {
	pr.mu.RLock()
	defer pr.mu.RUnlock()
	return pr.limits
}

// buildPayloadFromStreamingReader builds CBOR payload from streaming reader (testable version).
//
// This simulates the CBOR chunked request flow for CLI piped stdin:
// - Pure binary chunks from reader
// - Accumulated in chunks (respecting max_chunk size)
// - Built into CBOR arguments array (same format as CBOR mode)
//
// This makes all 4 modes use the SAME payload format:
// - CLI file path → read file → payload
// - CLI piped binary → chunk reader → payload
// - CBOR chunked → payload
// - CBOR file path → auto-convert → payload
func (pr *CartridgeRuntime) buildPayloadFromStreamingReader(capDef *cap.Cap, reader io.Reader, maxChunk int) ([]byte, error) {
	// Accumulate chunks
	var chunks [][]byte
	totalBytes := 0

	for {
		buffer := make([]byte, maxChunk)
		n, err := reader.Read(buffer)
		if n > 0 {
			buffer = buffer[:n]
			chunks = append(chunks, buffer)
			totalBytes += n
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}

	// Concatenate chunks
	completePayload := make([]byte, 0, totalBytes)
	for _, chunk := range chunks {
		completePayload = append(completePayload, chunk...)
	}

	// Build CBOR arguments array (same format as CBOR mode)
	capUrn, err := urn.NewCapUrnFromString(capDef.UrnString())
	if err != nil {
		return nil, fmt.Errorf("invalid cap URN: %w", err)
	}
	expectedMediaUrn := capUrn.InSpec()

	arg := cap.CapArgumentValue{
		MediaUrn: expectedMediaUrn,
		Value:    completePayload,
	}

	// Encode as CBOR array
	cborArgs := []interface{}{
		map[string]interface{}{
			"media_urn": arg.MediaUrn,
			"value":     arg.Value,
		},
	}

	payload, err := cborlib.Marshal(cborArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to encode CBOR payload: %w", err)
	}

	return payload, nil
}

// buildPayloadFromCLI builds the raw CBOR arguments payload from CLI args.
//
// Mirrors capdag/src/bifaci/cartridge_runtime.rs::build_payload_from_cli.
//
// File-path values stay as raw path/glob strings here — file reading and
// glob expansion happen later in extractEffectivePayload (after CLI-mode
// foreach iteration via buildCliForeachIterations).
func (pr *CartridgeRuntime) buildPayloadFromCLI(capDef *cap.Cap, cliArgs []string) ([]byte, error) {
	// Check for stdin data if cap accepts stdin.
	// Non-blocking check - if no data ready immediately, returns nil.
	var stdinData []byte
	if capDef.AcceptsStdin() {
		var err error
		stdinData, err = pr.readStdinIfAvailable()
		if err != nil {
			return nil, fmt.Errorf("failed to read stdin: %w", err)
		}
	}

	var arguments []cap.CapArgumentValue

	// Process each cap argument
	for i := range capDef.Args {
		argDef := &capDef.Args[i]

		value, cameFromStdin, err := pr.extractArgValue(argDef, cliArgs, stdinData)
		if err != nil {
			return nil, err
		}

		if value != nil {
			// Determine media_urn: if value came from stdin source, use stdin's media_urn.
			// Otherwise use arg's media_urn as-is (file-path conversion happens later).
			mediaUrn := argDef.MediaUrn
			if cameFromStdin {
				for j := range argDef.Sources {
					if argDef.Sources[j].Stdin != nil {
						mediaUrn = *argDef.Sources[j].Stdin
						break
					}
				}
			}
			arguments = append(arguments, cap.CapArgumentValue{
				MediaUrn: mediaUrn,
				Value:    value,
			})
		} else if argDef.Required {
			return nil, fmt.Errorf("Required argument '%s' not provided", argDef.MediaUrn)
		}
	}

	// If no arguments are defined but stdin data exists, use it as raw payload.
	if len(capDef.Args) == 0 {
		if stdinData != nil {
			return stdinData, nil
		}
		return []byte{}, nil
	}

	// Build CBOR arguments array (same format as CBOR mode)
	if len(arguments) > 0 {
		cborArgs := make([]interface{}, len(arguments))
		for i, arg := range arguments {
			cborArgs[i] = map[string]interface{}{
				"media_urn": arg.MediaUrn,
				"value":     arg.Value,
			}
		}
		payload, err := cborlib.Marshal(cborArgs)
		if err != nil {
			return nil, fmt.Errorf("Failed to encode CBOR payload: %w", err)
		}
		return payload, nil
	}

	return []byte{}, nil
}

// extractArgValue extracts a single argument value from CLI args or stdin.
// Handles automatic file-path to bytes conversion when appropriate.
// extractArgValue extracts a single argument value from CLI args or stdin.
//
// Mirrors capdag/src/bifaci/cartridge_runtime.rs::extract_arg_value.
//
// Returns (value, cameFromStdin, error). RAW values only — file-path
// auto-conversion happens later in extractEffectivePayload, after CLI-mode
// foreach iteration.
func (pr *CartridgeRuntime) extractArgValue(argDef *cap.CapArg, cliArgs []string, stdinData []byte) ([]byte, bool, error) {
	for i := range argDef.Sources {
		source := &argDef.Sources[i]

		if source.CliFlag != nil {
			if value, found := pr.getCliFlagValue(cliArgs, *source.CliFlag); found {
				return []byte(value), false, nil
			}
		} else if source.Position != nil {
			positional := pr.getPositionalArgs(cliArgs)
			if *source.Position < len(positional) {
				return []byte(positional[*source.Position]), false, nil
			}
		} else if source.Stdin != nil {
			if stdinData != nil && len(stdinData) > 0 {
				return stdinData, true, nil
			}
		}
	}

	// Try default value.
	//
	// The wire contract for an arg stream is "bytes of the typed
	// media URN". For a `media:enc=utf8`-shaped arg that's plain
	// UTF-8 text — NOT a JSON-encoded form. A naive `json.Marshal`
	// of the `RawMessage` would corrupt every string default by
	// keeping the surrounding `"…"` quotes, which the handler's
	// UTF-8 decode would surface as a literal quoted string and
	// downstream parsers (model-spec, system-prompt, etc.) would
	// silently choke. Encode each scalar as its lexical wire form
	// matching exactly what the same value typed at the CLI flag
	// would produce. Composite defaults (array, object) ARE JSON
	// on the wire by design and pass through unchanged.
	if argDef.DefaultValue != nil {
		raw, err := json.Marshal(argDef.DefaultValue)
		if err != nil {
			return nil, false, fmt.Errorf("failed to encode default value as JSON: %w", err)
		}
		// Peek the first non-whitespace byte of the canonical JSON
		// encoding to dispatch to the wire form.
		// We also trim trailing whitespace so a number/bool default
		// with stray formatting becomes a clean lexical token on
		// the wire.
		stripped := raw
		for len(stripped) > 0 {
			c := stripped[0]
			if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
				stripped = stripped[1:]
				continue
			}
			break
		}
		for len(stripped) > 0 {
			c := stripped[len(stripped)-1]
			if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
				stripped = stripped[:len(stripped)-1]
				continue
			}
			break
		}
		if len(stripped) == 0 {
			// Whitespace-only or empty default — treat as
			// "no default supplied".
			return nil, false, nil
		}
		switch stripped[0] {
		case '"':
			// String value. JSON-decode to recover the un-quoted
			// text and emit raw UTF-8 bytes.
			var s string
			if err := json.Unmarshal(raw, &s); err != nil {
				return nil, false, fmt.Errorf("failed to decode string default: %w", err)
			}
			return []byte(s), false, nil
		case '{', '[':
			// Object / array — composite default, stays JSON on
			// the wire.
			return raw, false, nil
		case 'n':
			// `null` — semantically equivalent to "no default
			// supplied". Emit empty bytes; mirrors the Rust
			// runtime's null arm.
			return []byte{}, false, nil
		default:
			// Number, `true`, `false`. JSON's lexical form for
			// these matches the CLI/text wire form; pass
			// through unchanged. Trim leading/trailing whitespace
			// so the caller sees a clean lexical token.
			return stripped, false, nil
		}
	}

	return nil, false, nil
}

// getCliFlagValue gets the value for a CLI flag (e.g., --model "value")
func (pr *CartridgeRuntime) getCliFlagValue(args []string, flag string) (string, bool) {
	for i := 0; i < len(args); i++ {
		if args[i] == flag {
			if i+1 < len(args) {
				return args[i+1], true
			}
			return "", false
		}
		// Handle --flag=value format
		if len(args[i]) > len(flag) && args[i][:len(flag)] == flag && args[i][len(flag)] == '=' {
			return args[i][len(flag)+1:], true
		}
	}
	return "", false
}

// getPositionalArgs gets positional arguments (non-flag arguments)
func (pr *CartridgeRuntime) getPositionalArgs(args []string) []string {
	var positional []string
	skipNext := false

	for _, arg := range args {
		if skipNext {
			skipNext = false
			continue
		}
		if len(arg) > 0 && arg[0] == '-' {
			// This is a flag - skip its value too if not --flag=value format
			if !contains(arg, '=') {
				skipNext = true
			}
		} else {
			positional = append(positional, arg)
		}
	}
	return positional
}

// contains checks if a string contains a character
func contains(s string, c byte) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == c {
			return true
		}
	}
	return false
}

// readStdinIfAvailable reads piped stdin, or nil when there is none.
//
// Mirrors capdag/src/bifaci/cartridge_runtime.rs::read_piped_stdin, and the
// mirroring is the point: a character device means a terminal and so nothing
// piped; anything else is read to the end.
//
// This used to race. It read stdin on a goroutine and gave up after 100ms,
// calling that "no stdin data" — so whether a cartridge saw its input depended
// on whether the producer got its first bytes out inside a tenth of a second.
// A pipe fed by a slower process, a large file, or simply a loaded machine
// silently delivered nothing, and the cap then refused with a required
// argument missing that the caller had supplied. It passed constantly under
// test because a local `echo` is fast, which is the worst way for a race to
// behave.
//
// There is nothing to be non-blocking about: a cartridge invoked with stdin
// redirected is being given input, and one invoked from a terminal is not.
func (pr *CartridgeRuntime) readStdinIfAvailable() ([]byte, error) {
	stat, err := os.Stdin.Stat()
	if err != nil {
		return nil, err
	}

	// A character device is a terminal: nobody piped anything, and reading
	// would block on a person who is not there to type.
	if (stat.Mode() & os.ModeCharDevice) != 0 {
		return nil, nil
	}

	data, err := io.ReadAll(os.Stdin)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}
	return data, nil
}

// containsAny checks if string contains any of the given characters
func containsAny(s string, chars string) bool {
	for i := 0; i < len(s); i++ {
		for j := 0; j < len(chars); j++ {
			if s[i] == chars[j] {
				return true
			}
		}
	}
	return false
}

// ============================================================================
// Stream Helper Functions
// ============================================================================

// CollectStreams collects each stream individually into a slice of (mediaUrn, bytes) pairs.
// Each stream's bytes are accumulated separately — NOT concatenated.
// Use FindStream() helpers to retrieve args by URN pattern matching.
func CollectStreams(frames <-chan Frame) ([]struct {
	MediaUrn string
	Data     []byte
}, error) {
	streams := make(map[string]struct {
		MediaUrn string
		Chunks   [][]byte
	})
	var result []struct {
		MediaUrn string
		Data     []byte
	}

	for frame := range frames {
		switch frame.FrameType {
		case FrameTypeStreamStart:
			if frame.StreamId != nil && frame.MediaUrn != nil {
				// Refuse buffering an unbounded stream (protocol v4, L16)
				// BEFORE accumulating any of its chunks.
				if frame.IsUnbounded() {
					return nil, errStreamUnbounded("CollectStreams")
				}
				streams[*frame.StreamId] = struct {
					MediaUrn string
					Chunks   [][]byte
				}{MediaUrn: *frame.MediaUrn, Chunks: [][]byte{}}
			}

		case FrameTypeChunk:
			// Verify checksum (protocol v2 integrity check)
			if err := VerifyChunkChecksum(&frame); err != nil {
				return nil, fmt.Errorf("corrupted data: %w", err)
			}
			if frame.StreamId != nil {
				if stream, ok := streams[*frame.StreamId]; ok {
					stream.Chunks = append(stream.Chunks, frame.Payload)
					streams[*frame.StreamId] = stream
				}
			}

		case FrameTypeStreamEnd:
			if frame.StreamId != nil {
				if stream, ok := streams[*frame.StreamId]; ok {
					var combined []byte
					for _, chunk := range stream.Chunks {
						combined = append(combined, chunk...)
					}
					result = append(result, struct {
						MediaUrn string
						Data     []byte
					}{MediaUrn: stream.MediaUrn, Data: combined})
					delete(streams, *frame.StreamId)
				}
			}

		case FrameTypeEnd:
			return result, nil

		case FrameTypeErr:
			// Structural receipt (docs/failure-taxonomy.md): code, class,
			// and message survive as a RemoteError, never prose.
			return nil, errorFromErrFrame(&frame)
		}
	}

	return nil, ErrAbandoned
}

// FindStream finds a stream's bytes by exact URN equivalence.
// Uses MediaUrn.IsEquivalent() — matches only if both URNs have the
// exact same tag set (order-independent).
func FindStream(streams []struct {
	MediaUrn string
	Data     []byte
}, mediaUrn string) ([]byte, error) {
	targetUrn, err := urn.NewMediaUrnFromString(mediaUrn)
	if err != nil {
		return nil, err
	}

	for _, stream := range streams {
		streamUrn, err := urn.NewMediaUrnFromString(stream.MediaUrn)
		if err != nil {
			continue
		}
		// Use IsEquivalent: both URNs are concrete, exact tag-set match required
		if targetUrn.IsEquivalent(streamUrn) {
			return stream.Data, nil
		}
	}

	return nil, nil
}

// FindStreamStr is like FindStream but returns a UTF-8 string.
func FindStreamStr(streams []struct {
	MediaUrn string
	Data     []byte
}, mediaUrn string) (string, error) {
	data, err := FindStream(streams, mediaUrn)
	if err != nil {
		return "", err
	}
	if data == nil {
		return "", nil
	}
	return string(data), nil
}

// RequireStream is like FindStream but fails hard if not found.
func RequireStream(streams []struct {
	MediaUrn string
	Data     []byte
}, mediaUrn string) ([]byte, error) {
	data, err := FindStream(streams, mediaUrn)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, fmt.Errorf("missing required arg: %s", mediaUrn)
	}
	return data, nil
}

// RequireStreamStr is like RequireStream but returns a UTF-8 string.
func RequireStreamStr(streams []struct {
	MediaUrn string
	Data     []byte
}, mediaUrn string) (string, error) {
	data, err := RequireStream(streams, mediaUrn)
	if err != nil {
		return "", err
	}
	return string(data), nil
}
