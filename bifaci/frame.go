package bifaci

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	model "github.com/machinefabric/capdag-go/formal"
)

// Protocol version 6: the host tells its cartridges what they may do with a
// Policy frame (15), sent after the handshake and on every change. It keeps
// version 5's streams per declared output (key 21), explicit handler
// capacity, strict diagnostic attribution, credit-based flow control and
// terminal metadata. Every other version is rejected during handshake.
const ProtocolVersion uint8 = 6

// Default maximum frame size (3.5 MB) - safe margin below 3.75MB limit
// Larger payloads automatically use CHUNK frames
const DefaultMaxFrame int = 3_670_016

// Default maximum chunk size (256 KB)
const DefaultMaxChunk int = 262_144

// Hard limit on frame size (16 MB) - prevents DoS
const MaxFrameHardLimit int = 16_777_216

// FrameType represents the type of CBOR frame. The constants' values are
// identities, not wire numbers: a frame type's wire number is the proved
// model's (FrameType.Code and FrameTypeOfCode, model.go).
type FrameType uint8

const (
	FrameTypeHello FrameType = iota
	FrameTypeReq
	FrameTypeChunk
	FrameTypeEnd
	FrameTypeLog
	FrameTypeErr
	FrameTypeHeartbeat
	// FrameTypeStreamStart announces a new stream for a request (multiplexed streaming).
	FrameTypeStreamStart
	// FrameTypeStreamEnd ends a specific stream (multiplexed streaming).
	FrameTypeStreamEnd
	// FrameTypeRelayNotify is the relay capability advertisement (slave → master).
	FrameTypeRelayNotify
	// FrameTypeRelayState carries relay host system resources + cap demands (master → slave).
	FrameTypeRelayState
	// FrameTypeCancel cancels a running request.
	FrameTypeCancel
	// FrameTypeCredit grants per-stream flow-control credit (L9/L10).
	// Non-flow (see IsFlowFrame): bypasses seq assignment and the reorder buffer.
	FrameTypeCredit
	// FrameTypeCloseStream closes a request's live input stream(s) — the
	// tap-off (15.2 §Runs Stop). The receiving runtime closes the request's
	// open feed taps; the request drains and ends NATURALLY with END and
	// complete outputs. Not a cancel: host-side request state is untouched.
	// StreamId names one stream; absent means every live feed the request holds.
	FrameTypeCloseStream
	// FrameTypePolicy says what the host allows its cartridges to do, as it
	// stands now (12.2 §Policy): host → cartridge only, after the handshake
	// and on every change. Non-flow, id 0; meta.network is required.
	FrameTypePolicy
)

// FrameTypeAll is all variants, for counter arrays and snapshot
// serialization (matches Rust FrameType::ALL).
var FrameTypeAll = []FrameType{
	FrameTypeHello,
	FrameTypeReq,
	FrameTypeChunk,
	FrameTypeEnd,
	FrameTypeLog,
	FrameTypeErr,
	FrameTypeHeartbeat,
	FrameTypeStreamStart,
	FrameTypeStreamEnd,
	FrameTypeRelayNotify,
	FrameTypeRelayState,
	FrameTypeCancel,
	FrameTypeCredit,
	FrameTypeCloseStream,
	FrameTypePolicy,
}

// AsStr returns the stable snake_case name (the snapshot contract for
// mirrors and traces). (matches Rust FrameType::as_str)
func (ft FrameType) AsStr() string {
	switch ft {
	case FrameTypeHello:
		return "hello"
	case FrameTypeReq:
		return "req"
	case FrameTypeChunk:
		return "chunk"
	case FrameTypeEnd:
		return "end"
	case FrameTypeLog:
		return "log"
	case FrameTypeErr:
		return "err"
	case FrameTypeHeartbeat:
		return "heartbeat"
	case FrameTypeStreamStart:
		return "stream_start"
	case FrameTypeStreamEnd:
		return "stream_end"
	case FrameTypeRelayNotify:
		return "relay_notify"
	case FrameTypeRelayState:
		return "relay_state"
	case FrameTypeCancel:
		return "cancel"
	case FrameTypeCloseStream:
		return "close_stream"
	case FrameTypeCredit:
		return "credit"
	case FrameTypePolicy:
		return "policy"
	default:
		panic(fmt.Sprintf("BUG: FrameType %d not covered by AsStr", uint8(ft)))
	}
}

// String returns the frame type name
func (ft FrameType) String() string {
	switch ft {
	case FrameTypeReq:
		return "REQ"
	case FrameTypeChunk:
		return "CHUNK"
	case FrameTypeEnd:
		return "END"
	case FrameTypeErr:
		return "ERR"
	case FrameTypeLog:
		return "LOG"
	case FrameTypeHeartbeat:
		return "HEARTBEAT"
	case FrameTypeHello:
		return "HELLO"
	case FrameTypeStreamStart:
		return "STREAM_START"
	case FrameTypeStreamEnd:
		return "STREAM_END"
	case FrameTypeRelayNotify:
		return "RELAY_NOTIFY"
	case FrameTypeRelayState:
		return "RELAY_STATE"
	case FrameTypeCancel:
		return "CANCEL"
	case FrameTypeCloseStream:
		return "CLOSE_STREAM"
	case FrameTypeCredit:
		return "CREDIT"
	case FrameTypePolicy:
		return "POLICY"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", ft)
	}
}

// CreditDirection identifies which side's stream a CREDIT frame credits
// (L11 routing discriminator). Request credits a request-direction stream
// (arguments flowing toward the handler): the grant travels toward the
// REQUESTER. Response credits a response-direction stream (results flowing
// back to the caller): the grant travels toward the HANDLER. Required on
// every CREDIT frame — (xid, rid) alone cannot disambiguate direction when
// both sides of a relay hop share the same request/routing id.
// (matches Rust CreditDirection)
type CreditDirection uint8

const (
	CreditDirectionRequest CreditDirection = iota
	CreditDirectionResponse
)

// String returns the wire string name ("request"/"response"), matching Rust's
// CreditDirection::as_str.
func (d CreditDirection) String() string {
	switch d {
	case CreditDirectionRequest:
		return "request"
	case CreditDirectionResponse:
		return "response"
	default:
		return "unknown"
	}
}

// CreditDirectionFromString parses a CreditDirection from its wire string name.
// Returns false if the string is not a recognized direction (matches Rust
// CreditDirection::from_str_name).
func CreditDirectionFromString(s string) (CreditDirection, bool) {
	switch s {
	case "request":
		return CreditDirectionRequest, true
	case "response":
		return CreditDirectionResponse, true
	default:
		return 0, false
	}
}

// MessageId represents a unique message identifier (either UUID or uint64)
type MessageId struct {
	uuidBytes []byte  // 16 bytes for UUID variant
	uintValue *uint64 // For uint variant
}

// NewMessageIdFromUuid creates a MessageId from UUID bytes
func NewMessageIdFromUuid(uuidBytes []byte) (MessageId, error) {
	if len(uuidBytes) != 16 {
		return MessageId{}, errors.New("UUID must be exactly 16 bytes")
	}
	return MessageId{uuidBytes: uuidBytes}, nil
}

// NewMessageIdFromUuidString creates a MessageId from a UUID string.
func NewMessageIdFromUuidString(value string) (MessageId, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return MessageId{}, err
	}
	bytes, err := id.MarshalBinary()
	if err != nil {
		return MessageId{}, err
	}
	return MessageId{uuidBytes: bytes}, nil
}

// NewMessageIdFromUint creates a MessageId from a uint64
func NewMessageIdFromUint(value uint64) MessageId {
	return MessageId{uintValue: &value}
}

// NewMessageIdRandom creates a random UUID-based MessageId
func NewMessageIdRandom() MessageId {
	id := uuid.New()
	bytes, _ := id.MarshalBinary()
	return MessageId{uuidBytes: bytes}
}

// NewMessageIdDefault creates a default MessageId.
// Default MessageIds are UUID-based, matching the reference implementation.
func NewMessageIdDefault() MessageId {
	return NewMessageIdRandom()
}

// IsUuid returns true if this is a UUID-based ID
func (m MessageId) IsUuid() bool {
	return m.uuidBytes != nil
}

// ToUuidString returns UUID string representation (empty if uint variant)
func (m MessageId) ToUuidString() string {
	if m.uuidBytes != nil {
		id, err := uuid.FromBytes(m.uuidBytes)
		if err == nil {
			return id.String()
		}
	}
	return ""
}

// ToString returns string representation for both UUID and uint variants
func (m MessageId) ToString() string {
	if m.uuidBytes != nil {
		return m.ToUuidString()
	}
	if m.uintValue != nil {
		return fmt.Sprintf("%d", *m.uintValue)
	}
	return "0"
}

// AsBytes returns bytes for comparison
func (m MessageId) AsBytes() []byte {
	if m.uuidBytes != nil {
		return m.uuidBytes
	}
	if m.uintValue != nil {
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, *m.uintValue)
		return buf
	}
	return make([]byte, 8)
}

// Equals checks if two MessageIds are equal
func (m MessageId) Equals(other MessageId) bool {
	// Both UUID
	if m.uuidBytes != nil && other.uuidBytes != nil {
		return string(m.uuidBytes) == string(other.uuidBytes)
	}
	// Both uint
	if m.uintValue != nil && other.uintValue != nil {
		return *m.uintValue == *other.uintValue
	}
	// Different types
	return false
}

// Frame represents a CBOR protocol frame
// This structure MUST match the Rust Frame structure exactly
type Frame struct {
	Version     uint8                  // Protocol version (always ProtocolVersion)
	FrameType   FrameType              // Frame type discriminator
	Id          MessageId              // Message ID for correlation (request ID)
	StreamId    *string                // Stream ID for multiplexed streams (used in STREAM_START, CHUNK, STREAM_END)
	MediaUrn    *string                // Media URN for stream type identification (used in STREAM_START)
	Seq         uint64                 // Sequence number within a stream
	ContentType *string                // Content type of payload (MIME-like)
	Meta        map[string]interface{} // Metadata map (for ERR/LOG data, HELLO limits, etc.)
	Payload     []byte                 // Binary payload
	Len         *uint64                // Total length for chunked transfers (first chunk only)
	Offset      *uint64                // Byte offset in chunked stream
	Eof         *bool                  // End of stream marker
	Cap         *string                // Cap URN (for REQ frames)
	RoutingId   *MessageId             // Routing ID for relay (optional)
	ChunkIndex  *uint64                // Chunk index within stream (REQUIRED for CHUNK frames)
	ChunkCount  *uint64                // Total chunk count (REQUIRED for STREAM_END frames)
	Checksum    *uint64                // Payload checksum (FNV-1a hash, REQUIRED for CHUNK frames)
	IsSequence  *bool                  // Whether producer used emit_list_item (true) or write (false)
	ForceKill   *bool                  // Whether Cancel should force-kill the cartridge process
	Credit      *uint64                // Flow-control credit grant in CHUNK units (CREDIT frames only, protocol v4)
	// Unbounded marks a STREAM_START whose stream makes no length promise: its
	// STREAM_END may omit chunk_count and receivers must consume it
	// incrementally, never buffering to completion. Present on STREAM_START
	// frames only (L16; key 20).
	Unbounded *bool
	// Output says which output of the cap this response stream is, when it is
	// not the main one: that output's media URN. The stream of a cap's MAIN
	// output (the one the cap URN's `out=` states) carries none — it is the
	// cap's answer, and whoever asked knows what they asked for without the
	// cap's definition. A request stream is an argument and carries none
	// either. MediaUrn says what the data is; two outputs may carry one type,
	// and this says which of them the stream is. STREAM_START only (key 21).
	Output *string
}

// CancelReason is WHY a request is being cancelled — the attribution a Cancel
// frame carries in its Meta, in the SAME vocabulary as an ERR frame (code,
// attribution_class, message; docs/failure-taxonomy.md). Every part is
// optional: an unattributed Cancel still cancels. (matches Rust CancelReason)
type CancelReason struct {
	// Class is whose decision/fault the cancellation is: user for an
	// operator's cancel, the ORIGINATING failure's class for a collateral
	// teardown, environment/resource for a host's own abort. nil = unattributed.
	Class *AttributionClass
	// Code is the terminal code the request ends with (CANCELLED,
	// ABORTED_COLLATERAL, ABORTED, …). nil = CANCELLED.
	Code *string
	// Message is the human reason: the failed step, the host's reason.
	Message *string
	// ForceKill kills the cartridge process instead of cancelling cooperatively.
	ForceKill bool
}

const (
	// CancelCodeCancelled is the terminal code of a cancel attributed to the operator.
	CancelCodeCancelled = "CANCELLED"
	// CancelCodeAbortedCollateral is the terminal code of a cancel that is collateral of a failure elsewhere in the run.
	CancelCodeAbortedCollateral = "ABORTED_COLLATERAL"
	// CancelCodeAborted is the terminal code of a cancel the host decided on its own.
	CancelCodeAborted = "ABORTED"
)

func cancelStr(s string) *string { return &s }

// UnattributedCancelReason cancels, and its terminal says only that.
func UnattributedCancelReason(forceKill bool) CancelReason { return CancelReason{ForceKill: forceKill} }

// UserCancelReason is the operator's cancel — the one reason that reads "cancelled".
func UserCancelReason(forceKill bool) CancelReason {
	class := AttributionClassUser
	return CancelReason{Class: &class, Code: cancelStr(CancelCodeCancelled), Message: cancelStr("Cancelled by user"), ForceKill: forceKill}
}

// CollateralCancelReason: another step of the same run failed; the cancel
// carries THAT failure's class and names it.
func CollateralCancelReason(class AttributionClass, detail string) CancelReason {
	return CancelReason{Class: &class, Code: cancelStr(CancelCodeAbortedCollateral), Message: cancelStr(detail)}
}

// HostCancelReason: the host aborted the run for a reason of its own; class is
// the host's attribution of that reason (stale → environment, memory
// pressure → resource).
func HostCancelReason(class AttributionClass, detail string, forceKill bool) CancelReason {
	return CancelReason{Class: &class, Code: cancelStr(CancelCodeAborted), Message: cancelStr(detail), ForceKill: forceKill}
}

// IsUser reports whether this reason is the operator's own cancel.
func (r CancelReason) IsUser() bool { return r.Class != nil && *r.Class == AttributionClassUser }

// TerminalCode is the terminal ERR code a request cancelled under this reason ends with.
func (r CancelReason) TerminalCode() string {
	if r.Code != nil {
		return *r.Code
	}
	return CancelCodeCancelled
}

// TerminalClass is the terminal ERR class: the reason's own, or internal when
// none was declared (unclassified means "ours").
func (r CancelReason) TerminalClass() AttributionClass {
	if r.Class != nil {
		return *r.Class
	}
	return AttributionClassInternal
}

// TerminalMessage is the terminal ERR message for a request cancelled under
// this reason. (matches Rust CancelReason::terminal_message)
func (r CancelReason) TerminalMessage() string {
	switch {
	case r.Code == nil && r.Message != nil:
		return "Request cancelled: " + *r.Message
	case r.Code == nil:
		return "Request cancelled"
	case *r.Code == CancelCodeAbortedCollateral && r.Message != nil:
		return "Request aborted as collateral of a failure elsewhere in the run: " + *r.Message
	case *r.Code == CancelCodeAbortedCollateral:
		return "Request aborted as collateral of a failure elsewhere in the run"
	case *r.Code == CancelCodeAborted && r.Message != nil:
		return "Request aborted by the host: " + *r.Message
	case *r.Code == CancelCodeAborted:
		return "Request aborted by the host"
	case *r.Code == CancelCodeCancelled && r.Message != nil:
		return *r.Message
	case r.Message != nil:
		return *r.Code + ": " + *r.Message
	default:
		return "Request cancelled (" + *r.Code + ")"
	}
}

// Equal compares two reasons by value.
func (r CancelReason) Equal(o CancelReason) bool {
	eqStr := func(a, b *string) bool { return (a == nil && b == nil) || (a != nil && b != nil && *a == *b) }
	eqClass := func(a, b *AttributionClass) bool {
		return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
	}
	return r.ForceKill == o.ForceKill && eqStr(r.Code, o.Code) && eqStr(r.Message, o.Message) && eqClass(r.Class, o.Class)
}

// CancelReason returns the reason a Cancel frame carries (ok=false for a
// non-Cancel frame). Read from Meta exactly as an ERR's attribution is; a
// Cancel with no Meta is an unattributed cancel, never an error.
func (f *Frame) CancelReason() (CancelReason, bool) {
	if f.FrameType != FrameTypeCancel {
		return CancelReason{}, false
	}
	r := CancelReason{}
	if f.ForceKill != nil {
		r.ForceKill = *f.ForceKill
	}
	text := func(key string) *string {
		if f.Meta == nil {
			return nil
		}
		if s, ok := f.Meta[key].(string); ok && s != "" {
			return cancelStr(s)
		}
		return nil
	}
	r.Code = text("code")
	r.Message = text("message")
	if token := text("attribution_class"); token != nil {
		if class, ok := AttributionClassFromWire(*token); ok {
			r.Class = &class
		}
	}
	return r, true
}

// New creates a new frame with required fields (matches Rust Frame::new)
func newFrame(frameType FrameType, id MessageId) *Frame {
	return &Frame{
		Version:   ProtocolVersion,
		FrameType: frameType,
		Id:        id,
		Seq:       0,
	}
}

// NewReq creates a REQ frame (matches Rust Frame::req)
func NewReq(id MessageId, capUrn string, payload []byte, contentType string) *Frame {
	frame := newFrame(FrameTypeReq, id)
	frame.Cap = &capUrn
	frame.Payload = payload
	frame.ContentType = &contentType
	return frame
}

// NewChunk creates a CHUNK frame for multiplexed streaming.
// Each chunk belongs to a specific stream within a request.
//
// Arguments:
//   - reqId: The request ID this chunk belongs to
//   - streamId: The stream ID this chunk belongs to
//   - seq: Sequence number within the stream
//   - payload: Chunk data
//
// (matches Rust Frame::chunk)
func NewChunk(reqId MessageId, streamId string, seq uint64, payload []byte, chunkIndex uint64, checksum uint64) *Frame {
	frame := newFrame(FrameTypeChunk, reqId)
	frame.StreamId = &streamId
	frame.Seq = seq
	frame.Payload = payload
	frame.ChunkIndex = &chunkIndex
	frame.Checksum = &checksum
	return frame
}

// NewChunkWithOffset creates a CHUNK frame with byte offset metadata.
// Offset is set on all chunks. Len is set only on the first chunk (chunkIndex == 0).
// Eof is set only when isLast is true.
func NewChunkWithOffset(
	reqId MessageId,
	streamId string,
	seq uint64,
	payload []byte,
	offset uint64,
	totalLen *uint64,
	isLast bool,
	chunkIndex uint64,
	checksum uint64,
) *Frame {
	frame := NewChunk(reqId, streamId, seq, payload, chunkIndex, checksum)
	frame.Offset = &offset
	if chunkIndex == 0 {
		frame.Len = totalLen
	}
	if isLast {
		eof := true
		frame.Eof = &eof
	}
	return frame
}

// NewStreamStart creates a STREAM_START frame to announce a new stream.
//
// Arguments:
//   - reqId: The request ID this stream belongs to
//   - streamId: Unique ID for this stream (UUID generated by sender)
//   - mediaUrn: Media URN identifying the stream's data type
//   - isSequence: Whether the producer uses emit_list_item (true) or write (false); nil if unknown
//
// (matches Rust Frame::stream_start)
func NewStreamStart(reqId MessageId, streamId string, mediaUrn string, isSequence *bool) *Frame {
	frame := newFrame(FrameTypeStreamStart, reqId)
	frame.StreamId = &streamId
	frame.MediaUrn = &mediaUrn
	frame.IsSequence = isSequence
	return frame
}

// NewStreamEnd creates a STREAM_END frame to end a specific stream.
// After this, any CHUNK for this streamId is a fatal protocol error.
//
// Arguments:
//   - reqId: The request ID this stream belongs to
//   - streamId: The stream being ended
//   - chunkCount: Total number of chunks sent in this stream (by source's reckoning)
//
// (matches Rust Frame::stream_end)
func NewStreamEnd(reqId MessageId, streamId string, chunkCount uint64) *Frame {
	frame := newFrame(FrameTypeStreamEnd, reqId)
	frame.StreamId = &streamId
	frame.ChunkCount = &chunkCount
	return frame
}

// NewStreamStartUnbounded creates a STREAM_START frame for an UNBOUNDED
// stream — one that makes no length promise. Its STREAM_END may omit
// chunk_count, and receivers must consume it incrementally (never buffer to
// completion). (matches Rust Frame::stream_start_unbounded)
func NewStreamStartUnbounded(reqId MessageId, streamId string, mediaUrn string, isSequence *bool) *Frame {
	frame := NewStreamStart(reqId, streamId, mediaUrn, isSequence)
	unbounded := true
	frame.Unbounded = &unbounded
	return frame
}

// ForOutput marks this STREAM_START as the stream of an output other than the
// cap's main one: the output `output` identifies (that output's media URN).
// (matches Rust Frame::for_output)
func (f *Frame) ForOutput(output string) *Frame {
	f.Output = &output
	return f
}

// OutputUrn returns the output this STREAM_START names. None on the main
// output's stream and on a request stream. (matches Rust Frame::output_urn)
func (f *Frame) OutputUrn() (string, bool) {
	if f.Output == nil {
		return "", false
	}
	return *f.Output, true
}

// IsUnbounded reports whether this STREAM_START announces an unbounded
// stream. Absent flag means bounded. (matches Rust Frame::is_unbounded)
func (f *Frame) IsUnbounded() bool {
	return f.Unbounded != nil && *f.Unbounded
}

// NewStreamEndUnbounded creates a STREAM_END frame for an unbounded stream —
// no chunk_count promise. Valid only for streams announced with
// NewStreamStartUnbounded. (matches Rust Frame::stream_end_unbounded)
func NewStreamEndUnbounded(reqId MessageId, streamId string) *Frame {
	frame := newFrame(FrameTypeStreamEnd, reqId)
	frame.StreamId = &streamId
	return frame
}

// NewEnd creates an END frame (matches Rust Frame::end)
func NewEnd(id MessageId, payload []byte) *Frame {
	frame := newFrame(FrameTypeEnd, id)
	if payload != nil {
		frame.Payload = payload
	}
	eof := true
	frame.Eof = &eof
	return frame
}

// NewFrame creates a new frame with required fields (exported version).
func NewFrame(frameType FrameType, id MessageId) *Frame {
	return newFrame(frameType, id)
}

// DefaultFrame creates the documented default frame shape: a REQ frame with a default MessageId.
func DefaultFrame() *Frame {
	return newFrame(FrameTypeReq, NewMessageIdDefault())
}

// EndOk creates an END frame with exit_code=0 (success).
func EndOk(id MessageId, finalPayload []byte) *Frame {
	frame := newFrame(FrameTypeEnd, id)
	if finalPayload != nil {
		frame.Payload = finalPayload
	}
	eof := true
	frame.Eof = &eof
	frame.Meta = map[string]interface{}{"exit_code": int64(0)}
	return frame
}

// EndOkWith creates an END frame with exit_code=0 (success) carrying terminal
// metadata. progress is the authoritative final progress value delivered with
// the terminal frame itself (so it can never race it); message is an optional
// final status message. A successful END without an explicit progress reads
// as 1.0 via FinalProgress. (matches Rust Frame::end_ok_with)
func EndOkWith(id MessageId, finalPayload []byte, progress *float64, message *string) *Frame {
	frame := EndOk(id, finalPayload)
	if progress != nil {
		frame.Meta["progress"] = *progress
	}
	if message != nil {
		frame.Meta["message"] = *message
	}
	return frame
}

// FinalProgress reads the final progress from an END frame's terminal
// metadata. Returns the explicit progress meta value when present; a
// successful END (exit_code=0) without an explicit value reads as 1.0.
// Non-END frames and unsuccessful ENDs without a value return nil.
// (matches Rust Frame::final_progress)
func (f *Frame) FinalProgress() *float64 {
	if f.FrameType != FrameTypeEnd {
		return nil
	}
	if f.Meta != nil {
		if v, ok := f.Meta["progress"]; ok {
			switch n := v.(type) {
			case float64:
				return &n
			case float32:
				p := float64(n)
				return &p
			case int64:
				p := float64(n)
				return &p
			case int:
				p := float64(n)
				return &p
			case uint64:
				p := float64(n)
				return &p
			}
		}
	}
	if code := f.ExitCode(); code != nil && *code == 0 {
		one := 1.0
		return &one
	}
	return nil
}

// FinalMessage reads the final status message from an END frame's terminal
// metadata. (matches Rust Frame::final_message)
func (f *Frame) FinalMessage() *string {
	if f.FrameType != FrameTypeEnd || f.Meta == nil {
		return nil
	}
	if s, ok := f.Meta["message"].(string); ok {
		return &s
	}
	return nil
}

// ExitCode returns the exit_code from the Meta map if present.
// Returns nil if Meta is nil or the key is absent.
func (f *Frame) ExitCode() *int64 {
	if f.Meta == nil {
		return nil
	}
	v, ok := f.Meta["exit_code"]
	if !ok {
		return nil
	}
	var code int64
	switch n := v.(type) {
	case int64:
		code = n
	case int:
		code = int64(n)
	case uint64:
		code = int64(n)
	case float64:
		code = int64(n)
	default:
		return nil
	}
	return &code
}

// NewCancelFrame creates a CANCEL frame targeting the given request ID for
// the given reason: the attribution (Meta code / attribution_class / message,
// each written only when present) and the force-kill flag. A Cancel built
// from UnattributedCancelReason carries no Meta and is still a cancel.
// (matches Rust Frame::cancel)
func NewCancelFrame(targetRid MessageId, reason CancelReason) *Frame {
	frame := newFrame(FrameTypeCancel, targetRid)
	forceKill := reason.ForceKill
	frame.ForceKill = &forceKill
	meta := map[string]interface{}{}
	if reason.Code != nil {
		meta["code"] = *reason.Code
	}
	if reason.Class != nil {
		meta["attribution_class"] = reason.Class.String()
	}
	if reason.Message != nil {
		meta["message"] = *reason.Message
	}
	if len(meta) > 0 {
		frame.Meta = meta
	}
	return frame
}

// NewCloseStreamFrame creates a CLOSE_STREAM frame — the tap-off for a
// request's live input (15.2 §Runs Stop). streamId names one stream; nil
// closes every live feed the request holds. The request is not cancelled: it
// drains and ends naturally. (matches Rust Frame::close_stream)
func NewCloseStreamFrame(targetRid MessageId, streamId *string) *Frame {
	frame := newFrame(FrameTypeCloseStream, targetRid)
	frame.StreamId = streamId
	return frame
}

// NewCredit creates a CREDIT frame granting per-stream flow-control credit to
// the sender of a stream (protocol v4).
//
// Arguments:
//   - targetRid: The request whose stream is being credited
//   - streamId: The stream being credited (nil credits the request's
//     sole/default stream)
//   - credits: Number of additional CHUNK frames the sender may emit
//   - direction: Which side's stream is being credited. Hosts route by
//     (rid, stream_id); the direction disambiguates which endpoint sent the
//     grant when both share the same rid across a relay hop.
//
// (matches Rust Frame::credit)
func NewCredit(targetRid MessageId, streamId *string, credits uint64, direction CreditDirection) *Frame {
	frame := newFrame(FrameTypeCredit, targetRid)
	frame.StreamId = streamId
	frame.Credit = &credits
	frame.Meta = map[string]interface{}{"credit_dir": direction.String()}
	return frame
}

// CreditCount reads the credit grant from a CREDIT frame. Returns nil for
// other frame types. (matches Rust Frame::credit_count)
func (f *Frame) CreditCount() *uint64 {
	if f.FrameType != FrameTypeCredit {
		return nil
	}
	return f.Credit
}

// CreditDirectionValue reads the direction of a CREDIT frame's grant. Returns
// nil for other frame types or a CREDIT frame without the mandatory direction
// (a protocol violation elsewhere validated). (matches Rust Frame::credit_direction)
func (f *Frame) CreditDirectionValue() *CreditDirection {
	if f.FrameType != FrameTypeCredit || f.Meta == nil {
		return nil
	}
	s, ok := f.Meta["credit_dir"].(string)
	if !ok {
		return nil
	}
	dir, ok := CreditDirectionFromString(s)
	if !ok {
		return nil
	}
	return &dir
}

// NewErr creates an ERR frame carrying the full failure identity:
// the emitter's machine-readable code (e.g. CONTEXT_OVERFLOW), the failure
// CLASS (whose problem it is — declared at the error's definition site, see
// AttributionClass), the human message, and — when the failure is attributed to
// a specific argument at the emit source — the media URN of that argument.
// ERR meta contract (docs/12.2 + docs/failure-taxonomy.md): "code" +
// "attribution_class" + "message", all text, plus an OPTIONAL "arg_urn" entry that is
// ABSENT when there is no attribution (never an empty string).
// (matches Rust Frame::err)
func NewErr(id MessageId, code string, class AttributionClass, message string, argUrn *string) *Frame {
	if strings.TrimSpace(code) == "" || strings.TrimSpace(message) == "" {
		panic("NewErr requires non-empty code and message")
	}
	if argUrn != nil && *argUrn == "" {
		panic("NewErr arg_urn must be non-empty when present")
	}
	frame := newFrame(FrameTypeErr, id)
	frame.Meta = map[string]interface{}{
		"code":              code,
		"attribution_class": class.String(),
		"message":           message,
	}
	if argUrn != nil {
		frame.Meta["arg_urn"] = *argUrn
	}
	return frame
}

// NewStreamErr is an ERR scoped to one stream of a request: the error of that
// stream alone, as a receiver hands it to a handler that reads raw frames when
// the stream breaks and the request goes on (L12). It names the stream in
// stream_id and is never written to the wire: a request's terminal ERR names
// no stream.
func NewStreamErr(id MessageId, streamId string, code string, message string) *Frame {
	frame := NewErr(id, code, AttributionClassInternal, message, nil)
	frame.StreamId = &streamId
	return frame
}

// ErrStream is the stream a stream-scoped ERR (NewStreamErr) breaks, and false
// for any other frame, a request's terminal ERR included.
func (f *Frame) ErrStream() (string, bool) {
	if f.FrameType != FrameTypeErr || f.StreamId == nil {
		return "", false
	}
	return *f.StreamId, true
}

// WithHint sets an ERR frame's hint: the next thing a person does about the
// failure, such as the command that installs what is missing. A hint is
// advice, not identity: it changes neither the code nor the class. The key is
// ABSENT when the emitter has none, never an empty string.
// (matches Rust Frame::with_hint)
func (f *Frame) WithHint(hint string) *Frame {
	if f.FrameType != FrameTypeErr {
		panic("only an ERR frame carries a hint")
	}
	if strings.TrimSpace(hint) == "" {
		panic("ERR hint must be non-empty when present")
	}
	if f.Meta == nil {
		f.Meta = map[string]interface{}{}
	}
	f.Meta["hint"] = hint
	return f
}

// NewLog creates a LOG frame (matches Rust Frame::log)
// level and message are stored in the Meta map
func NewLog(id MessageId, level string, class AttributionClass, message string, argUrn *string) *Frame {
	if strings.TrimSpace(level) == "" || strings.TrimSpace(message) == "" {
		panic("NewLog requires non-empty level and message")
	}
	if level == "progress" {
		panic("NewLog cannot create progress frames; use NewProgress")
	}
	if argUrn != nil && *argUrn == "" {
		panic("NewLog arg_urn must be non-empty when present")
	}
	frame := newFrame(FrameTypeLog, id)
	frame.Meta = map[string]interface{}{
		"level":             level,
		"attribution_class": class.String(),
		"message":           message,
	}
	if argUrn != nil {
		frame.Meta["arg_urn"] = *argUrn
	}
	return frame
}

// NewProgress creates a LOG frame with progress (0.0-1.0) and a human-readable status message.
// Uses level="progress" with an additional "progress" key in metadata.
func NewProgress(id MessageId, progress float32, message string) *Frame {
	frame := newFrame(FrameTypeLog, id)
	frame.Meta = map[string]interface{}{
		"level":    "progress",
		"message":  message,
		"progress": float64(progress),
	}
	return frame
}

// NewHeartbeat creates a HEARTBEAT frame (matches Rust Frame::heartbeat)
func NewHeartbeat(id MessageId) *Frame {
	return newFrame(FrameTypeHeartbeat, id)
}

// NewHello creates a HELLO frame for handshake (host side - no manifest).
// initialCredit is the proposed initial per-stream credit window (protocol v4);
// it is negotiated by the peer to the element-wise minimum, same as the other
// three limits. Matches Rust Frame::hello.
func NewHello(maxFrame, maxChunk, maxReorderBuffer, initialCredit int) *Frame {
	frame := newFrame(FrameTypeHello, MessageId{uintValue: new(uint64)})
	frame.Meta = map[string]interface{}{
		"max_frame":          maxFrame,
		"max_chunk":          maxChunk,
		"max_reorder_buffer": maxReorderBuffer,
		"initial_credit":     initialCredit,
		"version":            ProtocolVersion,
	}
	return frame
}

// NewHelloWithManifest creates a HELLO frame with manifest (cartridge side).
// initialCredit is the proposed initial per-stream credit window (protocol v4);
// it is negotiated by the peer to the element-wise minimum, same as the other
// three limits. poolStates is the cartridge's mandatory concurrency-pool
// state map (see pools.go). Matches Rust Frame::hello_with_manifest.
func NewHelloWithManifest(maxFrame, maxChunk, maxReorderBuffer, initialCredit int, manifest []byte, poolStates PoolStates) *Frame {
	frame := newFrame(FrameTypeHello, MessageId{uintValue: new(uint64)})
	frame.Meta = map[string]interface{}{
		"max_frame":          maxFrame,
		"max_chunk":          maxChunk,
		"max_reorder_buffer": maxReorderBuffer,
		"initial_credit":     initialCredit,
		"version":            ProtocolVersion,
		"manifest":           manifest,
		MetaPools:            EncodePoolStates(poolStates),
	}
	return frame
}

// PoolStateBytes extracts the JSON-encoded pool-state map carried in this
// frame's meta — present on the cartridge's HELLO and on every heartbeat
// reply. Returns nil when the frame carries no map; decoding is the
// caller's boundary and fails hard there. (matches Rust
// Frame::pool_state_bytes)
func (f *Frame) PoolStateBytes() []byte {
	if f.Meta == nil {
		return nil
	}
	if bytes, ok := f.Meta[MetaPools].([]byte); ok {
		return bytes
	}
	return nil
}

// DesiredCapacityBytes extracts the JSON-encoded desired-capacities map
// from a heartbeat PROBE's meta — the host delivering operator configured
// values. (matches Rust Frame::desired_capacity_bytes)
func (f *Frame) DesiredCapacityBytes() []byte {
	if f.FrameType != FrameTypeHeartbeat || f.Meta == nil {
		return nil
	}
	if bytes, ok := f.Meta[MetaDesiredCapacities].([]byte); ok {
		return bytes
	}
	return nil
}

// NewHeartbeatWithDesired creates a heartbeat PROBE carrying the operator's
// desired configured values (host→cartridge). The plain probe is
// NewHeartbeat. (matches Rust Frame::heartbeat_with_desired)
func NewHeartbeatWithDesired(id MessageId, desired DesiredCapacities) *Frame {
	frame := NewHeartbeat(id)
	if frame.Meta == nil {
		frame.Meta = map[string]interface{}{}
	}
	frame.Meta[MetaDesiredCapacities] = EncodeDesired(desired)
	return frame
}

// NewRelayNotify creates a RELAY_NOTIFY frame for capability advertisement (slave → master).
// Carries aggregate manifest + negotiated limits (including the per-stream
// initial_credit window, protocol v4). (matches Rust Frame::relay_notify)
func NewRelayNotify(manifest []byte, maxFrame, maxChunk, maxReorderBuffer, initialCredit int) *Frame {
	frame := newFrame(FrameTypeRelayNotify, MessageId{uintValue: new(uint64)})
	frame.Meta = map[string]interface{}{
		"manifest":           manifest,
		"max_frame":          maxFrame,
		"max_chunk":          maxChunk,
		"max_reorder_buffer": maxReorderBuffer,
		"initial_credit":     initialCredit,
	}
	return frame
}

// NewRelayState creates a RELAY_STATE frame for host system resources + cap demands (master → slave).
// Carries an opaque resource payload. (matches Rust Frame::relay_state)
func NewRelayState(resources []byte) *Frame {
	frame := newFrame(FrameTypeRelayState, MessageId{uintValue: new(uint64)})
	frame.Payload = resources
	return frame
}

// Helper methods to extract values from Meta map (matches Rust Frame::error_code, error_message, log_level, log_message)

// ErrorCode gets error code from ERR frame meta
func (f *Frame) ErrorCode() string {
	if f.FrameType != FrameTypeErr || f.Meta == nil {
		return ""
	}
	if code, ok := f.Meta["code"].(string); ok {
		return code
	}
	return ""
}

// AttributionClass parses the mandatory attribution on ERR and non-progress
// LOG frames. Missing and unknown values are protocol errors.
func (f *Frame) AttributionClass() (AttributionClass, error) {
	attributedLog := f.FrameType == FrameTypeLog && f.LogLevel() != "progress"
	if f.FrameType != FrameTypeErr && !attributedLog {
		return AttributionClassInternal, fmt.Errorf("%s frames do not carry attribution", f.FrameType)
	}
	if f.Meta == nil {
		return AttributionClassInternal, errors.New("frame missing required text attribution_class")
	}
	token, ok := f.Meta["attribution_class"].(string)
	if !ok {
		return AttributionClassInternal, errors.New("frame missing required text attribution_class")
	}
	class, ok := AttributionClassFromWire(token)
	if !ok {
		return AttributionClassInternal, fmt.Errorf("unknown attribution_class %q", token)
	}
	return class, nil
}

// AttributionArgUrn gets the media URN of the argument an ERR or non-progress
// LOG frame is attributed to. The emit source alone decides whether to include
// the optional arg_urn key.
func (f *Frame) AttributionArgUrn() (*string, error) {
	attributedLog := f.FrameType == FrameTypeLog && f.LogLevel() != "progress"
	if f.FrameType != FrameTypeErr && !attributedLog {
		return nil, fmt.Errorf("%s frames do not carry diagnostic argument attribution", f.FrameType)
	}
	if f.Meta == nil {
		return nil, nil
	}
	value, present := f.Meta["arg_urn"]
	if !present {
		return nil, nil
	}
	urn, ok := value.(string)
	if !ok {
		return nil, errors.New("diagnostic arg_urn must be text when present")
	}
	if strings.TrimSpace(urn) == "" {
		return nil, errors.New("diagnostic arg_urn must not be empty")
	}
	return &urn, nil
}

// ErrorHint gets the emitter's hint on an ERR frame: what a person does next.
// nil when the emitter gave none; a hint that is not text, or is empty, is a
// protocol violation by the emitter, never read as no hint.
// (matches Rust Frame::error_hint)
func (f *Frame) ErrorHint() (*string, error) {
	if f.FrameType != FrameTypeErr {
		return nil, fmt.Errorf("%s frames do not carry a hint", f.FrameType)
	}
	if f.Meta == nil {
		return nil, nil
	}
	value, present := f.Meta["hint"]
	if !present {
		return nil, nil
	}
	hint, ok := value.(string)
	if !ok {
		return nil, errors.New("ERR hint must be text when present")
	}
	if strings.TrimSpace(hint) == "" {
		return nil, errors.New("ERR hint must not be empty")
	}
	return &hint, nil
}

// ErrorMessage gets error message from ERR frame meta
func (f *Frame) ErrorMessage() string {
	if f.FrameType != FrameTypeErr || f.Meta == nil {
		return ""
	}
	if msg, ok := f.Meta["message"].(string); ok {
		return msg
	}
	return ""
}

// LogLevel gets log level from LOG frame meta
func (f *Frame) LogLevel() string {
	if f.FrameType != FrameTypeLog || f.Meta == nil {
		return ""
	}
	if level, ok := f.Meta["level"].(string); ok {
		return level
	}
	return ""
}

// LogMessage gets log message from LOG frame meta
func (f *Frame) LogMessage() string {
	if f.FrameType != FrameTypeLog || f.Meta == nil {
		return ""
	}
	if msg, ok := f.Meta["message"].(string); ok {
		return msg
	}
	return ""
}

// LogProgressSlotDescription describes what the frame's `progress` meta slot
// actually holds, for an error message that has to explain why LogProgress
// could not read it.
//
// "Absent" and "a text value" are different defects in the PEER, and an error
// that cannot tell them apart forces whoever reads it to reproduce the failure
// to learn which. Mirrors the reference's
// `Frame::log_progress_slot_description`.
func (f *Frame) LogProgressSlotDescription() string {
	if f.Meta == nil {
		return "absent (frame carries no meta)"
	}
	value, present := f.Meta["progress"]
	if !present {
		return "absent"
	}
	switch value.(type) {
	case string:
		return "a text value"
	case []byte:
		return "a byte string"
	case bool:
		return "a boolean"
	case nil:
		return "null"
	case []interface{}:
		return "an array"
	case map[string]interface{}, map[interface{}]interface{}:
		return "a map"
	case float64, float32:
		return "a float (readable — not this error)"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "an integer (readable — not this error)"
	default:
		return "an unrecognized CBOR type"
	}
}

// LogProgress gets progress value (0.0-1.0) if this is a LOG frame with level="progress".
// Returns (progress, true) if present, (0, false) otherwise.
func (f *Frame) LogProgress() (float32, bool) {
	if f.FrameType != FrameTypeLog || f.Meta == nil {
		return 0, false
	}
	level, ok := f.Meta["level"].(string)
	if !ok || level != "progress" {
		return 0, false
	}
	switch v := f.Meta["progress"].(type) {
	case float64:
		return float32(v), true
	case float32:
		return v, true
	case int:
		return float32(v), true
	case int64:
		return float32(v), true
	case uint64:
		return float32(v), true
	default:
		return 0, false
	}
}

// LogRecord is what a LOG frame says, read by its wire contract: a progress
// LOG (IsProgress, with Progress and Message), or an attributed diagnostic
// (Level, Message, Class and ArgUrn). Every receiver reads a LOG through
// Frame.LogRecord, so each holds a LOG to the same contract. Mirrors the
// reference's `LogRecord`.
type LogRecord struct {
	IsProgress bool
	// Progress is a progress LOG's value, within [0, 1].
	Progress float32
	// Level is "progress" for a progress LOG.
	Level string
	// Message is empty for a progress LOG that carries none.
	Message string
	Class   AttributionClass
	ArgUrn  *string
}

// LogRecord reads this LOG frame by its wire contract. A progress LOG carries
// a numeric `progress` value within [0, 1] and no attribution, and its message
// may be empty or absent (read as empty). Any other LOG carries a non-empty
// level and message, the attribution AttributionClass and AttributionArgUrn
// read, and no `progress` value. A frame that breaks the contract is refused,
// and the error names the field, as "a ... LOG ...", for the receiver to name
// who sent it. Mirrors the reference's `Frame::log_record`.
func (f *Frame) LogRecord() (LogRecord, error) {
	if f.FrameType != FrameTypeLog {
		return LogRecord{}, fmt.Errorf("a %s frame, which is not a LOG", f.FrameType)
	}
	level, ok := f.Meta["level"].(string)
	if !ok {
		return LogRecord{}, errors.New("a LOG frame with no text level")
	}
	if level == "" {
		return LogRecord{}, errors.New("a LOG frame whose level is empty")
	}
	message, messagePresent := f.Meta["message"]
	if level == "progress" {
		progress, ok := f.LogProgress()
		if !ok {
			return LogRecord{}, fmt.Errorf(
				"a progress LOG whose `progress` value is %s — level is \"progress\", "+
					"so a numeric value is required",
				f.LogProgressSlotDescription())
		}
		if !(progress >= 0 && progress <= 1) {
			return LogRecord{}, fmt.Errorf(
				"a progress LOG whose `progress` value is %s, outside [0, 1]",
				strconv.FormatFloat(float64(progress), 'g', -1, 32))
		}
		for _, key := range []string{"attribution_class", "arg_urn"} {
			if _, present := f.Meta[key]; present {
				return LogRecord{}, fmt.Errorf(
					"a progress LOG that carries `%s`: progress is never attributed", key)
			}
		}
		text := ""
		if messagePresent {
			if text, ok = message.(string); !ok {
				return LogRecord{}, errors.New(
					"a progress LOG whose message is not text: a progress LOG's message is text, or absent")
			}
		}
		return LogRecord{IsProgress: true, Progress: progress, Level: level, Message: text}, nil
	}
	text, ok := message.(string)
	if !ok {
		return LogRecord{}, fmt.Errorf("a LOG at level '%s' with no text message", level)
	}
	if text == "" {
		return LogRecord{}, fmt.Errorf("a LOG at level '%s' whose message is empty", level)
	}
	if _, present := f.Meta["progress"]; present {
		return LogRecord{}, fmt.Errorf(
			"a LOG at level '%s' that carries a `progress` value: only a progress LOG does", level)
	}
	class, err := f.AttributionClass()
	if err != nil {
		return LogRecord{}, fmt.Errorf("a LOG at level '%s' with no valid attribution: %w", level, err)
	}
	argUrn, err := f.AttributionArgUrn()
	if err != nil {
		return LogRecord{}, fmt.Errorf("a LOG at level '%s' with no valid attribution: %w", level, err)
	}
	return LogRecord{Level: level, Message: text, Class: class, ArgUrn: argUrn}, nil
}

// RelayNotifyManifest is the manifest a RelayNotify carries. Every RelayNotify
// carries one: a frame of another type, a RelayNotify with no meta, no
// manifest, or a manifest that is not a byte string, is an error naming it.
func (f *Frame) RelayNotifyManifest() ([]byte, error) {
	meta, err := f.relayNotifyMeta()
	if err != nil {
		return nil, err
	}
	value, present := meta["manifest"]
	if !present {
		return nil, errors.New("RelayNotify carries no manifest")
	}
	manifest, ok := value.([]byte)
	if !ok {
		return nil, errors.New("RelayNotify manifest is not a byte string")
	}
	return manifest, nil
}

// RelayNotifyLimits is the four limits a RelayNotify carries. Every
// RelayNotify carries all four, each a positive integer: one missing, or one
// that is not a positive integer, is an error naming the key.
func (f *Frame) RelayNotifyLimits() (Limits, error) {
	meta, err := f.relayNotifyMeta()
	if err != nil {
		return Limits{}, err
	}
	var limits Limits
	for _, field := range []struct {
		key string
		set func(int)
	}{
		{"max_frame", func(n int) { limits.MaxFrame = n }},
		{"max_chunk", func(n int) { limits.MaxChunk = n }},
		{"max_reorder_buffer", func(n int) { limits.MaxReorderBuffer = n }},
		{"initial_credit", func(n int) { limits.InitialCredit = n }},
	} {
		n, err := positiveLimit(meta, field.key)
		if err != nil {
			return Limits{}, err
		}
		field.set(n)
	}
	return limits, nil
}

// relayNotifyMeta is a RelayNotify's meta, or the error saying why there is none.
func (f *Frame) relayNotifyMeta() (map[string]interface{}, error) {
	if f.FrameType != FrameTypeRelayNotify {
		return nil, fmt.Errorf("a RelayNotify field read from a %s frame", f.FrameType)
	}
	if f.Meta == nil {
		return nil, errors.New("RelayNotify carries no meta")
	}
	return f.Meta, nil
}

// positiveLimit is one limit of a RelayNotify: present, an integer, greater
// than zero and within an int; anything else is an error naming the key.
func positiveLimit(meta map[string]interface{}, key string) (int, error) {
	value, present := meta[key]
	if !present {
		return 0, fmt.Errorf("RelayNotify limits: '%s' is missing", key)
	}
	switch n := value.(type) {
	case uint64:
		if n > 0 && n <= math.MaxInt {
			return int(n), nil
		}
	case int64:
		if n > 0 {
			return int(n), nil
		}
	case int:
		if n > 0 {
			return n, nil
		}
	}
	return 0, fmt.Errorf("RelayNotify limits: '%s' is %v, not a positive integer", key, value)
}

// extractIntFromMeta extracts an integer from a meta map, handling CBOR type variance.
// CBOR libraries may decode integers as int, int64, uint64, or float64.
func extractIntFromMeta(meta map[string]interface{}, key string) int {
	v, ok := meta[key]
	if !ok {
		return 0
	}
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case uint64:
		return int(n)
	case float64:
		return int(n)
	default:
		return 0
	}
}

// ComputeChecksum computes FNV-1a 64-bit hash of data (matches Rust Frame::compute_checksum)
func ComputeChecksum(data []byte) uint64 {
	const FNV_OFFSET_BASIS = uint64(0xcbf29ce484222325)
	const FNV_PRIME = uint64(0x100000001b3)

	hash := FNV_OFFSET_BASIS
	for _, b := range data {
		hash ^= uint64(b)
		hash = hash * FNV_PRIME
	}
	return hash
}

// VerifyChunkChecksum verifies a CHUNK frame's checksum matches its payload.
// Returns nil if valid, error if checksum missing or mismatched.
func VerifyChunkChecksum(frame *Frame) error {
	if frame.Checksum == nil {
		return fmt.Errorf("CHUNK frame missing required checksum field")
	}
	if frame.Payload == nil {
		// Empty payload - checksum should be for empty data
		expected := ComputeChecksum([]byte{})
		if *frame.Checksum != expected {
			return fmt.Errorf("CHUNK checksum mismatch: expected %d, got %d (empty payload)", expected, *frame.Checksum)
		}
		return nil
	}
	expected := ComputeChecksum(frame.Payload)
	if *frame.Checksum != expected {
		return fmt.Errorf("CHUNK checksum mismatch: expected %d, got %d (payload %d bytes)", expected, *frame.Checksum, len(frame.Payload))
	}
	return nil
}

// IsEof checks if this is the final frame in a stream (matches Rust Frame::is_eof)
func (f *Frame) IsEof() bool {
	return f.Eof != nil && *f.Eof
}

// IsFlowFrame returns true if this frame type participates in flow ordering (seq tracking).
// Non-flow frames (Hello, Heartbeat, RelayNotify, RelayState, Cancel, Credit) bypass seq
// assignment and reorder buffers entirely — Credit in particular must never be delayed by a
// gapped flow, since a sender waiting on it would stall until the gap is filled.
// (matches Rust Frame::is_flow_frame)
func (f *Frame) IsFlowFrame() bool {
	return f.FrameType.IsFlow()
}

// =============================================================================
// FLOW KEY — Composite key for frame ordering (RID + optional XID)
// =============================================================================

// FlowKey is a composite key identifying a frame flow for seq ordering.
// Absence of XID (RoutingId) is a valid separate flow from presence of XID.
// (matches Rust FlowKey)
type FlowKey struct {
	rid string // Serialized RID for map key
	xid string // Serialized XID for map key (empty = no XID)
}

// FlowKeyFromFrame extracts a FlowKey from a frame.
func FlowKeyFromFrame(frame *Frame) FlowKey {
	xid := ""
	if frame.RoutingId != nil {
		xid = frame.RoutingId.ToString()
	}
	return FlowKey{
		rid: frame.Id.ToString(),
		xid: xid,
	}
}

// =============================================================================
// SEQ ASSIGNER — Centralized seq assignment at output stages
// =============================================================================

// SeqAssigner assigns monotonically increasing seq numbers per FlowKey.
// Used at output stages (writer threads) to ensure each flow's frames
// carry a contiguous, gap-free seq sequence starting at 0.
// Non-flow frames (Hello, Heartbeat, RelayNotify, RelayState) are skipped.
// (matches Rust SeqAssigner)
type SeqAssigner struct {
	counters map[FlowKey]uint64
}

// NewSeqAssigner creates a new SeqAssigner.
func NewSeqAssigner() *SeqAssigner {
	return &SeqAssigner{
		counters: make(map[FlowKey]uint64),
	}
}

// Assign assigns the next seq number to a frame.
// Non-flow frames are left unchanged (seq stays 0).
func (sa *SeqAssigner) Assign(frame *Frame) {
	if !frame.IsFlowFrame() {
		return
	}
	key := FlowKeyFromFrame(frame)
	counter := sa.counters[key]
	frame.Seq = counter
	sa.counters[key] = counter + 1
}

// Remove removes tracking for a flow (call after END/ERR delivery).
func (sa *SeqAssigner) Remove(key FlowKey) {
	delete(sa.counters, key)
}

// =============================================================================
// REORDER BUFFER — Per-flow frame reordering at relay boundaries
// =============================================================================

// flowState holds per-flow state for the reorder buffer: the model's picture
// of the flow — the number expected next, the numbers held, and when it began
// waiting for the one expected — and the held frames themselves.
type flowState struct {
	order  model.Reorder
	buffer map[uint64]*Frame
}

// ReorderGapDeadline is how long a flow waits for a missing frame while frames
// behind it are held, as the model states it (gapDeadline, 30 seconds). A flow
// held past it ends with a protocol error naming the flow and the missing seq.
func ReorderGapDeadline() time.Duration {
	return time.Duration(count(decided(model.GapDeadline()))) * time.Millisecond
}

// ReorderBuffer validates and reorders frames at relay boundaries.
// Keyed by FlowKey (RID + optional XID). Each flow tracks expected seq
// and buffers out-of-order frames until gaps are filled.
//
// What an arriving frame does — delivered with those it releases, held, or
// refused — and when a gap has been held too long is the proved model's
// decision (formal/CapDAG/Bifaci/Flow.lean): frames are handed on in the
// order they were written, none is lost, and no gap is held forever. This
// keeps the frames and reads the clock: times are read as milliseconds since
// the buffer's origin.
//
// Protocol errors:
// - Stale/duplicate seq (frame.seq < expected_seq)
// - Buffer overflow (buffered frames exceed MaxBufferPerFlow)
// - A gap held past the deadline (ReorderGapDeadline): found when a frame
//   arrives, or when the owner calls Expire at the time NextDue names because
//   nothing arrived
//
// (matches Rust ReorderBuffer)
type ReorderBuffer struct {
	flows            map[FlowKey]*flowState
	MaxBufferPerFlow int
	origin           time.Time
}

// NewReorderBuffer creates a new ReorderBuffer with the given per-flow
// capacity, whose clock starts at origin.
func NewReorderBuffer(maxBufferPerFlow int, origin time.Time) *ReorderBuffer {
	return &ReorderBuffer{
		flows:            make(map[FlowKey]*flowState),
		MaxBufferPerFlow: maxBufferPerFlow,
		origin:           origin,
	}
}

// clock is now on the model's clock: whole milliseconds since the origin.
func (rb *ReorderBuffer) clock(now time.Time) *big.Int {
	elapsed := now.Sub(rb.origin)
	if elapsed < 0 {
		elapsed = 0
	}
	return nat(uint64(elapsed / time.Millisecond))
}

// describe is the flow's key as an error names it.
func (key FlowKey) describe() string {
	if key.xid == "" {
		return fmt.Sprintf("rid=%s", key.rid)
	}
	return fmt.Sprintf("rid=%s xid=%s", key.rid, key.xid)
}

// expired is the protocol error for a flow held past its deadline.
func (rb *ReorderBuffer) expired(key FlowKey, state *flowState, missing *big.Int) error {
	return fmt.Errorf(
		"reorder gap past its deadline: flow %s is missing seq %d after waiting %d ms "+
			"with %d frames held behind it",
		key.describe(), count(missing), ReorderGapDeadline().Milliseconds(), len(state.buffer),
	)
}

// Accept accepts a frame arriving at now into the reorder buffer.
// Returns a slice of frames ready for delivery (in seq order).
// Non-flow frames bypass reordering and are returned immediately.
// Returns error for stale/duplicate seq, buffer overflow, or a gap held past
// its deadline.
func (rb *ReorderBuffer) Accept(frame *Frame, now time.Time) ([]*Frame, error) {
	if !frame.IsFlowFrame() {
		return []*Frame{frame}, nil
	}

	key := FlowKeyFromFrame(frame)
	state, exists := rb.flows[key]
	if !exists {
		state = &flowState{
			order:  decided(model.ReorderStart()),
			buffer: make(map[uint64]*Frame),
		}
		rb.flows[key] = state
	}

	expected := count(state.order.Expected)
	switch accepted := decided(model.Accept(state.order, nat(frame.Seq), nat(uint64(rb.MaxBufferPerFlow)), rb.clock(now))).(type) {
	case model.AcceptedDeliver:
		// In order: this frame, then every held frame it releases.
		state.buffer[frame.Seq] = frame
		ready := make([]*Frame, 0, len(accepted.Seqs))
		for _, seq := range accepted.Seqs {
			number := count(seq)
			held, ok := state.buffer[number]
			if !ok {
				panic(fmt.Sprintf("BUG: seq %d is delivered but not held", number))
			}
			delete(state.buffer, number)
			ready = append(ready, held)
		}
		state.order = accepted.Flow
		return ready, nil
	case model.AcceptedHold:
		state.buffer[frame.Seq] = frame
		state.order = accepted.Flow
		return []*Frame{}, nil
	case model.AcceptedDuplicate:
		return nil, fmt.Errorf(
			"stale/duplicate seq: seq %d already buffered (expected >= %d)",
			frame.Seq, expected,
		)
	case model.AcceptedOverflow:
		return nil, fmt.Errorf(
			"reorder buffer overflow: flow has %d buffered frames (max %d), "+
				"expected seq %d but got seq %d",
			len(state.buffer), rb.MaxBufferPerFlow,
			expected, frame.Seq,
		)
	case model.AcceptedStale:
		return nil, fmt.Errorf(
			"stale/duplicate seq: expected >= %d but got %d",
			expected, frame.Seq,
		)
	case model.AcceptedExpired:
		return nil, rb.expired(key, state, accepted.Missing)
	default:
		panic(fmt.Sprintf("BUG: unknown answer to an arriving frame: %T", accepted))
	}
}

// NextDue is the earliest time a flow's wait for a missing frame runs out, and
// false if no flow is waiting: the owner calls Expire then if no frame has
// arrived to find it first.
func (rb *ReorderBuffer) NextDue() (time.Time, bool) {
	var earliest time.Time
	found := false
	for _, state := range rb.flows {
		due := decided(model.Due(state.order))
		if !due.Valid {
			continue
		}
		at := rb.origin.Add(time.Duration(count(due.Value)) * time.Millisecond)
		if !found || at.Before(earliest) {
			earliest, found = at, true
		}
	}
	return earliest, found
}

// Expire looks at every flow at now, with nothing arriving: a flow whose wait
// for a missing frame has run out is a protocol error naming the flow and the
// seq it is missing.
func (rb *ReorderBuffer) Expire(now time.Time) error {
	clock := rb.clock(now)
	for key, state := range rb.flows {
		if missing := decided(model.Overdue(state.order, clock)); missing.Valid {
			return rb.expired(key, state, missing.Value)
		}
	}
	return nil
}

// CleanupFlow removes flow state after terminal frame delivery (END/ERR).
func (rb *ReorderBuffer) CleanupFlow(key FlowKey) {
	delete(rb.flows, key)
}

// =============================================================================
// DROP REASON — Why a frame was dropped instead of delivered (L8 observability)
// =============================================================================

// DropReason is why a frame was dropped instead of delivered. The shared
// vocabulary for counted drops across every runtime (cartridge writer, host,
// relay switch, executor); every dropped frame increments exactly one of
// these counters, observable via the protocol stats snapshots. Frames are
// never dropped silently. (matches Rust DropReason)
type DropReason uint8

// A DROP means something went wrong. The benign teardown crossing — a flow
// frame that arrives after its request's terminal, which the protocol
// expects (in-flight frames legally race END/ERR, L13) — is NOT a drop and
// has no reason here: it is counted as a post-terminal STRAGGLER
// (StragglerCounters in stats.go), indicated as benign in every stats
// surface.
const (
	// DropReasonNoRoute: flow frame for a request with no routing state
	// (never registered, or released for a reason the terminated-ledger
	// cannot vouch for).
	DropReasonNoRoute DropReason = iota
	// DropReasonChannelClosed: send attempted on a closed channel (receiver gone).
	DropReasonChannelClosed
	// DropReasonCreditViolation: CHUNK received beyond the granted credit window.
	DropReasonCreditViolation
	// DropReasonCancelled: frame discarded because its request was cancelled.
	DropReasonCancelled
	// DropReasonMasterDied: frame discarded because the owning master/host connection died.
	DropReasonMasterDied
)

// DropReasonAll is all variants, for counter arrays and snapshot serialization
// (matches Rust DropReason::ALL).
var DropReasonAll = []DropReason{
	DropReasonNoRoute,
	DropReasonChannelClosed,
	DropReasonCreditViolation,
	DropReasonCancelled,
	DropReasonMasterDied,
}

// AsStr returns the stable snake_case name (the wire/snapshot contract for
// mirrors). (matches Rust DropReason::as_str)
func (r DropReason) AsStr() string {
	switch r {
	case DropReasonNoRoute:
		return "no_route"
	case DropReasonChannelClosed:
		return "channel_closed"
	case DropReasonCreditViolation:
		return "credit_violation"
	case DropReasonCancelled:
		return "cancelled"
	case DropReasonMasterDied:
		return "master_died"
	default:
		panic(fmt.Sprintf("BUG: DropReason %d not covered by AsStr", uint8(r)))
	}
}
