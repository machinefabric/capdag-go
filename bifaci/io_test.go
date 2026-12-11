package bifaci

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func assertUintMetaValue(t *testing.T, meta map[string]interface{}, key string, expected uint64) {
	t.Helper()
	value, ok := meta[key]
	if !ok {
		t.Fatalf("Expected %s in Meta", key)
	}
	actual, ok := value.(uint64)
	if !ok {
		t.Fatalf("Expected %s to decode as uint64, got %T", key, value)
	}
	if actual != expected {
		t.Fatalf("Expected %s %d, got %d", key, expected, actual)
	}
}

// TEST205: Test REQ frame encode/decode roundtrip preserves all fields
func Test205_req_frame_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()
	cap := `cap:in="media:void";test;out="media:void"`
	payload := []byte("test payload")
	contentType := "application/json"

	original := NewReq(id, cap, payload, contentType)
	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != original.FrameType {
		t.Error("FrameType mismatch")
	}
	if decoded.Cap == nil || original.Cap == nil || *decoded.Cap != *original.Cap {
		t.Errorf("Cap mismatch: expected %v, got %v", original.Cap, decoded.Cap)
	}
	if string(decoded.Payload) != string(original.Payload) {
		t.Error("Payload mismatch")
	}
	if decoded.ContentType == nil || original.ContentType == nil || *decoded.ContentType != *original.ContentType {
		t.Errorf("ContentType mismatch: expected %v, got %v", original.ContentType, decoded.ContentType)
	}
}

// TEST206: Test HELLO frame encode/decode roundtrip preserves max_frame, max_chunk, max_reorder_buffer
func Test206_hello_frame_roundtrip(t *testing.T) {
	original := NewHello(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit)

	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeHello {
		t.Error("FrameType mismatch")
	}
	if decoded.Meta == nil {
		t.Error("Expected Meta map with limits")
	}
	assertUintMetaValue(t, decoded.Meta, "max_frame", uint64(DefaultMaxFrame))
	assertUintMetaValue(t, decoded.Meta, "max_chunk", uint64(DefaultMaxChunk))
	assertUintMetaValue(t, decoded.Meta, "max_reorder_buffer", uint64(DefaultMaxReorderBuffer))
}

// TEST207: Test ERR frame encode/decode roundtrip preserves error code and message
func Test207_err_frame_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()
	code := "HANDLER_ERROR"
	message := "Something failed"

	original := NewErr(id, code, AttributionClassInternal, message, nil)
	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.ErrorCode() != code {
		t.Errorf("Code mismatch: expected %s, got %s", code, decoded.ErrorCode())
	}
	if decoded.ErrorMessage() != message {
		t.Errorf("Message mismatch: expected %s, got %s", message, decoded.ErrorMessage())
	}
}

// TEST208: Test LOG frame encode/decode roundtrip preserves level and message
func Test208_log_frame_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()
	level := "info"
	message := "Log entry"

	original := NewLog(id, level, AttributionClassInternal, message, nil)
	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.LogLevel() != level {
		t.Errorf("Level mismatch: expected %s, got %s", level, decoded.LogLevel())
	}
	if decoded.LogMessage() != message {
		t.Errorf("Message mismatch: expected %s, got %s", message, decoded.LogMessage())
	}
}

// TEST209: REMOVED - RES frame no longer supported in protocol v2

// TEST210: Test END frame encode/decode roundtrip preserves eof marker and optional payload
func Test210_end_frame_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()
	payload := []byte("final data")

	original := NewEnd(id, payload)
	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeEnd {
		t.Error("FrameType mismatch")
	}
	if string(decoded.Payload) != string(payload) {
		t.Error("Payload mismatch")
	}
	if !decoded.IsEof() {
		t.Error("Expected eof to be true")
	}
}

// TEST211: Test HELLO with manifest encode/decode roundtrip preserves manifest bytes and limits
func Test211_hello_with_manifest_roundtrip(t *testing.T) {
	manifest := []byte(`{"name":"test","version":"1.0.0"}`)
	original := NewHelloWithManifest(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit, manifest, make(PoolStates))

	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.Meta == nil {
		t.Fatal("Expected Meta map")
	}
	if manifestBytes, ok := decoded.Meta["manifest"].([]byte); !ok || string(manifestBytes) != string(manifest) {
		t.Errorf("Manifest mismatch: expected %s, got %v", string(manifest), decoded.Meta["manifest"])
	}
	assertUintMetaValue(t, decoded.Meta, "max_frame", uint64(DefaultMaxFrame))
	assertUintMetaValue(t, decoded.Meta, "max_chunk", uint64(DefaultMaxChunk))
	assertUintMetaValue(t, decoded.Meta, "max_reorder_buffer", uint64(DefaultMaxReorderBuffer))
}

// TEST212: Test chunk_with_offset encode/decode roundtrip preserves offset, len, eof (with stream_id)
func Test212_chunk_with_offset_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()
	streamId := "test-stream"
	payload := []byte("data")
	totalLen := uint64(5000)
	offset := uint64(100)
	chunkIndex := uint64(0)
	checksum := ComputeChecksum(payload)

	original := NewChunkWithOffset(id, streamId, 0, payload, offset, &totalLen, true, chunkIndex, checksum)
	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeChunk {
		t.Fatalf("FrameType mismatch: expected %v, got %v", FrameTypeChunk, decoded.FrameType)
	}
	if !decoded.Id.Equals(id) {
		t.Fatalf("ID mismatch: expected %s, got %s", id.ToString(), decoded.Id.ToString())
	}
	if decoded.Seq != 0 {
		t.Errorf("Seq mismatch: expected 0, got %d", decoded.Seq)
	}
	if decoded.Offset == nil || *decoded.Offset != offset {
		t.Fatalf("Offset mismatch: expected %d, got %v", offset, decoded.Offset)
	}
	if decoded.Len == nil || *decoded.Len != totalLen {
		t.Fatalf("Len mismatch: expected %d, got %v", totalLen, decoded.Len)
	}
	if !decoded.IsEof() {
		t.Fatal("Expected eof to be true")
	}
	if string(decoded.Payload) != string(payload) {
		t.Fatalf("Payload mismatch: expected %q, got %q", string(payload), string(decoded.Payload))
	}
}

// TEST213: Test heartbeat frame encode/decode roundtrip preserves ID with no extra fields
func Test213_heartbeat_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()
	original := NewHeartbeat(id)

	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeHeartbeat {
		t.Error("FrameType mismatch")
	}
	if len(decoded.Payload) != 0 {
		t.Error("HEARTBEAT should have empty payload")
	}
}

// TEST214: Test write_frame/read_frame IO roundtrip through length-prefixed wire format
func Test214_frame_io_roundtrip(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	reader := NewFrameReader(&buf)

	id := NewMessageIdRandom()
	original := NewReq(id, `cap:in="media:void";test;out="media:void"`, []byte("test"), "application/json")

	// Write frame
	if err := writer.WriteFrame(original); err != nil {
		t.Fatalf("WriteFrame failed: %v", err)
	}

	// Read frame
	decoded, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}

	if decoded.Cap == nil || original.Cap == nil || *decoded.Cap != *original.Cap {
		t.Error("Cap mismatch after I/O roundtrip")
	}
}

// TEST215: Test reading multiple sequential frames from a single buffer
func Test215_read_multiple_frames(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)

	// Write three frames
	id1 := NewMessageIdFromUint(1)
	id2 := NewMessageIdFromUint(2)
	id3 := NewMessageIdFromUint(3)

	writer.WriteFrame(NewHeartbeat(id1))
	writer.WriteFrame(NewHeartbeat(id2))
	writer.WriteFrame(NewHeartbeat(id3))

	// Read them back
	reader := NewFrameReader(&buf)
	frame1, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("Read frame 1 failed: %v", err)
	}
	frame2, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("Read frame 2 failed: %v", err)
	}
	frame3, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("Read frame 3 failed: %v", err)
	}

	if frame1.FrameType != FrameTypeHeartbeat || frame2.FrameType != FrameTypeHeartbeat || frame3.FrameType != FrameTypeHeartbeat {
		t.Error("Frame types mismatch")
	}
}

// TEST216: Test write_frame rejects frames exceeding max_frame limit
func Test216_write_frame_rejects_oversized(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)

	// Set a small limit
	writer.SetLimits(Limits{MaxFrame: 100, MaxChunk: 50})

	// Create a frame with large payload that will exceed limit when encoded
	id := NewMessageIdRandom()
	largePayload := make([]byte, 200)
	frame := NewReq(id, `cap:in="media:void";test;out="media:void"`, largePayload, "")

	err := writer.WriteFrame(frame)
	if err == nil {
		t.Error("Expected error for oversized frame, got nil")
	}
}

// TEST217: Test read_frame rejects incoming frames exceeding the negotiated max_frame limit
func Test217_read_frame_rejects_oversized(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)

	// Write with default limits
	id := NewMessageIdRandom()
	largePayload := make([]byte, 1000)
	frame := NewReq(id, `cap:in="media:void";test;out="media:void"`, largePayload, "")
	writer.WriteFrame(frame)

	// Try to read with much smaller limit
	reader := NewFrameReader(&buf)
	reader.SetLimits(Limits{MaxFrame: 100, MaxChunk: 50})

	_, err := reader.ReadFrame()
	if err == nil {
		t.Error("Expected error for oversized frame, got nil")
	}
}

// TEST218: Test write_chunked splits data into chunks respecting max_chunk and reconstructs correctly Chunks from write_chunked have seq=0. SeqAssigner at the output stage assigns final seq. Chunk ordering within a stream is tracked by chunk_index (chunk_index field).
func Test218_write_chunked(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	writer.SetLimits(Limits{MaxFrame: DefaultMaxFrame, MaxChunk: 100})

	id := NewMessageIdRandom()
	streamId := "test-stream"
	mediaUrn := "media:"
	data := make([]byte, 250) // Will be split into 3 chunks: 100 + 100 + 50

	err := writer.WriteResponseWithChunking(id, streamId, mediaUrn, data)
	if err != nil {
		t.Fatalf("WriteResponseWithChunking failed: %v", err)
	}

	// Read back and verify we got: STREAM_START + CHUNK(s) + STREAM_END + END
	reader := NewFrameReader(&buf)

	// First frame should be STREAM_START
	frame, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.FrameType != FrameTypeStreamStart {
		t.Errorf("Expected STREAM_START, got %v", frame.FrameType)
	}

	// Collect CHUNK frames
	var chunkCount int
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			t.Fatalf("ReadFrame failed: %v", err)
		}
		if frame.FrameType == FrameTypeChunk {
			chunkCount++
		} else if frame.FrameType == FrameTypeStreamEnd {
			break
		} else {
			t.Fatalf("Unexpected frame type: %v", frame.FrameType)
		}
	}

	if chunkCount < 2 {
		t.Errorf("Expected multiple chunks, got %d", chunkCount)
	}

	// Final frame should be END
	frame, err = reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.FrameType != FrameTypeEnd {
		t.Errorf("Expected END, got %v", frame.FrameType)
	}
}

// TEST219: Test write_chunked with empty data produces a single EOF chunk
func Test219_write_chunked_empty(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)

	id := NewMessageIdRandom()
	streamId := "empty-stream"
	mediaUrn := "media:void"
	err := writer.WriteResponseWithChunking(id, streamId, mediaUrn, []byte{})
	if err != nil {
		t.Fatalf("WriteResponseWithChunking failed: %v", err)
	}

	reader := NewFrameReader(&buf)

	// First: STREAM_START
	frame, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.FrameType != FrameTypeStreamStart {
		t.Errorf("Expected STREAM_START, got %v", frame.FrameType)
	}

	// Second: STREAM_END (no chunks for empty data)
	frame, err = reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.FrameType != FrameTypeStreamEnd {
		t.Errorf("Expected STREAM_END, got %v", frame.FrameType)
	}

	// Third: END
	frame, err = reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.FrameType != FrameTypeEnd {
		t.Errorf("Expected END frame for empty data, got %v", frame.FrameType)
	}
}

// TEST220: Test write_chunked with data exactly equal to max_chunk produces exactly one chunk
func Test220_write_chunked_exact_chunk_size(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	writer.SetLimits(Limits{MaxFrame: DefaultMaxFrame, MaxChunk: 100})

	id := NewMessageIdRandom()
	streamId := "exact-stream"
	mediaUrn := "media:"
	data := make([]byte, 100) // Exactly max_chunk

	err := writer.WriteResponseWithChunking(id, streamId, mediaUrn, data)
	if err != nil {
		t.Fatalf("WriteResponseWithChunking failed: %v", err)
	}

	reader := NewFrameReader(&buf)

	// First: STREAM_START
	frame, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.FrameType != FrameTypeStreamStart {
		t.Errorf("Expected STREAM_START, got %v", frame.FrameType)
	}

	// Second: CHUNK
	frame, err = reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.FrameType != FrameTypeChunk {
		t.Errorf("Expected END frame, got %v", frame.FrameType)
	}
}

// TEST221: Test read_frame returns Ok(None) on clean EOF (empty stream)
func Test221_read_frame_eof(t *testing.T) {
	var buf bytes.Buffer // Empty buffer
	reader := NewFrameReader(&buf)

	_, err := reader.ReadFrame()
	if err != io.EOF {
		t.Errorf("Expected EOF, got %v", err)
	}
}

// TEST222: a stream that ends inside a length prefix ended part way through a
// frame: ReadFrame says so, and never reads it as the clean end.
func Test222_read_frame_truncated_length_prefix(t *testing.T) {
	buf := bytes.NewBuffer([]byte{0x00, 0x00}) // Only 2 bytes of 4-byte length prefix
	reader := NewFrameReader(buf)

	_, err := reader.ReadFrame()
	if err != io.ErrUnexpectedEOF {
		t.Errorf("a cut length prefix is an unexpected end, got %v", err)
	}
}

// TEST223: Test read_frame returns error on truncated frame body (length prefix says more bytes than available)
func Test223_read_frame_truncated_body(t *testing.T) {
	var buf bytes.Buffer
	// Write a length prefix indicating 100 bytes
	lengthPrefix := []byte{0x00, 0x00, 0x00, 0x64} // 100 in big-endian
	buf.Write(lengthPrefix)
	// But only write 10 bytes of body
	buf.Write(make([]byte, 10))

	reader := NewFrameReader(&buf)
	_, err := reader.ReadFrame()
	if err == nil {
		t.Error("Expected error for truncated frame body")
	}
}

// TEST224: Test MessageId::Uint roundtrips through encode/decode
func Test224_message_id_uint_roundtrip(t *testing.T) {
	id := NewMessageIdFromUint(42)
	frame := NewHeartbeat(id)

	encoded, err := EncodeFrame(frame)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.Id.ToString() != "42" {
		t.Errorf("Expected ID '42', got '%s'", decoded.Id.ToString())
	}
}

// TEST225: Test decode_frame rejects non-map CBOR values (e.g., array, integer, string)
func Test225_decode_non_map_value(t *testing.T) {
	// Encode a CBOR array instead of map
	cborArray := []byte{0x81, 0x01} // CBOR array [1]

	_, err := DecodeFrame(cborArray)
	if err == nil {
		t.Error("decode_frame should reject non-map CBOR values")
	}
}

// TEST226: Test decode_frame rejects CBOR map missing required version field
func Test226_decode_missing_version(t *testing.T) {
	// Build CBOR map with frame_type and id but missing version
	// Map with keys 1 (frame_type) and 2 (id) but no key 0 (version)
	m := make(map[int]interface{})
	m[keyFrameType] = FrameTypeReq.Code()
	m[keyId] = uint64(0)

	encoded, _ := cbor.Marshal(m)
	_, err := DecodeFrame(encoded)
	if err == nil {
		t.Error("decode_frame should reject map missing version field")
	}
}

// TEST227: Test decode_frame rejects CBOR map with invalid frame_type value
func Test227_decode_invalid_frame_type_value(t *testing.T) {
	m := make(map[int]interface{})
	m[keyVersion] = uint8(ProtocolVersion)
	m[keyFrameType] = uint8(99) // invalid frame type
	m[keyId] = uint64(0)

	encoded, _ := cbor.Marshal(m)
	_, err := DecodeFrame(encoded)
	if err == nil {
		t.Error("decode_frame should reject invalid frame_type value")
	}
}

// handBuiltFrame is a frame of the given version and frame type with an id
// and nothing else, as bytes.
func handBuiltFrame(t *testing.T, version, frameType int64) []byte {
	t.Helper()
	m := map[int]interface{}{keyVersion: version, keyFrameType: frameType, keyId: uint64(0)}
	encoded, err := cbor.Marshal(m)
	require.NoError(t, err)
	return encoded
}

// TEST7188: Every frame is of this protocol version: DecodeFrame refuses a
// frame of another version, naming both, and a version beyond a byte is
// refused rather than read as the byte it wraps to (262 is not 6).
func Test7188_decode_refuses_another_protocol_version(t *testing.T) {
	heartbeat := int64(FrameTypeHeartbeat.Code())
	_, err := DecodeFrame(handBuiltFrame(t, 5, heartbeat))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ours 6")
	assert.Contains(t, err.Error(), "theirs 5")

	_, err = DecodeFrame(handBuiltFrame(t, 262, heartbeat))
	require.Error(t, err, "version 262 must be refused, not read as 6")
	assert.Contains(t, err.Error(), "262")

	ours, err := DecodeFrame(handBuiltFrame(t, int64(ProtocolVersion), heartbeat))
	require.NoError(t, err)
	assert.Equal(t, ProtocolVersion, ours.Version)
}

// TEST7200: A frame type is read whole: DecodeFrame refuses 257, 259 and -255,
// each naming the value, rather than reading them as the byte they wrap to.
func Test7200_decode_refuses_frame_type_beyond_a_byte(t *testing.T) {
	for _, frameType := range []int64{257, 259, -255} {
		_, err := DecodeFrame(handBuiltFrame(t, int64(ProtocolVersion), frameType))
		require.Error(t, err, "frame type %d must be refused", frameType)
		assert.Contains(t, err.Error(), fmt.Sprintf("%d", frameType))
	}
}

// TEST228: Test decode_frame rejects CBOR map missing required id field
func Test228_decode_missing_id(t *testing.T) {
	m := make(map[int]interface{})
	m[keyVersion] = uint8(ProtocolVersion)
	m[keyFrameType] = FrameTypeReq.Code()
	// No ID field

	encoded, _ := cbor.Marshal(m)
	_, err := DecodeFrame(encoded)
	if err == nil {
		t.Error("decode_frame should reject map missing id field")
	}
}

// TEST7003: decode_frame rejects a malformed id (wrong byte length) as a hard
// decode error instead of silently fabricating MessageId{}/uint(0). A
// fabricated zero id would misroute the frame to the wrong request/flow.
func Test7003_decode_rejects_malformed_id_wrong_length(t *testing.T) {
	m := make(map[int]interface{})
	m[keyVersion] = uint8(ProtocolVersion)
	m[keyFrameType] = FrameTypeReq.Code()
	m[keyId] = []byte{1, 2, 3, 4, 5} // 5 bytes -- not a valid UUID length

	encoded, err := cbor.Marshal(m)
	if err != nil {
		t.Fatalf("encode setup failed: %v", err)
	}
	decoded, err := DecodeFrame(encoded)
	if err == nil {
		t.Fatalf("decode_frame must reject a malformed (wrong-length) id, got frame with id=%v", decoded.Id)
	}
	if !strings.Contains(err.Error(), "id") {
		t.Errorf("error must name the offending field: %v", err)
	}
}

// TEST7004: decode_frame rejects a malformed id (wrong CBOR type) as a hard
// decode error instead of silently fabricating MessageId{}/uint(0).
func Test7004_decode_rejects_malformed_id_wrong_type(t *testing.T) {
	m := make(map[int]interface{})
	m[keyVersion] = uint8(ProtocolVersion)
	m[keyFrameType] = FrameTypeReq.Code()
	m[keyId] = "not-an-id" // text string is neither bytes[16] nor uint

	encoded, err := cbor.Marshal(m)
	if err != nil {
		t.Fatalf("encode setup failed: %v", err)
	}
	if _, err := DecodeFrame(encoded); err == nil {
		t.Fatal("decode_frame must reject an id of the wrong CBOR type")
	}
}

// TEST7005: decode_frame rejects a malformed routing_id (present but
// wrong-length bytes, or wrong CBOR type) as a hard decode error rather than
// silently dropping it and treating it as absent. Silently dropping a
// corrupted routing_id would strip the relay hint and let the switch treat a
// routed response as a fresh top-level request -- exactly the misrouting
// this unit guards against. A well-formed routing_id must still decode.
func Test7005_decode_rejects_malformed_routing_id(t *testing.T) {
	base := func() map[int]interface{} {
		m := make(map[int]interface{})
		m[keyVersion] = uint8(ProtocolVersion)
		m[keyFrameType] = FrameTypeReq.Code()
		m[keyId] = uint64(1)
		return m
	}

	// Wrong byte length.
	m := base()
	m[keyRoutingId] = []byte{9, 9, 9}
	encoded, err := cbor.Marshal(m)
	if err != nil {
		t.Fatalf("encode setup failed: %v", err)
	}
	if _, err := DecodeFrame(encoded); err == nil {
		t.Error("decode_frame must reject a wrong-length routing_id, not silently drop it")
	}

	// Wrong CBOR type.
	m = base()
	m[keyRoutingId] = "not-a-routing-id"
	encoded, err = cbor.Marshal(m)
	if err != nil {
		t.Fatalf("encode setup failed: %v", err)
	}
	if _, err := DecodeFrame(encoded); err == nil {
		t.Error("decode_frame must reject a routing_id of the wrong CBOR type, not silently drop it")
	}

	// Sanity: a well-formed routing_id still decodes fine (not over-strict).
	m = base()
	m[keyRoutingId] = uint64(42)
	encoded, err = cbor.Marshal(m)
	if err != nil {
		t.Fatalf("encode setup failed: %v", err)
	}
	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("well-formed routing_id must decode: %v", err)
	}
	if decoded.RoutingId == nil {
		t.Fatal("expected routing_id to be set")
	}
}

// TEST7006: EncodeFrame refuses to ship a fabricated id=0 for an uninitialized
// MessageId. Rust's MessageId enum is total (always Uuid or Uint); Go's struct
// can be left zero-valued. Emitting id=0 for that bug would forge a routing key
// -- the encode mirror of the strict decode contract (7003/7004). A legitimate
// MessageId::Uint(0) (used by HELLO/RelayNotify) must still encode fine.
func Test7006_encode_rejects_uninitialized_id(t *testing.T) {
	// Uninitialized id: both variants unset. Must fail hard.
	bad := &Frame{Version: ProtocolVersion, FrameType: FrameTypeReq}
	if _, err := EncodeFrame(bad); err == nil {
		t.Fatal("EncodeFrame must reject an uninitialized MessageId, not emit id=0")
	} else if !strings.Contains(err.Error(), "id") {
		t.Errorf("error must name the id field: %v", err)
	}

	// Legitimate MessageId::Uint(0) still round-trips as the integer 0.
	ok := NewHeartbeat(NewMessageIdFromUint(0))
	encoded, err := EncodeFrame(ok)
	if err != nil {
		t.Fatalf("legitimate Uint(0) id must encode: %v", err)
	}
	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("legitimate Uint(0) id must decode: %v", err)
	}
	if decoded.Id.ToString() != "0" {
		t.Errorf("expected id 0, got %s", decoded.Id.ToString())
	}
}

// TEST7007: EncodeFrame refuses to silently drop a present-but-uninitialized
// routing_id. A nil RoutingId pointer legitimately means "no relay hint" and
// encodes to an absent key; a non-nil pointer to a zero-valued MessageId is a
// bug that must fail hard rather than strip the relay hint and misroute.
func Test7007_encode_rejects_uninitialized_routing_id(t *testing.T) {
	// Absent routing_id encodes cleanly (control).
	clean := NewHeartbeat(NewMessageIdFromUint(1))
	if _, err := EncodeFrame(clean); err != nil {
		t.Fatalf("absent routing_id must encode: %v", err)
	}

	// Present but uninitialized routing_id must fail hard.
	bad := NewHeartbeat(NewMessageIdFromUint(1))
	bad.RoutingId = &MessageId{}
	if _, err := EncodeFrame(bad); err == nil {
		t.Fatal("EncodeFrame must reject a present-but-uninitialized routing_id")
	} else if !strings.Contains(err.Error(), "routing_id") {
		t.Errorf("error must name the routing_id field: %v", err)
	}
}

// TEST229: Test FrameReader/FrameWriter set_limits updates the negotiated limits
func Test229_frame_reader_writer_set_limits(t *testing.T) {
	buf := &bytes.Buffer{}
	reader := NewFrameReader(buf)
	writer := NewFrameWriter(buf)

	customLimits := Limits{MaxFrame: 500, MaxChunk: 100}
	reader.SetLimits(customLimits)
	writer.SetLimits(customLimits)

	if reader.limits.MaxFrame != 500 {
		t.Error("Reader max_frame should be 500")
	}
	if reader.limits.MaxChunk != 100 {
		t.Error("Reader max_chunk should be 100")
	}
	if writer.limits.MaxFrame != 500 {
		t.Error("Writer max_frame should be 500")
	}
	if writer.limits.MaxChunk != 100 {
		t.Error("Writer max_chunk should be 100")
	}
}

// TEST230: Test async handshake exchanges HELLO frames and negotiates minimum limits
func Test230_sync_handshake(t *testing.T) {
	// Use in-memory buffer for testing instead of pipes
	// This simulates the handshake without needing bidirectional sockets
	manifest := []byte(`{"name":"Test","version":"1.0","caps":[]}`)

	// Create buffers for communication
	var hostToCartridge bytes.Buffer
	var cartridgeToHost bytes.Buffer

	// Cartridge side writes HELLO response to cartridgeToHost buffer
	cartridgeWriter := NewFrameWriter(&cartridgeToHost)
	cartridgeReader := NewFrameReader(&hostToCartridge)

	// Host side writes HELLO request to hostToCartridge buffer
	hostWriter := NewFrameWriter(&hostToCartridge)

	// Step 1: Host sends HELLO
	helloFrame := NewHello(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit)
	if err := hostWriter.WriteFrame(helloFrame); err != nil {
		t.Fatalf("Failed to write host HELLO: %v", err)
	}

	// Step 2: Cartridge reads HELLO and responds
	cartridgeHelloFrame, err := cartridgeReader.ReadFrame()
	if err != nil {
		t.Fatalf("Cartridge failed to read HELLO: %v", err)
	}
	if cartridgeHelloFrame.FrameType != FrameTypeHello {
		t.Fatal("Expected HELLO frame")
	}

	// Cartridge sends HELLO with manifest
	responseFrame := NewHelloWithManifest(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit, manifest, make(PoolStates))
	if err := cartridgeWriter.WriteFrame(responseFrame); err != nil {
		t.Fatalf("Failed to write cartridge HELLO: %v", err)
	}

	// Step 3: Host reads response
	hostReader := NewFrameReader(&cartridgeToHost)
	helloResponseFrame, err := hostReader.ReadFrame()
	if err != nil {
		t.Fatalf("Host failed to read HELLO response: %v", err)
	}

	// Verify manifest
	if helloResponseFrame.Meta == nil {
		t.Fatal("HELLO response should have Meta")
	}
	manifestVal, ok := helloResponseFrame.Meta["manifest"]
	if !ok {
		t.Fatal("HELLO response should have manifest in Meta")
	}
	manifestBytes, ok := manifestVal.([]byte)
	if !ok {
		t.Fatal("Manifest should be bytes")
	}
	if string(manifestBytes) != string(manifest) {
		t.Error("Manifest should be preserved")
	}

	// Verify limits negotiation
	maxFrameVal, ok := helloResponseFrame.Meta["max_frame"]
	if !ok {
		t.Fatal("HELLO response should have max_frame")
	}
	maxChunkVal, ok := helloResponseFrame.Meta["max_chunk"]
	if !ok {
		t.Fatal("HELLO response should have max_chunk")
	}

	// Convert to int for comparison
	var maxFrame, maxChunk int
	switch v := maxFrameVal.(type) {
	case int:
		maxFrame = v
	case uint64:
		maxFrame = int(v)
	case int64:
		maxFrame = int(v)
	}
	switch v := maxChunkVal.(type) {
	case int:
		maxChunk = v
	case uint64:
		maxChunk = int(v)
	case int64:
		maxChunk = int(v)
	}

	if maxFrame != DefaultMaxFrame {
		t.Errorf("Expected max_frame %d, got %d", DefaultMaxFrame, maxFrame)
	}
	if maxChunk != DefaultMaxChunk {
		t.Errorf("Expected max_chunk %d, got %d", DefaultMaxChunk, maxChunk)
	}
}

// TEST231: Test handshake fails when peer sends non-HELLO frame
func Test231_handshake_rejects_non_hello(t *testing.T) {
	// Use in-memory buffers
	var hostToCartridge bytes.Buffer
	var cartridgeToHost bytes.Buffer

	// Host sends HELLO
	hostWriter := NewFrameWriter(&hostToCartridge)
	helloFrame := NewHello(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit)
	if err := hostWriter.WriteFrame(helloFrame); err != nil {
		t.Fatalf("Failed to write HELLO: %v", err)
	}

	// Cartridge sends REQ instead of HELLO (bad!)
	cartridgeWriter := NewFrameWriter(&cartridgeToHost)
	badFrame := NewReq(NewMessageIdFromUint(1), "cap:bad", []byte{}, "text/plain")
	if err := cartridgeWriter.WriteFrame(badFrame); err != nil {
		t.Fatalf("Failed to write bad frame: %v", err)
	}

	// Host tries to complete handshake
	hostReader := NewFrameReader(&cartridgeToHost)
	responseFrame, err := hostReader.ReadFrame()
	if err != nil {
		t.Fatalf("Failed to read frame: %v", err)
	}

	// Verify it's not a HELLO frame
	if responseFrame.FrameType == FrameTypeHello {
		t.Error("Should have received non-HELLO frame")
	}
	if responseFrame.FrameType != FrameTypeReq {
		t.Errorf("Expected REQ frame, got %v", responseFrame.FrameType)
	}
}

// TEST232: Test handshake fails when cartridge HELLO is missing required manifest
func Test232_handshake_rejects_missing_manifest(t *testing.T) {
	// Use in-memory buffers
	var cartridgeToHost bytes.Buffer

	// Cartridge sends HELLO without manifest
	cartridgeWriter := NewFrameWriter(&cartridgeToHost)
	noManifestHello := NewHello(1_000_000, 200_000, DefaultMaxReorderBuffer, DefaultInitialCredit)
	if err := cartridgeWriter.WriteFrame(noManifestHello); err != nil {
		t.Fatalf("Failed to write HELLO: %v", err)
	}

	// Host reads the HELLO
	hostReader := NewFrameReader(&cartridgeToHost)
	helloFrame, err := hostReader.ReadFrame()
	if err != nil {
		t.Fatalf("Failed to read HELLO: %v", err)
	}

	// Verify it's a HELLO frame
	if helloFrame.FrameType != FrameTypeHello {
		t.Error("Expected HELLO frame")
	}

	// Verify manifest is missing
	if helloFrame.Meta == nil {
		// No meta means no manifest - expected
		return
	}
	if _, hasManifest := helloFrame.Meta["manifest"]; hasManifest {
		t.Error("HELLO should not have manifest")
	}
}

// TEST233: Test binary payload with all 256 byte values roundtrips through encode/decode
func Test233_binary_payload_all_byte_values(t *testing.T) {
	data := make([]byte, 256)
	for i := 0; i < 256; i++ {
		data[i] = byte(i)
	}

	id := NewMessageIdRandom()
	frame := NewReq(id, "cap:binary", data, "application/octet-stream")

	encoded, err := EncodeFrame(frame)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if string(decoded.Payload) != string(data) {
		t.Error("Binary payload not preserved")
	}
}

// TEST234: Test decode_frame handles garbage CBOR bytes gracefully with an error
func Test234_decode_garbage_bytes(t *testing.T) {
	garbage := []byte{0xFF, 0xFE, 0xFD, 0xFC, 0xFB}
	_, err := DecodeFrame(garbage)
	if err == nil {
		t.Error("garbage bytes must produce decode error")
	}
}

// TEST389: StreamStart encode/decode roundtrip preserves stream_id and media_urn
func Test389_stream_start_roundtrip(t *testing.T) {
	reqId := NewMessageIdRandom()
	streamId := "stream-roundtrip-123"
	mediaUrn := "media:enc=utf8;fmt=json"

	original := NewStreamStart(reqId, streamId, mediaUrn, nil)
	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeStreamStart {
		t.Errorf("Expected STREAM_START, got %v", decoded.FrameType)
	}
	if decoded.StreamId == nil || *decoded.StreamId != streamId {
		t.Errorf("StreamId mismatch: expected %s, got %v", streamId, decoded.StreamId)
	}
	if decoded.MediaUrn == nil || *decoded.MediaUrn != mediaUrn {
		t.Errorf("MediaUrn mismatch: expected %s, got %v", mediaUrn, decoded.MediaUrn)
	}
}

// TEST390: StreamEnd encode/decode roundtrip preserves stream_id, no media_urn
func Test390_stream_end_roundtrip(t *testing.T) {
	reqId := NewMessageIdRandom()
	streamId := "stream-end-456"

	original := NewStreamEnd(reqId, streamId, 0)
	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeStreamEnd {
		t.Errorf("Expected STREAM_END, got %v", decoded.FrameType)
	}
	if decoded.StreamId == nil || *decoded.StreamId != streamId {
		t.Errorf("StreamId mismatch: expected %s, got %v", streamId, decoded.StreamId)
	}
	if decoded.MediaUrn != nil {
		t.Errorf("STREAM_END should not have mediaUrn, got %v", *decoded.MediaUrn)
	}
}

// TEST848: RelayNotify encode/decode roundtrip preserves manifest and limits
func Test848_relay_notify_roundtrip(t *testing.T) {
	manifest := []byte(`{"caps":["cap:relay-test"]}`)
	maxFrame := 2_000_000
	maxChunk := 128_000

	original := NewRelayNotify(manifest, maxFrame, maxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit)
	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeRelayNotify {
		t.Errorf("Expected RELAY_NOTIFY, got %v", decoded.FrameType)
	}

	extractedManifest, err := decoded.RelayNotifyManifest()
	if err != nil {
		t.Fatalf("RelayNotifyManifest() failed after roundtrip: %v", err)
	}
	if string(extractedManifest) != string(manifest) {
		t.Errorf("Manifest mismatch after roundtrip: got %s", string(extractedManifest))
	}

	extractedLimits, err := decoded.RelayNotifyLimits()
	if err != nil {
		t.Fatalf("RelayNotifyLimits() failed after roundtrip: %v", err)
	}
	if extractedLimits.MaxFrame != maxFrame {
		t.Errorf("MaxFrame mismatch: expected %d, got %d", maxFrame, extractedLimits.MaxFrame)
	}
	if extractedLimits.MaxChunk != maxChunk {
		t.Errorf("MaxChunk mismatch: expected %d, got %d", maxChunk, extractedLimits.MaxChunk)
	}
}

// TEST849: RelayState encode/decode roundtrip preserves resource payload
func Test849_relay_state_roundtrip(t *testing.T) {
	resources := []byte(`{"gpu_memory":8192,"cpu_cores":16}`)

	original := NewRelayState(resources)
	encoded, err := EncodeFrame(original)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeRelayState {
		t.Errorf("Expected RELAY_STATE, got %v", decoded.FrameType)
	}
	if string(decoded.Payload) != string(resources) {
		t.Errorf("Payload mismatch after roundtrip: got %s", string(decoded.Payload))
	}
}

// TEST440: CHUNK frame with chunk_index and checksum roundtrips through encode/decode
func Test440_chunk_index_checksum_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()
	payload := []byte("test chunk data")
	checksum := ComputeChecksum(payload)

	frame := NewChunk(id, "test-stream", 5, payload, 3, checksum)

	encoded, err := EncodeFrame(frame)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeChunk {
		t.Errorf("Expected CHUNK, got %v", decoded.FrameType)
	}
	if decoded.Id.ToString() != id.ToString() {
		t.Error("ID mismatch")
	}
	if decoded.StreamId == nil || *decoded.StreamId != "test-stream" {
		t.Error("stream_id mismatch")
	}
	if decoded.Seq != 5 {
		t.Errorf("Expected seq 5, got %d", decoded.Seq)
	}
	if !bytes.Equal(decoded.Payload, payload) {
		t.Error("payload mismatch")
	}
	if decoded.ChunkIndex == nil || *decoded.ChunkIndex != 3 {
		t.Error("chunk_index must roundtrip")
	}
	if decoded.Checksum == nil || *decoded.Checksum != checksum {
		t.Error("checksum must roundtrip")
	}
}

// TEST441: STREAM_END frame with chunk_count roundtrips through encode/decode
func Test441_stream_end_chunk_count_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()

	frame := NewStreamEnd(id, "test-stream", 42)

	encoded, err := EncodeFrame(frame)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.FrameType != FrameTypeStreamEnd {
		t.Errorf("Expected STREAM_END, got %v", decoded.FrameType)
	}
	if decoded.Id.ToString() != id.ToString() {
		t.Error("ID mismatch")
	}
	if decoded.StreamId == nil || *decoded.StreamId != "test-stream" {
		t.Error("stream_id mismatch")
	}
	if decoded.ChunkCount == nil || *decoded.ChunkCount != 42 {
		t.Error("chunk_count must roundtrip")
	}
}

// TEST497: Verify CHUNK frame with corrupted payload is rejected by checksum
func Test497_chunk_corrupted_payload_rejected(t *testing.T) {
	id := NewMessageIdRandom()
	payload := []byte("original data")
	checksum := ComputeChecksum(payload)

	frame := NewChunk(id, "stream-test", 0, payload, 0, checksum)

	encoded, err := EncodeFrame(frame)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.Checksum == nil || *decoded.Checksum != checksum {
		t.Error("Decoded checksum should match original")
	}

	// Corrupt the payload but keep the checksum
	decoded.Payload = []byte("corrupted data")

	corruptedChecksum := ComputeChecksum(decoded.Payload)
	if corruptedChecksum == checksum {
		t.Error("Checksums should differ for corrupted data")
	}
	if *decoded.Checksum != checksum {
		t.Error("Frame still has original checksum")
	}
}

// TEST846: Test progress LOG frame encode/decode roundtrip preserves progress float
func Test846_progress_frame_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()

	testValues := []struct {
		progress float32
		label    string
	}{
		{0.0, "zero"},
		{0.03333333, "1/30"},
		{0.06666667, "2/30"},
		{0.13333334, "4/30"},
		{0.25, "quarter"},
		{0.5, "half"},
		{0.75, "three-quarter"},
		{1.0, "one"},
	}

	for _, tv := range testValues {
		original := NewProgress(id, tv.progress, "test phase")
		encoded, err := EncodeFrame(original)
		if err != nil {
			t.Fatalf("[%s] Encode failed: %v", tv.label, err)
		}
		decoded, err := DecodeFrame(encoded)
		if err != nil {
			t.Fatalf("[%s] Decode failed: %v", tv.label, err)
		}

		if decoded.FrameType != FrameTypeLog {
			t.Fatalf("[%s] Expected LOG frame type", tv.label)
		}
		if decoded.LogLevel() != "progress" {
			t.Fatalf("[%s] Expected level 'progress', got %q", tv.label, decoded.LogLevel())
		}
		if decoded.LogMessage() != "test phase" {
			t.Fatalf("[%s] Expected message 'test phase', got %q", tv.label, decoded.LogMessage())
		}

		p, ok := decoded.LogProgress()
		if !ok {
			t.Fatalf("[%s] log_progress() must return value for progress=%f", tv.label, tv.progress)
		}
		diff := p - tv.progress
		if diff < 0 {
			diff = -diff
		}
		if diff > 0.001 {
			t.Fatalf("[%s] progress roundtrip: expected %f, got %f", tv.label, tv.progress, p)
		}
	}
}

// TEST847: Double roundtrip (modelcartridge → relay → candlecartridge)
func Test847_progress_double_roundtrip(t *testing.T) {
	id := NewMessageIdRandom()

	for _, progress := range []float32{0.0, 0.03333333, 0.06666667, 0.13333334, 0.5, 1.0} {
		original := NewProgress(id, progress, "test")

		// First roundtrip
		bytes1, err := EncodeFrame(original)
		if err != nil {
			t.Fatalf("Encode 1 failed for progress=%f: %v", progress, err)
		}
		decoded1, err := DecodeFrame(bytes1)
		if err != nil {
			t.Fatalf("Decode 1 failed for progress=%f: %v", progress, err)
		}

		// Relay switch modifies seq
		decoded1.Seq = 42

		// Second roundtrip
		bytes2, err := EncodeFrame(decoded1)
		if err != nil {
			t.Fatalf("Encode 2 failed for progress=%f: %v", progress, err)
		}
		decoded2, err := DecodeFrame(bytes2)
		if err != nil {
			t.Fatalf("Decode 2 failed for progress=%f: %v", progress, err)
		}

		p, ok := decoded2.LogProgress()
		if !ok {
			t.Fatalf("progress=%f: log_progress() returned false", progress)
		}
		diff := p - progress
		if diff < 0 {
			diff = -diff
		}
		if diff > 0.001 {
			t.Fatalf("progress=%f: expected %f, got %f", progress, progress, p)
		}
	}
}

// TEST6597: WriteResponseWithChunking splits payload into exactly N chunks per max_chunk,
// and chunk_index tracks ordering within the stream (0, 1, 2, ...).
// Note: Go assigns seq at write time (Rust assigns seq=0 and uses SeqAssigner at output stage;
// Go inlines the seq assignment into the write path instead).
func Test6597_write_chunked_chunk_index_ordering(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	writer.SetLimits(Limits{MaxFrame: DefaultMaxFrame, MaxChunk: 5})

	id := NewMessageIdRandom()
	// 10 bytes / 5 max_chunk = 2 chunks
	err := writer.WriteResponseWithChunking(id, "s", "application/octet-stream", []byte("abcdefghij"))
	if err != nil {
		t.Fatalf("WriteResponseWithChunking failed: %v", err)
	}

	reader := NewFrameReader(&buf)

	// First: STREAM_START
	frame, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame (STREAM_START) failed: %v", err)
	}
	if frame.FrameType != FrameTypeStreamStart {
		t.Fatalf("Expected STREAM_START, got %v", frame.FrameType)
	}

	// Collect CHUNK frames and verify chunk_index increments correctly
	var chunks []*Frame
	for {
		f, err := reader.ReadFrame()
		if err != nil {
			t.Fatalf("ReadFrame failed: %v", err)
		}
		if f.FrameType == FrameTypeChunk {
			chunks = append(chunks, f)
		} else if f.FrameType == FrameTypeStreamEnd {
			break
		} else {
			t.Fatalf("Unexpected frame type: %v", f.FrameType)
		}
	}

	if len(chunks) != 2 {
		t.Fatalf("Expected 2 chunks for 10-byte payload with max_chunk=5, got %d", len(chunks))
	}

	for i, chunk := range chunks {
		if chunk.ChunkIndex == nil || *chunk.ChunkIndex != uint64(i) {
			got := "<nil>"
			if chunk.ChunkIndex != nil {
				got = fmt.Sprintf("%d", *chunk.ChunkIndex)
			}
			t.Errorf("chunk %d: expected chunk_index=%d, got %s", i, i, got)
		}
	}
}

// TEST472: Handshake negotiates max_reorder_buffer (minimum of both sides)
func Test472_handshake_negotiates_reorder_buffer(t *testing.T) {
	// Build a HELLO frame with max_reorder_buffer=32 (cartridge side)
	cartridgeHello := NewHello(DefaultMaxFrame, DefaultMaxChunk, 32, DefaultInitialCredit)

	var cartridgeBuf bytes.Buffer
	cWriter := NewFrameWriter(&cartridgeBuf)
	if err := cWriter.WriteFrame(cartridgeHello); err != nil {
		t.Fatalf("WriteFrame (cartridge HELLO) failed: %v", err)
	}

	cReader := NewFrameReader(&cartridgeBuf)
	theirFrame, err := cReader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame (cartridge HELLO) failed: %v", err)
	}

	// Extract max_reorder_buffer from the frame's meta
	theirReorder := extractIntFromMeta(theirFrame.Meta, "max_reorder_buffer")
	if theirReorder != 32 {
		t.Errorf("Expected cartridge max_reorder_buffer=32, got %d", theirReorder)
	}

	// Negotiate: pick minimum of 32 (cartridge) and DefaultMaxReorderBuffer (host=64)
	negotiated := DefaultMaxReorderBuffer
	if theirReorder < negotiated {
		negotiated = theirReorder
	}
	if negotiated != 32 {
		t.Errorf("Negotiated max_reorder_buffer must be 32 (min(32,64)), got %d", negotiated)
	}

	// Verify host side sends DefaultMaxReorderBuffer
	hostHello := NewHello(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit)
	var hostBuf bytes.Buffer
	hWriter := NewFrameWriter(&hostBuf)
	if err := hWriter.WriteFrame(hostHello); err != nil {
		t.Fatalf("WriteFrame (host HELLO) failed: %v", err)
	}
	hReader := NewFrameReader(&hostBuf)
	hostFrame, err := hReader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame (host HELLO) failed: %v", err)
	}
	hostReorder := extractIntFromMeta(hostFrame.Meta, "max_reorder_buffer")
	if hostReorder != DefaultMaxReorderBuffer {
		t.Errorf("Host HELLO max_reorder_buffer: expected %d, got %d", DefaultMaxReorderBuffer, hostReorder)
	}
}

// TEST461: write_chunked produces frames with seq=0; SeqAssigner assigns at output stage
func Test461_write_chunked_seq_zero(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	writer.SetLimits(Limits{MaxFrame: 1_000_000, MaxChunk: 5, MaxReorderBuffer: DefaultMaxReorderBuffer})

	id := NewMessageIdRandom()
	err := writer.WriteResponseWithChunking(id, "s", "application/octet-stream", []byte("abcdefghij"))
	if err != nil {
		t.Fatalf("WriteResponseWithChunking failed: %v", err)
	}

	reader := NewFrameReader(&buf)

	// WriteResponseWithChunking emits STREAM_START + CHUNK(s) + STREAM_END + END.
	// Rust's write_chunked yields the data CHUNK frames the test inspects; filter
	// to CHUNK frames and assert each carries seq=0 and chunk_index=i.
	var chunks []*Frame
	for {
		f, err := reader.ReadFrame()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("ReadFrame failed: %v", err)
		}
		if f.FrameType == FrameTypeChunk {
			chunks = append(chunks, f)
		}
	}

	// 10 bytes / 5 max_chunk = 2 chunks
	if len(chunks) != 2 {
		t.Fatalf("Expected 2 chunks, got %d", len(chunks))
	}
	for i, f := range chunks {
		if f.Seq != 0 {
			t.Errorf("chunk %d must have seq=0, got %d", i, f.Seq)
		}
		if f.ChunkIndex == nil || *f.ChunkIndex != uint64(i) {
			got := "<nil>"
			if f.ChunkIndex != nil {
				got = fmt.Sprintf("%d", *f.ChunkIndex)
			}
			t.Errorf("chunk %d must have chunk_index=%d, got %s", i, i, got)
		}
	}
}

// TEST1140: write_stream_chunked (protocol v2) splits payload into STREAM_START → CHUNK(s) → STREAM_END → END with correct frame types, stream_id, media_urn, and data integrity.
func Test1140_write_stream_chunked_splits_data_into_protocol_v2_sequence(t *testing.T) {
	id := NewMessageIdRandom()
	streamId := "resp-1"
	mediaUrn := "media:"
	limits := Limits{MaxFrame: 1_000_000, MaxChunk: 100, MaxReorderBuffer: 48}

	// 250 bytes → 3 chunks of 100/100/50
	data := make([]byte, 250)
	for i := range data {
		data[i] = byte(i)
	}

	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	writer.SetLimits(limits)

	// Write protocol v2 sequence manually (mirrors what write_stream_chunked helpers do)
	if err := writer.WriteFrame(NewStreamStart(id, streamId, mediaUrn, nil)); err != nil {
		t.Fatalf("WriteFrame (STREAM_START) failed: %v", err)
	}
	offset := 0
	chunkIndex := uint64(0)
	for offset < len(data) {
		chunkSize := limits.MaxChunk
		if remaining := len(data) - offset; remaining < chunkSize {
			chunkSize = remaining
		}
		chunkData := data[offset : offset+chunkSize]
		checksum := ComputeChecksum(chunkData)
		if err := writer.WriteFrame(NewChunk(id, streamId, 0, chunkData, chunkIndex, checksum)); err != nil {
			t.Fatalf("WriteFrame (CHUNK) failed: %v", err)
		}
		offset += chunkSize
		chunkIndex++
	}
	if err := writer.WriteFrame(NewStreamEnd(id, streamId, chunkIndex)); err != nil {
		t.Fatalf("WriteFrame (STREAM_END) failed: %v", err)
	}
	if err := writer.WriteFrame(NewEnd(id, nil)); err != nil {
		t.Fatalf("WriteFrame (END) failed: %v", err)
	}

	reader := NewFrameReader(&buf)
	reader.SetLimits(Limits{MaxFrame: 1_000_000, MaxChunk: 1_000_000, MaxReorderBuffer: 48})

	f0, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame (STREAM_START) failed: %v", err)
	}
	if f0.FrameType != FrameTypeStreamStart {
		t.Fatalf("Expected STREAM_START, got %v", f0.FrameType)
	}
	if f0.StreamId == nil || *f0.StreamId != "resp-1" {
		t.Errorf("STREAM_START stream_id mismatch: got %v", f0.StreamId)
	}
	if f0.MediaUrn == nil || *f0.MediaUrn != "media:" {
		t.Errorf("STREAM_START media_urn mismatch: got %v", f0.MediaUrn)
	}

	var reassembled []byte
	seenChunks := uint64(0)
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			t.Fatalf("ReadFrame failed: %v", err)
		}
		if frame.FrameType == FrameTypeChunk {
			reassembled = append(reassembled, frame.Payload...)
			seenChunks++
		} else if frame.FrameType == FrameTypeStreamEnd {
			if frame.StreamId == nil || *frame.StreamId != "resp-1" {
				t.Errorf("STREAM_END stream_id mismatch: got %v", frame.StreamId)
			}
			break
		} else {
			t.Fatalf("unexpected frame type %v", frame.FrameType)
		}
	}

	endFrame, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame (END) failed: %v", err)
	}
	if endFrame.FrameType != FrameTypeEnd {
		t.Errorf("Expected END, got %v", endFrame.FrameType)
	}

	if seenChunks != 3 {
		t.Errorf("250 bytes / 100 max_chunk = 3 chunks, got %d", seenChunks)
	}
	if !bytes.Equal(reassembled, data) {
		t.Error("reassembled chunks must equal original data")
	}
}

// TEST1141: write_stream_chunked with data exactly equal to max_chunk produces exactly one CHUNK
func Test1141_write_stream_chunked_exact_fit_produces_single_chunk(t *testing.T) {
	id := NewMessageIdRandom()
	streamId := "resp-exact"
	limits := Limits{MaxFrame: 1_000_000, MaxChunk: 100, MaxReorderBuffer: 48}

	data := make([]byte, 100)
	for i := range data {
		data[i] = 0xAB
	}

	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	writer.SetLimits(limits)

	if err := writer.WriteFrame(NewStreamStart(id, streamId, "media:", nil)); err != nil {
		t.Fatalf("WriteFrame (STREAM_START) failed: %v", err)
	}
	checksum := ComputeChecksum(data)
	if err := writer.WriteFrame(NewChunk(id, streamId, 0, data, 0, checksum)); err != nil {
		t.Fatalf("WriteFrame (CHUNK) failed: %v", err)
	}
	if err := writer.WriteFrame(NewStreamEnd(id, streamId, 1)); err != nil {
		t.Fatalf("WriteFrame (STREAM_END) failed: %v", err)
	}
	if err := writer.WriteFrame(NewEnd(id, nil)); err != nil {
		t.Fatalf("WriteFrame (END) failed: %v", err)
	}

	reader := NewFrameReader(&buf)
	reader.SetLimits(Limits{MaxFrame: 1_000_000, MaxChunk: 1_000_000, MaxReorderBuffer: 48})

	f0, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame (STREAM_START) failed: %v", err)
	}
	if f0.FrameType != FrameTypeStreamStart {
		t.Fatalf("Expected STREAM_START, got %v", f0.FrameType)
	}

	f1, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame (CHUNK) failed: %v", err)
	}
	if f1.FrameType != FrameTypeChunk {
		t.Fatalf("Expected CHUNK, got %v", f1.FrameType)
	}
	if !bytes.Equal(f1.Payload, data) {
		t.Error("single chunk must carry full payload")
	}

	f2, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame (STREAM_END) failed: %v", err)
	}
	if f2.FrameType != FrameTypeStreamEnd {
		t.Fatalf("Expected STREAM_END, got %v", f2.FrameType)
	}

	f3, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame (END) failed: %v", err)
	}
	if f3.FrameType != FrameTypeEnd {
		t.Fatalf("Expected END, got %v", f3.FrameType)
	}
}

// identityManifest is the minimum valid manifest declaring only CAP_IDENTITY.
const identityManifest = `{"name":"Test","version":"1.0","channel":"release","registry_url":null,"description":"Test","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

// drainIdentityRequest reads the identity REQ and its request body
// (STREAM_START → CHUNK(s) → STREAM_END → END), returning the REQ frame and the
// concatenated raw chunk payloads. Mirrors run_cartridge_identity_echo's read loop.
func drainIdentityRequest(t *testing.T, reader *FrameReader) (*Frame, []byte) {
	t.Helper()
	req, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("expected REQ: %v", err)
	}
	if req.FrameType != FrameTypeReq {
		t.Fatalf("expected REQ, got %v", req.FrameType)
	}
	var payload []byte
	for {
		f, err := reader.ReadFrame()
		if err != nil {
			t.Fatalf("expected frame during identity request: %v", err)
		}
		switch f.FrameType {
		case FrameTypeStreamStart, FrameTypeStreamEnd:
			// no-op
		case FrameTypeChunk:
			payload = append(payload, f.Payload...)
		case FrameTypeEnd:
			return req, payload
		default:
			t.Fatalf("unexpected frame type during identity request: %v", f.FrameType)
		}
	}
}

// TEST481: verify_identity succeeds with standard identity echo handler
func Test481_verify_identity_succeeds(t *testing.T) {
	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reader := NewFrameReader(cartridgeRead)
		writer := NewFrameWriter(cartridgeWrite)
		limits, err := HandshakeAccept(reader, writer, []byte(identityManifest), make(PoolStates))
		if err != nil {
			t.Errorf("HandshakeAccept failed: %v", err)
			return
		}
		reader.SetLimits(limits)
		writer.SetLimits(limits)

		req, payload := drainIdentityRequest(t, reader)

		// Echo response: STREAM_START → CHUNK → STREAM_END → END
		streamId := "echo"
		if err := writer.WriteFrame(NewStreamStart(req.Id, streamId, "media:", nil)); err != nil {
			t.Errorf("write STREAM_START: %v", err)
			return
		}
		checksum := ComputeChecksum(payload)
		if err := writer.WriteFrame(NewChunk(req.Id, streamId, 0, payload, 0, checksum)); err != nil {
			t.Errorf("write CHUNK: %v", err)
			return
		}
		if err := writer.WriteFrame(NewStreamEnd(req.Id, streamId, 1)); err != nil {
			t.Errorf("write STREAM_END: %v", err)
			return
		}
		if err := writer.WriteFrame(NewEnd(req.Id, nil)); err != nil {
			t.Errorf("write END: %v", err)
			return
		}
	}()

	reader := NewFrameReader(hostRead)
	writer := NewFrameWriter(hostWrite)
	if _, _, _, err := HandshakeInitiate(reader, writer); err != nil {
		t.Fatalf("HandshakeInitiate failed: %v", err)
	}

	if err := VerifyIdentity(reader, writer); err != nil {
		t.Fatalf("VerifyIdentity must succeed: %v", err)
	}

	wg.Wait()
	hostRead.Close()
	hostWrite.Close()
	cartridgeRead.Close()
	cartridgeWrite.Close()
}

// TEST7194: identity verification judges the echo by its value, not its
// bytes on the wire: the nonce echoed as two CBOR byte strings (3 and 4 bytes)
// passes, and a CBOR text "bifaci" fails, naming "Expected bytes chunk".
func Test7194_identity_echo_judged_by_value(t *testing.T) {
	for _, c := range []struct {
		name   string
		echo   func(nonce []byte) []interface{}
		passes bool
	}{
		{"split bytes", func(nonce []byte) []interface{} { return []interface{}{nonce[:3], nonce[3:]} }, true},
		{"text", func([]byte) []interface{} { return []interface{}{"bifaci"} }, false},
	} {
		hostRead, cartridgeWrite := net.Pipe()
		cartridgeRead, hostWrite := net.Pipe()
		done := make(chan struct{})
		go func() {
			defer close(done)
			reader := NewFrameReader(cartridgeRead)
			writer := NewFrameWriter(cartridgeWrite)
			req, payload := drainIdentityRequest(t, reader)
			var nonce []byte
			if err := cbor.Unmarshal(payload, &nonce); err != nil {
				t.Errorf("%s: the probe carries its nonce as a byte string: %v", c.name, err)
				return
			}
			pieces := c.echo(nonce)
			frames := []*Frame{NewStreamStart(req.Id, "echo", "media:", boolPtr(false))}
			for i, piece := range pieces {
				encoded, err := cbor.Marshal(piece)
				if err != nil {
					t.Errorf("%s: encode: %v", c.name, err)
					return
				}
				frames = append(frames, NewChunk(req.Id, "echo", uint64(i), encoded, uint64(i), ComputeChecksum(encoded)))
			}
			frames = append(frames, NewStreamEnd(req.Id, "echo", uint64(len(pieces))), NewEnd(req.Id, nil))
			for _, f := range frames {
				f.RoutingId = req.RoutingId
				if err := writer.WriteFrame(f); err != nil {
					return
				}
			}
		}()
		err := VerifyIdentity(NewFrameReader(hostRead), NewFrameWriter(hostWrite))
		if c.passes {
			assert.NoError(t, err, c.name)
		} else {
			require.Error(t, err, c.name)
			assert.Contains(t, err.Error(), "Expected bytes chunk", c.name)
		}
		hostRead.Close()
		hostWrite.Close()
		cartridgeRead.Close()
		cartridgeWrite.Close()
		<-done
	}
}

// TEST482: verify_identity fails when cartridge returns ERR on identity call
func Test482_verify_identity_fails_on_err(t *testing.T) {
	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reader := NewFrameReader(cartridgeRead)
		writer := NewFrameWriter(cartridgeWrite)
		limits, err := HandshakeAccept(reader, writer, []byte(identityManifest), make(PoolStates))
		if err != nil {
			t.Errorf("HandshakeAccept failed: %v", err)
			return
		}
		reader.SetLimits(limits)
		writer.SetLimits(limits)

		// Drain the identity REQ (and its body), then respond with ERR.
		req, _ := drainIdentityRequest(t, reader)
		if err := writer.WriteFrame(NewErr(req.Id, "BROKEN", AttributionClassInternal, "identity handler broken", nil)); err != nil {
			t.Errorf("write ERR: %v", err)
		}
	}()

	reader := NewFrameReader(hostRead)
	writer := NewFrameWriter(hostWrite)
	if _, _, _, err := HandshakeInitiate(reader, writer); err != nil {
		t.Fatalf("HandshakeInitiate failed: %v", err)
	}

	err := VerifyIdentity(reader, writer)
	if err == nil {
		t.Fatal("VerifyIdentity must fail on ERR")
	}
	if !bytes.Contains([]byte(err.Error()), []byte("BROKEN")) {
		t.Errorf("error must contain error code: %v", err)
	}

	wg.Wait()
	hostRead.Close()
	hostWrite.Close()
	cartridgeRead.Close()
	cartridgeWrite.Close()
}

// TEST483: verify_identity fails when connection closes before response
func Test483_verify_identity_fails_on_close(t *testing.T) {
	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reader := NewFrameReader(cartridgeRead)
		writer := NewFrameWriter(cartridgeWrite)
		limits, err := HandshakeAccept(reader, writer, []byte(identityManifest), make(PoolStates))
		if err != nil {
			t.Errorf("HandshakeAccept failed: %v", err)
			return
		}
		reader.SetLimits(limits)
		writer.SetLimits(limits)

		// Drain the identity REQ but close the connection without responding.
		drainIdentityRequest(t, reader)
		cartridgeRead.Close()
		cartridgeWrite.Close()
	}()

	reader := NewFrameReader(hostRead)
	writer := NewFrameWriter(hostWrite)
	if _, _, _, err := HandshakeInitiate(reader, writer); err != nil {
		t.Fatalf("HandshakeInitiate failed: %v", err)
	}

	if err := VerifyIdentity(reader, writer); err == nil {
		t.Fatal("VerifyIdentity must fail on connection close")
	}

	wg.Wait()
	hostRead.Close()
	hostWrite.Close()
}

// =============================================================================
// PROTOCOL v4 HANDSHAKE — required fields, capacity, and credit negotiation
// =============================================================================

// v4TestManifest is the cartridge manifest used by the v4 handshake parity tests.
const v4TestManifest = `{"name":"test","version":"1.0","channel":"release","registry_url":null,"description":"Test","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]}]}]}`

// runV4Handshake runs a real host<->cartridge handshake over a bidirectional
// net.Pipe. The cartridge side proposes cartridgeLimits in its HELLO and
// negotiates the element-wise minimum itself — the same steps HandshakeAccept
// performs, but with a configurable proposal instead of the process-wide
// defaults, so tests can assert against a non-default cartridge window.
// Returns the host's HandshakeInitiate results and the cartridge side's
// negotiated Limits/error.
func runV4Handshake(t *testing.T, cartridgeLimits Limits) (hostManifest []byte, hostLimits Limits, hostErr error, cartLimits Limits, cartErr error) {
	t.Helper()
	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reader := NewFrameReader(cartridgeRead)
		writer := NewFrameWriter(cartridgeWrite)

		theirFrame, err := reader.ReadFrame()
		if err != nil {
			cartErr = err
			return
		}
		theirVersion, err := helloVersion(theirFrame)
		if err != nil {
			cartErr = err
			return
		}
		if theirVersion != ProtocolVersion {
			cartErr = fmt.Errorf("protocol version mismatch: ours %d, theirs %d", ProtocolVersion, theirVersion)
			return
		}

		hello := NewHelloWithManifest(
			cartridgeLimits.MaxFrame,
			cartridgeLimits.MaxChunk,
			cartridgeLimits.MaxReorderBuffer,
			cartridgeLimits.InitialCredit,
			[]byte(v4TestManifest),
			make(PoolStates),
		)
		if err := writer.WriteFrame(hello); err != nil {
			cartErr = err
			return
		}

		theirLimits, err := requiredHelloLimits(theirFrame)
		if err != nil {
			cartErr = err
			return
		}

		cartLimits = Limits{
			MaxFrame:         min(cartridgeLimits.MaxFrame, theirLimits.MaxFrame),
			MaxChunk:         min(cartridgeLimits.MaxChunk, theirLimits.MaxChunk),
			MaxReorderBuffer: min(cartridgeLimits.MaxReorderBuffer, theirLimits.MaxReorderBuffer),
			InitialCredit:    min(cartridgeLimits.InitialCredit, theirLimits.InitialCredit),
		}
	}()

	reader := NewFrameReader(hostRead)
	writer := NewFrameWriter(hostWrite)
	hostManifest, hostLimits, _, hostErr = HandshakeInitiate(reader, writer)

	wg.Wait()
	hostRead.Close()
	hostWrite.Close()
	cartridgeRead.Close()
	cartridgeWrite.Close()
	return
}

// TEST7000: v4 handshake succeeds and negotiates all four required limits.
func Test7000_v4_handshake_negotiates_all_four_limits(t *testing.T) {
	cartridgeLimits := Limits{
		MaxFrame:         2_000_000,
		MaxChunk:         128_000,
		MaxReorderBuffer: 32,
		InitialCredit:    16,
	}
	hostManifest, hostLimits, hostErr, cartLimits, cartErr := runV4Handshake(t, cartridgeLimits)

	if hostErr != nil {
		t.Fatalf("v4 handshake must succeed: %v", hostErr)
	}
	if hostLimits.MaxFrame != 2_000_000 {
		t.Errorf("min(3.5MB, 2MB): expected max_frame 2000000, got %d", hostLimits.MaxFrame)
	}
	if hostLimits.MaxChunk != 128_000 {
		t.Errorf("min(256KB, 128KB): expected max_chunk 128000, got %d", hostLimits.MaxChunk)
	}
	if hostLimits.MaxReorderBuffer != 32 {
		t.Errorf("min(64, 32): expected max_reorder_buffer 32, got %d", hostLimits.MaxReorderBuffer)
	}
	if hostLimits.InitialCredit != 16 {
		t.Errorf("min(32, 16): expected initial_credit 16, got %d", hostLimits.InitialCredit)
	}
	if len(hostManifest) == 0 {
		t.Error("manifest must be extracted")
	}

	if cartErr != nil {
		t.Fatalf("cartridge side must succeed: %v", cartErr)
	}
	if cartLimits.InitialCredit != 16 {
		t.Errorf("expected cartridge initial_credit 16, got %d", cartLimits.InitialCredit)
	}
	if cartLimits.MaxReorderBuffer != 32 {
		t.Errorf("expected cartridge max_reorder_buffer 32, got %d", cartLimits.MaxReorderBuffer)
	}
}

// TEST7001: HELLO carrying another protocol version is rejected at handshake
// with a version-mismatch error naming both — the version this one replaced
// included: a cartridge built for it does not name its response streams'
// outputs, and nothing downstream could read it.
func Test7001_handshake_rejects_another_version(t *testing.T) {
	hostRead, cartridgeWrite := net.Pipe()
	cartridgeRead, hostWrite := net.Pipe()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reader := NewFrameReader(cartridgeRead)
		writer := NewFrameWriter(cartridgeWrite)

		// A cartridge of the previous protocol: replies to the host HELLO with a version=5 HELLO.
		if _, err := reader.ReadFrame(); err != nil {
			t.Errorf("cartridge failed to read host HELLO: %v", err)
			return
		}
		hello := NewHelloWithManifest(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit, []byte(v4TestManifest), make(PoolStates))
		hello.Version = 5
		hello.Meta["version"] = 5
		if err := writer.WriteFrame(hello); err != nil {
			t.Errorf("cartridge failed to write the HELLO: %v", err)
			return
		}
	}()

	reader := NewFrameReader(hostRead)
	writer := NewFrameWriter(hostWrite)
	_, _, _, err := HandshakeInitiate(reader, writer)

	wg.Wait()
	hostRead.Close()
	hostWrite.Close()
	cartridgeRead.Close()
	cartridgeWrite.Close()

	if err == nil {
		t.Fatal("a HELLO of another version must be rejected")
	}
	msg := err.Error()
	if !strings.Contains(msg, "version") {
		t.Errorf("error must name the version mismatch: %s", msg)
	}
	if !strings.Contains(msg, "ours 6") || !strings.Contains(msg, "theirs 5") {
		t.Errorf("error must state both versions: %s", msg)
	}
}

// TEST7002: initial_credit negotiation picks the element-wise minimum of the two proposals
func Test7002_initial_credit_negotiated_minimum(t *testing.T) {
	// Cartridge proposes a smaller window than the host default (32) → 8 wins.
	smaller := DefaultLimits()
	smaller.InitialCredit = 8
	_, hostLimits, hostErr, cartLimits, cartErr := runV4Handshake(t, smaller)
	if hostErr != nil {
		t.Fatalf("v4 handshake must succeed: %v", hostErr)
	}
	if hostLimits.InitialCredit != 8 {
		t.Errorf("expected host initial_credit 8, got %d", hostLimits.InitialCredit)
	}
	if cartErr != nil {
		t.Fatalf("cartridge side must succeed: %v", cartErr)
	}
	if cartLimits.InitialCredit != 8 {
		t.Errorf("expected cartridge initial_credit 8, got %d", cartLimits.InitialCredit)
	}

	// Cartridge proposes a larger window (128) → the host default 32 wins.
	larger := DefaultLimits()
	larger.InitialCredit = 128
	_, hostLimits2, hostErr2, cartLimits2, cartErr2 := runV4Handshake(t, larger)
	if hostErr2 != nil {
		t.Fatalf("v4 handshake must succeed: %v", hostErr2)
	}
	if hostLimits2.InitialCredit != DefaultInitialCredit {
		t.Errorf("expected host initial_credit %d, got %d", DefaultInitialCredit, hostLimits2.InitialCredit)
	}
	if cartErr2 != nil {
		t.Fatalf("cartridge side must succeed: %v", cartErr2)
	}
	if cartLimits2.InitialCredit != DefaultInitialCredit {
		t.Errorf("expected cartridge initial_credit %d, got %d", DefaultInitialCredit, cartLimits2.InitialCredit)
	}
}

// TEST7008: v4 unsigned metadata rejects values that are not non-negative integers.
func Test7008_extractUint64FromMeta_rejects_invalid_numeric_values(t *testing.T) {
	invalid := []interface{}{-1, int64(-1), -1.0, 1.5, math.Inf(1), math.NaN()}
	for _, value := range invalid {
		if decoded, ok := extractUint64FromMeta(map[string]interface{}{"drops_total": value}, "drops_total"); ok {
			t.Fatalf("invalid drops_total %v decoded as %d", value, decoded)
		}
	}

	for _, value := range []interface{}{0, int64(1), uint64(2), float64(3)} {
		if _, ok := extractUint64FromMeta(map[string]interface{}{"drops_total": value}, "drops_total"); !ok {
			t.Fatalf("valid drops_total %v was rejected", value)
		}
	}
}

// TEST1954: a Cancel frame is attributed through Meta exactly like an ERR
// frame — code / attribution_class / message — and every attributed reason
// round-trips through the codec; the wire carries the class token under the
// meta key, never a numeric frame key.
func Test1954_cancel_attribution_roundtrips_in_meta(t *testing.T) {
	for _, reason := range []CancelReason{
		UserCancelReason(true),
		CollateralCancelReason(AttributionClassResource, "step s3 (cap:x) failed: GPU_OUT_OF_MEMORY"),
		HostCancelReason(AttributionClassEnvironment, "stale for 1800 s", false),
	} {
		frame := NewCancelFrame(NewMessageIdFromUint(7), reason)
		encoded, err := EncodeFrame(frame)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		decoded, err := DecodeFrame(encoded)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		got, ok := decoded.CancelReason()
		if !ok || !got.Equal(reason) {
			t.Fatalf("reason mismatch: want %+v got %+v (ok=%v)", reason, got, ok)
		}
		if decoded.Meta["attribution_class"] != reason.Class.String() {
			t.Fatalf("meta.attribution_class = %v, want %q", decoded.Meta["attribution_class"], reason.Class.String())
		}
		if decoded.Meta["code"] != *reason.Code {
			t.Fatalf("meta.code = %v, want %q", decoded.Meta["code"], *reason.Code)
		}
	}
	if !UserCancelReason(false).IsUser() || CollateralCancelReason(AttributionClassInput, "x").IsUser() {
		t.Fatal("IsUser must single out the operator's cancel")
	}
}

// TEST1955: a Cancel WITHOUT attribution is still a cancel — it encodes with
// no Meta, decodes as UnattributedCancelReason, and its terminal reads
// CANCELLED / internal; an unknown class token in Meta degrades to "no
// class", never to a rejected frame (a cancel must always act). A CloseStream
// frame is its own type and is never a cancel.
func Test1955_unattributed_cancel_still_cancels_and_close_stream_is_not_a_cancel(t *testing.T) {
	bare := NewCancelFrame(NewMessageIdFromUint(1), UnattributedCancelReason(false))
	if bare.Meta != nil {
		t.Fatal("an unattributed Cancel carries no Meta")
	}
	encoded, err := EncodeFrame(bare)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	reason, ok := decoded.CancelReason()
	if !ok || !reason.Equal(UnattributedCancelReason(false)) {
		t.Fatalf("expected unattributed reason, got %+v", reason)
	}
	if reason.TerminalCode() != "CANCELLED" || reason.TerminalClass() != AttributionClassInternal || reason.TerminalMessage() != "Request cancelled" {
		t.Fatalf("unexpected terminal identity: %q %v %q", reason.TerminalCode(), reason.TerminalClass(), reason.TerminalMessage())
	}

	odd := newFrame(FrameTypeCancel, NewMessageIdFromUint(2))
	odd.Meta = map[string]interface{}{"attribution_class": "because", "message": "operator note"}
	encoded, _ = EncodeFrame(odd)
	decoded, err = DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("a Cancel with an odd class token is never rejected: %v", err)
	}
	reason, _ = decoded.CancelReason()
	if reason.Class != nil || reason.Message == nil || *reason.Message != "operator note" {
		t.Fatalf("unexpected reason: %+v", reason)
	}
	if reason.TerminalMessage() != "Request cancelled: operator note" {
		t.Fatalf("unexpected message: %q", reason.TerminalMessage())
	}

	sid := "mic"
	closeFrame := NewCloseStreamFrame(NewMessageIdFromUint(3), &sid)
	encoded, _ = EncodeFrame(closeFrame)
	decoded, err = DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("decode close_stream: %v", err)
	}
	if decoded.FrameType != FrameTypeCloseStream || decoded.StreamId == nil || *decoded.StreamId != "mic" {
		t.Fatalf("close_stream did not round-trip: %+v", decoded)
	}
	if _, ok := decoded.CancelReason(); ok {
		t.Fatal("a CloseStream is not a cancel")
	}
}
