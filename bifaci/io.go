package bifaci

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	cbor2 "github.com/fxamacker/cbor/v2"
	"github.com/machinefabric/capdag-go/standard"
)

// FrameReader reads length-prefixed CBOR frames from a stream
type FrameReader struct {
	reader io.Reader
	limits Limits
}

// NewFrameReader creates a new FrameReader
func NewFrameReader(r io.Reader) *FrameReader {
	return &FrameReader{
		reader: r,
		limits: DefaultLimits(),
	}
}

// SetLimits updates the reader's limits
func (fr *FrameReader) SetLimits(limits Limits) {
	fr.limits = limits
}

// ReadFrame reads a single frame from the stream
func (fr *FrameReader) ReadFrame() (*Frame, error) {
	// Read 4-byte length prefix (big-endian)
	var lengthBuf [4]byte
	if _, err := io.ReadFull(fr.reader, lengthBuf[:]); err != nil {
		return nil, err
	}

	length := binary.BigEndian.Uint32(lengthBuf[:])

	// Enforce max_frame limit
	if int(length) > fr.limits.MaxFrame {
		return nil, &MalformedFrameError{Err: fmt.Errorf("frame size %d exceeds max_frame limit %d", length, fr.limits.MaxFrame)}
	}

	// Hard limit check
	if int(length) > MaxFrameHardLimit {
		return nil, &MalformedFrameError{Err: fmt.Errorf("frame size %d exceeds hard limit %d", length, MaxFrameHardLimit)}
	}

	// Read CBOR payload. The stream may end cleanly only before a length
	// prefix: one that ends after it, before any of the frame it announced,
	// ended part way through that frame.
	frameBuf := make([]byte, length)
	if _, err := io.ReadFull(fr.reader, frameBuf); err != nil {
		if err == io.EOF {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}

	// Decode frame
	frame, err := DecodeFrame(frameBuf)
	if err != nil {
		return nil, &MalformedFrameError{Err: err}
	}
	return frame, nil
}

// MalformedFrameError says the bytes read from a stream are not a frame: one
// larger than the limits allow, or a payload that does not decode as one. The
// stream itself was read; what it carried is wrong. Every other error from
// ReadFrame is the stream's own: io.EOF between two frames, io.ErrUnexpectedEOF
// part way through one, or the error the read failed with.
type MalformedFrameError struct {
	Err error
}

func (e *MalformedFrameError) Error() string { return e.Err.Error() }

func (e *MalformedFrameError) Unwrap() error { return e.Err }

// FrameWriter writes length-prefixed CBOR frames to a stream
type FrameWriter struct {
	writer io.Writer
	limits Limits
}

// NewFrameWriter creates a new FrameWriter
func NewFrameWriter(w io.Writer) *FrameWriter {
	return &FrameWriter{
		writer: w,
		limits: DefaultLimits(),
	}
}

// SetLimits updates the writer's limits
func (fw *FrameWriter) SetLimits(limits Limits) {
	fw.limits = limits
}

// WriteFrame writes a single frame to the stream
func (fw *FrameWriter) WriteFrame(frame *Frame) error {
	// Encode frame to CBOR
	frameBuf, err := EncodeFrame(frame)
	if err != nil {
		return err
	}

	// Enforce max_frame limit
	if len(frameBuf) > fw.limits.MaxFrame {
		return fmt.Errorf("encoded frame size %d exceeds max_frame limit %d", len(frameBuf), fw.limits.MaxFrame)
	}

	// Hard limit check
	if len(frameBuf) > MaxFrameHardLimit {
		return fmt.Errorf("encoded frame size %d exceeds hard limit %d", len(frameBuf), MaxFrameHardLimit)
	}

	// Write 4-byte length prefix (big-endian)
	var lengthBuf [4]byte
	binary.BigEndian.PutUint32(lengthBuf[:], uint32(len(frameBuf)))
	if _, err := fw.writer.Write(lengthBuf[:]); err != nil {
		return err
	}

	// Write CBOR payload
	if _, err := fw.writer.Write(frameBuf); err != nil {
		return err
	}

	return nil
}

// WriteResponseWithChunking writes a response with automatic chunking for large payloads.
// Uses stream multiplexing protocol: STREAM_START + CHUNK + STREAM_END + END
func (fw *FrameWriter) WriteResponseWithChunking(requestId MessageId, streamId string, mediaUrn string, payload []byte) error {
	// Send STREAM_START
	startFrame := NewStreamStart(requestId, streamId, mediaUrn, nil)
	if err := fw.WriteFrame(startFrame); err != nil {
		return err
	}

	// Send CHUNKs if payload is large.
	//
	// Every CHUNK is emitted with seq=0. Sequence numbers are NOT a
	// per-chunk ordinal — they are assigned later by the SeqAssigner at
	// the output/multiplexing stage, where they order frames ACROSS
	// interleaved flows. Ordering WITHIN this stream is carried by
	// chunk_index (0, 1, 2, …). Baking an incrementing seq here would
	// double-assign and corrupt the reorder buffer's sequencing once the
	// frames pass through the SeqAssigner. Mirrors Rust write_chunked.
	chunkIndex := uint64(0)
	if len(payload) > 0 {
		offset := 0

		for offset < len(payload) {
			remaining := len(payload) - offset
			chunkSize := min(remaining, fw.limits.MaxChunk)
			chunkData := payload[offset : offset+chunkSize]

			checksum := ComputeChecksum(chunkData)
			frame := NewChunk(requestId, streamId, 0, chunkData, chunkIndex, checksum)
			if err := fw.WriteFrame(frame); err != nil {
				return err
			}

			offset += chunkSize
			chunkIndex++
		}
	}

	// Send STREAM_END
	endStreamFrame := NewStreamEnd(requestId, streamId, chunkIndex)
	if err := fw.WriteFrame(endStreamFrame); err != nil {
		return err
	}

	// Send END
	endFrame := NewEnd(requestId, nil)
	return fw.WriteFrame(endFrame)
}

// HandshakeAccept performs handshake from cartridge side. poolStates is the
// cartridge's mandatory concurrency-pool state map (see pools.go).
func HandshakeAccept(reader *FrameReader, writer *FrameWriter, manifestData []byte, poolStates PoolStates) (Limits, error) {
	// 1. Read HELLO from host
	helloFrame, err := reader.ReadFrame()
	if err != nil {
		return Limits{}, fmt.Errorf("failed to read HELLO: %w", err)
	}

	if helloFrame.FrameType != FrameTypeHello {
		return Limits{}, errors.New("expected HELLO frame")
	}

	// Protocol version must match exactly (L1). No cross-version operation.
	// (matches Rust handshake_accept)
	theirVersion, err := helloVersion(helloFrame)
	if err != nil {
		return Limits{}, err
	}
	if theirVersion != ProtocolVersion {
		return Limits{}, fmt.Errorf("protocol version mismatch: ours %d, theirs %d", ProtocolVersion, theirVersion)
	}

	// 2. Decode host limits from Meta map
	hostLimits, err := requiredHelloLimits(helloFrame)
	if err != nil {
		return Limits{}, err
	}

	// 3. Send HELLO back with manifest
	responseFrame := NewHelloWithManifest(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit, manifestData, poolStates)
	if err := writer.WriteFrame(responseFrame); err != nil {
		return Limits{}, fmt.Errorf("failed to write HELLO response: %w", err)
	}

	// 4. Negotiate limits (min of both sides)
	return NegotiateLimits(DefaultLimits(), hostLimits)
}

// HandshakeInitiate performs handshake from host side. Returns the
// cartridge's manifest bytes, the negotiated limits, and the cartridge's
// mandatory concurrency-pool state map (a missing or malformed map is a
// protocol violation, never a default).
func HandshakeInitiate(reader *FrameReader, writer *FrameWriter) ([]byte, Limits, PoolStates, error) {
	// 1. Send HELLO with our limits
	helloFrame := NewHello(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit)
	if err := writer.WriteFrame(helloFrame); err != nil {
		return nil, Limits{}, nil, fmt.Errorf("failed to write HELLO: %w", err)
	}

	// 2. Read HELLO response with manifest
	responseFrame, err := reader.ReadFrame()
	if err != nil {
		return nil, Limits{}, nil, fmt.Errorf("failed to read HELLO response: %w", err)
	}

	if responseFrame.FrameType != FrameTypeHello {
		return nil, Limits{}, nil, errors.New("expected HELLO response")
	}

	// Protocol version must match exactly (L1). No cross-version operation.
	// (matches Rust handshake)
	theirVersion, err := helloVersion(responseFrame)
	if err != nil {
		return nil, Limits{}, nil, err
	}
	if theirVersion != ProtocolVersion {
		return nil, Limits{}, nil, fmt.Errorf("protocol version mismatch: ours %d, theirs %d", ProtocolVersion, theirVersion)
	}

	// 3. Extract manifest from Meta map
	var manifestData []byte
	if responseFrame.Meta != nil {
		if manifest, ok := responseFrame.Meta["manifest"].([]byte); ok {
			manifestData = manifest
		}
	}
	// The pool-state map is MANDATORY on a cartridge HELLO (see pools.go):
	// a missing or malformed map is a protocol violation, never a default.
	poolBytes := responseFrame.PoolStateBytes()
	if poolBytes == nil {
		return nil, Limits{}, nil, errors.New("cartridge HELLO missing required concurrency-pool state map")
	}
	poolStates, err := DecodePoolStates(poolBytes)
	if err != nil {
		return nil, Limits{}, nil, fmt.Errorf("cartridge HELLO pool-state map: %w", err)
	}

	// 4. Extract cartridge limits from Meta map
	cartridgeLimits, err := requiredHelloLimits(responseFrame)
	if err != nil {
		return nil, Limits{}, nil, err
	}

	// 5. Negotiate limits
	negotiated, err := NegotiateLimits(DefaultLimits(), cartridgeLimits)
	if err != nil {
		return nil, Limits{}, nil, err
	}

	return manifestData, negotiated, poolStates, nil
}

// helloVersion reads the required protocol version declared by HELLO itself.
// The envelope version is independently validated by DecodeFrame; it is not a
// substitute for the v4 HELLO contract.
func helloVersion(f *Frame) (uint8, error) {
	if f.Meta == nil {
		return 0, errors.New("protocol violation: HELLO missing version")
	}
	value := extractIntFromMeta(f.Meta, "version")
	if value <= 0 || value > 255 {
		return 0, errors.New("protocol violation: HELLO version must be a positive uint8")
	}
	return uint8(value), nil
}

func requiredHelloLimits(f *Frame) (Limits, error) {
	if f.Meta == nil {
		return Limits{}, errors.New("protocol violation: HELLO missing limits")
	}
	limits := Limits{
		MaxFrame:         extractIntFromMeta(f.Meta, "max_frame"),
		MaxChunk:         extractIntFromMeta(f.Meta, "max_chunk"),
		MaxReorderBuffer: extractIntFromMeta(f.Meta, "max_reorder_buffer"),
		InitialCredit:    extractIntFromMeta(f.Meta, "initial_credit"),
	}
	if limits.MaxFrame <= 0 {
		return Limits{}, errors.New("protocol violation: HELLO missing positive max_frame")
	}
	if limits.MaxChunk <= 0 {
		return Limits{}, errors.New("protocol violation: HELLO missing positive max_chunk")
	}
	if limits.MaxReorderBuffer <= 0 {
		return Limits{}, errors.New("protocol violation: HELLO missing positive max_reorder_buffer")
	}
	if limits.InitialCredit <= 0 {
		return Limits{}, errors.New("protocol violation: HELLO missing positive initial_credit")
	}
	return limits, nil
}

// =============================================================================
// IDENTITY VERIFICATION
// =============================================================================

// identityNonce returns the CBOR-encoded Text("bifaci") — a deterministic
// 7-byte nonce for identity verification. (matches Rust identity_nonce)
func identityNonce() []byte {
	buf, err := cbor2.Marshal("bifaci")
	if err != nil {
		panic("BUG: failed to encode identity nonce")
	}
	return buf
}

// VerifyIdentity verifies a connection by invoking the identity capability.
//
// Sends a REQ with CAP_IDENTITY carrying the "bifaci" nonce with proper
// XID and seq assignment, then verifies the response echoes it back unchanged.
// This proves the entire protocol stack works end-to-end before the connection
// is considered live.
//
// Must be called after handshake, before any other traffic.
// (matches Rust verify_identity)
func VerifyIdentity(reader *FrameReader, writer *FrameWriter) error {
	return verifyIdentityWith(reader, writer, identityProbeFrames(NewMessageIdRandom(), NewMessageIdFromUint(0)))
}

// verifyAddressedIdentity is the switch's identity check of a master: the
// probe of VerifyIdentity, addressed to the cartridge target, as the switch
// addresses every call it sends a host.
func verifyAddressedIdentity(reader *FrameReader, writer *FrameWriter, target CartridgeAddress) error {
	frames := identityProbeFrames(NewMessageIdRandom(), NewMessageIdFromUint(0))
	target.Stamp(frames[0])
	return verifyIdentityWith(reader, writer, frames)
}

// verifyIdentityWith sends the probe frames and checks the echo.
func verifyIdentityWith(reader *FrameReader, writer *FrameWriter, frames []*Frame) error {
	seq := NewSeqAssigner()
	for _, frame := range frames {
		seq.Assign(frame)
		if err := writer.WriteFrame(frame); err != nil {
			return err
		}
	}

	var echo identityEcho
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			if err == io.EOF {
				return errors.New("Connection closed during identity verification")
			}
			return err
		}
		done, err := echo.accept(frame)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
	}
}

// identityProbeFrames is the identity probe for request rid on routing id
// xid: REQ(CAP_IDENTITY), STREAM_START, one CHUNK carrying the nonce wrapped
// as one CBOR byte string, STREAM_END(1) and END. The handshake's
// verification and every relay-switch probe send exactly these; the caller
// assigns their seq.
func identityProbeFrames(rid MessageId, xid MessageId) []*Frame {
	const streamID = "identity-verify"
	cborNonce, err := cbor2.Marshal(identityNonce())
	if err != nil {
		panic(fmt.Sprintf("BUG: failed to CBOR-encode the identity nonce: %v", err))
	}
	scalar := false
	frames := []*Frame{
		NewReq(rid, standard.CapIdentity, []byte{}, "application/cbor"),
		NewStreamStart(rid, streamID, "media:", &scalar),
		NewChunk(rid, streamID, 0, cborNonce, 0, ComputeChecksum(cborNonce)),
		NewStreamEnd(rid, streamID, 1),
		NewEnd(rid, nil),
	}
	for _, frame := range frames {
		routing := xid
		frame.RoutingId = &routing
	}
	return frames
}

// identityEcho judges an identity echo frame by frame: each CHUNK must carry a
// CBOR byte string, their concatenation at END must be the nonce, and an ERR
// is the probe failing. The handshake's verification and every relay-switch
// probe judge the echo the same way.
type identityEcho struct {
	bytes []byte
}

// accept takes the next frame of the echo: done when the echo is complete and
// right, an error naming what is wrong otherwise.
func (e *identityEcho) accept(frame *Frame) (bool, error) {
	switch frame.FrameType {
	case FrameTypeChunk:
		var value interface{}
		if err := cbor2.Unmarshal(frame.Payload, &value); err != nil {
			return false, fmt.Errorf("Failed to decode CBOR chunk: %w", err)
		}
		bytes, ok := value.([]byte)
		if !ok {
			return false, fmt.Errorf("Expected bytes chunk, got %#v", value)
		}
		e.bytes = append(e.bytes, bytes...)
		return false, nil
	case FrameTypeEnd:
		nonce := identityNonce()
		if !bytesEqual(e.bytes, nonce) {
			return false, fmt.Errorf(
				"Identity verification failed: payload mismatch (expected %d bytes, got %d)",
				len(nonce), len(e.bytes),
			)
		}
		return true, nil
	case FrameTypeErr:
		code := frame.ErrorCode()
		if code == "" {
			return false, errors.New("ERR frame missing required text code")
		}
		msg := frame.ErrorMessage()
		if msg == "" {
			return false, errors.New("ERR frame missing required text message")
		}
		return false, fmt.Errorf("Identity verification failed: [%s] %s", code, msg)
	case FrameTypeStreamStart, FrameTypeStreamEnd, FrameTypeLog, FrameTypeCredit, FrameTypeHeartbeat:
		// Control/side-channel frames are legal ANYWHERE during the probe
		// (12.4: LOG interleaves without affecting data flow; CREDIT and
		// HEARTBEAT are the control plane the writer gate itself exempts,
		// L4). A cartridge crediting its probe input as it consumes (L10)
		// must not fail identity verification.
		return false, nil
	default:
		return false, fmt.Errorf("Identity verification: unexpected frame type %v", frame.FrameType)
	}
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// EncodeCBOR encodes Limits to CBOR
func EncodeCBOR(limits Limits) ([]byte, error) {
	m := map[string]int{
		"max_frame":          limits.MaxFrame,
		"max_chunk":          limits.MaxChunk,
		"max_reorder_buffer": limits.MaxReorderBuffer,
	}
	return cbor2.Marshal(m)
}

// DecodeCBOR decodes CBOR to Limits
func DecodeCBOR(data []byte, limits *Limits) error {
	var m map[string]interface{}
	if err := cbor2.Unmarshal(data, &m); err != nil {
		return err
	}

	if maxFrameVal, ok := m["max_frame"]; ok {
		if maxFrame, ok := maxFrameVal.(uint64); ok {
			limits.MaxFrame = int(maxFrame)
		}
	}
	if maxChunkVal, ok := m["max_chunk"]; ok {
		if maxChunk, ok := maxChunkVal.(uint64); ok {
			limits.MaxChunk = int(maxChunk)
		}
	}

	return nil
}
