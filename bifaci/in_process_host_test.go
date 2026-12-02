package bifaci

import (
	"encoding/json"
	"strings"
	"testing"

	cbor2 "github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
)

// echoHandler accumulates input and echoes raw bytes back.
type echoHandler struct{}

func (echoHandler) HandleRequest(_ string, input <-chan Frame, output *ResponseWriter, _ PeerInvoker, _ NetworkAccess) {
	args, meta, err := AccumulateInput(input)
	if err != nil {
		output.EmitError("ACCUMULATE_ERROR", err.Error())
		return
	}
	var data []byte
	for _, a := range args {
		data = append(data, a.Value...)
	}
	output.EmitResponseWithMeta(nil, data, meta)
}

func makeTestCap(t *testing.T, urnStr string) cap.Cap {
	t.Helper()
	capUrn, err := urn.NewCapUrnFromString(urnStr)
	require.NoError(t, err)
	return cap.Cap{
		Urn:      capUrn,
		Version:  1,
		Title:    "test",
		Aliases:  []string{"test"},
		Metadata: map[string]string{},
		Args:     []cap.CapArg{},
	}
}

// cborBytesPayload builds a CBOR-encoded chunk payload from raw bytes
// (matching BuildRequestFrames).
func cborBytesPayload(t *testing.T, data []byte) []byte {
	t.Helper()
	buf, err := cbor2.Marshal(data)
	require.NoError(t, err)
	return buf
}

// TEST7201: every response stream the in-process host opens states its
// cardinality: a handler's response stream and the identity echo each open
// with is_sequence false, so the engine's output audit can hold them to the
// declared shape.
func Test7201_ResponseStreamsStateIsSequence(t *testing.T) {
	capUrn := `cap:in="media:text";echo;out="media:text"`
	handlers := []HandlerRegistration{{Name: "echo", Caps: []cap.Cap{makeTestCap(t, capUrn)}, Handler: echoHandler{}}}
	host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), handlers)
	hostConn, testConn := createSocketPair(t)
	defer hostConn.Close()
	defer testConn.Close()
	hostDone := make(chan error, 1)
	go func() { hostDone <- host.Run(hostConn, hostConn) }()
	reader := NewFrameReader(testConn)
	writer := NewFrameWriter(testConn)
	require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))
	_, err := reader.ReadFrame()
	require.NoError(t, err)

	cases := []struct {
		xid     uint64
		cap     string
		stream  string
		media   string
		payload []byte
	}{
		{1, capUrn, "arg0", "media:text", cborBytesPayload(t, []byte("hello"))},
		{2, standard.CapIdentity, "identity-verify", "media:", identityNonce()},
	}
	for _, c := range cases {
		rid := NewMessageIdRandom()
		req := NewReq(rid, c.cap, []byte{}, "application/cbor")
		InProcessHostIdentityForTest("in-process-test").Address().Stamp(req)
		xid := NewMessageIdFromUint(c.xid)
		req.RoutingId = &xid
		require.NoError(t, writer.WriteFrame(req))
		require.NoError(t, writer.WriteFrame(NewStreamStart(rid, c.stream, c.media, nil)))
		require.NoError(t, writer.WriteFrame(NewChunk(rid, c.stream, 0, c.payload, 0, ComputeChecksum(c.payload))))
		require.NoError(t, writer.WriteFrame(NewStreamEnd(rid, c.stream, 1)))
		require.NoError(t, writer.WriteFrame(NewEnd(rid, nil)))

		start, err := reader.ReadFrame()
		require.NoError(t, err)
		require.Equal(t, FrameTypeStreamStart, start.FrameType, c.cap)
		require.NotNil(t, start.IsSequence, "%s: the response stream states its cardinality", c.cap)
		assert.False(t, *start.IsSequence, "%s: the response stream is scalar", c.cap)
		for {
			f, err := reader.ReadFrame()
			require.NoError(t, err)
			if f.FrameType == FrameTypeEnd {
				break
			}
		}
	}

	testConn.Close()
	require.NoError(t, <-hostDone)
}

// labellingHandler answers every request with an empty JSON list, labelled as
// it is told.
type labellingHandler struct{ label *urn.MediaUrn }

func (h labellingHandler) HandleRequest(_ string, input <-chan Frame, output *ResponseWriter, _ PeerInvoker, _ NetworkAccess) {
	if _, _, err := AccumulateInput(input); err != nil {
		output.EmitError("ACCUMULATE_ERROR", err.Error())
		return
	}
	output.EmitResponse(h.label, []byte("[]"))
}

// TEST7274: a handler in the in-process host labels its response as a
// cartridge runtime's handler does. Stating no label sends the label the
// served cap's effect derives; a label inside a declared cap's out= is sent as
// stated; a label outside it, or any label for an effect=none cap, sends ERR
// HANDLER_ERROR naming both labels, and no response stream.
func Test7274_InProcessHandlerStatesItsLabelInsideTheCap(t *testing.T) {
	save := `cap:in="media:enc=utf8;fmt=json;!ext";save;out="media:enc=utf8;fmt=json;?list;?record"`
	tidy := `cap:effect=none;in="media:enc=utf8;fmt=json";tidy;out="media:enc=utf8;fmt=json"`
	media := func(text string) *urn.MediaUrn {
		parsed, err := urn.NewMediaUrnFromString(text)
		require.NoError(t, err)
		return parsed
	}
	declaredOut := media("media:enc=utf8;fmt=json;?list;?record").String()
	listOfRecords := media("media:enc=utf8;fmt=json;list;record")
	yaml := media("media:enc=utf8;fmt=yaml")

	// The frames the host sends for one request to capUrn, served by a
	// handler that states label, up to its terminal.
	answer := func(capUrn string, label *urn.MediaUrn) []Frame {
		handlers := []HandlerRegistration{{Name: "labelling", Caps: []cap.Cap{makeTestCap(t, capUrn)}, Handler: labellingHandler{label}}}
		host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), handlers)
		hostConn, testConn := createSocketPair(t)
		defer hostConn.Close()
		hostDone := make(chan error, 1)
		go func() { hostDone <- host.Run(hostConn, hostConn) }()
		reader := NewFrameReader(testConn)
		writer := NewFrameWriter(testConn)
		require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))
		notify, err := reader.ReadFrame()
		require.NoError(t, err)
		require.Equal(t, FrameTypeRelayNotify, notify.FrameType)

		rid := NewMessageIdRandom()
		req := NewReq(rid, capUrn, []byte{}, "application/cbor")
		InProcessHostIdentityForTest("in-process-test").Address().Stamp(req)
		xid := NewMessageIdFromUint(1)
		req.RoutingId = &xid
		payload := cborBytesPayload(t, []byte("[]"))
		require.NoError(t, writer.WriteFrame(req))
		require.NoError(t, writer.WriteFrame(NewStreamStart(rid, "arg0", "media:enc=utf8;fmt=json", nil)))
		require.NoError(t, writer.WriteFrame(NewChunk(rid, "arg0", 0, payload, 0, ComputeChecksum(payload))))
		require.NoError(t, writer.WriteFrame(NewStreamEnd(rid, "arg0", 1)))
		require.NoError(t, writer.WriteFrame(NewEnd(rid, nil)))

		var frames []Frame
		for {
			frame, err := reader.ReadFrame()
			require.NoError(t, err)
			frames = append(frames, *frame)
			if frame.FrameType == FrameTypeEnd || frame.FrameType == FrameTypeErr {
				break
			}
		}
		testConn.Close()
		require.NoError(t, <-hostDone)
		return frames
	}
	labelOf := func(frames []Frame) string {
		require.Equal(t, FrameTypeEnd, frames[len(frames)-1].FrameType, "%+v", frames)
		for _, frame := range frames {
			if frame.FrameType == FrameTypeStreamStart {
				return *frame.MediaUrn
			}
		}
		t.Fatalf("the response opens no stream: %+v", frames)
		return ""
	}
	refusal := func(frames []Frame) string {
		require.Len(t, frames, 1, "the refusal is the request's only frame: %+v", frames)
		require.Equal(t, FrameTypeErr, frames[0].FrameType)
		require.Equal(t, "HANDLER_ERROR", frames[0].ErrorCode())
		return frames[0].ErrorMessage()
	}

	assert.Equal(t, declaredOut, labelOf(answer(save, nil)), "no label: the derived one")
	assert.Equal(t, listOfRecords.String(), labelOf(answer(save, listOfRecords)))

	outside := refusal(answer(save, yaml))
	assert.Contains(t, outside, yaml.String())
	assert.Contains(t, outside, declaredOut)
	fixed := refusal(answer(tidy, listOfRecords))
	assert.Contains(t, fixed, "fixed by its input")
	assert.Contains(t, fixed, listOfRecords.String())
	assert.Equal(t, media("media:enc=utf8;fmt=json").String(), labelOf(answer(tidy, nil)))
}

// TEST6748: InProcessCartridgeHost routes REQ to matching handler and returns response
func Test6748_RoutesReqToHandler(t *testing.T) {
	capUrn := `cap:in="media:text";echo;out="media:text"`
	c := makeTestCap(t, capUrn)
	handlers := []HandlerRegistration{{
		Name:    "echo",
		Caps:    []cap.Cap{c},
		Handler: echoHandler{},
	}}

	host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), handlers)

	hostConn, testConn := createSocketPair(t)
	defer hostConn.Close()
	defer testConn.Close()

	hostDone := make(chan error, 1)
	go func() { hostDone <- host.Run(hostConn, hostConn) }()

	reader := NewFrameReader(testConn)
	writer := NewFrameWriter(testConn)
	// The switch gives its policy before it routes anything (12.2 §Policy).
	require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))

	// First frame should be RelayNotify with manifest
	notify, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeRelayNotify, notify.FrameType)
	manifest, err := notify.RelayNotifyManifest()
	require.NoError(t, err)
	var payload RelayNotifyCapabilitiesPayload
	require.NoError(t, json.Unmarshal(manifest, &payload))
	caps := payload.CapURNs()
	assert.GreaterOrEqual(t, len(caps), 2) // identity + echo cap
	assert.Equal(t, standard.CapIdentity, caps[0])
	// The InProcessCartridgeHost wraps its handlers in one synthetic
	// installed-cartridge entry so the wire schema (cap_groups inside
	// installed_cartridges) is satisfied.
	assert.Len(t, payload.InstalledCartridges, 1)
	// The in-process host declares whatever identity its embedder supplied;
	// the manifest round-trips that id verbatim, no synthetic placeholder.
	assert.Equal(t, "in-process-test", payload.InstalledCartridges[0].Id)

	// Send a REQ + STREAM_START + CHUNK (CBOR-encoded) + STREAM_END + END
	rid := NewMessageIdRandom()
	req := NewReq(rid, capUrn, []byte{}, "application/cbor")
	InProcessHostIdentityForTest("in-process-test").Address().Stamp(req)
	xid := NewMessageIdFromUint(1)
	req.RoutingId = &xid
	require.NoError(t, writer.WriteFrame(req))

	ss := NewStreamStart(rid, "arg0", "media:text", nil)
	require.NoError(t, writer.WriteFrame(ss))

	payloadBytes := cborBytesPayload(t, []byte("hello world"))
	checksum := ComputeChecksum(payloadBytes)
	chunk := NewChunk(rid, "arg0", 0, payloadBytes, 0, checksum)
	require.NoError(t, writer.WriteFrame(chunk))

	se := NewStreamEnd(rid, "arg0", 1)
	require.NoError(t, writer.WriteFrame(se))

	end := NewEnd(rid, nil)
	require.NoError(t, writer.WriteFrame(end))

	// Read response: STREAM_START + CHUNK (CBOR-encoded) + STREAM_END + END
	respSs, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeStreamStart, respSs.FrameType)
	assert.True(t, respSs.Id.Equals(rid))
	require.NotNil(t, respSs.StreamId)
	assert.Equal(t, "result", *respSs.StreamId)

	respChunk, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeChunk, respChunk.FrameType)
	respData, err := DecodeChunkPayload(respChunk.Payload)
	require.NoError(t, err)
	assert.Equal(t, []byte("hello world"), respData)

	respSe, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeStreamEnd, respSe.FrameType)

	respEnd, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeEnd, respEnd.FrameType)

	testConn.Close()
	require.NoError(t, <-hostDone)
}

// TEST1961: the in-process host answers a Cancel in the cancel's OWN
// attribution — ERR ABORTED/resource for a host abort (message carries the
// reason), ERR ABORTED_COLLATERAL with the originating failure's class for
// collateral, ERR CANCELLED/user for an operator's cancel, and ERR
// CANCELLED/internal for an UNATTRIBUTED cancel, which still cancels. A
// CloseStream is a no-op for a handler with no live feed: the request
// continues and completes normally with END.
func Test1961_cancel_terminal_carries_its_attribution(t *testing.T) {
	capUrn := `cap:in="media:text";echo;out="media:text"`
	run := func(t *testing.T, control *Frame) *Frame {
		c := makeTestCap(t, capUrn)
		handlers := []HandlerRegistration{{Name: "echo", Caps: []cap.Cap{c}, Handler: echoHandler{}}}
		host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), handlers)
		hostConn, testConn := createSocketPair(t)
		defer hostConn.Close()
		defer testConn.Close()
		hostDone := make(chan error, 1)
		go func() { hostDone <- host.Run(hostConn, hostConn) }()
		reader := NewFrameReader(testConn)
		writer := NewFrameWriter(testConn)
		// The switch gives its policy before it routes anything (12.2 §Policy).
		require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))
		notify, err := reader.ReadFrame()
		require.NoError(t, err)
		require.Equal(t, FrameTypeRelayNotify, notify.FrameType)

		// Open the request and its input stream, but do not END it — the
		// handler is active when the control frame arrives.
		rid := NewMessageIdRandom()
		req := NewReq(rid, capUrn, []byte{}, "application/cbor")
		InProcessHostIdentityForTest("in-process-test").Address().Stamp(req)
		xid := NewMessageIdFromUint(1)
		req.RoutingId = &xid
		require.NoError(t, writer.WriteFrame(req))
		require.NoError(t, writer.WriteFrame(NewStreamStart(rid, "arg0", "media:text", nil)))

		control.Id = rid
		control.RoutingId = &xid
		require.NoError(t, writer.WriteFrame(control))

		var outcome *Frame
		if control.FrameType == FrameTypeCloseStream {
			// Finish the request: it was never cancelled.
			payloadBytes := cborBytesPayload(t, []byte("still here"))
			require.NoError(t, writer.WriteFrame(NewChunk(rid, "arg0", 0, payloadBytes, 0, ComputeChecksum(payloadBytes))))
			require.NoError(t, writer.WriteFrame(NewStreamEnd(rid, "arg0", 1)))
			require.NoError(t, writer.WriteFrame(NewEnd(rid, nil)))
			for {
				frame, err := reader.ReadFrame()
				require.NoError(t, err)
				require.True(t, frame.Id.Equals(rid))
				require.NotEqual(t, FrameTypeErr, frame.FrameType, "a CloseStream never aborts")
				outcome = frame
				if frame.FrameType == FrameTypeEnd {
					break
				}
			}
		} else {
			// The cancel's ERR is the request's first and only frame. This
			// once read on to the first ERR, because one run in forty-eight
			// got the handler's STREAM_START — and sometimes its END — before
			// the ERR. That was the defect, not noise: closing a cancelled
			// handler's input looked like the end of its input, so the
			// handler answered a request that had been cancelled, and the
			// request got two terminals. The host now queues the cancel's ERR
			// before it closes the handler's input, so the ERR is the
			// request's terminal, and its writer suppresses whatever the
			// handler emits after it (TEST345).
			frame, err := reader.ReadFrame()
			require.NoError(t, err)
			require.True(t, frame.Id.Equals(rid))
			outcome = frame
		}
		testConn.Close()
		require.NoError(t, <-hostDone)
		return outcome
	}
	cancel := func(reason CancelReason) *Frame { return NewCancelFrame(NewMessageIdFromUint(0), reason) }

	errFrame := run(t, cancel(HostCancelReason(AttributionClassResource, "memory pressure relief", false)))
	assert.Equal(t, FrameTypeErr, errFrame.FrameType)
	assert.Equal(t, "ABORTED", errFrame.ErrorCode())
	class, err := errFrame.AttributionClass()
	require.NoError(t, err)
	assert.Equal(t, AttributionClassResource, class)
	assert.Contains(t, errFrame.ErrorMessage(), "memory pressure relief")

	errFrame = run(t, cancel(CollateralCancelReason(AttributionClassInput, "step s1 failed")))
	assert.Equal(t, "ABORTED_COLLATERAL", errFrame.ErrorCode())
	class, _ = errFrame.AttributionClass()
	assert.Equal(t, AttributionClassInput, class)

	errFrame = run(t, cancel(UserCancelReason(false)))
	assert.Equal(t, "CANCELLED", errFrame.ErrorCode())
	class, _ = errFrame.AttributionClass()
	assert.Equal(t, AttributionClassUser, class)

	errFrame = run(t, cancel(UnattributedCancelReason(false)))
	assert.Equal(t, "CANCELLED", errFrame.ErrorCode(), "an unattributed Cancel still cancels")
	class, _ = errFrame.AttributionClass()
	assert.Equal(t, AttributionClassInternal, class)

	endFrame := run(t, NewCloseStreamFrame(NewMessageIdFromUint(0), nil))
	assert.Equal(t, FrameTypeEnd, endFrame.FrameType)
}

// TEST6749: InProcessCartridgeHost handles identity verification (echo nonce)
func Test6749_IdentityVerification(t *testing.T) {
	host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), nil)

	hostConn, testConn := createSocketPair(t)
	defer hostConn.Close()
	defer testConn.Close()

	hostDone := make(chan error, 1)
	go func() { hostDone <- host.Run(hostConn, hostConn) }()

	reader := NewFrameReader(testConn)
	writer := NewFrameWriter(testConn)
	// The switch gives its policy before it routes anything (12.2 §Policy).
	require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))

	// Skip RelayNotify
	_, err := reader.ReadFrame()
	require.NoError(t, err)

	// Send identity verification
	rid := NewMessageIdRandom()
	req := NewReq(rid, standard.CapIdentity, []byte{}, "application/cbor")
	InProcessHostIdentityForTest("in-process-test").Address().Stamp(req)
	xid := NewMessageIdFromUint(0)
	req.RoutingId = &xid
	require.NoError(t, writer.WriteFrame(req))

	// Send nonce via stream (already CBOR-encoded by identityNonce)
	nonce := identityNonce()
	ss := NewStreamStart(rid, "identity-verify", "media:", nil)
	require.NoError(t, writer.WriteFrame(ss))

	checksum := ComputeChecksum(nonce)
	chunk := NewChunk(rid, "identity-verify", 0, nonce, 0, checksum)
	require.NoError(t, writer.WriteFrame(chunk))

	se := NewStreamEnd(rid, "identity-verify", 1)
	require.NoError(t, writer.WriteFrame(se))

	end := NewEnd(rid, nil)
	require.NoError(t, writer.WriteFrame(end))

	// Read echoed response — identity echoes raw bytes (no CBOR decode/encode)
	respSs, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeStreamStart, respSs.FrameType)

	respChunk, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeChunk, respChunk.FrameType)
	assert.Equal(t, nonce, respChunk.Payload)

	respSe, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeStreamEnd, respSe.FrameType)

	respEnd, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeEnd, respEnd.FrameType)

	testConn.Close()
	require.NoError(t, <-hostDone)
}

// TEST7197: The identity cap is recognised by equivalence, not by its text: a
// REQ for the identity spelled with its directions written out, sent before
// any policy, is served as the identity (the only request served before a
// policy), and a REQ whose cap is no cap URN is refused as an invalid request
// naming it.
func Test7197_IdentityRequestRecognisedByEquivalence(t *testing.T) {
	host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), nil)

	hostConn, testConn := createSocketPair(t)
	defer hostConn.Close()
	defer testConn.Close()

	hostDone := make(chan error, 1)
	go func() { hostDone <- host.Run(hostConn, hostConn) }()

	reader := NewFrameReader(testConn)
	writer := NewFrameWriter(testConn)
	_, err := reader.ReadFrame()
	require.NoError(t, err)

	rid := NewMessageIdRandom()
	req := NewReq(rid, "cap:effect=none;in=media:;out=media:", []byte{}, "application/cbor")
	InProcessHostIdentityForTest("in-process-test").Address().Stamp(req)
	xid := NewMessageIdFromUint(0)
	req.RoutingId = &xid
	require.NoError(t, writer.WriteFrame(req))
	nonce := identityNonce()
	require.NoError(t, writer.WriteFrame(NewStreamStart(rid, "identity-verify", "media:", nil)))
	require.NoError(t, writer.WriteFrame(NewChunk(rid, "identity-verify", 0, nonce, 0, ComputeChecksum(nonce))))
	require.NoError(t, writer.WriteFrame(NewStreamEnd(rid, "identity-verify", 1)))
	require.NoError(t, writer.WriteFrame(NewEnd(rid, nil)))

	first, err := reader.ReadFrame()
	require.NoError(t, err)
	require.Equal(t, FrameTypeStreamStart, first.FrameType,
		"the identity spelled out is served before any policy, got %s %s", first.ErrorCode(), first.ErrorMessage())
	echoed, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, nonce, echoed.Payload)
	se, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeStreamEnd, se.FrameType)
	end, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeEnd, end.FrameType)

	bad := NewMessageIdRandom()
	badReq := NewReq(bad, "cap:in=", []byte{}, "application/cbor")
	InProcessHostIdentityForTest("in-process-test").Address().Stamp(badReq)
	badXid := NewMessageIdFromUint(1)
	badReq.RoutingId = &badXid
	require.NoError(t, writer.WriteFrame(badReq))
	errFrame, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeErr, errFrame.FrameType)
	assert.True(t, errFrame.Id.Equals(bad))
	assert.Equal(t, "INVALID_REQUEST", errFrame.ErrorCode())
	assert.Contains(t, errFrame.ErrorMessage(), "cap:in=")

	testConn.Close()
	require.NoError(t, <-hostDone)
}

// TEST6750: InProcessCartridgeHost returns NO_HANDLER for unregistered cap
func Test6750_NoHandlerReturnsErr(t *testing.T) {
	host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), nil)

	hostConn, testConn := createSocketPair(t)
	defer hostConn.Close()
	defer testConn.Close()

	hostDone := make(chan error, 1)
	go func() { hostDone <- host.Run(hostConn, hostConn) }()

	reader := NewFrameReader(testConn)
	writer := NewFrameWriter(testConn)
	// The switch gives its policy before it routes anything (12.2 §Policy).
	require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))

	// Skip RelayNotify
	_, err := reader.ReadFrame()
	require.NoError(t, err)

	rid := NewMessageIdRandom()
	req := NewReq(rid, `cap:in="media:document;ext=pdf";unknown;out="media:text"`, []byte{}, "application/cbor")
	InProcessHostIdentityForTest("in-process-test").Address().Stamp(req)
	xid := NewMessageIdFromUint(1)
	req.RoutingId = &xid
	require.NoError(t, writer.WriteFrame(req))

	// Should get ERR back
	errFrame, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeErr, errFrame.FrameType)
	assert.True(t, errFrame.Id.Equals(rid))
	assert.Equal(t, "NO_HANDLER", errFrame.ErrorCode())

	testConn.Close()
	require.NoError(t, <-hostDone)
}

// TEST7422: an in-process host serves only calls addressed to it. A REQ
// addressed to another cartridge is answered CARTRIDGE_NOT_FOUND naming it,
// and one that names no cartridge PROTOCOL_VIOLATION (internal); neither
// reaches a handler, and the host keeps serving.
func Test7422_an_in_process_host_refuses_a_call_not_addressed_to_it(t *testing.T) {
	host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), nil)

	hostConn, testConn := createSocketPair(t)
	defer hostConn.Close()
	defer testConn.Close()

	hostDone := make(chan error, 1)
	go func() { hostDone <- host.Run(hostConn, hostConn) }()

	reader := NewFrameReader(testConn)
	writer := NewFrameWriter(testConn)
	require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))
	_, err := reader.ReadFrame()
	require.NoError(t, err)

	elsewhere := NewMessageIdRandom()
	req := NewReq(elsewhere, standard.CapIdentity, []byte{}, "application/cbor")
	InProcessHostIdentityForTest("another-cartridge").Address().Stamp(req)
	xid := NewMessageIdFromUint(1)
	req.RoutingId = &xid
	require.NoError(t, writer.WriteFrame(req))
	refused, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeErr, refused.FrameType)
	assert.True(t, refused.Id.Equals(elsewhere))
	assert.Equal(t, "CARTRIDGE_NOT_FOUND", refused.ErrorCode())
	assert.Contains(t, refused.ErrorMessage(), "another-cartridge")

	unaddressed := NewMessageIdRandom()
	req = NewReq(unaddressed, standard.CapIdentity, []byte{}, "application/cbor")
	xid2 := NewMessageIdFromUint(2)
	req.RoutingId = &xid2
	require.NoError(t, writer.WriteFrame(req))
	refused, err = reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeErr, refused.FrameType)
	assert.True(t, refused.Id.Equals(unaddressed))
	assert.Equal(t, "PROTOCOL_VIOLATION", refused.ErrorCode())
	class, err := refused.AttributionClass()
	require.NoError(t, err)
	assert.Equal(t, AttributionClassInternal, class)

	testConn.Close()
	require.NoError(t, <-hostDone)
}

// TEST6751: InProcessCartridgeHost manifest includes identity cap and handler caps
func Test6751_ManifestIncludesAllCaps(t *testing.T) {
	capUrn := `cap:in="media:document;ext=pdf";thumbnail;out="media:ext=png;image"`
	c := makeTestCap(t, capUrn)
	host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("thumb-host"), []HandlerRegistration{{
		Name:    "thumb",
		Caps:    []cap.Cap{c},
		Handler: echoHandler{},
	}})

	manifest := host.BuildManifest()
	var payload RelayNotifyCapabilitiesPayload
	require.NoError(t, json.Unmarshal(manifest, &payload))
	caps := payload.CapURNs()
	assert.Equal(t, standard.CapIdentity, caps[0])
	hasThumbnail := false
	for _, u := range caps {
		if strings.Contains(u, "thumbnail") {
			hasThumbnail = true
			break
		}
	}
	assert.True(t, hasThumbnail)
	// The InProcessCartridgeHost wraps the handlers in a single
	// installed-cartridge entry whose identity comes from the
	// InProcessHostIdentity the test passed at construction.
	assert.Len(t, payload.InstalledCartridges, 1)
	assert.Equal(t, "thumb-host", payload.InstalledCartridges[0].Id)
	assert.Len(t, payload.InstalledCartridges[0].CapGroups, 1)
	require.NotNil(t, payload.InstalledCartridges[0].RuntimeStats)
	assert.True(t, payload.InstalledCartridges[0].RuntimeStats.Running)
	// The pool map is the capacity surface: one at-rest unlimited
	// singleton per advertised cap plus the mandatory `all` pool.
	pools := payload.InstalledCartridges[0].RuntimeStats.Pools
	all, hasAll := pools[PoolAll]
	require.True(t, hasAll, "mandatory 'all' pool")
	assert.Equal(t, uint64(0), all.Configured, "in-process hosts are unlimited")
	assert.Contains(t, pools, standard.CapIdentity)
}

// TEST658: InProcessCartridgeHost handles heartbeat by echoing same ID
func Test658_HeartbeatResponse(t *testing.T) {
	host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), nil)

	hostConn, testConn := createSocketPair(t)
	defer hostConn.Close()
	defer testConn.Close()

	hostDone := make(chan error, 1)
	go func() { hostDone <- host.Run(hostConn, hostConn) }()

	reader := NewFrameReader(testConn)
	writer := NewFrameWriter(testConn)
	// The switch gives its policy before it routes anything (12.2 §Policy).
	require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))

	// Skip RelayNotify
	_, err := reader.ReadFrame()
	require.NoError(t, err)

	hbId := NewMessageIdRandom()
	hb := NewHeartbeat(hbId)
	require.NoError(t, writer.WriteFrame(hb))

	resp, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeHeartbeat, resp.FrameType)
	assert.True(t, resp.Id.Equals(hbId))
	// The heartbeat reply's mandatory pool map replaces the retired
	// scalar handler_capacity meta.
	poolBytes := resp.PoolStateBytes()
	require.NotNil(t, poolBytes, "heartbeat reply must carry the pool map")
	states, err := DecodePoolStates(poolBytes)
	require.NoError(t, err, "heartbeat pool map must decode")
	all, hasAll := states[PoolAll]
	require.True(t, hasAll, "mandatory 'all' pool")
	assert.Equal(t, uint64(0), all.Configured, "in-process hosts are unlimited")
	assert.Equal(t, uint64(0), all.Active)

	testConn.Close()
	require.NoError(t, <-hostDone)
}

// failHandler always fails.
type failHandler struct{}

func (failHandler) HandleRequest(_ string, input <-chan Frame, output *ResponseWriter, _ PeerInvoker, _ NetworkAccess) {
	// Drain input
	for frame := range input {
		if frame.FrameType == FrameTypeEnd {
			break
		}
	}
	output.EmitError("CARTRIDGE_ERROR", "cartridge crashed")
}

// TEST659: InProcessCartridgeHost handler error returns ERR frame
func Test659_HandlerErrorReturnsErrFrame(t *testing.T) {
	capUrn := `cap:in="media:void";fail;out="media:void"`
	c := makeTestCap(t, capUrn)
	host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("fail-host"), []HandlerRegistration{{
		Name:    "fail",
		Caps:    []cap.Cap{c},
		Handler: failHandler{},
	}})

	hostConn, testConn := createSocketPair(t)
	defer hostConn.Close()
	defer testConn.Close()

	hostDone := make(chan error, 1)
	go func() { hostDone <- host.Run(hostConn, hostConn) }()

	reader := NewFrameReader(testConn)
	writer := NewFrameWriter(testConn)
	// The switch gives its policy before it routes anything (12.2 §Policy).
	require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))

	// Skip RelayNotify
	_, err := reader.ReadFrame()
	require.NoError(t, err)

	// Send REQ + END (no streams, void input)
	rid := NewMessageIdRandom()
	req := NewReq(rid, capUrn, []byte{}, "application/cbor")
	InProcessHostIdentityForTest("fail-host").Address().Stamp(req)
	xid := NewMessageIdFromUint(1)
	req.RoutingId = &xid
	require.NoError(t, writer.WriteFrame(req))

	end := NewEnd(rid, nil)
	require.NoError(t, writer.WriteFrame(end))

	// Should get ERR frame
	errFrame, err := reader.ReadFrame()
	require.NoError(t, err)
	assert.Equal(t, FrameTypeErr, errFrame.FrameType)
	assert.True(t, errFrame.Id.Equals(rid))
	assert.Equal(t, "CARTRIDGE_ERROR", errFrame.ErrorCode())
	assert.Contains(t, errFrame.ErrorMessage(), "cartridge crashed")

	testConn.Close()
	require.NoError(t, <-hostDone)
}

// TEST660: InProcessCartridgeHost closest-specificity routing prefers specific over identity
func Test660_ClosestSpecificityRouting(t *testing.T) {
	specificUrn := `cap:in="media:document;ext=pdf";thumbnail;out="media:ext=png;image"`
	genericUrn := `cap:in="media:image";thumbnail;out="media:ext=png;image"`

	specificCap := makeTestCap(t, specificUrn)
	genericCap := makeTestCap(t, genericUrn)

	handlers := []handlerEntry{
		{
			name:    "generic",
			caps:    []cap.Cap{genericCap},
			handler: taggedHandler{"generic"},
		},
		{
			name:    "specific",
			caps:    []cap.Cap{specificCap},
			handler: taggedHandler{"specific"},
		},
	}

	caps, owners := registeredCaps(handlers)

	// Request for pdf thumbnail should match specific (pdf, specificity 3) over
	// generic (image, specificity 2)
	request, err := urn.NewCapUrnFromString(`cap:in="media:document;ext=pdf";thumbnail;out="media:ext=png;image"`)
	require.NoError(t, err)
	idx, served, ok := findHandlerForCap(caps, owners, request)
	assert.True(t, ok)
	assert.Equal(t, 1, idx) // specific handler
	assert.True(t, served.IsEquivalent(specificCap.Urn), "it is served with the specific handler's cap")
}

// TEST7240: The in-process host chooses among tied handlers by the proved selection: the first registered, every time
func Test7240_InProcessHostTiesGoToTheFirstRegistered(t *testing.T) {
	first := `cap:in=media:;op;out=media:;x=a`
	second := `cap:in=media:;op;out=media:;y=b`
	request, err := urn.NewCapUrnFromString(`cap:in=media:;op;out=media:`)
	require.NoError(t, err)
	chosen := func(names [2]string, urns [2]string) string {
		handlers := []handlerEntry{
			{name: names[0], caps: []cap.Cap{makeTestCap(t, urns[0])}, handler: taggedHandler{names[0]}},
			{name: names[1], caps: []cap.Cap{makeTestCap(t, urns[1])}, handler: taggedHandler{names[1]}},
		}
		caps, owners := registeredCaps(handlers)
		idx, _, ok := findHandlerForCap(caps, owners, request)
		require.True(t, ok, "both handlers serve the request")
		return handlers[idx].name
	}
	for i := 0; i < 32; i++ {
		assert.Equal(t, "first", chosen([2]string{"first", "second"}, [2]string{first, second}))
		assert.Equal(t, "second", chosen([2]string{"second", "first"}, [2]string{second, first}))
	}
}

// taggedHandler tags its output with its name.
type taggedHandler struct {
	tag string
}

func (h taggedHandler) HandleRequest(_ string, input <-chan Frame, output *ResponseWriter, _ PeerInvoker, _ NetworkAccess) {
	// Drain input
	for frame := range input {
		if frame.FrameType == FrameTypeEnd {
			break
		}
	}
	output.EmitResponse(nil, []byte(h.tag))
}

// answersAnywayHandler answers however its input ended: at END, or when the
// host closed its input. It stands for every handler that does not check — the
// host, not the handler, is what keeps a request to one terminal. It signals on
// answered once it has sent its answer.
type answersAnywayHandler struct{ answered chan struct{} }

func (h answersAnywayHandler) HandleRequest(_ string, input <-chan Frame, output *ResponseWriter, _ PeerInvoker, _ NetworkAccess) {
	for frame := range input {
		if frame.FrameType == FrameTypeEnd {
			break
		}
	}
	output.EmitResponse(nil, []byte("an answer"))
	h.answered <- struct{}{}
}

// TEST344: input that does not reach its END is refused, not returned as the
// request's arguments.
//
// The host closes a handler's input when the request is cancelled or its
// connection ends, and forwards an ERR from upstream. Each was accumulated as
// if the request were complete, so a handler answered a request that no
// longer existed, with whatever part of its input had arrived.
func Test344_accumulate_refuses_input_that_never_ended(t *testing.T) {
	rid := NewMessageIdRandom()
	payload := cborBytesPayload(t, []byte("part"))
	start := *NewStreamStart(rid, "arg0", "media:text", nil)
	chunk := *NewChunk(rid, "arg0", 0, payload, 0, ComputeChecksum(payload))

	closed := make(chan Frame, 4)
	closed <- start
	closed <- chunk
	close(closed)
	_, _, err := AccumulateInput(closed)
	assert.ErrorIs(t, err, ErrInputEndedWithoutEnd)

	failed := make(chan Frame, 4)
	failed <- start
	failed <- *NewErr(rid, "UPSTREAM_DIED", AttributionClassInternal, "the producer failed", nil)
	_, _, err = AccumulateInput(failed)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "UPSTREAM_DIED")
	assert.Contains(t, err.Error(), "the producer failed")

	complete := make(chan Frame, 4)
	complete <- start
	complete <- chunk
	complete <- *NewStreamEnd(rid, "arg0", 1)
	complete <- *NewEnd(rid, nil)
	args, _, err := AccumulateInput(complete)
	require.NoError(t, err)
	require.Len(t, args, 1)
	assert.Equal(t, []byte("part"), args[0].Value)
}

// TEST345: once a request has its terminal, the host sends nothing more for
// it.
//
// Two ways a request ended and more followed: a CANCEL arriving after the
// handler finished, answered with a second terminal; and a CANCEL while input
// was open, after which a handler that answers anyway sent its response around
// the cancel's ERR. The ERR must be that request's only frame.
func Test345_a_request_ends_once(t *testing.T) {
	capUrn := `cap:in="media:text";echo;out="media:text"`
	xid := NewMessageIdFromUint(1)
	// framesFor runs script against a fresh host and returns every frame the
	// host sent for the request, up to the connection's end.
	framesFor := func(t *testing.T, script func(rid MessageId, writer *FrameWriter, reader *FrameReader, answered chan struct{}) []*Frame) []*Frame {
		answered := make(chan struct{}, 1)
		handlers := []HandlerRegistration{{Name: "answers", Caps: []cap.Cap{makeTestCap(t, capUrn)}, Handler: answersAnywayHandler{answered: answered}}}
		host := NewInProcessCartridgeHost(InProcessHostIdentityForTest("in-process-test"), handlers)
		hostConn, testConn := createSocketPair(t)
		hostDone := make(chan error, 1)
		go func() {
			// The host's end of the connection closes when it is done, so the
			// test reads everything it sent and then the end.
			err := host.Run(hostConn, hostConn)
			hostConn.Close()
			hostDone <- err
		}()
		reader := NewFrameReader(testConn)
		writer := NewFrameWriter(testConn)
		// The switch gives its policy before it routes anything (12.2 §Policy).
		require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))
		notify, err := reader.ReadFrame()
		require.NoError(t, err)
		require.Equal(t, FrameTypeRelayNotify, notify.FrameType)

		rid := NewMessageIdRandom()
		req := NewReq(rid, capUrn, []byte{}, "application/cbor")
		InProcessHostIdentityForTest("in-process-test").Address().Stamp(req)
		req.RoutingId = &xid
		require.NoError(t, writer.WriteFrame(req))
		require.NoError(t, writer.WriteFrame(NewStreamStart(rid, "arg0", "media:text", nil)))
		seen := script(rid, writer, reader, answered)
		// The script is done writing: the host ends, and everything it sent
		// is read to the connection's end.
		require.NoError(t, testConn.(interface{ CloseWrite() error }).CloseWrite())
		for {
			frame, err := reader.ReadFrame()
			if err != nil {
				break
			}
			seen = append(seen, frame)
		}
		testConn.Close()
		require.NoError(t, <-hostDone)
		var forRid []*Frame
		for _, f := range seen {
			if f.Id.Equals(rid) {
				forRid = append(forRid, f)
			}
		}
		return forRid
	}
	cancelFor := func(rid MessageId) *Frame {
		cancel := NewCancelFrame(NewMessageIdFromUint(0), UserCancelReason(false))
		cancel.Id = rid
		cancel.RoutingId = &xid
		return cancel
	}

	// A CANCEL after the handler finished: the request's END stands alone.
	afterEnd := framesFor(t, func(rid MessageId, writer *FrameWriter, reader *FrameReader, answered chan struct{}) []*Frame {
		require.NoError(t, writer.WriteFrame(NewEnd(rid, nil)))
		<-answered
		var seen []*Frame
		for {
			frame, err := reader.ReadFrame()
			require.NoError(t, err)
			seen = append(seen, frame)
			if frame.Id.Equals(rid) && frame.FrameType == FrameTypeEnd {
				break
			}
		}
		require.NoError(t, writer.WriteFrame(cancelFor(rid)))
		return seen
	})
	require.NotEmpty(t, afterEnd)
	assert.Equal(t, FrameTypeEnd, afterEnd[len(afterEnd)-1].FrameType)
	for _, f := range afterEnd {
		assert.NotEqual(t, FrameTypeErr, f.FrameType, "a cancel after END adds no terminal")
	}

	// A CANCEL while input is open: its ERR is the request's only frame.
	cancelled := framesFor(t, func(rid MessageId, writer *FrameWriter, _ *FrameReader, answered chan struct{}) []*Frame {
		require.NoError(t, writer.WriteFrame(cancelFor(rid)))
		<-answered
		return nil
	})
	require.Len(t, cancelled, 1)
	assert.Equal(t, FrameTypeErr, cancelled[0].FrameType)
	assert.Equal(t, "CANCELLED", cancelled[0].ErrorCode())
}
