package bifaci

import (
	"bytes"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	cborlib "github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowWire is what a runtime wrote, each write taking a moment to land: a
// handler let go before its refusal is written is seen to be let go first.
type slowWire struct {
	mu      sync.Mutex
	written bytes.Buffer
}

func (w *slowWire) Write(p []byte) (int, error) {
	time.Sleep(2 * time.Millisecond)
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.written.Write(p)
}

// frames is every frame written so far for `rid`.
func (w *slowWire) frames(t *testing.T, rid MessageId) []Frame {
	t.Helper()
	w.mu.Lock()
	written := bytes.Clone(w.written.Bytes())
	w.mu.Unlock()
	var found []Frame
	for _, frame := range decodeWireFrames(t, written) {
		if frame.Id.ToString() == rid.ToString() {
			found = append(found, frame)
		}
	}
	return found
}

// answerInFull runs the runtime over a host's whole conversation — the
// handshake, the policy, then `frames` — and writes its answers to `wire`.
// The runtime has stopped and every handler has returned by then, so nothing
// is left to be written.
func answerInFull(t *testing.T, runtime *CartridgeRuntime, wire *slowWire, frames ...*Frame) {
	t.Helper()
	var host bytes.Buffer
	writer := NewFrameWriter(&host)
	require.NoError(t, writer.WriteFrame(NewHello(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit)))
	require.NoError(t, writer.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))
	for _, frame := range frames {
		require.NoError(t, writer.WriteFrame(frame))
	}
	require.NoError(t, runtime.runCBORModeIO(&host, wire))
}

// TEST7461: a refused request is answered with exactly one frame, the
// refusal's ERR, carrying the request's routing id; its handler, whose input
// ends short of END only once that ERR is written, writes nothing, whether or not the request was routed. A
// stream that names an output, one started twice, one with no media URN and a
// corrupted chunk are each refused. A stream started after END is not: the
// request was complete, and its handler's answer stands as its only one.
func Test7461_a_refused_request_is_answered_only_by_its_refusal(t *testing.T) {
	const capUrn = `cap:in="media:enc=utf8";echo-refused;out="media:enc=utf8"`
	payload, err := cborlib.Marshal([]byte("x"))
	require.NoError(t, err)
	start := func(rid MessageId, stream string) *Frame {
		return NewStreamStart(rid, stream, "media:enc=utf8", nil)
	}
	refusals := []struct {
		name, code, says string
		frames           func(rid MessageId) []*Frame
	}{
		{"a stream that names an output", "PROTOCOL_ERROR", "names an output", func(rid MessageId) []*Frame {
			return []*Frame{start(rid, "arg0").ForOutput("media:enc=utf8;kept")}
		}},
		{"a stream started twice", "PROTOCOL_ERROR", "started twice", func(rid MessageId) []*Frame {
			return []*Frame{start(rid, "arg0"), start(rid, "arg0")}
		}},
		{"a stream with no media URN", "PROTOCOL_ERROR", "media_urn", func(rid MessageId) []*Frame {
			unnamed := start(rid, "arg0")
			unnamed.MediaUrn = nil
			return []*Frame{unnamed}
		}},
		{"a corrupted chunk", "CORRUPTED_DATA", "checksum mismatch", func(rid MessageId) []*Frame {
			return []*Frame{start(rid, "arg0"), NewChunk(rid, "arg0", 0, payload, 0, ComputeChecksum(payload)+1)}
		}},
	}
	answer := func(t *testing.T, routed bool, frames func(rid MessageId) []*Frame) ([]Frame, *MessageId) {
		runtime, err := NewCartridgeRuntimeWithManifest(definedCaps(capUrn))
		require.NoError(t, err)
		wire := &slowWire{}
		rid := NewMessageIdRandom()
		runtime.Register(capUrn, func(input <-chan Frame, emitter StreamEmitter, _ PeerInvoker) error {
			ended := false
			for frame := range input {
				ended = ended || frame.FrameType == FrameTypeEnd
			}
			if !ended {
				assert.Equal(t, 1, countOf(wire.frames(t, rid), FrameTypeErr), "the refusal is written before the handler's input ends")
				return ErrAbandoned
			}
			return emitter.EmitCbor([]byte("ok"))
		})
		var routing *MessageId
		if routed {
			xid := NewMessageIdRandom()
			routing = &xid
		}
		sent := append([]*Frame{NewReq(rid, capUrn, []byte{}, "application/cbor")}, frames(rid)...)
		for _, frame := range sent {
			frame.RoutingId = routing
		}
		answerInFull(t, runtime, wire, sent...)
		return wire.frames(t, rid), routing
	}

	for _, routed := range []bool{false, true} {
		for _, refusal := range refusals {
			t.Run(fmt.Sprintf("%s, routed=%v", refusal.name, routed), func(t *testing.T) {
				answered, routing := answer(t, routed, refusal.frames)
				require.Len(t, answered, 1, "the refusal, and nothing of the handler's")
				require.Equal(t, FrameTypeErr, answered[0].FrameType)
				assert.Equal(t, refusal.code, answered[0].ErrorCode())
				assert.Contains(t, answered[0].ErrorMessage(), refusal.says)
				assert.Equal(t, routing, answered[0].RoutingId)
			})
		}
		t.Run(fmt.Sprintf("a stream started after END, routed=%v", routed), func(t *testing.T) {
			answered, _ := answer(t, routed, func(rid MessageId) []*Frame {
				return []*Frame{start(rid, "arg0"), NewStreamEnd(rid, "arg0", 0), NewEnd(rid, nil), start(rid, "arg1")}
			})
			assert.Equal(t, 0, countOf(answered, FrameTypeErr))
			assert.Equal(t, 1, countOf(answered, FrameTypeEnd))
		})
	}
}

// TEST7462: a refused request's handler never waits for credit the host will
// not grant (L13). One already waiting when the refusal comes, and one that
// writes for the first time after it, are each told the request is over, so
// the handler returns while the host is still connected.
func Test7462_a_refused_requests_handler_never_waits_for_credit(t *testing.T) {
	const capUrn = `cap:in="media:enc=utf8";stream-refused;out="media:enc=utf8"`
	const window = 2
	for _, writesFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("writing before the refusal=%v", writesFirst), func(t *testing.T) {
			runtime, err := NewCartridgeRuntimeWithManifest(definedCaps(capUrn))
			require.NoError(t, err)
			wire := &slowWire{}
			rid := NewMessageIdRandom()
			returned := make(chan error, 1)
			runtime.Register(capUrn, func(input <-chan Frame, emitter StreamEmitter, _ PeerInvoker) error {
				if !writesFirst {
					for range input {
					}
				}
				var err error
				for item := 0; item <= window && err == nil; item++ {
					err = emitter.EmitListItem(item)
				}
				returned <- err
				return err
			})

			hostIn, host := io.Pipe()
			stopped := make(chan error, 1)
			go func() { stopped <- runtime.runCBORModeIO(hostIn, wire) }()
			writer := NewFrameWriter(host)
			send := func(frames ...*Frame) {
				for _, frame := range frames {
					require.NoError(t, writer.WriteFrame(frame))
				}
			}
			send(NewHello(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, window),
				NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull}),
				NewReq(rid, capUrn, []byte{}, "application/cbor"))
			if writesFirst {
				require.Eventually(t, func() bool {
					return countOf(wire.frames(t, rid), FrameTypeChunk) == window
				}, 5*time.Second, 5*time.Millisecond, "the handler spends its window")
			}
			arg := NewStreamStart(rid, "arg0", "media:enc=utf8", nil)
			send(arg.ForOutput("media:enc=utf8;kept"))

			select {
			case err := <-returned:
				var closed *CreditClosed
				require.ErrorAs(t, err, &closed)
			case <-time.After(5 * time.Second):
				t.Fatal("the refused request's handler still waits for credit")
			}
			require.NoError(t, host.Close())
			require.NoError(t, <-stopped)
			assert.Equal(t, 1, countOf(wire.frames(t, rid), FrameTypeErr), "the refusal is the only ERR")
		})
	}
}
