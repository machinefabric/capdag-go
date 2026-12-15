package bifaci

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	cborlib "github.com/fxamacker/cbor/v2"
	"github.com/machinefabric/capdag-go/cap"
	"github.com/machinefabric/capdag-go/standard"
	"github.com/machinefabric/capdag-go/urn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testManifest = `{"name":"TestCartridge","version":"1.0.0","channel":"release","registry_url":null,"description":"Test cartridge","cap_groups":[{"name":"default","caps":[{"urn":"cap:effect=none","title":"Identity","aliases":["identity"],"args":[{"media_urn":"media:","name":"input","required":true,"sources":[{"stdin":"media:"}]}],"outputs":[{"media_urn":"media:","name":"output","output_description":"output"}]},{"urn":"cap:in=\"media:void\";test;out=\"media:void\"","title":"Test","aliases":["test"]}]}]}`

// Mock emitter that captures emitted data for testing
type mockStreamEmitter struct {
	emittedData [][]byte
}

func (m *mockStreamEmitter) StartUnbounded(isSequence bool) error {
	// No-op for tests — this mock doesn't model wire framing at all.
	return nil
}

func (m *mockStreamEmitter) Label(mediaUrn string) error {
	// No-op for tests — this mock carries no labels.
	return nil
}

func (m *mockStreamEmitter) EmitCbor(value interface{}) error {
	// CBOR-encode the value
	cborPayload, err := cborlib.Marshal(value)
	if err != nil {
		return err
	}
	m.emittedData = append(m.emittedData, cborPayload)
	return nil
}

func (m *mockStreamEmitter) Write(data []byte) error {
	m.emittedData = append(m.emittedData, append([]byte{}, data...))
	return nil
}

func (m *mockStreamEmitter) EmitListItem(value interface{}) error {
	cborPayload, err := cborlib.Marshal(value)
	if err != nil {
		return err
	}
	m.emittedData = append(m.emittedData, cborPayload)
	return nil
}

func (m *mockStreamEmitter) EmitLog(level string, class AttributionClass, message string, argUrn *string) {
	// No-op for tests
}

func (m *mockStreamEmitter) Progress(progress float32, message string) error {
	// No-op for tests
	return nil
}

func (m *mockStreamEmitter) Finish(progress float32, message string) {
	// No-op for tests
}

// Helper to get all emitted data as single concatenated bytes
func (m *mockStreamEmitter) GetAllData() []byte {
	var result []byte
	for _, chunk := range m.emittedData {
		result = append(result, chunk...)
	}
	return result
}

// bytesToFrameChannel converts a byte payload to a frame channel for testing.
// Sends: STREAM_START → CHUNK → STREAM_END → END
func bytesToFrameChannel(payload []byte) <-chan Frame {
	ch := make(chan Frame, 4)
	go func() {
		defer close(ch)
		requestID := NewMessageIdDefault()
		streamID := "test-arg"
		mediaUrn := "media:"

		// STREAM_START
		ch <- *NewStreamStart(requestID, streamID, mediaUrn, nil)

		// CHUNK (if payload is not empty)
		if len(payload) > 0 {
			chunkIndex := uint64(0)
			checksum := ComputeChecksum(payload)
			ch <- *NewChunk(requestID, streamID, 0, payload, chunkIndex, checksum)
		}

		// STREAM_END
		ch <- *NewStreamEnd(requestID, streamID, 1)

		// END
		ch <- *NewEnd(requestID, nil)
	}()
	return ch
}

// mustFindHandler is FindHandler for a request that parses: a parse error
// fails the test.
func mustFindHandler(t *testing.T, rt *CartridgeRuntime, capUrn string) HandlerFunc {
	t.Helper()
	handler, err := rt.FindHandler(capUrn)
	if err != nil {
		t.Fatalf("FindHandler(%q): %v", capUrn, err)
	}
	return handler
}

// TEST248: Test register_op and find_handler by exact cap URN
func Test248_register_and_find_handler(t *testing.T) {
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	runtime.Register(`cap:in="media:void";test;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			return emitter.EmitCbor("result")
		})

	handler := mustFindHandler(t, runtime, `cap:in="media:void";test;out="media:void"`)
	if handler == nil {
		t.Fatal("Expected to find handler, got nil")
	}
}

// TEST249: Test register_op handler echoes bytes directly
func Test249_raw_handler(t *testing.T) {
	runtime, err := NewCartridgeRuntimeWithManifest(definedCaps(`cap:in="media:void";raw;out="media:void"`))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	runtime.Register(`cap:in="media:void";raw;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			// Collect first arg and echo it
			payload, err := CollectFirstArg(frames)
			if err != nil {
				return err
			}
			return emitter.EmitCbor(payload)
		})

	handler := mustFindHandler(t, runtime, `cap:in="media:void";raw;out="media:void"`)
	if handler == nil {
		t.Fatal("Expected to find handler")
	}

	emitter := &mockStreamEmitter{}
	peer := &noPeerInvoker{}
	err = handler(bytesToFrameChannel([]byte("echo this")), emitter, peer)
	if err != nil {
		t.Fatalf("Handler failed: %v", err)
	}
	// Decode CBOR
	var result []byte
	if err := cborlib.Unmarshal(emitter.GetAllData(), &result); err != nil {
		t.Fatalf("Failed to decode result: %v", err)
	}
	if string(result) != "echo this" {
		t.Errorf("Expected 'echo this', got %s", string(result))
	}
}

// TEST250: Test Op handler collects input and processes it
func Test250_typed_handler_deserialization(t *testing.T) {
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	runtime.Register(`cap:in="media:void";test;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			payload, err := CollectFirstArg(frames)
			if err != nil {
				return err
			}
			var req map[string]interface{}
			if err := json.Unmarshal(payload, &req); err != nil {
				return err
			}
			value := req["key"]
			if value == nil {
				return emitter.EmitCbor("missing")
			}
			return emitter.EmitCbor(value.(string))
		})

	handler := mustFindHandler(t, runtime, `cap:in="media:void";test;out="media:void"`)
	emitter := &mockStreamEmitter{}
	peer := &noPeerInvoker{}
	err = handler(bytesToFrameChannel([]byte(`{"key":"hello"}`)), emitter, peer)
	if err != nil {
		t.Fatalf("Handler failed: %v", err)
	}
	var result string
	if err := cborlib.Unmarshal(emitter.GetAllData(), &result); err != nil {
		t.Fatalf("Failed to decode: %v", err)
	}
	if result != "hello" {
		t.Errorf("Expected 'hello', got %s", result)
	}
}

// TEST251: Test Op handler propagates errors through RuntimeError::Handler
func Test251_typed_handler_rejects_invalid_json(t *testing.T) {
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	runtime.Register(`cap:in="media:void";test;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			payload, err := CollectFirstArg(frames)
			if err != nil {
				return err
			}
			var req map[string]interface{}
			if err := json.Unmarshal(payload, &req); err != nil {
				return err
			}
			return emitter.EmitCbor([]byte{})
		})

	handler := mustFindHandler(t, runtime, `cap:in="media:void";test;out="media:void"`)
	emitter := &mockStreamEmitter{}
	peer := &noPeerInvoker{}
	err = handler(bytesToFrameChannel([]byte("not json {{{{")), emitter, peer)
	if err == nil {
		t.Fatal("Expected error for invalid JSON, got nil")
	}
}

// TEST252: Test find_handler returns None for unregistered cap URNs
func Test252_find_handler_unknown_cap(t *testing.T) {
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	handler := mustFindHandler(t, runtime, `cap:in="media:void";nonexistent;out="media:void"`)
	if handler != nil {
		t.Fatal("Expected nil for unknown cap, got handler")
	}
}

// TEST253: Test OpFactory can be cloned via Arc and sent across tasks (Send + Sync)
func Test253_handler_is_send_sync(t *testing.T) {
	runtime, err := NewCartridgeRuntimeWithManifest(definedCaps(`cap:in="media:void";threaded;out="media:void"`))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	runtime.Register(`cap:in="media:void";threaded;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			return emitter.EmitCbor("done")
		})

	handler := mustFindHandler(t, runtime, `cap:in="media:void";threaded;out="media:void"`)
	if handler == nil {
		t.Fatal("Expected handler")
	}

	// Test that handler can be called from goroutine
	doneCh := make(chan bool)
	go func() {
		emitter := &mockStreamEmitter{}
		peer := &noPeerInvoker{}
		err := handler(bytesToFrameChannel([]byte("{}")), emitter, peer)
		if err != nil {
			t.Errorf("Handler failed: %v", err)
		}
		var result string
		if err := cborlib.Unmarshal(emitter.GetAllData(), &result); err != nil {
			t.Errorf("Failed to decode: %v", err)
		}
		if result != "done" {
			t.Errorf("Expected 'done', got %s", result)
		}
		doneCh <- true
	}()
	<-doneCh
}

// TEST254: Test NoPeerInvoker always returns PeerRequest error
func Test254_no_peer_invoker(t *testing.T) {
	peer := &noPeerInvoker{}
	_, err := peer.Invoke(`cap:in="media:void";test;out="media:void"`, []cap.CapArgumentValue{})
	if err == nil {
		t.Fatal("Expected error from NoPeerInvoker, got nil")
	}
	if err.Error() != "peer invocation not supported in this context" {
		t.Errorf("Unexpected error message: %s", err.Error())
	}
}

// TEST255: Test NoPeerInvoker call_with_bytes also returns error
func Test255_no_peer_invoker_with_arguments(t *testing.T) {
	peer := &noPeerInvoker{}
	args := []cap.CapArgumentValue{
		cap.NewCapArgumentValueFromStr("media:test", "value"),
	}
	_, err := peer.Invoke(`cap:in="media:void";test;out="media:void"`, args)
	if err == nil {
		t.Fatal("Expected error from NoPeerInvoker with arguments")
	}
}

// TEST256: Test CartridgeRuntime::with_manifest_json stores manifest data and parses when valid
func Test256_new_cartridge_runtime_with_valid_json(t *testing.T) {
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	if len(runtime.manifestData) == 0 {
		t.Fatal("Expected manifest data to be stored")
	}
	if runtime.manifest == nil {
		t.Fatal("Expected manifest to be parsed")
	}
}

// TEST257: A runtime built from a manifest that is not JSON is refused at
// construction, naming the parse fault; no runtime exists to send HELLO
func Test257_new_cartridge_runtime_with_invalid_json(t *testing.T) {
	runtime, err := NewCartridgeRuntime([]byte("not json"))
	if err == nil {
		t.Fatal("a manifest that is not JSON must be refused at construction")
	}
	if runtime != nil {
		t.Fatal("a refused construction gives no runtime")
	}
	if !strings.HasPrefix(err.Error(), "the cartridge's manifest is invalid: ") {
		t.Fatalf("the refusal names the manifest: %v", err)
	}
	if !strings.Contains(err.Error(), "invalid character") {
		t.Fatalf("the refusal carries the parser's reason: %v", err)
	}
}

// TEST7426: A runtime built from a manifest lacking a required field is
// refused at construction, naming the field; one without the identity cap
// is refused the same way
func Test7426_manifest_missing_required_field_refused(t *testing.T) {
	withoutRegistryURL := strings.Replace(testManifest, `"registry_url":null,`, "", 1)
	if withoutRegistryURL == testManifest {
		t.Fatal("the fixture must carry registry_url for the test to take it out")
	}
	runtime, err := NewCartridgeRuntime([]byte(withoutRegistryURL))
	if err == nil || runtime != nil {
		t.Fatal("a manifest lacking registry_url must be refused at construction")
	}
	if !strings.HasPrefix(err.Error(), "the cartridge's manifest is invalid: ") || !strings.Contains(err.Error(), "registry_url") {
		t.Fatalf("the refusal names the manifest and the missing field: %v", err)
	}

	withoutIdentity := `{"name":"TestCartridge","version":"1.0.0","channel":"release","registry_url":null,"description":"Test cartridge","cap_groups":[{"name":"default","caps":[{"urn":"cap:in=\"media:void\";test;out=\"media:void\"","title":"Test","aliases":["test"]}],"adapter_urns":[]}]}`
	runtime, err = NewCartridgeRuntime([]byte(withoutIdentity))
	if err == nil || runtime != nil {
		t.Fatal("a manifest without the identity cap must be refused at construction")
	}
	if !strings.HasPrefix(err.Error(), "the cartridge's manifest is invalid: ") || !strings.Contains(err.Error(), "CAP_IDENTITY") {
		t.Fatalf("the refusal names the manifest and the identity cap: %v", err)
	}
}

// TEST258: Test CartridgeRuntime::with_manifest creates runtime with valid manifest data
func Test258_new_cartridge_runtime_with_manifest_struct(t *testing.T) {
	var manifest CapManifest
	if err := json.Unmarshal([]byte(testManifest), &manifest); err != nil {
		t.Fatalf("Failed to parse test manifest: %v", err)
	}

	runtime, err := NewCartridgeRuntimeWithManifest(&manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	if len(runtime.manifestData) == 0 {
		t.Fatal("Expected manifest data")
	}
	if runtime.manifest == nil {
		t.Fatal("Expected manifest to be set")
	}
}

// TEST259: Test extract_effective_payload with non-CBOR content_type returns raw payload unchanged
func Test259_extract_effective_payload_non_cbor(t *testing.T) {
	capDef := createTestCap(`cap:in="media:void";test;out="media:void"`, "Test", "test", nil)
	payload := []byte("raw data")
	result, err := extractEffectivePayload(payload, "application/json", capDef, true)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if string(result) != string(payload) {
		t.Errorf("Expected unchanged payload, got %s", string(result))
	}
}

// TEST260: Test extract_effective_payload with None content_type returns raw payload unchanged
func Test260_extract_effective_payload_no_content_type(t *testing.T) {
	capDef := createTestCap(`cap:in="media:void";test;out="media:void"`, "Test", "test", nil)
	payload := []byte("raw data")
	result, err := extractEffectivePayload(payload, "", capDef, true)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if string(result) != string(payload) {
		t.Errorf("Expected unchanged payload")
	}
}

// TEST261: Test extract_effective_payload with CBOR content extracts matching argument value
func Test261_extract_effective_payload_cbor_match(t *testing.T) {
	// Build CBOR arguments: [{media_urn: "media:string;enc=utf8", value: bytes("hello")}]
	args := []interface{}{
		map[string]interface{}{
			"media_urn": "media:string;enc=utf8",
			"value":     []byte("hello"),
		},
	}
	payload, err := cborlib.Marshal(args)
	if err != nil {
		t.Fatalf("Failed to encode payload: %v", err)
	}

	// The cap URN has in=media:string;enc=utf8
	capDef := createTestCap(`cap:in="media:string;enc=utf8";test;out="media:void"`, "Test", "test", nil)
	result, err := extractEffectivePayload(payload, "application/cbor", capDef, false)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	// NEW REGIME: result is full CBOR array; extract value from matching argument
	var resultArr []interface{}
	if err := cborlib.Unmarshal(result, &resultArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	var foundValue []byte
	for _, arg := range resultArr {
		argMap, ok := arg.(map[interface{}]interface{})
		if !ok {
			continue
		}
		for k, v := range argMap {
			if key, ok := k.(string); ok && key == "value" {
				if b, ok := v.([]byte); ok {
					foundValue = b
				}
			}
		}
	}
	if string(foundValue) != "hello" {
		t.Errorf("Expected handler to receive 'hello', got %q", string(foundValue))
	}
}

// TEST262: Test extract_effective_payload with CBOR content fails when no argument matches expected input
func Test262_extract_effective_payload_cbor_no_match(t *testing.T) {
	args := []interface{}{
		map[string]interface{}{
			"media_urn": "media:other-type",
			"value":     []byte("data"),
		},
	}
	payload, err := cborlib.Marshal(args)
	if err != nil {
		t.Fatalf("Failed to encode payload: %v", err)
	}

	capDef := createTestCap(`cap:in="media:string;enc=utf8";test;out="media:void"`, "Test", "test", nil)
	_, err = extractEffectivePayload(payload, "application/cbor", capDef, false)
	if err == nil {
		t.Fatal("Expected error when no argument matches expected input")
	}
	if !strings.Contains(err.Error(), "No argument found matching") {
		t.Errorf("Expected error containing 'No argument found matching', got: %v", err)
	}
}

// TEST263: Test extract_effective_payload with invalid CBOR bytes returns deserialization error
func Test263_extract_effective_payload_invalid_cbor(t *testing.T) {
	capDef := createTestCap(`cap:in="media:void";test;out="media:void"`, "Test", "test", nil)
	_, err := extractEffectivePayload([]byte("not cbor"), "application/cbor", capDef, false)
	if err == nil {
		t.Fatal("Expected error for invalid CBOR bytes")
	}
}

// TEST264: Test extract_effective_payload with CBOR non-array (e.g. map) returns error
func Test264_extract_effective_payload_cbor_not_array(t *testing.T) {
	// Encode a CBOR map (not array)
	payload, err := cborlib.Marshal(map[string]interface{}{})
	if err != nil {
		t.Fatalf("Failed to encode payload: %v", err)
	}
	capDef := createTestCap(`cap:in="media:void";test;out="media:void"`, "Test", "test", nil)
	_, err = extractEffectivePayload(payload, "application/cbor", capDef, false)
	if err == nil {
		t.Fatal("Expected error for CBOR non-array payload")
	}
}

// TEST270: Test registering multiple Op handlers for different caps and finding each independently
func Test270_multiple_handlers(t *testing.T) {
	runtime, err := NewCartridgeRuntimeWithManifest(definedCaps(`cap:in="media:void";alpha;out="media:void"`, `cap:in="media:void";beta;out="media:void"`, `cap:in="media:void";gamma;out="media:void"`))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	runtime.Register(`cap:in="media:void";alpha;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			return emitter.EmitCbor("a")
		})
	runtime.Register(`cap:in="media:void";beta;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			return emitter.EmitCbor("b")
		})
	runtime.Register(`cap:in="media:void";gamma;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			return emitter.EmitCbor("g")
		})

	peer := &noPeerInvoker{}

	emitterA := &mockStreamEmitter{}
	hAlpha := mustFindHandler(t, runtime, `cap:in="media:void";alpha;out="media:void"`)
	_ = hAlpha(bytesToFrameChannel([]byte{}), emitterA, peer)
	var resultA string
	cborlib.Unmarshal(emitterA.GetAllData(), &resultA)
	if resultA != "a" {
		t.Errorf("Expected 'a', got %s", resultA)
	}

	emitterB := &mockStreamEmitter{}
	hBeta := mustFindHandler(t, runtime, `cap:in="media:void";beta;out="media:void"`)
	_ = hBeta(bytesToFrameChannel([]byte{}), emitterB, peer)
	var resultB string
	cborlib.Unmarshal(emitterB.GetAllData(), &resultB)
	if resultB != "b" {
		t.Errorf("Expected 'b', got %s", resultB)
	}

	emitterG := &mockStreamEmitter{}
	hGamma := mustFindHandler(t, runtime, `cap:in="media:void";gamma;out="media:void"`)
	_ = hGamma(bytesToFrameChannel([]byte{}), emitterG, peer)
	var resultG string
	cborlib.Unmarshal(emitterG.GetAllData(), &resultG)
	if resultG != "g" {
		t.Errorf("Expected 'g', got %s", resultG)
	}
}

// TEST271: Test Op handler replacing an existing registration for the same cap URN
func Test271_handler_replacement(t *testing.T) {
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	runtime.Register(`cap:in="media:void";test;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			return emitter.EmitCbor("first")
		})
	runtime.Register(`cap:in="media:void";test;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			return emitter.EmitCbor("second")
		})

	handler := mustFindHandler(t, runtime, `cap:in="media:void";test;out="media:void"`)
	emitter := &mockStreamEmitter{}
	peer := &noPeerInvoker{}
	_ = handler(bytesToFrameChannel([]byte{}), emitter, peer)
	var result string
	cborlib.Unmarshal(emitter.GetAllData(), &result)
	if result != "second" {
		t.Errorf("Expected 'second' (later registration), got %s", result)
	}
}

// TEST272: Test extract_effective_payload CBOR with multiple arguments selects the correct one
func Test272_extract_effective_payload_multiple_args(t *testing.T) {
	args := []interface{}{
		map[string]interface{}{
			"media_urn": "media:other-type;enc=utf8",
			"value":     []byte("wrong"),
		},
		map[string]interface{}{
			"media_urn": "media:model-spec;enc=utf8",
			"value":     []byte("correct"),
		},
	}
	payload, err := cborlib.Marshal(args)
	if err != nil {
		t.Fatalf("Failed to encode payload: %v", err)
	}

	capDef := createTestCap(`cap:in="media:model-spec;enc=utf8";infer;out="media:void"`, "Test", "infer", nil)
	result, err := extractEffectivePayload(payload, "application/cbor", capDef, false)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	// NEW REGIME: handler receives full CBOR array with BOTH arguments;
	// handler matches against in_spec to find main input.
	var resultArr []interface{}
	if err := cborlib.Unmarshal(result, &resultArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	if len(resultArr) != 2 {
		t.Errorf("Expected both arguments present, got %d", len(resultArr))
	}

	inSpec, _ := urn.NewMediaUrnFromString("media:model-spec;enc=utf8")
	var foundValue []byte
	for _, arg := range resultArr {
		argMap, ok := arg.(map[interface{}]interface{})
		if !ok {
			continue
		}
		var urnStr string
		var val []byte
		for k, v := range argMap {
			if key, ok := k.(string); ok {
				if key == "media_urn" {
					if s, ok := v.(string); ok {
						urnStr = s
					}
				} else if key == "value" {
					if b, ok := v.([]byte); ok {
						val = b
					}
				}
			}
		}
		if urnStr != "" && val != nil {
			argUrn, perr := urn.NewMediaUrnFromString(urnStr)
			if perr == nil && inSpec.IsComparable(argUrn) {
				foundValue = val
				break
			}
		}
	}

	if string(foundValue) != "correct" {
		t.Errorf("Expected 'correct' value to be selected, got %q", string(foundValue))
	}
}

// TEST273: Test extract_effective_payload with binary data in CBOR value (not just text)
func Test273_ExtractEffectivePayloadBinaryValue(t *testing.T) {
	binaryData := make([]byte, 256)
	for i := 0; i < 256; i++ {
		binaryData[i] = byte(i)
	}
	args := []interface{}{
		map[string]interface{}{
			"media_urn": "media:document;ext=pdf",
			"value":     binaryData,
		},
	}
	payload, err := cborlib.Marshal(args)
	if err != nil {
		t.Fatalf("Failed to encode payload: %v", err)
	}

	capDef := createTestCap(`cap:in="media:document;ext=pdf";process;out="media:void"`, "Test", "process", nil)
	result, err := extractEffectivePayload(payload, "application/cbor", capDef, false)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	// Decode result and verify binary roundtrip
	var resultArr []interface{}
	if err := cborlib.Unmarshal(result, &resultArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	if len(resultArr) != 1 {
		t.Fatalf("Expected 1 arg in result, got %d", len(resultArr))
	}
	argMap, ok := resultArr[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected map for arg, got %T", resultArr[0])
	}
	val, ok := argMap["value"].([]byte)
	if !ok {
		t.Fatalf("Expected []byte value, got %T", argMap["value"])
	}
	if len(val) != 256 {
		t.Errorf("Expected binary data length 256, got %d", len(val))
	}
	for i := range val {
		if val[i] != byte(i) {
			t.Errorf("Byte at index %d: expected %d got %d", i, i, val[i])
			break
		}
	}
}

// Helper function to create runtime errors (for TEST268)
func NewCartridgeRuntimeError(errorType, message string) error {
	return &CartridgeRuntimeError{
		Type:    errorType,
		Message: message,
	}
}

type CartridgeRuntimeError struct {
	Type    string
	Message string
}

func (e *CartridgeRuntimeError) Error() string {
	return e.Type + ": " + e.Message
}

// Helper to create test caps for file-path tests
func createTestCap(urnStr, title, command string, args []cap.CapArg) *cap.Cap {
	parsed, err := urn.NewCapUrnFromString(urnStr)
	if err != nil {
		panic(fmt.Sprintf("Invalid cap URN: %v", err))
	}
	defined := &cap.Cap{
		Urn:     parsed,
		Title:   title,
		Aliases: []string{command},
		Args:    args,
	}
	// A cap that gives something declares its main output.
	out, err := urn.NewMediaUrnFromString(parsed.OutSpec())
	if err != nil {
		panic(fmt.Sprintf("Invalid out spec: %v", err))
	}
	if !out.IsVoid() {
		defined.Outputs = []cap.CapOutput{*cap.NewCapOutput(parsed.OutSpec(), "output", "The output")}
	}
	return defined
}

// Helper to create cap.ArgSource with stdin
func stdinSource(mediaUrn string) cap.ArgSource {
	return cap.ArgSource{Stdin: &mediaUrn}
}

// Helper to create cap.ArgSource with position
func positionSource(pos int) cap.ArgSource {
	return cap.ArgSource{Position: &pos}
}

// Helper to create cap.ArgSource with CLI flag
func cliFlagSource(flag string) cap.ArgSource {
	return cap.ArgSource{CliFlag: &flag}
}

// Helper to create test manifest
func createTestManifest(name, version, description string, caps []*cap.Cap) *CapManifest {
	capSlice := make([]cap.Cap, len(caps))
	for i, cap := range caps {
		capSlice[i] = *cap
	}
	identity, err := urn.NewCapUrnFromString(standard.CapIdentity)
	if err != nil {
		panic(fmt.Sprintf("Invalid CAP_IDENTITY constant: %v", err))
	}
	hasIdentity := false
	for i := range capSlice {
		if capSlice[i].Urn.ToString() == identity.ToString() {
			hasIdentity = true
			break
		}
	}
	if !hasIdentity {
		identityCap, err := cap.IdentityCap()
		if err != nil {
			panic(fmt.Sprintf("Invalid identity cap: %v", err))
		}
		capSlice = append(capSlice, *identityCap)
	}
	return NewCapManifest(name, version, "release", nil, description, []CapGroup{DefaultGroup(capSlice)})
}

// definedCaps returns a manifest whose caps besides identity are `capUrns`,
// each taking its `in=` and declaring its `out=` as one required value (no
// output when `out=` is void).
func definedCaps(capUrns ...string) *CapManifest {
	void, err := urn.NewMediaUrnFromString(standard.MediaVoid)
	if err != nil {
		panic(err)
	}
	caps := make([]*cap.Cap, 0, len(capUrns))
	for i, capUrn := range capUrns {
		parsed, err := urn.NewCapUrnFromString(capUrn)
		if err != nil {
			panic(fmt.Sprintf("'%s' is not a cap URN: %v", capUrn, err))
		}
		defined := cap.NewCap(parsed, fmt.Sprintf("Defined %d", i), []string{fmt.Sprintf("defined-%d", i)})
		in, out := parsed.InSpec(), parsed.OutSpec()
		if inUrn, err := urn.NewMediaUrnFromString(in); err == nil && !inUrn.IsEquivalent(void) {
			stdin := in
			defined.Args = []cap.CapArg{cap.NewCapArg(in, "input", true, []cap.ArgSource{{Stdin: &stdin}})}
		}
		if outUrn, err := urn.NewMediaUrnFromString(out); err == nil && !outUrn.IsEquivalent(void) {
			defined.AddOutput(*cap.NewCapOutput(out, "output", "What it makes"))
		}
		caps = append(caps, defined)
	}
	return createTestManifest("Defined", "1.0.0", "Test", caps)
}

// firstCap returns the first cap from the manifest's cap groups (for test convenience).
func firstCap(m *CapManifest) *cap.Cap {
	for i := range m.CapGroups {
		if len(m.CapGroups[i].Caps) > 0 {
			return &m.CapGroups[i].Caps[0]
		}
	}
	return nil
}

// effectiveCborToFrameChannel converts the CBOR-args-array payload returned
// by extractEffectivePayload into a frame stream that mirrors what
// dispatchCliPayload sends to the handler: one STREAM_START / CHUNK /
// STREAM_END group per argument, then a single END.
func effectiveCborToFrameChannel(t *testing.T, payload []byte) <-chan Frame {
	t.Helper()
	ch := make(chan Frame, 32)
	go func() {
		defer close(ch)
		requestID := NewMessageIdDefault()
		var arguments []interface{}
		if len(payload) > 0 {
			if err := cborlib.Unmarshal(payload, &arguments); err != nil {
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
				if key, ok := k.(string); ok {
					if key == "media_urn" {
						if s, ok := v.(string); ok {
							mediaUrn = s
						}
					} else if key == "value" {
						value = v
					}
				}
			}
			if mediaUrn == "" || value == nil {
				continue
			}
			streamID := fmt.Sprintf("arg-%d", i)
			ch <- *NewStreamStart(requestID, streamID, mediaUrn, nil)
			cborValue, err := cborlib.Marshal(value)
			if err != nil {
				continue
			}
			checksum := ComputeChecksum(cborValue)
			ch <- *NewChunk(requestID, streamID, 0, cborValue, 0, checksum)
			ch <- *NewStreamEnd(requestID, streamID, 1)
		}
		ch <- *NewEnd(requestID, nil)
	}()
	return ch
}

// mustExtractFirstArgValueBytes decodes the post-extractEffectivePayload
// CBOR array and returns the first arg's `value` as []byte. Test helper.
func mustExtractFirstArgValueBytes(t *testing.T, payload []byte) []byte {
	t.Helper()
	var argsArr []interface{}
	if err := cborlib.Unmarshal(payload, &argsArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	if len(argsArr) == 0 {
		t.Fatalf("Expected at least 1 arg, got 0")
	}
	argMap, ok := argsArr[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected map for arg, got %T", argsArr[0])
	}
	val, ok := argMap["value"].([]byte)
	if !ok {
		t.Fatalf("Expected []byte value, got %T", argMap["value"])
	}
	return val
}

// buildPayloadFromCLIWithStdin constructs the raw CBOR arguments payload
// from CLI args and explicit stdin data. Used by tests that need to drive
// stdin without going through the runtime's non-blocking stdin probe.
func buildPayloadFromCLIWithStdin(pr *CartridgeRuntime, capDef *cap.Cap, cliArgs []string, stdinData []byte) ([]byte, error) {
	var arguments []cap.CapArgumentValue
	for i := range capDef.Args {
		argDef := &capDef.Args[i]
		value, cameFromStdin, err := pr.extractArgValue(argDef, cliArgs, stdinData)
		if err != nil {
			return nil, err
		}
		if value != nil {
			mediaUrn := argDef.MediaUrn
			if cameFromStdin {
				for j := range argDef.Sources {
					if argDef.Sources[j].Stdin != nil {
						mediaUrn = *argDef.Sources[j].Stdin
						break
					}
				}
			}
			arguments = append(arguments, cap.CapArgumentValue{MediaUrn: mediaUrn, Value: value})
		} else if argDef.Required {
			return nil, fmt.Errorf("Required argument '%s' not provided", argDef.MediaUrn)
		}
	}
	if len(arguments) == 0 {
		return []byte{}, nil
	}
	cborArgs := make([]interface{}, len(arguments))
	for i, arg := range arguments {
		cborArgs[i] = map[string]interface{}{
			"media_urn": arg.MediaUrn,
			"value":     arg.Value,
		}
	}
	return cborlib.Marshal(cborArgs)
}

// TEST336: Single file-path arg with stdin source reads file and passes bytes to handler
func Test336_FilePathReadsFilePassesBytes(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test336_input.pdf")
	if err := os.WriteFile(tempFile, []byte("PDF binary content 336"), 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:document;ext=pdf";process;out="media:void"`,
		"Process PDF",
		"process",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:document;ext=pdf"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// Track what handler receives. Wire chunks are CBOR-encoded individual
	// values (per dispatch_cli_payload), so the handler decodes the CBOR
	// wrapper to recover the raw file bytes.
	var receivedPayload []byte
	runtime.Register(
		`cap:in="media:document;ext=pdf";process;out="media:void"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			payload, err := CollectFirstArg(frames)
			if err != nil {
				return err
			}
			var fileBytes []byte
			if err := cborlib.Unmarshal(payload, &fileBytes); err != nil {
				return err
			}
			receivedPayload = fileBytes
			return emitter.EmitCbor("processed")
		},
	)

	// Simulate CLI invocation
	cliArgs := []string{tempFile}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	payload, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}

	handler := mustFindHandler(t, runtime, firstCap(manifest).UrnString())
	emitter := &mockStreamEmitter{}
	peerInvoker := &noPeerInvoker{}
	err = handler(effectiveCborToFrameChannel(t, payload), emitter, peerInvoker)
	if err != nil {
		t.Fatalf("Handler failed: %v", err)
	}

	// Verify handler received file bytes, not file path
	if string(receivedPayload) != "PDF binary content 336" {
		t.Errorf("Expected handler to receive file bytes, got: %s", string(receivedPayload))
	}
	var result string
	cborlib.Unmarshal(emitter.GetAllData(), &result)
	if result != "processed" {
		t.Errorf("Expected 'processed', got: %s", result)
	}
}

// TEST337: file-path arg without stdin source passes path as string (no conversion)
func Test337_FilePathWithoutStdinPassesString(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test337_input.txt")
	if err := os.WriteFile(tempFile, []byte("content"), 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:void";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					positionSource(0), // NO stdin source!
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{tempFile}
	result, _, err := runtime.extractArgValue(&firstCap(manifest).Args[0], cliArgs, nil)
	if err != nil {
		t.Fatalf("Failed to extract arg: %v", err)
	}

	// Should get file PATH as string, not file CONTENTS
	valueStr := string(result)
	if !strings.Contains(valueStr, "test337_input.txt") {
		t.Errorf("Expected file path string containing 'test337_input.txt', got: %s", valueStr)
	}
}

// TEST338: file-path arg reads file via --file CLI flag
func Test338_FilePathViaCliFlag(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test338.pdf")
	if err := os.WriteFile(tempFile, []byte("PDF via flag 338"), 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:document;ext=pdf";process;out="media:void"`,
		"Process",
		"process",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:document;ext=pdf"),
					cliFlagSource("--file"),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{"--file", tempFile}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}
	val := mustExtractFirstArgValueBytes(t, effective)
	if string(val) != "PDF via flag 338" {
		t.Errorf("Expected 'PDF via flag 338', got: %s", string(val))
	}
}

// TEST339: file-path arg with is_sequence=true expands a glob to N files
// and the runtime delivers them as a CBOR Array of Bytes — one array item
// per matched file. List-ness comes from the arg declaration, not from any
// `;list` URN tag. Mirrors Rust test339_file_path_array_glob_expansion.
func Test339_FilePathArrayGlobExpansion(t *testing.T) {
	tempDir := filepath.Join(t.TempDir(), "test339")
	if err := os.MkdirAll(tempDir, 0755); err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}

	file1 := filepath.Join(tempDir, "doc1.txt")
	file2 := filepath.Join(tempDir, "doc2.txt")
	if err := os.WriteFile(file1, []byte("content1"), 0644); err != nil {
		t.Fatalf("Failed to create file1: %v", err)
	}
	if err := os.WriteFile(file2, []byte("content2"), 0644); err != nil {
		t.Fatalf("Failed to create file2: %v", err)
	}

	batchArg := cap.CapArg{
		MediaUrn:   "media:file-path;enc=utf8",
		Name:       "input",
		Required:   true,
		IsSequence: true,
		Sources: []cap.ArgSource{
			stdinSource("media:"),
			positionSource(0),
		},
	}
	capDef := createTestCap(
		`cap:in="media:";batch;out="media:void"`,
		"Batch",
		"batch",
		[]cap.CapArg{batchArg},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// CLI: bare glob pattern — no JSON, no array.
	pattern := filepath.Join(tempDir, "*.txt")
	cliArgs := []string{pattern}

	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}

	// Decode the result and pull out the value array
	var argsArr []interface{}
	if err := cborlib.Unmarshal(effective, &argsArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	if len(argsArr) != 1 {
		t.Fatalf("Expected 1 arg, got %d", len(argsArr))
	}
	argMap, ok := argsArr[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected map, got %T", argsArr[0])
	}
	rawValue := argMap["value"]
	rawArr, ok := rawValue.([]interface{})
	if !ok {
		t.Fatalf("Expected value to be array, got %T", rawValue)
	}
	if len(rawArr) != 2 {
		t.Errorf("Expected 2 files, got %d", len(rawArr))
	}
	contents := make(map[string]bool)
	for _, item := range rawArr {
		b, ok := item.([]byte)
		if !ok {
			t.Fatalf("Expected []byte item, got %T", item)
		}
		contents[string(b)] = true
	}
	if !contents["content1"] || !contents["content2"] {
		t.Error("Expected both content1 and content2 in results")
	}
}

// TEST340: File not found error provides clear message
func Test340_FileNotFoundClearError(t *testing.T) {
	capDef := createTestCap(
		`cap:in="media:document;ext=pdf";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:document;ext=pdf"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{"/nonexistent/file.pdf"}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	_, err = extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err == nil {
		t.Fatal("Expected error when file doesn't exist")
	}
	errMsg := err.Error()
	if !strings.Contains(errMsg, "/nonexistent/file.pdf") {
		t.Errorf("Error should mention file path: %s", errMsg)
	}
	if !strings.Contains(errMsg, "File not found") {
		t.Errorf("Error should be clear about read failure: %s", errMsg)
	}
}

// TEST341: stdin takes precedence over file-path in source order
func Test341_StdinPrecedenceOverFilePath(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test341_input.txt")
	if err := os.WriteFile(tempFile, []byte("file content"), 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// Stdin source comes BEFORE position source
	capDef := createTestCap(
		`cap:in="media:";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"), // First
					positionSource(0),     // Second
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{tempFile}
	stdinData := []byte("stdin content 341")
	result, _, err := runtime.extractArgValue(&firstCap(manifest).Args[0], cliArgs, stdinData)
	if err != nil {
		t.Fatalf("Failed to extract arg: %v", err)
	}

	// Should get stdin data, not file content (stdin source tried first)
	if string(result) != "stdin content 341" {
		t.Errorf("Expected stdin content, got: %s", string(result))
	}
}

// TEST342: file-path with position 0 reads first positional arg as file
func Test342_FilePathPositionZeroReadsFirstArg(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test342.dat")
	if err := os.WriteFile(tempFile, []byte("binary data 342"), 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{tempFile}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}

	// The effective payload is a CBOR array; pull out the value bytes.
	var argsArr []interface{}
	if err := cborlib.Unmarshal(effective, &argsArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	argMap, ok := argsArr[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected map, got %T", argsArr[0])
	}
	val, ok := argMap["value"].([]byte)
	if !ok {
		t.Fatalf("Expected []byte value, got %T", argMap["value"])
	}
	if string(val) != "binary data 342" {
		t.Errorf("Expected file content, got: %s", string(val))
	}
}

// TEST343: Non-file-path args are not affected by file reading
func Test343_NonFilePathArgsUnaffected(t *testing.T) {
	capDef := createTestCap(
		`cap:in="media:model-spec;enc=utf8";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:model-spec;enc=utf8",
				Name:     "input", // NOT file-path
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:model-spec;enc=utf8"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{"mlx-community/Llama-3.2-3B-Instruct-4bit"}
	result, _, err := runtime.extractArgValue(&firstCap(manifest).Args[0], cliArgs, nil)
	if err != nil {
		t.Fatalf("Failed to extract arg: %v", err)
	}

	// Should get the string value, not attempt file read
	if string(result) != "mlx-community/Llama-3.2-3B-Instruct-4bit" {
		t.Errorf("Expected model spec string, got: %s", string(result))
	}
}

// TEST6586: A scalar file-path arg receiving a nonexistent path fails hard
// with a clear error that names the path. The runtime refuses to silently
// swallow user mistakes like typos or wrong directories.
func Test6586_FilePathArrayInvalidJSONFails(t *testing.T) {
	capDef := createTestCap(
		`cap:in="media:";batch;out="media:void"`,
		"Test",
		"batch",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{"/nonexistent/path/to/nothing"}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	_, err = extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err == nil {
		t.Fatal("Expected error for nonexistent file path")
	}
	errMsg := err.Error()
	if !strings.Contains(errMsg, "/nonexistent/path/to/nothing") {
		t.Errorf("Error should mention the path: %s", errMsg)
	}
	if !strings.Contains(errMsg, "File not found") {
		t.Errorf("Error should be clear about file access failure: %s", errMsg)
	}
}

// TEST6587: file-path-array with literal nonexistent path fails hard
func Test6587_FilePathArrayOneFileMissingFailsHard(t *testing.T) {
	tempDir := t.TempDir()
	missingPath := filepath.Join(tempDir, "test345_missing.txt")

	capDef := createTestCap(
		`cap:in="media:";batch;out="media:void"`,
		"Test",
		"batch",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{missingPath}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	_, err = extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err == nil {
		t.Fatal("Expected error when literal path doesn't exist")
	}
	errMsg := err.Error()
	if !strings.Contains(errMsg, "test345_missing.txt") {
		t.Errorf("Error should mention the missing file: %s", errMsg)
	}
	if !strings.Contains(errMsg, "File not found") {
		t.Errorf("Error should be clear about missing file: %s", errMsg)
	}
}

// TEST346: Large file (1MB) reads successfully
func Test346_LargeFileReadsSuccessfully(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test346_large.bin")
	largeData := make([]byte, 1_000_000)
	for i := range largeData {
		largeData[i] = 42
	}
	if err := os.WriteFile(tempFile, largeData, 0644); err != nil {
		t.Fatalf("Failed to create large file: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{tempFile}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}
	val := mustExtractFirstArgValueBytes(t, effective)
	if len(val) != 1_000_000 {
		t.Errorf("Expected 1MB file, got %d bytes", len(val))
	}
}

// TEST347: Empty file reads as empty bytes
func Test347_EmptyFileReadsAsEmptyBytes(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test347_empty.txt")
	if err := os.WriteFile(tempFile, []byte{}, 0644); err != nil {
		t.Fatalf("Failed to create empty file: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{tempFile}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}
	val := mustExtractFirstArgValueBytes(t, effective)
	if len(val) != 0 {
		t.Errorf("Expected empty bytes, got %d bytes", len(val))
	}
}

// TEST348: file-path conversion respects source order
func Test348_FilePathConversionRespectsSourceOrder(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test348.txt")
	if err := os.WriteFile(tempFile, []byte("file content 348"), 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// Position source BEFORE stdin source
	capDef := createTestCap(
		`cap:in="media:";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					positionSource(0),     // First
					stdinSource("media:"), // Second
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{tempFile}
	stdinData := []byte("stdin content 348")
	rawPayload, err := buildPayloadFromCLIWithStdin(runtime, firstCap(manifest), cliArgs, stdinData)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}
	val := mustExtractFirstArgValueBytes(t, effective)
	// Position source tried first, so file is read
	if string(val) != "file content 348" {
		t.Errorf("Expected file content (position first), got: %s", string(val))
	}
}

// TEST349: file-path arg with multiple sources tries all in order
func Test349_FilePathMultipleSourcesFallback(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test349.txt")
	if err := os.WriteFile(tempFile, []byte("content 349"), 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// A flag and a position on one argument is refused by RULE7, so the
	// order is shown over the two an argument may hold together.
	capDef := createTestCap(
		`cap:in="media:";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					cliFlagSource("--file"), // First (not provided)
					stdinSource("media:"),   // Second (provided)
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}
	argDef := &firstCap(manifest).Args[0]

	// No --file flag: the first source yields nothing and the second is
	// consulted.
	value, fromStdin, err := runtime.extractArgValue(argDef, []string{}, []byte("piped 349"))
	if err != nil {
		t.Fatalf("extractArgValue failed: %v", err)
	}
	if string(value) != "piped 349" || !fromStdin {
		t.Errorf("Expected to fall back to stdin, got %q (from stdin: %v)", value, fromStdin)
	}

	// The flag given: the first source wins, and stdin is not taken.
	value, fromStdin, err = runtime.extractArgValue(argDef, []string{"--file", tempFile}, []byte("piped 349"))
	if err != nil {
		t.Fatalf("extractArgValue failed: %v", err)
	}
	if string(value) != tempFile || fromStdin {
		t.Errorf("Expected the flag's path, got %q (from stdin: %v)", value, fromStdin)
	}
}

// TEST350: Integration test - full CLI mode invocation with file-path
func Test350_FullCLIModeWithFilePathIntegration(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test350_input.pdf")
	testContent := []byte("PDF file content for integration test")
	if err := os.WriteFile(tempFile, testContent, 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:document;ext=pdf";process;out="media:result;enc=utf8"`,
		"Process PDF",
		"process",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:document;ext=pdf"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// Track what handler receives. Wire chunks are CBOR-encoded individual
	// values (per dispatch_cli_payload), so the handler decodes the CBOR
	// wrapper to recover the raw file bytes.
	var receivedPayload []byte
	runtime.Register(
		`cap:in="media:document;ext=pdf";process;out="media:result;enc=utf8"`,
		func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
			payload, err := CollectFirstArg(frames)
			if err != nil {
				return err
			}
			var fileBytes []byte
			if err := cborlib.Unmarshal(payload, &fileBytes); err != nil {
				return err
			}
			receivedPayload = fileBytes
			return emitter.EmitCbor("processed")
		},
	)

	cliArgs := []string{tempFile}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	payload, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}

	handler := mustFindHandler(t, runtime, firstCap(manifest).UrnString())
	emitter := &mockStreamEmitter{}
	peerInvoker := &noPeerInvoker{}
	err = handler(effectiveCborToFrameChannel(t, payload), emitter, peerInvoker)
	if err != nil {
		t.Fatalf("Handler failed: %v", err)
	}

	if string(receivedPayload) != string(testContent) {
		t.Errorf("Handler should receive file bytes, not path")
	}
	var result string
	cborlib.Unmarshal(emitter.GetAllData(), &result)
	if result != "processed" {
		t.Errorf("Expected 'processed', got: %s", result)
	}
}

// TEST6588: file-path arg in CBOR mode with empty Array returns empty.
// CBOR Array (not JSON-encoded) is the multi-input wire form for sequence
// args. Mirrors Rust test351_file_path_array_empty_array.
func Test6588_FilePathArrayEmptyArray(t *testing.T) {
	batchArg := cap.CapArg{
		MediaUrn:   "media:file-path;enc=utf8",
		Name:       "input",
		Required:   false,
		IsSequence: true,
		Sources: []cap.ArgSource{
			stdinSource("media:"),
		},
	}
	capDef := createTestCap(
		`cap:in="media:";batch;out="media:void"`,
		"Test",
		"batch",
		[]cap.CapArg{batchArg},
	)

	// CBOR-mode payload: value is an empty Array
	args := []interface{}{
		map[string]interface{}{
			"media_urn": "media:file-path;enc=utf8",
			"value":     []interface{}{},
		},
	}
	payload, err := cborlib.Marshal(args)
	if err != nil {
		t.Fatalf("Failed to encode payload: %v", err)
	}

	result, err := extractEffectivePayload(payload, "application/cbor", capDef, false)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	var resultArr []interface{}
	if err := cborlib.Unmarshal(result, &resultArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	if len(resultArr) != 1 {
		t.Fatalf("Expected 1 arg, got %d", len(resultArr))
	}
	argMap, ok := resultArr[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected map, got %T", resultArr[0])
	}
	val, ok := argMap["value"].([]interface{})
	if !ok {
		t.Fatalf("Expected value to be array, got %T", argMap["value"])
	}
	if len(val) != 0 {
		t.Errorf("Expected empty array, got %d elements", len(val))
	}
}

// TEST352: file permission denied error is clear (Unix-specific)
func Test352_FilePermissionDeniedClearError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Skipping permission test on Windows")
	}

	tempFile := filepath.Join(t.TempDir(), "test352_noperm.txt")
	if err := os.WriteFile(tempFile, []byte("content"), 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	// Remove read permissions
	if err := os.Chmod(tempFile, 0000); err != nil {
		t.Fatalf("Failed to change permissions: %v", err)
	}
	defer os.Chmod(tempFile, 0644) // Restore for cleanup

	capDef := createTestCap(
		`cap:in="media:";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{tempFile}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	// Root reads past a file's mode, so the read runs where the mode binds
	// whoever the suite runs as.
	withFileModesEnforced(t, func() {
		_, err = extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	})
	if err == nil {
		t.Fatal("Expected error for permission denied")
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Errorf("Error should be the read's permission denial: %v", err)
	}
	if !strings.Contains(err.Error(), "test352_noperm.txt") {
		t.Errorf("Error should mention the file: %s", err.Error())
	}
}

// TEST353: CBOR payload format matches between CLI and CBOR mode
func Test353_CBORPayloadFormatConsistency(t *testing.T) {
	capDef := createTestCap(
		`cap:in="media:text;enc=utf8";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:text;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:text;enc=utf8"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{"test value"}
	payload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}

	// Decode CBOR payload
	var argsArray []map[string]interface{}
	if err := cborlib.Unmarshal(payload, &argsArray); err != nil {
		t.Fatalf("Failed to decode CBOR: %v", err)
	}

	if len(argsArray) != 1 {
		t.Errorf("Expected 1 argument, got %d", len(argsArray))
	}

	// Verify structure: { media_urn: "...", value: bytes }
	arg := argsArray[0]
	mediaUrn, hasUrn := arg["media_urn"].(string)
	value, hasValue := arg["value"].([]byte)

	if !hasUrn || !hasValue {
		t.Fatal("Expected argument to have media_urn and value fields")
	}

	if mediaUrn != "media:text;enc=utf8" {
		t.Errorf("Expected media_urn 'media:text;enc=utf8', got: %s", mediaUrn)
	}

	if string(value) != "test value" {
		t.Errorf("Expected value 'test value', got: %s", string(value))
	}
}

// TEST354: Glob pattern with no matches fails hard (NO FALLBACK)
func Test354_GlobPatternNoMatchesEmptyArray(t *testing.T) {
	tempDir := t.TempDir()

	capDef := createTestCap(
		`cap:in="media:";batch;out="media:void"`,
		"Test",
		"batch",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// CLI: bare glob that matches nothing — must fail hard.
	pattern := filepath.Join(tempDir, "nonexistent_*.xyz")
	cliArgs := []string{pattern}

	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	_, err = extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err == nil {
		t.Fatal("Should fail hard when glob matches nothing — NO FALLBACK")
	}
	errMsg := err.Error()
	if !strings.Contains(errMsg, "No files matched") && !strings.Contains(errMsg, "nonexistent") {
		t.Errorf("Error should explain glob matched nothing: %s", errMsg)
	}
}

// TEST355: Glob pattern skips directories.
// Mirrors Rust test355_glob_pattern_skips_directories.
func Test355_GlobPatternSkipsDirectories(t *testing.T) {
	tempDir := filepath.Join(t.TempDir(), "test355")
	if err := os.MkdirAll(tempDir, 0755); err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}

	subdir := filepath.Join(tempDir, "subdir")
	if err := os.MkdirAll(subdir, 0755); err != nil {
		t.Fatalf("Failed to create subdir: %v", err)
	}

	file1 := filepath.Join(tempDir, "file1.txt")
	if err := os.WriteFile(file1, []byte("content1"), 0644); err != nil {
		t.Fatalf("Failed to create file: %v", err)
	}

	batchArg := cap.CapArg{
		MediaUrn:   "media:file-path;enc=utf8",
		Name:       "input",
		Required:   true,
		IsSequence: true,
		Sources: []cap.ArgSource{
			stdinSource("media:"),
			positionSource(0),
		},
	}
	capDef := createTestCap(
		`cap:in="media:";batch;out="media:void"`,
		"Test",
		"batch",
		[]cap.CapArg{batchArg},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// CLI: bare glob matching both file and directory.
	pattern := filepath.Join(tempDir, "*")
	cliArgs := []string{pattern}

	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}

	var argsArr []interface{}
	if err := cborlib.Unmarshal(effective, &argsArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	argMap, ok := argsArr[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected map, got %T", argsArr[0])
	}
	val, ok := argMap["value"].([]interface{})
	if !ok {
		t.Fatalf("Expected value to be array, got %T", argMap["value"])
	}
	if len(val) != 1 {
		t.Errorf("Should only include files, not directories: got %d items", len(val))
	}
	if b, ok := val[0].([]byte); !ok || string(b) != "content1" {
		t.Errorf("Expected 'content1', got: %v", val[0])
	}
}

// TEST356: Multiple glob patterns combined
func Test356_MultipleGlobPatternsCombined(t *testing.T) {
	tempDir := filepath.Join(t.TempDir(), "test356")
	if err := os.MkdirAll(tempDir, 0755); err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}

	file1 := filepath.Join(tempDir, "doc.txt")
	file2 := filepath.Join(tempDir, "data.json")
	if err := os.WriteFile(file1, []byte("text"), 0644); err != nil {
		t.Fatalf("Failed to create file1: %v", err)
	}
	if err := os.WriteFile(file2, []byte("json"), 0644); err != nil {
		t.Fatalf("Failed to create file2: %v", err)
	}

	batchArg := cap.CapArg{
		MediaUrn:   "media:file-path;enc=utf8",
		Name:       "input",
		Required:   true,
		IsSequence: true,
		Sources: []cap.ArgSource{
			stdinSource("media:"),
			positionSource(0),
		},
	}
	capDef := createTestCap(
		`cap:in="media:";batch;out="media:void"`,
		"Test",
		"batch",
		[]cap.CapArg{batchArg},
	)

	// Multiple patterns as CBOR Array (CBOR mode allows arrays of patterns).
	pattern1 := filepath.Join(tempDir, "*.txt")
	pattern2 := filepath.Join(tempDir, "*.json")
	args := []interface{}{
		map[string]interface{}{
			"media_urn": "media:file-path;enc=utf8",
			"value":     []interface{}{pattern1, pattern2},
		},
	}
	payload, err := cborlib.Marshal(args)
	if err != nil {
		t.Fatalf("Failed to encode payload: %v", err)
	}

	result, err := extractEffectivePayload(payload, "application/cbor", capDef, false)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	var resultArr []interface{}
	if err := cborlib.Unmarshal(result, &resultArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	argMap, ok := resultArr[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected map, got %T", resultArr[0])
	}
	val, ok := argMap["value"].([]interface{})
	if !ok {
		t.Fatalf("Expected value to be array, got %T", argMap["value"])
	}
	if len(val) != 2 {
		t.Errorf("Expected 2 files from different patterns, got %d", len(val))
	}
	contents := make(map[string]bool)
	for _, item := range val {
		b, ok := item.([]byte)
		if !ok {
			t.Fatalf("Expected []byte item, got %T", item)
		}
		contents[string(b)] = true
	}
	if !contents["text"] || !contents["json"] {
		t.Error("Expected both 'text' and 'json' in results")
	}
}

// TEST357: Symlinks are followed when reading files
func Test357_SymlinksFollowed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Skipping symlink test on Windows")
	}

	tempDir := filepath.Join(t.TempDir(), "test357")
	if err := os.MkdirAll(tempDir, 0755); err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}

	realFile := filepath.Join(tempDir, "real.txt")
	linkFile := filepath.Join(tempDir, "link.txt")
	if err := os.WriteFile(realFile, []byte("real content"), 0644); err != nil {
		t.Fatalf("Failed to create real file: %v", err)
	}
	if err := os.Symlink(realFile, linkFile); err != nil {
		t.Fatalf("Failed to create symlink: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{linkFile}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}
	val := mustExtractFirstArgValueBytes(t, effective)
	if string(val) != "real content" {
		t.Errorf("Expected symlink to be followed, got: %s", string(val))
	}
}

// TEST358: Binary file with non-UTF8 data reads correctly
func Test358_BinaryFileNonUTF8(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test358.bin")
	binaryData := []byte{0xFF, 0xFE, 0x00, 0x01, 0x80, 0x7F, 0xAB, 0xCD}
	if err := os.WriteFile(tempFile, binaryData, 0644); err != nil {
		t.Fatalf("Failed to create binary file: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:";test;out="media:void"`,
		"Test",
		"test",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{tempFile}
	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract payload: %v", err)
	}
	val := mustExtractFirstArgValueBytes(t, effective)
	if len(val) != len(binaryData) {
		t.Errorf("Expected %d bytes, got %d", len(binaryData), len(val))
	}
	for i := range binaryData {
		if val[i] != binaryData[i] {
			t.Errorf("Binary data mismatch at index %d: expected %d, got %d", i, binaryData[i], val[i])
		}
	}
}

// TEST359: Invalid glob pattern fails with clear error
func Test359_InvalidGlobPatternFails(t *testing.T) {
	batchArg := cap.CapArg{
		MediaUrn:   "media:file-path;enc=utf8",
		Name:       "input",
		Required:   true,
		IsSequence: true,
		Sources: []cap.ArgSource{
			stdinSource("media:"),
			positionSource(0),
		},
	}
	capDef := createTestCap(
		`cap:in="media:";batch;out="media:void"`,
		"Test",
		"batch",
		[]cap.CapArg{batchArg},
	)

	// Invalid glob pattern (unclosed bracket) sent in CBOR mode.
	args := []interface{}{
		map[string]interface{}{
			"media_urn": "media:file-path;enc=utf8",
			"value":     "[invalid",
		},
	}
	payload, err := cborlib.Marshal(args)
	if err != nil {
		t.Fatalf("Failed to encode payload: %v", err)
	}

	_, err = extractEffectivePayload(payload, "application/cbor", capDef, false)
	if err == nil {
		t.Fatal("Expected error for invalid glob pattern")
	}
	if !strings.Contains(err.Error(), "Invalid glob pattern") && !strings.Contains(err.Error(), "Pattern") {
		t.Errorf("Error should mention invalid glob: %s", err.Error())
	}
}

// TEST360: Extract effective payload handles file-path data correctly
func Test360_ExtractEffectivePayloadWithFileData(t *testing.T) {
	tempFile := filepath.Join(t.TempDir(), "test360.pdf")
	pdfContent := []byte("PDF content for extraction test")
	if err := os.WriteFile(tempFile, pdfContent, 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	capDef := createTestCap(
		`cap:in="media:document;ext=pdf";process;out="media:void"`,
		"Process",
		"process",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:document;ext=pdf"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	cliArgs := []string{tempFile}

	rawPayload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload: %v", err)
	}
	effective, err := extractEffectivePayload(rawPayload, "application/cbor", firstCap(manifest), true)
	if err != nil {
		t.Fatalf("Failed to extract effective payload: %v", err)
	}

	// NEW REGIME: effective is the full CBOR args array. Pull out the value
	// of the argument matching the cap's in_spec via parsed-URN comparison.
	var resultArr []interface{}
	if err := cborlib.Unmarshal(effective, &resultArr); err != nil {
		t.Fatalf("Failed to decode result CBOR: %v", err)
	}
	inSpec, _ := urn.NewMediaUrnFromString("media:document;ext=pdf")
	var foundValue []byte
	for _, arg := range resultArr {
		argMap, ok := arg.(map[interface{}]interface{})
		if !ok {
			continue
		}
		var urnStr string
		var val []byte
		for k, v := range argMap {
			if key, ok := k.(string); ok {
				if key == "media_urn" {
					if s, ok := v.(string); ok {
						urnStr = s
					}
				} else if key == "value" {
					if b, ok := v.([]byte); ok {
						val = b
					}
				}
			}
		}
		if urnStr != "" && val != nil {
			argUrn, perr := urn.NewMediaUrnFromString(urnStr)
			if perr == nil && inSpec.IsComparable(argUrn) {
				foundValue = val
				break
			}
		}
	}
	if string(foundValue) != string(pdfContent) {
		t.Errorf("File-path auto-converted to bytes; got: %q", string(foundValue))
	}
}

// TEST361: CLI mode with file path - pass file path as command-line argument
func Test361_CLIModeFilePath(t *testing.T) {
	tempFile := filepath.Join(os.TempDir(), "test361.pdf")
	pdfContent := []byte("PDF content for CLI file path test")
	if err := os.WriteFile(tempFile, pdfContent, 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(tempFile)

	capDef := createTestCap(
		`cap:in="media:document;ext=pdf";process;out="media:void"`,
		"Process",
		"process",
		[]cap.CapArg{
			{
				MediaUrn: "media:file-path;enc=utf8",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:document;ext=pdf"),
					positionSource(0),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// CLI mode: pass file path as positional argument
	cliArgs := []string{tempFile}
	payload, err := runtime.buildPayloadFromCLI(firstCap(manifest), cliArgs)
	if err != nil {
		t.Fatalf("Failed to build payload from CLI: %v", err)
	}

	// Verify payload is CBOR array with file-path argument
	var cborVal interface{}
	if err := cborlib.Unmarshal(payload, &cborVal); err != nil {
		t.Fatalf("Failed to unmarshal CBOR: %v", err)
	}

	if _, ok := cborVal.([]interface{}); !ok {
		t.Errorf("CLI mode should produce CBOR array, got: %T", cborVal)
	}
}

// TEST362: CLI mode with binary piped in - pipe binary data via stdin This test simulates real-world conditions: - Pure binary data piped to stdin (NOT CBOR) - CLI mode detected (command arg present) - Cap accepts stdin source - Binary is chunked on-the-fly and accumulated - Handler receives complete CBOR payload
func Test362_CLIModePipedBinary(t *testing.T) {
	// Simulate large binary being piped (1MB PDF)
	pdfContent := make([]byte, 1_000_000)
	for i := range pdfContent {
		pdfContent[i] = 0xAB
	}

	// Create cap that accepts stdin
	capDef := createTestCap(
		`cap:in="media:document;ext=pdf";process;out="media:void"`,
		"Process",
		"process",
		[]cap.CapArg{
			{
				MediaUrn: "media:document;ext=pdf",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:document;ext=pdf"),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// Mock stdin with bytes.Reader (simulates piped binary)
	mockStdin := strings.NewReader(string(pdfContent))

	// Build payload from streaming reader (what CLI piped mode does)
	payload, err := runtime.buildPayloadFromStreamingReader(capDef, mockStdin, DefaultLimits().MaxChunk)
	if err != nil {
		t.Fatalf("Failed to build payload from streaming reader: %v", err)
	}

	// Verify payload is CBOR array with correct structure
	var cborVal interface{}
	if err := cborlib.Unmarshal(payload, &cborVal); err != nil {
		t.Fatalf("Failed to unmarshal CBOR: %v", err)
	}

	arr, ok := cborVal.([]interface{})
	if !ok {
		t.Fatalf("Expected CBOR Array, got: %T", cborVal)
	}

	if len(arr) != 1 {
		t.Fatalf("CBOR array should have one argument, got: %d", len(arr))
	}

	argMap, ok := arr[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected Map in CBOR array, got: %T", arr[0])
	}

	var mediaUrn string
	var value []byte

	for k, v := range argMap {
		key, ok := k.(string)
		if !ok {
			continue
		}
		switch key {
		case "media_urn":
			if s, ok := v.(string); ok {
				mediaUrn = s
			}
		case "value":
			if b, ok := v.([]byte); ok {
				value = b
			}
		}
	}

	if mediaUrn != "media:document;ext=pdf" {
		t.Errorf("Media URN should match cap in_spec, got: %s", mediaUrn)
	}
	if string(value) != string(pdfContent) {
		t.Errorf("Binary content should be preserved exactly, got %d bytes, expected %d bytes", len(value), len(pdfContent))
	}
}

// TEST363: CBOR mode with chunked content - send file content streaming as chunks
func Test363_CBORModeChunkedContent(t *testing.T) {
	pdfContent := make([]byte, 10000) // 10KB of data
	for i := range pdfContent {
		pdfContent[i] = 0xAA
	}

	var receivedData []byte
	receivedChan := make(chan []byte, 1)

	handler := func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		// TRUE STREAMING: Relay frames and verify
		var total []byte
		for frame := range frames {
			if frame.FrameType == FrameTypeChunk {
				if frame.Payload != nil {
					total = append(total, frame.Payload...)
					if err := emitter.EmitCbor(frame.Payload); err != nil {
						return err
					}
				}
			}
		}

		// Verify what we received
		var cborVal interface{}
		if err := cborlib.Unmarshal(total, &cborVal); err != nil {
			return err
		}

		if arr, ok := cborVal.([]interface{}); ok {
			if argMap, ok := arr[0].(map[interface{}]interface{}); ok {
				for k, v := range argMap {
					if key, ok := k.(string); ok && key == "value" {
						if data, ok := v.([]byte); ok {
							receivedChan <- data
						}
					}
				}
			}
		}
		return nil
	}

	capDef := createTestCap(
		`cap:in="media:document;ext=pdf";process;out="media:void"`,
		"Process",
		"process",
		[]cap.CapArg{
			{
				MediaUrn: "media:document;ext=pdf",
				Name:     "input",
				Required: true,
				Sources: []cap.ArgSource{
					stdinSource("media:document;ext=pdf"),
				},
			},
		},
	)

	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{capDef})
	runtime, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}
	runtime.Register(capDef.UrnString(), handler)

	// Build CBOR payload
	args := []cap.CapArgumentValue{
		{
			MediaUrn: "media:document;ext=pdf",
			Value:    pdfContent,
		},
	}
	var payloadBytes []byte
	cborArgs := make([]interface{}, len(args))
	for i, arg := range args {
		cborArgs[i] = map[string]interface{}{
			"media_urn": arg.MediaUrn,
			"value":     arg.Value,
		}
	}
	payloadBytes, err = cborlib.Marshal(cborArgs)
	if err != nil {
		t.Fatalf("Failed to marshal CBOR: %v", err)
	}

	// Simulate streaming: chunk payload and send via channel
	handlerFunc := mustFindHandler(t, runtime, capDef.UrnString())
	if handlerFunc == nil {
		t.Fatal("Handler not found")
	}

	noPeer := &noPeerInvoker{}
	emitter := &mockStreamEmitter{}

	frameChan := make(chan Frame, 100)
	const maxChunk = 262144
	requestID := NewMessageIdDefault()
	streamID := "test-stream"

	// Send STREAM_START
	frameChan <- *NewStreamStart(requestID, streamID, "media:", nil)

	// Send CHUNK frames
	offset := 0
	seq := uint64(0)
	for offset < len(payloadBytes) {
		chunkSize := len(payloadBytes) - offset
		if chunkSize > maxChunk {
			chunkSize = maxChunk
		}
		chunkData := payloadBytes[offset : offset+chunkSize]
		chunkIndex := seq
		checksum := ComputeChecksum(chunkData)
		frameChan <- *NewChunk(requestID, streamID, seq, chunkData, chunkIndex, checksum)
		offset += chunkSize
		seq++
	}

	// Send STREAM_END and END
	frameChan <- *NewStreamEnd(requestID, streamID, seq)
	frameChan <- *NewEnd(requestID, nil)
	close(frameChan)

	// Run handler in goroutine
	go func() {
		if err := handlerFunc(frameChan, emitter, noPeer); err != nil {
			t.Errorf("Handler failed: %v", err)
		}
	}()

	// Wait for result
	select {
	case receivedData = <-receivedChan:
	case <-time.After(5 * time.Second):
		t.Fatal("Timeout waiting for handler response")
	}

	if string(receivedData) != string(pdfContent) {
		t.Errorf("Handler should receive chunked content, got %d bytes, expected %d bytes", len(receivedData), len(pdfContent))
	}
}

// TEST364: CBOR mode with file path - send file path in CBOR arguments (auto-conversion)
func Test364_CBORModeFilePath(t *testing.T) {
	tempFile := filepath.Join(os.TempDir(), "test364.pdf")
	pdfContent := []byte("PDF content for CBOR file path test")
	if err := os.WriteFile(tempFile, pdfContent, 0644); err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(tempFile)

	// Build CBOR arguments with file-path URN
	args := []cap.CapArgumentValue{
		{
			MediaUrn: "media:file-path;enc=utf8",
			Value:    []byte(tempFile),
		},
	}
	var payload []byte
	cborArgs := make([]interface{}, len(args))
	for i, arg := range args {
		cborArgs[i] = map[string]interface{}{
			"media_urn": arg.MediaUrn,
			"value":     arg.Value,
		}
	}
	payload, err := cborlib.Marshal(cborArgs)
	if err != nil {
		t.Fatalf("Failed to marshal CBOR: %v", err)
	}

	// Verify the CBOR structure is correct
	var decoded []interface{}
	if err := cborlib.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal CBOR: %v", err)
	}

	if len(decoded) != 1 {
		t.Fatalf("Expected 1 argument, got: %d", len(decoded))
	}

	argMap, ok := decoded[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected map, got: %T", decoded[0])
	}

	mediaUrn, _ := argMap["media_urn"].(string)
	value, _ := argMap["value"].([]byte)

	if mediaUrn != "media:file-path;enc=utf8" {
		t.Errorf("Expected media:file-path URN, got: %s", mediaUrn)
	}
	if string(value) != tempFile {
		t.Errorf("Expected file path as value, got: %s", string(value))
	}
}

// TEST395: Small payload (< max_chunk) produces correct CBOR arguments
func Test395_BuildPayloadSmall(t *testing.T) {
	capDef := createTestCap(
		`cap:in="media:";process;out="media:void"`,
		"Process",
		"process",
		[]cap.CapArg{},
	)

	// The cap is given to the payload builder; the runtime is any valid one.
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	data := []byte("small payload")
	reader := bytes.NewReader(data)

	payload, err := runtime.buildPayloadFromStreamingReader(capDef, reader, DefaultLimits().MaxChunk)
	if err != nil {
		t.Fatalf("buildPayloadFromStreamingReader failed: %v", err)
	}

	// Verify CBOR structure
	var cborVal interface{}
	if err := cborlib.Unmarshal(payload, &cborVal); err != nil {
		t.Fatalf("Failed to parse CBOR: %v", err)
	}

	arr, ok := cborVal.([]interface{})
	if !ok || len(arr) != 1 {
		t.Fatalf("Expected array with one argument, got: %T %v", cborVal, cborVal)
	}

	argMap, ok := arr[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("Expected map, got: %T", arr[0])
	}

	valueBytes, ok := argMap["value"].([]byte)
	if !ok {
		t.Fatalf("Expected bytes for value, got: %T", argMap["value"])
	}

	if !bytes.Equal(valueBytes, data) {
		t.Errorf("Payload bytes should match, expected: %v, got: %v", data, valueBytes)
	}
}

// TEST396: Large payload (> max_chunk) accumulates across chunks correctly
func Test396_BuildPayloadLarge(t *testing.T) {
	capDef := createTestCap(
		`cap:in="media:";process;out="media:void"`,
		"Process",
		"process",
		[]cap.CapArg{},
	)

	// The cap is given to the payload builder; the runtime is any valid one.
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// Use small max_chunk to force multi-chunk
	data := make([]byte, 1000)
	for i := 0; i < 1000; i++ {
		data[i] = byte(i % 256)
	}
	reader := bytes.NewReader(data)

	payload, err := runtime.buildPayloadFromStreamingReader(capDef, reader, 100)
	if err != nil {
		t.Fatalf("buildPayloadFromStreamingReader failed: %v", err)
	}

	var cborVal interface{}
	if err := cborlib.Unmarshal(payload, &cborVal); err != nil {
		t.Fatalf("Failed to parse CBOR: %v", err)
	}

	arr := cborVal.([]interface{})
	argMap := arr[0].(map[interface{}]interface{})
	valueBytes := argMap["value"].([]byte)

	if len(valueBytes) != 1000 {
		t.Errorf("All bytes should be accumulated, expected: 1000, got: %d", len(valueBytes))
	}
	if !bytes.Equal(valueBytes, data) {
		t.Errorf("Data should match exactly")
	}
}

// TEST397: Empty reader produces valid empty CBOR arguments
func Test397_BuildPayloadEmpty(t *testing.T) {
	capDef := createTestCap(
		`cap:in="media:";process;out="media:void"`,
		"Process",
		"process",
		[]cap.CapArg{},
	)

	// The cap is given to the payload builder; the runtime is any valid one.
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	reader := bytes.NewReader([]byte{})

	payload, err := runtime.buildPayloadFromStreamingReader(capDef, reader, DefaultLimits().MaxChunk)
	if err != nil {
		t.Fatalf("buildPayloadFromStreamingReader failed: %v", err)
	}

	var cborVal interface{}
	if err := cborlib.Unmarshal(payload, &cborVal); err != nil {
		t.Fatalf("Failed to parse CBOR: %v", err)
	}

	arr := cborVal.([]interface{})
	argMap := arr[0].(map[interface{}]interface{})
	valueBytes := argMap["value"].([]byte)

	if len(valueBytes) != 0 {
		t.Errorf("Empty reader should produce empty bytes, got: %d bytes", len(valueBytes))
	}
}

// errorReader is a reader that always returns an error
type errorReader struct{}

func (e *errorReader) Read(p []byte) (n int, err error) {
	return 0, fmt.Errorf("simulated read error")
}

// TEST398: IO error from reader propagates as RuntimeError::Io
func Test398_BuildPayloadIOError(t *testing.T) {
	capDef := createTestCap(
		`cap:in="media:";process;out="media:void"`,
		"Process",
		"process",
		[]cap.CapArg{},
	)

	// The cap is given to the payload builder; the runtime is any valid one.
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	reader := &errorReader{}

	_, err = runtime.buildPayloadFromStreamingReader(capDef, reader, DefaultLimits().MaxChunk)
	if err == nil {
		t.Fatal("IO error should propagate")
	}
	if !strings.Contains(err.Error(), "simulated read error") {
		t.Errorf("Expected error to contain 'simulated read error', got: %s", err.Error())
	}
}

// =============================================================================
// PeerResponse / DemuxPeerResponse Tests
// =============================================================================

// TEST544: PeerCall::finish sends END frame
func Test544_peer_invoker_sends_end_frame(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	syncWriter := newSyncFrameWriter(writer, NewDropCounters(), NewStragglerCounters())
	pendingRequests := &sync.Map{}

	peer := newPeerInvokerImpl(syncWriter, pendingRequests, DefaultLimits().MaxChunk, nil, 0)
	args := []cap.CapArgumentValue{
		cap.NewCapArgumentValueFromStr("media:test", "hello"),
	}
	_, err := peer.Invoke(`cap:in="media:void";test;out="media:void"`, args)
	if err != nil {
		t.Fatalf("Invoke failed: %v", err)
	}

	// Read all frames back from the buffer
	reader := NewFrameReader(bytes.NewReader(buf.Bytes()))
	var endCount int
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			break
		}
		if frame.FrameType == FrameTypeEnd {
			endCount++
		}
	}
	if endCount != 1 {
		t.Fatalf("Expected 1 END frame, got %d", endCount)
	}
}

// TEST545: PeerCall::finish returns PeerResponse with data
func Test545_demux_peer_response_returns_data(t *testing.T) {
	reqId := NewMessageIdRandom()
	rawCh := make(chan Frame, 10)

	// STREAM_START
	rawCh <- *NewStreamStart(reqId, "s1", "media:binary", nil)

	// CHUNK with CBOR-encoded bytes
	data := []byte("response data")
	cborPayload, _ := cborlib.Marshal(data)
	checksum := ComputeChecksum(cborPayload)
	rawCh <- *NewChunk(reqId, "s1", 0, cborPayload, 0, checksum)

	// STREAM_END + close
	rawCh <- *NewStreamEnd(reqId, "s1", 1)
	rawCh <- *NewEnd(reqId, nil)
	close(rawCh)

	response := DemuxPeerResponse(rawCh)
	result, err := response.CollectBytes()
	if err != nil {
		t.Fatalf("CollectBytes failed: %v", err)
	}
	if !bytes.Equal(result, []byte("response data")) {
		t.Fatalf("Expected 'response data', got %q", result)
	}
}

// TEST839: LOG frames arriving BEFORE StreamStart are delivered immediately This tests the critical fix: during a peer call, the peer (e.g., modelcartridge) sends LOG frames for minutes during model download BEFORE sending any data (StreamStart + Chunk). The handler must receive these LOGs in real-time so it can re-emit progress and keep the engine's activity timer alive. Previously, demux_single_stream blocked on awaiting StreamStart before returning PeerResponse, which meant the handler couldn't call recv() until data arrived — causing 120s activity timeouts during long downloads.
func Test839_peer_response_delivers_logs_before_stream_start(t *testing.T) {
	reqId := NewMessageIdRandom()
	rawCh := make(chan Frame, 20)

	// Send LOG frames BEFORE any StreamStart
	rawCh <- *NewProgress(reqId, 0.1, "downloading file 1/10")
	rawCh <- *NewProgress(reqId, 0.5, "downloading file 5/10")
	rawCh <- *NewLog(reqId, "status", AttributionClassInternal, "large file in progress", nil)

	// Now send the actual data
	rawCh <- *NewStreamStart(reqId, "s1", "media:binary", nil)
	data := []byte("model output")
	cborPayload, _ := cborlib.Marshal(data)
	checksum := ComputeChecksum(cborPayload)
	rawCh <- *NewChunk(reqId, "s1", 0, cborPayload, 0, checksum)
	rawCh <- *NewStreamEnd(reqId, "s1", 1)
	rawCh <- *NewEnd(reqId, nil)
	close(rawCh)

	response := DemuxPeerResponse(rawCh)

	// Must receive LOG frames first
	item1, ok := response.Recv()
	if !ok {
		t.Fatal("expected first LOG")
	}
	if item1.LogFrame == nil {
		t.Fatal("expected LOG frame, got Data")
	}
	p1, ok1 := item1.LogFrame.LogProgress()
	if !ok1 || p1-0.1 > 0.01 {
		t.Fatalf("expected progress ~0.1, got %v (ok=%v)", p1, ok1)
	}

	item2, ok := response.Recv()
	if !ok {
		t.Fatal("expected second LOG")
	}
	if item2.LogFrame == nil {
		t.Fatal("expected LOG frame, got Data")
	}

	item3, ok := response.Recv()
	if !ok {
		t.Fatal("expected third LOG")
	}
	if item3.LogFrame == nil {
		t.Fatal("expected LOG frame, got Data")
	}
	if item3.LogFrame.LogMessage() != "large file in progress" {
		t.Fatalf("expected 'large file in progress', got %q", item3.LogFrame.LogMessage())
	}

	// Data must arrive after the LOGs
	item4, ok := response.Recv()
	if !ok {
		t.Fatal("expected data item")
	}
	if !item4.IsDataItem {
		t.Fatal("expected Data, got LOG")
	}

	_, ok = response.Recv()
	if ok {
		t.Fatal("the response must end at END")
	}
}

// TEST840: PeerResponse::collect_bytes rejects unhandled LOG frames.
func Test840_peer_response_collect_bytes_rejects_unhandled_logs(t *testing.T) {
	reqId := NewMessageIdRandom()
	rawCh := make(chan Frame, 20)

	rawCh <- *NewStreamStart(reqId, "s1", "media:binary", nil)
	rawCh <- *NewProgress(reqId, 0.25, "working")
	rawCh <- *NewProgress(reqId, 0.75, "almost")

	data := []byte("hello")
	cborPayload, _ := cborlib.Marshal(data)
	checksum := ComputeChecksum(cborPayload)
	rawCh <- *NewChunk(reqId, "s1", 0, cborPayload, 0, checksum)

	rawCh <- *NewLog(reqId, "info", AttributionClassInternal, "done", nil)
	rawCh <- *NewStreamEnd(reqId, "s1", 1)
	close(rawCh)

	response := DemuxPeerResponse(rawCh)
	_, err := response.CollectBytes()
	if err == nil || !strings.Contains(err.Error(), "explicit diagnostic forwarding") {
		t.Fatalf("CollectBytes must reject unhandled diagnostics, got %v", err)
	}
}

// TEST841: PeerResponse::collect_value rejects unhandled LOG frames.
func Test841_peer_response_collect_value_rejects_unhandled_logs(t *testing.T) {
	reqId := NewMessageIdRandom()
	rawCh := make(chan Frame, 20)

	rawCh <- *NewStreamStart(reqId, "s1", "media:binary", nil)
	rawCh <- *NewProgress(reqId, 0.5, "half")
	rawCh <- *NewLog(reqId, "debug", AttributionClassInternal, "processing", nil)

	cborPayload, _ := cborlib.Marshal(42)
	checksum := ComputeChecksum(cborPayload)
	rawCh <- *NewChunk(reqId, "s1", 0, cborPayload, 0, checksum)

	rawCh <- *NewStreamEnd(reqId, "s1", 1)
	close(rawCh)

	response := DemuxPeerResponse(rawCh)
	_, err := response.CollectValue()
	if err == nil || !strings.Contains(err.Error(), "explicit diagnostic forwarding") {
		t.Fatalf("CollectValue must reject unhandled diagnostics, got %v", err)
	}
}

// =============================================================================
// FindStream / RequireStream Tests
// =============================================================================

type testStream struct {
	MediaUrn string
	Data     []byte
}

func streamsToSlice(streams []testStream) []struct {
	MediaUrn string
	Data     []byte
} {
	result := make([]struct {
		MediaUrn string
		Data     []byte
	}, len(streams))
	for i, s := range streams {
		result[i].MediaUrn = s.MediaUrn
		result[i].Data = s.Data
	}
	return result
}

// TEST678: find_stream with exact equivalent URN (same tags, different order) succeeds
func Test678_find_stream_equivalent_urn(t *testing.T) {
	streams := streamsToSlice([]testStream{
		{"media:txt;enc=utf8", []byte("hello world")},
	})
	result, err := FindStream(streams, "media:txt;enc=utf8")
	if err != nil {
		t.Fatalf("FindStream error: %v", err)
	}
	if result == nil {
		t.Fatal("Expected to find stream")
	}
	if !bytes.Equal(result, []byte("hello world")) {
		t.Fatalf("Expected 'hello world', got %q", result)
	}
}

// TEST679: find_stream with base URN vs full URN fails — is_equivalent is strict This is the root cause of the cartridge_client.rs bug. Sender sent "media:llm-generation-request" but receiver looked for "media:enc=utf8;fmt=json;llm-generation-request;record".
func Test679_find_stream_base_vs_full_fails(t *testing.T) {
	streams := streamsToSlice([]testStream{
		{"media:txt;enc=utf8", []byte("hello")},
	})
	result, _ := FindStream(streams, "media:enc=utf8")
	if result != nil {
		t.Fatal("Base URN must not match more specific URN (is_equivalent is strict)")
	}
}

// TEST680: require_stream with missing URN returns hard StreamError
func Test680_require_stream_missing_fails(t *testing.T) {
	streams := streamsToSlice([]testStream{
		{"media:txt;enc=utf8", []byte("hello")},
	})
	_, err := RequireStream(streams, "media:binary")
	if err == nil {
		t.Fatal("Expected error for missing stream")
	}
	if !strings.Contains(err.Error(), "missing required arg") {
		t.Fatalf("Expected 'missing required arg' error, got: %s", err.Error())
	}
}

// TEST681: find_stream with multiple streams returns the correct one
func Test681_find_stream_multiple(t *testing.T) {
	streams := streamsToSlice([]testStream{
		{"media:txt;enc=utf8", []byte("text data")},
		{"media:ext=png;image", []byte("image data")},
		{"media:enc=utf8;fmt=json", []byte("json data")},
	})
	result, err := FindStream(streams, "media:ext=png;image")
	if err != nil {
		t.Fatalf("FindStream error: %v", err)
	}
	if !bytes.Equal(result, []byte("image data")) {
		t.Fatalf("Expected 'image data', got %q", result)
	}
}

// TEST682: require_stream_str returns UTF-8 string for text data
func Test682_require_stream_returns_data(t *testing.T) {
	streams := streamsToSlice([]testStream{
		{"media:txt;enc=utf8", []byte("hello text")},
	})
	result, err := RequireStream(streams, "media:txt;enc=utf8")
	if err != nil {
		t.Fatalf("RequireStream failed: %v", err)
	}
	if !bytes.Equal(result, []byte("hello text")) {
		t.Fatalf("Expected 'hello text', got %q", result)
	}
}

// TEST683: find_stream returns None for invalid media URN string (not a parse error — just None)
func Test683_find_stream_invalid_urn_returns_nil(t *testing.T) {
	streams := streamsToSlice([]testStream{
		{"media:txt;enc=utf8", []byte("data")},
	})
	found, _ := FindStream(streams, "")
	if found != nil {
		t.Fatal("Invalid URN must return nil, not panic")
	}
}

// =============================================================================
// ProgressSender Tests
// =============================================================================

// mockFrameWriter captures frames for testing
type mockFrameWriter struct {
	frames []Frame
}

func (m *mockFrameWriter) WriteFrame(frame *Frame) error {
	m.frames = append(m.frames, *frame)
	return nil
}

// TEST842: run_with_keepalive returns closure result (fast operation, no keepalive frames)
func Test842_progress_sender_emits_frames(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	syncWriter := newSyncFrameWriter(writer, NewDropCounters(), NewStragglerCounters())
	reqId := NewMessageIdRandom()
	ps := &ProgressSender{
		writer:    syncWriter,
		requestID: reqId,
		routingId: nil,
	}

	ps.Progress(0.5, "halfway there")
	ps.Log("info", AttributionClassInternal, "loading complete", nil)

	// Read the frames back from the buffer
	reader := NewFrameReader(bytes.NewReader(buf.Bytes()))
	var logFrames []*Frame
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			break
		}
		if frame.FrameType == FrameTypeLog {
			logFrames = append(logFrames, frame)
		}
	}

	if len(logFrames) != 2 {
		t.Fatalf("Expected 2 LOG frames, got %d", len(logFrames))
	}
	pv, pok := logFrames[0].LogProgress()
	if !pok || pv-0.5 > 0.01 {
		t.Fatalf("Expected progress ~0.5, got %v (ok=%v)", pv, pok)
	}
	if logFrames[0].LogMessage() != "halfway there" {
		t.Fatalf("Expected 'halfway there', got %q", logFrames[0].LogMessage())
	}
	if logFrames[1].LogLevel() != "info" {
		t.Fatalf("Expected level 'info', got %q", logFrames[1].LogLevel())
	}
	if logFrames[1].LogMessage() != "loading complete" {
		t.Fatalf("Expected 'loading complete', got %q", logFrames[1].LogMessage())
	}
}

// TEST843: run_with_keepalive returns Ok/Err from closure
func Test843_progress_sender_from_goroutine(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	syncWriter := newSyncFrameWriter(writer, NewDropCounters(), NewStragglerCounters())
	reqId := NewMessageIdRandom()
	ps := &ProgressSender{
		writer:    syncWriter,
		requestID: reqId,
		routingId: nil,
	}

	done := make(chan struct{})
	go func() {
		ps.Progress(0.25, "quarter")
		close(done)
	}()
	<-done

	reader := NewFrameReader(bytes.NewReader(buf.Bytes()))
	frame, err := reader.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.FrameType != FrameTypeLog {
		t.Fatalf("Expected LOG frame, got %v", frame.FrameType)
	}
	pv, pok := frame.LogProgress()
	if !pok || pv-0.25 > 0.01 {
		t.Fatalf("Expected progress ~0.25, got %v (ok=%v)", pv, pok)
	}
}

// TEST844: run_with_keepalive propagates errors from closure
func Test844_progress_sender_multiple_goroutines(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	syncWriter := newSyncFrameWriter(writer, NewDropCounters(), NewStragglerCounters())
	reqId := NewMessageIdRandom()
	ps := &ProgressSender{
		writer:    syncWriter,
		requestID: reqId,
		routingId: nil,
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		ps.Progress(0.25, "t1")
	}()
	go func() {
		defer wg.Done()
		ps.Progress(0.75, "t2")
	}()
	wg.Wait()

	reader := NewFrameReader(bytes.NewReader(buf.Bytes()))
	var messages []string
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			break
		}
		if frame.FrameType == FrameTypeLog {
			messages = append(messages, frame.LogMessage())
		}
	}

	if len(messages) != 2 {
		t.Fatalf("Expected 2 frames from 2 goroutines, got %d", len(messages))
	}
	sort.Strings(messages)
	if messages[0] != "t1" || messages[1] != "t2" {
		t.Fatalf("Expected messages [t1, t2], got %v", messages)
	}
}

// TEST845: ProgressSender emits progress and log frames independently of OutputStream
func Test845_progress_sender_independent_of_emitter(t *testing.T) {
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	syncWriter := newSyncFrameWriter(writer, NewDropCounters(), NewStragglerCounters())
	reqId := NewMessageIdRandom()
	ps := &ProgressSender{
		writer:    syncWriter,
		requestID: reqId,
		routingId: nil,
	}

	ps.Progress(0.5, "halfway there")
	ps.Log("info", AttributionClassInternal, "loading complete", nil)

	reader := NewFrameReader(bytes.NewReader(buf.Bytes()))
	var logFrames []*Frame
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			break
		}
		logFrames = append(logFrames, frame)
	}

	if len(logFrames) != 2 {
		t.Fatalf("Expected 2 frames, got %d", len(logFrames))
	}
	pv, pok := logFrames[0].LogProgress()
	if !pok || pv-0.5 > 0.01 {
		t.Fatalf("Expected progress ~0.5, got %v (ok=%v)", pv, pok)
	}
	if logFrames[0].LogMessage() != "halfway there" {
		t.Fatalf("Expected 'halfway there', got %q", logFrames[0].LogMessage())
	}
	if logFrames[1].LogLevel() != "info" {
		t.Fatalf("Expected 'info', got %q", logFrames[1].LogLevel())
	}
	if logFrames[1].LogMessage() != "loading complete" {
		t.Fatalf("Expected 'loading complete', got %q", logFrames[1].LogMessage())
	}
}

// TEST1282: AdapterSelectionOp is auto-registered by CartridgeRuntime
func Test1282_adapter_selection_auto_registered(t *testing.T) {
	identity, err := cap.IdentityCap()
	require.NoError(t, err)
	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{identity})
	rt, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("NewCartridgeRuntimeWithManifest failed: %v", err)
	}
	handler := mustFindHandler(t, rt, standard.CapAdapterSelection)
	if handler == nil {
		t.Fatal("CartridgeRuntime must auto-register adapter selection handler")
	}
}

// TEST1283: Custom adapter selection Op overrides the default
func Test1283_adapter_selection_custom_override(t *testing.T) {
	identity, err := cap.IdentityCap()
	require.NoError(t, err)
	manifest := createTestManifest("TestCartridge", "1.0.0", "Test", []*cap.Cap{identity})
	rt, err := NewCartridgeRuntimeWithManifest(manifest)
	if err != nil {
		t.Fatalf("NewCartridgeRuntimeWithManifest failed: %v", err)
	}

	// Verify default is registered
	if mustFindHandler(t, rt, standard.CapAdapterSelection) == nil {
		t.Fatal("Default adapter selection handler must be registered")
	}

	// Override with custom handler
	customHandler := func(input <-chan Frame, output StreamEmitter, peer PeerInvoker) error {
		for range input {
		}
		return nil
	}
	rt.Register(standard.CapAdapterSelection, customHandler)

	// Must still find a handler (the custom one)
	if mustFindHandler(t, rt, standard.CapAdapterSelection) == nil {
		t.Fatal("Custom adapter selection handler must be findable after override")
	}
}

// extractStreamsFromFrames simulates the cartridge-side stream extraction
// (like collect_streams does): walk frames, CBOR-decode each CHUNK payload
// into raw bytes, and aggregate per stream. Returns FindStream-shaped slice.
func extractStreamsFromFrames(t *testing.T, frames []Frame) []struct {
	MediaUrn string
	Data     []byte
} {
	t.Helper()
	type stream struct {
		media string
		data  []byte
	}
	var streams []stream
	active := make(map[string]int)

	for i := range frames {
		f := &frames[i]
		switch f.FrameType {
		case FrameTypeStreamStart:
			sid := ""
			if f.StreamId != nil {
				sid = *f.StreamId
			}
			media := ""
			if f.MediaUrn != nil {
				media = *f.MediaUrn
			}
			idx := len(streams)
			streams = append(streams, stream{media: media})
			active[sid] = idx
		case FrameTypeChunk:
			sid := ""
			if f.StreamId != nil {
				sid = *f.StreamId
			}
			if idx, ok := active[sid]; ok && f.Payload != nil {
				decoded, err := DecodeChunkPayload(f.Payload)
				if err != nil {
					t.Fatalf("CHUNK payload must be valid CBOR: %v", err)
				}
				streams[idx].data = append(streams[idx].data, decoded...)
			}
		}
	}

	result := make([]struct {
		MediaUrn string
		Data     []byte
	}, len(streams))
	for i, s := range streams {
		result[i].MediaUrn = s.media
		result[i].Data = s.data
	}
	return result
}

// TEST675: build_request_frames with full media URN preserves it in STREAM_START frame
func Test675_build_request_frames_preserves_media_urn_in_stream_start(t *testing.T) {
	fullUrn := "media:enc=utf8;fmt=json;llm-generation-request;record"
	arg := cap.NewCapArgumentValue(fullUrn, []byte("{\"prompt\":\"test\"}"))
	rid := NewMessageIdRandom()
	frames := BuildRequestFrames(rid, "cap:test", []cap.CapArgumentValue{arg}, 32768)

	// Find the STREAM_START frame
	var streamStart *Frame
	for i := range frames {
		if frames[i].FrameType == FrameTypeStreamStart {
			streamStart = &frames[i]
			break
		}
	}
	if streamStart == nil {
		t.Fatal("Must have STREAM_START frame")
	}

	if streamStart.MediaUrn == nil || *streamStart.MediaUrn != fullUrn {
		t.Fatalf("STREAM_START must carry the exact media URN from CapArgumentValue, got %v", streamStart.MediaUrn)
	}
}

// TEST676: Full round-trip: build_request_frames → extract streams → find_stream succeeds
func Test676_build_request_frames_round_trip_find_stream_succeeds(t *testing.T) {
	fullUrn := "media:enc=utf8;fmt=json;llm-generation-request;record"
	payload := []byte("{\"prompt\":\"hello\",\"model_spec\":\"test\"}")
	arg := cap.NewCapArgumentValue(fullUrn, payload)
	rid := NewMessageIdRandom()
	frames := BuildRequestFrames(rid, "cap:test", []cap.CapArgumentValue{arg}, 32768)

	streams := extractStreamsFromFrames(t, frames)

	// Now find_stream should succeed with the full URN
	found, err := FindStream(streams, fullUrn)
	if err != nil {
		t.Fatalf("FindStream error: %v", err)
	}
	if found == nil {
		t.Fatal("find_stream must find the stream by full media URN")
	}
	if !bytes.Equal(found, payload) {
		t.Fatalf("Round-tripped bytes must match original: got %q want %q", found, payload)
	}
}

// TEST677: build_request_frames with BASE URN → find_stream with FULL URN FAILS This documents the root cause of the cartridge_client.rs bug: sender used "media:llm-generation-request" (base), receiver looked for "media:enc=utf8;fmt=json;llm-generation-request;record" (full). is_equivalent requires exact tag set match, so base != full.
func Test677_base_urn_does_not_match_full_urn_in_find_stream(t *testing.T) {
	// Sender uses BASE URN (the bug)
	baseUrn := "media:llm-generation-request"
	fullUrn := "media:enc=utf8;fmt=json;llm-generation-request;record"
	arg := cap.NewCapArgumentValue(baseUrn, []byte("{}"))
	rid := NewMessageIdRandom()
	frames := BuildRequestFrames(rid, "cap:test", []cap.CapArgumentValue{arg}, 32768)

	streams := extractStreamsFromFrames(t, frames)

	// STREAM_START carries the base URN
	if streams[0].MediaUrn != baseUrn {
		t.Fatalf("expected base URN %q, got %q", baseUrn, streams[0].MediaUrn)
	}

	// find_stream with FULL URN must FAIL — base URN is not equivalent to full URN
	found, _ := FindStream(streams, fullUrn)
	if found != nil {
		t.Fatalf("Base URN %q must NOT match full URN %q — is_equivalent requires exact tag set", baseUrn, fullUrn)
	}
}

// TEST478: CartridgeRuntime auto-registers identity and discard handlers on construction
func Test478_auto_registers_identity_handler(t *testing.T) {
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// Identity handler must be registered at exact CAP_IDENTITY URN
	if mustFindHandler(t, runtime, standard.CapIdentity) == nil {
		t.Fatal("CartridgeRuntime must auto-register identity handler")
	}

	// Discard handler must be registered at exact CAP_DISCARD URN
	if mustFindHandler(t, runtime, standard.CapDiscard) == nil {
		t.Fatal("CartridgeRuntime must auto-register discard handler")
	}

	// Standard handlers must NOT match arbitrary specific requests
	// (request is pattern, registered cap is instance — broad caps don't
	// satisfy specific patterns).
	if mustFindHandler(t, runtime, `cap:in="media:void";nonexistent;out="media:void"`) != nil {
		t.Fatal("Standard handlers must not catch arbitrary specific requests")
	}
}

// TEST479: Custom identity Op overrides auto-registered default
func Test479_custom_identity_overrides_default(t *testing.T) {
	runtime, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("Failed to create runtime: %v", err)
	}

	// Auto-registered identity handler must exist
	if mustFindHandler(t, runtime, standard.CapIdentity) == nil {
		t.Fatal("Auto-registered identity must exist before override")
	}

	// Count handlers before override
	runtime.mu.RLock()
	handlersBefore := len(runtime.handlers)
	runtime.mu.RUnlock()

	// Override identity with a custom handler (always fails when invoked, to
	// prove it's the custom one).
	runtime.Register(standard.CapIdentity, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		for range frames {
		}
		return fmt.Errorf("custom identity")
	})

	// Handler count must not change (an equivalent registration replaces, doesn't add).
	runtime.mu.RLock()
	handlersAfter := len(runtime.handlers)
	runtime.mu.RUnlock()
	if handlersAfter != handlersBefore {
		t.Errorf("Overriding identity must replace, not add: before=%d after=%d", handlersBefore, handlersAfter)
	}

	// The handler at CAP_IDENTITY must still be findable.
	if mustFindHandler(t, runtime, standard.CapIdentity) == nil {
		t.Fatal("Identity handler must be findable after override")
	}

	// Discard was NOT affected by the override.
	if mustFindHandler(t, runtime, standard.CapDiscard) == nil {
		t.Fatal("Discard handler must still be present after overriding identity")
	}
}

// TEST6757: Of handlers that rank alike for a request, the first registered serves, in
// every runtime; an equivalent registration replaces, and an unparsable one is refused
func Test6757_handler_ties_go_to_first_registered(t *testing.T) {
	noop := func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error { return nil }
	canonical := func(s string) string {
		u, err := urn.NewCapUrnFromString(s)
		require.NoError(t, err)
		return u.String()
	}
	x := canonical("cap:op;x=a")
	y := canonical("cap:op;y=b")

	for _, order := range [][2]string{{x, y}, {y, x}} {
		for i := 0; i < 64; i++ {
			rt, err := NewCartridgeRuntimeWithManifest(definedCaps(order[0], order[1]))
			require.NoError(t, err)
			rt.Register(order[0], noop)
			rt.Register(order[1], noop)
			handler, pattern, err := rt.FindHandlerWithPattern("cap:op")
			require.NoError(t, err)
			require.NotNil(t, handler, "both handlers serve cap:op")
			require.Equal(t, order[0], pattern, "the first registered of two alike handlers must serve")
		}
	}

	rt, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	before := len(rt.handlers)
	rt.Register("cap:op;x=a", noop)
	rt.Register("cap:x=a;op", noop)
	require.Equal(t, before+1, len(rt.handlers), "two spellings of one cap must be one entry")

	require.Panics(t, func() { rt.Register("cap:op;x=", noop) }, "an unparsable cap must be refused when registered")

	_, _, err = rt.FindHandlerWithPattern("op;x=a")
	require.Error(t, err, "an unparsable request must be reported, not read as no handler")
}

// =========================================================================
// Stream Abstractions Tests (input frame streams, output emitter)
//
// The Go mirror models a cartridge's input as a <-chan Frame carrying
// STREAM_START / CHUNK(s) / STREAM_END groups (one per argument) followed
// by a terminal END, and models output through the StreamEmitter that
// writes those same frame types. These tests port the Rust InputStream /
// InputPackage / OutputStream behaviour onto that frame model.
// =========================================================================

// chunkFramesForStream builds the STREAM_START → CHUNK(s) → STREAM_END frame
// group for a single named stream. Each chunk value is CBOR-encoded exactly
// as the wire carries it. No END frame — callers concatenate groups then
// append a single END.
func chunkFramesForStream(requestID MessageId, streamID, mediaUrn string, chunkValues []interface{}) []Frame {
	frames := []Frame{*NewStreamStart(requestID, streamID, mediaUrn, nil)}
	for i, v := range chunkValues {
		cborValue, err := cborlib.Marshal(v)
		if err != nil {
			panic(fmt.Sprintf("failed to encode chunk: %v", err))
		}
		checksum := ComputeChecksum(cborValue)
		frames = append(frames, *NewChunk(requestID, streamID, uint64(i), cborValue, uint64(i), checksum))
	}
	frames = append(frames, *NewStreamEnd(requestID, streamID, uint64(len(chunkValues))))
	return frames
}

// singleStreamFrames builds the full frame slice (one stream group + END)
// for a one-argument request, the exact shape a handler receives.
func singleStreamFrames(mediaUrn string, chunkValues []interface{}) []Frame {
	requestID := NewMessageIdDefault()
	frames := chunkFramesForStream(requestID, "arg-0", mediaUrn, chunkValues)
	return append(frames, *NewEnd(requestID, nil))
}

// TEST529: InputStream recv yields chunks in order
func Test529_input_stream_recv_order(t *testing.T) {
	chunks := []interface{}{[]byte("chunk1"), []byte("chunk2"), []byte("chunk3")}
	frames := singleStreamFrames("media:test", chunks)

	var collected [][]byte
	for i := range frames {
		if frames[i].FrameType != FrameTypeChunk {
			continue
		}
		decoded, err := DecodeChunkPayload(frames[i].Payload)
		if err != nil {
			t.Fatalf("CHUNK must decode: %v", err)
		}
		collected = append(collected, decoded)
	}
	if len(collected) != 3 {
		t.Fatalf("Expected 3 chunks, got %d", len(collected))
	}
	if string(collected[0]) != "chunk1" || string(collected[1]) != "chunk2" || string(collected[2]) != "chunk3" {
		t.Errorf("Chunks out of order: %q %q %q", collected[0], collected[1], collected[2])
	}
}

// TEST530: InputStream::collect_bytes concatenates byte chunks
func Test530_input_stream_collect_bytes(t *testing.T) {
	chunks := []interface{}{[]byte("hello"), []byte(" "), []byte("world")}
	frames := singleStreamFrames("media:", chunks)

	streams := extractStreamsFromFrames(t, frames)
	if len(streams) != 1 {
		t.Fatalf("Expected 1 stream, got %d", len(streams))
	}
	if string(streams[0].Data) != "hello world" {
		t.Errorf("Expected 'hello world', got %q", string(streams[0].Data))
	}
}

// TEST531: InputStream::collect_bytes handles text chunks
func Test531_input_stream_collect_bytes_text(t *testing.T) {
	chunks := []interface{}{"hello", " world"}
	frames := singleStreamFrames("media:text", chunks)

	streams := extractStreamsFromFrames(t, frames)
	if len(streams) != 1 {
		t.Fatalf("Expected 1 stream, got %d", len(streams))
	}
	if string(streams[0].Data) != "hello world" {
		t.Errorf("Expected 'hello world', got %q", string(streams[0].Data))
	}
}

// TEST532: InputStream empty stream produces empty bytes
func Test532_input_stream_empty(t *testing.T) {
	frames := singleStreamFrames("media:void", []interface{}{})

	streams := extractStreamsFromFrames(t, frames)
	if len(streams) != 1 {
		t.Fatalf("Expected 1 (empty) stream, got %d", len(streams))
	}
	if len(streams[0].Data) != 0 {
		t.Errorf("Expected empty bytes, got %d bytes", len(streams[0].Data))
	}
}

// TEST533: InputStream propagates errors
func Test533_input_stream_error_propagation(t *testing.T) {
	// A CHUNK whose checksum does not match its payload is a corrupted stream;
	// the integrity check (the same VerifyChunkChecksum the runtime applies on
	// every incoming CHUNK) must surface it as an error rather than silently
	// accept it.
	requestID := NewMessageIdDefault()
	goodValue, _ := cborlib.Marshal([]byte("data"))
	badValue, _ := cborlib.Marshal([]byte("more"))
	frames := []Frame{
		*NewStreamStart(requestID, "arg-0", "media:test", nil),
		*NewChunk(requestID, "arg-0", 0, goodValue, 0, ComputeChecksum(goodValue)),
		// Corrupt chunk: checksum deliberately wrong.
		*NewChunk(requestID, "arg-0", 1, badValue, 1, ComputeChecksum(badValue)+1),
		*NewStreamEnd(requestID, "arg-0", 2),
		*NewEnd(requestID, nil),
	}

	sawError := false
	for i := range frames {
		if frames[i].FrameType == FrameTypeChunk {
			if err := VerifyChunkChecksum(&frames[i]); err != nil {
				sawError = true
			}
		}
	}
	if !sawError {
		t.Fatal("error must propagate from corrupted chunk")
	}
}

// TEST534: InputStream::media_urn returns correct URN
func Test534_input_stream_media_urn(t *testing.T) {
	frames := singleStreamFrames("media:ext=png;image", []interface{}{[]byte("data")})

	var streamStartUrn string
	found := false
	for i := range frames {
		if frames[i].FrameType == FrameTypeStreamStart {
			if frames[i].MediaUrn != nil {
				streamStartUrn = *frames[i].MediaUrn
				found = true
			}
		}
	}
	if !found {
		t.Fatal("must have STREAM_START carrying media URN")
	}
	if streamStartUrn != "media:ext=png;image" {
		t.Errorf("Expected 'media:ext=png;image', got %q", streamStartUrn)
	}
}

// TEST535: InputPackage recv yields streams
func Test535_input_package_iteration(t *testing.T) {
	requestID := NewMessageIdDefault()
	var frames []Frame
	for i := 0; i < 3; i++ {
		group := chunkFramesForStream(requestID,
			fmt.Sprintf("arg-%d", i),
			fmt.Sprintf("media:stream%d", i),
			[]interface{}{[]byte(fmt.Sprintf("stream%d", i))})
		frames = append(frames, group...)
	}
	frames = append(frames, *NewEnd(requestID, nil))

	streams := extractStreamsFromFrames(t, frames)
	if len(streams) != 3 {
		t.Fatalf("must yield 3 streams, got %d", len(streams))
	}
	for i, s := range streams {
		expected := fmt.Sprintf("media:stream%d", i)
		if s.MediaUrn != expected {
			t.Errorf("stream %d: expected media %q, got %q", i, expected, s.MediaUrn)
		}
	}
}

// TEST536: InputPackage::collect_all_bytes aggregates all streams
func Test536_input_package_collect_all_bytes(t *testing.T) {
	requestID := NewMessageIdDefault()
	var frames []Frame
	frames = append(frames, chunkFramesForStream(requestID, "arg-0", "media:s1", []interface{}{[]byte("hello")})...)
	frames = append(frames, chunkFramesForStream(requestID, "arg-1", "media:s2", []interface{}{[]byte(" world")})...)
	frames = append(frames, *NewEnd(requestID, nil))

	streams := extractStreamsFromFrames(t, frames)
	var allBytes []byte
	for _, s := range streams {
		allBytes = append(allBytes, s.Data...)
	}
	if string(allBytes) != "hello world" {
		t.Errorf("Expected 'hello world', got %q", string(allBytes))
	}
}

// TEST537: InputPackage empty package produces empty bytes
func Test537_input_package_empty(t *testing.T) {
	requestID := NewMessageIdDefault()
	frames := []Frame{*NewEnd(requestID, nil)}

	streams := extractStreamsFromFrames(t, frames)
	var allBytes []byte
	for _, s := range streams {
		allBytes = append(allBytes, s.Data...)
	}
	if len(allBytes) != 0 {
		t.Errorf("empty package must produce empty bytes, got %d", len(allBytes))
	}
}

// TEST538: InputPackage propagates stream errors
func Test538_input_package_error_propagation(t *testing.T) {
	// A multi-stream input where the second stream carries a corrupted chunk:
	// draining the package via the integrity-checking collector must fail.
	requestID := NewMessageIdDefault()
	ch := make(chan Frame, 16)
	good, _ := cborlib.Marshal([]byte("data"))
	// Good stream.
	ch <- *NewStreamStart(requestID, "arg-0", "media:good", nil)
	ch <- *NewChunk(requestID, "arg-0", 0, good, 0, ComputeChecksum(good))
	ch <- *NewStreamEnd(requestID, "arg-0", 1)
	// Bad stream: corrupted checksum.
	bad, _ := cborlib.Marshal([]byte("oops"))
	ch <- *NewStreamStart(requestID, "arg-1", "media:bad", nil)
	ch <- *NewChunk(requestID, "arg-1", 0, bad, 0, ComputeChecksum(bad)+7)
	ch <- *NewStreamEnd(requestID, "arg-1", 1)
	ch <- *NewEnd(requestID, nil)
	close(ch)

	sawError := false
	for frame := range ch {
		if frame.FrameType == FrameTypeChunk {
			if err := VerifyChunkChecksum(&frame); err != nil {
				sawError = true
			}
		}
	}
	if !sawError {
		t.Fatal("error must propagate from the corrupted stream")
	}
}

// finishAsOnlyOutput ends a request whose one required output, a single
// value, is `emitter`, as the runtime does when the handler has returned: the
// stream the handler wrote to is closed, and then the request. A handler that
// wrote nothing to it fails the test, as it fails the request.
func finishAsOnlyOutput(t *testing.T, writer *syncFrameWriter, emitter *threadSafeEmitter) {
	t.Helper()
	outputs := &responseOutputs{main: responseOutput{required: true, stream: emitter}}
	if err := outputs.finish(); err != nil {
		t.Fatalf("ending the response stream: %v", err)
	}
	if err := writer.WriteFrame(emitter.endFrame()); err != nil {
		t.Fatalf("writing END: %v", err)
	}
}

// outputEmitterCapture wires a threadSafeEmitter to an in-memory buffer and
// reads the frames it produced back out. This is the Go OutputStream: it
// sends STREAM_START on first emit, CHUNK(s) per emit, and the runtime sends
// STREAM_END + END when the handler returns.
func outputEmitterCapture(t *testing.T, streamID, mediaUrn string, maxChunk int, emit func(e *threadSafeEmitter)) []Frame {
	t.Helper()
	var buf bytes.Buffer
	writer := NewFrameWriter(&buf)
	syncWriter := newSyncFrameWriter(writer, NewDropCounters(), NewStragglerCounters())
	emitter := newThreadSafeEmitter(syncWriter, NewMessageIdRandom(), nil, streamID, mediaUrn, maxChunk, nil, 0)
	emit(emitter)
	finishAsOnlyOutput(t, syncWriter, emitter)

	reader := NewFrameReader(bytes.NewReader(buf.Bytes()))
	var frames []Frame
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			break
		}
		frames = append(frames, *frame)
	}
	return frames
}

// TEST8126: DeriveResponseMedia — the response label is the effect
// inference over the declared input, per effect value; an unparseable
// cap URN fails hard instead of falling back.
func Test8126_derive_response_media_per_effect(t *testing.T) {
	m, err := DeriveResponseMedia(`cap:extract;in="media:document;ext=pdf";out="media:record"`)
	if err != nil {
		t.Fatalf("effect=declared derivation must succeed: %v", err)
	}
	if m != "media:record" {
		t.Errorf("effect=declared derives the declared out=, got %q", m)
	}

	m, err = DeriveResponseMedia(`cap:decimate-sequence;effect=none;in="media:ext=png;image";out="media:image"`)
	if err != nil {
		t.Fatalf("effect=none derivation must succeed: %v", err)
	}
	if m != "media:ext=png;image" {
		t.Errorf("effect=none derives the declared in=, got %q", m)
	}

	m, err = DeriveResponseMedia(`cap:convert;effect=patch;in="media:ext=jpeg;image";out="media:ext=png;image"`)
	if err != nil {
		t.Fatalf("effect=patch derivation must succeed: %v", err)
	}
	if m != "media:ext=png;image" {
		t.Errorf("effect=patch derives the patched declared in=, got %q", m)
	}

	if _, err = DeriveResponseMedia("not-a-cap-urn"); err == nil {
		t.Error("an unparseable cap URN is a broken declaration: hard error expected")
	}
}

func Test539_output_stream_sends_stream_start(t *testing.T) {
	frames := outputEmitterCapture(t, "stream-1", "media:test", 256000, func(e *threadSafeEmitter) {
		if err := e.EmitCbor([]byte("test")); err != nil {
			t.Fatalf("emit must succeed: %v", err)
		}
	})

	if len(frames) < 1 {
		t.Fatal("must send at least STREAM_START")
	}
	if frames[0].FrameType != FrameTypeStreamStart {
		t.Errorf("first frame must be STREAM_START, got %v", frames[0].FrameType)
	}
	if frames[0].StreamId == nil || *frames[0].StreamId != "stream-1" {
		t.Errorf("STREAM_START must carry stream_id 'stream-1', got %v", frames[0].StreamId)
	}
}

// TEST540: OutputStream::close sends STREAM_END with correct chunk_count
func Test540_output_stream_close_sends_stream_end(t *testing.T) {
	// Three small rapid emissions COALESCE into one CHUNK (scalar-stream
	// chunk boundaries are non-semantic), flushed by Finalize BEFORE the
	// STREAM_END that promises the count — coalescing must be lossless and
	// order-preserving, and the count must match what actually shipped.
	frames := outputEmitterCapture(t, "stream-1", "media:test", 256000, func(e *threadSafeEmitter) {
		_ = e.EmitCbor([]byte("chunk1"))
		_ = e.EmitCbor([]byte("chunk2"))
		_ = e.EmitCbor([]byte("chunk3"))
	})

	var chunks []*Frame
	var streamEnd *Frame
	streamEndIdx, lastChunkIdx := -1, -1
	for i := range frames {
		switch frames[i].FrameType {
		case FrameTypeChunk:
			chunks = append(chunks, &frames[i])
			lastChunkIdx = i
		case FrameTypeStreamEnd:
			if streamEnd == nil {
				streamEnd = &frames[i]
				streamEndIdx = i
			}
		}
	}
	if len(chunks) != 1 {
		t.Fatalf("small rapid emissions coalesce into one chunk, got %d", len(chunks))
	}
	var decoded []byte
	if err := cborlib.Unmarshal(chunks[0].Payload, &decoded); err != nil {
		t.Fatalf("coalesced chunk must be one CBOR Bytes value: %v", err)
	}
	if string(decoded) != "chunk1chunk2chunk3" {
		t.Fatalf("coalescing is lossless and order-preserving, got %q", decoded)
	}
	if streamEnd == nil {
		t.Fatal("must have STREAM_END")
	}
	if streamEnd.ChunkCount == nil || *streamEnd.ChunkCount != 1 {
		t.Errorf("STREAM_END promises the COALESCED chunk count (1), got %v", streamEnd.ChunkCount)
	}
	if lastChunkIdx > streamEndIdx {
		t.Errorf("the flushed tail ships BEFORE STREAM_END")
	}
}

// TEST7189: An array emitted after bytes still in the coalescing buffer does
// not overtake them: the bytes ship first, then the array's elements, each its
// own chunk, and STREAM_END counts all three.
func Test7189_array_emission_is_an_ordering_barrier(t *testing.T) {
	frames := outputEmitterCapture(t, "stream-1", "media:test", 256000, func(e *threadSafeEmitter) {
		_ = e.EmitCbor([]byte("abc"))
		_ = e.EmitCbor([]interface{}{1, 2})
	})
	var payloads []interface{}
	var streamEnd *Frame
	for i := range frames {
		switch frames[i].FrameType {
		case FrameTypeChunk:
			var value interface{}
			if err := cborlib.Unmarshal(frames[i].Payload, &value); err != nil {
				t.Fatalf("a chunk payload is one CBOR value: %v", err)
			}
			payloads = append(payloads, value)
		case FrameTypeStreamEnd:
			streamEnd = &frames[i]
		}
	}
	if len(payloads) != 3 {
		t.Fatalf("the bytes, then two element chunks, got %#v", payloads)
	}
	if b, ok := payloads[0].([]byte); !ok || string(b) != "abc" {
		t.Fatalf("the buffered bytes ship first, got %#v", payloads)
	}
	if payloads[1] != uint64(1) || payloads[2] != uint64(2) {
		t.Fatalf("then the array's elements, got %#v", payloads)
	}
	if streamEnd == nil || streamEnd.ChunkCount == nil || *streamEnd.ChunkCount != 3 {
		t.Fatalf("STREAM_END counts all three chunks, got %v", streamEnd)
	}
}

// TEST8119: the coalescing AGE bound — an emission arriving after the
// buffer's oldest byte crossed CoalesceMaxAge flushes the accumulated batch,
// so steady token emission lags the wire by at most one write-gap; the tail
// emitted after that flush ships with Finalize. Nothing is lost, order is
// preserved, and the frame count is the batch count, not the emission count.
func Test8119_coalesce_age_bound_flushes_on_next_write(t *testing.T) {
	frames := outputEmitterCapture(t, "stream-1", "media:enc=utf8", 256000, func(e *threadSafeEmitter) {
		_ = e.EmitCbor([]byte("ab"))
		_ = e.EmitCbor([]byte("cd"))
		// Cross the age bound, then emit again: THIS emission must flush all
		// three fragments as one chunk.
		time.Sleep(CoalesceMaxAge + 10*time.Millisecond)
		_ = e.EmitCbor([]byte("ef"))
		// A fresh fragment after the flush stays buffered until Finalize.
		_ = e.EmitCbor([]byte("gh"))
	})

	var chunks []*Frame
	for i := range frames {
		if frames[i].FrameType == FrameTypeChunk {
			chunks = append(chunks, &frames[i])
		}
	}
	if len(chunks) != 2 {
		t.Fatalf("one age-flushed batch + one Finalize-flushed tail — never one frame per emission; got %d", len(chunks))
	}
	var first, second []byte
	if err := cborlib.Unmarshal(chunks[0].Payload, &first); err != nil {
		t.Fatalf("first chunk decodes: %v", err)
	}
	if err := cborlib.Unmarshal(chunks[1].Payload, &second); err != nil {
		t.Fatalf("second chunk decodes: %v", err)
	}
	if string(first) != "abcdef" || string(second) != "gh" {
		t.Fatalf("lossless order-preserving batches, got %q and %q", first, second)
	}
}

// TEST8120: a non-Bytes emission is an ordering BARRIER — buffered bytes
// ship first, then the barrier value, and Finalize flushes the tail. The
// STREAM_END promises the coalesced count.
func Test8120_non_bytes_emission_barriers_coalesced_bytes(t *testing.T) {
	frames := outputEmitterCapture(t, "stream-1", "media:enc=utf8", 256000, func(e *threadSafeEmitter) {
		_ = e.EmitCbor([]byte("tok1"))
		_ = e.EmitCbor([]byte("tok2"))
		_ = e.EmitCbor(uint64(7))
		_ = e.EmitCbor([]byte("tok3"))
	})

	var chunks []*Frame
	streamEndIdx, lastChunkIdx := -1, -1
	var streamEnd *Frame
	for i := range frames {
		switch frames[i].FrameType {
		case FrameTypeChunk:
			chunks = append(chunks, &frames[i])
			lastChunkIdx = i
		case FrameTypeStreamEnd:
			if streamEnd == nil {
				streamEnd = &frames[i]
				streamEndIdx = i
			}
		}
	}
	if len(chunks) != 3 {
		t.Fatalf("batch, barrier value, Finalize-flushed tail; got %d", len(chunks))
	}
	var batch []byte
	if err := cborlib.Unmarshal(chunks[0].Payload, &batch); err != nil || string(batch) != "tok1tok2" {
		t.Fatalf("buffered bytes ship FIRST as one batch, got %q (err %v)", batch, err)
	}
	var barrier uint64
	if err := cborlib.Unmarshal(chunks[1].Payload, &barrier); err != nil || barrier != 7 {
		t.Fatalf("barrier value ships after the batch, got %d (err %v)", barrier, err)
	}
	var tail []byte
	if err := cborlib.Unmarshal(chunks[2].Payload, &tail); err != nil || string(tail) != "tok3" {
		t.Fatalf("tail flushes with Finalize, got %q (err %v)", tail, err)
	}
	if streamEnd == nil || streamEnd.ChunkCount == nil || *streamEnd.ChunkCount != 3 {
		t.Fatalf("STREAM_END promises the coalesced count (3), got %+v", streamEnd)
	}
	if lastChunkIdx > streamEndIdx {
		t.Fatalf("tail ships before STREAM_END")
	}
}

// TEST541: OutputStream chunks large data correctly
func Test541_output_stream_chunks_large_data(t *testing.T) {
	// 250 bytes with a 100-byte max chunk → 3 chunks (100, 100, 50).
	largeData := make([]byte, 250)
	for i := range largeData {
		largeData[i] = 0xAA
	}
	frames := outputEmitterCapture(t, "stream-1", "media:", 100, func(e *threadSafeEmitter) {
		if err := e.EmitCbor(largeData); err != nil {
			t.Fatalf("emit must succeed: %v", err)
		}
	})

	chunkCount := 0
	for i := range frames {
		if frames[i].FrameType == FrameTypeChunk {
			chunkCount++
		}
	}
	if chunkCount < 3 {
		t.Errorf("large data must be chunked (got %d chunks)", chunkCount)
	}
}

// TEST542: OutputStream empty stream sends STREAM_START and STREAM_END only
func Test542_output_stream_empty(t *testing.T) {
	frames := outputEmitterCapture(t, "stream-1", "media:void", 256000, func(e *threadSafeEmitter) {
		// Open the stream and emit nothing.
		if err := e.startDeclared(false); err != nil {
			t.Fatalf("start must succeed: %v", err)
		}
	})

	sawStart, sawEnd := false, false
	chunkCount := 0
	for i := range frames {
		switch frames[i].FrameType {
		case FrameTypeStreamStart:
			sawStart = true
		case FrameTypeStreamEnd:
			sawEnd = true
		case FrameTypeChunk:
			chunkCount++
		}
	}
	if !sawStart {
		t.Error("empty stream must still send STREAM_START")
	}
	if !sawEnd {
		t.Error("empty stream must send STREAM_END")
	}
	if chunkCount != 0 {
		t.Errorf("empty stream must have zero chunks, got %d", chunkCount)
	}
}

// =============================================================================
// Protocol v4 parity: credit-based output, input demux credit window, writer
// terminal gate, counted drops, END-carried final progress, concurrency
// capacity. Ported from the Rust reference's cartridge_runtime.rs `#[cfg(test)]`
// module and the Swift/ObjC mirror's CartridgeRuntimeTests — numbered tests
// assert the SAME behavior as those references; a few are Go-only (no shared
// number) because they validate functionality this mirror did not have before
// this port (pool-chain admission, OutputStream::finish).
// =============================================================================

// decodeWireFrames decodes every length-prefixed frame from a captured wire
// buffer (mirrors the Rust tests' decode_wire helper).
func decodeWireFrames(t *testing.T, buf []byte) []Frame {
	t.Helper()
	reader := NewFrameReader(bytes.NewReader(buf))
	var frames []Frame
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			break
		}
		frames = append(frames, *frame)
	}
	return frames
}

func f64Ptr(v float64) *float64 { return &v }

// TEST7020: A flow frame reaching the writer after the flow's END has been
// written is suppressed as a benign counted straggler (never a drop) — END
// is the last flow frame on the wire.
func Test7020_writer_gate_suppresses_post_terminal_stragglers(t *testing.T) {
	rid := NewMessageIdRandom()
	var buf bytes.Buffer
	drops := NewDropCounters()
	stragglers := NewStragglerCounters()
	w := newSyncFrameWriter(NewFrameWriter(&buf), drops, stragglers)

	// In-order: chunk, END — both written.
	payload := []byte{1, 2, 3}
	checksum := ComputeChecksum(payload)
	chunk := NewChunk(rid, "s1", 0, payload, 0, checksum)
	if err := w.WriteFrame(chunk); err != nil {
		t.Fatalf("chunk write must succeed: %v", err)
	}
	end := EndOkWith(rid, nil, f64Ptr(1.0), nil)
	if err := w.WriteFrame(end); err != nil {
		t.Fatalf("end write must succeed: %v", err)
	}

	// The detached-sender race: a straggler progress LOG enqueued after the
	// handler returned reaches the writer after END. Dropped + counted, not
	// an error the caller must handle differently.
	straggler := NewProgress(rid, 1.0, "late keepalive")
	if err := w.WriteFrame(straggler); err != nil {
		t.Fatalf("straggler suppression must not surface as a write error: %v", err)
	}
	if got := stragglers.Get(FrameTypeLog); got != 1 {
		t.Errorf("expected 1 benign straggler (log), got %d", got)
	}
	if got := drops.Total(); got != 0 {
		t.Errorf("benign stragglers must never count as drops, got %d", got)
	}

	frames := decodeWireFrames(t, buf.Bytes())
	if len(frames) != 2 {
		t.Fatalf("straggler must not reach the wire, got %d frames", len(frames))
	}
	if frames[0].FrameType != FrameTypeChunk {
		t.Errorf("frame 0 must be CHUNK, got %v", frames[0].FrameType)
	}
	if frames[1].FrameType != FrameTypeEnd {
		t.Errorf("frame 1 must be END, got %v", frames[1].FrameType)
	}
	if frames[len(frames)-1].FrameType != FrameTypeEnd {
		t.Error("END must be the last flow frame on the wire (L4)")
	}
	if frames[0].Seq != 0 || frames[1].Seq != 1 {
		t.Errorf("seq must be contiguous, got %d, %d", frames[0].Seq, frames[1].Seq)
	}
}

// TEST7021: The writer gate is precise — flow frames before END are written,
// non-flow frames (heartbeat, credit) still pass after a flow's terminal, and
// only that flow is gated.
func Test7021_writer_gate_precision(t *testing.T) {
	ridA := NewMessageIdFromUint(1)
	ridB := NewMessageIdFromUint(2)
	var buf bytes.Buffer
	drops := NewDropCounters()
	stragglers := NewStragglerCounters()
	w := newSyncFrameWriter(NewFrameWriter(&buf), drops, stragglers)

	// Progress before END is written (the gate never over-drops).
	if err := w.WriteFrame(NewProgress(ridA, 0.5, "halfway")); err != nil {
		t.Fatalf("progress write must succeed: %v", err)
	}
	if err := w.WriteFrame(EndOk(ridA, nil)); err != nil {
		t.Fatalf("end write must succeed: %v", err)
	}

	// Non-flow frames for the terminated flow still pass (heartbeats and
	// credit must never be blocked by data-flow termination).
	if err := w.WriteFrame(NewHeartbeat(ridA)); err != nil {
		t.Fatalf("heartbeat write must succeed: %v", err)
	}
	streamID := "s1"
	if err := w.WriteFrame(NewCredit(ridA, &streamID, 4, CreditDirectionResponse)); err != nil {
		t.Fatalf("credit write must succeed: %v", err)
	}

	// A different flow is untouched by A's terminal.
	if err := w.WriteFrame(NewProgress(ridB, 0.1, "other request")); err != nil {
		t.Fatalf("progress for a different flow must succeed: %v", err)
	}

	// But a flow frame for A is gated — suppressed as a benign straggler.
	if err := w.WriteFrame(NewLog(ridA, "info", AttributionClassInternal, "late", nil)); err != nil {
		t.Fatalf("straggler suppression must not surface as a write error: %v", err)
	}

	frames := decodeWireFrames(t, buf.Bytes())
	wantTypes := []FrameType{FrameTypeLog, FrameTypeEnd, FrameTypeHeartbeat, FrameTypeCredit, FrameTypeLog}
	if len(frames) != len(wantTypes) {
		t.Fatalf("expected %d frames on the wire, got %d", len(wantTypes), len(frames))
	}
	for i, want := range wantTypes {
		if frames[i].FrameType != want {
			t.Errorf("frame %d: expected %v, got %v", i, want, frames[i].FrameType)
		}
	}
	if got := stragglers.Get(FrameTypeLog); got != 1 {
		t.Errorf("expected 1 benign straggler (log), got %d", got)
	}
	if got := drops.Total(); got != 0 {
		t.Errorf("benign stragglers must never count as drops, got %d", got)
	}
}

// failingWriter is an io.Writer that starts healthy and can be switched to
// always fail, simulating a dead output connection (broken pipe / host gone).
type failingWriter struct{ fail bool }

func (f *failingWriter) Write(p []byte) (int, error) {
	if f.fail {
		return 0, fmt.Errorf("broken pipe")
	}
	return len(p), nil
}

// TEST7027: A frame sent through the writer whose sink is gone is a counted
// channel_closed drop, never a silent loss.
func Test7027_channel_closed_sends_are_counted(t *testing.T) {
	fw := &failingWriter{}
	drops := NewDropCounters()
	w := newSyncFrameWriter(NewFrameWriter(fw), drops, NewStragglerCounters())

	frame := NewProgress(NewMessageIdRandom(), 0.4, "working")

	// Sink alive: send succeeds, nothing counted.
	if err := w.WriteFrame(frame); err != nil {
		t.Fatalf("open sink accepts frames: %v", err)
	}
	if got := drops.Get(DropReasonChannelClosed); got != 0 {
		t.Fatalf("expected 0 channel_closed drops before failure, got %d", got)
	}

	// Sink dead: send fails AND the drop is counted.
	fw.fail = true
	if err := w.WriteFrame(frame); err == nil {
		t.Fatal("dead sink must return an error")
	}
	if got := drops.Get(DropReasonChannelClosed); got != 1 {
		t.Errorf("expected 1 channel_closed drop, got %d", got)
	}
	if err := w.WriteFrame(frame); err == nil {
		t.Fatal("dead sink must keep erroring")
	}
	if got := drops.Get(DropReasonChannelClosed); got != 2 {
		t.Errorf("every dropped frame increments exactly once (L8), got %d", got)
	}
}

// TEST7086: The runtime's counters keep the two categories apart — benign
// writer-gate stragglers land in the straggler counters (named by frame
// type), a closed-sink send is a genuine drop — each counted exactly once,
// and neither pollutes the other (L8/L4).
func Test7086_drop_snapshot_matches_induced_drops(t *testing.T) {
	drops := NewDropCounters()
	stragglers := NewStragglerCounters()
	rid := NewMessageIdRandom()

	// Source 1: benign post-terminal stragglers at the writer gate (two).
	var buf bytes.Buffer
	w := newSyncFrameWriter(NewFrameWriter(&buf), drops, stragglers)
	if err := w.WriteFrame(EndOk(rid, nil)); err != nil {
		t.Fatalf("end write must succeed: %v", err)
	}
	for i := 0; i < 2; i++ {
		if err := w.WriteFrame(NewProgress(rid, 1.0, "straggler")); err != nil {
			t.Fatalf("straggler suppression must not surface as a write error: %v", err)
		}
	}

	// Source 2: closed-sink send (one genuine drop).
	fw := &failingWriter{fail: true}
	w2 := newSyncFrameWriter(NewFrameWriter(fw), drops, NewStragglerCounters())
	_ = w2.WriteFrame(NewLog(rid, "info", AttributionClassInternal, "dead sink", nil))

	stragglerSnap := stragglers.Snapshot()
	if stragglerSnap.Total != 2 {
		t.Errorf("expected each benign straggler counted exactly once (L4), total=%d", stragglerSnap.Total)
	}
	if got := stragglerSnap.ByFrameType["log"]; got != 2 {
		t.Errorf("expected 2 log stragglers in snapshot, got %d", got)
	}

	snap := drops.Snapshot()
	if snap.Total != 1 {
		t.Errorf("expected each genuine drop counted exactly once (L8), total=%d", snap.Total)
	}
	if got := snap.ByReason["channel_closed"]; got != 1 {
		t.Errorf("expected 1 channel_closed drop in snapshot, got %d", got)
	}
	if got := snap.ByReasonFrameType["channel_closed"]["log"]; got != 1 {
		t.Errorf("the drop must be named by frame type, got %d", got)
	}
	if _, has := snap.ByReason["post_terminal"]; has {
		t.Error("benign stragglers never appear among drops")
	}
}

// safeWireBuf is a mutex-guarded byte sink for tests that read captured wire
// bytes concurrently with a credit-gated sender goroutine still writing.
type safeWireBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *safeWireBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *safeWireBuf) Bytes() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]byte, s.buf.Len())
	copy(out, s.buf.Bytes())
	return out
}

// TEST7050: A credited sender emits exactly its window of chunks then stalls
// until a CREDIT grant arrives — observed on the captured wire bytes.
func Test7050_sender_stalls_at_window_and_resumes_on_grant(t *testing.T) {
	buf := &safeWireBuf{}
	w := newSyncFrameWriter(NewFrameWriter(buf), NewDropCounters(), NewStragglerCounters())
	router := NewCreditRouter()
	rid := NewMessageIdRandom()

	// Window of 4 chunks; payload needs 6 chunks at max_chunk=4 bytes.
	emitter := newThreadSafeEmitter(w, rid, nil, "s1", "media:enc=utf8", 4, router, 4)

	data := make([]byte, 24) // 6 chunks of 4 bytes
	for i := range data {
		data[i] = byte(i)
	}
	writerDone := make(chan error, 1)
	go func() {
		writerDone <- emitter.Write(data)
	}()

	// Exactly STREAM_START + 4 chunks appear, then the sender stalls.
	time.Sleep(100 * time.Millisecond)
	got := decodeWireFrames(t, buf.Bytes())
	if len(got) == 0 || got[0].FrameType != FrameTypeStreamStart {
		t.Fatalf("first frame must be STREAM_START, got %v", got)
	}
	chunksBefore := 0
	for _, f := range got {
		if f.FrameType == FrameTypeChunk {
			chunksBefore++
		}
	}
	if chunksBefore != 4 {
		t.Fatalf("sender must stall at exactly the window, got %d chunks", chunksBefore)
	}
	select {
	case <-writerDone:
		t.Fatal("writer must be blocked on credit")
	default:
	}

	// Grant 2 → the remaining 2 chunks + STREAM_END flow; data is intact and
	// chunk indexes are contiguous (nothing lost or reordered).
	streamID := "s1"
	router.Grant(NewCredit(rid, &streamID, 2, CreditDirectionResponse))
	select {
	case err := <-writerDone:
		if err != nil {
			t.Fatalf("write must succeed after grant: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("grant must unblock the writer")
	}
	if err := emitter.writer.WriteFrame(NewStreamEnd(rid, "s1", 6)); err != nil {
		t.Fatalf("stream end must succeed: %v", err)
	}

	frames := decodeWireFrames(t, buf.Bytes())
	var indexes []uint64
	sawStreamEnd := false
	for _, f := range frames {
		if f.FrameType == FrameTypeChunk {
			indexes = append(indexes, *f.ChunkIndex)
		}
		if f.FrameType == FrameTypeStreamEnd {
			sawStreamEnd = true
		}
	}
	if len(indexes) != 6 {
		t.Fatalf("grant releases exactly the granted chunks, expected 6 total, got %d", len(indexes))
	}
	for i, idx := range indexes {
		if idx != uint64(i) {
			t.Fatalf("chunk indexes must be in order, none lost: %v", indexes)
		}
	}
	if !sawStreamEnd {
		t.Error("STREAM_END must follow the released chunks")
	}
}

// TEST7062: LOG/progress frames flow while the data window is exhausted —
// control frames are never credited.
func Test7062_log_flows_while_window_exhausted(t *testing.T) {
	buf := &safeWireBuf{}
	w := newSyncFrameWriter(NewFrameWriter(buf), NewDropCounters(), NewStragglerCounters())
	router := NewCreditRouter()
	rid := NewMessageIdRandom()

	emitter := newThreadSafeEmitter(w, rid, nil, "s1", "media:enc=utf8", 4, router, 1)
	t.Cleanup(func() { router.CloseRequest(rid, "test-cleanup") })

	// Exhaust the window (1 chunk), then block trying to send another.
	writerDone := make(chan error, 1)
	go func() {
		writerDone <- emitter.Write(make([]byte, 8)) // 2 chunks; blocks after 1
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case <-writerDone:
		t.Fatal("data sender must be stalled")
	default:
	}

	// Progress still flows — uncredited (L14): it does not go through the
	// seqMu-guarded chunk path that acquireCredit blocks on.
	emitter.Progress(0.5, "still alive")

	frames := decodeWireFrames(t, buf.Bytes())
	sawProgress := false
	for _, f := range frames {
		if f.FrameType == FrameTypeLog {
			if p, ok := f.LogProgress(); ok && p == 0.5 {
				sawProgress = true
			}
		}
	}
	if !sawProgress {
		t.Error("progress must bypass the exhausted data window")
	}
}

// TestPeerInvokerArgStreamsAreCredited: a peer call's argument stream is
// flow-controlled by the callee's consumption exactly like a handler's
// response stream (protocol v4, L14 — matches Rust PeerCall::arg's
// with_credit / PeerInvokerImpl::credit_router). peerInvokerImpl.Invoke
// registers one CreditGate per argument stream and blocks writing further
// CHUNKs once its window is exhausted; a CREDIT frame for that (rid,
// stream_id) unblocks it. Go-only — this port added credit gating to
// PeerCall/PeerInvokerImpl, which previously sent peer-argument chunks
// unconditionally (no corresponding number in the v3 diff singles this
// gap out, since Rust/Swift never had it to begin with).
func TestPeerInvokerArgStreamsAreCredited(t *testing.T) {
	buf := &safeWireBuf{}
	w := newSyncFrameWriter(NewFrameWriter(buf), NewDropCounters(), NewStragglerCounters())
	router := NewCreditRouter()
	pending := &sync.Map{}

	// Window of 4 chunks; the argument needs 6 chunks at max_chunk=4 bytes
	// (each chunk is itself CBOR-wrapped, so max_chunk gates the RAW slice
	// size passed to Invoke below, matching peerInvokerImpl's chunking loop).
	peer := newPeerInvokerImpl(w, pending, 4, router, 4)

	argData := make([]byte, 24)
	for i := range argData {
		argData[i] = byte(i)
	}
	args := []cap.CapArgumentValue{cap.NewCapArgumentValue("media:enc=utf8", argData)}

	invokeDone := make(chan error, 1)
	go func() {
		_, err := peer.Invoke(`cap:in="media:void";peer-test;out="media:void"`, args)
		invokeDone <- err
	}()

	// Exactly REQ + STREAM_START + 4 CHUNKs appear, then the sender stalls —
	// it must not have written STREAM_END, let alone END, without a grant.
	time.Sleep(100 * time.Millisecond)
	got := decodeWireFrames(t, buf.Bytes())
	var peerRid MessageId
	var streamID string
	sawReq, sawStreamStart := false, false
	chunksBefore := 0
	for _, f := range got {
		switch f.FrameType {
		case FrameTypeReq:
			sawReq = true
			peerRid = f.Id
		case FrameTypeStreamStart:
			sawStreamStart = true
			if f.StreamId != nil {
				streamID = *f.StreamId
			}
		case FrameTypeChunk:
			chunksBefore++
		case FrameTypeStreamEnd, FrameTypeEnd:
			t.Fatalf("must not reach %v before the window is granted", f.FrameType)
		}
	}
	if !sawReq || !sawStreamStart {
		t.Fatalf("expected REQ + STREAM_START before stalling, got %v", got)
	}
	if chunksBefore != 4 {
		t.Fatalf("arg sender must stall at exactly the window, got %d chunks", chunksBefore)
	}
	select {
	case <-invokeDone:
		t.Fatal("Invoke must be blocked on the callee's credit")
	default:
	}

	// Grant 2 → the remaining 2 chunks + STREAM_END + END flow; Invoke returns.
	router.Grant(NewCredit(peerRid, &streamID, 2, CreditDirectionResponse))
	select {
	case err := <-invokeDone:
		if err != nil {
			t.Fatalf("Invoke must succeed after grant: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("grant must unblock the arg sender")
	}

	frames := decodeWireFrames(t, buf.Bytes())
	var indexes []uint64
	sawStreamEnd, sawEnd := false, false
	for _, f := range frames {
		if f.FrameType == FrameTypeChunk {
			indexes = append(indexes, *f.ChunkIndex)
		}
		if f.FrameType == FrameTypeStreamEnd {
			sawStreamEnd = true
		}
		if f.FrameType == FrameTypeEnd {
			sawEnd = true
		}
	}
	if len(indexes) != 6 {
		t.Fatalf("grant releases exactly the granted chunks, expected 6 total, got %d", len(indexes))
	}
	for i, idx := range indexes {
		if idx != uint64(i) {
			t.Fatalf("chunk indexes must be in order, none lost: %v", indexes)
		}
	}
	if !sawStreamEnd || !sawEnd {
		t.Error("STREAM_END and END must follow the released chunks")
	}
}

// testCapUrn is the "test" cap declared in testManifest, used by the
// end-to-end runCBORModeIO harness below.
const testCapUrn = `cap:in="media:void";test;out="media:void"`

// startTestCartridge starts rt.runCBORModeIO over an in-memory duplex pipe,
// performs the v3 handshake as the host (proposing initialCredit), and
// returns a writer to send frames to the cartridge, a channel of frames the
// cartridge sends back, and the negotiated limits. Registers a cleanup that
// closes the input side and waits for the runtime to exit.
func startTestCartridge(t *testing.T, rt *CartridgeRuntime, initialCredit int) (*FrameWriter, <-chan Frame, Limits) {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	done := make(chan error, 1)
	go func() {
		done <- rt.runCBORModeIO(inR, outW)
	}()

	hostWriter := NewFrameWriter(inW)
	hostReader := NewFrameReader(outR)

	hello := NewHello(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, initialCredit)
	if err := hostWriter.WriteFrame(hello); err != nil {
		t.Fatalf("failed to send HELLO: %v", err)
	}
	resp, err := hostReader.ReadFrame()
	if err != nil {
		t.Fatalf("failed to read HELLO response: %v", err)
	}
	if resp.FrameType != FrameTypeHello {
		t.Fatalf("expected HELLO response, got %v", resp.FrameType)
	}
	// A host gives its policy before it routes anything (12.2 §Policy).
	if err := hostWriter.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})); err != nil {
		t.Fatalf("failed to send POLICY: %v", err)
	}
	negotiated, err := NegotiateLimits(DefaultLimits(), Limits{
		MaxFrame:         DefaultMaxFrame,
		MaxChunk:         DefaultMaxChunk,
		MaxReorderBuffer: DefaultMaxReorderBuffer,
		InitialCredit:    initialCredit,
	})
	if err != nil {
		t.Fatalf("failed to negotiate limits: %v", err)
	}

	outFrames := make(chan Frame, 4096)
	go func() {
		defer close(outFrames)
		for {
			f, err := hostReader.ReadFrame()
			if err != nil {
				return
			}
			outFrames <- *f
		}
	}()

	t.Cleanup(func() {
		inW.Close()
		<-done
	})

	return hostWriter, outFrames, negotiated
}

// drainingHandler is a HandlerFunc that consumes every input frame and
// produces no output — used by the end-to-end harness tests below, which
// exercise the demux/dispatch machinery rather than handler output.
func drainingHandler(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
	for range frames {
	}
	return nil
}

// sendChunks writes n CBOR byte-string chunks on stream s1 of request rid,
// numbered from first.
func sendChunks(t *testing.T, hostWriter *FrameWriter, rid MessageId, first, n uint64) {
	t.Helper()
	for i := first; i < first+n; i++ {
		payload, err := cborlib.Marshal([]byte{byte(i)})
		require.NoError(t, err)
		require.NoError(t, hostWriter.WriteFrame(NewChunk(rid, "s1", i, payload, i, ComputeChecksum(payload))))
	}
}

// grantsWithin collects the CREDIT grants for stream s1 that arrive within d.
func grantsWithin(outFrames <-chan Frame, d time.Duration) []uint64 {
	var grants []uint64
	deadline := time.After(d)
	for {
		select {
		case f, ok := <-outFrames:
			if !ok {
				return grants
			}
			if f.FrameType == FrameTypeCredit && f.StreamId != nil && *f.StreamId == "s1" {
				if cc := f.CreditCount(); cc != nil {
					grants = append(grants, *cc)
				}
			}
		case <-deadline:
			return grants
		}
	}
}

// openRequest starts request rid on the test capability with one scalar
// stream s1.
func openRequest(t *testing.T, hostWriter *FrameWriter, rid MessageId) {
	t.Helper()
	require.NoError(t, hostWriter.WriteFrame(NewReq(rid, testCapUrn, nil, "application/cbor")))
	require.NoError(t, hostWriter.WriteFrame(NewStreamStart(rid, "s1", "media:enc=utf8", boolPtr(false))))
}

// TEST7063: a receiver grants what its handler has taken before it waits on
// empty input: a handler that has taken fewer chunks than half the window and
// then waits for more has had them granted back.
func Test7063_grants_flushed_before_waiting_on_empty_input(t *testing.T) {
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	rt.Register(testCapUrn, drainingHandler)
	hostWriter, outFrames, negotiated := startTestCartridge(t, rt, 8)
	require.Equal(t, 8, negotiated.InitialCredit)

	rid := NewMessageIdRandom()
	openRequest(t, hostWriter, rid)
	sendChunks(t, hostWriter, rid, 0, 3)

	grants := grantsWithin(outFrames, 2*time.Second)
	var total uint64
	for _, g := range grants {
		total += g
	}
	assert.Equal(t, uint64(3), total, "the three chunks taken are granted before the handler waits, got %v", grants)
}

// TEST8173: a request whose id is a number, as a host may send it, is answered:
// the response's streams are named without assuming the id is a UUID, where
// the runtime took the id's first eight characters and stopped with "slice
// bounds out of range" on a one-digit id.
func Test8173_a_request_with_a_numeric_id_is_answered(t *testing.T) {
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	rt.Register(testCapUrn, drainingHandler)
	hostWriter, outFrames, _ := startTestCartridge(t, rt, 8)

	rid := NewMessageIdFromUint(1)
	openRequest(t, hostWriter, rid)
	require.NoError(t, hostWriter.WriteFrame(NewStreamEnd(rid, "s1", 0)))
	require.NoError(t, hostWriter.WriteFrame(NewEnd(rid, nil)))

	deadline := time.After(5 * time.Second)
	for {
		select {
		case f, ok := <-outFrames:
			require.True(t, ok, "the cartridge closed its output before answering request 1")
			if !f.Id.Equals(rid) {
				continue
			}
			require.NotEqual(t, FrameTypeErr, f.FrameType, "request 1 was refused")
			if f.FrameType == FrameTypeEnd {
				return
			}
		case <-deadline:
			t.Fatal("request 1 was not answered with END")
		}
	}
}

// TEST7052: input credit follows the handler's reads: every chunk the handler
// takes is granted back, in grants of at most half the window, and a handler
// that takes nothing produces no grant.
func Test7052_input_grants_are_batched(t *testing.T) {
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	rt.Register(testCapUrn, drainingHandler)
	hostWriter, outFrames, negotiated := startTestCartridge(t, rt, 8)
	require.Equal(t, 8, negotiated.InitialCredit)

	rid := NewMessageIdRandom()
	openRequest(t, hostWriter, rid)
	sendChunks(t, hostWriter, rid, 0, 8)
	// The first window is taken and granted before the next one is sent.
	first := grantsWithin(outFrames, 2*time.Second)
	sendChunks(t, hostWriter, rid, 8, 8)
	second := grantsWithin(outFrames, 2*time.Second)
	var total uint64
	for _, g := range append(first, second...) {
		assert.LessOrEqual(t, g, uint64(4), "a grant is at most half the window")
		total += g
	}
	assert.Equal(t, uint64(16), total, "every chunk taken is granted back: %v %v", first, second)

	release := make(chan struct{})
	defer close(release)
	idle, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	idle.Register(testCapUrn, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		<-release
		return nil
	})
	idleWriter, idleFrames, _ := startTestCartridge(t, idle, 8)
	idleRid := NewMessageIdRandom()
	openRequest(t, idleWriter, idleRid)
	sendChunks(t, idleWriter, idleRid, 0, 8)
	assert.Empty(t, grantsWithin(idleFrames, 500*time.Millisecond), "a handler that takes nothing produces no grant")
}

// sendChunkAt writes one CBOR byte-string chunk on stream of request rid,
// saying chunk_index index.
func sendChunkAt(t *testing.T, hostWriter *FrameWriter, rid MessageId, stream string, index uint64) {
	t.Helper()
	payload, err := cborlib.Marshal([]byte{byte(index)})
	require.NoError(t, err)
	require.NoError(t, hostWriter.WriteFrame(NewChunk(rid, stream, index, payload, index, ComputeChecksum(payload))))
}

// TEST7053: a chunk received beyond the granted window is a CREDIT_VIOLATION
// error on that stream; the request goes on: another stream of the same
// request is still delivered whole, and no ERR reaches the host (L12).
func Test7053_over_window_chunk_is_credit_violation(t *testing.T) {
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	// One request runs at a time, so the request under test waits in line
	// behind a holder and its handler takes nothing until the holder ends.
	_, err = rt.manifest.WithPoolDeclarations(PoolDeclarations{Capacities: map[string]uint64{PoolAll: 1}})
	require.NoError(t, err)
	inputs := make(chan []Frame, 2)
	rt.Register(testCapUrn, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		var got []Frame
		for f := range frames {
			got = append(got, f)
		}
		inputs <- got
		return nil
	})
	hostWriter, outFrames, _ := startTestCartridge(t, rt, 2)

	holder := NewMessageIdRandom()
	require.NoError(t, hostWriter.WriteFrame(NewReq(holder, testCapUrn, nil, "application/cbor")))
	rid := NewMessageIdRandom()
	require.NoError(t, hostWriter.WriteFrame(NewReq(rid, testCapUrn, nil, "application/cbor")))
	for _, stream := range []string{"s1", "s2"} {
		require.NoError(t, hostWriter.WriteFrame(NewStreamStart(rid, stream, "media:enc=utf8", boolPtr(false))))
	}
	for i := uint64(0); i < 3; i++ {
		sendChunkAt(t, hostWriter, rid, "s1", i)
	}
	for i := uint64(0); i < 2; i++ {
		sendChunkAt(t, hostWriter, rid, "s2", i)
	}
	require.NoError(t, hostWriter.WriteFrame(NewStreamEnd(rid, "s1", 3)))
	require.NoError(t, hostWriter.WriteFrame(NewStreamEnd(rid, "s2", 2)))
	require.NoError(t, hostWriter.WriteFrame(NewEnd(rid, nil)))
	// The holder's END is read after every frame of the request under test,
	// and that request's handler starts only once the holder's has returned:
	// nothing was taken before the third chunk on s1 arrived, so no grant
	// extended the window and that chunk is a violation by construction.
	require.NoError(t, hostWriter.WriteFrame(NewEnd(holder, nil)))

	// Each handler's input is told apart by its request, never by which
	// handler started first.
	byRequest := map[string][]Frame{}
	for len(byRequest) < 2 {
		select {
		case input := <-inputs:
			require.NotEmpty(t, input, "every request's input reaches its END")
			byRequest[input[0].Id.ToString()] = input
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of the two handlers finished reading their input", len(byRequest))
		}
	}
	require.Len(t, byRequest[holder.ToString()], 1, "the holder's input is its END")
	got := byRequest[rid.ToString()]
	chunks := map[string]int{}
	ended := map[string]bool{}
	var streamErr *Frame
	sawEnd := false
	for i := range got {
		f := got[i]
		switch f.FrameType {
		case FrameTypeChunk:
			chunks[*f.StreamId]++
		case FrameTypeStreamEnd:
			ended[*f.StreamId] = true
		case FrameTypeErr:
			streamErr = &f
		case FrameTypeEnd:
			sawEnd = true
		}
	}
	require.NotNil(t, streamErr, "the violation must reach the handler, saw %v", got)
	stream, scoped := streamErr.ErrStream()
	assert.True(t, scoped, "the violation is s1's error, not the request's")
	assert.Equal(t, "s1", stream)
	assert.Equal(t, "CREDIT_VIOLATION", streamErr.ErrorCode())
	assert.Equal(t, "chunk received beyond the granted window on stream s1 (L12)", streamErr.ErrorMessage())
	assert.Equal(t, 2, chunks["s1"], "s1's chunks within the window are delivered")
	assert.False(t, ended["s1"], "the broken stream ends with its error")
	assert.Equal(t, 2, chunks["s2"], "the request goes on: s2 is delivered whole")
	assert.True(t, ended["s2"])
	assert.True(t, sawEnd, "the request reaches its END")

	deadline := time.After(3 * time.Second)
	for {
		select {
		case f, ok := <-outFrames:
			require.True(t, ok, "output closed before the request ended")
			if !f.Id.Equals(rid) {
				continue
			}
			require.NotEqual(t, FrameTypeErr, f.FrameType, "no ERR reaches the host: %s %s", f.ErrorCode(), f.ErrorMessage())
			if f.FrameType == FrameTypeEnd {
				return
			}
		case <-deadline:
			t.Fatal("the request never ended")
		}
	}
}

// responseGrants collects the Response-direction CREDIT grants for peer
// request rid that arrive within d, and their total.
func responseGrants(outFrames <-chan Frame, rid MessageId, d time.Duration) uint64 {
	var total uint64
	deadline := time.After(d)
	for {
		select {
		case f, ok := <-outFrames:
			if !ok {
				return total
			}
			if f.FrameType != FrameTypeCredit || !f.Id.Equals(rid) {
				continue
			}
			if dir := f.CreditDirectionValue(); dir == nil || *dir != CreditDirectionResponse {
				continue
			}
			if cc := f.CreditCount(); cc != nil {
				total += *cc
			}
		case <-deadline:
			return total
		}
	}
}

// TEST7202: a caller that does not read a peer's response grants nothing
// beyond the initial window; the chunks it then reads are granted back.
func Test7202_unread_peer_response_is_not_granted(t *testing.T) {
	const peerCap = `cap:in="media:void";peer-test;out="media:void"`
	release := make(chan struct{})
	read := make(chan int, 1)
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	rt.Register(testCapUrn, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		response, err := peer.Invoke(peerCap, nil)
		if err != nil {
			return err
		}
		<-release
		chunks := 0
		for f := range response {
			if f.FrameType == FrameTypeChunk {
				chunks++
			}
		}
		read <- chunks
		for range frames {
		}
		return nil
	})
	hostWriter, outFrames, _ := startTestCartridge(t, rt, 4)
	rid := NewMessageIdRandom()
	require.NoError(t, hostWriter.WriteFrame(NewReq(rid, testCapUrn, nil, "application/cbor")))
	require.NoError(t, hostWriter.WriteFrame(NewEnd(rid, nil)))

	var peerRid MessageId
	deadline := time.After(5 * time.Second)
	for found := false; !found; {
		select {
		case f, ok := <-outFrames:
			require.True(t, ok, "output closed before the peer call")
			if f.FrameType == FrameTypeReq {
				peerRid = f.Id
				found = true
			}
		case <-deadline:
			t.Fatal("the handler's peer call never arrived")
		}
	}
	require.NoError(t, hostWriter.WriteFrame(NewStreamStart(peerRid, "r", "media:enc=utf8", boolPtr(false))))
	for i := uint64(0); i < 4; i++ {
		sendChunkAt(t, hostWriter, peerRid, "r", i)
	}
	require.NoError(t, hostWriter.WriteFrame(NewStreamEnd(peerRid, "r", 4)))
	require.NoError(t, hostWriter.WriteFrame(NewEnd(peerRid, nil)))

	assert.Zero(t, responseGrants(outFrames, peerRid, 500*time.Millisecond),
		"a response nobody has read is granted nothing beyond the initial window")
	close(release)
	assert.Equal(t, uint64(4), responseGrants(outFrames, peerRid, 2*time.Second),
		"the chunks the caller reads are granted back")
	select {
	case n := <-read:
		assert.Equal(t, 4, n, "the caller reads the whole response")
	case <-time.After(2 * time.Second):
		t.Fatal("the caller never finished reading the response")
	}
}

// TEST8214: when the host's frames end with a request's input still open,
// the request is cut short: its handler sees its frames stop without their
// END, and the runtime returns rather than waiting for input that will never
// come.
func Test8214_input_cut_short_when_the_host_frames_end(t *testing.T) {
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	sawEnd := make(chan bool, 1)
	rt.Register(testCapUrn, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		ended := false
		for f := range frames {
			if f.FrameType == FrameTypeEnd {
				ended = true
			}
		}
		sawEnd <- ended
		return nil
	})
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	done := make(chan error, 1)
	go func() { done <- rt.runCBORModeIO(inR, outW) }()
	hostWriter := NewFrameWriter(inW)
	hostReader := NewFrameReader(outR)
	require.NoError(t, hostWriter.WriteFrame(NewHello(DefaultMaxFrame, DefaultMaxChunk, DefaultMaxReorderBuffer, DefaultInitialCredit)))
	hello, err := hostReader.ReadFrame()
	require.NoError(t, err)
	require.Equal(t, FrameTypeHello, hello.FrameType)
	require.NoError(t, hostWriter.WriteFrame(NewPolicyFrame(HostPolicy{Network: NetworkPolicyFull})))
	go func() { _, _ = io.Copy(io.Discard, outR) }()

	rid := NewMessageIdRandom()
	openRequest(t, hostWriter, rid)
	sendChunks(t, hostWriter, rid, 0, 1)
	require.NoError(t, inW.Close())

	select {
	case ended := <-sawEnd:
		assert.False(t, ended, "the handler's input stops without its END")
	case <-time.After(5 * time.Second):
		t.Fatal("the handler's input must end when the host's frames do")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the runtime must return once the host's frames end")
	}
}

// TEST8215: a reader is handed its flow's END only once everything it took
// before it has been granted, so a handler that returns on its input's END —
// and so has its request's END sent — never overtakes the grant for the last
// chunks it read.
func Test8215_what_was_taken_is_granted_before_the_end_is_handed_over(t *testing.T) {
	var mu sync.Mutex
	var events []string
	record := func(event string) {
		mu.Lock()
		events = append(events, event)
		mu.Unlock()
	}
	taken := 0
	readerHasEnd := make(chan struct{})
	frames := newUnboundedFrameChanWith(
		func(f Frame) {
			if f.FrameType == FrameTypeChunk {
				mu.Lock()
				taken++
				mu.Unlock()
			}
		},
		func() {
			mu.Lock()
			n := taken
			taken = 0
			mu.Unlock()
			if n == 0 {
				return
			}
			// A grant made once the reader has its END comes after it
			// whatever the scheduling: wait until the reader shows it has END,
			// or until it plainly cannot, being held for this grant.
			select {
			case <-readerHasEnd:
			case <-time.After(200 * time.Millisecond):
			}
			record(fmt.Sprintf("granted %d", n))
		},
	)
	rid := NewMessageIdRandom()
	// Everything is queued before the reader starts, so the queue never runs
	// dry before END: only the end of the flow can bring the grant.
	for i := uint64(0); i < 2; i++ {
		payload, err := cborlib.Marshal([]byte{byte(i)})
		require.NoError(t, err)
		frames.Send(*NewChunk(rid, "s", i, payload, i, ComputeChecksum(payload)))
	}
	frames.Send(*NewEnd(rid, nil))
	frames.Close()

	for f := range frames.Chan() {
		if f.FrameType == FrameTypeEnd {
			record("reader has END")
			close(readerHasEnd)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"granted 2", "reader has END"}, events)
}

// orderBreach sends request rid's stream s1 with one chunk per index given,
// then STREAM_END saying count and END, and returns the ERR the host is sent
// for it and the number of chunks the handler was given.
func orderBreach(t *testing.T, indices []uint64, count uint64) (*Frame, int) {
	t.Helper()
	delivered := make(chan int, 1)
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	require.NoError(t, err)
	rt.Register(testCapUrn, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		n := 0
		for f := range frames {
			if f.FrameType == FrameTypeChunk {
				n++
			}
		}
		delivered <- n
		return nil
	})
	hostWriter, outFrames, _ := startTestCartridge(t, rt, 8)
	rid := NewMessageIdRandom()
	openRequest(t, hostWriter, rid)
	for _, i := range indices {
		sendChunkAt(t, hostWriter, rid, "s1", i)
	}
	require.NoError(t, hostWriter.WriteFrame(NewStreamEnd(rid, "s1", count)))
	require.NoError(t, hostWriter.WriteFrame(NewEnd(rid, nil)))

	deadline := time.After(5 * time.Second)
	for {
		select {
		case f, ok := <-outFrames:
			require.True(t, ok, "output closed before the breach was reported")
			if f.FrameType == FrameTypeErr && f.Id.Equals(rid) {
				select {
				case n := <-delivered:
					return &f, n
				case <-time.After(5 * time.Second):
					t.Fatal("the handler's input never ended")
				}
			}
		case <-deadline:
			t.Fatal("the breach must be refused with an ERR")
		}
	}
}

// TEST7191: a request stream whose CHUNKs carry chunk_index 0 then 2 is a
// protocol error naming the chunk out of place, the stream, and the index
// expected and the one received; only the chunk in place reaches the handler.
func Test7191_chunk_out_of_place_is_a_protocol_error(t *testing.T) {
	errFrame, delivered := orderBreach(t, []uint64{0, 2}, 2)
	assert.Equal(t, "PROTOCOL_ERROR", errFrame.ErrorCode())
	assert.Contains(t, errFrame.ErrorMessage(), "chunk out of place on stream s1: expected 1, got 2")
	assert.Equal(t, 1, delivered, "only the chunk in place is delivered")
}

// TEST7192: a stream of two CHUNKs ended by a STREAM_END whose chunk_count is
// 3 is a protocol error naming the count wrong: sent 2, said 3.
func Test7192_chunk_count_wrong_is_a_protocol_error(t *testing.T) {
	errFrame, _ := orderBreach(t, []uint64{0, 1}, 3)
	assert.Equal(t, "PROTOCOL_ERROR", errFrame.ErrorCode())
	assert.Contains(t, errFrame.ErrorMessage(), "chunk count wrong on stream s1: sent 2, said 3")
}

// TestPoolCapacityQueuesRequestsBeyondLimit: with the `all` pool declared
// at capacity 1 (see pools.go), a second request arriving while the first
// is still running is queued (LOG level="queued") instead of dispatched;
// once the first finishes, the queued request is dequeued (LOG
// level="dequeued") and runs. Go-only — validates the pool-chain admission
// gate this mirror shares with the Rust reference.
func TestPoolCapacityQueuesRequestsBeyondLimit(t *testing.T) {
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("failed to create runtime: %v", err)
	}
	if rt.manifest == nil {
		t.Fatal("test manifest must parse")
	}
	if _, err := rt.manifest.WithPoolDeclarations(PoolDeclarations{
		Capacities: map[string]uint64{PoolAll: 1},
	}); err != nil {
		t.Fatalf("pool declarations must validate: %v", err)
	}

	release := make(chan struct{}, 2)
	rt.Register(testCapUrn, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		for range frames {
		}
		<-release
		return nil
	})

	hostWriter, outFrames, _ := startTestCartridge(t, rt, DefaultInitialCredit)

	sendEmptyRequest := func(rid MessageId) {
		t.Helper()
		if err := hostWriter.WriteFrame(NewReq(rid, testCapUrn, nil, "application/cbor")); err != nil {
			t.Fatalf("REQ: %v", err)
		}
		if err := hostWriter.WriteFrame(NewEnd(rid, nil)); err != nil {
			t.Fatalf("END: %v", err)
		}
	}

	rid1 := NewMessageIdRandom()
	rid2 := NewMessageIdRandom()
	sendEmptyRequest(rid1)
	// Give the runtime a moment to dispatch rid1 immediately (capacity 1,
	// nothing else running) before rid2 arrives, so rid2 deterministically
	// finds the slot occupied.
	time.Sleep(50 * time.Millisecond)
	sendEmptyRequest(rid2)

	waitFor := func(pred func(f Frame) bool, what string) Frame {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case f, ok := <-outFrames:
				if !ok {
					t.Fatalf("output closed waiting for %s", what)
				}
				if pred(f) {
					return f
				}
			case <-deadline:
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}

	queuedLog := waitFor(func(f Frame) bool {
		return f.FrameType == FrameTypeLog && f.Id.Equals(rid2) && f.LogLevel() == "queued"
	}, "queued LOG for rid2")
	if !strings.Contains(queuedLog.LogMessage(), "queued") {
		t.Errorf("queued LOG message should mention queueing, got %q", queuedLog.LogMessage())
	}

	// Release rid1's handler — it must finish before rid2 is ever dequeued
	// (capacity 1 is never exceeded).
	release <- struct{}{}
	waitFor(func(f Frame) bool { return f.FrameType == FrameTypeEnd && f.Id.Equals(rid1) }, "END for rid1")
	waitFor(func(f Frame) bool {
		return f.FrameType == FrameTypeLog && f.Id.Equals(rid2) && f.LogLevel() == "dequeued"
	}, "dequeued LOG for rid2")

	release <- struct{}{}
	waitFor(func(f Frame) bool { return f.FrameType == FrameTypeEnd && f.Id.Equals(rid2) }, "END for rid2")
}

// TestOutputStreamFinishSetsEndFinalProgress: OutputStream.Finish declares the
// terminal status delivered in the END frame's terminal metadata (protocol
// v3, L3/L5). Go-only — validates StreamEmitter.Finish / Frame.FinalProgress
// wiring added by this port (the shared Rust/Swift behavior these mirror is
// exercised structurally by TEST7020's use of EndOkWith above).
func TestOutputStreamFinishSetsEndFinalProgress(t *testing.T) {
	frames := outputEmitterCapture(t, "stream-1", "media:test", 256000, func(e *threadSafeEmitter) {
		if err := e.EmitCbor([]byte("hi")); err != nil {
			t.Fatalf("emit must succeed: %v", err)
		}
		e.Finish(0.75, "almost done")
	})

	var end *Frame
	for i := range frames {
		if frames[i].FrameType == FrameTypeEnd {
			end = &frames[i]
		}
	}
	if end == nil {
		t.Fatal("must send END")
	}
	progress := end.FinalProgress()
	if progress == nil || *progress != 0.75 {
		t.Errorf("expected final progress 0.75, got %v", progress)
	}
	message := end.FinalMessage()
	if message == nil || *message != "almost done" {
		t.Errorf("expected final message 'almost done', got %v", message)
	}
}

// TestOutputStreamDefaultFinalProgressIsOne: without a Finish() call, a
// successful END reads as final progress 1.0 (the documented default).
func TestOutputStreamDefaultFinalProgressIsOne(t *testing.T) {
	frames := outputEmitterCapture(t, "stream-1", "media:test", 256000, func(e *threadSafeEmitter) {
		if err := e.EmitCbor([]byte("hi")); err != nil {
			t.Fatalf("emit must succeed: %v", err)
		}
	})

	var end *Frame
	for i := range frames {
		if frames[i].FrameType == FrameTypeEnd {
			end = &frames[i]
		}
	}
	if end == nil {
		t.Fatal("must send END")
	}
	progress := end.FinalProgress()
	if progress == nil || *progress != 1.0 {
		t.Errorf("expected default final progress 1.0, got %v", progress)
	}
}

// recordingEmitter captures the side-channel calls a forwarding collector makes,
// so a test can assert WHAT was forwarded rather than merely that nothing blew
// up. The data-path methods are unused by forwarding and fail loudly if called,
// because a forwarding collector writing to the output stream would be a defect.
type recordingEmitter struct {
	progress []recordedProgress
	logs     []recordedLog
}

type recordedProgress struct {
	value   float32
	message string
}

type recordedLog struct {
	level   string
	class   AttributionClass
	message string
	argUrn  *string
}

func (e *recordingEmitter) StartUnbounded(isSequence bool) error { panic("not used by forwarding") }
func (e *recordingEmitter) Label(mediaUrn string) error          { panic("not used by forwarding") }
func (e *recordingEmitter) EmitCbor(value interface{}) error     { panic("not used by forwarding") }
func (e *recordingEmitter) Write(data []byte) error              { panic("not used by forwarding") }
func (e *recordingEmitter) EmitListItem(value interface{}) error { panic("not used by forwarding") }
func (e *recordingEmitter) Finish(progress float32, message string) {
	panic("not used by forwarding")
}
func (e *recordingEmitter) EmitLog(level string, class AttributionClass, message string, argUrn *string) {
	e.logs = append(e.logs, recordedLog{level: level, class: class, message: message, argUrn: argUrn})
}
func (e *recordingEmitter) Progress(progress float32, message string) error {
	e.progress = append(e.progress, recordedProgress{value: progress, message: message})
	return nil
}

// TEST7118: finite peer collection preserves source diagnostics instead of
// consuming them as data or dropping them. Progress is mapped into the caller's
// range and argument attribution survives byte-for-byte.
func Test7118_collect_bytes_forwarding_preserves_peer_side_channels(t *testing.T) {
	reqId := NewMessageIdRandom()
	rawCh := make(chan Frame, 10)

	rawCh <- *NewProgress(reqId, 0.5, "halfway")
	argUrn := "media:model-spec"
	rawCh <- *NewLog(reqId, "warn", AttributionClassResource, "cache pressure", &argUrn)

	rawCh <- *NewStreamStart(reqId, "s1", "media:test", nil)
	payload, err := cborlib.Marshal("payload")
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	rawCh <- *NewChunk(reqId, "s1", 0, payload, 0, ComputeChecksum(payload))
	rawCh <- *NewStreamEnd(reqId, "s1", 1)
	rawCh <- *NewEnd(reqId, nil)
	close(rawCh)

	emitter := &recordingEmitter{}
	bytes, err := DemuxPeerResponse(rawCh).CollectBytesForwarding(emitter, 0.2, 0.4)
	if err != nil {
		t.Fatalf("forwarding collection failed: %v", err)
	}
	if string(bytes) != "payload" {
		t.Fatalf("expected data \"payload\", got %q", string(bytes))
	}

	if len(emitter.progress) != 1 {
		t.Fatalf("expected exactly one forwarded progress, got %d", len(emitter.progress))
	}
	// 0.2 + 0.5*0.4 = 0.4 — the peer's midpoint mapped into the caller's slice.
	if emitter.progress[0].value < 0.399 || emitter.progress[0].value > 0.401 {
		t.Fatalf("expected progress 0.4, got %v", emitter.progress[0].value)
	}
	if emitter.progress[0].message != "halfway" {
		t.Fatalf("expected message \"halfway\", got %q", emitter.progress[0].message)
	}

	if len(emitter.logs) != 1 {
		t.Fatalf("expected exactly one forwarded diagnostic, got %d", len(emitter.logs))
	}
	if emitter.logs[0].class != AttributionClassResource {
		t.Fatalf("the SOURCE's attribution class must survive, got %v", emitter.logs[0].class)
	}
	if emitter.logs[0].argUrn == nil || *emitter.logs[0].argUrn != "media:model-spec" {
		t.Fatalf("argument attribution must survive, got %v", emitter.logs[0].argUrn)
	}
}

// TEST1949: a peer progress LOG with no numeric value FAILS HARD. Forwarding
// must not silently drop it or substitute a value — a malformed frame is an
// emitter defect and must surface as one, which is exactly the failure the
// engine raises for the same frame.
func Test1949_peer_progress_without_numeric_value_fails_hard(t *testing.T) {
	reqId := NewMessageIdRandom()
	rawCh := make(chan Frame, 4)

	// level="progress" with no `progress` key — malformed at the emitter.
	malformed := NewFrame(FrameTypeLog, reqId)
	malformed.Meta = map[string]interface{}{
		"level":   "progress",
		"message": "no number here",
	}
	rawCh <- *malformed
	close(rawCh)

	emitter := &recordingEmitter{}
	_, err := DemuxPeerResponse(rawCh).CollectBytesForwarding(emitter, 0.0, 1.0)
	if err == nil {
		t.Fatal("a progress LOG without a numeric value must fail, not pass silently")
	}
	if !strings.Contains(err.Error(), "progress") {
		t.Fatalf("the failure must name the missing progress value: %v", err)
	}
	if len(emitter.progress) != 0 || len(emitter.logs) != 0 {
		t.Fatal("no frame may be emitted from a malformed peer frame")
	}
}

// =============================================================================
// Concurrency pools (see pools.go) — shared-range TEST numbers with the
// Rust reference (TEST1527–TEST1531).
// =============================================================================

const poolTestCapA = "cap:pool-a"
const poolTestCapB = "cap:pool-b"

func poolTestRequest(pattern string) *liveHandlerRequest {
	return &liveHandlerRequest{
		requestID: NewMessageIdRandom(),
		capUrn:    pattern,
		pattern:   pattern,
	}
}

// admittedOnArrival is a request for pattern arriving: whether it was
// admitted at once.
func admittedOnArrival(pools *runtimePools, pattern string) bool {
	admitted, _ := pools.arrive(poolTestRequest(pattern))
	return admitted
}

// queuedOnArrival is a request for pattern arriving that must wait: its
// position in line.
func queuedOnArrival(t *testing.T, pools *runtimePools, pattern string) int {
	t.Helper()
	admitted, position := pools.arrive(poolTestRequest(pattern))
	if admitted {
		t.Fatalf("a request for '%s' was admitted, not queued", pattern)
	}
	return position
}

// TEST1527: runtimePools materializes one singleton per registered
// pattern, every declared shared pool, and `all` — and a declaration
// referencing a cap no handler serves is a hard cartridge-author error,
// never a silently ignored name.
func Test1527_runtime_pools_materialization_and_declaration_resolution(t *testing.T) {
	pools, err := newRuntimePools(
		[]string{poolTestCapA, poolTestCapB},
		&PoolDeclarations{
			Pools:      map[string][]string{"gpu": {poolTestCapA, poolTestCapB}},
			Capacities: map[string]uint64{"gpu": 1},
		},
	)
	if err != nil {
		t.Fatalf("valid declarations must materialize: %v", err)
	}
	snapshot := pools.snapshot()
	if len(snapshot) != 4 {
		t.Fatalf("two singletons + gpu + all, got %d", len(snapshot))
	}
	if snapshot["gpu"].Declared != 1 || len(snapshot["gpu"].Caps) != 2 {
		t.Fatalf("gpu pool wrong: %+v", snapshot["gpu"])
	}
	wantChain := []string{poolTestCapA, "gpu", PoolAll}
	gotChain := pools.chain(poolTestCapA)
	for i := range wantChain {
		if gotChain[i] != wantChain[i] {
			t.Fatalf("chain mismatch: got %v want %v", gotChain, wantChain)
		}
	}

	_, err = newRuntimePools(
		[]string{poolTestCapA},
		&PoolDeclarations{Pools: map[string][]string{"gpu": {"cap:ghost"}}},
	)
	if err == nil || !strings.Contains(err.Error(), "cap:ghost") {
		t.Fatalf("a declaration cap with no registered handler must refuse, naming it: %v", err)
	}
}

// TEST1528: singleton queues are ISOLATED — saturating one cap queues its
// requests without touching a sibling cap's admission, and a release
// admits the queued request.
func Test1528_singleton_queue_isolation(t *testing.T) {
	pools, err := newRuntimePools(
		[]string{poolTestCapA, poolTestCapB},
		&PoolDeclarations{Capacities: map[string]uint64{poolTestCapA: 1}},
	)
	if err != nil {
		t.Fatalf("valid declarations must materialize: %v", err)
	}
	if !admittedOnArrival(pools, poolTestCapA) {
		t.Fatal("first dispatch admits")
	}
	if position := queuedOnArrival(t, pools, poolTestCapA); position != 1 {
		t.Fatalf("singleton capacity 1 is full; queue position is 1-based for the LOG, got %d", position)
	}
	if !admittedOnArrival(pools, poolTestCapB) {
		t.Fatal("a saturated sibling must not block this cap")
	}
	if pools.admitNext() != nil {
		t.Fatal("nothing is admissible while the singleton is full")
	}
	pools.release(poolTestCapA)
	admitted := pools.admitNext()
	if admitted == nil || admitted.pattern != poolTestCapA {
		t.Fatal("the release must admit the queued request")
	}
}

// TEST1529: admission across a shared pool's members on release is
// arrival-ordered by the GLOBAL ticket — never cap-biased.
func Test1529_shared_pool_release_admits_in_global_arrival_order(t *testing.T) {
	pools, err := newRuntimePools(
		[]string{poolTestCapA, poolTestCapB},
		&PoolDeclarations{
			Pools:      map[string][]string{"gpu": {poolTestCapA, poolTestCapB}},
			Capacities: map[string]uint64{"gpu": 1},
		},
	)
	if err != nil {
		t.Fatalf("valid declarations must materialize: %v", err)
	}
	if !admittedOnArrival(pools, poolTestCapA) {
		t.Fatal("gpu slot taken")
	}
	// B arrives before A — the order of arrival must be remembered even
	// though "cap:pool-a" sorts first.
	if position := queuedOnArrival(t, pools, poolTestCapB); position != 1 {
		t.Fatalf("first in its cap's line, got %d", position)
	}
	if position := queuedOnArrival(t, pools, poolTestCapA); position != 1 {
		t.Fatalf("a position is among the requests waiting on the same cap, got %d", position)
	}
	pools.release(poolTestCapA)
	first := pools.admitNext()
	if first == nil || first.pattern != poolTestCapB {
		t.Fatal("arrival order, not cap order")
	}
	if pools.admitNext() != nil {
		t.Fatal("gpu capacity 1 admits exactly one")
	}
}

// TEST1530: the operator's desired batch applies atomically — one unknown
// pool refuses the WHOLE batch (nothing half-applied), a valid batch
// rewrites `configured` and admission follows immediately.
func Test1530_apply_desired_is_atomic_and_immediate(t *testing.T) {
	pools, err := newRuntimePools(
		[]string{poolTestCapA},
		&PoolDeclarations{Capacities: map[string]uint64{poolTestCapA: 1}},
	)
	if err != nil {
		t.Fatalf("valid declarations must materialize: %v", err)
	}
	if err := pools.applyDesired(map[string]uint64{poolTestCapA: 3, "ghost": 1}); err == nil || !strings.Contains(err.Error(), "ghost") {
		t.Fatalf("an unknown pool must refuse the batch, naming it: %v", err)
	}
	if pools.snapshot()[poolTestCapA].Configured != 1 {
		t.Fatal("a refused batch must apply NOTHING")
	}
	if err := pools.applyDesired(map[string]uint64{poolTestCapA: 2}); err != nil {
		t.Fatalf("valid batch applies: %v", err)
	}
	if !admittedOnArrival(pools, poolTestCapA) || !admittedOnArrival(pools, poolTestCapA) {
		t.Fatal("raise admits immediately")
	}
	if admittedOnArrival(pools, poolTestCapA) {
		t.Fatal("raised bound still bounds")
	}
}

// TEST1531: `available` is the cartridge's self-report — effective =
// min(configured, available) — and the snapshot counts a waiter on its
// own singleton AND on every chain pool actually blocking it.
func Test1531_available_self_report_and_snapshot_queued_attribution(t *testing.T) {
	pools, err := newRuntimePools(
		[]string{poolTestCapA, poolTestCapB},
		&PoolDeclarations{
			Pools:      map[string][]string{"gpu": {poolTestCapA, poolTestCapB}},
			Capacities: map[string]uint64{"gpu": 2},
		},
	)
	if err != nil {
		t.Fatalf("valid declarations must materialize: %v", err)
	}
	// Self-limit gpu to 1 (model loading): effective = min(2, 1) = 1.
	if err := pools.setAvailable("gpu", 1); err != nil {
		t.Fatalf("gpu is a declared pool: %v", err)
	}
	if !admittedOnArrival(pools, poolTestCapA) {
		t.Fatal("first admit")
	}
	// The self-report must bound admission below configured.
	queuedOnArrival(t, pools, poolTestCapB)

	snapshot := pools.snapshot()
	if snapshot["gpu"].Available == nil || *snapshot["gpu"].Available != 1 {
		t.Fatalf("gpu self-report must surface: %+v", snapshot["gpu"])
	}
	if snapshot[poolTestCapB].Queued != 1 {
		t.Fatal("a waiter always counts on its own singleton")
	}
	if snapshot["gpu"].Queued != 1 {
		t.Fatal("the full shared pool is the blocker and must own the queued count")
	}
	if snapshot[PoolAll].Queued != 0 {
		t.Fatal("an unlimited chain pool blocks nobody")
	}

	if err := pools.setAvailable("gpu", 0); err != nil {
		t.Fatalf("gpu is a declared pool: %v", err)
	}
	if lifted := pools.admitNext(); lifted == nil || lifted.pattern != poolTestCapB {
		t.Fatal("clearing the self-limit (0 = unlimited) restores min(configured, inf) = 2: the request it held back goes")
	}
	if err := pools.setAvailable("cap:ghost", 1); err == nil || !strings.Contains(err.Error(), "cap:ghost") {
		t.Fatalf("self-report on an unknown pool must refuse, naming it: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Reading piped stdin.
//
// Every stdin test above hands buildPayloadFromCLI a stdinData argument
// directly, which is why the reader that PRODUCES it went wrong unnoticed: it
// read stdin on a goroutine and gave up after 100ms, calling that "no stdin
// data". Whether a cartridge saw its input therefore depended on whether the
// producer got its first bytes out inside a tenth of a second.
//
// A local `echo` always wins that race, so it passed constantly under test and
// would drop the input of any slower producer — a large file, a pipe fed by
// another program, a loaded machine. That is the worst way for a race to
// behave: invisible where it is tested and silent where it is not.
//
// These replace os.Stdin with a real pipe, including one that is deliberately
// slow, so the race is reproduced rather than reasoned about.
// ---------------------------------------------------------------------------

// withStdin points os.Stdin at a pipe fed by `write`, and restores it after.
func withStdin(t *testing.T, write func(w *os.File)) ([]byte, error) {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("cannot make a pipe: %v", err)
	}
	saved := os.Stdin
	os.Stdin = reader
	t.Cleanup(func() {
		os.Stdin = saved
		reader.Close()
	})
	go func() {
		write(writer)
		writer.Close()
	}()
	runtime := &CartridgeRuntime{}
	return runtime.readStdinIfAvailable()
}

// Test11871_PipedStdinIsRead: input that arrives at once is read.
func Test11871_PipedStdinIsRead(t *testing.T) {
	data, err := withStdin(t, func(w *os.File) {
		w.WriteString("I love this")
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(data) != "I love this" {
		t.Fatalf("got %q, want %q", data, "I love this")
	}
}

// Test11872_SlowProducerIsNotDropped: input that takes longer than the old
// 100ms window is still read.
//
// The regression guard. With the timeout in place this returns nil and the cap
// then refuses with a required argument missing that the caller supplied — the
// exact failure, from the exact cause, with nothing platform-specific about it.
func Test11872_SlowProducerIsNotDropped(t *testing.T) {
	data, err := withStdin(t, func(w *os.File) {
		// Comfortably past the window that used to be treated as "no data",
		// and short enough that the suite does not notice.
		time.Sleep(300 * time.Millisecond)
		w.WriteString("worth waiting for")
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(data) != "worth waiting for" {
		t.Fatalf(
			"a producer slower than 100ms had its input dropped: got %q. "+
				"Readiness is not the question — a redirected stdin is input, "+
				"however long it takes to arrive.",
			data,
		)
	}
}

// Test11873_AnEmptyPipeIsNoInput: `cartridge < /dev/null` supplied nothing.
//
// Returning an empty slice would fill a required argument with emptiness and
// carry the cap past the check that exists to catch exactly that.
func Test11873_AnEmptyPipeIsNoInput(t *testing.T) {
	data, err := withStdin(t, func(w *os.File) {})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if data != nil {
		t.Fatalf("an empty pipe is no input, got %q", data)
	}
}

// TEST351: frames cut short before their END are an error, not input that
// finished. A cancel closes the request's frame channel, and every reader of it
// took the closed channel for the end of the input: a handler saw its input end
// normally and answered with whatever part had arrived. A peer response cut
// short the same way read as a complete response.
func Test351_frames_cut_short_are_an_error(t *testing.T) {
	rid := NewMessageIdRandom()
	payload, err := cborlib.Marshal([]byte("part"))
	if err != nil {
		t.Fatal(err)
	}
	chunk := *NewChunk(rid, "arg0", 0, payload, 0, ComputeChecksum(payload))
	start := *NewStreamStart(rid, "arg0", "media:enc=utf8", boolPtr(false))
	feed := func(frames ...Frame) <-chan Frame {
		ch := make(chan Frame, len(frames))
		for _, f := range frames {
			ch <- f
		}
		close(ch)
		return ch
	}
	cut := []Frame{start, chunk}
	whole := []Frame{start, chunk, *NewStreamEnd(rid, "arg0", 1), *NewEnd(rid, nil)}

	readers := map[string]func(<-chan Frame) error{
		"CollectStreams":        func(c <-chan Frame) error { _, err := CollectStreams(c); return err },
		"CollectAllArgs":        func(c <-chan Frame) error { _, err := CollectAllArgs(c); return err },
		"CollectFirstArg":       func(c <-chan Frame) error { _, err := CollectFirstArg(c); return err },
		"CollectArgsByMediaUrn": func(c <-chan Frame) error { _, err := CollectArgsByMediaUrn(c, "media:enc=utf8"); return err },
		"CollectPeerResponse":   func(c <-chan Frame) error { _, err := CollectPeerResponse(c); return err },
	}
	for name, read := range readers {
		if err := read(feed(cut...)); !errors.Is(err, ErrAbandoned) {
			t.Errorf("%s: input cut short must be ErrAbandoned, got %v", name, err)
		}
		if err := read(feed(whole...)); err != nil {
			t.Errorf("%s: input that reached its END is complete, got %v", name, err)
		}
	}
	// The first stream ended, but the request did not.
	if _, err := CollectFirstArg(feed(start, chunk, *NewStreamEnd(rid, "arg0", 1))); !errors.Is(err, ErrAbandoned) {
		t.Errorf("CollectFirstArg: a request without its END is cut short even after the first stream ended, got %v", err)
	}

	// A peer response, closed before its END.
	response := DemuxPeerResponse(feed(start, chunk))
	first, ok := response.Recv()
	if !ok || first.DataErr != nil {
		t.Fatalf("the part that arrived is delivered: %+v", first)
	}
	last, ok := response.Recv()
	if !ok || !errors.Is(last.DataErr, ErrAbandoned) {
		t.Fatalf("a peer response cut short errors: %+v", last)
	}
	if _, ok := response.Recv(); ok {
		t.Fatal("nothing follows")
	}
	response = DemuxPeerResponse(feed(whole...))
	if item, ok := response.Recv(); !ok || item.DataErr != nil {
		t.Fatalf("a whole response delivers its data: %+v", item)
	}
	if item, ok := response.Recv(); ok {
		t.Fatalf("nothing follows a response that ended: %+v", item)
	}
}

// TEST373: a request's terminal is claimed exactly once, by its handler or by
// a cancel. Both used to send: a handler finishing just as a cancel arrived had
// its END followed by the cancel's ERR. Whoever claims first ends the request,
// however many try at once.
func Test373_a_terminal_is_claimed_exactly_once(t *testing.T) {
	for i := 0; i < 200; i++ {
		claim := &terminalClaim{}
		start := make(chan struct{})
		handler := make(chan bool)
		go func() {
			<-start
			handler <- claim.forHandler()
		}()
		close(start)
		cancel := claim.forCancel()
		if won := <-handler; won == cancel {
			t.Fatalf("exactly one of them ends the request: handler %v, cancel %v", won, cancel)
		}
		if claim.forHandler() || claim.forCancel() {
			t.Fatal("and nobody after")
		}
	}
}

// TEST375: the runtime acts on a Cancel. A queued request is taken out of line
// and ends with the cancel's ERR, and the request behind it is not stranded; a
// running request whose input has already ended is still cancelled, its
// handler's own terminal is not sent, and the request ends once, with the
// cancel's ERR. This runtime had no Cancel case at all: a cancelled request ran
// to its own END.
func Test375_the_runtime_acts_on_a_cancel(t *testing.T) {
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("failed to create runtime: %v", err)
	}
	if _, err := rt.manifest.WithPoolDeclarations(PoolDeclarations{
		Capacities: map[string]uint64{PoolAll: 1},
	}); err != nil {
		t.Fatalf("pool declarations must validate: %v", err)
	}
	release := make(chan struct{}, 3)
	rt.Register(testCapUrn, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		if _, err := CollectStreams(frames); err != nil {
			return err
		}
		<-release
		return nil
	})
	hostWriter, outFrames, _ := startTestCartridge(t, rt, DefaultInitialCredit)
	// Runs before the harness waits for the runtime: a failure part-way must
	// not leave a handler waiting to be released.
	t.Cleanup(func() { close(release) })
	send := func(f *Frame) {
		t.Helper()
		if err := hostWriter.WriteFrame(f); err != nil {
			t.Fatalf("write %v: %v", f.FrameType, err)
		}
	}
	reason := HostCancelReason(AttributionClassResource, "the run was stopped", false)

	// running holds the one slot; queued and behind wait in line.
	running, queued, behind := NewMessageIdRandom(), NewMessageIdRandom(), NewMessageIdRandom()
	for _, rid := range []MessageId{running, queued, behind} {
		send(NewReq(rid, testCapUrn, nil, "application/cbor"))
		send(NewEnd(rid, nil))
	}

	var seen []Frame
	waitFor := func(pred func(f Frame) bool, what string) Frame {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case f, ok := <-outFrames:
				if !ok {
					t.Fatalf("output closed waiting for %s", what)
				}
				seen = append(seen, f)
				if pred(f) {
					return f
				}
			case <-deadline:
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}
	waitFor(func(f Frame) bool { return f.Id.Equals(behind) && f.LogLevel() == "queued" }, "behind queued")

	send(NewCancelFrame(queued, reason))
	err1 := waitFor(func(f Frame) bool { return f.Id.Equals(queued) && f.FrameType == FrameTypeErr }, "ERR for the queued request")
	if err1.ErrorCode() != reason.TerminalCode() || !strings.Contains(err1.ErrorMessage(), "while queued") {
		t.Fatalf("a queued request ends with the cancel's ERR: %s: %s", err1.ErrorCode(), err1.ErrorMessage())
	}

	// running's input has ended; its handler is waiting to be released. The
	// cancel ends it, and releasing the handler afterwards sends nothing more.
	// The main loop takes its frames in order, so its refusal of a request
	// for a cap nobody serves, sent after the cancel, is proof the cancel was
	// acted on before the release. (A heartbeat is no such proof: the reader
	// answers it the moment it arrives, ahead of the loop.)
	send(NewCancelFrame(running, reason))
	barrier := NewMessageIdRandom()
	send(NewReq(barrier, `cap:in="media:void";nobody-serves-this;out="media:void"`, nil, "application/cbor"))
	waitFor(func(f Frame) bool {
		return f.Id.Equals(barrier) && f.FrameType == FrameTypeErr && f.ErrorCode() == "NO_HANDLER"
	}, "the refusal of the request sent after the cancel")
	release <- struct{}{}
	err2 := waitFor(func(f Frame) bool {
		return f.Id.Equals(running) && (f.FrameType == FrameTypeErr || f.FrameType == FrameTypeEnd)
	}, "the running request's terminal")
	if err2.FrameType != FrameTypeErr || err2.ErrorCode() != reason.TerminalCode() {
		t.Fatalf("a running request ends with the cancel's ERR, not its handler's terminal: %v %s", err2.FrameType, err2.ErrorCode())
	}

	// behind is not stranded behind the cancelled one: it is dequeued and runs.
	waitFor(func(f Frame) bool { return f.Id.Equals(behind) && f.LogLevel() == "dequeued" }, "behind dequeued")
	release <- struct{}{}
	waitFor(func(f Frame) bool { return f.Id.Equals(behind) && f.FrameType == FrameTypeEnd }, "END for behind")

	// A cancel after behind ended adds nothing; the first two ended once.
	send(NewCancelFrame(behind, reason))
	settle := time.After(500 * time.Millisecond)
	for done := false; !done; {
		select {
		case f := <-outFrames:
			seen = append(seen, f)
		case <-settle:
			done = true
		}
	}
	for _, rid := range []MessageId{running, queued, behind} {
		terminals := 0
		for _, f := range seen {
			if f.Id.Equals(rid) && (f.FrameType == FrameTypeEnd || f.FrameType == FrameTypeErr) {
				terminals++
			}
		}
		if terminals != 1 {
			t.Errorf("request %s ended %d times", rid.ToString(), terminals)
		}
	}
}

// TEST12650: A heartbeat is answered while a handler leaves a peer call's
// answer unread. The read loop answered heartbeats itself, and it also handed
// each frame of a peer response to its handler through a bounded channel:
// once a handler that was busy elsewhere let that channel fill, the loop
// stopped reading, the next probe went unanswered, and the host declared the
// cartridge dead in the middle of correct work.
func Test12650_a_heartbeat_is_answered_while_a_handler_leaves_its_peer_answer_unread(t *testing.T) {
	rt, err := NewCartridgeRuntime([]byte(testManifest))
	if err != nil {
		t.Fatalf("failed to create runtime: %v", err)
	}
	invoked := make(chan struct{})
	release := make(chan struct{})
	rt.Register(testCapUrn, func(frames <-chan Frame, emitter StreamEmitter, peer PeerInvoker) error {
		if _, err := CollectStreams(frames); err != nil {
			return err
		}
		answer, err := peer.Invoke(`cap:in="media:void";peer-test;out="media:void"`, nil)
		if err != nil {
			return err
		}
		close(invoked)
		// Busy with something else until the test lets it go; only then
		// does it read the answer, to its end.
		<-release
		for range answer {
		}
		return nil
	})
	hostWriter, outFrames, _ := startTestCartridge(t, rt, DefaultInitialCredit)
	// Runs before the harness waits for the runtime (cleanups run last-in,
	// first-out): a failure part-way must not leave the handler waiting.
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	waitFor := func(pred func(f Frame) bool, what string) Frame {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case f, ok := <-outFrames:
				if !ok {
					t.Fatalf("output closed waiting for %s", what)
				}
				if pred(f) {
					return f
				}
			case <-deadline:
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}

	rid := NewMessageIdRandom()
	if err := hostWriter.WriteFrame(NewReq(rid, testCapUrn, nil, "application/cbor")); err != nil {
		t.Fatalf("write REQ: %v", err)
	}
	if err := hostWriter.WriteFrame(NewEnd(rid, nil)); err != nil {
		t.Fatalf("write END: %v", err)
	}
	peerReq := waitFor(func(f Frame) bool { return f.FrameType == FrameTypeReq }, "the handler's peer call")
	<-invoked

	// The callee answers with far more than the handler's channel holds, then
	// probes. The writes go through an unbuffered pipe, so they run on their
	// own goroutine: a cartridge that stops reading stops them too.
	const chunks = 1000
	probe := NewMessageIdRandom()
	hostDone := make(chan error, 1)
	go func() {
		hostDone <- func() error {
			if err := hostWriter.WriteFrame(NewStreamStart(peerReq.Id, "answer", "media:", nil)); err != nil {
				return err
			}
			for i := uint64(0); i < chunks; i++ {
				payload := []byte{byte(i)}
				if err := hostWriter.WriteFrame(NewChunk(peerReq.Id, "answer", i, payload, i, ComputeChecksum(payload))); err != nil {
					return err
				}
			}
			if err := hostWriter.WriteFrame(NewHeartbeat(probe)); err != nil {
				return err
			}
			if err := hostWriter.WriteFrame(NewStreamEnd(peerReq.Id, "answer", chunks)); err != nil {
				return err
			}
			return hostWriter.WriteFrame(NewEnd(peerReq.Id, nil))
		}()
	}()

	reply := waitFor(func(f Frame) bool { return f.FrameType == FrameTypeHeartbeat }, "the reply to the probe sent behind the unread answer")
	if !reply.Id.Equals(probe) {
		t.Fatalf("the reply is to the probe that was sent: got %s", reply.Id.ToString())
	}
	if _, ok := reply.Meta[MetaPools]; !ok {
		t.Fatal("the pool state rides every reply; the host refuses one without it")
	}

	// Let the handler read its answer: the request then ends normally.
	releaseOnce.Do(func() { close(release) })
	waitFor(func(f Frame) bool { return f.Id.Equals(rid) && f.FrameType == FrameTypeEnd }, "END for the request")
	if err := <-hostDone; err != nil {
		t.Fatalf("the host's writes: %v", err)
	}
}

// responderWithNoPools is a heartbeat responder over real pools (none
// declared), as a started cartridge has.
func responderWithNoPools(t *testing.T) *heartbeatResponder {
	t.Helper()
	pools, err := newRuntimePools(nil, &PoolDeclarations{})
	if err != nil {
		t.Fatalf("no patterns and no declarations is a valid cartridge: %v", err)
	}
	return &heartbeatResponder{
		pools:             &poolsCell{pools: pools},
		dropCounters:      NewDropCounters(),
		stragglerCounters: NewStragglerCounters(),
	}
}

// readerUnderTest starts the frame reader between two pipes, as the runtime
// starts it between stdin and stdout: it returns the host's writer, the
// host's reader of what the cartridge wrote, and the reader's feed.
func readerUnderTest(t *testing.T) (*FrameWriter, *io.PipeWriter, *FrameReader, *frameFeed) {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	writer := newSyncFrameWriter(NewFrameWriter(outW), NewDropCounters(), NewStragglerCounters())
	feed := spawnFrameReader(NewFrameReader(inR), responderWithNoPools(t), writer)
	t.Cleanup(func() {
		inW.Close()
		outR.Close()
	})
	return NewFrameWriter(inW), inW, NewFrameReader(outR), feed
}

// TEST12647: A heartbeat is answered while the main loop takes nothing — the
// reader's goroutine answers it by itself. A cartridge whose main loop waited
// on a handler stopped answering, and was declared dead in the middle of
// correct work.
func Test12647_heartbeat_is_answered_without_the_main_loop(t *testing.T) {
	hostWriter, _, hostReader, feed := readerUnderTest(t)

	probe := NewMessageIdRandom()
	// Nothing reads the feed from here on: whatever answers, it is not the
	// main loop.
	if err := hostWriter.WriteFrame(NewHeartbeat(probe)); err != nil {
		t.Fatalf("the host's write: %v", err)
	}
	replies := make(chan *Frame, 1)
	go func() {
		reply, err := hostReader.ReadFrame()
		if err != nil {
			t.Errorf("the host's read: %v", err)
			close(replies)
			return
		}
		replies <- reply
	}()
	var reply *Frame
	select {
	case reply = <-replies:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat is answered with no main loop taking frames")
	}
	if reply == nil {
		t.Fatal("no reply was read")
	}
	if reply.FrameType != FrameTypeHeartbeat {
		t.Fatalf("the reply is a heartbeat, got %v", reply.FrameType)
	}
	if !reply.Id.Equals(probe) {
		t.Fatal("the reply is to the probe that was sent")
	}
	if _, ok := reply.Meta[MetaPools]; !ok {
		t.Fatal("the pool state rides every reply; the host refuses one without it")
	}

	// And the main loop is still told, so that it turns and admits.
	select {
	case passedOn := <-feed.Frames():
		if passedOn.FrameType != FrameTypeHeartbeat || !passedOn.Id.Equals(probe) {
			t.Fatalf("the probe is passed on as it came: %v", passedOn.FrameType)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the frame is passed on")
	}
}

// TEST12648: Every other frame goes to the main loop untouched and in order,
// and nothing is written for it; the end of input ends the reader and closes
// the loop's channel.
func Test12648_other_frames_reach_the_loop_in_order_and_eof_closes_it(t *testing.T) {
	hostWriter, hostIn, hostReader, feed := readerUnderTest(t)

	written := make(chan *Frame, 8)
	go func() {
		defer close(written)
		for {
			f, err := hostReader.ReadFrame()
			if err != nil {
				return
			}
			written <- f
		}
	}()

	first, second := NewMessageIdRandom(), NewMessageIdRandom()
	for _, f := range []*Frame{NewEnd(first, nil), NewHeartbeat(NewMessageIdRandom()), NewEnd(second, nil)} {
		if err := hostWriter.WriteFrame(f); err != nil {
			t.Fatalf("the host's write: %v", err)
		}
	}
	hostIn.Close() // the host closes its end

	var seen []Frame
	deadline := time.After(5 * time.Second)
	for done := false; !done; {
		select {
		case f, ok := <-feed.Frames():
			if !ok {
				done = true
				continue
			}
			seen = append(seen, f)
		case <-deadline:
			t.Fatal("the end of input closes the loop's channel")
		}
	}
	if feed.Err() != nil {
		t.Fatalf("the end of input is not an error: %v", feed.Err())
	}
	if len(seen) != 3 || seen[0].FrameType != FrameTypeEnd || seen[1].FrameType != FrameTypeHeartbeat || seen[2].FrameType != FrameTypeEnd {
		t.Fatalf("in the order the host sent them: %v", seen)
	}
	if !seen[0].Id.Equals(first) || !seen[2].Id.Equals(second) {
		t.Fatal("each frame passed on untouched")
	}

	select {
	case reply := <-written:
		if reply == nil || reply.FrameType != FrameTypeHeartbeat {
			t.Fatalf("one reply, to the one heartbeat: %v", reply)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat is answered")
	}
	select {
	case extra, ok := <-written:
		if ok {
			t.Fatalf("nothing is written for the other frames: %v", extra.FrameType)
		}
	case <-time.After(200 * time.Millisecond):
	}
}
