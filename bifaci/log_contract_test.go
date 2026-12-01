package bifaci

import (
	"bytes"
	"math"
	"strings"
	"testing"
)

// logWithMeta is a LOG frame of rid whose meta is exactly meta, for the
// fixtures that carry what no frame constructor writes.
func logWithMeta(rid MessageId, meta map[string]interface{}) *Frame {
	frame := NewFrame(FrameTypeLog, rid)
	frame.Meta = meta
	return frame
}

// forwardLog sends log, then a one-chunk response, through a peer response
// the forwarding collector reads, and gives what it returned and what it
// forwarded.
func forwardLog(t *testing.T, log *Frame) ([]byte, *recordingEmitter, error) {
	t.Helper()
	rid := log.Id
	rawCh := make(chan Frame, 8)
	rawCh <- *log
	rawCh <- *NewStreamStart(rid, "s1", "media:enc=utf8", nil)
	payload := []byte{0x67, 'p', 'a', 'y', 'l', 'o', 'a', 'd'} // CBOR text "payload"
	rawCh <- *NewChunk(rid, "s1", 0, payload, 0, ComputeChecksum(payload))
	rawCh <- *NewStreamEnd(rid, "s1", 1)
	rawCh <- *NewEnd(rid, nil)
	close(rawCh)
	emitter := &recordingEmitter{}
	collected, err := DemuxPeerResponse(rawCh).CollectBytesForwarding(emitter, 0.0, 1.0)
	return collected, emitter, err
}

// TEST7390: a progress LOG may carry an empty message, or none: either is
// taken as an empty message and moves the progress.
func Test7390_a_progress_log_may_carry_an_empty_message(t *testing.T) {
	rid := NewMessageIdRandom()
	for fixture, log := range map[string]*Frame{
		"empty":  NewProgress(rid, 0.5, ""),
		"absent": logWithMeta(rid, map[string]interface{}{"level": "progress", "progress": 0.5}),
	} {
		collected, emitter, err := forwardLog(t, log)
		if err != nil {
			t.Fatalf("%s: the collector refused: %v", fixture, err)
		}
		if string(collected) != "payload" {
			t.Fatalf("%s: collected %q", fixture, collected)
		}
		if len(emitter.progress) != 1 || emitter.progress[0].value != 0.5 || emitter.progress[0].message != "" {
			t.Fatalf("%s: the progress moves to 0.5 with an empty message: %+v", fixture, emitter.progress)
		}
		if len(emitter.logs) != 0 {
			t.Fatalf("%s: progress is never a diagnostic: %+v", fixture, emitter.logs)
		}
	}
}

// TEST7391: a progress LOG whose value is absent, NaN or outside [0, 1] is
// refused, whatever its message, naming the value; nothing is clamped.
func Test7391_a_progress_log_needs_a_value_within_whole(t *testing.T) {
	rid := NewMessageIdRandom()
	cases := []struct {
		value interface{}
		named string
	}{
		{nil, "`progress` value is absent"},
		{math.NaN(), "`progress` value is NaN, outside [0, 1]"},
		{1.7, "`progress` value is 1.7, outside [0, 1]"},
		{-0.2, "`progress` value is -0.2, outside [0, 1]"},
	}
	messages := []interface{}{"working", "", nil}
	for _, c := range cases {
		for _, message := range messages {
			meta := map[string]interface{}{"level": "progress"}
			if c.value != nil {
				meta["progress"] = c.value
			}
			if message != nil {
				meta["message"] = message
			}
			_, emitter, err := forwardLog(t, logWithMeta(rid, meta))
			if err == nil || !strings.Contains(err.Error(), c.named) {
				t.Fatalf("%v %v: the refusal names the value %q: %v", c.value, message, c.named, err)
			}
			if len(emitter.progress) != 0 {
				t.Fatalf("%v %v: a refused progress LOG moves nothing", c.value, message)
			}
		}
	}
}

// TEST7392: a LOG other than progress must carry a non-empty message: one
// with an empty message, or none, is refused.
func Test7392_a_diagnostic_log_needs_a_message(t *testing.T) {
	rid := NewMessageIdRandom()
	cases := []struct {
		fixture string
		log     *Frame
		named   string
	}{
		{"empty", logWithMeta(rid, map[string]interface{}{
			"level": "info", "attribution_class": AttributionClassInternal.String(), "message": "",
		}), "a LOG at level 'info' whose message is empty"},
		{"absent", logWithMeta(rid, map[string]interface{}{
			"level": "info", "attribution_class": AttributionClassInternal.String(),
		}), "a LOG at level 'info' with no text message"},
	}
	for _, c := range cases {
		_, emitter, err := forwardLog(t, c.log)
		if err == nil || !strings.Contains(err.Error(), c.named) {
			t.Fatalf("%s: %v", c.fixture, err)
		}
		if len(emitter.logs) != 0 {
			t.Fatalf("%s: nothing is logged", c.fixture)
		}
	}
}

// TEST7393: a progress LOG carries no attribution, a LOG other than
// progress carries no progress value, and every LOG has a non-empty level: a
// LOG that breaks one is refused, naming the field.
func Test7393_a_log_is_refused_for_a_field_its_kind_does_not_carry(t *testing.T) {
	rid := NewMessageIdRandom()
	internal := AttributionClassInternal.String()
	progress := func(extra string, value interface{}) *Frame {
		return logWithMeta(rid, map[string]interface{}{
			"level": "progress", "progress": 0.5, "message": "working", extra: value,
		})
	}
	diagnostic := func(level, class string, extra map[string]interface{}) *Frame {
		meta := map[string]interface{}{"level": level, "message": "careful", "attribution_class": class}
		for key, value := range extra {
			meta[key] = value
		}
		return logWithMeta(rid, meta)
	}
	cases := []struct {
		fixture string
		log     *Frame
		named   string
	}{
		{"progress with a class", progress("attribution_class", internal),
			"a progress LOG that carries `attribution_class`"},
		{"progress with an argument", progress("arg_urn", "media:pdf"),
			"a progress LOG that carries `arg_urn`"},
		{"a diagnostic with a progress value", diagnostic("info", internal, map[string]interface{}{"progress": 0.5}),
			"a LOG at level 'info' that carries a `progress` value"},
		{"a diagnostic with an empty argument", diagnostic("info", internal, map[string]interface{}{"arg_urn": ""}),
			"a LOG at level 'info' with no valid attribution: diagnostic arg_urn must not be empty"},
		{"a diagnostic with an unknown class", diagnostic("info", "nobody", nil),
			"a LOG at level 'info' with no valid attribution: unknown attribution_class"},
		{"an empty level", diagnostic("", internal, nil),
			"a LOG frame whose level is empty"},
	}
	for _, c := range cases {
		_, emitter, err := forwardLog(t, c.log)
		if err == nil || !strings.Contains(err.Error(), c.named) {
			t.Fatalf("%s: %v", c.fixture, err)
		}
		if len(emitter.logs) != 0 || len(emitter.progress) != 0 {
			t.Fatalf("%s: nothing is forwarded", c.fixture)
		}
	}
	// And the same LOG as it should be is taken.
	_, emitter, err := forwardLog(t, diagnostic("info", internal, nil))
	if err != nil {
		t.Fatalf("a well-formed diagnostic is taken: %v", err)
	}
	if len(emitter.logs) != 1 {
		t.Fatalf("a well-formed diagnostic is forwarded: %+v", emitter.logs)
	}
}

// TEST7394: a handler's progress is clamped to [0, 1] before it is sent, by
// the output stream and its progress sender; a progress of NaN is refused,
// naming it, and sends nothing.
func Test7394_a_sent_progress_is_clamped_and_nan_is_refused(t *testing.T) {
	var buf bytes.Buffer
	writer := newSyncFrameWriter(NewFrameWriter(&buf), NewDropCounters(), NewStragglerCounters())
	rid := NewMessageIdRandom()
	emitter := newThreadSafeEmitter(writer, rid, nil, "s1", "media:enc=utf8", 4, NewCreditRouter(), 1)
	ps := &ProgressSender{writer: writer, requestID: rid}

	sends := []struct {
		send     func(float32, string) error
		value    float32
		message  string
		expected float32
	}{
		{emitter.Progress, 1.0000001, "a hair past", 1},
		{emitter.Progress, 1.7, "past the end", 1},
		{emitter.Progress, -0.5, "", 0},
		{ps.Progress, float32(math.Inf(1)), "unbounded", 1},
		{ps.Progress, 0.25, "a quarter", 0.25},
	}
	for _, s := range sends {
		if err := s.send(s.value, s.message); err != nil {
			t.Fatalf("%v is sent clamped, not refused: %v", s.value, err)
		}
	}
	for _, send := range []func(float32, string) error{emitter.Progress, ps.Progress} {
		err := send(float32(math.NaN()), "nothing")
		if err == nil || !strings.Contains(err.Error(), "progress of NaN") {
			t.Fatalf("a NaN progress must be refused, naming it: %v", err)
		}
	}

	frames := decodeWireFrames(t, buf.Bytes())
	var sent []LogRecord
	for _, frame := range frames {
		if frame.FrameType != FrameTypeLog {
			continue
		}
		record, err := frame.LogRecord()
		if err != nil {
			t.Fatalf("every LOG a sender sends keeps the contract: %v", err)
		}
		sent = append(sent, record)
	}
	if len(sent) != len(sends) {
		t.Fatalf("each clamped value is sent once and a refused one never: %+v", sent)
	}
	for i, s := range sends {
		if !sent[i].IsProgress || sent[i].Progress != s.expected || sent[i].Message != s.message {
			t.Fatalf("send %d: expected %v %q, got %+v", i, s.expected, s.message, sent[i])
		}
	}
}
