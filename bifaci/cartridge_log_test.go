package bifaci

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

// TEST7280: a record is one line whose capdag_log key is its level, and reads
// back as the same record.
func Test7280_RecordRoundTripsThroughItsLine(t *testing.T) {
	record := LogRecord{
		Level:   "warn",
		Target:  "modelcartridge::index",
		Message: "the local copy of \"a\" is removed: its hash does not match\nsecond line",
	}
	line := record.ToLine()
	if strings.Contains(line, "\n") {
		t.Fatalf("a record is one line: %q", line)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(line), &object); err != nil || object[RecordKey] != "warn" {
		t.Fatalf("its %s is its level: %q (%v)", RecordKey, line, err)
	}
	kind, read, _ := ReadStderrLine(line)
	if kind != StderrRecord || read != record {
		t.Fatalf("read back as %v %+v", kind, read)
	}
}

// TEST7281: what is not a record is a raw line, and a line that names
// capdag_log but breaks the record's shape is malformed, saying how.
func Test7281_RawAndMalformedLines(t *testing.T) {
	for _, line := range []string{"thread 'main' panicked at src/main.rs:3:5", `{"level":"warn","message":"x"}`, "[1, 2]"} {
		if kind, _, _ := ReadStderrLine(line); kind != StderrRaw {
			t.Fatalf("%s read as %v", line, kind)
		}
	}
	for line, says := range map[string]string{
		`{"capdag_log":"loud","target":"t","message":"m"}`:         "loud",
		`{"capdag_log":"off","target":"t","message":"m"}`:          "off",
		`{"capdag_log":"warn","message":"m"}`:                      "target",
		`{"capdag_log":"warn","target":"t","message":3}`:           "message",
		`{"capdag_log":"warn","target":"t","message":"m","at":1}`: `"at"`,
	} {
		kind, _, what := ReadStderrLine(line)
		if kind != StderrMalformed || !strings.Contains(what, says) {
			t.Fatalf("%s read as %v (%q), not malformed saying %s", line, kind, what, says)
		}
	}
}

// TEST7282: the level variable takes the six level words and nothing else.
func Test7282_LevelWords(t *testing.T) {
	for _, level := range LogLevels {
		t.Setenv(LogLevelEnv, level)
		if got, err := LogLevelFromEnv(); err != nil || got != level {
			t.Fatalf("%s read as %q (%v)", level, got, err)
		}
	}
	for _, wrong := range []string{"WARN", "warning"} {
		t.Setenv(LogLevelEnv, wrong)
		if _, err := LogLevelFromEnv(); err == nil || !strings.Contains(err.Error(), LogLevelEnv) {
			t.Fatalf("%s is refused naming the variable: %v", wrong, err)
		}
	}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if got := HostLogLevel(logger); got != "info" {
		t.Fatalf("a logger at info listens at info, not %s", got)
	}
}

// collected is a slog handler that keeps each record it is given.
type collected struct {
	lock    sync.Mutex
	records []slog.Record
}

func (c *collected) Enabled(context.Context, slog.Level) bool { return true }
func (c *collected) Handle(_ context.Context, record slog.Record) error {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.records = append(c.records, record.Clone())
	return nil
}
func (c *collected) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *collected) WithGroup(string) slog.Handler      { return c }

func attr(record slog.Record, key string) string {
	value := ""
	record.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			value = a.Value.String()
		}
		return true
	})
	return value
}

// TEST7283: a host logs each record a cartridge writes at the record's level
// as that cartridge's, a raw line at debug, and a malformed record at warn
// quoting it; what it keeps for a death report is the record rendered and the
// other lines as they are.
func Test7283_HostForwardsEachLineAtItsLevel(t *testing.T) {
	handler := &collected{}
	logger := slog.New(handler)
	record := LogRecord{Level: "warn", Target: "fixture::index", Message: "the copy is removed"}.ToLine()
	malformed := `{"capdag_log":"loud","target":"t","message":"m"}`
	quoted := []string{
		ForwardStderrLine(logger, "fixture", record),
		ForwardStderrLine(logger, "fixture", "thread 'main' panicked"),
		ForwardStderrLine(logger, "fixture", malformed),
	}
	want := []string{"warn fixture::index: the copy is removed", "thread 'main' panicked", malformed}
	for i := range want {
		if quoted[i] != want[i] {
			t.Fatalf("quoted %q, not %q", quoted[i], want[i])
		}
	}
	if len(handler.records) != 3 {
		t.Fatalf("three lines are logged: %d", len(handler.records))
	}
	first := handler.records[0]
	if first.Level != slog.LevelWarn || first.Message != "the copy is removed" || attr(first, "cartridge") != "fixture" || attr(first, "origin") != "fixture::index" {
		t.Fatalf("the record is logged at its level as the cartridge's: %v %q", first.Level, first.Message)
	}
	if raw := handler.records[1]; raw.Level != slog.LevelDebug || !strings.Contains(raw.Message, "thread 'main' panicked") {
		t.Fatalf("a raw line is logged at debug: %v %q", raw.Level, raw.Message)
	}
	if bad := handler.records[2]; bad.Level != slog.LevelWarn || !strings.Contains(bad.Message, "not well formed") || !strings.Contains(bad.Message, "loud") {
		t.Fatalf("a malformed record is logged at warn, quoting it: %v %q", bad.Level, bad.Message)
	}
}

// TEST7284: a cartridge's events are written as records at the level it was
// started with, and nothing below it.
func Test7284_RecordsAreWrittenAtTheLevelGiven(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(NewRecordHandler(LogRecords, "info", &out))
	logger.Warn("the copy is removed", slog.String("target", "fixture::index"), slog.String("path", "/m"))
	logger.Info("fetched", slog.String("target", "fixture"))
	logger.Debug("not written", slog.String("target", "fixture"))
	lines := strings.Split(strings.TrimRight(out.String(), "\n"), "\n")
	want := []LogRecord{
		{Level: "warn", Target: "fixture::index", Message: "the copy is removed path=/m"},
		{Level: "info", Target: "fixture", Message: "fetched"},
	}
	if len(lines) != len(want) {
		t.Fatalf("%d lines written, not %d: %q", len(lines), len(want), out.String())
	}
	for i, line := range lines {
		kind, read, _ := ReadStderrLine(line)
		if kind != StderrRecord || read != want[i] {
			t.Fatalf("line %d read as %v %+v, not %+v", i, kind, read, want[i])
		}
	}
}

// TEST7285: a cartridge started with a level the variable does not name stops
// at once, naming the variable.
func Test7285_AnUnknownLevelStopsTheCartridge(t *testing.T) {
	t.Setenv(LogLevelEnv, "loud")
	err := (&CartridgeRuntime{}).Run()
	if err == nil || !strings.Contains(err.Error(), LogLevelEnv) {
		t.Fatalf("the runtime stops naming the variable: %v", err)
	}
}
