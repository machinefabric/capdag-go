package bifaci

// A cartridge's own log: what its code and the runtime under it log, carried
// to the host on the cartridge's stderr. Mirrors capdag::bifaci::cartridge_log.
//
// LOG frames belong to a request; what a cartridge logs outside one goes to
// its stderr, which every host drains for the process's whole life. On that
// stream a line is either a log record — one JSON object on one line whose
// "capdag_log" key holds its level ("error", "warn", "info", "debug" or
// "trace"), with "target" and "message" text — or a raw line, anything else.
//
// The host starts a cartridge with the level it listens at in LogLevelEnv
// ("off", "error", "warn", "info", "debug" or "trace"); the cartridge writes
// records at that level and above, "warn" when it is not set. The host logs
// each record at its level as the cartridge's, each raw line at debug, and a
// line that names "capdag_log" but is no well-formed record at warn, quoting
// it.
//
// In Go the record writer is a log/slog handler the runtime makes the
// process's default logger when the cartridge starts, so slog's default and
// the log package both reach the host. Go's slog has no trace level:
// LevelTrace is the one these records use.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// LogLevelEnv is the environment variable a host starts a cartridge with: the
// level the host listens at, and so the level the cartridge writes at.
const LogLevelEnv = "CAPDAG_CARTRIDGE_LOG"

// RecordKey is the key of a log record that names its level.
const RecordKey = "capdag_log"

// LevelTrace is the slog level of a trace record.
const LevelTrace = slog.LevelDebug - 4

// LogLevels are the levels of LogLevelEnv, in order.
var LogLevels = []string{"off", "error", "warn", "info", "debug", "trace"}

// DefaultLogLevel is the level a cartridge writes at when its host names none.
const DefaultLogLevel = "warn"

var recordLevels = map[string]slog.Level{
	"error": slog.LevelError,
	"warn":  slog.LevelWarn,
	"info":  slog.LevelInfo,
	"debug": slog.LevelDebug,
	"trace": LevelTrace,
}

// RecordLevelOf is the record level a slog level is: trace below debug.
func RecordLevelOf(level slog.Level) string {
	switch {
	case level >= slog.LevelError:
		return "error"
	case level >= slog.LevelWarn:
		return "warn"
	case level >= slog.LevelInfo:
		return "info"
	case level >= slog.LevelDebug:
		return "debug"
	default:
		return "trace"
	}
}

// LogLevelFromEnv is the level named in LogLevelEnv, or DefaultLogLevel when
// it is not set; a value that names no level is an error naming the variable.
func LogLevelFromEnv() (string, error) {
	value, set := os.LookupEnv(LogLevelEnv)
	if !set {
		return DefaultLogLevel, nil
	}
	for _, level := range LogLevels {
		if value == level {
			return value, nil
		}
	}
	return "", fmt.Errorf("%s=%q names no level; it takes off, error, warn, info, debug or trace", LogLevelEnv, value)
}

// HostLogLevel is the level logger listens at: what a host starts each
// cartridge with, so a cartridge writes what the host would log and no more.
func HostLogLevel(logger *slog.Logger) string {
	ctx := context.Background()
	for _, level := range []string{"trace", "debug", "info", "warn", "error"} {
		if logger.Enabled(ctx, recordLevels[level]) {
			return level
		}
	}
	return "off"
}

// CartridgeEnv is the environment a cartridge is started with: this
// process's, with the level the default logger listens at in LogLevelEnv.
func CartridgeEnv() []string {
	prefix := LogLevelEnv + "="
	env := make([]string, 0, len(os.Environ())+1)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, prefix) {
			env = append(env, entry)
		}
	}
	return append(env, prefix+HostLogLevel(slog.Default()))
}

// LogRecord is one log record of a cartridge. Level is never "off".
type LogRecord struct {
	Level   string
	Target  string
	Message string
}

// ToLine is the record as its one line, without the line's end.
func (r LogRecord) ToLine() string {
	if _, ok := recordLevels[r.Level]; !ok {
		panic(fmt.Sprintf("a log record has a level, not %q", r.Level))
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	// Keys in the order every runtime writes them.
	_ = encoder.Encode(struct {
		Level   string `json:"capdag_log"`
		Target  string `json:"target"`
		Message string `json:"message"`
	}{r.Level, r.Target, r.Message})
	return strings.TrimRight(out.String(), "\n")
}

// Quoted is the record as a failure that quotes a cartridge's stderr shows
// it: "<level> <target>: <message>".
func (r LogRecord) Quoted() string {
	return fmt.Sprintf("%s %s: %s", r.Level, r.Target, r.Message)
}

// StderrLineKind is what a line of a cartridge's stderr is.
type StderrLineKind int

const (
	// StderrRaw is anything that is not a record.
	StderrRaw StderrLineKind = iota
	// StderrRecord is a log record.
	StderrRecord
	// StderrMalformed names "capdag_log" but is no record.
	StderrMalformed
)

// ReadStderrLine reads one line of a cartridge's stderr (without its end):
// its kind, the record when it is one, and what is wrong when it is malformed.
func ReadStderrLine(line string) (StderrLineKind, LogRecord, string) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal([]byte(line), &object); err != nil || object == nil {
		return StderrRaw, LogRecord{}, ""
	}
	rawLevel, named := object[RecordKey]
	if !named {
		return StderrRaw, LogRecord{}, ""
	}
	var level string
	err := json.Unmarshal(rawLevel, &level)
	if _, known := recordLevels[level]; err != nil || !known {
		return StderrMalformed, LogRecord{}, fmt.Sprintf("its %s is %s, not one of error, warn, info, debug, trace", RecordKey, string(rawLevel))
	}
	text := func(key string) (string, string) {
		raw, present := object[key]
		if !present {
			return "", fmt.Sprintf("it has no %s", key)
		}
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return "", fmt.Sprintf("its %s is %s, not text", key, string(raw))
		}
		return value, ""
	}
	target, wrong := text("target")
	if wrong != "" {
		return StderrMalformed, LogRecord{}, wrong
	}
	message, wrong := text("message")
	if wrong != "" {
		return StderrMalformed, LogRecord{}, wrong
	}
	for key := range object {
		if key != RecordKey && key != "target" && key != "message" {
			return StderrMalformed, LogRecord{}, fmt.Sprintf("it has a key %q a record does not have", key)
		}
	}
	return StderrRecord, LogRecord{Level: level, Target: target, Message: message}, ""
}

// ForwardStderrLine logs one line of a cartridge's stderr on logger as a host
// does, and returns it as the cartridge's death report quotes it: a record as
// "<level> <target>: <message>", anything else as it is.
func ForwardStderrLine(logger *slog.Logger, cartridge, line string) string {
	ctx := context.Background()
	kind, record, what := ReadStderrLine(line)
	switch kind {
	case StderrRecord:
		logger.Log(ctx, recordLevels[record.Level], record.Message,
			slog.String("cartridge", cartridge), slog.String("origin", record.Target))
		return record.Quoted()
	case StderrMalformed:
		logger.Warn(fmt.Sprintf("the cartridge wrote a log record that is not well formed (%s): %s", what, line),
			slog.String("cartridge", cartridge))
		return line
	default:
		logger.Debug("[cartridge stderr] "+line, slog.String("cartridge", cartridge))
		return line
	}
}

// QuotedStderr is what a cartridge wrote on stderr as a failure quotes it:
// each record rendered, each other line as it is.
func QuotedStderr(text string) string {
	lines := strings.Split(strings.TrimRight(text, " \t\r\n"), "\n")
	for i, line := range lines {
		if kind, record, _ := ReadStderrLine(strings.TrimRight(line, "\r")); kind == StderrRecord {
			lines[i] = record.Quoted()
		}
	}
	return strings.Join(lines, "\n")
}

// CartridgeLogMode is how a cartridge's records are written.
type CartridgeLogMode int

const (
	// LogRecords writes one record per line: under a host.
	LogRecords CartridgeLogMode = iota
	// LogLines writes a line a person reads, "[warn] message": on a command line.
	LogLines
)

// RecordHandler is the slog handler that writes each record to its writer as
// a record line or a line a person reads. A record's target is its "target"
// attribute, or the program's name.
type RecordHandler struct {
	mode   CartridgeLogMode
	level  slog.Level
	off    bool
	out    io.Writer
	lock   *sync.Mutex
	attrs  []slog.Attr
	groups []string
}

// NewRecordHandler writes to out at level (a level of LogLevelEnv).
func NewRecordHandler(mode CartridgeLogMode, level string, out io.Writer) *RecordHandler {
	handler := &RecordHandler{mode: mode, out: out, lock: &sync.Mutex{}}
	if level == "off" {
		handler.off = true
	} else {
		handler.level = recordLevels[level]
	}
	return handler
}

func (h *RecordHandler) Enabled(_ context.Context, level slog.Level) bool {
	return !h.off && level >= h.level
}

func (h *RecordHandler) Handle(_ context.Context, record slog.Record) error {
	target := filepath.Base(os.Args[0])
	var rest strings.Builder
	prefix := strings.Join(h.groups, ".")
	add := func(attr slog.Attr) bool {
		key := attr.Key
		if prefix != "" {
			key = prefix + "." + key
		}
		if key == "target" {
			target = attr.Value.String()
			return true
		}
		fmt.Fprintf(&rest, " %s=%s", key, attr.Value.String())
		return true
	}
	for _, attr := range h.attrs {
		add(attr)
	}
	record.Attrs(add)
	message := record.Message + rest.String()
	level := RecordLevelOf(record.Level)
	var line string
	if h.mode == LogRecords {
		line = LogRecord{Level: level, Target: target, Message: message}.ToLine()
	} else {
		line = fmt.Sprintf("[%s] %s", level, message)
	}
	h.lock.Lock()
	defer h.lock.Unlock()
	// One write of the whole line, so lines from goroutines never interleave.
	_, err := io.WriteString(h.out, line+"\n")
	return err
}

func (h *RecordHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := *h
	next.attrs = append(append([]slog.Attr{}, h.attrs...), attrs...)
	return &next
}

func (h *RecordHandler) WithGroup(name string) slog.Handler {
	next := *h
	next.groups = append(append([]string{}, h.groups...), name)
	return &next
}

// InstallCartridgeLogging makes the handler that writes this cartridge's log
// to stderr at level the process's default slog logger, which the log package
// writes through too. The runtime owns the default logger of a cartridge's
// process; a cartridge logs through it rather than setting its own.
func InstallCartridgeLogging(mode CartridgeLogMode, level string) {
	slog.SetDefault(slog.New(NewRecordHandler(mode, level, os.Stderr)))
}
