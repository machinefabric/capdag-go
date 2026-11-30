package bifaci

// A cartridge's own log: what its code, and the packages it uses, log with
// log/slog while it handles a request, carried to the host as that request's
// LOG frames. Mirrors capdag::bifaci::cartridge_log.
//
// A cartridge writes nothing on stderr: what anyone sees of a cartridge is
// the frames it sends. The runtime makes a handler that sends each record
// the default slog logger. A record logged with a context that carries a
// request (Request.Context, or WithRequest for a handler registered as a
// function) becomes a LOG frame on that request: the record's level as the
// frame's level, its message (then its attributes as " key=value") as the
// frame's message, and the internal attribution class, since a record is the
// cartridge reporting on its own working. A goroutine the handler starts
// logs to the request by being given that context. A handler that means
// another class, or one argument, says so through its StreamEmitter's
// EmitLog, which takes the class typed. A record logged with no request in
// its context goes nowhere, and so does what the log package writes.
//
// The host passes the level it listens at in LogLevelEnv when it starts the
// cartridge ("off", "error", "warn", "info", "debug" or "trace"); records at
// that level and above are sent, and without the variable, those at "warn"
// and above. A value that names no level stops the cartridge before its
// handshake. Go's slog has no trace level: LevelTrace is the one used.

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// LogLevelEnv is the environment variable a host starts a cartridge with: the
// level the host listens at, and so the level the cartridge sends at.
const LogLevelEnv = "CAPDAG_CARTRIDGE_LOG"

// LevelTrace is the slog level of a trace record.
const LevelTrace = slog.LevelDebug - 4

// LogLevels are the levels of LogLevelEnv, in order.
var LogLevels = []string{"off", "error", "warn", "info", "debug", "trace"}

// DefaultLogLevel is the level a cartridge sends at when its host names none.
const DefaultLogLevel = "warn"

var slogLevels = map[string]slog.Level{
	"error": slog.LevelError,
	"warn":  slog.LevelWarn,
	"info":  slog.LevelInfo,
	"debug": slog.LevelDebug,
	"trace": LevelTrace,
}

// LevelWordOf is the level word a slog level is: trace below debug.
func LevelWordOf(level slog.Level) string {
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
// cartridge with, so a cartridge sends what the host would log and no more.
// Always one of LogLevels.
func HostLogLevel(logger *slog.Logger) string {
	ctx := context.Background()
	for _, level := range []string{"trace", "debug", "info", "warn", "error"} {
		if logger.Enabled(ctx, slogLevels[level]) {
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

type requestKey struct{}

// WithRequest is ctx carrying the request emitter sends on: a record logged
// with it is a LOG frame of that request.
func WithRequest(ctx context.Context, emitter StreamEmitter) context.Context {
	return context.WithValue(ctx, requestKey{}, emitter)
}

// Context is a context carrying this request: a record logged with it (as
// slog.WarnContext(req.Context(), ...)) is one of the request's LOG frames.
func (r *Request) Context() context.Context {
	return WithRequest(context.Background(), r.emitter)
}

// LogFrameHandler is the slog handler that sends each record logged with a
// request in its context as that request's LOG frame.
type LogFrameHandler struct {
	level  slog.Level
	off    bool
	attrs  []slog.Attr
	groups []string
}

// NewLogFrameHandler sends at level (a level of LogLevelEnv) and above.
func NewLogFrameHandler(level string) *LogFrameHandler {
	if level == "off" {
		return &LogFrameHandler{off: true}
	}
	return &LogFrameHandler{level: slogLevels[level]}
}

func (h *LogFrameHandler) Enabled(_ context.Context, level slog.Level) bool {
	return !h.off && level >= h.level
}

func (h *LogFrameHandler) Handle(ctx context.Context, record slog.Record) error {
	emitter, ok := ctx.Value(requestKey{}).(StreamEmitter)
	if !ok || emitter == nil {
		return nil // Logged with no request: it goes nowhere.
	}
	var text strings.Builder
	text.WriteString(record.Message)
	prefix := strings.Join(h.groups, ".")
	add := func(attr slog.Attr) bool {
		key := attr.Key
		if prefix != "" {
			key = prefix + "." + key
		}
		fmt.Fprintf(&text, " %s=%s", key, attr.Value.String())
		return true
	}
	for _, attr := range h.attrs {
		add(attr)
	}
	record.Attrs(add)
	message := text.String()
	if strings.TrimSpace(message) == "" {
		return nil // A LOG frame says something.
	}
	emitter.EmitLog(LevelWordOf(record.Level), AttributionClassInternal, message, nil)
	return nil
}

func (h *LogFrameHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := *h
	next.attrs = append(append([]slog.Attr{}, h.attrs...), attrs...)
	return &next
}

func (h *LogFrameHandler) WithGroup(name string) slog.Handler {
	next := *h
	next.groups = append(append([]string{}, h.groups...), name)
	return &next
}

// InstallCartridgeLogging makes the handler that sends this cartridge's
// records at level, as the LOG frames of their requests, the process's
// default slog logger. The runtime owns the default logger of a cartridge's
// process; a cartridge logs through it rather than setting its own.
func InstallCartridgeLogging(level string) {
	slog.SetDefault(slog.New(NewLogFrameHandler(level)))
}
