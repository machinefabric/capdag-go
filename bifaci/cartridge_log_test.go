package bifaci

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

// sentLogs is a request's emitter: the LOG frames it was asked to send.
type sentLogs struct {
	StreamEmitter
	lock sync.Mutex
	sent [][3]string
}

func (s *sentLogs) EmitLog(level string, class AttributionClass, message string, _ *string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.sent = append(s.sent, [3]string{level, class.String(), message})
}

func (s *sentLogs) logs() [][3]string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return append([][3]string{}, s.sent...)
}

func sameLogs(t *testing.T, got, want [][3]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("sent %q, not %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("sent %q, not %q", got, want)
		}
	}
}

var internal = AttributionClassInternal.String()

// TEST7280: a record logged while a request is handled is a LOG frame on that
// request: its level, its message and attributes, and the internal class;
// records below the level the host asked for are not sent.
func Test7280_ARecordInARequestIsItsLogFrame(t *testing.T) {
	logger := slog.New(NewLogFrameHandler("info"))
	request := &sentLogs{}
	ctx := WithRequest(context.Background(), request)
	logger.WarnContext(ctx, "the copy is removed", slog.String("path", "/m"))
	logger.InfoContext(ctx, "fetched")
	logger.DebugContext(ctx, "not sent")
	sameLogs(t, request.logs(), [][3]string{
		{"warn", internal, "the copy is removed path=/m"},
		{"info", internal, "fetched"},
	})
}

// TEST7281: a record logged with no request goes nowhere, and each request's
// records go to that request alone.
func Test7281_ARecordOutsideARequestGoesNowhere(t *testing.T) {
	logger := slog.New(NewLogFrameHandler("warn"))
	first, second := &sentLogs{}, &sentLogs{}
	logger.Warn("before any request")
	logger.WarnContext(WithRequest(context.Background(), first), "first")
	logger.WarnContext(WithRequest(context.Background(), second), "second")
	logger.WarnContext(context.Background(), "after them")
	sameLogs(t, first.logs(), [][3]string{{"warn", internal, "first"}})
	sameLogs(t, second.logs(), [][3]string{{"warn", internal, "second"}})
}

// TEST7282: the level variable takes the six level words and nothing else,
// and a host names its own level as one of them.
func Test7282_LevelWords(t *testing.T) {
	for _, level := range LogLevels {
		t.Setenv(LogLevelEnv, level)
		if got, err := LogLevelFromEnv(); err != nil || got != level {
			t.Fatalf("%s read as %q (%v)", level, got, err)
		}
	}
	for _, wrong := range []string{"WARN", "warning", ""} {
		t.Setenv(LogLevelEnv, wrong)
		if _, err := LogLevelFromEnv(); err == nil || !strings.Contains(err.Error(), LogLevelEnv) {
			t.Fatalf("%q is refused naming the variable: %v", wrong, err)
		}
	}
	for _, level := range []slog.Level{slog.LevelError, slog.LevelWarn, slog.LevelInfo, slog.LevelDebug, LevelTrace} {
		logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: level}))
		named := HostLogLevel(logger)
		known := false
		for _, word := range LogLevels {
			known = known || word == named
		}
		if !known {
			t.Fatalf("a host at %v names %q", level, named)
		}
	}
}

// TEST7283: a goroutine the handler starts logs to the handler's request when
// given its context.
func Test7283_AGoroutineGivenTheRequestLogsToIt(t *testing.T) {
	logger := slog.New(NewLogFrameHandler("warn"))
	request := &sentLogs{}
	ctx := WithRequest(context.Background(), request)
	done := make(chan struct{})
	go func(ctx context.Context) {
		defer close(done)
		logger.WarnContext(ctx, "from the goroutine")
	}(ctx)
	<-done
	sameLogs(t, request.logs(), [][3]string{{"warn", internal, "from the goroutine"}})
}

// TEST7284: a cartridge started with a level the variable does not name stops
// before its handshake, naming the variable.
func Test7284_AnUnknownLevelStopsTheCartridgeBeforeItsHandshake(t *testing.T) {
	t.Setenv(LogLevelEnv, "loud")
	err := (&CartridgeRuntime{}).Run()
	if err == nil || !strings.Contains(err.Error(), LogLevelEnv) {
		t.Fatalf("the runtime stops naming the variable: %v", err)
	}
}
