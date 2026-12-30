package pusher

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer is a goroutine-safe buffer for capturing slog output in tests.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func debugLogger(buf *syncBuffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func TestDebugLoggingEmitsWhenEnabled(t *testing.T) {
	server := newMockServer(t)
	buf := &syncBuffer{}

	client := New("k", Options{
		Host:     server.host(),
		Insecure: true,
		Debug:    true,
		Logger:   debugLogger(buf),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	if _, err := client.Subscribe("my-channel"); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	// Give the read/subscribe path a moment to log.
	if !waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(buf.String(), "connection established")
	}) {
		t.Fatalf("expected debug logs, got:\n%s", buf.String())
	}

	out := buf.String()
	for _, want := range []string{
		"component=pusher-client",
		"dialing",
		"connection established",
		"state change",
		"subscribing",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("debug output missing %q\n---\n%s", want, out)
		}
	}
}

func TestDebugLoggingSilentWhenDisabled(t *testing.T) {
	server := newMockServer(t)
	buf := &syncBuffer{}

	client := New("k", Options{
		Host:     server.host(),
		Insecure: true,
		Debug:    false, // disabled
		Logger:   debugLogger(buf),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()
	if _, err := client.Subscribe("my-channel"); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	time.Sleep(200 * time.Millisecond)

	if got := buf.String(); got != "" {
		t.Errorf("expected no debug output when Debug=false, got:\n%s", got)
	}
}

func TestLoadConfigDebugFlag(t *testing.T) {
	clearPusherEnv(t)
	t.Setenv(EnvAppKey, "k")
	t.Setenv(EnvDebug, "true")

	_, opts, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !opts.Debug {
		t.Error("expected Debug=true from PUSHER_DEBUG")
	}
}

func TestDebugLoggingTriggerVisible(t *testing.T) {
	server := newMockServer(t)
	buf := &syncBuffer{}

	client := New("k", Options{
		Host:     server.host(),
		Insecure: true,
		Debug:    true,
		Logger:   debugLogger(buf),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	if err := client.Trigger("private-room", "client-typing", map[string]int{"n": 1}); err != nil {
		t.Fatalf("trigger: %v", err)
	}

	// The trigger must be visible both as an intent and as an actual wire send.
	if !waitFor(t, 2*time.Second, func() bool {
		out := buf.String()
		return strings.Contains(out, "triggering client event") &&
			strings.Contains(out, "event=client-typing") &&
			strings.Contains(out, "frame sent")
	}) {
		t.Fatalf("trigger not visible in debug log:\n%s", buf.String())
	}
}
