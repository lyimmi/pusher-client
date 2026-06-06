package pusher

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// controllableServer is a Pusher-protocol mock whose per-connection behaviour
// can be tuned for reconnection and keepalive tests.
type controllableServer struct {
	srv      *httptest.Server
	upgrader websocket.Upgrader

	connections int32 // total accepted connections

	// dropAfter, when > 0, closes the connection that many ms after it is
	// established (simulating an unstable link). Applied to every connection.
	dropAfter time.Duration

	// silent, when true, makes the server ignore client pings (never pong),
	// simulating a half-open connection.
	silent bool

	// pings counts pusher:ping frames received from the client.
	pings int32
}

func newControllableServer(t *testing.T) *controllableServer {
	t.Helper()
	c := &controllableServer{}
	c.srv = httptest.NewServer(http.HandlerFunc(c.handle))
	t.Cleanup(c.srv.Close)
	return c
}

func (s *controllableServer) host() string {
	return strings.TrimPrefix(s.srv.URL, "http://")
}

func (s *controllableServer) connCount() int {
	return int(atomic.LoadInt32(&s.connections))
}

func (s *controllableServer) pingCount() int {
	return int(atomic.LoadInt32(&s.pings))
}

func (s *controllableServer) handle(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	atomic.AddInt32(&s.connections, 1)

	_ = conn.WriteJSON(Event{
		Event: eventConnectionEstablished,
		Data:  mustJSONString(`{"socket_id":"1.1","activity_timeout":120}`),
	})

	if s.dropAfter > 0 {
		go func() {
			time.Sleep(s.dropAfter)
			conn.Close()
		}()
	}

	for {
		var ev Event
		if err := conn.ReadJSON(&ev); err != nil {
			return
		}
		switch ev.Event {
		case eventSubscribe:
			var d struct {
				Channel string `json:"channel"`
			}
			_ = ev.Unmarshal(&d)
			_ = conn.WriteJSON(Event{
				Event:   eventSubscriptionSucceeded,
				Channel: d.Channel,
				Data:    mustJSONString(`{}`),
			})
		case eventPing:
			atomic.AddInt32(&s.pings, 1)
			if !s.silent {
				_ = conn.WriteJSON(Event{Event: eventPong})
			}
		}
	}
}

func waitFor(t *testing.T, d time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

func TestReconnectAfterDrop(t *testing.T) {
	server := newControllableServer(t)
	server.dropAfter = 50 * time.Millisecond

	client := New("k", Options{
		Host:              server.host(),
		Secure:            false,
		AutoReconnect:     true,
		ReconnectInterval: 20 * time.Millisecond,
	})

	var states []ConnectionState
	var mu sync.Mutex
	client.OnStateChange(func(_, next ConnectionState) {
		mu.Lock()
		states = append(states, next)
		mu.Unlock()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	// The server drops every connection after 50ms, so the client should keep
	// reconnecting and accumulate multiple server-side connections.
	if !waitFor(t, 2*time.Second, func() bool { return server.connCount() >= 3 }) {
		t.Fatalf("expected >=3 reconnects, got %d", server.connCount())
	}

	mu.Lock()
	sawDisconnected := false
	for _, s := range states {
		if s == StateDisconnected {
			sawDisconnected = true
		}
	}
	mu.Unlock()
	if !sawDisconnected {
		t.Error("expected to observe a disconnected state during reconnection")
	}
}

func TestDeadConnectionDetectedByReadDeadline(t *testing.T) {
	server := newControllableServer(t)
	server.silent = true // never answers pings → half-open connection

	client := New("k", Options{
		Host:              server.host(),
		Secure:            false,
		AutoReconnect:     true,
		ActivityTimeout:   200 * time.Millisecond,
		PongTimeout:       150 * time.Millisecond,
		ReconnectInterval: 20 * time.Millisecond,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	// With no pong ever arriving, the read deadline (activity+pong ≈ 350ms)
	// must fire and force a reconnect, producing a second connection.
	if !waitFor(t, 3*time.Second, func() bool { return server.connCount() >= 2 }) {
		t.Fatalf("dead connection not detected; only %d connection(s)", server.connCount())
	}
}

func TestNoGoroutineLeakAcrossReconnects(t *testing.T) {
	server := newControllableServer(t)
	server.dropAfter = 40 * time.Millisecond

	client := New("k", Options{
		Host:              server.host(),
		Secure:            false,
		AutoReconnect:     true,
		ReconnectInterval: 10 * time.Millisecond,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}

	// Let several reconnect cycles happen.
	if !waitFor(t, 2*time.Second, func() bool { return server.connCount() >= 5 }) {
		t.Fatalf("expected several reconnects, got %d", server.connCount())
	}

	// Close and allow goroutines to wind down.
	if err := client.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	runtime.GC()

	before := runtime.NumGoroutine()
	time.Sleep(100 * time.Millisecond)
	after := runtime.NumGoroutine()

	// After Close, the goroutine count must be stable (no runaway growth).
	if after > before+2 {
		t.Errorf("goroutine count growing after close: before=%d after=%d", before, after)
	}
}

// TestIdleConnectionStaysAliveViaKeepalive is a regression test for an idle
// connection being killed by the read deadline because the keepalive ping was
// never sent. With a working keepalive, an idle connection must remain
// connected well past activityTimeout+pongTimeout, the server must observe
// pings, and no reconnect (new connection) should occur.
func TestIdleConnectionStaysAliveViaKeepalive(t *testing.T) {
	server := newControllableServer(t) // answers pings with pongs

	client := New("k", Options{
		Host:            server.host(),
		Secure:          false,
		AutoReconnect:   true,
		ActivityTimeout: 120 * time.Millisecond,
		PongTimeout:     80 * time.Millisecond, // readTimeout ≈ 200ms
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	// Stay idle for ~5x the read timeout. A broken keepalive would let the read
	// deadline (~200ms) close the connection; a working one keeps it open.
	time.Sleep(1 * time.Second)

	if got := client.State(); got != StateConnected {
		t.Fatalf("state = %v, want connected (idle connection was dropped)", got)
	}
	if c := server.connCount(); c != 1 {
		t.Fatalf("connCount = %d, want 1 (no reconnect expected for a healthy idle link)", c)
	}
	if p := server.pingCount(); p < 2 {
		t.Fatalf("server saw %d pings, want >= 2 (keepalive not pinging)", p)
	}
}
