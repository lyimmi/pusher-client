package pusher

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const testTimeout = 2 * time.Second

// scriptServer is a Pusher-protocol fake driven step by step by the test.
type scriptServer struct {
	srv      *httptest.Server
	upgrader websocket.Upgrader
	frames   chan Event

	mu    sync.Mutex
	conn  *websocket.Conn
	conns int

	rejecting bool
	closeCode int
}

func newScriptServer(t *testing.T) *scriptServer {
	t.Helper()
	s := &scriptServer{frames: make(chan Event, 100)}
	s.srv = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *scriptServer) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	rejecting := s.rejecting
	s.mu.Unlock()
	if rejecting {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	s.mu.Lock()
	s.conn = conn
	s.conns++
	if s.closeCode != 0 {
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(s.closeCode, ""), time.Now().Add(testTimeout))
		s.mu.Unlock()
		_, _, _ = conn.ReadMessage()
		return
	}
	// Socket IDs are "1.1", "2.1", ... per connection.
	_ = conn.WriteJSON(Event{
		Event: eventConnectionEstablished,
		Data:  mustJSONString(fmt.Sprintf(`{"socket_id":"%d.1","activity_timeout":120}`, s.conns)),
	})
	s.mu.Unlock()

	for {
		var ev Event
		if err := conn.ReadJSON(&ev); err != nil {
			return
		}
		if ev.Event != eventPing {
			s.frames <- ev
		}
	}
}

func (s *scriptServer) host() string {
	return strings.TrimPrefix(s.srv.URL, "http://")
}

// reject makes the server refuse upgrades while on is true.
func (s *scriptServer) reject(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rejecting = on
}

// closeOnConnect makes the server close new connections with code.
func (s *scriptServer) closeOnConnect(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCode = code
}

func (s *scriptServer) connCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conns
}

// next returns the next frame sent by the client.
func (s *scriptServer) next(t *testing.T) Event {
	t.Helper()
	return recv(t, s.frames)
}

// idle fails if the client sends a frame within d.
func (s *scriptServer) idle(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case ev := <-s.frames:
		t.Fatalf("unexpected frame %s %s", ev.Event, ev.Data)
	case <-time.After(d):
	}
}

// send pushes an event with double-encoded data, as Pusher does.
func (s *scriptServer) send(t *testing.T, event, channel, data string) {
	t.Helper()
	s.sendRaw(t, Event{Event: event, Channel: channel, Data: mustJSONString(data)})
}

func (s *scriptServer) sendRaw(t *testing.T, ev Event) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.conn.WriteJSON(ev); err != nil {
		t.Fatalf("server write: %v", err)
	}
}

// closeWith sends a close frame on the current connection.
func (s *scriptServer) closeWith(t *testing.T, code int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.conn.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(code, ""), time.Now().Add(testTimeout))
	if err != nil {
		t.Fatalf("server close: %v", err)
	}
}

// connect returns a client connected to s and closed when the test ends.
func connect(t *testing.T, s *scriptServer, o Options) *Client {
	t.Helper()
	o.Host = s.host()
	o.Insecure = true
	c := New("k", o)
	t.Cleanup(func() { _ = c.Close() })
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	return c
}

func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting")
		panic("unreachable")
	}
}

// frameData decodes the data object of a frame sent by the client.
func frameData(t *testing.T, ev Event) map[string]string {
	t.Helper()
	var m map[string]string
	if err := json.Unmarshal(ev.Data, &m); err != nil {
		t.Fatalf("frame data %s: %v", ev.Data, err)
	}
	return m
}
