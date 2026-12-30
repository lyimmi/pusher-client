package pusher

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// mockServer is a minimal Pusher-protocol WebSocket server for tests.
type mockServer struct {
	srv      *httptest.Server
	upgrader websocket.Upgrader

	mu       sync.Mutex
	received []Event
}

func newMockServer(t *testing.T) *mockServer {
	t.Helper()
	m := &mockServer{}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockServer) handle(w http.ResponseWriter, r *http.Request) {
	conn, err := m.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	// Send connection_established immediately.
	established := Event{
		Event: eventConnectionEstablished,
		Data:  mustJSONString(`{"socket_id":"123.456","activity_timeout":120}`),
	}
	_ = conn.WriteJSON(established)

	for {
		var ev Event
		if err := conn.ReadJSON(&ev); err != nil {
			return
		}
		m.mu.Lock()
		m.received = append(m.received, ev)
		m.mu.Unlock()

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
			// Push a sample event on the channel.
			_ = conn.WriteJSON(Event{
				Event:   "my-event",
				Channel: d.Channel,
				Data:    mustJSONString(`{"message":"hello"}`),
			})
		case eventPing:
			_ = conn.WriteJSON(Event{Event: eventPong})
		}
	}
}

func (m *mockServer) wsURL() string {
	return "ws" + strings.TrimPrefix(m.srv.URL, "http")
}

func (m *mockServer) host() string {
	return strings.TrimPrefix(m.srv.URL, "http://")
}

// mustJSONString wraps a raw JSON string the way Pusher double-encodes data.
func mustJSONString(s string) json.RawMessage {
	b, _ := json.Marshal(s)
	return b
}

func TestConnectAndSubscribe(t *testing.T) {
	server := newMockServer(t)

	client := New("test-key", Options{
		Host:     server.host(),
		Insecure: true,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	if got := client.SocketID(); got != "123.456" {
		t.Fatalf("socket id = %q, want %q", got, "123.456")
	}
	if client.State() != StateConnected {
		t.Fatalf("state = %v, want connected", client.State())
	}

	ch, err := client.Subscribe("my-channel")
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	received := make(chan string, 1)
	ch.Bind("my-event", func(ev Event) {
		var data struct {
			Message string `json:"message"`
		}
		_ = ev.Unmarshal(&data)
		received <- data.Message
	})

	select {
	case msg := <-received:
		if msg != "hello" {
			t.Fatalf("message = %q, want %q", msg, "hello")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event")
	}

	// Wait briefly for the subscription_succeeded ack to be processed.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !ch.IsSubscribed() {
		time.Sleep(10 * time.Millisecond)
	}
	if !ch.IsSubscribed() {
		t.Fatal("channel never reported subscribed")
	}
}

func TestPrivateChannelRequiresAuth(t *testing.T) {
	server := newMockServer(t)
	client := New("test-key", Options{Host: server.host(), Insecure: true})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	if _, err := client.Subscribe("private-room"); err != ErrAuthRequired {
		t.Fatalf("err = %v, want ErrAuthRequired", err)
	}
}

func TestChannelTypeFor(t *testing.T) {
	cases := map[string]ChannelType{
		"news":           PublicChannel,
		"private-chat":   PrivateChannel,
		"presence-lobby": PresenceChannel,
	}
	for name, want := range cases {
		if got := channelTypeFor(name); got != want {
			t.Errorf("channelTypeFor(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestTLSByDefault(t *testing.T) {
	for _, o := range []Options{{}, {Cluster: "eu"}, {Host: "example.test"}, {Port: 6001}} {
		u, err := New("k", o).opts.wsURL("k")
		if err != nil || !strings.HasPrefix(u, "wss://") {
			t.Errorf("%+v: url=%q err=%v", o, u, err)
		}
	}
}

func TestWSURL(t *testing.T) {
	opts := Options{Cluster: "eu"}.withDefaults()
	url, err := opts.wsURL("app123")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(url, "wss://ws-eu.pusher.com/app/app123?") {
		t.Fatalf("unexpected url: %s", url)
	}
	if !strings.Contains(url, "protocol=7") {
		t.Fatalf("missing protocol in url: %s", url)
	}
}
