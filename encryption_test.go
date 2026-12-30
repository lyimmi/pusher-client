package pusher

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// encMockServer is a Pusher-protocol mock server that, on subscribe to an
// encrypted channel, pushes an encrypted event using the supplied secret.
type encMockServer struct {
	srv      *httptest.Server
	upgrader websocket.Upgrader
	secret   []byte

	mu       sync.Mutex
	received []Event
}

func newEncMockServer(t *testing.T, secret []byte) *encMockServer {
	t.Helper()
	m := &encMockServer{secret: secret}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *encMockServer) handle(w http.ResponseWriter, r *http.Request) {
	conn, err := m.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	_ = conn.WriteJSON(Event{
		Event: eventConnectionEstablished,
		Data:  mustJSONString(`{"socket_id":"7.7","activity_timeout":120}`),
	})

	for {
		var ev Event
		if err := conn.ReadJSON(&ev); err != nil {
			return
		}
		m.mu.Lock()
		m.received = append(m.received, ev)
		m.mu.Unlock()

		if ev.Event == eventSubscribe {
			var d struct {
				Channel string `json:"channel"`
			}
			_ = ev.Unmarshal(&d)
			_ = conn.WriteJSON(Event{
				Event:   eventSubscriptionSucceeded,
				Channel: d.Channel,
				Data:    mustJSONString(`{}`),
			})
			// Encrypt a payload and push it on the channel.
			payload, _ := EncryptPayload(m.secret, []byte(`{"message":"top-secret"}`))
			_ = conn.WriteJSON(Event{
				Event:   "my-event",
				Channel: d.Channel,
				Data:    payload,
			})
		}
	}
}

func (m *encMockServer) host() string {
	return strings.TrimPrefix(m.srv.URL, "http://")
}

func TestEncryptDecryptRoundTrip(t *testing.T) {
	secret := sha256.Sum256([]byte("a-channel-master-key"))
	plaintext := []byte(`{"hello":"world"}`)

	payload, err := EncryptPayload(secret[:], plaintext)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	got, err := DecryptPayload(secret[:], payload)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if string(got) != string(plaintext) {
		t.Fatalf("round trip = %q, want %q", got, plaintext)
	}
}

func TestDecryptWrongKeyFails(t *testing.T) {
	good := sha256.Sum256([]byte("good"))
	bad := sha256.Sum256([]byte("bad"))
	payload, _ := EncryptPayload(good[:], []byte(`{"x":1}`))
	if _, err := DecryptPayload(bad[:], payload); err == nil {
		t.Fatal("expected decryption to fail with wrong key")
	}
}

func TestChannelTypeForEncrypted(t *testing.T) {
	if got := channelTypeFor("private-encrypted-chat"); got != EncryptedChannel {
		t.Fatalf("channelTypeFor encrypted = %v, want EncryptedChannel", got)
	}
	// Must not be misclassified as a plain private channel.
	if got := channelTypeFor("private-chat"); got != PrivateChannel {
		t.Fatalf("channelTypeFor private = %v, want PrivateChannel", got)
	}
}

func TestSubscribeEncryptedDecryptsEvent(t *testing.T) {
	channel := "private-encrypted-room"
	secret := sha256.Sum256([]byte(channel + "master"))
	server := newEncMockServer(t, secret[:])

	auth := EncryptedAuthorizerFunc(func(socketID, ch string) (string, string, []byte, error) {
		return "key:sig", "", secret[:], nil
	})

	client := New("test-key", Options{
		Host:     server.host(),
		Insecure: true,
		Auth:     auth,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	ch, err := client.SubscribeEncrypted("room")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	got := make(chan string, 1)
	ch.Bind("my-event", func(ev Event) {
		var d struct {
			Message string `json:"message"`
		}
		_ = ev.Unmarshal(&d)
		got <- d.Message
	})

	select {
	case msg := <-got:
		if msg != "top-secret" {
			t.Fatalf("decrypted message = %q, want %q", msg, "top-secret")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for decrypted event")
	}
}

func TestDecryptForChannelRefreshesSharedSecret(t *testing.T) {
	oldSecret := sha256.Sum256([]byte("old-secret"))
	newSecret := sha256.Sum256([]byte("new-secret"))
	payload, err := EncryptPayload(newSecret[:], []byte(`{"message":"rotated"}`))
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}

	authCalls := 0
	client := New("test-key", Options{
		Auth: EncryptedAuthorizerFunc(func(socketID, ch string) (string, string, []byte, error) {
			authCalls++
			if socketID != "123.456" {
				t.Fatalf("socketID = %q, want %q", socketID, "123.456")
			}
			if ch != "private-encrypted-room" {
				t.Fatalf("channel = %q, want %q", ch, "private-encrypted-room")
			}
			return "key:sig", "", newSecret[:], nil
		}),
	})
	client.socketID = "123.456"

	ch := newChannel("private-encrypted-room", client, decodeNoMemberInfo)
	ch.setSharedSecret(oldSecret[:])
	ev := Event{
		Event:   "my-event",
		Channel: ch.Name,
		Data:    payload,
	}

	decrypted, ok := client.decryptForChannel(ch, ev)
	if !ok {
		t.Fatal("decryptForChannel returned ok=false")
	}
	if authCalls != 1 {
		t.Fatalf("auth calls = %d, want 1", authCalls)
	}
	if !bytes.Equal(ch.getSharedSecret(), newSecret[:]) {
		t.Fatal("channel shared secret was not refreshed")
	}

	var got struct {
		Message string `json:"message"`
	}
	if err := decrypted.Unmarshal(&got); err != nil {
		t.Fatalf("unmarshal decrypted event: %v", err)
	}
	if got.Message != "rotated" {
		t.Fatalf("message = %q, want %q", got.Message, "rotated")
	}
}

func TestSubscribeEncryptedWithoutKeyFails(t *testing.T) {
	server := newMockServer(t)
	// A plain AuthorizerFunc cannot supply a shared secret.
	auth := AuthorizerFunc(func(socketID, ch string) (string, string, error) {
		return "key:sig", "", nil
	})
	client := New("test-key", Options{Host: server.host(), Insecure: true, Auth: auth})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	if _, err := client.SubscribeEncrypted("room"); err != ErrEncryptionKeyMissing {
		t.Fatalf("err = %v, want ErrEncryptionKeyMissing", err)
	}
}

func TestTriggerRejectedOnEncryptedChannel(t *testing.T) {
	server := newMockServer(t)
	client := New("test-key", Options{Host: server.host(), Insecure: true})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	err := client.Trigger("private-encrypted-room", "client-typing", map[string]any{"a": 1})
	if err == nil || !strings.Contains(err.Error(), "encrypted") {
		t.Fatalf("err = %v, want ErrClientEventEncrypted", err)
	}
}
