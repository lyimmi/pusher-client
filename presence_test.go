package pusher

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// presenceServer is a Pusher-like server driving a full presence flow.
type presenceServer struct {
	srv      *httptest.Server
	upgrader websocket.Upgrader
	push     chan Event
}

func newPresenceServer(t *testing.T) *presenceServer {
	t.Helper()
	s := &presenceServer{push: make(chan Event, 8)}
	s.srv = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *presenceServer) host() string { return strings.TrimPrefix(s.srv.URL, "http://") }

func (s *presenceServer) handle(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	_ = conn.WriteJSON(Event{
		Event: eventConnectionEstablished,
		Data:  mustJSONString(`{"socket_id":"100.200","activity_timeout":120}`),
	})

	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			case ev := <-s.push:
				_ = conn.WriteJSON(ev)
			}
		}
	}()
	defer close(done)

	for {
		var ev Event
		if err := conn.ReadJSON(&ev); err != nil {
			return
		}
		if ev.Event != eventSubscribe {
			continue
		}
		var d struct {
			Channel string `json:"channel"`
		}
		_ = ev.Unmarshal(&d)
		// Route the ack through the single writer (push pump) to avoid
		// concurrent writes on the websocket.
		s.push <- Event{
			Event:   eventSubscriptionSucceeded,
			Channel: d.Channel,
			Data:    mustJSONString(`{"presence":{"count":2,"ids":["42","7"],"hash":{"42":{"name":"Ada"},"7":{"name":"Bob"}}}}`),
		}
	}
}

func presenceClient(t *testing.T, host string) *Client {
	t.Helper()
	return New("APP_KEY", Options{
		Host:   host,
		Secure: false,
		Auth: &SecretAuthorizer{
			Key:    "APP_KEY",
			Secret: "secret",
			Presence: func(string) (PresenceMemberData, error) {
				return PresenceMemberData{UserID: "42", UserInfo: map[string]string{"name": "Ada"}}, nil
			},
		},
	})
}

func TestPresenceMembersPopulated(t *testing.T) {
	server := newPresenceServer(t)
	client := presenceClient(t, server.host())

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	ch, err := client.SubscribePresence("room")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if ch.Name != "presence-room" {
		t.Fatalf("channel name = %q", ch.Name)
	}

	if !waitFor(t, 2*time.Second, func() bool { return ch.Members() != nil && ch.Members().Count() == 2 }) {
		t.Fatalf("members not populated; count=%d", ch.Members().Count())
	}

	members := ch.Members()
	if _, ok := members.Get("7"); !ok {
		t.Error("expected member 7 present")
	}

	me, ok := members.Me()
	if !ok {
		t.Fatal("Me() not resolved")
	}
	if me.UserID != "42" {
		t.Errorf("me.UserID = %q, want 42", me.UserID)
	}
	var info struct {
		Name string `json:"name"`
	}
	if err := me.Unmarshal(&info); err != nil || info.Name != "Ada" {
		t.Errorf("me user_info = %+v err=%v", info, err)
	}
}

func TestPresenceMemberAddedRemoved(t *testing.T) {
	server := newPresenceServer(t)
	client := presenceClient(t, server.host())

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	ch, err := client.SubscribePresence("room")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return ch.Members() != nil && ch.Members().Count() == 2 }) {
		t.Fatal("initial members not populated")
	}

	added := make(chan Member, 1)
	removed := make(chan Member, 1)
	ch.BindMemberAdded(func(m Member) { added <- m })
	ch.BindMemberRemoved(func(m Member) { removed <- m })

	server.push <- Event{
		Event:   eventMemberAdded,
		Channel: "presence-room",
		Data:    mustJSONString(`{"user_id":"99","user_info":{"name":"Cleo"}}`),
	}
	select {
	case m := <-added:
		if m.UserID != "99" {
			t.Errorf("added UserID = %q, want 99", m.UserID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("member_added not delivered")
	}
	if ch.Members().Count() != 3 {
		t.Errorf("count after add = %d, want 3", ch.Members().Count())
	}

	server.push <- Event{
		Event:   eventMemberRemoved,
		Channel: "presence-room",
		Data:    mustJSONString(`{"user_id":"7"}`),
	}
	select {
	case m := <-removed:
		if m.UserID != "7" {
			t.Errorf("removed UserID = %q, want 7", m.UserID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("member_removed not delivered")
	}
	if _, ok := ch.Members().Get("7"); ok {
		t.Error("member 7 should be gone")
	}
	if ch.Members().Count() != 2 {
		t.Errorf("count after remove = %d, want 2", ch.Members().Count())
	}
}

func TestServerCloseErrorFatal(t *testing.T) {
	cases := map[int]bool{4001: true, 4100: false, 4200: false}
	for code, wantFatal := range cases {
		e := &ServerCloseError{Code: code}
		if e.Fatal() != wantFatal {
			t.Errorf("code %d Fatal() = %v, want %v", code, e.Fatal(), wantFatal)
		}
	}
}

func TestFatalCloseDisablesReconnect(t *testing.T) {
	var conns int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&conns, 1)
		up := websocket.Upgrader{}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.WriteJSON(Event{
			Event: eventConnectionEstablished,
			Data:  mustJSONString(`{"socket_id":"1.1","activity_timeout":120}`),
		})
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(4001, "app does not exist"),
			time.Now().Add(time.Second))
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	var (
		mu     sync.Mutex
		gotErr error
	)
	client := New("k", Options{
		Host:              strings.TrimPrefix(srv.URL, "http://"),
		Secure:            false,
		AutoReconnect:     true,
		ReconnectInterval: 10 * time.Millisecond,
	})
	client.OnError(func(err error) {
		mu.Lock()
		gotErr = err
		mu.Unlock()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	time.Sleep(300 * time.Millisecond)

	if c := atomic.LoadInt32(&conns); c != 1 {
		t.Errorf("server saw %d connections; fatal close must not reconnect", c)
	}
	mu.Lock()
	err := gotErr
	mu.Unlock()
	var sce *ServerCloseError
	if err == nil || !errors.As(err, &sce) || sce.Code != 4001 {
		t.Errorf("expected ServerCloseError code 4001, got %v", err)
	}
}

func TestTLSSkipVerifyOptionWiring(t *testing.T) {
	c := New("k", Options{TLSSkipVerify: true})
	if !c.opts.TLSSkipVerify {
		t.Fatal("TLSSkipVerify not retained")
	}
}
