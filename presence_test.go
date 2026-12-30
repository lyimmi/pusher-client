package pusher

import (
	"context"
	"encoding/json"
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

type presenceUserInfo struct {
	Name string `json:"name"`
}

func decodePresenceUserInfo(raw json.RawMessage) (presenceUserInfo, error) {
	var info presenceUserInfo
	if len(raw) == 0 {
		return info, nil
	}
	err := json.Unmarshal(raw, &info)
	return info, err
}

func TestParsePresenceMembersDecodesTypedInfo(t *testing.T) {
	data := mustJSONString(`{"presence":{"count":2,"ids":["42","7"],"hash":{"42":{"name":"Ada"},"7":{"name":"Bob"}}}}`)

	members, err := parsePresenceMembers(data, decodePresenceUserInfo)
	if err != nil {
		t.Fatalf("parsePresenceMembers: %v", err)
	}
	if len(members) != 2 {
		t.Fatalf("members = %d, want 2", len(members))
	}
	if members[0].UserID != "42" || members[0].UserInfo.Name != "Ada" {
		t.Errorf("first member = %+v, want 42/Ada", members[0])
	}
	if members[1].UserID != "7" || members[1].UserInfo.Name != "Bob" {
		t.Errorf("second member = %+v, want 7/Bob", members[1])
	}
}

func TestParseMemberWithoutUserInfoUsesZeroValue(t *testing.T) {
	called := false
	decode := func(json.RawMessage) (string, error) {
		called = true
		return "unexpected", nil
	}

	member, err := parseMember(mustJSONString(`{"user_id":"7"}`), decode)
	if err != nil {
		t.Fatalf("parseMember: %v", err)
	}
	if called {
		t.Fatal("decoder called for missing user_info")
	}
	if member.UserID != "7" || member.UserInfo != "" {
		t.Errorf("member = %+v, want user 7 with zero-value info", member)
	}
}

func TestParsePresenceMembersReturnsDecoderErrorAndMember(t *testing.T) {
	data := mustJSONString(`{"presence":{"count":1,"ids":["42"],"hash":{"42":{"name":"Ada"}}}}`)
	decode := func(json.RawMessage) (presenceUserInfo, error) {
		return presenceUserInfo{Name: "partial"}, errors.New("bad user_info")
	}

	members, err := parsePresenceMembers(data, decode)
	if err == nil || !strings.Contains(err.Error(), "42") {
		t.Fatalf("error = %v, want contextual decoder error for member 42", err)
	}
	if len(members) != 1 || members[0].UserID != "42" || members[0].UserInfo != (presenceUserInfo{}) {
		t.Fatalf("members = %+v, want member 42 with zero-value info", members)
	}
}

func TestParseMemberReturnsZeroValueOnDecoderError(t *testing.T) {
	decode := func(json.RawMessage) (presenceUserInfo, error) {
		return presenceUserInfo{Name: "partial"}, errors.New("bad user_info")
	}

	member, err := parseMember(json.RawMessage(`{"user_id":"42","user_info":{"name":"Ada"}}`), decode)
	if err == nil || !strings.Contains(err.Error(), "42") {
		t.Fatalf("error = %v, want contextual decoder error for member 42", err)
	}
	if member.UserID != "42" || member.UserInfo != (presenceUserInfo{}) {
		t.Fatalf("member = %+v, want user 42 with zero-value info", member)
	}
}

func TestParsePresenceMembersReturnsMalformedPayloadError(t *testing.T) {
	_, err := parsePresenceMembers(json.RawMessage(`{"presence":`), decodePresenceUserInfo)
	if err == nil {
		t.Fatal("expected malformed snapshot error")
	}
}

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
		Host:     host,
		Insecure: true,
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

	ch, err := client.SubscribePresence("room", decodePresenceUserInfo)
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
	if me.UserInfo.Name != "Ada" {
		t.Errorf("me user_info = %+v", me.UserInfo)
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

	ch, err := client.SubscribePresence("room", decodePresenceUserInfo)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return ch.Members() != nil && ch.Members().Count() == 2 }) {
		t.Fatal("initial members not populated")
	}

	added := make(chan Member[presenceUserInfo], 1)
	removed := make(chan Member[presenceUserInfo], 1)
	ch.BindMemberAdded(func(m Member[presenceUserInfo]) { added <- m })
	ch.BindMemberRemoved(func(m Member[presenceUserInfo]) { removed <- m })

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
		if m.UserInfo.Name != "Cleo" {
			t.Errorf("added UserInfo = %+v, want Cleo", m.UserInfo)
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
		if m.UserInfo != (presenceUserInfo{}) {
			t.Errorf("removed UserInfo = %+v, want zero value for ID-only protocol payload", m.UserInfo)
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

func TestPresenceMemberRemovedWithoutUserInfo(t *testing.T) {
	server := newPresenceServer(t)
	client := presenceClient(t, server.host())

	var decodeCalls atomic.Int32
	decode := func(raw json.RawMessage) (presenceUserInfo, error) {
		decodeCalls.Add(1)
		return decodePresenceUserInfo(raw)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	ch, err := client.SubscribePresence("room", decode)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return ch.Members().Count() == 2 }) {
		t.Fatal("initial members not populated")
	}
	callsBeforeRemoval := decodeCalls.Load()

	removed := make(chan Member[presenceUserInfo], 1)
	ch.BindMemberRemoved(func(member Member[presenceUserInfo]) { removed <- member })
	server.push <- Event{
		Event:   eventMemberRemoved,
		Channel: "presence-room",
		Data:    mustJSONString(`{"user_id":"7"}`),
	}

	select {
	case member := <-removed:
		if member.UserID != "7" || member.UserInfo != (presenceUserInfo{}) {
			t.Errorf("removed member = %+v, want user 7 with zero-value info", member)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("member_removed not delivered")
	}
	if got := decodeCalls.Load(); got != callsBeforeRemoval {
		t.Errorf("decoder calls after ID-only removal = %d, want %d", got, callsBeforeRemoval)
	}
	if _, ok := ch.Members().Get("7"); ok {
		t.Error("member 7 should be gone")
	}
}

func TestPresenceDecoderErrorReported(t *testing.T) {
	server := newPresenceServer(t)
	client := presenceClient(t, server.host())
	errCh := make(chan error, 4)
	client.OnError(func(err error) { errCh <- err })

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	decode := func(json.RawMessage) (presenceUserInfo, error) {
		return presenceUserInfo{Name: "partial"}, errors.New("invalid metadata")
	}
	ch, err := client.SubscribePresence("room", decode)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	select {
	case err := <-errCh:
		if !strings.Contains(err.Error(), "decoding user_info") {
			t.Fatalf("unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected decoder error")
	}
	if !waitFor(t, 2*time.Second, func() bool { return ch.Members().Count() == 2 }) {
		t.Fatal("members with decoder errors should remain tracked")
	}
	for _, member := range ch.Members().Slice() {
		if member.UserInfo != (presenceUserInfo{}) {
			t.Errorf("member %q info = %+v, want zero value", member.UserID, member.UserInfo)
		}
	}
}

func TestSubscribePresenceRejectsDifferentMemberType(t *testing.T) {
	client := New("APP_KEY", Options{})
	defer client.Close()

	if _, err := client.SubscribePresence("room", decodePresenceUserInfo); err != nil {
		t.Fatalf("first subscribe: %v", err)
	}
	_, err := client.SubscribePresence("room", func(json.RawMessage) (int, error) {
		return 0, nil
	})
	if err == nil {
		t.Fatal("expected error when reusing channel name with a different member type")
	}
}

func TestSubscribePresenceReusesSameTypeChannel(t *testing.T) {
	client := New("APP_KEY", Options{})
	defer client.Close()

	firstCalls := 0
	secondCalls := 0
	firstDecoder := func(json.RawMessage) (presenceUserInfo, error) {
		firstCalls++
		return presenceUserInfo{Name: "first"}, nil
	}
	secondDecoder := func(json.RawMessage) (presenceUserInfo, error) {
		secondCalls++
		return presenceUserInfo{Name: "second"}, nil
	}
	first, err := client.SubscribePresence("room", firstDecoder)
	if err != nil {
		t.Fatalf("first subscribe: %v", err)
	}
	second, err := client.SubscribePresence("room", secondDecoder)
	if err != nil {
		t.Fatalf("second subscribe: %v", err)
	}
	if first != second {
		t.Fatal("same-type subscription should reuse the channel")
	}

	first.handleSubscriptionSucceeded([]byte(mustJSONString(`{"presence":{"count":1,"ids":["42"],"hash":{"42":{"name":"Ada"}}}}`)))
	member, ok := first.Members().Get("42")
	if !ok || member.UserInfo.Name != "first" {
		t.Fatalf("member = %+v, present=%v; want original decoder's value", member, ok)
	}
	if firstCalls != 1 || secondCalls != 0 {
		t.Errorf("decoder calls: first=%d second=%d, want 1 and 0", firstCalls, secondCalls)
	}
}

func TestChannelAsReturnsTypedHandle(t *testing.T) {
	client := New("APP_KEY", Options{})
	defer client.Close()

	ch, err := client.SubscribePresence("room", decodePresenceUserInfo)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	got, ok := client.ChannelAs[presenceUserInfo]("presence-room")
	if !ok || got != ch {
		t.Fatalf("ChannelAs returned (%p, %v), want (%p, true)", got, ok, ch)
	}
	if _, ok := client.ChannelAs[int]("presence-room"); ok {
		t.Fatal("ChannelAs should fail for a different member type")
	}
	if _, ok := client.ChannelAs[presenceUserInfo]("missing"); ok {
		t.Fatal("ChannelAs should fail for a missing channel")
	}
	handle := client.Channel("presence-room")
	if handle == nil || handle.ChannelName() != "presence-room" {
		t.Fatalf("Channel handle = %v, want presence-room", handle)
	}
	if handle.IsSubscribed() {
		t.Fatal("new channel should not be subscribed")
	}
	unbind := handle.Bind("test", func(Event) {})
	unbind()
}

func TestPresenceBindsInternalEventsUnchanged(t *testing.T) {
	client := New("APP_KEY", Options{})
	defer client.Close()
	ch, err := client.SubscribePresence("room", decodePresenceUserInfo)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	events := make(chan string, 2)
	ch.Bind(eventSubscriptionSucceeded, func(ev Event) { events <- ev.Event })
	ch.Bind(eventMemberAdded, func(ev Event) { events <- ev.Event })

	client.routeEvent(Event{
		Event:   eventSubscriptionSucceeded,
		Channel: "presence-room",
		Data:    mustJSONString(`{"presence":{"count":1,"ids":["42"],"hash":{"42":{"name":"Ada"}}}}`),
	})
	client.routeEvent(Event{
		Event:   eventMemberAdded,
		Channel: "presence-room",
		Data:    mustJSONString(`{"user_id":"7","user_info":{"name":"Bob"}}`),
	})

	for _, want := range []string{eventSubscriptionSucceeded, eventMemberAdded} {
		select {
		case got := <-events:
			if got != want {
				t.Errorf("bound event = %q, want %q", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("event %q was not dispatched", want)
		}
	}
}

func TestGenericMemberCallbacksStayOrdered(t *testing.T) {
	client := New("APP_KEY", Options{})
	defer client.Close()
	ch, err := client.SubscribePresence("room", decodePresenceUserInfo)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	received := make(chan string, 2)
	ch.BindMemberAdded(func(member Member[presenceUserInfo]) { received <- member.UserID })

	ch.handleMemberAdded([]byte(mustJSONString(`{"user_id":"1","user_info":{"name":"one"}}`)))
	ch.handleMemberAdded([]byte(mustJSONString(`{"user_id":"2","user_info":{"name":"two"}}`)))

	for _, want := range []string{"1", "2"} {
		select {
		case got := <-received:
			if got != want {
				t.Fatalf("callback user ID = %q, want %q", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("callback for user %q was not delivered", want)
		}
	}
}

func TestGenericMemberCallbackUnbindsOnce(t *testing.T) {
	client := New("APP_KEY", Options{})
	defer client.Close()
	ch, err := client.SubscribePresence("room", decodePresenceUserInfo)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	unbind := ch.BindMemberAdded(func(Member[presenceUserInfo]) {})
	unbind()
	unbind()

	ch.mu.RLock()
	defer ch.mu.RUnlock()
	if len(ch.memberAdded) != 0 {
		t.Fatalf("member handlers = %d, want 0 after repeated unbind", len(ch.memberAdded))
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
	var conns atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conns.Add(1)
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
		Insecure:          true,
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

	if c := conns.Load(); c != 1 {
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
