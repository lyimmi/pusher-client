package pusher

import (
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestClientEventUserID(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{Auth: signOnly})
	got := make(chan string, 1)
	c.Bind("client-x", func(ev Event) { got <- ev.UserID })
	if _, err := c.Subscribe("presence-a"); err != nil {
		t.Fatal(err)
	}
	s.next(t)
	s.sendRaw(t, Event{Event: "client-x", Channel: "presence-a", UserID: "7", Data: mustJSONString(`{}`)})

	if id := recv(t, got); id != "7" {
		t.Errorf("UserID = %q, want 7", id)
	}
}

func TestSubscriptionCount(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{})
	errs := make(chan error, 1)
	c.OnError(func(err error) { errs <- err })
	ch, err := c.Subscribe("a")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan struct{}, 2)
	ch.Bind("pusher:subscription_count", func(Event) { got <- struct{}{} })
	s.next(t)
	if n, ok := ch.SubscriptionCount(); ok || n != 0 {
		t.Fatalf("before = %d,%v", n, ok)
	}

	s.send(t, "pusher_internal:subscription_count", "a", `{"subscription_count":3}`)
	recv(t, got)
	if n, ok := ch.SubscriptionCount(); !ok || n != 3 {
		t.Errorf("count = %d,%v, want 3,true", n, ok)
	}

	s.send(t, "pusher_internal:subscription_count", "a", `{"subscription_count":"x"}`)
	recv(t, errs)
	if n, ok := ch.SubscriptionCount(); !ok || n != 3 {
		t.Errorf("after malformed = %d,%v, want 3,true", n, ok)
	}
	if len(got) != 0 {
		t.Error("malformed count was published")
	}
}

func TestUnbind(t *testing.T) {
	c := New("k", Options{})
	t.Cleanup(func() { _ = c.Close() })
	ch, err := c.SubscribePresence("p", decodeNoMemberInfo)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Subscribe("b"); err != nil {
		t.Fatal(err)
	}

	var calls []string
	handler := func(tag string) EventHandler {
		return func(Event) { calls = append(calls, tag) }
	}
	unbindA := ch.Bind("a", handler("a"))
	ch.Bind("b", handler("b"))
	ch.Bind("*", handler("*"))
	ch.BindMemberAdded(func(Member[struct{}]) { calls = append(calls, "member") })
	c.Bind("a", handler("client-a"))
	c.Bind("b", handler("client-b"))

	// fire routes the events and waits for the callback worker to drain.
	fire := func() []string {
		calls = nil
		c.routeEvent(Event{Event: "a", Channel: "presence-p"})
		c.routeEvent(Event{Event: "b", Channel: "presence-p"})
		c.routeEvent(Event{Event: eventMemberAdded, Channel: "presence-p", Data: mustJSONString(`{"user_id":"1"}`)})
		done := make(chan struct{})
		c.enqueueCallback(func() { close(done) })
		recv(t, done)
		return calls
	}

	ch.Unbind("a")
	c.Unbind("a")
	want := []string{"*", "b", "*", "client-b", "member", "*"}
	if got := fire(); !slices.Equal(got, want) {
		t.Errorf("after Unbind = %v, want %v", got, want)
	}

	ch.UnbindAll()
	c.UnbindAll()
	unbindA()
	if got := fire(); len(got) != 0 {
		t.Errorf("after UnbindAll = %v", got)
	}

	ch.Bind("a", handler("a"))
	c.Bind("b", handler("client-b"))
	if got := fire(); !slices.Equal(got, []string{"a", "client-b"}) {
		t.Errorf("after rebind = %v", got)
	}

	names := func() []string {
		var out []string
		for _, h := range c.Channels() {
			out = append(out, h.ChannelName())
		}
		slices.Sort(out)
		return out
	}
	if got := names(); !slices.Equal(got, []string{"b", "presence-p"}) {
		t.Errorf("Channels = %v", got)
	}
	c.Unsubscribe("b")
	if got := names(); !slices.Equal(got, []string{"presence-p"}) {
		t.Errorf("Channels after Unsubscribe = %v", got)
	}
}

func TestEndpointRequest(t *testing.T) {
	for _, tc := range []struct {
		json        bool
		contentType string
	}{
		{false, "application/x-www-form-urlencoded"},
		{true, "application/json"},
	} {
		var header http.Header
		var body map[string]string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			header = r.Header
			body = map[string]string{}
			if tc.json {
				_ = json.NewDecoder(r.Body).Decode(&body)
			} else {
				_ = r.ParseForm()
				for k := range r.PostForm {
					body[k] = r.PostForm.Get(k)
				}
			}
			_, _ = w.Write([]byte(`{"auth":"k:sig"}`))
		}))

		calls := 0
		auth := &EndpointAuthorizer{
			Endpoint: srv.URL,
			JSON:     tc.json,
			Params:   map[string]string{"a": "1", "socket_id": "evil"},
			ParamsFunc: func() map[string]string {
				calls++
				return map[string]string{"b": strconv.Itoa(calls), "channel_name": "evil"}
			},
			Headers:     map[string]string{"X-Token": "static"},
			HeadersFunc: func() map[string]string { return map[string]string{"X-Token": "fresh"} },
		}
		for n := 1; n <= 2; n++ {
			if _, _, err := auth.Authorize("9.9", "private-a"); err != nil {
				t.Fatal(err)
			}
			want := map[string]string{"socket_id": "9.9", "channel_name": "private-a", "a": "1", "b": strconv.Itoa(n)}
			if !maps.Equal(body, want) {
				t.Errorf("json=%v body = %v, want %v", tc.json, body, want)
			}
			if got := header.Get("Content-Type"); got != tc.contentType {
				t.Errorf("Content-Type = %q", got)
			}
			if got := header.Get("X-Token"); got != "fresh" {
				t.Errorf("X-Token = %q", got)
			}
		}
		srv.Close()
	}
}

func TestChannelName(t *testing.T) {
	c := New("k", Options{})
	for _, name := range []string{"", "a b", "#x", strings.Repeat("a", 165)} {
		if _, err := c.Subscribe(name); !errors.Is(err, ErrInvalidChannelName) {
			t.Errorf("Subscribe(%q) err = %v, want ErrInvalidChannelName", name, err)
		}
	}
	if got := c.Channels(); len(got) != 0 {
		t.Errorf("Channels = %v, want none", got)
	}
	for _, name := range []string{strings.Repeat("a", 164), "a_-=@,.;9"} {
		if _, err := c.Subscribe(name); err != nil {
			t.Errorf("Subscribe(%q): %v", name, err)
		}
	}
}

func TestTriggerBeforeSubscribed(t *testing.T) {
	s := newScriptServer(t)
	buf := &syncBuffer{}
	c := connect(t, s, Options{Debug: true, Logger: debugLogger(buf)})
	if err := c.Trigger("private-a", "client-x", nil); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); !strings.Contains(got, "before subscription succeeded") {
		t.Errorf("log = %s", got)
	}
}

func TestCacheMiss(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{})
	ch, err := c.Subscribe("cache-a")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan struct{}, 1)
	ch.Bind("pusher:cache_miss", func(Event) { got <- struct{}{} })
	s.next(t)
	s.send(t, "pusher:cache_miss", "cache-a", `{}`)
	recv(t, got)
}
