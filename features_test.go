package pusher

import (
	"slices"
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
