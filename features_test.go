package pusher

import (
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
