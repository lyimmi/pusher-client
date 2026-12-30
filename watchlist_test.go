package pusher

import (
	"slices"
	"testing"
	"time"
)

func TestWatchlist(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{})
	online := make(chan WatchlistEvent, 4)
	offline := make(chan WatchlistEvent, 4)
	other := make(chan Event, 4)
	failed := make(chan error, 1)
	unbind := c.Watchlist().Bind("online", func(ev WatchlistEvent) { online <- ev })
	c.Watchlist().Bind("offline", func(ev WatchlistEvent) { offline <- ev })
	c.Bind("*", func(ev Event) { other <- ev })
	c.OnError(func(err error) { failed <- err })

	const events = `{"events":[{"name":"online","user_ids":["1","2"]},{"name":"other","user_ids":[]},{"name":"offline","user_ids":["3"]}]}`
	s.send(t, "pusher_internal:watchlist_events", "", events)
	if ev := recv(t, online); ev.Name != "online" || !slices.Equal(ev.UserIDs, []string{"1", "2"}) {
		t.Errorf("online = %+v", ev)
	}
	if ev := recv(t, offline); !slices.Equal(ev.UserIDs, []string{"3"}) {
		t.Errorf("offline = %+v", ev)
	}

	unbind()
	s.send(t, "pusher_internal:watchlist_events", "", events)
	recv(t, offline)
	s.send(t, "pusher_internal:watchlist_events", "", `nonsense`)
	recv(t, failed)
	time.Sleep(50 * time.Millisecond)
	if len(online) != 0 || len(other) != 0 {
		t.Errorf("unexpected deliveries: %d online, %d global", len(online), len(other))
	}
}
