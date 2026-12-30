package pusher

import (
	"fmt"
	"slices"
	"sync"
)

// WatchlistEvent reports that users on the signed-in user's watchlist changed
// state.
type WatchlistEvent struct {
	Name    string   `json:"name"` // "online" or "offline"
	UserIDs []string `json:"user_ids"`
}

type watchlistBinding struct {
	handler func(WatchlistEvent)
}

// Watchlist delivers the watchlist events of the signed-in user. It is returned
// by Client.Watchlist. The watchlist itself comes from the user_data used to
// sign in.
type Watchlist struct {
	mu       sync.RWMutex
	handlers map[string][]*watchlistBinding
}

// Bind registers a handler for "online" or "offline" events. The returned
// function unbinds the handler.
func (w *Watchlist) Bind(name string, handler func(WatchlistEvent)) (unbind func()) {
	binding := &watchlistBinding{handler: handler}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.handlers == nil {
		w.handlers = make(map[string][]*watchlistBinding)
	}
	w.handlers[name] = append(w.handlers[name], binding)

	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.handlers[name] = slices.DeleteFunc(w.handlers[name], func(b *watchlistBinding) bool {
			return b == binding
		})
	}
}

// Unbind removes every handler bound to the name.
func (w *Watchlist) Unbind(name string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.handlers, name)
}

// UnbindAll removes every watchlist handler.
func (w *Watchlist) UnbindAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	clear(w.handlers)
}

// Watchlist returns the handle for watchlist events.
func (c *Client) Watchlist() *Watchlist {
	return &c.watchlist
}

func (c *Client) handleWatchlist(ev Event) {
	var payload struct {
		Events []WatchlistEvent `json:"events"`
	}
	if err := ev.Unmarshal(&payload); err != nil {
		c.reportError(fmt.Errorf("pusher: parsing watchlist events: %w", err))
		return
	}
	for _, event := range payload.Events {
		c.watchlist.mu.RLock()
		handlers := slices.Clone(c.watchlist.handlers[event.Name])
		c.watchlist.mu.RUnlock()
		for _, binding := range handlers {
			c.enqueueCallback(func() { binding.handler(event) })
		}
	}
}
