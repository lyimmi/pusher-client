package pusher

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
)

// serverToUserPrefix starts the name of the channel carrying events sent to a
// signed-in user.
const serverToUserPrefix = "#server-to-user-"

// User is the signed-in user of a client, returned by Client.User. Its handlers
// receive the events the server sends to that user and stay bound across
// reconnects.
type User struct {
	// events holds the bindings; it is not a subscribed channel.
	events *Channel[struct{}]

	// sending is held while authenticating and queueing pusher:signin, so that
	// a connecting client cannot subscribe before the frame is queued.
	sending sync.Mutex

	mu      sync.RWMutex
	wanted  bool   // SignIn was called
	pending string // socket ID of the unacknowledged attempt, if any
	id      string
	data    json.RawMessage
}

func newUser(c *Client) *User {
	return &User{events: newChannel("", c, decodeNoMemberInfo)}
}

// ID returns the user ID, or "" when not signed in.
func (u *User) ID() string {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.id
}

// Data returns the user_data the user signed in with, or nil when not signed in.
func (u *User) Data() json.RawMessage {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.data
}

// Bind registers a handler for a server-to-user event, "*" for all of them, or
// "pusher:signin_error". The returned function unbinds the handler.
func (u *User) Bind(event string, handler EventHandler) (unbind func()) {
	return u.events.Bind(event, handler)
}

// Unbind removes every handler bound to the event name.
func (u *User) Unbind(event string) { u.events.Unbind(event) }

// UnbindAll removes every user handler.
func (u *User) UnbindAll() { u.events.UnbindAll() }

func (u *User) isWanted() bool {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.wanted
}

// begin marks a sign-in attempt on the connection. It reports false when the
// user is already signed in or pending on it.
func (u *User) begin(socketID string) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.wanted = true
	if u.id != "" || u.pending == socketID {
		return false
	}
	u.pending = socketID
	return true
}

func (u *User) end(socketID string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.pending == socketID {
		u.pending = ""
	}
}

// signedIn stores the user; an empty id signs out.
func (u *User) signedIn(id string, data json.RawMessage) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.id, u.data, u.pending = id, data, ""
}

// User returns the handle of the client's user.
func (c *Client) User() *User {
	return c.user
}

// SignIn authenticates the connection as a user with Options.UserAuth, now if
// connected, otherwise on connect, and again after every reconnect. Calling it
// again after a failure retries.
func (c *Client) SignIn() error {
	if c.opts.UserAuth == nil {
		return ErrUserAuthRequired
	}
	c.user.mu.Lock()
	c.user.wanted = true
	c.user.mu.Unlock()

	c.mu.RLock()
	state := c.state
	c.mu.RUnlock()
	switch state {
	case StateClosed:
		return ErrClosed
	case StateConnected:
		return c.sendSignIn()
	}
	return nil
}

func (c *Client) sendSignIn() error {
	c.user.sending.Lock()
	defer c.user.sending.Unlock()
	socketID := c.SocketID()
	if !c.user.begin(socketID) {
		return nil
	}
	auth, userData, err := c.opts.UserAuth.AuthenticateUser(socketID)
	if err != nil {
		c.user.end(socketID)
		// From another goroutine, as the caller may be a callback.
		go c.emitSignInError(err)
		return err
	}
	payload, _ := json.Marshal(map[string]string{"auth": auth, "user_data": userData})

	c.mu.RLock()
	defer c.mu.RUnlock()
	// Reconnected while authenticating: this request is stale.
	if c.socketID != socketID {
		return nil
	}
	if err := c.sendLocked(Event{Event: eventSignIn, Data: payload}); err != nil {
		c.user.end(socketID)
		return err
	}
	return nil
}

// handleSignInSuccess signs the user in and subscribes to its server-to-user
// channel. It reports whether the event was valid.
func (c *Client) handleSignInSuccess(ev Event) bool {
	var payload struct {
		UserData string `json:"user_data"`
	}
	var id string
	err := ev.Unmarshal(&payload)
	if err == nil {
		id, err = userID(payload.UserData)
	}
	if err != nil {
		c.user.signedIn("", nil)
		c.reportError(fmt.Errorf("pusher: sign-in: %w", err))
		go c.emitSignInError(err)
		return false
	}
	c.user.signedIn(id, json.RawMessage(payload.UserData))

	data, _ := json.Marshal(map[string]string{"channel": serverToUserPrefix + id})
	if err := c.send(Event{Event: eventSubscribe, Data: data}); err != nil {
		c.reportError(err)
	}
	return true
}

// handleUserEvent delivers an event of a server-to-user channel.
func (c *Client) handleUserEvent(ev Event) {
	if id := c.user.ID(); id == "" || ev.Channel != serverToUserPrefix+id {
		c.debug("ignoring event for another user", slog.String("channel", ev.Channel))
		return
	}
	if strings.HasPrefix(ev.Event, "pusher:") || strings.HasPrefix(ev.Event, "pusher_internal:") {
		if ev.Event == eventSubscriptionError || ev.Event == eventPublicSubscriptionError {
			c.reportError(parsePusherError(ev.Data))
		}
		return
	}
	c.user.events.dispatch(ev, true)
	c.deliver(nil, ev, true)
}

func (c *Client) emitSignInError(cause error) {
	ev := authErrorEvent(eventSignInError, "", cause)
	c.user.events.dispatch(ev, false)
	c.deliver(nil, ev, true)
}
