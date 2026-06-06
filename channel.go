package pusher

import (
	"strings"
	"sync"
)

// ChannelType classifies a channel by its name prefix.
type ChannelType int

const (
	// PublicChannel requires no authentication.
	PublicChannel ChannelType = iota

	// PrivateChannel has a "private-" prefix and requires auth.
	PrivateChannel

	// PresenceChannel has a "presence-" prefix and tracks members.
	PresenceChannel

	// EncryptedChannel has a "private-encrypted-" prefix. It requires auth and
	// its event payloads are end-to-end encrypted (NaCl secretbox).
	EncryptedChannel
)

func channelTypeFor(name string) ChannelType {
	switch {
	case strings.HasPrefix(name, "private-encrypted-"):
		return EncryptedChannel
	case strings.HasPrefix(name, "presence-"):
		return PresenceChannel
	case strings.HasPrefix(name, "private-"):
		return PrivateChannel
	default:
		return PublicChannel
	}
}

// Channel represents a subscription to a single Pusher channel. Use Bind to
// register handlers for events published on the channel.
type Channel struct {

	// Name is the unique identifier of the channel, typically used to subscribe and manage events.
	Name string

	// Type specifies the classification of the channel based on its name prefix, utilizing the ChannelType enum.
	Type ChannelType

	client *Client

	mu         sync.RWMutex
	handlers   map[string][]EventHandler
	subscribed bool

	// Presence-only state.
	members       *Members
	myID          string
	memberAdded   []MemberHandler
	memberRemoved []MemberHandler

	// Encrypted-only state: the per-channel shared secret used to decrypt
	// event payloads on a "private-encrypted-" channel.
	sharedSecret []byte
}

func newChannel(name string, client *Client) *Channel {
	ch := &Channel{
		Name:     name,
		Type:     channelTypeFor(name),
		client:   client,
		handlers: make(map[string][]EventHandler),
	}
	if ch.Type == PresenceChannel {
		ch.members = newMembers()
	}
	return ch
}

// Bind registers a handler for a named event on this channel. The returned
// function unbinds the handler when called.
func (c *Channel) Bind(event string, handler EventHandler) (unbind func()) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.handlers[event] = append(c.handlers[event], handler)
	idx := len(c.handlers[event]) - 1

	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		handlers := c.handlers[event]
		if idx < len(handlers) {
			c.handlers[event] = append(handlers[:idx], handlers[idx+1:]...)
		}
	}
}

// IsSubscribed reports whether the subscription has been acknowledged by Pusher.
func (c *Channel) IsSubscribed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.subscribed
}

// dispatch delivers an event to all handlers bound to its name.
func (c *Channel) dispatch(ev Event) {
	c.mu.RLock()
	handlers := append([]EventHandler(nil), c.handlers[ev.Event]...)
	all := append([]EventHandler(nil), c.handlers["*"]...)
	c.mu.RUnlock()

	for _, h := range handlers {
		h(ev)
	}
	for _, h := range all {
		h(ev)
	}
}

func (c *Channel) setSubscribed(v bool) {
	c.mu.Lock()
	c.subscribed = v
	c.mu.Unlock()
}

// Members returns the presence members of this channel, or nil if it is not a
// presence channel.
//
// The returned *Members is live and thread-safe; read it any
// time after the subscription has succeeded.
func (c *Channel) Members() *Members {
	return c.members
}

// BindMemberAdded registers a handler invoked when a member joins a presence
// channel. The returned function unbinds the handler. It is a no-op on
// non-presence channels.
func (c *Channel) BindMemberAdded(handler MemberHandler) (unbind func()) {
	if c.Type != PresenceChannel {
		return func() {}
	}
	c.mu.Lock()
	c.memberAdded = append(c.memberAdded, handler)
	idx := len(c.memberAdded) - 1
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if idx < len(c.memberAdded) {
			c.memberAdded = append(c.memberAdded[:idx], c.memberAdded[idx+1:]...)
		}
	}
}

// BindMemberRemoved registers a handler invoked when a member leaves a presence
// channel. The returned function unbinds the handler.
//
// It is a no-op on non-presence channels.
func (c *Channel) BindMemberRemoved(handler MemberHandler) (unbind func()) {
	if c.Type != PresenceChannel {
		return func() {}
	}
	c.mu.Lock()
	c.memberRemoved = append(c.memberRemoved, handler)
	idx := len(c.memberRemoved) - 1
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if idx < len(c.memberRemoved) {
			c.memberRemoved = append(c.memberRemoved[:idx], c.memberRemoved[idx+1:]...)
		}
	}
}

func (c *Channel) setMyID(id string) {
	c.mu.Lock()
	c.myID = id
	c.mu.Unlock()
}

// setSharedSecret stores the encryption key for an encrypted channel.
func (c *Channel) setSharedSecret(secret []byte) {
	c.mu.Lock()
	c.sharedSecret = secret
	c.mu.Unlock()
}

// getSharedSecret returns the encryption key for an encrypted channel, or nil.
func (c *Channel) getSharedSecret() []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.sharedSecret
}

// handleSubscriptionSucceeded populates the presence member set from the
// subscription_succeeded payload (no-op for non-presence channels).
func (c *Channel) handleSubscriptionSucceeded(data []byte) {
	if c.members == nil {
		return
	}
	c.mu.RLock()
	me := c.myID
	c.mu.RUnlock()
	c.members.reset(parsePresenceMembers(data), me)
}

// handleMemberAdded updates the member set and fires member-added handlers.
func (c *Channel) handleMemberAdded(data []byte) {
	if c.members == nil {
		return
	}
	member := parseMember(data)
	c.members.add(member)

	c.mu.RLock()
	handlers := append([]MemberHandler(nil), c.memberAdded...)
	c.mu.RUnlock()
	for _, h := range handlers {
		h(member)
	}
}

// handleMemberRemoved updates the member set and fires member-removed handlers.
func (c *Channel) handleMemberRemoved(data []byte) {
	if c.members == nil {
		return
	}
	member := parseMember(data)
	c.members.remove(member.UserID)

	c.mu.RLock()
	handlers := append([]MemberHandler(nil), c.memberRemoved...)
	c.mu.RUnlock()
	for _, h := range handlers {
		h(member)
	}
}
