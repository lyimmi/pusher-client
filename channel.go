package pusher

import (
	"encoding/json"
	"errors"
	"fmt"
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

// ChannelHandle exposes operations shared by channels with different member types.
type ChannelHandle interface {
	ChannelName() string
	Bind(string, EventHandler) func()
	Unbind(string)
	UnbindAll()
	IsSubscribed() bool
	SubscriptionCount() (int, bool)
}

type channelCore interface {
	ChannelHandle
	channelType() ChannelType
	setSubscribed(bool)
	beginSubscribe(socketID string) bool
	endSubscribe(socketID string)
	dispatch(ev Event, wildcard bool)
	handleSubscriptionSucceeded([]byte)
	handleMemberAdded([]byte) bool
	handleMemberRemoved([]byte) bool
	handleSubscriptionCount([]byte) bool
	setMyID(string)
	setSharedSecret([]byte)
	getSharedSecret() []byte
}

// Channel represents a subscription to a single Pusher channel. Use Bind to
// register handlers for events published on the channel.
type Channel[T any] struct {

	// Name is the unique identifier of the channel, typically used to subscribe and manage events.
	Name string

	// Type specifies the classification of the channel based on its name prefix, utilizing the ChannelType enum.
	Type ChannelType

	client *Client

	mu         sync.RWMutex
	handlers   map[string][]*eventHandlerBinding
	subscribed bool
	pending    string // socket ID of the unacknowledged attempt, if any
	count      int
	hasCount   bool

	// Presence-only state.
	members       *Members[T]
	myID          string
	memberAdded   []*memberHandlerBinding[T]
	memberRemoved []*memberHandlerBinding[T]
	decode        MemberDecoder[T]

	// Encrypted-only state: the per-channel shared secret used to decrypt
	// event payloads on a "private-encrypted-" channel.
	sharedSecret []byte
}

func newChannel[T any](name string, client *Client, decode MemberDecoder[T]) *Channel[T] {
	ch := &Channel[T]{
		Name:     name,
		Type:     channelTypeFor(name),
		client:   client,
		handlers: make(map[string][]*eventHandlerBinding),
		decode:   decode,
	}
	if ch.Type == PresenceChannel {
		ch.members = newMembers[T]()
	}
	return ch
}

func (c *Channel[T]) ChannelName() string { return c.Name }
func (c *Channel[T]) channelType() ChannelType {
	return c.Type
}

// Bind registers a handler for a named event on this channel. The returned
// function unbinds the handler when called.
func (c *Channel[T]) Bind(event string, handler EventHandler) (unbind func()) {
	binding := &eventHandlerBinding{handler: handler}
	c.mu.Lock()
	c.handlers[event] = append(c.handlers[event], binding)
	c.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.handlers[event] = removeEventBinding(c.handlers[event], binding)
		})
	}
}

// Unbind removes every handler bound to the event name on this channel.
func (c *Channel[T]) Unbind(event string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.handlers, event)
}

// UnbindAll removes every handler on this channel, including member handlers.
func (c *Channel[T]) UnbindAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.handlers)
	c.memberAdded, c.memberRemoved = nil, nil
}

// IsSubscribed reports whether the subscription has been acknowledged by Pusher.
func (c *Channel[T]) IsSubscribed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.subscribed
}

// SubscriptionCount returns the latest number of subscribers reported by the
// server, and false if none has been reported. Subscription counting must be
// enabled for the app.
func (c *Channel[T]) SubscriptionCount() (int, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.count, c.hasCount
}

// handleSubscriptionCount stores the count. It reports whether the payload was
// valid.
func (c *Channel[T]) handleSubscriptionCount(data []byte) bool {
	var payload struct {
		Count *int `json:"subscription_count"`
	}
	err := json.Unmarshal(unwrapJSONString(data), &payload)
	if err == nil && payload.Count == nil {
		err = errors.New("missing subscription_count")
	}
	if err != nil {
		c.client.reportError(fmt.Errorf("pusher: parsing subscription count: %w", err))
		return false
	}
	c.mu.Lock()
	c.count, c.hasCount = *payload.Count, true
	c.mu.Unlock()
	return true
}

// dispatch delivers an event to the handlers bound to its name and, when
// wildcard is set, to the "*" handlers.
func (c *Channel[T]) dispatch(ev Event, wildcard bool) {
	c.mu.RLock()
	handlers := append([]*eventHandlerBinding(nil), c.handlers[ev.Event]...)
	if wildcard {
		handlers = append(handlers, c.handlers["*"]...)
	}
	c.mu.RUnlock()

	for _, binding := range handlers {
		c.client.enqueueCallback(func() { binding.handler(ev) })
	}
}

func (c *Channel[T]) setSubscribed(v bool) {
	c.mu.Lock()
	c.subscribed = v
	c.pending = ""
	c.mu.Unlock()
}

// beginSubscribe marks the channel as pending on a connection. It returns false
// when the channel is already subscribed or pending on that connection.
func (c *Channel[T]) beginSubscribe(socketID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.subscribed || c.pending == socketID {
		return false
	}
	c.pending = socketID
	return true
}

// endSubscribe clears the pending mark of a failed attempt. A newer attempt on
// another connection keeps its mark.
func (c *Channel[T]) endSubscribe(socketID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending == socketID {
		c.pending = ""
	}
}

// Members returns the presence members of this channel, or nil if it is not a
// presence channel.
//
// The returned *Members is live and thread-safe; read it any
// time after the subscription has succeeded.
func (c *Channel[T]) Members() *Members[T] {
	return c.members
}

// BindMemberAdded registers a handler invoked when a member joins a presence
// channel. The returned function unbinds the handler. It is a no-op on
// non-presence channels.
func (c *Channel[T]) BindMemberAdded(handler MemberHandler[T]) (unbind func()) {
	if c.Type != PresenceChannel {
		return func() {}
	}
	binding := &memberHandlerBinding[T]{handler: handler}
	c.mu.Lock()
	c.memberAdded = append(c.memberAdded, binding)
	c.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.memberAdded = removeMemberBinding(c.memberAdded, binding)
		})
	}
}

// BindMemberRemoved registers a handler invoked when a member leaves a presence
// channel. The returned function unbinds the handler.
//
// It is a no-op on non-presence channels.
func (c *Channel[T]) BindMemberRemoved(handler MemberHandler[T]) (unbind func()) {
	if c.Type != PresenceChannel {
		return func() {}
	}
	binding := &memberHandlerBinding[T]{handler: handler}
	c.mu.Lock()
	c.memberRemoved = append(c.memberRemoved, binding)
	c.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.memberRemoved = removeMemberBinding(c.memberRemoved, binding)
		})
	}
}

type eventHandlerBinding struct {
	handler EventHandler
}

type memberHandlerBinding[T any] struct {
	handler MemberHandler[T]
}

func removeEventBinding(bindings []*eventHandlerBinding, target *eventHandlerBinding) []*eventHandlerBinding {
	for i, binding := range bindings {
		if binding == target {
			copy(bindings[i:], bindings[i+1:])
			bindings[len(bindings)-1] = nil
			return bindings[:len(bindings)-1]
		}
	}
	return bindings
}

func removeMemberBinding[T any](bindings []*memberHandlerBinding[T], target *memberHandlerBinding[T]) []*memberHandlerBinding[T] {
	for i, binding := range bindings {
		if binding == target {
			copy(bindings[i:], bindings[i+1:])
			bindings[len(bindings)-1] = nil
			return bindings[:len(bindings)-1]
		}
	}
	return bindings
}

func (c *Channel[T]) setMyID(id string) {
	c.mu.Lock()
	c.myID = id
	c.mu.Unlock()
}

// setSharedSecret stores the encryption key for an encrypted channel.
func (c *Channel[T]) setSharedSecret(secret []byte) {
	c.mu.Lock()
	c.sharedSecret = secret
	c.mu.Unlock()
}

// getSharedSecret returns the encryption key for an encrypted channel, or nil.
func (c *Channel[T]) getSharedSecret() []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.sharedSecret
}

// handleSubscriptionSucceeded populates the presence member set from the
// subscription_succeeded payload (no-op for non-presence channels).
func (c *Channel[T]) handleSubscriptionSucceeded(data []byte) {
	if c.members == nil {
		return
	}
	c.mu.RLock()
	me := c.myID
	c.mu.RUnlock()
	// Without channel_data the server identifies us as the signed-in user.
	if me == "" && c.client != nil && c.client.user != nil {
		me = c.client.user.ID()
	}
	members, err := parsePresenceMembers(data, c.decode)
	if err != nil && c.client != nil {
		c.client.reportError(err)
	}
	if members == nil {
		return
	}
	c.members.reset(members, me)
}

// handleMemberAdded updates the member set and fires member-added handlers. It
// reports whether a member was added.
func (c *Channel[T]) handleMemberAdded(data []byte) bool {
	if c.members == nil {
		return false
	}
	member, err := parseMember(data, c.decode)
	if err != nil && c.client != nil {
		c.client.reportError(err)
	}
	if member.UserID == "" {
		return false
	}
	c.members.add(member)

	c.mu.RLock()
	handlers := append([]*memberHandlerBinding[T](nil), c.memberAdded...)
	c.mu.RUnlock()
	for _, binding := range handlers {
		c.client.enqueueCallback(func() { binding.handler(member) })
	}
	return true
}

// handleMemberRemoved updates the member set and fires member-removed handlers.
// It reports whether the member was known.
func (c *Channel[T]) handleMemberRemoved(data []byte) bool {
	if c.members == nil {
		return false
	}
	member, err := parseMember(data, c.decode)
	if err != nil && c.client != nil {
		c.client.reportError(err)
	}
	if member.UserID == "" {
		return false
	}
	known := c.members.remove(member.UserID)

	c.mu.RLock()
	handlers := append([]*memberHandlerBinding[T](nil), c.memberRemoved...)
	c.mu.RUnlock()
	for _, binding := range handlers {
		c.client.enqueueCallback(func() { binding.handler(member) })
	}
	return known
}
