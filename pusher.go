// Package pusher implements a WebSocket client for the Pusher Channels
// protocol (protocol version 7). It supports public, private and presence
// channels, event binding, automatic ping/pong keepalive and optional
// automatic reconnection.
package pusher

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	sendQueueCapacity     = 32
	callbackQueueCapacity = 64
)

var validChannelName = regexp.MustCompile(`^[A-Za-z0-9_\-=@,.;]{1,164}$`)

// ConnectionState describes the lifecycle state of a Client.
type ConnectionState int

const (
	StateInitialized ConnectionState = iota
	StateConnecting
	StateConnected
	StateDisconnected
	StateClosed
	// StateUnavailable means no connection could be made for
	// Options.UnavailableTimeout; retries continue if AutoReconnect is set.
	StateUnavailable
)

func (s ConnectionState) String() string {
	switch s {
	case StateInitialized:
		return "initialized"
	case StateConnecting:
		return "connecting"
	case StateConnected:
		return "connected"
	case StateDisconnected:
		return "disconnected"
	case StateClosed:
		return "closed"
	case StateUnavailable:
		return "unavailable"
	default:
		return "unknown"
	}
}

// Client is a Pusher Channels client. Create one with New, then call Connect.
//
// A Client is safe for concurrent use by multiple goroutines: its methods may
// be called simultaneously from different goroutines. Event handlers execute
// serially on a callback worker, in the order events are dispatched. They
// should use Shutdown rather than Close to request shutdown from a callback.
type Client struct {
	key  string
	opts Options

	mu       sync.RWMutex
	conn     *websocket.Conn
	state    ConnectionState
	socketID string
	channels map[string]channelCore

	user *User

	watchlist Watchlist

	// connCancel stops the writeLoop/keepAlive goroutines bound to the current
	// connection. It is replaced on every (re)connect.
	connCancel context.CancelFunc

	// lastActivity records when the last frame was received, used to decide
	// when to ping and to detect dead connections via the read deadline.
	lastActivity time.Time

	// activityTimeout is the effective inactivity period before pinging. It may
	// be lowered to the value advertised by the server on connect.
	activityTimeout time.Duration

	// reconnecting guards against running more than one reconnect loop at once.
	reconnecting bool

	// lastCloseCode is the close code of the last lost connection.
	lastCloseCode int

	// global event handlers (bound via Bind on the client itself).
	globalHandlers map[string][]*eventHandlerBinding

	// state change & error callbacks.
	onStateChange func(prev, next ConnectionState)
	onError       func(error)

	writeMu sync.Mutex
	sendCh  chan Event

	ctx     context.Context
	cancel  context.CancelFunc
	closing bool
	wg      sync.WaitGroup

	done         chan struct{}
	shutdownOnce sync.Once

	callbackQueue    chan func()
	callbackStart    sync.Once
	callbackCtx      context.Context
	callbackCancel   context.CancelFunc
	callbackDone     chan struct{}
	shutdownCallback func()

	// logger is the resolved debug logger (never nil); debug emits only when
	// opts.Debug is true.
	logger *slog.Logger
}

// New creates a Client for the given application key and options.
func New(key string, opts Options) *Client {
	opts = opts.withDefaults()

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With(slog.String("component", "pusher-client"))

	callbackCtx, callbackCancel := context.WithCancel(context.Background())
	c := &Client{
		key:             key,
		opts:            opts,
		state:           StateInitialized,
		activityTimeout: opts.ActivityTimeout,
		channels:        make(map[string]channelCore),
		globalHandlers:  make(map[string][]*eventHandlerBinding),
		logger:          logger,
		done:            make(chan struct{}),
		callbackQueue:   make(chan func(), callbackQueueCapacity),
		callbackCtx:     callbackCtx,
		callbackCancel:  callbackCancel,
		callbackDone:    make(chan struct{}),
	}
	c.user = newUser(c)
	return c
}

func (c *Client) ensureCallbackWorker() {
	c.callbackStart.Do(func() {
		go c.callbackLoop()
	})
}

func (c *Client) callbackLoop() {
	defer close(c.callbackDone)
	for {
		select {
		case <-c.callbackCtx.Done():
			c.runShutdownCallback()
			return
		case callback := <-c.callbackQueue:
			if c.callbackCtx.Err() != nil {
				c.runShutdownCallback()
				return
			}
			callback()
		}
	}
}

func (c *Client) runShutdownCallback() {
	c.mu.Lock()
	callback := c.shutdownCallback
	c.shutdownCallback = nil
	c.mu.Unlock()
	if callback != nil {
		callback()
	}
}

func (c *Client) enqueueCallback(callback func()) {
	c.ensureCallbackWorker()
	c.mu.RLock()
	clientCtx := c.ctx
	c.mu.RUnlock()
	var clientDone <-chan struct{}
	if clientCtx != nil {
		clientDone = clientCtx.Done()
	}
	select {
	case <-c.callbackCtx.Done():
		return
	default:
	}
	// Queue without looking at clientDone while there is room, so callbacks
	// raised during Disconnect are not dropped.
	select {
	case c.callbackQueue <- callback:
		return
	default:
	}
	select {
	case c.callbackQueue <- callback:
	case <-c.callbackCtx.Done():
	case <-clientDone:
	}
}

// debug emits a debug-level log record when Debug mode is enabled. It is a
// cheap no-op otherwise.
func (c *Client) debug(msg string, attrs ...any) {
	if !c.opts.Debug {
		return
	}
	c.logger.Debug(msg, attrs...)
}

// OnStateChange registers a callback invoked asynchronously whenever the
// connection state changes.
func (c *Client) OnStateChange(fn func(prev, next ConnectionState)) {
	c.mu.Lock()
	c.onStateChange = fn
	c.mu.Unlock()
}

// OnError registers a callback invoked asynchronously when an error occurs.
func (c *Client) OnError(fn func(error)) {
	c.mu.Lock()
	c.onError = fn
	c.mu.Unlock()
}

// State returns the current connection state.
func (c *Client) State() ConnectionState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state
}

// Done returns a channel that closes after Shutdown has stopped all connection
// and callback workers.
func (c *Client) Done() <-chan struct{} {
	return c.done
}

// SocketID returns the socket ID assigned by Pusher after connecting.
func (c *Client) SocketID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.socketID
}

// Bind registers a global handler for an event regardless of channel. Use "*"
// to receive every event.
func (c *Client) Bind(event string, handler EventHandler) (unbind func()) {
	binding := &eventHandlerBinding{handler: handler}
	c.mu.Lock()
	if c.state == StateClosed || c.closing {
		c.mu.Unlock()
		return func() {}
	}
	c.globalHandlers[event] = append(c.globalHandlers[event], binding)
	c.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.globalHandlers[event] = removeEventBinding(c.globalHandlers[event], binding)
		})
	}
}

// Unbind removes every global handler bound to the event name.
func (c *Client) Unbind(event string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.globalHandlers, event)
}

// UnbindAll removes every global handler. Channel handlers are not affected.
func (c *Client) UnbindAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.globalHandlers)
}

// Connect establishes the WebSocket connection and blocks until the connection is established or the context is cancelled.
func (c *Client) Connect(ctx context.Context) error {
	c.mu.Lock()
	if c.state == StateConnected || c.state == StateConnecting || c.state == StateUnavailable {
		c.mu.Unlock()
		return ErrAlreadyConnected
	}
	if c.state == StateClosed || c.closing {
		c.mu.Unlock()
		return ErrClosed
	}
	c.closing = false
	c.ctx, c.cancel = context.WithCancel(ctx)
	c.sendCh = make(chan Event, sendQueueCapacity)
	c.activityTimeout = c.opts.ActivityTimeout
	prev := c.state
	c.state = StateConnecting
	stateHandler := c.onStateChange
	c.wg.Add(1)
	clientCtx := c.ctx
	c.mu.Unlock()
	defer c.wg.Done()
	c.ensureCallbackWorker()
	if stateHandler != nil {
		c.enqueueCallback(func() { stateHandler(prev, StateConnecting) })
	}

	c.debug("connect requested",
		slog.String("host", c.opts.Host),
		slog.String("cluster", c.opts.Cluster),
		slog.Bool("secure", !c.opts.Insecure))

	dialCtx, dialCancel := context.WithTimeout(clientCtx, c.opts.DialTimeout)
	defer dialCancel()
	defer c.armUnavailable()()

	err := c.dial(dialCtx)
	if err != nil {
		c.setState(StateDisconnected)
	}
	return err
}

func (c *Client) dial(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.setState(StateConnecting)

	urlStr, err := c.opts.wsURL(c.key)
	if err != nil {
		c.setState(StateDisconnected)
		return err
	}

	c.debug("dialing", slog.String("url", urlStr))

	// Use a dedicated dialer per client so TLS settings never mutate the
	// shared websocket.DefaultDialer.
	dialer := &websocket.Dialer{
		Proxy:            http.ProxyFromEnvironment,
		HandshakeTimeout: 45 * time.Second,
	}
	var stopWatch func() bool
	watched := make(chan struct{})
	dialer.NetDialContext = func(dialCtx context.Context, network, address string) (net.Conn, error) {
		raw, err := (&net.Dialer{}).DialContext(dialCtx, network, address)
		if err != nil {
			return nil, err
		}
		stopWatch = context.AfterFunc(ctx, func() {
			_ = raw.Close()
			close(watched)
		})
		return raw, nil
	}
	if c.opts.TLSConfig != nil {
		dialer.TLSClientConfig = c.opts.TLSConfig.Clone()
	} else if c.opts.TLSSkipVerify {
		dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // opt-in for dev
	}

	conn, _, err := dialer.DialContext(ctx, urlStr, nil)
	if stopWatch != nil && !stopWatch() {
		<-watched
	}
	if ctx.Err() != nil {
		if conn != nil {
			_ = conn.Close()
		}
		c.setState(StateDisconnected)
		return ctx.Err()
	}
	if err != nil {
		c.debug("dial failed", slog.Any("error", err))
		c.setState(StateDisconnected)
		return err
	}

	// Per-connection context so writeLoop/keepAlive for this socket can be  torn down independently on disconnect
	// (preventing goroutine leaks across reconnects).
	c.mu.Lock()
	if c.closing || c.state == StateClosed || c.ctx == nil || c.ctx.Err() != nil {
		c.mu.Unlock()
		_ = conn.Close()
		return ErrClosed
	}
	connCtx, connCancel := context.WithCancel(c.ctx)
	c.conn = conn
	c.connCancel = connCancel
	c.lastActivity = time.Now()
	c.mu.Unlock()

	_ = conn.SetReadDeadline(time.Now().Add(c.readTimeout()))

	// Wait for pusher:connection_established before reporting success.
	established := make(chan error, 1)

	c.wg.Add(1)
	go c.readLoop(conn, established)

	timer := time.NewTimer(c.readTimeout())
	defer timer.Stop()
	select {
	case err := <-established:
		if err != nil {
			c.abortConnection(conn, connCancel)
			return err
		}
	case <-ctx.Done():
		c.abortConnection(conn, connCancel)
		return ctx.Err()
	case <-timer.C:
		c.abortConnection(conn, connCancel)
		return ErrNotConnected
	}

	c.wg.Add(1)
	go c.writeLoop(connCtx, conn)
	c.wg.Add(1)
	go c.keepAlive(connCtx, conn)

	// Re-subscribe to any channels that existed before a reconnect.
	// Sign in first: presence subscriptions may rely on the user.
	if c.user.isWanted() {
		if err := c.sendSignIn(); err != nil {
			c.reportError(err)
		}
	}
	c.resubscribeAll()

	return nil
}

func (c *Client) abortConnection(conn *websocket.Conn, cancel context.CancelFunc) {
	c.mu.Lock()
	if c.conn == conn {
		c.conn = nil
		c.connCancel = nil
	}
	c.mu.Unlock()
	cancel()
	_ = conn.Close()
	c.setState(StateDisconnected)
}

func (c *Client) effectiveActivityTimeout() time.Duration {
	c.mu.RLock()
	at := c.activityTimeout
	c.mu.RUnlock()
	if at <= 0 {
		at = c.opts.ActivityTimeout
	}
	return at
}

func (c *Client) readTimeout() time.Duration {
	return c.effectiveActivityTimeout() + c.opts.PongTimeout
}

func (c *Client) readLoop(conn *websocket.Conn, established chan error) {
	defer c.wg.Done()

	if conn == nil {
		select {
		case established <- ErrNotConnected:
		default:
		}
		return
	}

	signalled := false
	signal := func(err error) {
		if !signalled {
			signalled = true
			established <- err
		}
	}

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			c.debug("read error", slog.Any("error", err))
			cause := translateCloseError(err)
			if _, ok := errors.AsType[*ServerCloseError](cause); ok {
				signal(cause)
			} else {
				signal(ErrNotConnected)
			}
			c.handleDisconnect(conn, cause)
			return
		}

		// Any inbound frame counts as activity: refresh the deadline so a
		// healthy connection is never torn down, and a silent (half-open)
		// connection trips the deadline within readTimeout().
		c.mu.Lock()
		c.lastActivity = time.Now()
		c.mu.Unlock()
		_ = conn.SetReadDeadline(time.Now().Add(c.readTimeout()))

		var ev Event
		if err := json.Unmarshal(raw, &ev); err != nil {
			c.reportError(err)
			continue
		}

		c.debug("frame received",
			slog.String("event", ev.Event),
			slog.String("channel", ev.Channel))

		switch ev.Event {
		case eventConnectionEstablished:
			var data connectionEstablishedData
			_ = ev.Unmarshal(&data)
			c.mu.Lock()
			c.socketID = data.SocketID
			if data.ActivityTimeout > 0 {
				serverAT := time.Duration(data.ActivityTimeout) * time.Second
				if serverAT < c.activityTimeout {
					c.activityTimeout = serverAT
				}
			}
			c.mu.Unlock()
			_ = conn.SetReadDeadline(time.Now().Add(c.readTimeout()))
			c.debug("connection established",
				slog.String("socket_id", data.SocketID),
				slog.Int("activity_timeout", data.ActivityTimeout))
			c.setState(StateConnected)
			signal(nil)
		case eventError:
			perr := parsePusherError(ev.Data)
			c.reportError(perr)
			signal(perr)
		case eventPing:
			c.debug("ping received, sending pong")
			c.sendOn(conn, pongEvent())
		case eventPong:
			c.debug("pong received")
		default:
			c.routeEvent(ev)
		}
	}
}

func (c *Client) routeEvent(ev Event) {
	if strings.HasPrefix(ev.Channel, serverToUserPrefix) {
		c.handleUserEvent(ev)
		return
	}
	if ev.Event == eventSignInSuccess && !c.handleSignInSuccess(ev) {
		return
	}
	if ev.Event == eventWatchlist {
		c.handleWatchlist(ev)
		return
	}

	var ch channelCore
	if ev.Channel != "" {
		c.mu.RLock()
		ch = c.channels[ev.Channel]
		c.mu.RUnlock()
	}

	// publish is false when the public twin of an internal event must be held back.
	publish := true
	if ch != nil {
		switch ev.Event {
		case eventSubscriptionSucceeded:
			ch.setSubscribed(true)
			ch.handleSubscriptionSucceeded(ev.Data)
		case eventSubscriptionError, eventPublicSubscriptionError:
			ch.setSubscribed(false)
			c.reportError(parsePusherError(ev.Data))
		case eventMemberAdded:
			publish = ch.handleMemberAdded(ev.Data)
		case eventMemberRemoved:
			publish = ch.handleMemberRemoved(ev.Data)
		case eventSubscriptionCount:
			publish = ch.handleSubscriptionCount(ev.Data)
		default:
			system := strings.HasPrefix(ev.Event, "pusher:") || strings.HasPrefix(ev.Event, "pusher_internal:")
			if ch.channelType() == EncryptedChannel && !system {
				decrypted, ok := c.decryptForChannel(ch, ev)
				if !ok {
					return
				}
				ev = decrypted
			}
		}
	}

	// An internal event with a public twin reaches only the handlers bound to
	// its exact name; "*" handlers see the public one.
	public, hasTwin := publicEventNames[ev.Event]
	c.deliver(ch, ev, !hasTwin)
	if hasTwin && publish {
		ev.Event = public
		c.deliver(ch, ev, true)
	}
}

// deliver sends an event to the channel handlers (ch may be nil) and then to
// the global ones.
func (c *Client) deliver(ch channelCore, ev Event, wildcard bool) {
	if ch != nil {
		ch.dispatch(ev, wildcard)
	}
	c.mu.RLock()
	handlers := append([]*eventHandlerBinding(nil), c.globalHandlers[ev.Event]...)
	if wildcard {
		handlers = append(handlers, c.globalHandlers["*"]...)
	}
	c.mu.RUnlock()
	for _, binding := range handlers {
		c.enqueueCallback(func() { binding.handler(ev) })
	}
}

// decryptForChannel decrypts the event payload for the specified channel and returns the decrypted event and success status.
// The method handles key refresh for encrypted channels in case of decryption failure due to key rotation.
func (c *Client) decryptForChannel(ch channelCore, ev Event) (Event, bool) {
	if secret := ch.getSharedSecret(); len(secret) > 0 {
		if plain, err := DecryptPayload(secret, ev.Data); err == nil {
			ev.Data = plain
			return ev, true
		}
	}

	// Refresh the key and retry once (handles server-side key rotation).
	c.debug("decrypt failed, refreshing shared secret",
		slog.String("channel", ch.ChannelName()))
	if err := c.refreshSharedSecret(ch); err != nil {
		c.reportError(fmt.Errorf("pusher: refreshing shared secret for %s: %w", ch.ChannelName(), err))
		return ev, false
	}
	plain, err := DecryptPayload(ch.getSharedSecret(), ev.Data)
	if err != nil {
		c.reportError(fmt.Errorf("pusher: decrypting event on %s: %w", ch.ChannelName(), err))
		return ev, false
	}
	ev.Data = plain
	return ev, true
}

func (c *Client) refreshSharedSecret(ch channelCore) error {
	if c.opts.Auth == nil {
		return ErrAuthRequired
	}
	_, _, secret, err := c.authorize(c.SocketID(), ch.ChannelName())
	if err != nil {
		return err
	}
	if len(secret) == 0 {
		return ErrEncryptionKeyMissing
	}
	ch.setSharedSecret(secret)
	return nil
}

func (c *Client) writeLoop(ctx context.Context, conn *websocket.Conn) {
	defer c.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-c.sendCh:
			if !ok {
				return
			}
			c.writeOn(conn, ev)
		}
	}
}

func (c *Client) keepAlive(ctx context.Context, conn *websocket.Conn) {
	defer c.wg.Done()

	pingAfter := c.effectiveActivityTimeout()
	if pingAfter <= 0 {
		pingAfter = defaultActivityTimeout
	}

	tolerance := min(pingAfter/16, 5*time.Second)
	pingAt := pingAfter - tolerance
	if pingAt <= 0 {
		pingAt = pingAfter
	}

	timer := time.NewTimer(pingAt)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			c.mu.RLock()
			idle := time.Since(c.lastActivity)
			c.mu.RUnlock()

			if idle >= pingAt {
				c.debug("sending keepalive ping", slog.Duration("idle", idle))
				c.sendOn(conn, pingEvent())
				timer.Reset(pingAfter)
			} else {
				wait := pingAt - idle
				if wait <= 0 {
					wait = time.Millisecond
				}
				timer.Reset(wait)
			}
		}
	}
}

func (c *Client) writeOn(conn *websocket.Conn, ev Event) {
	if conn == nil {
		return
	}
	c.writeMu.Lock()
	if c.opts.WriteTimeout > 0 {
		_ = conn.SetWriteDeadline(time.Now().Add(c.opts.WriteTimeout))
	}
	err := conn.WriteJSON(ev)
	c.writeMu.Unlock()
	if err != nil {
		c.debug("frame write failed",
			slog.String("event", ev.Event),
			slog.String("channel", ev.Channel),
			slog.Any("error", err))
		c.reportError(err)
		// A failed write means the link is broken; force the read side to
		// unblock so reconnection kicks in.
		_ = conn.Close()
		return
	}
	c.debug("frame sent",
		slog.String("event", ev.Event),
		slog.String("channel", ev.Channel))
}

// sendOn writes directly to a specific connection, bypassing the queue.
//
// Used for protocol control frames (ping/pong) tied to a known connection.
func (c *Client) sendOn(conn *websocket.Conn, ev Event) {
	c.writeOn(conn, ev)
}

func (c *Client) send(ev Event) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.sendLocked(ev)
}

// sendLocked queues a frame; the caller must hold c.mu.
func (c *Client) sendLocked(ev Event) error {
	if c.sendCh == nil || c.closing || c.state != StateConnected {
		return ErrNotConnected
	}
	select {
	case c.sendCh <- ev:
		c.debug("frame queued",
			slog.String("event", ev.Event),
			slog.String("channel", ev.Channel))
		return nil
	default:
		c.debug("frame dropped (send buffer full)",
			slog.String("event", ev.Event),
			slog.String("channel", ev.Channel))
		return ErrSendQueueFull
	}
}

func subscribe[T any](c *Client, channelName string, decode MemberDecoder[T]) (*Channel[T], error) {
	if !validChannelName.MatchString(channelName) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidChannelName, channelName)
	}
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	var ch *Channel[T]
	if existing, ok := c.channels[channelName]; ok {
		typed, ok := existing.(*Channel[T])
		if !ok {
			c.mu.Unlock()
			return nil, fmt.Errorf("pusher: channel %q already subscribed with a different member type", channelName)
		}
		ch = typed
	} else {
		ch = newChannel(channelName, c, decode)
		c.channels[channelName] = ch
	}
	connected := c.state == StateConnected
	c.mu.Unlock()

	if connected {
		return ch, c.sendSubscribe(ch)
	}
	return ch, nil
}

// Subscribe subscribes to a channel and returns its handle. For private and presence channels an Authorizer must be configured.
func (c *Client) Subscribe(channelName string) (*Channel[struct{}], error) {
	return subscribe(c, channelName, decodeNoMemberInfo)
}

// SubscribePrivate subscribes to a private channel, adding the "private-" prefix.
//
// An Authorizer must be configured.
func (c *Client) SubscribePrivate(name string) (*Channel[struct{}], error) {
	return c.Subscribe("private-" + name)
}

// SubscribePresence subscribes to a presence channel, adding the "presence-" prefix.
//
// The decoder converts each member's user_info value to T. An Authorizer must
// be configured; member data comes from the authorizer's channel_data.
//
// If decode is nil, the default decoder unmarshals user_info into T using encoding/json.
func (c *Client) SubscribePresence[T any](name string, decode MemberDecoder[T]) (*Channel[T], error) {
	if decode == nil {
		decode = func(raw json.RawMessage) (T, error) {
			var value T
			err := json.Unmarshal(raw, &value)
			return value, err
		}
	}
	return subscribe(c, "presence-"+name, decode)
}

// SubscribeEncrypted subscribes to an end-to-end encrypted channel, adding the "private-encrypted-" prefix.
//
// The configured Authorizer must implement EncryptedAuthorizer so the client can get the per-channel shared secret.
func (c *Client) SubscribeEncrypted(name string) (*Channel[struct{}], error) {
	return c.Subscribe("private-encrypted-" + name)
}

func (c *Client) sendSubscribe(ch channelCore) error {
	socketID := c.SocketID()
	if !ch.beginSubscribe(socketID) {
		return nil
	}
	err := c.writeSubscribe(ch, socketID)
	if err != nil {
		ch.endSubscribe(socketID)
	}
	return err
}

func (c *Client) writeSubscribe(ch channelCore, socketID string) error {
	channelName := ch.ChannelName()
	channelType := ch.channelType()
	data := map[string]string{"channel": channelName}
	apply := func() {}

	if channelType == PrivateChannel || channelType == PresenceChannel || channelType == EncryptedChannel {
		var err error
		if apply, err = c.authorizeSubscribe(ch, socketID, data); err != nil {
			// Cleared first so that a handler can retry. Emitted from another
			// goroutine because the caller may be a callback, which must not
			// block on the full callback queue.
			ch.endSubscribe(socketID)
			go c.emitSubscriptionError(ch, err)
			return err
		}
	}

	payload, _ := json.Marshal(data)

	// Held so that Unsubscribe cannot run between the check and the send.
	c.mu.RLock()
	defer c.mu.RUnlock()
	// Unsubscribed or reconnected while authorizing: this request is stale.
	if c.channels[channelName] != ch || c.socketID != socketID {
		return nil
	}
	apply()
	c.debug("subscribing", slog.String("channel", channelName))
	return c.sendLocked(Event{Event: eventSubscribe, Data: payload})
}

// authorizeSubscribe adds the authorization fields to a subscribe frame. The
// returned function stores the results on the channel; call it only if the
// attempt is still current.
func (c *Client) authorizeSubscribe(ch channelCore, socketID string, data map[string]string) (func(), error) {
	if c.opts.Auth == nil {
		return nil, ErrAuthRequired
	}
	channelName := ch.ChannelName()
	channelType := ch.channelType()
	c.debug("authorizing channel", slog.String("channel", channelName))
	auth, channelData, sharedSecret, err := c.authorize(socketID, channelName)
	if err != nil {
		c.debug("authorization failed",
			slog.String("channel", channelName),
			slog.Any("error", err))
		return nil, err
	}
	data["auth"] = auth
	if channelData != "" {
		data["channel_data"] = channelData
	}
	if channelType == EncryptedChannel && len(sharedSecret) == 0 {
		return nil, ErrEncryptionKeyMissing
	}
	return func() {
		// Remember our own user_id so presence "me" can be resolved.
		if channelType == PresenceChannel {
			ch.setMyID(userIDFromChannelData(channelData))
		}
		if channelType == EncryptedChannel {
			ch.setSharedSecret(sharedSecret)
		}
	}, nil
}

// emitSubscriptionError delivers the pusher:subscription_error event for a
// failed authorization.
func (c *Client) emitSubscriptionError(ch channelCore, cause error) {
	c.deliver(ch, authErrorEvent(eventPublicSubscriptionError, ch.ChannelName(), cause), true)
}

// authErrorEvent builds the event reporting a failed authorization.
func authErrorEvent(name, channel string, cause error) Event {
	payload := struct {
		Type   string `json:"type"`
		Error  string `json:"error"`
		Status int    `json:"status,omitempty"`
	}{Type: "AuthError", Error: cause.Error()}
	if httpErr, ok := errors.AsType[*AuthHTTPError](cause); ok {
		payload.Status = httpErr.Status
	}
	object, _ := json.Marshal(payload)
	// Double-encoded, like the data of server events.
	data, _ := json.Marshal(string(object))
	return Event{Event: name, Channel: channel, Data: data}
}

func (c *Client) authorize(socketID, channelName string) (auth string, channelData string, sharedSecret []byte, err error) {
	if ea, ok := c.opts.Auth.(EncryptedAuthorizer); ok {
		auth, channelData, sharedSecret, err = ea.AuthorizeEncrypted(socketID, channelName)
	} else {
		auth, channelData, err = c.opts.Auth.Authorize(socketID, channelName)
	}
	key := c.opts.EncryptionMasterKey
	if err == nil && len(sharedSecret) == 0 && len(key) == keySize &&
		channelTypeFor(channelName) == EncryptedChannel {
		sum := sha256.Sum256(append([]byte(channelName), key...))
		sharedSecret = sum[:]
	}
	return auth, channelData, sharedSecret, err
}

// Unsubscribe removes the subscription to a channel.
func (c *Client) Unsubscribe(channelName string) {
	c.mu.Lock()
	ch, ok := c.channels[channelName]
	delete(c.channels, channelName)
	connected := c.state == StateConnected
	c.mu.Unlock()
	if !ok {
		return
	}
	ch.setSubscribed(false)
	if connected {
		payload, err := json.Marshal(map[string]string{"channel": channelName})
		if err != nil {
			c.reportError(err)
			return
		}
		if err := c.send(Event{Event: eventUnsubscribe, Data: payload}); err != nil {
			c.reportError(err)
		}
	}
}

// Channel returns the existing channel handle for name or nil.
func (c *Client) Channel(name string) ChannelHandle {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.channels[name]
}

// Channels returns the handles of all registered channels in no particular order.
func (c *Client) Channels() []ChannelHandle {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]ChannelHandle, 0, len(c.channels))
	for _, ch := range c.channels {
		out = append(out, ch)
	}
	return out
}

// ChannelAs returns the existing channel as a typed handle. It returns false
// when the channel does not exist or has a different member type.
func (c *Client) ChannelAs[T any](name string) (*Channel[T], bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ch, ok := c.channels[name].(*Channel[T])
	return ch, ok
}

// Trigger sends a client event on a private or presence channel.
//
// Per the Pusher protocol, client events MUST be named with the "client-" prefix and can only be sent on private
// or presence channels. The feature must also be enabled in your app/server settings.
//
// Trigger validates these rules locally and returns ErrInvalidClientEvent / ErrClientEventChannel before hitting the server.
// It returns ErrSendQueueFull if the outbound queue cannot accept the event immediately.
func (c *Client) Trigger(channelName, event string, data any) error {
	if !strings.HasPrefix(event, clientEventPrefix) {
		return fmt.Errorf("%w: got %q", ErrInvalidClientEvent, event)
	}
	if t := channelTypeFor(channelName); t == PublicChannel {
		return fmt.Errorf("%w: %q is a public channel", ErrClientEventChannel, channelName)
	}
	if channelTypeFor(channelName) == EncryptedChannel {
		return fmt.Errorf("%w: %q", ErrClientEventEncrypted, channelName)
	}

	c.mu.RLock()
	state := c.state
	ch := c.channels[channelName]
	c.mu.RUnlock()
	if state != StateConnected {
		return ErrNotConnected
	}
	if ch == nil || !ch.IsSubscribed() {
		c.debug("triggering client event before subscription succeeded, Pusher may reject it",
			slog.String("channel", channelName),
			slog.String("event", event))
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	c.debug("triggering client event",
		slog.String("channel", channelName),
		slog.String("event", event))
	return c.send(Event{Event: event, Channel: channelName, Data: payload})
}

func (c *Client) resubscribeAll() {
	c.mu.RLock()
	chans := make([]channelCore, 0, len(c.channels))
	for _, ch := range c.channels {
		chans = append(chans, ch)
	}
	c.mu.RUnlock()
	for _, ch := range chans {
		if err := c.sendSubscribe(ch); err != nil {
			c.reportError(err)
		}
	}
}

// resetSubscriptions forgets subscribed and pending state, which does not
// survive the connection.
func (c *Client) resetSubscriptions() {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, ch := range c.channels {
		ch.setSubscribed(false)
	}
	c.user.signedIn("", nil)
}

func (c *Client) handleDisconnect(conn *websocket.Conn, cause error) {
	code := closeCode(cause)
	fatal := isFatalCode(code)

	c.mu.Lock()
	if c.conn != conn {
		c.mu.Unlock()
		return
	}
	closing := c.closing
	cancel := c.connCancel
	c.connCancel = nil
	conn = c.conn
	c.conn = nil
	c.lastCloseCode = code
	alreadyReconnecting := c.reconnecting
	startReconnect := !closing && c.opts.AutoReconnect && !fatal && !alreadyReconnecting
	if startReconnect {
		c.reconnecting = true
		c.wg.Add(1)
	}
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.Close()
	}

	c.resetSubscriptions()
	c.setState(StateDisconnected)
	if cause != nil && !closing {
		c.reportError(cause)
	}

	if !startReconnect {
		if fatal {
			c.debug("not reconnecting: fatal close code",
				slog.Int("code", code))
		}
		return
	}

	c.debug("scheduling reconnect")
	go func() {
		defer c.wg.Done()
		c.reconnect(code)
	}()
}

// translateCloseError converts a gorilla websocket close error into a typed ServerCloseError carrying the Pusher
// protocol close code, leaving other errors untouched.
func translateCloseError(err error) error {
	if ce, ok := errors.AsType[*websocket.CloseError](err); ok {
		return &ServerCloseError{Code: ce.Code, Reason: ce.Text}
	}
	return err
}

// closeCode returns the Pusher error code carried by err, or 0.
func closeCode(err error) int {
	if sce, ok := errors.AsType[*ServerCloseError](err); ok {
		return sce.Code
	}
	if pe, ok := errors.AsType[*PusherError](err); ok {
		return pe.Code
	}
	return 0
}

// isFatalCode reports whether code forbids reconnecting.
func isFatalCode(code int) bool {
	return code >= 4000 && code <= 4099
}

// reconnectDelay returns how long to wait before a reconnect attempt, following
// the Pusher close code ranges: 4200-4299 reconnect immediately the first time,
// 4100-4199 wait at least a second, anything else uses the jittered backoff.
func reconnectDelay(code, attempt int, backoff time.Duration) time.Duration {
	if code >= 4200 && code <= 4299 && attempt == 1 {
		return 0
	}
	delay := backoff
	if delay > 0 {
		delay = time.Duration(rand.Int63n(int64(delay)) + int64(delay)/2)
	}
	if code >= 4100 && code <= 4199 {
		delay = max(delay, time.Second)
	}
	return delay
}

// armUnavailable moves the client to StateUnavailable if it is still not
// connected after UnavailableTimeout. The returned func disarms it.
func (c *Client) armUnavailable() (disarm func()) {
	disarmed := false // guarded by c.mu
	timer := time.AfterFunc(c.opts.UnavailableTimeout, func() {
		c.setStateIf(StateUnavailable, func() bool {
			return !disarmed && !c.closing &&
				(c.state == StateConnecting || c.state == StateDisconnected)
		})
	})
	return func() {
		timer.Stop()
		c.mu.Lock()
		defer c.mu.Unlock()
		disarmed = true
	}
}

// reconnect retries the connection using exponential backoff until it succeeds, the attempt cap is reached,
// the server forbids it, or the client is closed. code is the close code of the lost connection.
func (c *Client) reconnect(code int) {
	disarm := c.armUnavailable()
	// done is set once a later disconnect starts its own loop.
	done := false
	defer func() {
		disarm()
		if done {
			return
		}
		c.mu.Lock()
		c.reconnecting = false
		c.mu.Unlock()
		c.setStateIf(StateDisconnected, func() bool { return c.state == StateUnavailable })
	}()

	attempt := 0
	backoff := c.opts.ReconnectInterval
	for {
		c.mu.RLock()
		closing := c.closing
		ctx := c.ctx
		c.mu.RUnlock()
		if closing || ctx == nil || ctx.Err() != nil {
			return
		}
		if c.opts.MaxReconnectAttempts > 0 && attempt >= c.opts.MaxReconnectAttempts {
			return
		}
		attempt++

		// Sleep with full jitter, but stay responsive to cancellation.
		delay := reconnectDelay(code, attempt, min(backoff, c.opts.MaxReconnectInterval))
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		if ctx.Err() != nil {
			return
		}

		c.debug("reconnect attempt",
			slog.Int("attempt", attempt),
			slog.Duration("delay", delay))
		err := c.dial(ctx)
		if err == nil {
			// The connection may already be gone again, lost while dial was
			// still signing in or resubscribing. This loop then has to go on.
			c.mu.Lock()
			done = c.conn != nil
			if done {
				c.reconnecting = false
			}
			code = c.lastCloseCode
			c.mu.Unlock()
			if done {
				c.debug("reconnect succeeded", slog.Int("attempt", attempt))
				return
			}
		} else {
			code = closeCode(err)
		}
		if isFatalCode(code) {
			c.debug("not reconnecting: fatal close code", slog.Int("code", code))
			return
		}

		// Exponential backoff, capped.
		backoff *= 2
		if backoff > c.opts.MaxReconnectInterval {
			backoff = c.opts.MaxReconnectInterval
		}
	}
}

// Disconnect closes the connection but keeps channel subscriptions so the client can be reconnected.
//
// Disconnect waits for connection workers to stop but leaves callback handlers
// available for a later Connect. Use Shutdown for permanent callback shutdown.
func (c *Client) Disconnect() error {
	return c.disconnect(false)
}

// Close terminates the connection to the server and releases associated resources.
func (c *Client) Close() error {
	c.Shutdown()
	<-c.done
	return nil
}

// Shutdown requests permanent shutdown without waiting for callbacks or
// connection workers. It is safe to call from an event, error, or state callback.
// Done closes after the connection and callback workers have stopped.
func (c *Client) Shutdown() {
	c.shutdownOnce.Do(func() {
		c.mu.Lock()
		prev := c.state
		c.state = StateClosed
		c.closing = true
		conn := c.conn
		c.conn = nil
		connCancel := c.connCancel
		c.connCancel = nil
		cancel := c.cancel
		stateHandler := c.onStateChange
		if stateHandler != nil && prev != StateClosed {
			c.shutdownCallback = func() { stateHandler(prev, StateClosed) }
		}
		c.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		if connCancel != nil {
			connCancel()
		}
		c.ensureCallbackWorker()
		c.callbackCancel()
		if conn != nil {
			_ = conn.Close()
		}

		go func() {
			c.wg.Wait()
			<-c.callbackDone
			c.mu.Lock()
			if c.sendCh != nil {
				close(c.sendCh)
				c.sendCh = nil
			}
			c.mu.Unlock()
			close(c.done)
		}()
	})
}

func (c *Client) disconnect(permanent bool) error {
	if permanent {
		c.Shutdown()
		<-c.done
		return nil
	}
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return nil
	}
	c.closing = true
	conn := c.conn
	c.conn = nil
	cancel := c.cancel
	c.connCancel = nil
	c.mu.Unlock()

	c.debug("disconnecting", slog.Bool("permanent", permanent))

	if cancel != nil {
		cancel()
	}
	if conn != nil {
		// Serialise with writeLoop so we never write the close frame while a
		// message write is in flight.
		c.writeMu.Lock()
		_ = conn.WriteMessage(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		_ = conn.Close()
		c.writeMu.Unlock()
	}

	c.wg.Wait()

	c.mu.Lock()
	if c.sendCh != nil {
		close(c.sendCh)
		c.sendCh = nil
	}
	c.mu.Unlock()

	c.resetSubscriptions()
	c.setState(StateDisconnected)
	c.mu.Lock()
	c.closing = false
	c.mu.Unlock()
	return nil
}

func (c *Client) setState(next ConnectionState) {
	c.setStateIf(next, func() bool {
		// While retrying, stay unavailable until connected.
		return c.state != StateUnavailable || !c.reconnecting ||
			(next != StateConnecting && next != StateDisconnected)
	})
}

// setStateIf changes the state when allowed, called with c.mu held, permits it.
func (c *Client) setStateIf(next ConnectionState, allowed func() bool) {
	c.mu.Lock()
	prev := c.state
	if prev == next || prev == StateClosed || !allowed() {
		c.mu.Unlock()
		return
	}
	c.state = next
	fn := c.onStateChange
	c.mu.Unlock()
	c.debug("state change",
		slog.String("from", prev.String()),
		slog.String("to", next.String()))
	if fn != nil {
		c.enqueueCallback(func() { fn(prev, next) })
	}
}

func (c *Client) reportError(err error) {
	if err == nil {
		return
	}
	c.debug("error", slog.Any("error", err))
	c.mu.RLock()
	fn := c.onError
	c.mu.RUnlock()
	if fn != nil {
		c.enqueueCallback(func() { fn(err) })
	}
}
