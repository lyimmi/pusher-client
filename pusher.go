// Package pusher implements a WebSocket client for the Pusher Channels
// protocol (protocol version 7). It supports public, private and presence
// channels, event binding, automatic ping/pong keepalive and optional
// automatic reconnection.
package pusher

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ConnectionState describes the lifecycle state of a Client.
type ConnectionState int

const (
	StateInitialized ConnectionState = iota
	StateConnecting
	StateConnected
	StateDisconnected
	StateClosed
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
	default:
		return "unknown"
	}
}

// Client is a Pusher Channels client. Create one with New, then call Connect.
//
// A Client is safe for concurrent use by multiple goroutines: its methods may
// be called simultaneously from different goroutines. Event handlers registered
// via Bind run on the client's internal read goroutine, so they should be quick
// and may safely call back into the client.
type Client struct {
	key  string
	opts Options

	mu       sync.RWMutex
	conn     *websocket.Conn
	state    ConnectionState
	socketID string
	channels map[string]*Channel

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

	// global event handlers (bound via Bind on the client itself).
	globalHandlers map[string][]EventHandler

	// state change & error callbacks.
	onStateChange func(prev, next ConnectionState)
	onError       func(error)

	writeMu sync.Mutex
	sendCh  chan Event

	ctx     context.Context
	cancel  context.CancelFunc
	closing bool
	wg      sync.WaitGroup

	// logger is the resolved debug logger (never nil); debug emits only when
	// opts.Debug is true.
	logger *slog.Logger
}

// New creates a Client for the given application key and options.
func New(key string, opts Options) *Client {
	// Secure defaults to true unless explicitly disabled.
	if opts.Host == "" && !opts.Secure && opts.Port == 0 && opts.Cluster == "" {
		opts.Secure = true
	}
	opts = opts.withDefaults()

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With(slog.String("component", "pusher-client"))

	return &Client{
		key:             key,
		opts:            opts,
		state:           StateInitialized,
		activityTimeout: opts.ActivityTimeout,
		channels:        make(map[string]*Channel),
		globalHandlers:  make(map[string][]EventHandler),
		logger:          logger,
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

// OnStateChange registers a callback invoked whenever the connection state
// changes.
func (c *Client) OnStateChange(fn func(prev, next ConnectionState)) {
	c.mu.Lock()
	c.onStateChange = fn
	c.mu.Unlock()
}

// OnError registers a callback invoked when an asynchronous error occurs.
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

// SocketID returns the socket ID assigned by Pusher after connecting.
func (c *Client) SocketID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.socketID
}

// Bind registers a global handler for an event regardless of channel. Use "*"
// to receive every event.
func (c *Client) Bind(event string, handler EventHandler) (unbind func()) {
	c.mu.Lock()
	c.globalHandlers[event] = append(c.globalHandlers[event], handler)
	idx := len(c.globalHandlers[event]) - 1
	c.mu.Unlock()

	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		h := c.globalHandlers[event]
		if idx < len(h) {
			c.globalHandlers[event] = append(h[:idx], h[idx+1:]...)
		}
	}
}

// Connect establishes the WebSocket connection and blocks until the connection is established or the context is cancelled.
func (c *Client) Connect(ctx context.Context) error {
	c.mu.Lock()
	if c.state == StateConnected || c.state == StateConnecting {
		c.mu.Unlock()
		return ErrAlreadyConnected
	}
	if c.state == StateClosed {
		c.mu.Unlock()
		return ErrClosed
	}
	c.closing = false
	c.ctx, c.cancel = context.WithCancel(ctx)
	c.sendCh = make(chan Event, 32)
	c.activityTimeout = c.opts.ActivityTimeout
	c.mu.Unlock()

	c.debug("connect requested",
		slog.String("host", c.opts.Host),
		slog.String("cluster", c.opts.Cluster),
		slog.Bool("secure", c.opts.Secure))

	dialCtx, dialCancel := context.WithTimeout(ctx, c.opts.DialTimeout)
	defer dialCancel()

	return c.dial(dialCtx)
}

func (c *Client) dial(ctx context.Context) error {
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
	if c.opts.TLSConfig != nil {
		dialer.TLSClientConfig = c.opts.TLSConfig.Clone()
	} else if c.opts.TLSSkipVerify {
		dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // opt-in for dev
	}

	conn, _, err := dialer.DialContext(ctx, urlStr, nil)
	if err != nil {
		c.debug("dial failed", slog.Any("error", err))
		c.setState(StateDisconnected)
		return err
	}

	// Per-connection context so writeLoop/keepAlive for this socket can be  torn down independently on disconnect
	// (preventing goroutine leaks across reconnects).
	connCtx, connCancel := context.WithCancel(c.ctx)

	c.mu.Lock()
	c.conn = conn
	c.connCancel = connCancel
	c.lastActivity = time.Now()
	c.mu.Unlock()

	_ = conn.SetReadDeadline(time.Now().Add(c.readTimeout()))

	// Wait for pusher:connection_established before reporting success.
	established := make(chan error, 1)

	c.wg.Add(1)
	go c.readLoop(conn, established)

	select {
	case err := <-established:
		if err != nil {
			connCancel()
			return err
		}
	case <-ctx.Done():
		connCancel()
		c.disconnect(false)
		return ctx.Err()
	case <-time.After(c.readTimeout()):
		connCancel()
		c.disconnect(false)
		return ErrNotConnected
	}

	c.wg.Add(1)
	go c.writeLoop(connCtx, conn)
	c.wg.Add(1)
	go c.keepAlive(connCtx, conn)

	// Re-subscribe to any channels that existed before a reconnect.
	c.resubscribeAll()

	return nil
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
			signal(ErrNotConnected)
			c.handleDisconnect(translateCloseError(err))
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
	if ev.Channel != "" {
		c.mu.RLock()
		ch := c.channels[ev.Channel]
		c.mu.RUnlock()
		if ch != nil {
			switch ev.Event {
			case eventSubscriptionSucceeded:
				ch.setSubscribed(true)
				ch.handleSubscriptionSucceeded(ev.Data)
			case eventSubscriptionError:
				c.reportError(parsePusherError(ev.Data))
			case eventMemberAdded:
				ch.handleMemberAdded(ev.Data)
			case eventMemberRemoved:
				ch.handleMemberRemoved(ev.Data)
			default:
				if ch.Type == EncryptedChannel {
					decrypted, ok := c.decryptForChannel(ch, ev)
					if !ok {
						return
					}
					ev = decrypted
				}
			}
			ch.dispatch(ev)
		}
	}

	c.mu.RLock()
	handlers := append([]EventHandler(nil), c.globalHandlers[ev.Event]...)
	all := append([]EventHandler(nil), c.globalHandlers["*"]...)
	c.mu.RUnlock()
	for _, h := range handlers {
		h(ev)
	}
	for _, h := range all {
		h(ev)
	}
}

// decryptForChannel decrypts the event payload for the specified channel and returns the decrypted event and success status.
// The method handles key refresh for encrypted channels in case of decryption failure due to key rotation.
func (c *Client) decryptForChannel(ch *Channel, ev Event) (Event, bool) {
	if secret := ch.getSharedSecret(); len(secret) > 0 {
		if plain, err := DecryptPayload(secret, ev.Data); err == nil {
			ev.Data = plain
			return ev, true
		}
	}

	// Refresh the key and retry once (handles server-side key rotation).
	c.debug("decrypt failed, refreshing shared secret",
		slog.String("channel", ch.Name))
	if err := c.refreshSharedSecret(ch); err != nil {
		c.reportError(fmt.Errorf("pusher: refreshing shared secret for %s: %w", ch.Name, err))
		return ev, false
	}
	plain, err := DecryptPayload(ch.getSharedSecret(), ev.Data)
	if err != nil {
		c.reportError(fmt.Errorf("pusher: decrypting event on %s: %w", ch.Name, err))
		return ev, false
	}
	ev.Data = plain
	return ev, true
}

func (c *Client) refreshSharedSecret(ch *Channel) error {
	if c.opts.Auth == nil {
		return ErrAuthRequired
	}
	_, _, secret, err := c.authorize(c.SocketID(), ch.Name)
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

	tolerance := pingAfter / 16
	if tolerance > 5*time.Second {
		tolerance = 5 * time.Second
	}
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

func (c *Client) send(ev Event) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.sendCh == nil || c.closing {
		return
	}
	select {
	case c.sendCh <- ev:
		c.debug("frame queued",
			slog.String("event", ev.Event),
			slog.String("channel", ev.Channel))
	default:
		// drop if the buffer is full to avoid blocking the read loop.
		c.debug("frame dropped (send buffer full)",
			slog.String("event", ev.Event),
			slog.String("channel", ev.Channel))
	}
}

// Subscribe subscribes to a channel and returns its handle. For private and presence channels an Authorizer must be configured.
func (c *Client) Subscribe(channelName string) (*Channel, error) {
	c.mu.Lock()
	if c.state == StateClosed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	ch, ok := c.channels[channelName]
	if !ok {
		ch = newChannel(channelName, c)
		c.channels[channelName] = ch
	}
	connected := c.state == StateConnected
	c.mu.Unlock()

	if connected {
		if err := c.sendSubscribe(ch); err != nil {
			return nil, err
		}
	}
	return ch, nil
}

// SubscribePrivate subscribes to a private channel, adding the "private-" prefix.
//
// An Authorizer must be configured.
func (c *Client) SubscribePrivate(name string) (*Channel, error) {
	return c.Subscribe("private-" + name)
}

// SubscribePresence subscribes to a presence channel, adding the "presence-"
//
// An Authorizer must be configured; member data comes from the authorizer's channel_data.
//
// Read members via Channel.Members and observe joins/leaves via Channel.BindMemberAdded / BindMemberRemoved.
func (c *Client) SubscribePresence(name string) (*Channel, error) {
	return c.Subscribe("presence-" + name)
}

// SubscribeEncrypted subscribes to an end-to-end encrypted channel, adding the "private-encrypted-" prefix.
//
// The configured Authorizer must implement EncryptedAuthorizer so the client can get the per-channel shared secret.
func (c *Client) SubscribeEncrypted(name string) (*Channel, error) {
	return c.Subscribe("private-encrypted-" + name)
}

func (c *Client) sendSubscribe(ch *Channel) error {
	data := map[string]string{"channel": ch.Name}

	if ch.Type == PrivateChannel || ch.Type == PresenceChannel || ch.Type == EncryptedChannel {
		if c.opts.Auth == nil {
			return ErrAuthRequired
		}
		c.debug("authorizing channel", slog.String("channel", ch.Name))
		auth, channelData, sharedSecret, err := c.authorize(c.SocketID(), ch.Name)
		if err != nil {
			c.debug("authorization failed",
				slog.String("channel", ch.Name),
				slog.Any("error", err))
			return err
		}
		data["auth"] = auth
		if channelData != "" {
			data["channel_data"] = channelData
			// Remember our own user_id so presence "me" can be resolved.
			if ch.Type == PresenceChannel {
				ch.setMyID(userIDFromChannelData(channelData))
			}
		}
		if ch.Type == EncryptedChannel {
			if len(sharedSecret) == 0 {
				return ErrEncryptionKeyMissing
			}
			ch.setSharedSecret(sharedSecret)
		}
	}

	c.debug("subscribing", slog.String("channel", ch.Name))
	payload, _ := json.Marshal(data)
	c.send(Event{Event: eventSubscribe, Data: payload})
	return nil
}

func (c *Client) authorize(socketID, channelName string) (auth string, channelData string, sharedSecret []byte, err error) {
	if ea, ok := c.opts.Auth.(EncryptedAuthorizer); ok {
		return ea.AuthorizeEncrypted(socketID, channelName)
	}
	auth, channelData, err = c.opts.Auth.Authorize(socketID, channelName)
	return auth, channelData, nil, err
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
		payload, _ := json.Marshal(map[string]string{"channel": channelName})
		c.send(Event{Event: eventUnsubscribe, Data: payload})
	}
}

// Channel returns the existing channel handle for name or nil.
func (c *Client) Channel(name string) *Channel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.channels[name]
}

// Trigger sends a client event on a private or presence channel.
//
// Per the Pusher protocol, client events MUST be named with the "client-" prefix and can only be sent on private
// or presence channels. The feature must also be enabled in your app/server settings.
//
// Trigger validates these rules locally and returns ErrInvalidClientEvent / ErrClientEventChannel before hitting the server.
func (c *Client) Trigger(channelName, event string, data interface{}) error {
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
	c.mu.RUnlock()
	if state != StateConnected {
		return ErrNotConnected
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	c.debug("triggering client event",
		slog.String("channel", channelName),
		slog.String("event", event))
	c.send(Event{Event: event, Channel: channelName, Data: payload})
	return nil
}

func (c *Client) resubscribeAll() {
	c.mu.RLock()
	chans := make([]*Channel, 0, len(c.channels))
	for _, ch := range c.channels {
		chans = append(chans, ch)
	}
	c.mu.RUnlock()
	for _, ch := range chans {
		ch.setSubscribed(false)
		if err := c.sendSubscribe(ch); err != nil {
			c.reportError(err)
		}
	}
}

func (c *Client) handleDisconnect(cause error) {
	fatal := false
	var sce *ServerCloseError
	if errors.As(cause, &sce) && sce.Fatal() {
		fatal = true
	}

	c.mu.Lock()
	closing := c.closing
	cancel := c.connCancel
	c.connCancel = nil
	conn := c.conn
	c.conn = nil
	alreadyReconnecting := c.reconnecting
	if !closing && c.opts.AutoReconnect && !fatal {
		c.reconnecting = true
	}
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.Close()
	}

	c.setState(StateDisconnected)
	if cause != nil && !closing {
		c.reportError(cause)
	}

	if closing || !c.opts.AutoReconnect || alreadyReconnecting || fatal {
		if fatal {
			c.debug("not reconnecting: fatal close code",
				slog.Int("code", sce.Code))
		}
		return
	}

	c.debug("scheduling reconnect")
	go c.reconnect()
}

// translateCloseError converts a gorilla websocket close error into a typed ServerCloseError carrying the Pusher
// protocol close code, leaving other errors untouched.
func translateCloseError(err error) error {
	var ce *websocket.CloseError
	if errors.As(err, &ce) {
		return &ServerCloseError{Code: ce.Code, Reason: ce.Text}
	}
	return err
}

// reconnect retries the connection using exponential backoff until it succeeds, the attempt cap is reached,
// or the client is closed.
func (c *Client) reconnect() {
	defer func() {
		c.mu.Lock()
		c.reconnecting = false
		c.mu.Unlock()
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
		delay := backoff
		if delay > c.opts.MaxReconnectInterval {
			delay = c.opts.MaxReconnectInterval
		}
		if delay > 0 {
			delay = time.Duration(rand.Int63n(int64(delay)) + int64(delay)/2)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}

		c.debug("reconnect attempt",
			slog.Int("attempt", attempt),
			slog.Duration("delay", delay))
		if err := c.dial(ctx); err == nil {
			c.debug("reconnect succeeded", slog.Int("attempt", attempt))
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
func (c *Client) Disconnect() error {
	return c.disconnect(false)
}

// Close terminates the connection to the server and releases associated resources.
func (c *Client) Close() error {
	return c.disconnect(true)
}

func (c *Client) disconnect(permanent bool) error {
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

	if permanent {
		c.setState(StateClosed)
	} else {
		c.setState(StateDisconnected)
		c.mu.Lock()
		c.closing = false
		c.mu.Unlock()
	}
	return nil
}

func (c *Client) setState(next ConnectionState) {
	c.mu.Lock()
	prev := c.state
	if prev == next {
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
		fn(prev, next)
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
		fn(err)
	}
}
