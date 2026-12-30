package pusher

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"net/url"
	"time"
)

// Protocol version implemented by this client.
const protocolVersion = "7"

// Default client identification sent to Pusher on connect.
const (
	defaultClientName      = "pusher-client-go"
	defaultClientVersion   = "0.1.0"
	defaultDialTimeout     = 5 * time.Second
	defaultActivityTimeout = 55 * time.Second
	defaultPongTimeout     = 30 * time.Second

	defaultUnavailableTimeout = 10 * time.Second
	defaultWriteTimeout       = 10 * time.Second
)

// Options configures a Pusher Client.
type Options struct {
	// Cluster is the Pusher cluster (e.g. "eu", "mt1"). Ignored when Host is set.
	Cluster string

	// Host overrides the WebSocket host. When empty it is derived from Cluster.
	Host string

	// Insecure selects plain ws instead of wss. The zero value uses TLS.
	Insecure bool

	// Port overrides the default port (443 for secure, 80 otherwise).
	Port int

	// DialTimeout specifies the maximum duration for establishing a connection before timing out.
	DialTimeout time.Duration

	// ActivityTimeout is the period of inactivity before a ping is sent.
	ActivityTimeout time.Duration

	// PongTimeout is how long to wait for a pong (or any inbound activity)
	// after a ping before treating the connection as dead and reconnecting.
	PongTimeout time.Duration

	// UnavailableTimeout is how long connecting may take, including retries,
	// before the state becomes StateUnavailable.
	UnavailableTimeout time.Duration

	// WriteTimeout bounds how long a single frame write may block before the
	// connection is considered failed.
	WriteTimeout time.Duration

	// AutoReconnect enables automatic reconnection on connection loss.
	AutoReconnect bool

	// MaxReconnectAttempts caps reconnection attempts. Zero means unlimited.
	MaxReconnectAttempts int

	// ReconnectInterval is the base delay between reconnection attempts. It is
	// the starting point for exponential backoff.
	ReconnectInterval time.Duration

	// MaxReconnectInterval caps the exponential backoff delay between
	// reconnection attempts.
	MaxReconnectInterval time.Duration

	// Auth is used to authorize private and presence channels. It may be nil
	// when only public channels are used.
	Auth Authorizer

	// UserAuth authenticates the user for Client.SignIn.
	UserAuth UserAuthenticator

	// EncryptionMasterKey is the app-wide 32-byte master encryption key used to
	// derive per-channel shared secrets for "private-encrypted-" channels as
	// SHA256(channelName || EncryptionMasterKey), matching the Pusher server
	// algorithm. It is only consulted when the configured Authorizer does not
	// itself supply a shared secret (e.g. an EndpointAuthorizer whose endpoint
	// returns "shared_secret" takes precedence). Leave nil if you don't use
	// encrypted channels or if your auth endpoint provides the secret.
	EncryptionMasterKey []byte

	// TLSConfig optionally overrides the TLS configuration for secure
	// connections. When set it takes precedence over TLSSkipVerify.
	TLSConfig *tls.Config

	// TLSSkipVerify disables TLS certificate verification. Useful for local
	// development against self-signed certs; never enable in production.
	TLSSkipVerify bool

	// ClientName specifies the name of the client used in connection metadata and requests.
	ClientName string

	// ClientVersion specifies the version of the client to include in the WebSocket connection query parameters.
	ClientVersion string

	// Debug enables verbose debug logging of the connection lifecycle, frames
	// sent/received, subscriptions and reconnection via Logger.
	Debug bool

	// Logger is the slog.Logger used for debug output when Debug is true. When
	// nil, slog.Default() is used.
	Logger *slog.Logger
}

func (o Options) withDefaults() Options {
	if o.DialTimeout == 0 {
		o.DialTimeout = defaultDialTimeout
	}
	if o.ActivityTimeout == 0 {
		o.ActivityTimeout = defaultActivityTimeout
	}
	if o.PongTimeout == 0 {
		o.PongTimeout = defaultPongTimeout
	}
	if o.UnavailableTimeout == 0 {
		o.UnavailableTimeout = defaultUnavailableTimeout
	}
	if o.WriteTimeout == 0 {
		o.WriteTimeout = defaultWriteTimeout
	}
	if o.ReconnectInterval == 0 {
		o.ReconnectInterval = 3 * time.Second
	}
	if o.MaxReconnectInterval == 0 {
		o.MaxReconnectInterval = 30 * time.Second
	}
	if o.ClientName == "" {
		o.ClientName = defaultClientName
	}
	if o.ClientVersion == "" {
		o.ClientVersion = defaultClientVersion
	}
	return o
}

func (o Options) wsURL(key string) (string, error) {
	if key == "" {
		return "", fmt.Errorf("pusher: app key is required")
	}

	scheme := "wss"
	if o.Insecure {
		scheme = "ws"
	}

	host := o.Host
	if host == "" {
		cluster := o.Cluster
		if cluster == "" {
			cluster = "mt1"
		}
		host = fmt.Sprintf("ws-%s.pusher.com", cluster)
	}

	if o.Port != 0 {
		host = fmt.Sprintf("%s:%d", host, o.Port)
	}

	clientName := o.ClientName
	if clientName == "" {
		clientName = defaultClientName
	}
	clientVersion := o.ClientVersion
	if clientVersion == "" {
		clientVersion = defaultClientVersion
	}

	q := url.Values{}
	q.Set("protocol", protocolVersion)
	q.Set("client", clientName)
	q.Set("version", clientVersion)

	u := url.URL{
		Scheme:   scheme,
		Host:     host,
		Path:     fmt.Sprintf("/app/%s", key),
		RawQuery: q.Encode(),
	}
	return u.String(), nil
}
