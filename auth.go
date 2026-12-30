package pusher

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Authorizer produces the auth signature required to subscribe to private and
// presence channels. Implementations typically call an application endpoint.
type Authorizer interface {
	// Authorize returns the auth token and, for presence channels, the
	// channel_data payload for the given socket ID and channel name.
	Authorize(socketID, channelName string) (auth string, channelData string, err error)
}

// AuthorizerFunc adapts an ordinary function to the Authorizer interface. It is
// handy for tests and quick stubs:
//
//	auth := pusher.AuthorizerFunc(func(socketID, channel string) (string, string, error) {
//		return "APP_KEY:fakesignature", "", nil
//	})
type AuthorizerFunc func(socketID, channelName string) (auth string, channelData string, err error)

// Authorize implements the Authorizer interface.
func (f AuthorizerFunc) Authorize(socketID, channelName string) (string, string, error) {
	return f(socketID, channelName)
}

// EncryptedAuthorizer is an Authorizer that can additionally supply the
// per-channel shared secret required to decrypt end-to-end encrypted
// ("private-encrypted-") channels.
//
// The client uses AuthorizeEncrypted when the configured Authorizer implements this interface;
// otherwise encrypted channels cannot be subscribed.
type EncryptedAuthorizer interface {
	Authorizer

	// AuthorizeEncrypted returns the auth token, the presence channel_data (if
	// any), and the raw 32-byte shared secret for an encrypted channel. For
	// non-encrypted channels sharedSecret is nil.
	AuthorizeEncrypted(socketID, channelName string) (auth string, channelData string, sharedSecret []byte, err error)
}

// EncryptedAuthorizerFunc adapts a function to the EncryptedAuthorizer
// interface. It is handy for tests and quick stubs of encrypted channels:
//
//	auth := pusher.EncryptedAuthorizerFunc(func(socketID, channel string) (string, string, []byte, error) {
//		return "APP_KEY:sig", "", sharedSecret, nil
//	})
type EncryptedAuthorizerFunc func(socketID, channelName string) (auth string, channelData string, sharedSecret []byte, err error)

// Authorize implements the Authorizer interface.
func (f EncryptedAuthorizerFunc) Authorize(socketID, channelName string) (string, string, error) {
	auth, channelData, _, err := f(socketID, channelName)
	return auth, channelData, err
}

// AuthorizeEncrypted implements the EncryptedAuthorizer interface.
func (f EncryptedAuthorizerFunc) AuthorizeEncrypted(socketID, channelName string) (string, string, []byte, error) {
	return f(socketID, channelName)
}

// UserAuthenticator signs a user in, for Client.SignIn.
type UserAuthenticator interface {
	// AuthenticateUser returns the auth token and the signed JSON user_data,
	// which must contain a non-empty string "id".
	AuthenticateUser(socketID string) (auth string, userData string, err error)
}

// UserAuthenticatorFunc adapts a function into a UserAuthenticator.
type UserAuthenticatorFunc func(socketID string) (auth string, userData string, err error)

// AuthenticateUser calls f.
func (f UserAuthenticatorFunc) AuthenticateUser(socketID string) (string, string, error) {
	return f(socketID)
}

// PresenceMemberData is the channel_data payload for a presence channel
// subscription. UserID is required; UserInfo is arbitrary JSON-serialisable
// metadata about the member.
type PresenceMemberData struct {
	UserID   string `json:"user_id"`
	UserInfo any    `json:"user_info,omitempty"`
}

// SecretAuthorizer signs subscription requests locally using your app key and
// secret, producing exactly the same signature a Pusher/Soketi server would.
//
// It needs no HTTP endpoint, which makes it ideal for tests and local
// development (e.g. against Soketi). Do NOT embed your real production secret in
// a distributed client — keep this for dev/test or trusted backend processes.
type SecretAuthorizer struct {
	// Key is the app key (the same value passed to New).
	Key string

	// Secret is the app secret used to sign the subscription.
	Secret string

	// Presence optionally supplies the member data for presence- channels. When
	// nil, the socket ID is used as the user_id.
	Presence func(channelName string) (PresenceMemberData, error)

	// User supplies the value that AuthenticateUser JSON encodes as user_data.
	// It must have a non-empty string "id". Required for Client.SignIn.
	User func() (any, error)

	// EncryptionMasterKey is the 32-byte app master encryption key used to
	// derive per-channel shared secrets for "private-encrypted-" channels. It
	// is only required when subscribing to encrypted channels. The shared
	// secret is SHA256(channelName || EncryptionMasterKey), matching the Pusher
	// server algorithm.
	EncryptionMasterKey []byte
}

// Authorize signs a subscription request using the app key and secret, optionally including presence channel data.
func (a *SecretAuthorizer) Authorize(socketID, channelName string) (string, string, error) {
	if a.Key == "" || a.Secret == "" {
		return "", "", errors.New("pusher: SecretAuthorizer requires Key and Secret")
	}

	stringToSign := socketID + ":" + channelName

	var channelData string
	if strings.HasPrefix(channelName, "presence-") {
		member := PresenceMemberData{UserID: socketID}
		if a.Presence != nil {
			m, err := a.Presence(channelName)
			if err != nil {
				return "", "", err
			}
			member = m
		}
		b, err := json.Marshal(member)
		if err != nil {
			return "", "", err
		}
		channelData = string(b)
		stringToSign += ":" + channelData
	}

	return a.sign(stringToSign), channelData, nil
}

// AuthenticateUser implements the UserAuthenticator interface.
func (a *SecretAuthorizer) AuthenticateUser(socketID string) (string, string, error) {
	if a.Key == "" || a.Secret == "" || a.User == nil {
		return "", "", errors.New("pusher: SecretAuthorizer requires Key, Secret and User to sign in")
	}
	user, err := a.User()
	if err != nil {
		return "", "", err
	}
	b, err := json.Marshal(user)
	if err != nil {
		return "", "", err
	}
	userData := string(b)
	if _, err := userID(userData); err != nil {
		return "", "", err
	}
	return a.sign(socketID + "::user::" + userData), userData, nil
}

// userID returns the non-empty string "id" of a user_data JSON object.
func userID(userData string) (string, error) {
	var user map[string]any
	if err := json.Unmarshal([]byte(userData), &user); err != nil {
		return "", fmt.Errorf("pusher: invalid user_data: %w", err)
	}
	id, _ := user["id"].(string)
	if id == "" {
		return "", errors.New(`pusher: user_data requires a non-empty string "id"`)
	}
	return id, nil
}

// sign returns "<key>:<hex HMAC-SHA256 of s>".
func (a *SecretAuthorizer) sign(s string) string {
	mac := hmac.New(sha256.New, []byte(a.Secret))
	mac.Write([]byte(s))
	return a.Key + ":" + hex.EncodeToString(mac.Sum(nil))
}

// AuthorizeEncrypted generates authorization and derives a per-channel secret for encrypted channels.
// Returns an auth string, channel data, shared secret for encryption (if applicable), or an error.
func (a *SecretAuthorizer) AuthorizeEncrypted(socketID, channelName string) (string, string, []byte, error) {
	auth, channelData, err := a.Authorize(socketID, channelName)
	if err != nil {
		return "", "", nil, err
	}
	if !strings.HasPrefix(channelName, "private-encrypted-") {
		return auth, channelData, nil, nil
	}
	if len(a.EncryptionMasterKey) != keySize {
		return "", "", nil, fmt.Errorf("pusher: SecretAuthorizer requires a %d-byte EncryptionMasterKey for encrypted channels", keySize)
	}
	secret := sha256.Sum256(append([]byte(channelName), a.EncryptionMasterKey...))
	return auth, channelData, secret[:], nil
}

// EndpointAuthorizer provides configuration for authenticating private and presence channels via a custom auth endpoint.
type EndpointAuthorizer struct {
	// Endpoint is the URL of your auth server. For Laravel this is typically
	// "https://your-app.test/broadcasting/auth".
	Endpoint string

	// Client is the HTTP client used for requests. Defaults to a client with a 30s timeout.
	Client *http.Client

	// Headers are added to every auth request. Use this for token auth
	// (e.g. "Authorization": "Bearer <token>") or a CSRF token
	// (e.g. "X-CSRF-TOKEN": "...").
	Headers map[string]string

	// HeadersFunc, when set, is called on every request; its values override
	// Headers. Use it for tokens that expire.
	HeadersFunc func() map[string]string

	// JSON sends the request as application/json instead of the default
	// application/x-www-form-urlencoded used by Pusher clients.
	JSON bool

	// Params are added to the body of every request.
	Params map[string]string

	// ParamsFunc, when set, is called on every request; its values override
	// Params.
	ParamsFunc func() map[string]string

	// Context optionally bounds each auth request. When nil, context.Background
	// is used.
	Context context.Context
}

// Authorize implements the Authorizer interface.
func (a *EndpointAuthorizer) Authorize(socketID, channelName string) (string, string, error) {
	auth, channelData, _, err := a.authorize(socketID, channelName)
	return auth, channelData, err
}

// AuthorizeEncrypted implements the EncryptedAuthorizer interface. It returns
// the shared secret from the auth endpoint's "shared_secret" field (base64),
// which servers include for "private-encrypted-" channels.
func (a *EndpointAuthorizer) AuthorizeEncrypted(socketID, channelName string) (string, string, []byte, error) {
	return a.authorize(socketID, channelName)
}

func (a *EndpointAuthorizer) authorize(socketID, channelName string) (string, string, []byte, error) {
	data, err := a.post(map[string]string{"socket_id": socketID, "channel_name": channelName})
	if err != nil {
		return "", "", nil, err
	}

	var parsed struct {
		Auth         string          `json:"auth"`
		ChannelData  json.RawMessage `json:"channel_data"`
		SharedSecret string          `json:"shared_secret"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return "", "", nil, fmt.Errorf("pusher: invalid auth response: %w", err)
	}
	if parsed.Auth == "" {
		return "", "", nil, fmt.Errorf("pusher: auth response missing \"auth\" field: %s", strings.TrimSpace(string(data)))
	}

	var sharedSecret []byte
	if parsed.SharedSecret != "" {
		sharedSecret, err = base64.StdEncoding.DecodeString(parsed.SharedSecret)
		if err != nil {
			return "", "", nil, fmt.Errorf("pusher: invalid shared_secret in auth response: %w", err)
		}
	}

	return parsed.Auth, decodeChannelData(parsed.ChannelData), sharedSecret, nil
}

// AuthenticateUser implements the UserAuthenticator interface. The endpoint
// receives socket_id and answers {"auth": "...", "user_data": "<JSON string>"}.
func (a *EndpointAuthorizer) AuthenticateUser(socketID string) (string, string, error) {
	data, err := a.post(map[string]string{"socket_id": socketID})
	if err != nil {
		return "", "", err
	}
	var parsed struct {
		Auth     string `json:"auth"`
		UserData string `json:"user_data"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return "", "", fmt.Errorf("pusher: invalid user auth response: %w", err)
	}
	if parsed.Auth == "" || parsed.UserData == "" {
		return "", "", fmt.Errorf("pusher: user auth response missing \"auth\" or \"user_data\": %s", strings.TrimSpace(string(data)))
	}
	return parsed.Auth, parsed.UserData, nil
}

// defaultHTTPClient is used by EndpointAuthorizer without a Client. The timeout
// keeps a stalled endpoint from blocking Connect and Close forever.
var defaultHTTPClient = &http.Client{Timeout: 30 * time.Second}

// post sends fields, together with the configured params and headers, to the
// endpoint and returns the response body. Params never override fields.
func (a *EndpointAuthorizer) post(fields map[string]string) ([]byte, error) {
	client := a.Client
	if client == nil {
		client = defaultHTTPClient
	}

	ctx := a.Context
	if ctx == nil {
		ctx = context.Background()
	}

	params := map[string]string{}
	maps.Copy(params, a.Params)
	if a.ParamsFunc != nil {
		maps.Copy(params, a.ParamsFunc())
	}
	maps.Copy(params, fields)

	var body, contentType string
	if a.JSON {
		encoded, _ := json.Marshal(params)
		body, contentType = string(encoded), "application/json"
	} else {
		form := url.Values{}
		for k, v := range params {
			form.Set(k, v)
		}
		body, contentType = form.Encode(), "application/x-www-form-urlencoded"
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.Endpoint, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/json")
	for k, v := range a.Headers {
		req.Header.Set(k, v)
	}
	if a.HeadersFunc != nil {
		for k, v := range a.HeadersFunc() {
			req.Header.Set(k, v)
		}
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, &AuthHTTPError{Status: resp.StatusCode, Body: strings.TrimSpace(string(data))}
	}
	return data, nil
}

// decodeChannelData normalises the channel_data returned by an auth endpoint.
//
// Pusher server libraries (including Laravel's broadcaster) return
// channel_data as a JSON-encoded *string* (e.g. "{\"user_id\":1}").
//
// The Pusher subscribe frame expects that exact string value, and the presence auth
// signature is computed over it, so it must be forwarded verbatim — not
// re-encoded.
//
// This unwraps the outer JSON string when present and otherwise
// returns the raw payload (handling servers that send a bare object).
func decodeChannelData(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var asString string
	if err := json.Unmarshal(raw, &asString); err == nil {
		return asString
	}
	return string(raw)
}
