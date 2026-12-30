package pusher

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Common sentinel errors returned by the client.
var (
	// ErrNotConnected is returned when an operation requires an active connection but the client is not connected.
	ErrNotConnected = errors.New("pusher: not connected")

	// ErrSendQueueFull is returned when the outbound queue cannot accept a frame immediately.
	ErrSendQueueFull = errors.New("pusher: send queue is full")

	// ErrAlreadyConnected is returned when Connect is called on a client that is already connected.
	ErrAlreadyConnected = errors.New("pusher: already connected")

	// ErrClosed is returned when an operation is attempted on a closed client.
	ErrClosed = errors.New("pusher: client closed")

	// ErrAuthRequired is returned when subscribing to a private or presence channel without an Authorizer configured.
	ErrAuthRequired = errors.New("pusher: authorizer required for private/presence channels")

	// ErrUserAuthRequired is returned by SignIn without Options.UserAuth.
	ErrUserAuthRequired = errors.New("pusher: UserAuth required to sign in")

	// ErrPresenceMemberMissing indicates that a presence channel subscription is missing the memberID.
	ErrPresenceMemberMissing = errors.New("pusher: presence channel subscription missing the memberID")

	// ErrInvalidClientEvent is returned when Trigger is called with an event name that is not prefixed with "client-".
	//
	// Pusher only accepts client-originated events using that reserved prefix.
	ErrInvalidClientEvent = errors.New(`pusher: client events must be prefixed with "client-"`)

	// ErrClientEventChannel is returned when Trigger targets a public channel.
	//
	// Client events may only be sent on private or presence channels (and the feature must be enabled in the app/server settings).
	ErrClientEventChannel = errors.New("pusher: client events are only allowed on private or presence channels")

	// ErrClientEventEncrypted is returned when Trigger targets an encrypted ("private-encrypted-") channel.
	//
	// The Pusher protocol does not support client events on encrypted channels.
	ErrClientEventEncrypted = errors.New("pusher: client events are not supported on encrypted channels")

	// ErrInvalidChannelName is returned when subscribing with a name that is
	// longer than 164 characters or contains characters Pusher does not allow.
	ErrInvalidChannelName = errors.New("pusher: invalid channel name")

	// ErrEncryptionKeyMissing is returned when subscribing to an encrypted channel but the configured Authorizer did not
	// supply a shared secret (it must implement EncryptedAuthorizer).
	ErrEncryptionKeyMissing = errors.New("pusher: no shared secret for encrypted channel; authorizer must implement EncryptedAuthorizer")

	// ErrDecryptFailed is returned when an encrypted-channel payload cannot be decrypted with the current shared secret
	// (e.g. the key has rotated).
	ErrDecryptFailed = errors.New("pusher: failed to decrypt event payload")
)

// AuthHTTPError is returned by EndpointAuthorizer when the endpoint answers
// with a status other than 200.
type AuthHTTPError struct {
	Status int
	Body   string
}

func (e *AuthHTTPError) Error() string {
	return fmt.Sprintf("pusher: auth endpoint returned %d: %s", e.Status, e.Body)
}

// PusherError represents an error frame received from Pusher (event "pusher:error").
type PusherError struct {
	Code    int
	Message string
}

func (e *PusherError) Error() string {
	if e.Code != 0 {
		return fmt.Sprintf("pusher: server error %d: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("pusher: server error: %s", e.Message)
}

// ServerCloseError represents the WebSocket close frame sent by Pusher/Soketi
// when it terminates the connection, carrying the protocol close code.
//
// Per the Pusher protocol the code ranges indicate the reconnect policy:
//   - 4000–4099: do not reconnect (fatal: bad config, app disabled, etc.)
//   - 4100–4199: reconnect after a backoff (e.g. over capacity)
//   - 4200–4299: reconnect (immediately/normally)
type ServerCloseError struct {
	Code   int
	Reason string
}

func (e *ServerCloseError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("pusher: connection closed by server (code %d): %s", e.Code, e.Reason)
	}
	return fmt.Sprintf("pusher: connection closed by server (code %d)", e.Code)
}

// Fatal reports whether the close code forbids reconnection with the same parameters (codes 4000–4099).
func (e *ServerCloseError) Fatal() bool {
	return e.Code >= 4000 && e.Code <= 4099
}

// parsePusherError extracts a PusherError from a raw pusher:error data payload.
func parsePusherError(raw json.RawMessage) *PusherError {
	// The data may arrive as a JSON object or as a JSON-encoded string holding
	// an object. Try both.
	var asString string
	if err := json.Unmarshal(raw, &asString); err == nil {
		raw = json.RawMessage(asString)
	}

	var payload struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(raw, &payload)
	return &PusherError{Code: payload.Code, Message: payload.Message}
}
