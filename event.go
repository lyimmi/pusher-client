package pusher

import "encoding/json"

// Reserved Pusher protocol event names.
const (
	eventConnectionEstablished = "pusher:connection_established"
	eventError                 = "pusher:error"
	eventPing                  = "pusher:ping"
	eventPong                  = "pusher:pong"
	eventSubscribe             = "pusher:subscribe"
	eventUnsubscribe           = "pusher:unsubscribe"
	eventSubscriptionSucceeded = "pusher_internal:subscription_succeeded"
	eventSubscriptionError     = "pusher_internal:subscription_error"
	eventMemberAdded           = "pusher_internal:member_added"
	eventMemberRemoved         = "pusher_internal:member_removed"
	eventSubscriptionCount     = "pusher_internal:subscription_count"

	eventPublicSubscriptionError = "pusher:subscription_error"

	eventPublicSubscriptionSucceeded = "pusher:subscription_succeeded"
	eventPublicMemberAdded           = "pusher:member_added"
	eventPublicMemberRemoved         = "pusher:member_removed"
	eventPublicSubscriptionCount     = "pusher:subscription_count"

	eventSignIn        = "pusher:signin"
	eventSignInSuccess = "pusher:signin_success"
	eventSignInError   = "pusher:signin_error"

	eventWatchlist = "pusher_internal:watchlist_events"
)

// publicEventNames maps internal events to the public names applications see.
var publicEventNames = map[string]string{
	eventSubscriptionSucceeded: eventPublicSubscriptionSucceeded,
	eventMemberAdded:           eventPublicMemberAdded,
	eventMemberRemoved:         eventPublicMemberRemoved,
	eventSubscriptionCount:     eventPublicSubscriptionCount,
}

// clientEventPrefix is the reserved prefix for client-originated events.
const clientEventPrefix = "client-"

// emptyJSONObject is the canonical empty data payload for control frames.
var emptyJSONObject = json.RawMessage(`{}`)

// pingEvent builds a pusher:ping control frame with an empty data object, as expected by Pusher/Soketi.
func pingEvent() Event { return Event{Event: eventPing, Data: emptyJSONObject} }

// pongEvent builds a pusher:pong control frame with an empty data object.
func pongEvent() Event { return Event{Event: eventPong, Data: emptyJSONObject} }

// Event represents a single message exchanged with Pusher over the WebSocket.
type Event struct {
	// Event is the event name, e.g. "my-event" or "pusher:ping".
	Event string `json:"event"`

	// Channel is the channel the event belongs to. It may be empty for connection-level events.
	Channel string `json:"channel,omitempty"`

	// Data carries the event payload. Pusher double-encodes this field as a JSON string.
	// Use Unmarshal to decode it into a Go value.
	Data json.RawMessage `json:"data,omitempty"`

	// UserID identifies the sender of a client event on a presence channel.
	UserID string `json:"user_id,omitempty"`
}

// Unmarshal decodes the event Data into v. Pusher transmits Data as a JSON-encoded string,
// so this helper unwraps that string before decoding.
func (e *Event) Unmarshal(v any) error {
	data := e.Data
	if len(data) == 0 {
		return nil
	}

	// Data is usually a JSON string containing JSON. Try to unwrap it first.
	var asString string
	if err := json.Unmarshal(data, &asString); err == nil {
		data = json.RawMessage(asString)
	}
	return json.Unmarshal(data, v)
}

// String returns the raw string payload of the event, unwrapping the outer
// JSON string encoding when present.
func (e *Event) String() string {
	var asString string
	if err := json.Unmarshal(e.Data, &asString); err == nil {
		return asString
	}
	return string(e.Data)
}

// EventHandler is a callback invoked when a bound event is received.
type EventHandler func(Event)

// connectionEstablishedData is the payload of pusher:connection_established.
type connectionEstablishedData struct {
	SocketID        string `json:"socket_id"`
	ActivityTimeout int    `json:"activity_timeout"`
}
