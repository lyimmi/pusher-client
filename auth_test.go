package pusher

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestEndpointAuthorizerLaravelChannelData verifies that a Laravel/Pusher-style
// auth response — where channel_data is a JSON-encoded *string* — is decoded to
// the inner JSON so it can be forwarded verbatim in the subscribe frame.
func TestEndpointAuthorizerLaravelChannelData(t *testing.T) {
	var gotSocketID, gotChannel, gotAuthHeader, gotContentType string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuthHeader = r.Header.Get("Authorization")
		gotContentType = r.Header.Get("Content-Type")
		var body struct {
			SocketID    string `json:"socket_id"`
			ChannelName string `json:"channel_name"`
		}
		data, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(data, &body)
		gotSocketID = body.SocketID
		gotChannel = body.ChannelName

		// Mimic Laravel PusherBroadcaster: channel_data is json_encode()'d.
		channelData, _ := json.Marshal(map[string]any{
			"user_id":   42,
			"user_info": map[string]string{"name": "Ada"},
		})
		resp, _ := json.Marshal(map[string]string{
			"auth":         "APP_KEY:deadbeefsignature",
			"channel_data": string(channelData), // a JSON string value
		})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(resp)
	}))
	defer srv.Close()

	auth := &EndpointAuthorizer{
		Endpoint: srv.URL,
		JSON:     true,
		Headers:  map[string]string{"Authorization": "Bearer tok-123"},
	}

	authToken, channelData, err := auth.Authorize("123.456", "presence-room.1")
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}

	if authToken != "APP_KEY:deadbeefsignature" {
		t.Errorf("auth = %q", authToken)
	}
	if gotSocketID != "123.456" || gotChannel != "presence-room.1" {
		t.Errorf("server got socket_id=%q channel=%q", gotSocketID, gotChannel)
	}
	if gotAuthHeader != "Bearer tok-123" {
		t.Errorf("Authorization header = %q", gotAuthHeader)
	}
	if gotContentType != "application/json" {
		t.Errorf("Content-Type = %q", gotContentType)
	}

	// channel_data must be the *inner* JSON object, not a quoted/escaped string.
	var parsed map[string]any
	if err := json.Unmarshal([]byte(channelData), &parsed); err != nil {
		t.Fatalf("channel_data is not valid JSON object (double-encoded?): %q: %v", channelData, err)
	}
	if parsed["user_id"].(float64) != 42 {
		t.Errorf("channel_data user_id = %v", parsed["user_id"])
	}
}

// TestEndpointAuthorizerFormEncoding verifies form-encoded requests carry the
// expected fields (the canonical Pusher/Laravel Echo format).
func TestEndpointAuthorizerFormEncoding(t *testing.T) {
	var contentType, socketID, channel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contentType = r.Header.Get("Content-Type")
		_ = r.ParseForm()
		socketID = r.PostFormValue("socket_id")
		channel = r.PostFormValue("channel_name")
		_, _ = w.Write([]byte(`{"auth":"APP_KEY:sig"}`))
	}))
	defer srv.Close()

	auth := &EndpointAuthorizer{Endpoint: srv.URL}
	token, _, err := auth.Authorize("9.9", "private-orders")
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}
	if token != "APP_KEY:sig" {
		t.Errorf("auth = %q", token)
	}
	if contentType != "application/x-www-form-urlencoded" {
		t.Errorf("Content-Type = %q", contentType)
	}
	if socketID != "9.9" || channel != "private-orders" {
		t.Errorf("form fields socket_id=%q channel_name=%q", socketID, channel)
	}
}

func TestEndpointAuthorizerErrorStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Forbidden", http.StatusForbidden)
	}))
	defer srv.Close()

	auth := &EndpointAuthorizer{Endpoint: srv.URL}
	if _, _, err := auth.Authorize("1.1", "private-x"); err == nil {
		t.Fatal("expected error for 403 response")
	}
}

// soketiLikeServer simulates a Soketi/Pusher server for a presence flow and
// captures the exact channel_data string received in the subscribe frame.
type soketiLikeServer struct {
	srv      *httptest.Server
	upgrader websocket.Upgrader

	gotChannelData chan string
	gotAuth        chan string
	gotEvent       chan string
	gotChannel     chan string
}

func newSoketiLikeServer(t *testing.T) *soketiLikeServer {
	t.Helper()
	s := &soketiLikeServer{
		gotChannelData: make(chan string, 1),
		gotAuth:        make(chan string, 1),
		gotEvent:       make(chan string, 1),
		gotChannel:     make(chan string, 1),
	}
	s.srv = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *soketiLikeServer) host() string {
	return s.srv.Listener.Addr().String()
}

func (s *soketiLikeServer) handle(w http.ResponseWriter, r *http.Request) {
	// Soketi serves the websocket at /app/{key}; just upgrade.
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	_ = conn.WriteJSON(Event{
		Event: eventConnectionEstablished,
		Data:  mustJSONString(`{"socket_id":"7.7","activity_timeout":120}`),
	})

	for {
		var ev Event
		if err := conn.ReadJSON(&ev); err != nil {
			return
		}
		if ev.Event != eventSubscribe {
			continue
		}
		// The subscribe data arrives as an object; capture auth + channel_data.
		var d struct {
			Channel     string `json:"channel"`
			Auth        string `json:"auth"`
			ChannelData string `json:"channel_data"`
		}
		_ = ev.Unmarshal(&d)
		select {
		case s.gotAuth <- d.Auth:
		default:
		}
		select {
		case s.gotEvent <- ev.Event:
		default:
		}
		select {
		case s.gotChannel <- d.Channel:
		default:
		}
		select {
		case s.gotChannelData <- d.ChannelData:
		default:
		}
		// Acknowledge with a presence-style success payload.
		_ = conn.WriteJSON(Event{
			Event:   eventSubscriptionSucceeded,
			Channel: d.Channel,
			Data:    mustJSONString(`{"presence":{"count":1,"ids":["42"],"hash":{"42":{"name":"Ada"}}}}`),
		})
	}
}

// TestPresenceSubscribeForwardsChannelData is an end-to-end check: connecting to
// a Soketi-like server and subscribing to a presence channel must forward the
// auth token and the channel_data as a valid, non-double-encoded JSON string.
func TestPresenceSubscribeForwardsChannelData(t *testing.T) {
	server := newSoketiLikeServer(t)

	// Laravel-style auth endpoint.
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cd, _ := json.Marshal(map[string]any{"user_id": 42, "user_info": map[string]string{"name": "Ada"}})
		resp, _ := json.Marshal(map[string]string{
			"auth":         "APP_KEY:signature",
			"channel_data": string(cd),
		})
		_, _ = w.Write(resp)
	}))
	defer authSrv.Close()

	client := New("APP_KEY", Options{
		Host:     server.host(),
		Insecure: true,
		Auth:     &EndpointAuthorizer{Endpoint: authSrv.URL},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	ch, err := client.SubscribePresence("room.1", decodePresenceUserInfo)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	select {
	case event := <-server.gotEvent:
		if event != eventSubscribe {
			t.Errorf("subscribe event = %q, want %q", event, eventSubscribe)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received subscribe event")
	}

	select {
	case channel := <-server.gotChannel:
		if channel != "presence-room.1" {
			t.Errorf("subscribed channel = %q, want presence-room.1", channel)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received subscribed channel")
	}

	select {
	case auth := <-server.gotAuth:
		if auth != "APP_KEY:signature" {
			t.Errorf("forwarded auth = %q", auth)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received subscribe auth")
	}

	select {
	case cd := <-server.gotChannelData:
		var parsed map[string]any
		if err := json.Unmarshal([]byte(cd), &parsed); err != nil {
			t.Fatalf("channel_data not valid JSON (double-encoded?): %q: %v", cd, err)
		}
		if parsed["user_id"].(float64) != 42 {
			t.Errorf("channel_data user_id = %v", parsed["user_id"])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server never received channel_data")
	}

	if !waitFor(t, time.Second, ch.IsSubscribed) {
		t.Error("presence channel never reported subscribed")
	}
}
