package pusher

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

const signedIn = `{"id":"42","n":1}`

// stubUser is a UserAuthenticator that fails while err is set.
type stubUser struct {
	calls atomic.Int32
	err   error
}

func (s *stubUser) AuthenticateUser(string) (string, string, error) {
	s.calls.Add(1)
	return "k:s", signedIn, s.err
}

func (s *scriptServer) signInOK(t *testing.T, userData string) {
	t.Helper()
	data, _ := json.Marshal(map[string]string{"user_data": userData})
	s.send(t, "pusher:signin_success", "", string(data))
}

func TestSignIn(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{
		UserAuth: &stubUser{}, AutoReconnect: true, ReconnectInterval: 10 * time.Millisecond,
	})
	notes := make(chan Event, 10)
	all := make(chan Event, 10)
	c.User().Bind("note", func(ev Event) { notes <- ev })
	c.User().Bind("*", func(ev Event) { all <- ev })

	for attempt := range 2 {
		if attempt == 0 {
			if err := c.SignIn(); err != nil {
				t.Fatal(err)
			}
		}
		frame := s.next(t)
		if frame.Event != "pusher:signin" {
			t.Fatalf("frame = %s", frame.Event)
		}
		if got := frameData(t, frame); !maps.Equal(got, map[string]string{"auth": "k:s", "user_data": signedIn}) {
			t.Errorf("signin data = %v", got)
		}

		s.signInOK(t, signedIn)
		frame = s.next(t)
		want := map[string]string{"channel": "#server-to-user-42"}
		if frame.Event != eventSubscribe || !maps.Equal(frameData(t, frame), want) {
			t.Fatalf("frame = %s %s", frame.Event, frame.Data)
		}
		if id := c.User().ID(); id != "42" {
			t.Errorf("ID = %q", id)
		}
		if got := string(c.User().Data()); got != signedIn {
			t.Errorf("Data = %s", got)
		}

		s.send(t, eventSubscriptionSucceeded, "#server-to-user-42", `{}`)
		s.send(t, "note", "#server-to-user-42", `{}`)
		if ev := recv(t, notes); ev.Event != "note" {
			t.Errorf("event = %s", ev.Event)
		}
		if ev := recv(t, all); ev.Event != "note" {
			t.Errorf("wildcard event = %s", ev.Event)
		}
		if n := len(c.Channels()); n != 0 {
			t.Errorf("Channels = %d, want 0", n)
		}
		if attempt == 0 {
			s.closeWith(t, 1011)
		}
	}
	if len(notes) != 0 || len(all) != 0 {
		t.Errorf("extra events: %d note, %d *", len(notes), len(all))
	}
}

func TestSignInBeforeConnect(t *testing.T) {
	s := newScriptServer(t)
	c := New("k", Options{Host: s.host(), Insecure: true, UserAuth: &stubUser{}})
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.Subscribe("news"); err != nil {
		t.Fatal(err)
	}
	if err := c.SignIn(); err != nil {
		t.Fatal(err)
	}
	if err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"pusher:signin", eventSubscribe} {
		if got := s.next(t).Event; got != want {
			t.Errorf("frame = %s, want %s", got, want)
		}
	}
}

func TestSignInTwice(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{UserAuth: &stubUser{}})
	for range 2 {
		if err := c.SignIn(); err != nil {
			t.Fatal(err)
		}
	}
	s.next(t)
	s.idle(t, 100*time.Millisecond)
}

func TestSignInFailure(t *testing.T) {
	s := newScriptServer(t)
	auth := &stubUser{err: errors.New("denied")}
	c := connect(t, s, Options{UserAuth: auth})
	failed := make(chan Event, 2)
	c.User().Bind("pusher:signin_error", func(ev Event) { failed <- ev })
	for n := range 2 {
		if err := c.SignIn(); !errors.Is(err, auth.err) {
			t.Fatalf("SignIn = %v", err)
		}
		ev := recv(t, failed)
		var payload struct{ Type, Error string }
		if err := ev.Unmarshal(&payload); err != nil || payload.Type != "AuthError" || payload.Error != "denied" {
			t.Errorf("payload = %+v, %v", payload, err)
		}
		if got := auth.calls.Load(); got != int32(n+1) {
			t.Errorf("calls = %d", got)
		}
	}
}

func TestBadUserData(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{UserAuth: &stubUser{}})
	failed := make(chan Event, 1)
	c.User().Bind("pusher:signin_error", func(ev Event) { failed <- ev })
	if err := c.SignIn(); err != nil {
		t.Fatal(err)
	}
	s.next(t)
	s.signInOK(t, `{"id":42}`)
	recv(t, failed)
	if id := c.User().ID(); id != "" {
		t.Errorf("ID = %q", id)
	}
}

func TestSignInNoAuth(t *testing.T) {
	c := New("k", Options{})
	if err := c.SignIn(); !errors.Is(err, ErrUserAuthRequired) {
		t.Errorf("SignIn = %v", err)
	}
}

func TestPresenceMe(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{
		UserAuth: &stubUser{},
		Auth:     AuthorizerFunc(func(string, string) (string, string, error) { return "k:s", "", nil }),
	})
	if err := c.SignIn(); err != nil {
		t.Fatal(err)
	}
	s.next(t)
	s.signInOK(t, signedIn)
	s.next(t)

	ch, err := c.Subscribe("presence-room")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := frameData(t, s.next(t))["channel_data"]; ok {
		t.Error("frame has channel_data")
	}
	done := make(chan Event, 1)
	ch.Bind("pusher:subscription_succeeded", func(ev Event) { done <- ev })
	s.send(t, eventSubscriptionSucceeded, "presence-room", `{"presence":{"count":1,"ids":["42"],"hash":{"42":{}}}}`)
	recv(t, done)
	if me, ok := ch.Members().Me(); !ok || me.UserID != "42" {
		t.Errorf("Me = %+v, %v", me, ok)
	}
}

func TestSecretUser(t *testing.T) {
	a := &SecretAuthorizer{Key: "appkey", Secret: "s3cr3t", User: func() (any, error) {
		return map[string]string{"id": "42"}, nil
	}}
	auth, userData, err := a.AuthenticateUser("1.2")
	if err != nil {
		t.Fatal(err)
	}
	if userData != `{"id":"42"}` {
		t.Errorf("userData = %s", userData)
	}
	if want := "appkey:" + expectedSig("s3cr3t", "1.2::user::"+userData); auth != want {
		t.Errorf("auth = %s, want %s", auth, want)
	}

	for name, user := range map[string]func() (any, error){
		"nil":        nil,
		"numeric id": func() (any, error) { return map[string]any{"id": 42}, nil },
		"missing id": func() (any, error) { return map[string]any{}, nil },
		"error":      func() (any, error) { return nil, errors.New("boom") },
	} {
		a.User = user
		if _, _, err := a.AuthenticateUser("1.2"); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestEndpointUser(t *testing.T) {
	var body map[string]string
	status, response := http.StatusOK, `{"auth":"k:s","user_data":"{\"id\":\"42\"}"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		body = map[string]string{}
		for k := range r.PostForm {
			body[k] = r.PostForm.Get(k)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(response))
	}))
	defer srv.Close()

	a := &EndpointAuthorizer{Endpoint: srv.URL, Params: map[string]string{"a": "1"}}
	auth, userData, err := a.AuthenticateUser("9.9")
	if err != nil {
		t.Fatal(err)
	}
	if auth != "k:s" || userData != `{"id":"42"}` {
		t.Errorf("auth = %q, userData = %q", auth, userData)
	}
	if want := map[string]string{"socket_id": "9.9", "a": "1"}; !maps.Equal(body, want) {
		t.Errorf("body = %v, want %v", body, want)
	}

	for _, response = range []string{`{"user_data":"{}"}`, `{"auth":"k:s"}`, `nonsense`} {
		if _, _, err := a.AuthenticateUser("9.9"); err == nil {
			t.Errorf("response %s: expected error", response)
		}
	}

	status = http.StatusForbidden
	_, _, err = a.AuthenticateUser("9.9")
	if httpErr, ok := errors.AsType[*AuthHTTPError](err); !ok || httpErr.Status != 403 {
		t.Errorf("err = %v, want AuthHTTPError 403", err)
	}
}
