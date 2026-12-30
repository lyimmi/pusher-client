package pusher

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// A connecting client must not move on to subscriptions while another
// goroutine's sign-in is still authenticating.
func TestSignInWaitsForInFlightAttempt(t *testing.T) {
	s := newScriptServer(t)
	entered, release := make(chan struct{}), make(chan struct{})
	c := connect(t, s, Options{UserAuth: UserAuthenticatorFunc(func(string) (string, string, error) {
		close(entered)
		<-release
		return "k:s", signedIn, nil
	})})
	go func() { _ = c.SignIn() }()
	recv(t, entered)

	returned := make(chan error, 1)
	go func() { returned <- c.sendSignIn() }()
	select {
	case <-returned:
		t.Error("returned before the sign-in frame was sent")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if got := s.next(t).Event; got != "pusher:signin" {
		t.Errorf("frame = %s", got)
	}
}

func TestReconnectDroppedDuringAuth(t *testing.T) {
	s := newScriptServer(t)
	var calls atomic.Int32
	c := connect(t, s, Options{
		AutoReconnect:     true,
		ReconnectInterval: 10 * time.Millisecond,
		UserAuth: UserAuthenticatorFunc(func(string) (string, string, error) {
			if calls.Add(1) == 2 {
				s.closeWith(t, 1011)
				time.Sleep(100 * time.Millisecond)
			}
			return "k:s", signedIn, nil
		}),
	})
	if err := c.SignIn(); err != nil {
		t.Fatal(err)
	}
	s.next(t)
	s.closeWith(t, 1011)
	if !waitFor(t, testTimeout, func() bool { return s.connCount() >= 3 }) {
		t.Fatalf("connections = %d, want 3", s.connCount())
	}
}

func TestEndpointAuthTimeout(t *testing.T) {
	old := defaultHTTPClient.Timeout
	defaultHTTPClient.Timeout = 50 * time.Millisecond
	t.Cleanup(func() { defaultHTTPClient.Timeout = old })
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)

	a := &EndpointAuthorizer{Endpoint: srv.URL}
	done := make(chan error, 1)
	go func() {
		_, _, err := a.AuthenticateUser("1.1")
		done <- err
	}()
	if err := recv(t, done); err == nil {
		t.Error("expected a timeout error")
	}
}
