package pusher

import (
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
)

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
