package pusher

import (
	"bytes"
	"crypto/sha256"
	"testing"
)

var signOnly = AuthorizerFunc(func(string, string) (string, string, error) {
	return "k:sig", "", nil
})

func TestEncryptedSystemEventNotDecrypted(t *testing.T) {
	s := newScriptServer(t)
	secret := sha256.Sum256([]byte("s"))
	c := connect(t, s, Options{Auth: EncryptedAuthorizerFunc(func(string, string) (string, string, []byte, error) {
		return "k:sig", "", secret[:], nil
	})})
	errs := make(chan error, 10)
	c.OnError(func(err error) { errs <- err })

	ch, err := c.Subscribe("private-encrypted-cache-x")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 1)
	ch.Bind("pusher:cache_miss", func(ev Event) { got <- ev.String() })
	s.next(t)
	s.send(t, "pusher:cache_miss", ch.Name, `{}`)

	if data := recv(t, got); data != `{}` {
		t.Errorf("data = %s", data)
	}
	if len(errs) != 0 {
		t.Errorf("unexpected error: %v", <-errs)
	}
}

func TestMasterKeyFallback(t *testing.T) {
	s := newScriptServer(t)
	key := bytes.Repeat([]byte("m"), 32)
	c := connect(t, s, Options{Auth: signOnly, EncryptionMasterKey: key})

	ch, err := c.SubscribeEncrypted("x")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 1)
	ch.Bind("e", func(ev Event) { got <- ev.String() })
	s.next(t)

	secret := sha256.Sum256(append([]byte("private-encrypted-x"), key...))
	payload, err := EncryptPayload(secret[:], []byte(`{"a":1}`))
	if err != nil {
		t.Fatal(err)
	}
	s.send(t, "e", ch.Name, string(payload))

	if data := recv(t, got); data != `{"a":1}` {
		t.Errorf("data = %s", data)
	}
}
