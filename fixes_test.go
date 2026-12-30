package pusher

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

func TestNoDuplicateSubscribe(t *testing.T) {
	s := newScriptServer(t)
	var calls atomic.Int32
	c := connect(t, s, Options{Auth: AuthorizerFunc(func(string, string) (string, string, error) {
		calls.Add(1)
		time.Sleep(50 * time.Millisecond)
		return "k:sig", "", nil
	})})
	acked := make(chan struct{}, 1)
	c.Bind("pusher_internal:subscription_succeeded", func(Event) { acked <- struct{}{} })

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			if _, err := c.Subscribe("private-a"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	s.next(t)
	s.send(t, "pusher_internal:subscription_succeeded", "private-a", `{}`)
	recv(t, acked)
	if _, err := c.Subscribe("private-a"); err != nil {
		t.Fatal(err)
	}

	s.idle(t, 100*time.Millisecond)
	if n := calls.Load(); n != 1 {
		t.Errorf("authorizations = %d, want 1", n)
	}
}

func TestUnsubscribeDuringAuthorize(t *testing.T) {
	s := newScriptServer(t)
	entered, release := make(chan struct{}), make(chan struct{})
	c := connect(t, s, Options{Auth: AuthorizerFunc(func(string, string) (string, string, error) {
		close(entered)
		<-release
		return "k:sig", "", nil
	})})

	done := make(chan error, 1)
	go func() {
		_, err := c.Subscribe("private-a")
		done <- err
	}()
	recv(t, entered)
	c.Unsubscribe("private-a")
	close(release)
	if err := recv(t, done); err != nil {
		t.Fatal(err)
	}

	if ev := s.next(t); ev.Event != eventUnsubscribe {
		t.Fatalf("frame = %s, want %s", ev.Event, eventUnsubscribe)
	}
	s.idle(t, 100*time.Millisecond)
}

func TestPendingResubscribesAfterDrop(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{AutoReconnect: true, ReconnectInterval: 10 * time.Millisecond})
	if _, err := c.Subscribe("a"); err != nil {
		t.Fatal(err)
	}
	s.next(t)
	s.closeWith(t, 1011)

	if ev := s.next(t); ev.Event != eventSubscribe {
		t.Fatalf("frame = %s, want %s", ev.Event, eventSubscribe)
	}
}

func TestServerSubscriptionErrorAllowsRetry(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{})
	errs := make(chan error, 1)
	c.OnError(func(err error) { errs <- err })
	if _, err := c.Subscribe("a"); err != nil {
		t.Fatal(err)
	}
	s.next(t)
	s.send(t, "pusher:subscription_error", "a", `{"message":"no"}`)
	recv(t, errs)

	if _, err := c.Subscribe("a"); err != nil {
		t.Fatal(err)
	}
	if ev := s.next(t); ev.Event != eventSubscribe {
		t.Fatalf("frame = %s, want %s", ev.Event, eventSubscribe)
	}
}

func TestPublicEvents(t *testing.T) {
	s := newScriptServer(t)
	c := connect(t, s, Options{Auth: AuthorizerFunc(func(string, string) (string, string, error) {
		return "k:sig", `{"user_id":"1"}`, nil
	})})

	var chAll, clientAll []string
	internal := 0
	seen := make(chan struct{}, 10)
	added := make(chan int, 1)
	done := make(chan struct{})
	// The client "*" handler runs last, so "done" closes after every append.
	c.Bind("*", func(ev Event) {
		clientAll = append(clientAll, ev.Event)
		if ev.Event == "done" {
			close(done)
		}
	})

	ch, err := c.Subscribe("presence-r")
	if err != nil {
		t.Fatal(err)
	}
	ch.Bind("*", func(ev Event) { chAll = append(chAll, ev.Event) })
	ch.Bind("pusher_internal:subscription_succeeded", func(Event) { internal++; seen <- struct{}{} })
	ch.Bind("pusher:member_added", func(Event) { added <- ch.Members().Count() })
	s.next(t)

	s.send(t, "pusher_internal:subscription_succeeded", ch.Name, `{"presence":{"ids":["1"],"hash":{},"count":1}}`)
	recv(t, seen)
	s.send(t, "pusher_internal:member_added", ch.Name, `{"user_id":"2"}`)
	if n := recv(t, added); n != 2 {
		t.Errorf("count in member_added = %d, want 2", n)
	}
	s.send(t, "pusher_internal:member_removed", ch.Name, `{"user_id":"2"}`)
	s.send(t, "pusher_internal:member_removed", ch.Name, `{"user_id":"9"}`)
	s.send(t, "done", ch.Name, `{}`)
	recv(t, done)

	want := []string{"pusher:subscription_succeeded", "pusher:member_added", "pusher:member_removed", "done"}
	if !slices.Equal(chAll, want) {
		t.Errorf("channel * = %v, want %v", chAll, want)
	}
	if !slices.Equal(clientAll, want) {
		t.Errorf("client * = %v, want %v", clientAll, want)
	}
	if internal != 1 {
		t.Errorf("internal binding fired %d times", internal)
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
