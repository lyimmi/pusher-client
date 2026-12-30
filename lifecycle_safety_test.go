package pusher

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCloseCancelsPendingDial(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()

	host, port, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	client := New("key", Options{
		Host:        host + ":" + port,
		Insecure:    true,
		DialTimeout: 10 * time.Second,
	})
	connectResult := make(chan error, 1)
	go func() { connectResult <- client.Connect(context.Background()) }()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("dial did not reach test server")
	}

	closeResult := make(chan error, 1)
	go func() { closeResult <- client.Close() }()
	select {
	case err := <-closeResult:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close blocked while a dial was pending")
	}
	select {
	case err := <-connectResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Connect error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Connect did not return after Close")
	}
	if got := client.State(); got != StateClosed {
		t.Fatalf("state = %v, want closed", got)
	}
}

func TestShutdownFromEventCallback(t *testing.T) {
	server := newMockServer(t)
	client := New("key", Options{Host: server.host(), Insecure: true})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatal(err)
	}

	ch, err := client.Subscribe("events")
	if err != nil {
		t.Fatal(err)
	}
	callbackDone := make(chan struct{})
	ch.Bind("my-event", func(Event) {
		client.Shutdown()
		close(callbackDone)
	})

	select {
	case <-callbackDone:
	case <-time.After(2 * time.Second):
		t.Fatal("callback did not request shutdown")
	}
	select {
	case <-client.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not join client workers")
	}
	if got := client.State(); got != StateClosed {
		t.Fatalf("state = %v, want closed", got)
	}
}

func TestCallbackWorkerPreservesDispatchOrder(t *testing.T) {
	client := New("key", Options{})
	called := make(chan int, 3)
	for i := 1; i <= 3; i++ {
		i := i
		client.enqueueCallback(func() { called <- i })
	}

	for want := 1; want <= 3; want++ {
		select {
		case got := <-called:
			if got != want {
				t.Fatalf("callback order got %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("callback %d was not called", want)
		}
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestUnbindIsStableAndIdempotent(t *testing.T) {
	client := New("key", Options{})
	ch := newChannel("events", client, decodeNoMemberInfo)
	called := make(chan int, 3)

	unbindFirst := ch.Bind("update", func(Event) { called <- 1 })
	unbindSecond := ch.Bind("update", func(Event) { called <- 2 })
	ch.Bind("update", func(Event) { called <- 3 })
	unbindFirst()
	unbindSecond()
	unbindSecond()
	ch.dispatch(Event{Event: "update"}, true)

	select {
	case got := <-called:
		if got != 3 {
			t.Fatalf("handler %d called; only the remaining handler should run", got)
		}
	case <-time.After(time.Second):
		t.Fatal("remaining handler was not called")
	}
	select {
	case got := <-called:
		t.Fatalf("unexpected handler %d called", got)
	case <-time.After(25 * time.Millisecond):
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSendReturnsQueueFull(t *testing.T) {
	client := New("key", Options{})
	client.mu.Lock()
	client.state = StateConnected
	client.sendCh = make(chan Event, 1)
	client.mu.Unlock()

	if err := client.send(Event{Event: "one"}); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if err := client.send(Event{Event: "two"}); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("second send = %v, want ErrSendQueueFull", err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
}
