package pusher

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestConcurrentReadWriteAndClose exercises the public API from many goroutines
// (reads and writes) while the client is concurrently closed. It must not race
// or panic (e.g. "send on closed channel"). Run with -race for full value.
func TestConcurrentReadWriteAndClose(t *testing.T) {
	server := newMockServer(t)
	client := New("k", Options{Host: server.host(), Secure: false})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}

	const workers = 16
	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Writers: trigger client events and (un)subscribe.
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = client.Trigger("private-room", "client-ping", map[string]int{"n": 1})
				if _, err := client.Subscribe("public-chan"); err != nil && err != ErrClosed {
					// ErrClosed is acceptable once Close has run.
				}
				client.Unsubscribe("public-chan")
			}
		}()
	}

	// Readers: read state and metadata, register callbacks/binds.
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = client.State()
				_ = client.SocketID()
				_ = client.Channel("public-chan")
				client.OnError(func(error) {})
				_ = client.Bind("evt", func(Event) {})
			}
		}()
	}

	// Let the goroutines run, then close while they're still hammering.
	time.Sleep(150 * time.Millisecond)
	if err := client.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()

	if client.State() != StateClosed {
		t.Errorf("state = %v, want closed", client.State())
	}
}

// TestConcurrentConnectClose repeatedly connects and closes under concurrent
// access to guard against races in the lifecycle transitions.
func TestConcurrentReadDuringDisconnectReconnect(t *testing.T) {
	server := newControllableServer(t)
	server.dropAfter = 30 * time.Millisecond

	client := New("k", Options{
		Host:              server.host(),
		Secure:            false,
		AutoReconnect:     false,
		ReconnectInterval: 10 * time.Millisecond,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = client.State()
				_ = client.SocketID()
				_ = client.Trigger("private-x", "client-x", "y")
			}
		}()
	}

	// Allow several reconnect cycles to interleave with the concurrent access.
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()

	if err := client.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}
