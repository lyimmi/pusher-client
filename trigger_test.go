package pusher

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestTriggerRejectsNonClientEvent(t *testing.T) {
	server := newMockServer(t)
	client := New("k", Options{Host: server.host(), Insecure: true})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	// Event name without the "client-" prefix must be rejected locally.
	err := client.Trigger("private-room", "my-event", map[string]string{"x": "y"})
	if !errors.Is(err, ErrInvalidClientEvent) {
		t.Fatalf("err = %v, want ErrInvalidClientEvent", err)
	}
}

func TestTriggerRejectsPublicChannel(t *testing.T) {
	server := newMockServer(t)
	client := New("k", Options{Host: server.host(), Insecure: true})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	// Correct prefix but a public channel must still be rejected.
	err := client.Trigger("my-channel", "client-typing", map[string]string{"x": "y"})
	if !errors.Is(err, ErrClientEventChannel) {
		t.Fatalf("err = %v, want ErrClientEventChannel", err)
	}
}

func TestTriggerValidClientEventSends(t *testing.T) {
	server := newMockServer(t)
	client := New("k", Options{Host: server.host(), Insecure: true})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	// Valid prefix + private channel passes validation and is accepted.
	if err := client.Trigger("private-room", "client-typing", map[string]string{"x": "y"}); err != nil {
		t.Fatalf("Trigger returned error: %v", err)
	}
}
