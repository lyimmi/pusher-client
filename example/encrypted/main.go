package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	pusher "github.com/lyimmi/pusher-client"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client := pusher.New("YOUR_APP_KEY", pusher.Options{
		Cluster: "mt1",
		Auth: &pusher.EndpointAuthorizer{
			Endpoint: "https://your-app.example.com/broadcasting/auth",
			Headers:  map[string]string{"Authorization": "Bearer YOUR_API_TOKEN"},
		},
		EncryptionMasterKey: []byte("0123456789abcdef0123456789abcdef"), // Replace this placeholder with your app's 32-byte master key.
	})
	defer client.Close()

	if err := client.Connect(ctx); err != nil {
		return err
	}

	channel, err := client.SubscribeEncrypted("private-room")
	if err != nil {
		return err
	}
	channel.Bind("message", func(event pusher.Event) {
		log.Printf("received decrypted %s: %s", event.Event, event.String())
	})

	log.Println("listening; press Ctrl-C to exit")
	<-ctx.Done()
	return nil
}
