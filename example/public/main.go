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
		Cluster:       "mt1",
		AutoReconnect: true,
	})
	defer client.Close()

	if err := client.Connect(ctx); err != nil {
		return err
	}

	channel, err := client.Subscribe("my-channel")
	if err != nil {
		return err
	}
	channel.Bind("my-event", func(event pusher.Event) {
		log.Printf("received %s: %s", event.Event, event.String())
	})

	log.Println("listening; press Ctrl-C to exit")
	<-ctx.Done()
	return nil
}
