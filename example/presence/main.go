package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"

	pusher "github.com/lyimmi/pusher-client"
)

type UserInfo struct {
	Name string `json:"name"`
}

func decodeUserInfo(raw json.RawMessage) (UserInfo, error) {
	var info UserInfo
	err := json.Unmarshal(raw, &info)
	return info, err
}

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
	})
	defer client.Close()

	if err := client.Connect(ctx); err != nil {
		return err
	}

	channel, err := client.SubscribePresence("room.1", decodeUserInfo)

	// OR it could be done with a generic decoder function:
	// channel, err := client.SubscribePresence[UserInfo]("room.1", nil)

	if err != nil {
		return err
	}
	channel.Bind("pusher:subscription_succeeded", func(pusher.Event) {
		channel.Members().Each(func(member pusher.Member[UserInfo]) {
			log.Printf("member %s: %s", member.UserID, member.UserInfo.Name)
		})
	})
	channel.Bind("message", func(event pusher.Event) {
		log.Printf("received %s: %s", event.Event, event.String())
	})

	log.Println("listening; press Ctrl-C to exit")
	<-ctx.Done()
	return nil
}
