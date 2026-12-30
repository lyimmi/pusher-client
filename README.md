# Pusher Client for Go

A Go client for the [Pusher Channels](https://pusher.com/channels) protocol.
Subscribe to public, private, presence, and encrypted channels over WebSockets.

This is a client library for receiving events. Use Pusher's server SDK to
publish events. The project is early-stage and is not recommended for
production use yet.

## Install

```bash
go get github.com/lyimmi/pusher-client
```

## Quick start

Replace `YOUR_APP_KEY` with your Pusher app key:

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"

	pusher "github.com/lyimmi/pusher-client"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	client := pusher.New("YOUR_APP_KEY", pusher.Options{
		Cluster:       "mt1",
		AutoReconnect: true,
	})
	if err := client.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	channel, err := client.Subscribe("my-channel")
	if err != nil {
		log.Fatal(err)
	}
	channel.Bind("my-event", func(event pusher.Event) {
		log.Printf("received: %s", event.String())
	})

	<-ctx.Done()
}
```

## Examples

Each example is a standalone Go program with its configuration in the source.
Replace placeholder app keys, URLs, tokens, and keys with values for your app.

| Example | Covers | Run |
| --- | --- | --- |
| [Public channel](example/public) | Connect and listen for an event | `go run ./example/public` |
| [Private channel](example/private) | HTTP endpoint authorization | `go run ./example/private` |
| [Presence channel](example/presence) | Authorize, decode member info, and list members | `go run ./example/presence` |
| [Encrypted channel](example/encrypted) | Decrypt events using a 32-byte master key | `go run ./example/encrypted` |

Private and presence channels require an application auth endpoint that returns
the Pusher authorization response. For encrypted channels, that endpoint may
also return the channel's shared secret; otherwise, configure the app's
32-byte master key in `pusher.Options.EncryptionMasterKey`, as shown in the
example.

## Features

- Automatic reconnection, keepalive, and connection-state callbacks
- Event handlers for individual channels or all channels
- Private, presence, and end-to-end encrypted channels
- Presence member tracking and client events
- Custom WebSocket hosts, TLS settings, and debug logging

Client events must use a `client-` event name and can only be triggered on
private or presence channels. Client events must also be enabled for your app.

## License

MIT
