// Command example demonstrates connecting to Pusher Channels, subscribing to a
// public channel, and authorizing a private channel so client events can be
// triggered.
//
// Usage:
//
//	# Public only
//	go run ./example -key APP_KEY -cluster mt1 -channel my-channel -event my-event
//
//	# With a private channel authorized via a Laravel/Soketi auth endpoint
//	go run ./example -channel chat -event message \
//	    -auth https://your-app.test/broadcasting/auth -token "$API_TOKEN"
//
//	# Or sign locally with the app secret (no auth server; e.g. Soketi dev).
//	# Host/port come from .env (PUSHER_HOST / PUSHER_PORT) or PUSHER_SECRET.
//	go run ./example -channel chat -event message -key APP_KEY -secret APP_SECRET
//
//	# User sign-in, server-to-user events and watchlist: set
//	# PUSHER_USER_AUTH_ENDPOINT, or PUSHER_USER_ID with PUSHER_SECRET (and
//	# optionally PUSHER_WATCHLIST, a comma-separated list of user IDs).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pusher "github.com/lyimmi/pusher-client"
)

func main() {
	key := flag.String("key", "", "Pusher application key (overrides .env)")
	cluster := flag.String("cluster", "", "Pusher cluster (overrides .env)")
	channelName := flag.String("channel", "my-channel", "base channel name to subscribe to")
	eventName := flag.String("event", "my-event", "event to bind to")
	envFile := flag.String("env", ".env", "path to a .env file with PUSHER_* config")
	authEndpoint := flag.String("auth", "", "auth endpoint URL for private/presence channels (overrides PUSHER_AUTH_ENDPOINT)")
	authToken := flag.String("token", "", "bearer token sent to the auth endpoint (e.g. Sanctum/Passport)")
	secret := flag.String("secret", "", "app secret for local signing of private/presence channels (overrides PUSHER_SECRET)")
	debug := flag.Bool("debug", false, "enable verbose slog debug logging (overrides PUSHER_DEBUG)")
	flag.Parse()

	// Load configuration from the .env file (and process environment).
	key2, opts, err := pusher.LoadConfig(*envFile)
	if err != nil {
		// Fall back to flags when no .env-provided key is available.
		if *key == "" {
			log.Fatalf("config: %v (provide -key or set PUSHER_APP_KEY)", err)
		}
		opts = pusher.Options{AutoReconnect: true}
	}

	// CLI flags take precedence over .env values when provided.
	if *key != "" {
		key2 = *key
	}
	if *cluster != "" {
		opts.Cluster = *cluster
	}
	if *debug {
		opts.Debug = true
	}

	// When debug logging is on, route slog at debug level to stderr so the
	// client's debug events are visible.
	if opts.Debug {
		slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		})))
	}

	// Configure authorization for private/presence channels.
	//Precedence: -auth (HTTP endpoint)  >  -secret (local signing)  >  whatever .env set.
	if *authEndpoint != "" {
		authorizer := &pusher.EndpointAuthorizer{Endpoint: *authEndpoint}
		if *authToken != "" {
			authorizer.Headers = map[string]string{"Authorization": "Bearer " + *authToken}
		}
		opts.Auth = authorizer
	} else if *secret != "" {
		// Local signing — no auth server needed.
		opts.Auth = &pusher.SecretAuthorizer{Key: key2, Secret: *secret}
	} else if *authToken != "" {
		// A token was given but no new endpoint: attach it to the authorizer built from the .env endpoint, if one was loaded.
		if existing, ok := opts.Auth.(*pusher.EndpointAuthorizer); ok {
			existing.Headers = map[string]string{"Authorization": "Bearer " + *authToken}
		}
	}

	opts.UserAuth = userAuth(key2)

	client := pusher.New(key2, opts)

	client.OnStateChange(func(prev, next pusher.ConnectionState) {
		log.Printf("state: %s -> %s", prev, next)
	})
	client.OnError(func(err error) {
		log.Printf("error: %v", err)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer client.Close()

	log.Printf("connected with socket id %s", client.SocketID())

	if opts.UserAuth != nil {
		signIn(client, *eventName)
	}

	// 1) Public channel: subscribe and listen.
	ch, err := client.Subscribe(*channelName)
	if err != nil {
		log.Fatalf("subscribe %q: %v", *channelName, err)
	}
	ch.Bind(*eventName, func(ev pusher.Event) {
		log.Printf("[%s] %s: %s", ev.Channel, ev.Event, ev.String())
	})

	// 2) Private & Presence & Encrypted channel: only attempt when an authorizer is configured, since private channels require an auth signature from your server.
	if opts.Auth == nil {
		log.Printf("no authorizer configured; skipping private channel (set -auth or PUSHER_AUTH_ENDPOINT to enable it)")
	} else {
		pch, err := client.SubscribePrivate(*channelName)
		if err != nil {
			log.Fatalf("subscribe %q: %v", "private-"+*channelName, err)
		}
		pch.Bind(*eventName, func(ev pusher.Event) {
			log.Printf("[%s] %s: %s", ev.Channel, ev.Event, ev.String())
		})

		prch, err := client.SubscribePresence(*channelName, func(raw json.RawMessage) (json.RawMessage, error) {
			return raw, nil
		})
		if err != nil {
			log.Fatalf("subscribe %q: %v", "presence-"+*channelName, err)
		}
		prch.Bind(*eventName, func(ev pusher.Event) {
			log.Printf("[%s] %s: %s", ev.Channel, ev.Event, ev.String())
		})

		prech, err := client.SubscribeEncrypted(*channelName)
		if err != nil {
			log.Fatalf("subscribe %q: %v", "private-encrypted-"+*channelName, err)
		}
		prech.Bind(*eventName, func(ev pusher.Event) {
			log.Printf("[%s] %s: %s", ev.Channel, ev.Event, ev.String())
		})

		// Wait for the subscription to be acknowledged before triggering a client event.
		// The server rejects client events on channels you are not yet subscribed to.
		if waitSubscribed(pch, 5*time.Second) {
			err := client.Trigger(pch.Name, "client-"+*eventName, map[string]string{"message": "Hello from Go!"})
			if err != nil {
				log.Printf("trigger failed: %v", err)
			}
		}
	}

	log.Printf("listening for %q on %q (Ctrl-C to quit)", *eventName, *channelName)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	log.Println("shutting down")
}

// userAuth builds the user authenticator from the environment, or nil.
func userAuth(key string) pusher.UserAuthenticator {
	if endpoint := os.Getenv("PUSHER_USER_AUTH_ENDPOINT"); endpoint != "" {
		return &pusher.EndpointAuthorizer{Endpoint: endpoint}
	}
	id, secret := os.Getenv("PUSHER_USER_ID"), os.Getenv(pusher.EnvSecret)
	if id == "" || secret == "" {
		return nil
	}
	return &pusher.SecretAuthorizer{Key: key, Secret: secret, User: func() (any, error) {
		user := map[string]any{"id": id}
		if list := os.Getenv("PUSHER_WATCHLIST"); list != "" {
			user["watchlist"] = strings.Split(list, ",")
		}
		return user, nil
	}}
}

// signIn binds the user and watchlist handlers and signs in.
func signIn(client *pusher.Client, eventName string) {
	client.Bind("pusher:signin_success", func(pusher.Event) {
		log.Printf("signed in as %s", client.User().ID())
	})
	client.User().Bind("pusher:signin_error", func(ev pusher.Event) {
		log.Printf("sign-in failed: %s", ev.String())
	})
	client.User().Bind(eventName, func(ev pusher.Event) {
		log.Printf("[user] %s: %s", ev.Event, ev.String())
	})
	for _, name := range []string{"online", "offline"} {
		client.Watchlist().Bind(name, func(ev pusher.WatchlistEvent) {
			log.Printf("watchlist %s: %v", ev.Name, ev.UserIDs)
		})
	}
	if err := client.SignIn(); err != nil {
		log.Printf("sign-in: %v", err)
	}
}

// waitSubscribed blocks until the channel reports subscribed or the timeout
// elapses.
func waitSubscribed(ch pusher.ChannelHandle, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ch.IsSubscribed() {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return ch.IsSubscribed()
}
