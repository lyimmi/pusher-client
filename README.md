A Go client for the [Pusher Channels](https://pusher.com/channels) protocol (protocol version 7). It speaks the Pusher WebSocket protocol directly and supports public, private, encrypted and presence channels, event binding, ping/pong keepalive and optional automatic reconnection.

This is a client library (subscriber). For server-side publishing use Pusher's official server SDK.

## Install

```bash
go get github.com/lyimmi/pusher-client
```

## Quick start

```go
package main

import (
	"context"
	"log"
	"time"

	pusher "github.com/zambolevente/pusher-client"
)

func main() {
	client := pusher.New(&pusher.Options{Key: "APP_KEY", 
		Cluster:       "mt1",
		Secure:        true,
		AutoReconnect: true,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ch, err := client.Subscribe("my-channel")
	if err != nil {
		log.Fatal(err)
	}

	ch.Bind("my-event", func(ev pusher.Event) {
		var data struct{ Message string `json:"message"` }
		_ = ev.Unmarshal(&data)
		log.Printf("received: %s", data.Message)
	})

	select {} // block forever
}
```

## Features

- **Public channels** — `client.Subscribe("my-channel")`
- **Private & presence channels** — provide an `Authorizer` in `Options.Auth`
- **Encrypted channels** — `client.SubscribeEncrypted("room")`; end-to-end
  encrypted (`private-encrypted-`) payloads are decrypted transparently
- **Presence members** — `Channel.Members()` plus `BindMemberAdded` / `BindMemberRemoved`
- **Event binding** — `channel.Bind(event, handler)`; use `"*"` to catch every event
- **Global binding** — `client.Bind(event, handler)` across all channels
- **Client events** — `client.Trigger("private-x", "client-typing", payload)` (see note below)
- **Lifecycle hooks** — `OnStateChange` and `OnError`
- **Keepalive** — activity-based ping with pong-timeout dead-connection detection
- **Auto-reconnect** — opt-in, exponential backoff with jitter, close-code aware
- **TLS options** — custom `*tls.Config` or `TLSSkipVerify` for local/self-hosted servers
- **Debug logging** — structured `log/slog` output of the full lifecycle when enabled
- **`.env` config** — load keys and options from a `.env` file or the environment

### Client events (triggering from the client)

`Trigger` sends a **client event**, which Pusher/Soketi restrict to three rules:

1. The event name **must** start with `client-` (e.g. `client-typing`).
2. It can only be sent on a **private** or **presence** channel — never a public one.
3. "Client events" must be **enabled** in your app/server settings (Pusher
   dashboard, or `enableClientMessages`/app config in Soketi).

The client validates rules 1 and 2 locally and returns `ErrInvalidClientEvent`
or `ErrClientEventChannel` before contacting the server, so you don't get the
cryptic `Unsupported event received on socket` error.

```go
// bad: public channel + no "client-" prefix
client.Trigger("my-channel", "my-event", payload) // -> ErrClientEventChannel

// good
client.Subscribe("private-chat")
client.Trigger("private-chat", "client-typing", map[string]any{"user": "ada"})
```

## Configuration from `.env`

Configure the client from a `.env` file (or the process environment) instead of
hard-coding values. Copy `.env.example` to `.env` and fill in your values:

```bash
cp .env.example .env
```

```dotenv
PUSHER_APP_KEY=your-app-key
PUSHER_CLUSTER=mt1
PUSHER_SECURE=true
PUSHER_AUTO_RECONNECT=true
PUSHER_AUTH_ENDPOINT=https://your-app.example.com/pusher/auth
```

Then build a client directly from it:

```go
// Loads .env (and process env), returning a ready-to-use client.
client, err := pusher.NewFromEnv(".env")
if err != nil {
	log.Fatal(err)
}
```

Or load the key and `Options` separately if you want to tweak them in code:

```go
key, opts, err := pusher.LoadConfig(".env")
if err != nil {
	log.Fatal(err)
}
opts.AutoReconnect = true
client := pusher.New(key, &opts)
```

You can also load `.env` into the environment yourself (e.g. early in `main`)
and read config from the process environment:

```go
_ = pusher.LoadEnv()          // loads ./.env if present (no error if missing)
client, err := pusher.NewFromEnv()
```

### Recognised environment variables

| Variable                        | Maps to                       | Notes                                   |
|---------------------------------|-------------------------------|-----------------------------------------|
| `PUSHER_APP_KEY`                | app key                       | **required**                            |
| `PUSHER_CLUSTER`                | `Cluster`                     |                                         |
| `PUSHER_HOST`                   | `Host`                        | overrides cluster                       |
| `PUSHER_SECURE`                 | `Secure`                      | bool, defaults to `true`                |
| `PUSHER_PORT`                   | `Port`                        | int                                     |
| `PUSHER_DIAL_TIMEOUT`           | `DialTimeout`                 | duration (e.g. `5s`)                    |
| `PUSHER_ACTIVITY_TIMEOUT`       | `ActivityTimeout`             | duration (e.g. `55s`)                   |
| `PUSHER_PONG_TIMEOUT`           | `PongTimeout`                 | duration                                |
| `PUSHER_AUTO_RECONNECT`         | `AutoReconnect`               | bool                                    |
| `PUSHER_MAX_RECONNECT_ATTEMPTS` | `MaxReconnectAttempts`        | int (`0` = unlimited)                   |
| `PUSHER_RECONNECT_INTERVAL`     | `ReconnectInterval`           | duration                                |
| `PUSHER_AUTH_ENDPOINT`          | `Auth` (`EndpointAuthorizer`) | sets up HTTP authorizer                 |
| `PUSHER_SECRET`                 | `Auth` (`SecretAuthorizer`)   | local signing (dev/test); endpoint wins |
| `PUSHER_ENCRYPTION_MASTER_KEY`  | `EncryptionMasterKey`         | base64 (32 bytes); `base64:` prefix ok  |
| `PUSHER_CLIENT_NAME`            | `ClientName`                  |                                         |
| `PUSHER_CLIENT_VERSION`         | `ClientVersion`               |                                         |
| `PUSHER_DEBUG`                  | `Debug`                       | bool, verbose `slog` debug logging      |


## Private / presence channels

Private and presence channels require an auth signature obtained from your
application server. Implement `Authorizer` or use the built-in HTTP authorizer:

```go
client := pusher.New(&pusher.Options{Key: "APP_KEY", 
	Cluster: "mt1",
	Auth: &pusher.EndpointAuthorizer{
		Endpoint: "https://your-app.example.com/pusher/auth",
		Headers:  map[string]string{"Authorization": "Bearer " + token},
	},
})

ch, _ := client.Subscribe("private-orders")
ch.Bind("order.created", func(ev pusher.Event) { /* ... */ })
```

There are also prefix-adding helpers:

```go
ch, _ := client.SubscribePrivate("orders")  // -> "private-orders"
pc, _ := client.SubscribePresence("room.1") // -> "presence-room.1"
```

### Presence channels & members

Presence channels track who is in the channel. After subscribing, read the
live member set via `Channel.Members()` and observe joins/leaves with
`BindMemberAdded` / `BindMemberRemoved`:

```go
pc, _ := client.SubscribePresence("room.1")

pc.Bind("pusher_internal:subscription_succeeded", func(pusher.Event) {
	members := pc.Members()
	fmt.Println("online:", members.Count())
	if me, ok := members.Me(); ok {
		fmt.Println("me:", me.UserID)
	}
	members.Each(func(m pusher.Member) {
		var info struct{ Name string `json:"name"` }
		_ = m.Unmarshal(&info)
		fmt.Printf("- %s (%s)\n", m.UserID, info.Name)
	})
})

pc.BindMemberAdded(func(m pusher.Member) { fmt.Println("joined:", m.UserID) })
pc.BindMemberRemoved(func(m pusher.Member) { fmt.Println("left:", m.UserID) })
```

`Members` is thread-safe (`Count`, `Get`, `Me`, `Each`, `Slice`). The member's
`UserInfo` is raw JSON; decode it with `Member.Unmarshal`. "Me" is resolved from
the `user_id` in the `channel_data` your authorizer returns.

### Faking an authorizer (tests & local dev)

You don't need a real auth server to develop or test. There are two built-in
shortcuts.

**1. `AuthorizerFunc` — a stub returning canned values** (great for unit tests):

```go
auth := pusher.AuthorizerFunc(func(socketID, channel string) (string, string, error) {
	return "APP_KEY:fakesignature", "", nil // private channel
})

client := pusher.New(&pusher.Options{Key: "APP_KEY", Auth: auth})
```

For a presence channel, return a `channel_data` JSON string too:

```go
auth := pusher.AuthorizerFunc(func(socketID, channel string) (string, string, error) {
	return "APP_KEY:fakesig", `{"user_id":"42","user_info":{"name":"Ada"}}`, nil
})
```

> A made-up signature is fine when you talk to a fake/mock server. A *real*
> Pusher/Soketi server validates the signature, so use the next option there.

**2. `SecretAuthorizer` — sign locally with the app secret** (valid against a
real Soketi/Pusher server, no HTTP endpoint required):

```go
client := pusher.New(&pusher.Options{Key: "APP_KEY", 
	Host: "127.0.0.1", Port: 6001, Secure: false,
	Auth: &pusher.SecretAuthorizer{
		Key:    "APP_KEY",
		Secret: "APP_SECRET", // your Soketi/Pusher app secret
	},
})

// Presence members: supply user_id / user_info.
presenceAuth := &pusher.SecretAuthorizer{
	Key:    "APP_KEY",
	Secret: "APP_SECRET",
	Presence: func(channel string) (pusher.PresenceMemberData, error) {
		return pusher.PresenceMemberData{
			UserID:   "42",
			UserInfo: map[string]string{"name": "Ada"},
		}, nil
	},
}
```

It computes `HMAC-SHA256(secret, "socketID:channel[:channel_data]")` and returns
`key:signature` — exactly the Pusher algorithm.

> ⚠️ Never ship a real production **secret** inside a distributed client. Use
> `SecretAuthorizer` only in tests, local dev, or trusted backend processes.

## Encrypted channels (end-to-end encryption)

Channels prefixed with `private-encrypted-` carry **end-to-end encrypted**
payloads. Each channel has a 32-byte shared secret; the client decrypts incoming
event data with [NaCl `secretbox`](https://pkg.go.dev/golang.org/x/crypto/nacl/secretbox)
(XSalsa20-Poly1305) before handing it to your handlers — exactly the Pusher
protocol. The wire payload is `{"nonce":"<base64>","ciphertext":"<base64>"}`.

Subscribe with the `SubscribeEncrypted` helper (it adds the prefix for you):

```go
ch, err := client.SubscribeEncrypted("room") // -> "private-encrypted-room"
ch.Bind("my-event", func(ev pusher.Event) {
  var msg struct{ Message string `json:"message"` }
  _ = ev.Unmarshal(&msg) // ev.Data is already decrypted
  log.Println(msg.Message)
})
```

The shared secret can be supplied two ways; the client tries them in order:

- **Auth endpoint (`EndpointAuthorizer`)** returns the `shared_secret` (base64)
  field for encrypted channels — the standard Pusher/Laravel flow. Nothing extra
  is needed; an endpoint-provided secret always takes precedence.
- **Project-wide master key (`Options.EncryptionMasterKey`)** — when no secret
  is supplied by the authorizer, the client derives it locally as
  `SHA256(channelName || masterKey)` (the Pusher server algorithm). Set the app's
  32-byte master key once on `Options` and it applies to every encrypted channel:

  ```go
  client := pusher.New(&pusher.Options{Key: "APP_KEY", 
	Host: "127.0.0.1", Port: 6001, Secure: false,
	Auth:                &pusher.SecretAuthorizer{Key: "APP_KEY", Secret: "APP_SECRET"},
	EncryptionMasterKey: masterKey, // 32 raw bytes, app-wide
  })
  ```

  You can also load it from the environment via `PUSHER_ENCRYPTION_MASTER_KEY`
  (base64, optionally `base64:`-prefixed) — see the config section.

For anything bespoke (KMS, per-user rotated keys, a custom secret-distribution
scheme), implement the `EncryptedAuthorizer` interface and return whatever secret
your backend dictates; the decryption pipeline doesn't care where it came from.

If a payload fails to decrypt (e.g. the server rotated the key), the client
automatically re-authorizes once to fetch a fresh secret and retries; if it
still fails the event is dropped and the error is delivered to `OnError`.

> **Note:** per the Pusher protocol, **client events are not supported** on
> encrypted channels — `Trigger` returns `ErrClientEventEncrypted` for a
> `private-encrypted-` channel.

## Self-hosted servers (Soketi) & Laravel auth

The client speaks Pusher protocol v7, so it works with
[Soketi](https://soketi.app) and other Pusher-compatible servers — point it at
your host/port and authenticate against a Laravel `/broadcasting/auth` endpoint.

```go
client := pusher.New(&pusher.Options{Key: "app-key", 
	Host:          "127.0.0.1", // your Soketi host
	Port:          6001,         // Soketi default
	Secure:        false,        // ws:// in local dev, wss:// in prod
	AutoReconnect: true,
	Auth: &pusher.EndpointAuthorizer{
		// Laravel's broadcasting auth route.
		Endpoint: "https://your-app.test/broadcasting/auth",
		// Token auth (Sanctum/Passport). For session auth send the
		// X-CSRF-TOKEN header and a cookie via a custom *http.Client.
		Headers: map[string]string{"Authorization": "Bearer " + apiToken},
		// Optional: send application/x-www-form-urlencoded instead of JSON.
		// Form: true,
	},
})

ch, _ := client.Subscribe("presence-room.1")
ch.Bind("App\\Events\\MessageSent", func(ev pusher.Event) { /* ... */ })
```

Equivalent `.env`:

```dotenv
PUSHER_APP_KEY=app-key
PUSHER_HOST=127.0.0.1
PUSHER_PORT=6001
PUSHER_SECURE=false
PUSHER_AUTH_ENDPOINT=https://your-app.test/broadcasting/auth
```

Notes for Laravel:

- **Presence `channel_data`** — Laravel returns `channel_data` as a JSON-encoded
  string and the presence auth signature is computed over that exact string. The
  authorizer forwards it verbatim (it does **not** re-encode it), so presence
  member info and signatures stay valid.
- **Auth route protection** — `/broadcasting/auth` lives behind your auth
  middleware. For a non-browser Go client use an API token guard (Sanctum /
  Passport) and pass it via `Headers`. For session/cookie auth you'll also need
  a CSRF token and a cookie jar (supply a custom `*http.Client`).
- **Content type** — Laravel accepts both JSON (default) and form-encoded
  (`Form: true`) auth requests.

## Options

| Field                  | Default              | Description                                   |
| ---------------------- | -------------------- | --------------------------------------------- |
| `Cluster`              | `mt1`                | Pusher cluster (ignored when `Host` is set)   |
| `Host`                 | derived from cluster | Override the WebSocket host                   |
| `Secure`               | `true`               | Use `wss` (true) or `ws` (false)              |
| `Port`                 | 443 / 80             | Override the port                             |
| `ActivityTimeout`      | `55s`                | Inactivity period before sending a ping       |
| `PongTimeout`          | `30s`                | Grace period for a pong before reconnecting   |
| `WriteTimeout`         | `10s`                | Max time a single frame write may block       |
| `AutoReconnect`        | `false`              | Reconnect automatically on connection loss    |
| `MaxReconnectAttempts` | `0` (unlimited)      | Cap reconnect attempts                        |
| `ReconnectInterval`    | `3s`                 | Base backoff between reconnect attempts        |
| `MaxReconnectInterval` | `30s`                | Cap on the exponential backoff delay          |
| `Auth`                 | `nil`                | Authorizer for private/presence channels      |
| `TLSConfig`            | `nil`                | Custom `*tls.Config` for secure connections   |
| `TLSSkipVerify`        | `false`              | Skip TLS cert verification (dev only)         |
| `Debug`                | `false`              | Verbose `slog` debug logging                  |
| `Logger`               | `slog.Default()`     | `*slog.Logger` used when `Debug` is true      |

## Connection resilience

The client is built to survive flaky networks:

- **Reconnect policy from close codes** — when the server closes the connection
  it sends a Pusher close code, surfaced as a `*ServerCloseError`. Codes
  4000–4099 are **fatal** (bad config, app disabled, unauthorized): the client
  will **not** auto-reconnect with the same parameters. Codes 4100+ are retried
  with backoff.

- **Activity-based ping** — after `ActivityTimeout` of inbound silence the client
  sends a `pusher:ping` (slightly early, to leave room for the pong), so idle
  connections stay alive. The server-advertised activity timeout is honoured
  when it is shorter than the configured one.
- **Dead-connection detection** — every connection carries a read deadline of
  `ActivityTimeout + PongTimeout`. If no frame (not even a pong) arrives in that
  window — e.g. a half-open TCP connection after a Wi-Fi drop or NAT timeout —
  the read fails and reconnection is triggered. Without this, a silent drop could
  hang indefinitely.
- **Write deadlines** — a stalled write fails fast (`WriteTimeout`) and forces a
  reconnect instead of blocking.
- **Exponential backoff with jitter** — reconnect delays grow from
  `ReconnectInterval` up to `MaxReconnectInterval`, with full jitter to avoid
  thundering-herd reconnects against the server.
- **Automatic re-subscription** — channels you subscribed to are re-subscribed
  after every successful reconnect.
- **No goroutine leaks** — each connection's read/write/keepalive goroutines are
  scoped to that connection and torn down on disconnect.

Enable it with `AutoReconnect: true` and observe transitions via `OnStateChange`.

## Debug logging

Set `Debug: true` to emit verbose, structured logs via [`log/slog`](https://pkg.go.dev/log/slog)
covering the connection lifecycle: dialing, connection established (with socket
id), state changes, frames sent/received, ping/pong keepalive, subscriptions and
authorization, reconnect attempts/backoff, and disconnects. All records are at
`slog.LevelDebug` and tagged with `component=pusher-client`.

```go
import "log/slog"

// Optional: provide your own logger; defaults to slog.Default().
logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
	Level: slog.LevelDebug, // debug records are filtered out otherwise
}))

client := pusher.New(&pusher.Options{Key: "APP_KEY", 
	Cluster: "mt1",
	Debug:   true,
	Logger:  logger,
})
```

Or via `.env`:

```dotenv
PUSHER_DEBUG=true
```

> Remember to set your handler level to `slog.LevelDebug`; the default `slog`
> handler drops debug records. When `Debug` is `false`, logging is a cheap no-op.
> In the example program, pass `-debug` to turn it on.

## Thread safety

A `*Client` is safe for concurrent use by multiple goroutines. You can freely
call its methods — `Connect`, `Subscribe`, `Unsubscribe`, `Trigger`, `Bind`,
`State`, `SocketID`, `Channel`, `OnStateChange`, `OnError`, `Disconnect`,
`Close` — from different goroutines at the same time. Internally all shared
state is guarded by a mutex, and queuing a frame can't race with shutdown, so
concurrent writes (e.g. `Trigger`) and a concurrent `Close` won't panic.

`*Channel` is likewise safe: `Bind`, the returned unbind function, and
`IsSubscribed` can be called concurrently.

Notes:

- **Event handlers run on the client's internal read goroutine.** Keep them
  quick and non-blocking; offload heavy work to your own goroutine/channel. Long
  work in a handler delays processing of subsequent frames (including pings).
- **Handler callbacks may call back into the client** (e.g. `Subscribe` or
  `Trigger` from inside a handler) without deadlocking — callbacks are invoked
  without holding the internal lock.

## Run the example

```bash
# Using a .env file (see .env.example)
cp .env.example .env   # then edit it
go run ./example -channel my-channel -event my-event

# Or pass values directly (flags override .env)
go run ./example -key APP_KEY -cluster mt1 -channel my-channel -event my-event

# Authorize a private channel and trigger a client event end-to-end.
# This subscribes to "private-<channel>" via the auth endpoint, then sends a
# "client-<event>" message on it.
go run ./example \
  -channel chat -event message \
  -auth https://your-app.test/broadcasting/auth \
  -token "$API_TOKEN"
```

> The private channel is only attempted when an authorizer is configured (via
> `-auth`/`-token` or `PUSHER_AUTH_ENDPOINT`); otherwise the example logs that it
> skipped it and continues with the public channel.


## Test

```bash
go test ./...
```

## License

MIT

