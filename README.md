A Go client for the [Pusher Channels](https://pusher.com/channels) protocol (protocol version 7). It speaks the Pusher WebSocket protocol directly and supports public, private, encrypted and presence channels, event binding, ping/pong keepalive and optional automatic reconnection.

This is a client library (subscriber). For server-side publishing use Pusher's official server SDK.

This project is in the very early stages, so it shouldn't be used in production for now.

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

	pusher "github.com/lyimmi/pusher-client"
)

func main() {
	client := pusher.New("your-app-key", pusher.Options{ 
		Cluster:       "mt1",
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
- **Encrypted channels** — `client.SubscribeEncrypted("room")` end-to-end
  encrypted (`private-encrypted-`) payloads are decrypted transparently
- **Presence members** — `Channel.Members()` plus `BindMemberAdded` / `BindMemberRemoved`
- **Event binding** — `channel.Bind(event, handler)` use `"*"` to catch every event
- **Global binding** — `client.Bind(event, handler)` across all channels
- **Client events** — `client.Trigger("private-x", "client-typing", payload)` (see note below)
- **Lifecycle hooks** — `OnStateChange` and `OnError`
- **Ordered callback dispatch** — callbacks run serially off the WebSocket reader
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
It also returns `ErrSendQueueFull` if the outbound queue cannot accept the
event immediately.
Pusher may reject client events sent before the subscription succeeded; with
`Debug` enabled the client logs when that happens.

Channel names are limited to 164 characters of `A-Za-z0-9_-=@,.;`; subscribing
to anything else returns `ErrInvalidChannelName`.

```go
// bad: public channel + no "client-" prefix
client.Trigger("my-channel", "my-event", payload) // -> ErrClientEventChannel

// good
client.Subscribe("private-chat")
client.Trigger("private-chat", "client-typing", map[string]any{"user": "ada"})
```

### Callback and shutdown lifecycle

Event, error, and state callbacks run serially on a dedicated worker and in
dispatch order. The callback queue is bounded; if callbacks fall behind, the
reader applies backpressure instead of silently dropping events.

Call `Close` from ordinary application code to shut down and wait for workers.
Callbacks should call `Shutdown` instead; it requests shutdown without waiting
on the callback currently running. `Done` closes when connection and callback
workers have stopped.

### Connection states and close codes

States are `initialized`, `connecting`, `connected`, `disconnected`,
`unavailable` (no connection for `UnavailableTimeout`; retries continue with
`AutoReconnect`) and `closed`.

With `AutoReconnect`, Pusher close codes decide what happens: `4000`–`4099`
never reconnect, `4100`–`4199` wait at least a second, `4200`–`4299` reconnect
immediately, anything else uses exponential backoff.

## User authentication

Set `Options.UserAuth` and call `SignIn` to identify the connection as a user
and receive events sent to that user. It can be called before `Connect`, and the
client signs in again after every reconnect.

```go
client := pusher.New(key, pusher.Options{
	// The endpoint receives socket_id and returns
	// {"auth": "...", "user_data": "{\"id\":\"42\"}"}.
	UserAuth: &pusher.EndpointAuthorizer{Endpoint: "https://your-app.test/pusher/user-auth"},
})
client.User().Bind("new-message", func(ev pusher.Event) { /* ... */ })
client.User().Bind("pusher:signin_error", func(ev pusher.Event) { /* ... */ })
err := client.SignIn()
```

`SecretAuthorizer` with a `User` callback works too (development only). The
user data needs a non-empty string `id`, and user authentication must be enabled
for the app. After `pusher:signin_success` (bind it on the client),
`client.User().ID()` and `Data()` are set.

### Watchlist events

Add a `watchlist` of user IDs to the user data to learn when those users come
online or go offline (watchlist events must be enabled for the app):

```go
client.Watchlist().Bind("online", func(ev pusher.WatchlistEvent) { /* ev.UserIDs */ })
client.Watchlist().Bind("offline", func(ev pusher.WatchlistEvent) { /* ev.UserIDs */ })
```

## Configuration from `.env`

Configure the client from a `.env` file (or the process environment) instead of
hard-coding values. Copy `.env.example` to `.env` and fill in your values:

```bash
cp .env.example .env
```

```dotenv
PUSHER_your-app-key=your-app-key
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

| Variable                        | Maps to                       | Notes                              |
|---------------------------------|-------------------------------|------------------------------------|
| `PUSHER_your-app-key`                | app key                       | **required**                       |
| `PUSHER_CLUSTER`                | `Cluster`                     |                                    |
| `PUSHER_HOST`                   | `Host`                        | overrides cluster                  |
| `PUSHER_SECURE`                 | `Insecure` (inverted)         | bool, defaults to `true`           |
| `PUSHER_PORT`                   | `Port`                        | int                                |
| `PUSHER_DIAL_TIMEOUT`           | `DialTimeout`                 | duration (e.g. `5s`)               |
| `PUSHER_ACTIVITY_TIMEOUT`       | `ActivityTimeout`             | duration (e.g. `55s`)              |
| `PUSHER_PONG_TIMEOUT`           | `PongTimeout`                 | duration                           |
| `PUSHER_AUTO_RECONNECT`         | `AutoReconnect`               | bool                               |
| `PUSHER_MAX_RECONNECT_ATTEMPTS` | `MaxReconnectAttempts`        | int (`0` = unlimited)              |
| `PUSHER_RECONNECT_INTERVAL`     | `ReconnectInterval`           | duration                           |
| `PUSHER_AUTH_ENDPOINT`          | `Auth` (`EndpointAuthorizer`) | sets up HTTP authorizer            |
| `PUSHER_SECRET`                 | `Auth` (`SecretAuthorizer`)   | local signing (dev/test)           |
| `PUSHER_ENCRYPTION_MASTER_KEY`  | `EncryptionMasterKey`         | base64 (32 bytes)                  |
| `PUSHER_CLIENT_NAME`            | `ClientName`                  |                                    |
| `PUSHER_CLIENT_VERSION`         | `ClientVersion`               |                                    |
| `PUSHER_DEBUG`                  | `Debug`                       | bool, verbose `slog` debug logging |


## Private / presence channels

Private and presence channels require an auth signature obtained from your
application server. Implement `Authorizer` or use the built-in HTTP authorizer:

```go
client := pusher.New("your-app-key", pusher.Options{ 
	Cluster: "mt1",
	Auth: &pusher.EndpointAuthorizer{
		Endpoint: "https://your-app.example.com/pusher/auth",
		Headers:  map[string]string{"Authorization": "Bearer " + token},
	},
})

ch, _ := client.Subscribe("private-orders")
ch.Bind("order.created", func(ev pusher.Event) { /* ... */ })
```

When authorization fails, `Subscribe` returns the channel together with the
error, and `pusher:subscription_error` is emitted with
`{"type":"AuthError","error":"...","status":403}` (`status` only for HTTP
failures; the error is then a `*pusher.AuthHTTPError`). The channel stays
registered and is retried on reconnect. Bind on the client to catch the first
failure; channel handlers can only be bound after `Subscribe` returns.

There are also prefix-adding helpers:

```go
ch, _ := client.SubscribePrivate("orders")  // -> "private-orders"
pc, _ := client.SubscribePresence("room.1") // -> "presence-room.1"
```

### Presence channels & members

Presence channels track who is in the channel. Choose a type for `user_info`
and provide a decoder when subscribing:

```go
type UserInfo struct {
	Name string `json:"name"`
}

func decodeUserInfo(raw json.RawMessage) (UserInfo, error) {
	var info UserInfo
	err := json.Unmarshal(raw, &info)
	return info, err
}

pc, err := client.SubscribePresence("room.1", decodeUserInfo)
if err != nil {
	log.Fatal(err)
}

pc.Bind("pusher:subscription_succeeded", func(pusher.Event) {
	members := pc.Members()
	fmt.Println("online:", members.Count())
	if me, ok := members.Me(); ok {
		fmt.Println("me:", me.UserID)
	}
	members.Each(func(m pusher.Member[UserInfo]) {
		fmt.Printf("- %s (%s)\n", m.UserID, m.UserInfo.Name)
	})
})

pc.BindMemberAdded(func(m pusher.Member[UserInfo]) {
	fmt.Println("joined:", m.UserID, m.UserInfo.Name)
})
pc.BindMemberRemoved(func(m pusher.Member[UserInfo]) {
	fmt.Println("left:", m.UserID)
})
```

`Members[UserInfo]` is thread-safe (`Count`, `Get`, `Me`, `Each`, `Slice`).

If subscription counting is enabled for the app, channels receive
`pusher:subscription_count` and `SubscriptionCount()` returns the latest value.
On presence channels, `Event.UserID` names the sender of a client event. Cache
channels (`cache-`, `private-cache-`, `private-encrypted-cache-`) receive
`pusher:cache_miss` when nothing is cached.

Remove handlers with the function returned by `Bind`, or with `Unbind(event)`
and `UnbindAll()` on a channel or the client. `client.Channels()` lists the
registered channels.

Channel and client handlers also receive `pusher:subscription_succeeded`,
`pusher:member_added` and `pusher:member_removed`, after the member set is
updated; `"*"` handlers see these names rather than the `pusher_internal:` ones.
`ChannelAs[T]` retrieves an existing channel with its expected member type:

```go
if typed, ok := client.ChannelAs[UserInfo]("presence-room.1"); ok {
	fmt.Println("members:", typed.Members().Count())
}
```

Subscribing to the same channel with a different member type returns an error.
If decoding `user_info` fails, the error is reported through `client.OnError`
and the member remains present with zero-value `UserInfo`. Missing `user_info`
does not invoke the decoder. "Me" is resolved from the `user_id` in the
`channel_data` your authorizer returns.

### Faking an authorizer (tests & local dev)

You don't need a real auth server to develop or test. There are two built-in
shortcuts.

**1. `AuthorizerFunc` — a stub returning canned values** (great for unit tests):

```go
auth := pusher.AuthorizerFunc(func(socketID, channel string) (string, string, error) {
	return "your-app-key:fakesignature", "", nil // private channel
})

client := pusher.New("your-app-key", pusher.Options{Auth: auth})
```

For a presence channel, return a `channel_data` JSON string too:

```go
auth := pusher.AuthorizerFunc(func(socketID, channel string) (string, string, error) {
	return "your-app-key:fakesig", `{"user_id":"42","user_info":{"name":"Ada"}}`, nil
})
```

> A made-up signature is fine when you talk to a fake/mock server. A *real*
> Pusher/Soketi server validates the signature, so use the next option there.

**2. `SecretAuthorizer` — sign locally with the app secret** (valid against a
real Soketi/Pusher server, no HTTP endpoint required):

```go
client := pusher.New("your-app-key", pusher.Options{ 
	Host: "127.0.0.1", Port: 6001, Insecure: true,
	Auth: &pusher.SecretAuthorizer{
		Key:    "your-app-key",
		Secret: "APP_SECRET", // your Soketi/Pusher app secret
	},
})

// Presence members: supply user_id / user_info.
presenceAuth := &pusher.SecretAuthorizer{
	Key:    "your-app-key",
	Secret: "APP_SECRET",
	Presence: func(channel string) (pusher.PresenceMemberData, error) {
		return pusher.PresenceMemberData{
			UserID:   "42",
			UserInfo: map[string]string{"name": "John Doe"},
		}, nil
	},
}
```

It computes `HMAC-SHA256(secret, "socketID:channel[:channel_data]")` and returns
`key:signature` — exactly the Pusher algorithm.

## Encrypted channels (end-to-end encryption)

Channels prefixed with `private-encrypted-` carry **end-to-end encrypted**
payloads. Each channel has a 32-byte shared secret the client decrypts incoming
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

The shared secret can be supplied two ways the client tries them in order:

- **Auth endpoint (`EndpointAuthorizer`)** returns the `shared_secret` (base64)
  field for encrypted channels — the standard Pusher/Laravel flow. Nothing extra
  is needed an endpoint-provided secret always takes precedence.
- **Project-wide master key (`Options.EncryptionMasterKey`)** — when no secret
  is supplied by the authorizer, the client derives it locally as
  `SHA256(channelName || masterKey)` (the Pusher server algorithm). Set the app's
  32-byte master key once on `Options` and it applies to every encrypted channel:

  ```go
  client := pusher.New("your-app-key", pusher.Options{ 
	Host: "127.0.0.1", Port: 6001, Insecure: true,
	Auth:                &pusher.SecretAuthorizer{Key: "your-app-key", Secret: "APP_SECRET"},
	EncryptionMasterKey: masterKey, // 32 raw bytes, app-wide
  })
  ```

  You can also load it from the environment via `PUSHER_ENCRYPTION_MASTER_KEY`
  (base64, optionally `base64:`-prefixed) — see the config section.

For anything bespoke (KMS, per-user rotated keys, a custom secret-distribution
scheme), implement the `EncryptedAuthorizer` interface and return whatever secret
your backend dictates the decryption pipeline doesn't care where it came from.

If a payload fails to decrypt (e.g. the server rotated the key), the client
automatically re-authorizes once to fetch a fresh secret and retries, if it
still fails the event is dropped and the error is delivered to `OnError`.

> **Note:** per the Pusher protocol, **client events are not supported** on
> encrypted channels — `Trigger` returns `ErrClientEventEncrypted` for a
> `private-encrypted-` channel.

## Self-hosted servers (Soketi) & Laravel auth

The client speaks Pusher protocol v7, so it works with
[Soketi](https://soketi.app) and other Pusher-compatible servers — point it at
your host/port and authenticate against a Laravel `/broadcasting/auth` endpoint.

```go
client := pusher.New("your-app-key", pusher.Options{ 
	Host:          "127.0.0.1", // your Soketi host
	Port:          6001,         // Soketi default
	Insecure:      true,         // ws:// in local dev; leave unset for wss://
	AutoReconnect: true,
	Auth: &pusher.EndpointAuthorizer{
		// Laravel's broadcasting auth route.
		Endpoint: "https://your-app.test/broadcasting/auth",
		// Token auth (Sanctum/Passport). For session auth send the
		// X-CSRF-TOKEN header and a cookie via a custom *http.Client.
		Headers: map[string]string{"Authorization": "Bearer " + apiToken},
		// Optional: send application/json instead of
		// application/x-www-form-urlencoded.
		// JSON: true,
		// Optional: extra body params; the Func variants run on every request.
		// Params:      map[string]string{"guard": "api"},
		// ParamsFunc:  func() map[string]string { return nil },
		// HeadersFunc: func() map[string]string {
		// 	return map[string]string{"Authorization": "Bearer " + freshToken()}
		// },
	},
})

ch, _ := client.Subscribe("presence-room.1")
ch.Bind("App\\Events\\MessageSent", func(ev pusher.Event) { /* ... */ })
```

Equivalent `.env`:

```dotenv
PUSHER_your-app-key=app-key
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
- **Content type** — auth requests are form-encoded by default, like the
  official Pusher clients; set `JSON: true` to send JSON. Laravel accepts both.

## Options

| Field                  | Default              | Description                                   |
| ---------------------- | -------------------- | --------------------------------------------- |
| `Cluster`              | `mt1`                | Pusher cluster (ignored when `Host` is set)   |
| `Host`                 | derived from cluster | Override the WebSocket host                   |
| `Insecure`             | `false`              | Use `ws` instead of `wss`                     |
| `Port`                 | 443 / 80             | Override the port                             |
| `ActivityTimeout`      | `55s`                | Inactivity period before sending a ping       |
| `PongTimeout`          | `30s`                | Grace period for a pong before reconnecting   |
| `WriteTimeout`         | `10s`                | Max time a single frame write may block       |
| `AutoReconnect`        | `false`              | Reconnect automatically on connection loss    |
| `MaxReconnectAttempts` | `0` (unlimited)      | Cap reconnect attempts                        |
| `ReconnectInterval`    | `3s`                 | Base backoff between reconnect attempts        |
| `MaxReconnectInterval` | `30s`                | Cap on the exponential backoff delay          |
| `UnavailableTimeout`   | `10s`                | Time without a connection before `unavailable` |
| `Auth`                 | `nil`                | Authorizer for private/presence channels      |
| `TLSConfig`            | `nil`                | Custom `*tls.Config` for secure connections   |
| `TLSSkipVerify`        | `false`              | Skip TLS cert verification (dev only)         |
| `Debug`                | `false`              | Verbose `slog` debug logging                  |
| `Logger`               | `slog.Default()`     | `*slog.Logger` used when `Debug` is true      |


## Run the example

```bash
# Using a .env file (see .env.example)
cp .env.example .env   # then edit it
go run ./example -channel my-channel -event my-event

# Or pass values directly (flags override .env)
go run ./example -key your-app-key -cluster mt1 -channel my-channel -event my-event

# Authorize a private channel and trigger a client event end-to-end.
# This subscribes to "private-<channel>" via the auth endpoint, then sends a
# "client-<event>" message on it.
go run ./example \
  -channel chat -event message \
  -auth https://your-app.test/broadcasting/auth \
  -token "$API_TOKEN"
```

## License

MIT
