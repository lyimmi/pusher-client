# Feature Completeness Design

## Intent

Make this client behave like the Pusher Channels client described in the
[client API overview](https://pusher.com/docs/channels/using_channels/client-api-overview/),
so that applications and servers written against Pusher work unchanged. Keep the
code simple, readable and easy to maintain.

References for wire behaviour: the
[protocol (v7)](https://pusher.com/docs/channels/library_auth_reference/pusher-websockets-protocol/),
[auth signatures](https://pusher.com/docs/channels/library_auth_reference/auth-signatures/),
and `pusher/pusher-js` where the docs are silent. Where they disagree, the
protocol docs win.

## Non-goals and anti-goals

- No browser-only features: JSONP, HTTP fallback transports, stats, network
  online/offline detection. No `switchCluster`.
- No `failed` state: it means "no usable transport", which cannot happen here.
- `AutoReconnect` stays opt-in.
- No client-side rate limiting of client events; the server enforces it.
- No new dependencies and no rewrite of the connection code.
- No credentials in the repository.

## Approaches

1. **One design, three phased plans (chosen).** Each phase is tested and usable
   alone; later phases build on settled behaviour.
2. One large plan. Less overhead, but nothing is usable until the end.
3. A design and plan per part. Most control, most overhead.

## Breaking changes (module is pre-1.0)

- `Options.Secure` becomes `Options.Insecure`, so the zero value uses TLS.
  `PUSHER_SECURE` keeps its meaning.
- `EndpointAuthorizer.Form` is replaced by `JSON`. The default request becomes
  `application/x-www-form-urlencoded`, which is what Pusher clients send.
  JSON requests stay a supported option: `JSON: true` sends
  `application/json` for both channel authorization and user authentication,
  including any configured params. Code relying on today's JSON default must
  set it.
- On channel and client `"*"` handlers, `pusher:` events replace their
  `pusher_internal:` twins. Binding a `pusher_internal:` name still works.
- `ChannelHandle` gains `Unbind` and `UnbindAll`.

## Phase 1: bugs and public events

- TLS is used unless `Insecure` is set; remove the guessing in `New`.
- System events (`pusher:`, `pusher_internal:`) on encrypted channels are never
  decrypted.
- `Subscribe` on a channel that is subscribed or awaiting acknowledgement does
  not send or authorize again. Disconnect and errors clear the pending mark.
- A channel unsubscribed while being authorized is not subscribed afterwards.
- `Options.EncryptionMasterKey` is used when the authorizer returns no shared
  secret: `SHA256(channelName || key)`, as the README already promises.
- Emit `pusher:subscription_succeeded`, `pusher:member_added` and
  `pusher:member_removed` to channel and client handlers, after member state is
  updated. Data is the server payload. `pusher:member_removed` fires only for a
  known member.
- On authorization failure, emit `pusher:subscription_error` with
  `{"type":"AuthError","error":"...","status":403}` (`status` only for HTTP
  failures). The channel stays registered and is retried on reconnect.
  `Subscribe` returns the handle together with the error, so it can be bound.

## Phase 2: channel and connection features

- `Event.UserID` (`user_id`), set on presence-channel client events.
- `pusher_internal:subscription_count` is emitted as
  `pusher:subscription_count`; `SubscriptionCount()` returns the latest value.
- `pusher:cache_miss` is delivered on public, private and encrypted cache
  channels (covered by a test and documented).
- `Unbind(event)` and `UnbindAll()` on channels and the client, including member
  handlers.
- `Client.Channels()` returns all registered channel handles.
- `EndpointAuthorizer` gains `Params`, `ParamsFunc` and `HeadersFunc`,
  evaluated on every request.
- Subscribing validates the name: at most 164 characters of
  `A-Za-z0-9_-=@,.;`.
- `Trigger` before the subscription succeeds logs a debug warning and still
  sends, as `pusher-js` does.
- `StateUnavailable`: entered when a connection has not been established within
  `Options.UnavailableTimeout` (default 10s); retries continue and the state
  stays until connected. Existing state values keep their numbers.
- Close codes: 4000-4099 no reconnect, 4100-4199 back off at least 1s,
  4200-4299 retry immediately once, then back off.

## Phase 3: users

- `Options.UserAuth` takes a `UserAuthenticator`:
  `AuthenticateUser(socketID) (auth, userData string, err error)`.
  `EndpointAuthorizer` (posting `socket_id` to its own endpoint) and
  `SecretAuthorizer` (with a user-data callback, signing
  `socket_id::user::user_data`) implement it.
- `Client.SignIn()` sends `pusher:signin`, now if connected, otherwise on
  connect, and again after every reconnect, before resubscribing.
- On `pusher:signin_success`, read the non-empty string `id` from `user_data`
  and subscribe to `#server-to-user-<id>` without authorization.
- `Client.User()` exposes the signed-in ID and data, plus binding for
  server-to-user events (system events excluded). Failures emit
  `pusher:signin_error` there, shaped like `pusher:subscription_error`.
- A presence subscription whose authorizer returns no `channel_data` uses the
  signed-in user's ID as "me". This relies on the server handling frames in
  order, so no client-side waiting is added.
- `Client.Watchlist()` binds `online` and `offline` from
  `pusher_internal:watchlist_events`
  (`{"events":[{"name":"online","user_ids":["1"]}]}`), passing the user IDs.

## Settled details

- `Channel.SubscriptionCount() (int, bool)`, also on `ChannelHandle`.
- `Event.UserID` is copied from the server frame only; nothing is inferred.
- The immediate 4200-4299 retry happens once per disconnect; if it fails,
  normal backoff applies.
- `Client.User()` and `Client.Watchlist()` return the same handle every time.
  - `User`: `ID() string` (empty when signed out), `Data() json.RawMessage`
    (decoded `user_data`), `Bind(string, EventHandler) func()`,
    `Unbind(string)`, `UnbindAll()`. Bindings survive reconnects.
  - `Watchlist`: `Bind(name string, func(WatchlistEvent)) func()`,
    `Unbind(string)`, `UnbindAll()`;
    `WatchlistEvent{Name string; UserIDs []string}`.
- The user auth request carries `socket_id` (plus configured params and
  headers); the response is `{"auth": "...", "user_data": "<JSON string>"}`,
  and `user_data` is forwarded verbatim.
- `SecretAuthorizer.User func() (any, error)` supplies the value that is JSON
  encoded as `user_data`. It must contain a string `id`.
- Without `channel_data`, the client sends none: it never adds data the
  authorizer did not sign.

## Testing

Unit tests against the existing fake server for every behaviour above, plus
`go test -race` and `go vet`. A manual check against a real Pusher app is run
where possible; user sign-in and watchlists need to be enabled on that app.
README and example are updated in the phase that changes them.

## Left to the builder

Internal structure and names not listed here.
