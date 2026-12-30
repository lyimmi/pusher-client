# Phase 3: Users Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add user sign-in, server-to-user events and watchlist events.

**Architecture:** A `UserAuthenticator` next to `Authorizer`, and two small handle types (`User`, `Watchlist`) in their own files, fed from `routeEvent`.

**Tech Stack:** Go 1.27.5, gorilla/websocket, standard `testing`.

**Spec:** `docs/superpowers/specs/2026-12-30-feature-completeness-design.md`

**Requires:** Phase 1 (test helpers) and Phase 2 (`EndpointAuthorizer.post`).

## Global Constraints

- Go 1.27.5; no new dependencies; no credentials in the repository.
- Signature: `<key>:HMAC-SHA256(secret, socket_id + "::user::" + user_data)`.
- `user_data` is forwarded verbatim; `id` must be a non-empty string.
- No `channel_data` is ever added by the client.
- Each commit ends with `Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>`.

## Review Focus

- `user_data` with a numeric or missing `id`: `pusher:signin_error`, not signed in.
- `SignIn` before `Connect`: sent once after connecting, before channel subscriptions.
- `SignIn` twice: one frame; after a failure, calling again retries.
- A watchlist payload with an unknown event name or empty list: ignored safely.
- Reconnect after sign-in: signed in again, user bindings still fire.

---

### Task 1: User authenticators

**Files:** Modify `auth.go`, `auth_test.go`.

**Produces:**
- `type UserAuthenticator interface { AuthenticateUser(socketID string) (auth, userData string, err error) }`
- `type UserAuthenticatorFunc func(socketID string) (string, string, error)`
- `(*EndpointAuthorizer).AuthenticateUser`, `(*SecretAuthorizer).AuthenticateUser`
- `SecretAuthorizer.User func() (any, error)`

- [ ] **Step 1: Failing tests**

```go
// SecretUser: User returns map{"id":"42"} -> userData == `{"id":"42"}` and
// auth == "appkey:"+expectedSig("s3cr3t", "1.2::user::"+userData).
// Errors: User nil; id 42 (number); id missing; User returns error.

// EndpointUser: request has socket_id and Params, no channel_name; response
// {"auth":"k:s","user_data":"{\"id\":\"42\"}"} is returned unchanged;
// missing auth or user_data is an error; 403 gives *AuthHTTPError.
```

- [ ] **Step 2:** `go test -run 'SecretUser|EndpointUser' .` — FAIL.
- [ ] **Step 3:** Implement on top of `post`.
- [ ] **Step 4:** `go test ./...` — PASS.
- [ ] **Step 5:** Commit `feat: add user authenticators`.

### Task 2: Sign-in and server-to-user events

**Files:** Create `user.go`, `user_test.go`. Modify `options.go`, `errors.go`, `event.go`, `pusher.go`, `channel.go`, `README.md`.

**Consumes:** `UserAuthenticator`.

**Produces:**
- `Options.UserAuth UserAuthenticator`, `ErrUserAuthRequired`
- `func (c *Client) SignIn() error`, `func (c *Client) User() *User`
- `User`: `ID() string`, `Data() json.RawMessage`, `Bind(string, EventHandler) func()`, `Unbind(string)`, `UnbindAll()`
- Events `pusher:signin`, `pusher:signin_success`, `pusher:signin_error`

- [ ] **Step 1: Failing tests**

```go
// SignIn: frame is "pusher:signin" with data {"auth":"k:s","user_data":`{"id":"42","n":1}`}.
// Server sends "pusher:signin_success" data {"user_data": same string}.
// Then client sends "pusher:subscribe" {"channel":"#server-to-user-42"} with no auth.
// User().ID()=="42", Data() equals the decoded string.
// Server sends "note" on that channel: User().Bind("note") and "*" fire once;
// subscription_succeeded does not reach them; Channels() is empty.
// After closeWith(1011) with AutoReconnect: "pusher:signin" again, bindings still fire.

// SignInBeforeConnect: first client frame is pusher:signin, then pusher:subscribe.
// SignInTwice: one frame.
// SignInFailure: authenticator error -> SignIn returns it, "pusher:signin_error"
// on User() with {"type":"AuthError",...}; a second SignIn calls it again.
// BadUserData: signin_success with id 42 -> signin_error, ID()=="".
// SignInNoAuth: ErrUserAuthRequired.
// PresenceMe: presence authorizer returns no channel_data; after signin_success,
// succeeded with ids ["42"] -> Members().Me() is "42"; frame has no channel_data.
```

- [ ] **Step 2:** `go test -run 'SignIn|BadUserData|PresenceMe' .` — FAIL.
- [ ] **Step 3:** Implement:
  - `dial` sends the sign-in (if requested) before `resubscribeAll`.
  - The server-to-user channel is kept on `User`, not in `c.channels`; its non-system events go to `User` and global handlers.
  - Disconnect clears ID, data and the pending mark; bindings stay.
  - `handleSubscriptionSucceeded` falls back to `User().ID()` when `myID` is empty.
- [ ] **Step 4:** `go test -race ./...` — PASS.
- [ ] **Step 5:** Commit `feat: add user sign-in and server-to-user events`.

### Task 3: Watchlist events

**Files:** Create `watchlist.go`, `watchlist_test.go`. Modify `event.go`, `pusher.go`, `README.md`.

**Produces:** `func (c *Client) Watchlist() *Watchlist`; `Bind(name string, func(WatchlistEvent)) func()`, `Unbind(string)`, `UnbindAll()`; `type WatchlistEvent struct { Name string; UserIDs []string }`.

- [ ] **Step 1: Failing test** `Watchlist`: server sends `pusher_internal:watchlist_events` with `{"events":[{"name":"online","user_ids":["1","2"]},{"name":"other","user_ids":[]},{"name":"offline","user_ids":["3"]}]}`. `online` gets `["1","2"]`, `offline` gets `["3"]`, client `"*"` gets nothing; unbinding stops delivery; malformed data calls `OnError`.
- [ ] **Step 2:** `go test -run Watchlist .` — FAIL.
- [ ] **Step 3:** Implement; dispatch through `enqueueCallback`.
- [ ] **Step 4:** `go test -race ./... && go vet ./...` — PASS.
- [ ] **Step 5:** Commit `feat: add watchlist events`.

### Task 4: Live check and documentation

**Files:** Modify `example/`, `README.md`.

- [ ] **Step 1:** Add an example showing `SignIn`, a server-to-user binding and watchlist bindings, configured from environment variables only; `go build ./...` passes.
- [ ] **Step 2:** Against a real Pusher app, with credentials from environment variables: subscribe public, private, presence; exchange a client event; sign in. Record what was verified; sign-in and watchlists need enabling in the app dashboard.
- [ ] **Step 3:** `git --no-pager grep` for the app key and secret finds nothing.
- [ ] **Step 4:** Commit `docs: add user features example`.
