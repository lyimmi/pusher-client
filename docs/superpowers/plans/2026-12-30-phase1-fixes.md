# Phase 1: Bugs and Public Events Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix the known protocol bugs and emit the public `pusher:` channel events.

**Architecture:** Small changes to the existing subscribe path and `routeEvent`. A scripted fake server is added for this and later phases.

**Tech Stack:** Go 1.27.5, gorilla/websocket, standard `testing`.

**Spec:** `docs/superpowers/specs/2026-12-30-feature-completeness-design.md`

## Global Constraints

- Go 1.27.5; no new dependencies; no rewrite of the connection code.
- Follow Pusher protocol v7 at the wire.
- Callbacks always run through `enqueueCallback`.
- No credentials in the repository.
- Each commit ends with `Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>`.

## Review Focus

- Two goroutines call `Subscribe` for one private channel: one authorization, one frame.
- The connection drops while a subscription is unacknowledged: it is sent again.
- `Unsubscribe` while the authorizer is running: no subscribe frame follows.
- The server answers `pusher:subscription_error`: the channel can be subscribed again.
- `pusher:member_removed` for an unknown member: no public event.

---

### Task 1: TLS by default

**Files:** Modify `options.go`, `pusher.go` (`New`, `Connect`), `config.go`, `README.md`, `example/`, all `*_test.go` using `Secure`.

**Produces:** `Options.Insecure bool` replaces `Options.Secure`.

- [ ] **Step 1: Failing test** in `pusher_test.go`:

```go
func TestTLSByDefault(t *testing.T) {
	for _, o := range []Options{{}, {Cluster: "eu"}, {Host: "example.test"}, {Port: 6001}} {
		u, err := New("k", o).opts.wsURL("k")
		if err != nil || !strings.HasPrefix(u, "wss://") {
			t.Errorf("%+v: url=%q err=%v", o, u, err)
		}
	}
}
```

In `config_test.go`: `PUSHER_SECURE=false` gives `opts.Insecure == true`; unset gives `false`.

- [ ] **Step 2:** `go test ./...` — FAIL (`Insecure` undefined).
- [ ] **Step 3:** Replace the field, delete the guessing block in `New`, map `PUSHER_SECURE` to `Insecure = !v`. In tests replace `Secure: false` with `Insecure: true` and drop `Secure = true`. Update README.
- [ ] **Step 4:** `go test ./...` — PASS.
- [ ] **Step 5:** Commit `fix: use TLS unless Insecure is set`.

### Task 2: Encrypted channels

**Files:** Create `testserver_test.go`, `fixes_test.go`. Modify `pusher.go` (`routeEvent`, `authorize`).

**Produces** (test helpers, used by every later task):

```go
func newScriptServer(t *testing.T) *scriptServer // sends connection_established {"socket_id":"1.1","activity_timeout":120} per connection
func (s *scriptServer) host() string
func (s *scriptServer) next(t *testing.T) Event                             // next client frame, pings skipped; fails after 2s
func (s *scriptServer) idle(t *testing.T, d time.Duration)                  // fails if a non-ping frame arrives within d
func (s *scriptServer) send(t *testing.T, event, channel, data string)      // data is double-encoded
func (s *scriptServer) sendRaw(t *testing.T, ev Event)
func (s *scriptServer) closeWith(t *testing.T, code int)                    // close frame on the current connection
func connect(t *testing.T, s *scriptServer, o Options) *Client              // sets Host, Insecure; connects; closes on cleanup
func recv[T any](t *testing.T, ch <-chan T) T                               // fails after 2s
```

- [ ] **Step 1:** Write the helpers, then the failing tests:

```go
// EncryptedSystemEventNotDecrypted: subscribe "private-encrypted-cache-x" with a
// secret; bind "pusher:cache_miss"; server sends it with data `{}`.
// Assert: handler receives ev.String() == `{}` and OnError is never called.

// MasterKeyFallback: Auth = AuthorizerFunc returning ("k:sig","",nil),
// EncryptionMasterKey = 32 bytes of 'm'. SubscribeEncrypted("x") returns nil error.
// Server sends "e" encrypted with sha256("private-encrypted-x" + key).
// Assert: handler receives `{"a":1}`.
```

- [ ] **Step 2:** `go test -run 'SystemEventNotDecrypted|MasterKeyFallback' .` — FAIL.
- [ ] **Step 3:** In `routeEvent` decrypt only when the name has neither the `pusher:` nor the `pusher_internal:` prefix. In `Client.authorize`, for an `EncryptedChannel` with no secret and a 32-byte `opts.EncryptionMasterKey`, use `sha256(channelName || key)`.
- [ ] **Step 4:** `go test ./...` — PASS.
- [ ] **Step 5:** Commit `fix: handle encrypted system events and master key`.

### Task 3: Subscription state

**Files:** Modify `channel.go`, `pusher.go`, `event.go`. Test `fixes_test.go`.

**Produces:**
- `channelCore` gains `beginSubscribe() bool` (false when subscribed or pending) and `endSubscribe()` (clears pending); `setSubscribed` also clears pending.
- Constant `eventPublicSubscriptionError = "pusher:subscription_error"`.

- [ ] **Step 1: Failing tests**

```go
// NoDuplicateSubscribe: authorizer counts calls and sleeps 50ms; call
// Subscribe("private-a") from 2 goroutines, then once more after the server's
// subscription_succeeded. Assert: 1 authorization, 1 "pusher:subscribe", server idle 100ms.

// UnsubscribeDuringAuthorize: authorizer blocks on a channel; Unsubscribe while
// blocked, then release. Assert: no "pusher:subscribe" frame.

// PendingResubscribesAfterDrop: AutoReconnect, ReconnectInterval 10ms; subscribe,
// read the frame, do not acknowledge, closeWith(1011).
// Assert: a second "pusher:subscribe" arrives.

// ServerSubscriptionErrorAllowsRetry: after the first frame server sends
// "pusher:subscription_error" on the channel. Assert: OnError called; a second
// Subscribe sends a frame again.
```

- [ ] **Step 2:** `go test -run 'Duplicate|DuringAuthorize|PendingResubscribes|AllowsRetry' .` — FAIL.
- [ ] **Step 3:** `sendSubscribe` returns nil when `beginSubscribe` is false, calls `endSubscribe` on every error, and before sending checks that `c.channels[name]` is still this channel. Move the `setSubscribed(false)` reset from `resubscribeAll` to `handleDisconnect` and `disconnect` (all channels). `routeEvent` handles both subscription error names: `endSubscribe`, `setSubscribed(false)`, `reportError`.
- [ ] **Step 4:** `go test -race ./...` — PASS.
- [ ] **Step 5:** Commit `fix: avoid duplicate and stale subscriptions`.

### Task 4: Public channel events

**Files:** Modify `event.go`, `pusher.go` (`routeEvent`), `channel.go`, `presence.go`, `README.md`. Test `fixes_test.go`.

**Produces:**
- Constants `eventPublicSubscriptionSucceeded = "pusher:subscription_succeeded"`, `eventPublicMemberAdded = "pusher:member_added"`, `eventPublicMemberRemoved = "pusher:member_removed"`.
- `handleMemberAdded` / `handleMemberRemoved` return `bool` (member added / was known); `Members.remove` returns `bool`.

- [ ] **Step 1: Failing test** `PublicEvents`: on a presence channel, record names received by channel `"*"`, client `"*"`, channel `Bind("pusher_internal:subscription_succeeded")` and channel `Bind("pusher:member_added")`. Server sends succeeded (1 member), member_added, member_removed (that member), member_removed (unknown id).

```go
wantAll := []string{"pusher:subscription_succeeded", "pusher:member_added", "pusher:member_removed"}
// both "*" lists equal wantAll; the internal binding fired once;
// inside the member_added handler, ch.Members().Count() == 2
```

- [ ] **Step 2:** `go test -run PublicEvents .` — FAIL.
- [ ] **Step 3:** For an internal event with a public twin: deliver the original only to handlers bound to its exact name, then, after state is updated, deliver a copy with the public name to that name and `"*"`. Same rule for channel and global handlers. Keep `BindMemberRemoved` behaviour unchanged. Document the events in README.
- [ ] **Step 4:** `go test ./...` — PASS (update any existing assertion on `"*"` names).
- [ ] **Step 5:** Commit `feat: emit public pusher channel events`.

### Task 5: Authorization errors

**Files:** Modify `errors.go`, `auth.go`, `pusher.go`, `README.md`. Test `fixes_test.go`.

**Produces:**
- `type AuthHTTPError struct { Status int; Body string }`, `Error()` = `pusher: auth endpoint returned <status>: <body>`; returned by `EndpointAuthorizer`.
- `subscribe` returns the channel handle together with any `sendSubscribe` error.

- [ ] **Step 1: Failing test** `AuthFailureEmitsEvent`: `EndpointAuthorizer` against an `httptest` server answering 403 `no`; bind client `"pusher:subscription_error"`, then `Subscribe("private-a")`.

```go
// ch != nil; errors.As(err, &httpErr) && httpErr.Status == 403
// event.Channel == "private-a"; data == {"type":"AuthError","error":err.Error(),"status":403}
// An AuthorizerFunc error yields the same event without "status".
```

- [ ] **Step 2:** `go test -run AuthFailure .` — FAIL.
- [ ] **Step 3:** In `sendSubscribe`, on any failure of the authorization section, emit the event to the channel and global handlers.
- [ ] **Step 4:** `go test -race ./... && go vet ./...` — PASS.
- [ ] **Step 5:** Commit `feat: emit pusher:subscription_error`.
