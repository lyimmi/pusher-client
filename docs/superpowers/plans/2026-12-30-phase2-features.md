# Phase 2: Channel and Connection Features Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add the missing channel, authorization and connection features.

**Architecture:** Additive fields and methods on the existing types; reconnect policy moves into one pure function.

**Tech Stack:** Go 1.27.5, gorilla/websocket, standard `testing`.

**Spec:** `docs/superpowers/specs/2026-12-30-feature-completeness-design.md`

**Requires:** Phase 1 (test helpers in `testserver_test.go`, public event delivery, `AuthHTTPError`).

## Global Constraints

- Go 1.27.5; no new dependencies; no client-side rate limiting.
- `AutoReconnect` stays opt-in; existing `ConnectionState` values keep their numbers.
- Channel names: at most 164 characters of `A-Za-z0-9_-=@,.;`.
- `EndpointAuthorizer` sends form data by default; `JSON: true` sends JSON.
- Each commit ends with `Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>`.

## Review Focus

- `Bind` after `UnbindAll`, and calling an old unbind func afterwards: works, no panic.
- `Params` containing `socket_id` or `channel_name`: the real values win.
- A fatal close code during a reconnect attempt: retries stop.
- `Disconnect` while unavailable: state becomes `disconnected` and stays.
- A numeric or malformed `subscription_count`: reported, previous value kept.

---

### Task 1: Event user ID, subscription count, cache miss

**Files:** Modify `event.go`, `channel.go`, `pusher.go`, `README.md`. Create `features_test.go`.

**Produces:** `Event.UserID string` (`json:"user_id,omitempty"`); `SubscriptionCount() (int, bool)` on `Channel[T]`, `ChannelHandle`; event `pusher:subscription_count`.

- [ ] **Step 1: Failing tests**

```go
// ClientEventUserID: sendRaw(Event{Event:"client-x", Channel:"presence-a",
// UserID:"7", Data: mustJSONString(`{}`)}). Assert ev.UserID == "7".

// SubscriptionCount: before: (0,false). Server sends
// "pusher_internal:subscription_count" `{"subscription_count":3}`.
// Assert public event received and SubscriptionCount() == (3,true).
// Then `{"subscription_count":"x"}`: OnError called, still (3,true).

// CacheMiss: Subscribe("cache-a"), server sends "pusher:cache_miss"; handler fires.
```

- [ ] **Step 2:** `go test -run 'UserID|SubscriptionCount|CacheMiss' .` — FAIL (CacheMiss may already pass).
- [ ] **Step 3:** Implement, using the Phase 1 public-twin delivery for the count event.
- [ ] **Step 4:** `go test ./...` — PASS.
- [ ] **Step 5:** Commit `feat: add user_id and subscription count`.

### Task 2: Unbinding and channel list

**Files:** Modify `channel.go`, `pusher.go`, `README.md`. Test `features_test.go`.

**Produces:** `Unbind(event string)` and `UnbindAll()` on `Channel[T]`, `ChannelHandle`, `Client`; `func (c *Client) Channels() []ChannelHandle`.

- [ ] **Step 1: Failing test** `Unbind`: bind "a", "b", `"*"`, a member-added handler; `Unbind("a")` leaves "b" and `"*"`; `UnbindAll()` silences all four; an old unbind func is safe; a new `Bind` still fires. Repeat "a"/"b" on the client. `Channels()` lists both subscribed names and drops one after `Unsubscribe`.
- [ ] **Step 2:** `go test -run Unbind .` — FAIL.
- [ ] **Step 3:** Implement; `UnbindAll` must leave the handler maps non-nil.
- [ ] **Step 4:** `go test ./...` — PASS.
- [ ] **Step 5:** Commit `feat: add Unbind, UnbindAll and Channels`.

### Task 3: Auth requests

**Files:** Modify `auth.go`, `auth_test.go`, `README.md`.

**Produces:** `EndpointAuthorizer{ ..., JSON bool; Params map[string]string; ParamsFunc func() map[string]string; HeadersFunc func() map[string]string }`; `Form` removed; unexported `post(fields map[string]string) ([]byte, error)` that adds params and headers, encodes, and returns the body or `*AuthHTTPError` (reused by Phase 3).

- [ ] **Step 1: Failing test** `EndpointRequest`, table over `JSON` false/true:

```go
// Content-Type: "application/x-www-form-urlencoded" / "application/json"
// body has socket_id, channel_name, a (from Params), b (from ParamsFunc)
// Params{"socket_id":"evil"} does not override the real socket_id
// header from HeadersFunc overrides the same key in Headers
// ParamsFunc is called again for the second request
```

- [ ] **Step 2:** `go test -run EndpointRequest .` — FAIL.
- [ ] **Step 3:** Implement. README: form is the default; show `JSON: true`.
- [ ] **Step 4:** `go test ./...` — PASS (existing JSON-expecting tests set `JSON: true`).
- [ ] **Step 5:** Commit `feat: form auth by default, add params and headers`.

### Task 4: Channel names and early client events

**Files:** Modify `errors.go`, `pusher.go`, `README.md`. Test `features_test.go`.

**Produces:** `ErrInvalidChannelName`.

- [ ] **Step 1: Failing test** `ChannelName`: `""`, `"a b"`, `"#x"`, 165 × `"a"` return `ErrInvalidChannelName` and register nothing; 164 × `"a"` and `"a_-=@,.;9"` succeed. `TriggerBeforeSubscribed`: with `Debug` and a buffer logger, `Trigger("private-a","client-x",nil)` returns nil and the log contains `before subscription succeeded`.
- [ ] **Step 2:** `go test -run 'ChannelName|TriggerBefore' .` — FAIL.
- [ ] **Step 3:** Validate in `subscribe`; add the debug message in `Trigger`.
- [ ] **Step 4:** `go test ./...` — PASS.
- [ ] **Step 5:** Commit `feat: validate channel names`.

### Task 5: Close codes and unavailable state

**Files:** Modify `pusher.go` (declares `ConnectionState`), `options.go`, `README.md`. Test `features_test.go`, `testserver_test.go`.

**Produces:** `StateUnavailable` (appended last, `"unavailable"`); `Options.UnavailableTimeout` (default `10 * time.Second`); `func reconnectDelay(code, attempt int, backoff time.Duration) time.Duration`.

- [ ] **Step 1: Failing tests**

```go
// ReconnectDelay: (4200,1,3s)==0; (4200,2,3s)>0; (4100,1,10ms)>=time.Second;
// (0,1,10ms) in [5ms,15ms).

// FatalDuringReconnect: AutoReconnect, interval 10ms. First connection dropped
// with 1011, second answered with close 4001. Assert exactly 2 connections after 300ms.

// Unavailable: UnavailableTimeout 50ms, interval 20ms; drop, then refuse
// upgrades. States reach "unavailable" and no "connecting"/"disconnected"
// follows until the server accepts again -> "connected". Separately:
// Disconnect() while unavailable ends in "disconnected".
```

(Add an `accept(n int)` / `reject(bool)` control to `scriptServer` for these.)

- [ ] **Step 2:** `go test -run 'ReconnectDelay|FatalDuringReconnect|Unavailable' .` — FAIL.
- [ ] **Step 3:** Implement:
  - `handleDisconnect` passes the close code to `reconnect`.
  - `readLoop` reports a `*ServerCloseError` (or the pre-established `*PusherError`) to `dial`; `reconnect` returns on a 4000-4099 code.
  - A timer armed in `Connect` and `reconnect` moves `connecting`/`disconnected` to `unavailable`. While reconnecting, `setState` ignores `connecting`/`disconnected` from `unavailable`. When retries end without success, or the user disconnects, set `disconnected`.
  - `Connect` returns `ErrAlreadyConnected` while unavailable.
- [ ] **Step 4:** `go test -race -count=3 ./... && go vet ./...` — PASS.
- [ ] **Step 5:** Commit `feat: follow close code policy, add unavailable state`.
