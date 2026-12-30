# Generic Presence Channels Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make presence member metadata strongly typed with Go 1.27 generics while keeping ordinary channel use straightforward.

**Architecture:** Parameterize `Channel`, `Member`, and `Members` by the decoded presence metadata type. Keep the client's channel registry type-erased internally, expose a small non-generic `ChannelHandle` for common name-based operations, and provide generic `SubscribePresence` and `ChannelAs` methods for typed presence access. Preserve the existing serial callback queue and unbind-once behavior.

**Tech Stack:** Go 1.27.5, `encoding/json`, `sync`; no new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-30-generic-presence-design.md`

## Global Constraints

- Use Go 1.27 generic methods for presence subscription and typed channel lookup, while keeping ordinary channel lookup non-generic.
- Follow Pusher Channels Protocol v7 at the WebSocket boundary; generic decoding must not alter wire event names, payloads, authorization, or double-encoded `data`.
- Keep changes limited to presence typing, channel storage/access, focused tests, and directly related documentation/example updates.
- Preserve Go 1.27.5 in `go.mod`; do not change the module version merely to add generics.
- Focus tests on correctness; add a benchmark only if profiling identifies a performance concern.
- Keep `ChannelHandle` small and limited to public non-generic operations; do not expose internal dispatch methods.
- Existing worktree edits are out of scope; integrate with them and do not revert or overwrite them.

## Review Focus

- The outgoing `pusher:subscribe` frame must keep the protocol's `channel`, optional `auth`, and string `channel_data` fields: test in Task 1.
- The incoming subscription snapshot must remain the protocol's double-encoded `presence.count`/`ids`/`hash` shape: test in Task 1.
- Member-added and member-removed wire event names and payloads must remain unchanged; removal has only `user_id`: test in Task 1.
- Missing metadata must not invoke the decoder, while decoder failures must be reported without dropping the member: test in Task 1.
- A channel name cannot be reused with another `T`, and lookup/callback behavior must remain safe and ordered: test in Task 1.

---

### Task 1: Generic Presence Member and Channel API

**Files:**
- Modify: `presence.go`
- Modify: `channel.go`
- Modify: `pusher.go`
- Modify: `auth_test.go`
- Modify: `encryption_test.go`
- Modify: `lifecycle_safety_test.go`
- Test: `presence_test.go`

**Interfaces:**
- Produces:
  - `type MemberDecoder[T any] func(json.RawMessage) (T, error)`
  - `type Member[T any] struct { UserID string; UserInfo T }`
  - `type MemberHandler[T any] func(Member[T])`
  - `type Members[T any]` with the existing `Count`, `Get`, `Me`, `Slice`, and `Each` methods
  - `decodeNoMemberInfo(json.RawMessage) (struct{}, error)` for non-presence channels
  - `parsePresenceMembers[T any](json.RawMessage, MemberDecoder[T]) ([]Member[T], error)`
  - `parseMember[T any](json.RawMessage, MemberDecoder[T]) (Member[T], error)`
  - `type Channel[T any]` with typed `Members`, `BindMemberAdded`, and `BindMemberRemoved`
  - `type ChannelHandle interface { ChannelName() string; Bind(string, EventHandler) func(); IsSubscribed() bool }`
  - `func (c *Client) SubscribePresence[T any](name string, decode MemberDecoder[T]) (*Channel[T], error)`
  - `func (c *Client) Channel(name string) ChannelHandle`
  - `func (c *Client) ChannelAs[T any](name string) (*Channel[T], bool)`
  - Non-presence subscription methods returning `*Channel[struct{}]`

- [ ] **Step 1: Add failing typed parser, API, and lifecycle tests**

Add `TestParsePresenceMembersDecodesTypedInfo`, asserting member IDs and typed
metadata from the snapshot; `TestParseMemberWithoutUserInfoUsesZeroValue`,
asserting the decoder is not called; and
`TestParsePresenceMembersReturnsDecoderErrorAndMember`, asserting that a
decoder failure returns the member with zero-value metadata and a contextual
error. Add `TestParsePresenceMembersReturnsMalformedPayloadError`, asserting
malformed snapshot JSON returns an error. Update
`TestPresenceSubscribeForwardsChannelData` to use generic presence
subscription and assert the same protocol `pusher:subscribe` event, channel,
auth, and string `channel_data` payload. Update `TestPresenceMembersPopulated`
and `TestPresenceMemberAddedRemoved` to use the exact protocol v7 internal
event names and payload shapes, including the ID-only `member_removed` event.
Also add `TestPresenceBindsInternalEventsUnchanged`,
`TestPresenceMemberRemovedWithoutUserInfo`,
`TestPresenceDecoderErrorReported`,
`TestSubscribePresenceRejectsDifferentMemberType`,
`TestSubscribePresenceReusesSameTypeChannel`,
`TestChannelAsReturnsTypedHandle`, `TestGenericMemberCallbacksStayOrdered`,
and `TestGenericMemberCallbackUnbindsOnce`. Cover decoder error reporting with
member retention, type-mismatched resubscription, same-type reuse with the
original decoder, typed lookup for missing/mismatched channels, serial callback
delivery, and idempotent unbinding.

- [ ] **Step 2: Run the focused tests and confirm the API migration fails**

Run: `go test . -run 'Test(ParsePresenceMembers|ParseMember|Presence|SubscribePresence|ChannelAs|GenericMember)' -count=1`

Expected: FAIL to compile because generic member types and channel APIs do not
exist yet.

- [ ] **Step 3: Implement generic member data and channel storage**

Parameterize `Member`, `Members`, and `Channel` by `T`; preserve member
ordering and thread-safe lookup. Decode metadata when present, return
zero-value `T` without calling the decoder when `user_info` is absent, and
return contextual decoder errors while retaining parsed members. Malformed
snapshot JSON must return an error. Store mixed channel instantiations behind
an internal type-erased interface.

- [ ] **Step 4: Implement the public generic subscription and lookup methods**

Implement `Client.SubscribePresence[T]`, with `T` inferred from its decoder;
`Client.Channel(name)` returning `ChannelHandle`; and
`Client.ChannelAs[T](name)`. Return an error when a channel name is already
registered with another member type. Keep ordinary, private, and encrypted
subscription methods returning `*Channel[struct{}]`. Update direct test
construction in `encryption_test.go` and `lifecycle_safety_test.go` to pass the
`struct{}` decoder, preserving their existing assertions. Repeated
subscriptions with the same type reuse the channel and retain the first
decoder.

- [ ] **Step 5: Preserve callback and error behavior**

Use the existing binding-token plus `sync.Once` unbind pattern for generic
member handlers. Dispatch member callbacks through `enqueueCallback` so they
remain serial with event callbacks. Report payload/decoder failures through
`Client.OnError`; keep members whose metadata failed to decode with zero-value
`UserInfo`. Do not call the decoder for the protocol-defined ID-only
`pusher_internal:member_removed` payload, and keep `Bind` dispatching the
existing internal event names.

- [ ] **Step 6: Run the focused tests**

Run: `go test . -run 'Test(ParsePresenceMembers|ParseMember|Presence|SubscribePresence|ChannelAs|GenericMember)' -count=1`

Expected: PASS.

- [ ] **Step 7: Commit this task**

Commit only after the existing staged and unstaged edits have been isolated.
Do not commit while unrelated changes are staged; inspect the staged diff first.

```bash
git diff --cached --check
git diff --cached
git commit -m "add generic presence channel API"
```

### Task 2: Migrate Examples and Documentation

**Files:**
- Modify: `README.md`
- Modify: `example/client/main.go`

**Interfaces:**
- Consumes: `Client.SubscribePresence[T]`, `Channel[T]`, and `ChannelHandle`
  from Task 1.
- Produces: Documented typed presence subscription and a compiling example that
  uses the generic API.

- [ ] **Step 1: Update the README example**

Show a `UserInfo` struct and decoder, inferred use of
`client.SubscribePresence("room.1", decodeUserInfo)`, and typed
`Member[UserInfo]` callbacks. Document `ChannelAs[T]`, mismatched-type errors,
and decoder-error reporting.

- [ ] **Step 2: Migrate the client example**

Use a `json.RawMessage` decoder for the presence subscription that currently
only demonstrates channel events. Change `waitSubscribed` to accept
`pusher.ChannelHandle`, preserving its use with public, private, and encrypted
channels. Keep protocol v7 event names and payloads unchanged; the decoder is
local-only.

- [ ] **Step 3: Verify formatting and the full test suite**

Run: `gofmt -w channel.go presence.go pusher.go presence_test.go auth_test.go encryption_test.go lifecycle_safety_test.go example/client/main.go`

Run: `go test ./...`

Expected: all packages pass, including the updated example package.

- [ ] **Step 4: Commit this task**

Commit only the documentation and example changes for this task after checking
that no unrelated staged changes are included.

```bash
git diff --cached --check
git diff --cached
git commit -m "document generic presence channels"
```
