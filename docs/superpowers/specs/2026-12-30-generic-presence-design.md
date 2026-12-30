# Generic Presence Channel Design

## Intent

Expose presence-channel `user_info` as a caller-chosen Go type so applications
can work with typed member metadata instead of decoding raw JSON repeatedly.
Favor a small, consistent API over preserving the old presence API. The current
worktree already targets Go 1.27.5; keep that target and follow the project's
existing callback and concurrency conventions.

## Goals

- Decode member metadata once as snapshots and member events arrive.
- Keep existing member lookup, iteration, join, and leave behavior.
- Report malformed presence payloads through `Client.OnError` without silently
  dropping members.
- Keep callbacks on the serial callback worker and preserve the existing
  unbind-once behavior.
- Keep common channel operations usable when a channel is retrieved by name.

## Non-goals

- Preserve source compatibility for the old non-generic presence API.
- Change Pusher protocol behavior, authorization, or encryption.
- Add public client-only event aliases or change the existing `Bind` event names.
- Reorganize unrelated examples or configuration documentation.
- Add performance benchmarks absent a measured bottleneck; generic member access
  should not add reflection or per-access type erasure.

## Protocol compatibility

Follow Pusher Channels Protocol v7 exactly at the WebSocket boundary. The
generic API only decodes `user_info` locally; it must not change outgoing
`pusher:subscribe` data, authorization, wire event names, payload fields, or
double-encoded `data`.

- `pusher_internal:subscription_succeeded` carries a JSON-encoded string with
  `presence.count`, `presence.ids`, and `presence.hash`.
- `pusher_internal:member_added` carries a JSON-encoded string with string
  `user_id` and object `user_info`.
- `pusher_internal:member_removed` carries a JSON-encoded string with string
  `user_id` only. Do not call the metadata decoder for this event.
- Pusher servers define member-level join/leave behavior; the client must not
  add connection counting or synthesize membership events.
- Keep existing `Bind` behavior for internal event names. This scope does not
  add the separate client-only public event aliases described by the API docs.

Sources: [Pusher Channels Protocol v7](https://pusher.com/docs/channels/library_auth_reference/pusher-websockets-protocol/),
[presence channels](https://pusher.com/docs/channels/using_channels/presence-channels/),
and [client API overview](https://pusher.com/docs/channels/using_channels/client-api-overview/).

## Approaches

1. **Generic `Channel[T]` with a type-erased client registry (chosen).** Keep a
   single channel/event path and parameterize channel member state. The client
   stores different instantiations behind an internal interface and exposes a
   usable common handle plus a typed lookup. Existing presence callers migrate
   to the generic API. This is the simplest coherent typed design.
2. **A separate typed presence wrapper around non-generic `Channel`.** This
   leaves ordinary channels unchanged but requires a second presence state and
   adapters between the channel event path and typed handlers. That extra
   indirection is harder to maintain.

## Design

Use generic `Channel[T]`, `Member[T]`, and `Members[T]`. Go 1.27.5 supports
generic methods on a non-generic receiver, so expose
`Client.SubscribePresence[T]` with a `MemberDecoder[T]`; infer `T` from the
decoder argument. Other subscription methods use `struct{}` for `T`.

Keep ordinary `Client.Channel(name)` lookup non-generic and return a small
exported `ChannelHandle` for common operations such as `Bind` and
`IsSubscribed`. Add generic `Client.ChannelAs[T](name)` for callers that need a
typed channel and presence members. Keep type erasure in the client's internal
channel registry, not in the public presence API. `ChannelHandle` exposes
`ChannelName() string`, `Bind(string, EventHandler) func()`, and
`IsSubscribed() bool`; `Client.Channel` returns nil when no handle exists.
`ChannelAs[T]` returns `(*Channel[T], bool)`, where false means absent or
subscribed with a different member type. A channel name cannot be subscribed
under two different member types; a second subscription with a mismatched type
returns an error. A repeat subscription with the same member type reuses the
existing channel and its original decoder.

Preserve the existing presence snapshot and member-added/removed behavior.
Decode member metadata at ingestion; on decoder errors, report through
`OnError` and keep the member tracked with zero-value metadata. Dispatch member
and event handlers through `enqueueCallback`, retaining serial ordering and the
existing binding-token/`sync.Once` unbind pattern. Do not add a separate
full-list callback as part of genericizing presence. When `user_info` is absent,
use zero-value metadata without calling the decoder; removal events commonly
contain only a user ID.

## Constraints and remaining implementation calls

- Use Go 1.27 generic methods for presence subscription and typed channel
  lookup, while keeping ordinary channel lookup non-generic.
- Keep changes limited to presence typing, channel storage/access, focused
  tests, and directly related documentation/example updates.
- Preserve Go 1.27.5 in `go.mod`; do not change the module version merely to add
  generics.
- Keep `ChannelHandle` small and limited to public non-generic operations; do
  not expose internal dispatch methods.
- Focus tests on correctness; add a benchmark only if profiling identifies a
  performance concern.
