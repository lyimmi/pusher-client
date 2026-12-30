package pusher

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

// MemberDecoder decodes a presence member's user_info value.
type MemberDecoder[T any] func(json.RawMessage) (T, error)

func decodeNoMemberInfo(json.RawMessage) (struct{}, error) {
	return struct{}{}, nil
}

// Member is a single member of a presence channel.
type Member[T any] struct {
	// UserID is the unique identifier of the member (Pusher's "user_id").
	UserID string

	// UserInfo is the decoded metadata associated with the member.
	UserInfo T
}

// MemberHandler is a callback invoked when a presence member joins or leaves.
type MemberHandler[T any] func(Member[T])

// Members is the thread-safe set of members currently present on a presence channel.
//
// A snapshot is maintained from the subscription_succeeded payload and kept up to date via member_added / member_removed events.
type Members[T any] struct {
	mu    sync.RWMutex
	byID  map[string]Member[T]
	order []string
	meID  string
}

func newMembers[T any]() *Members[T] {
	return &Members[T]{byID: make(map[string]Member[T])}
}

// Count returns the number of members currently present.
func (m *Members[T]) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.order)
}

// Get returns the member with the given user ID, if present.
func (m *Members[T]) Get(userID string) (Member[T], bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mem, ok := m.byID[userID]
	return mem, ok
}

// Me returns the member representing the current client, if known.
func (m *Members[T]) Me() (Member[T], bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mem, ok := m.byID[m.meID]
	return mem, ok
}

// Slice returns a snapshot copy of the members in their original order.
func (m *Members[T]) Slice() []Member[T] {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Member[T], 0, len(m.order))
	for _, id := range m.order {
		out = append(out, m.byID[id])
	}
	return out
}

// Each executes the provided function for every member in the presence channel.
//
// It iterates on a copy of the members in the original order of their addition.
func (m *Members[T]) Each(fn func(Member[T])) {
	for _, mem := range m.Slice() {
		fn(mem)
	}
}

func (m *Members[T]) reset(members []Member[T], meID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.byID = make(map[string]Member[T], len(members))
	m.order = m.order[:0]
	m.meID = meID
	for _, mem := range members {
		if _, exists := m.byID[mem.UserID]; !exists {
			m.order = append(m.order, mem.UserID)
		}
		m.byID[mem.UserID] = mem
	}
}

func (m *Members[T]) add(mem Member[T]) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.byID[mem.UserID]; !exists {
		m.order = append(m.order, mem.UserID)
	}
	m.byID[mem.UserID] = mem
}

func (m *Members[T]) remove(userID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.byID[userID]; !exists {
		return false
	}
	delete(m.byID, userID)
	for i, id := range m.order {
		if id == userID {
			m.order = append(m.order[:i], m.order[i+1:]...)
			break
		}
	}
	return true
}

type presenceSubscriptionData struct {
	Presence struct {
		Count int                        `json:"count"`
		IDs   []json.RawMessage          `json:"ids"`
		Hash  map[string]json.RawMessage `json:"hash"`
	} `json:"presence"`
}

func parsePresenceMembers[T any](data json.RawMessage, decode MemberDecoder[T]) ([]Member[T], error) {
	raw := unwrapJSONString(data)
	var p presenceSubscriptionData
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("pusher: parsing presence members: %w", err)
	}
	members := make([]Member[T], 0, len(p.Presence.IDs))
	var errs []error
	for _, idRaw := range p.Presence.IDs {
		id := rawToString(idRaw)
		info, err := decodeMemberInfo(p.Presence.Hash[id], decode)
		if err != nil {
			errs = append(errs, fmt.Errorf("pusher: decoding user_info for member %q: %w", id, err))
		}
		members = append(members, Member[T]{UserID: id, UserInfo: info})
	}
	return members, errors.Join(errs...)
}

type memberEventData struct {
	UserID   json.RawMessage `json:"user_id"`
	UserInfo json.RawMessage `json:"user_info"`
}

func parseMember[T any](data json.RawMessage, decode MemberDecoder[T]) (Member[T], error) {
	raw := unwrapJSONString(data)
	var m memberEventData
	if err := json.Unmarshal(raw, &m); err != nil {
		return Member[T]{}, fmt.Errorf("pusher: parsing member event: %w", err)
	}
	id := rawToString(m.UserID)
	info, err := decodeMemberInfo(m.UserInfo, decode)
	if err != nil {
		err = fmt.Errorf("pusher: decoding user_info for member %q: %w", id, err)
	}
	return Member[T]{UserID: id, UserInfo: info}, err
}

func decodeMemberInfo[T any](raw json.RawMessage, decode MemberDecoder[T]) (T, error) {
	var zero T
	if len(raw) == 0 {
		return zero, nil
	}
	info, err := decode(raw)
	if err != nil {
		return zero, err
	}
	return info, nil
}

// userIDFromChannelData extracts the user_id from the channel_data string we
// send when subscribing to a presence channel, so we can identify "me".
func userIDFromChannelData(channelData string) string {
	if channelData == "" {
		return ""
	}
	var m memberEventData
	if err := json.Unmarshal([]byte(channelData), &m); err != nil {
		return ""
	}
	return rawToString(m.UserID)
}

// unwrapJSONString unwraps a JSON-encoded string payload (Pusher double-encodes
// event data) so the inner JSON can be decoded.
func unwrapJSONString(data json.RawMessage) json.RawMessage {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		return json.RawMessage(s)
	}
	return data
}

// rawToString converts a raw JSON token to a string. A JSON string is unquoted;
// anything else (e.g. a number) is returned as its literal text.
func rawToString(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return string(raw)
}
