package pusher

import (
	"encoding/json"
	"sync"
)

// Member is a single member of a presence channel.
type Member struct {
	// UserID is the unique identifier of the member (Pusher's "user_id").
	UserID string

	// UserInfo is the arbitrary JSON metadata associated with the member (Pusher's "user_info").
	//
	//Use Unmarshal to decode it into a Go value.
	UserInfo json.RawMessage
}

// Unmarshal decodes the member's UserInfo into v.
func (m Member) Unmarshal(v interface{}) error {
	if len(m.UserInfo) == 0 {
		return nil
	}
	return json.Unmarshal(m.UserInfo, v)
}

// MemberHandler is a callback invoked when a presence member joins or leaves.
type MemberHandler func(Member)

// Members is the thread-safe set of members currently present on a presence channel.
//
// A snapshot is maintained from the subscription_succeeded payload and kept up to date via member_added / member_removed events.
type Members struct {
	mu    sync.RWMutex
	byID  map[string]Member
	order []string
	meID  string
}

func newMembers() *Members {
	return &Members{byID: make(map[string]Member)}
}

// Count returns the number of members currently present.
func (m *Members) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.order)
}

// Get returns the member with the given user ID, if present.
func (m *Members) Get(userID string) (Member, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mem, ok := m.byID[userID]
	return mem, ok
}

// Me returns the member representing the current client, if known.
func (m *Members) Me() (Member, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mem, ok := m.byID[m.meID]
	return mem, ok
}

// Slice returns a snapshot copy of the members in their original order.
func (m *Members) Slice() []Member {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Member, 0, len(m.order))
	for _, id := range m.order {
		out = append(out, m.byID[id])
	}
	return out
}

// Each executes the provided function for every member in the presence channel.
//
// It iterates on a copy of the members in the original order of their addition.
func (m *Members) Each(fn func(Member)) {
	for _, mem := range m.Slice() {
		fn(mem)
	}
}

func (m *Members) reset(members []Member, meID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.byID = make(map[string]Member, len(members))
	m.order = m.order[:0]
	m.meID = meID
	for _, mem := range members {
		if _, exists := m.byID[mem.UserID]; !exists {
			m.order = append(m.order, mem.UserID)
		}
		m.byID[mem.UserID] = mem
	}
}

func (m *Members) add(mem Member) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.byID[mem.UserID]; !exists {
		m.order = append(m.order, mem.UserID)
	}
	m.byID[mem.UserID] = mem
}

func (m *Members) remove(userID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.byID[userID]; !exists {
		return
	}
	delete(m.byID, userID)
	for i, id := range m.order {
		if id == userID {
			m.order = append(m.order[:i], m.order[i+1:]...)
			break
		}
	}
}

type presenceSubscriptionData struct {
	Presence struct {
		Count int                        `json:"count"`
		IDs   []json.RawMessage          `json:"ids"`
		Hash  map[string]json.RawMessage `json:"hash"`
	} `json:"presence"`
}

func parsePresenceMembers(data json.RawMessage) []Member {
	raw := unwrapJSONString(data)
	var p presenceSubscriptionData
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil
	}
	members := make([]Member, 0, len(p.Presence.IDs))
	for _, idRaw := range p.Presence.IDs {
		id := rawToString(idRaw)
		members = append(members, Member{UserID: id, UserInfo: p.Presence.Hash[id]})
	}
	return members
}

type memberEventData struct {
	UserID   json.RawMessage `json:"user_id"`
	UserInfo json.RawMessage `json:"user_info"`
}

func parseMember(data json.RawMessage) Member {
	raw := unwrapJSONString(data)
	var m memberEventData
	_ = json.Unmarshal(raw, &m)
	return Member{UserID: rawToString(m.UserID), UserInfo: m.UserInfo}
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
