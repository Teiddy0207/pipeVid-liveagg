package module

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Shared with the backend (backend/internal/repo/persistent/liveevent) and
// documented in docs/message-contract.md.
const (
	StreamKey     = "live:events"
	GroupName     = "live-agg"
	SchemaVersion = "1"

	TypeChat  = "chat"
	TypeHeart = "heart"
)

var ErrBadEntry = errors.New("malformed live event")

// Event is one decoded stream entry. ID is the Redis entry ID, used as the
// idempotency key end to end.
type Event struct {
	ID           string
	Type         string
	LivestreamID string
	UserID       string
	Username     string
	Avatar       string
	Text         string
	At           time.Time
}

// ParseEntry decodes and validates an entry. A malformed entry can never be
// processed, so the caller acks it (and logs it) instead of retrying forever.
func ParseEntry(m redis.XMessage) (Event, error) {
	str := func(k string) string {
		v, _ := m.Values[k].(string)
		return v
	}
	if v := str("v"); v != SchemaVersion {
		return Event{}, fmt.Errorf("%w: entry %s has schema version %q", ErrBadEntry, m.ID, v)
	}
	ev := Event{
		ID:           m.ID,
		Type:         str("type"),
		LivestreamID: str("livestream_id"),
		UserID:       str("user_id"),
		Username:     str("username"),
		Avatar:       str("avatar"),
		Text:         str("text"),
	}
	if ev.Type != TypeChat && ev.Type != TypeHeart {
		return Event{}, fmt.Errorf("%w: entry %s has type %q", ErrBadEntry, m.ID, ev.Type)
	}
	if ev.LivestreamID == "" {
		return Event{}, fmt.Errorf("%w: entry %s has no livestream_id", ErrBadEntry, m.ID)
	}
	if ev.Type == TypeChat && ev.Text == "" {
		return Event{}, fmt.Errorf("%w: chat entry %s has no text", ErrBadEntry, m.ID)
	}
	ms, err := strconv.ParseInt(str("ts"), 10, 64)
	if err != nil || ms <= 0 {
		return Event{}, fmt.Errorf("%w: entry %s has ts %q", ErrBadEntry, m.ID, str("ts"))
	}
	ev.At = time.UnixMilli(ms).UTC()
	return ev, nil
}
