package module

import (
	"sort"
	"time"
)

// Session is the part of live_sessions needed to place an event.
type Session struct {
	ID           string
	LivestreamID string
	StartedAt    time.Time
	EndedAt      *time.Time
}

// ChatRow is one line to insert into live_chat_messages.
type ChatRow struct {
	EventID   string
	SessionID string
	UserID    string
	Username  string
	Avatar    string
	Text      string
	At        time.Time
}

// StatDelta is what one batch adds to a session's live_session_stats row.
type StatDelta struct {
	SessionID   string
	Hearts      int64
	Chats       int64
	LastEventAt time.Time
}

// Plan is everything one batch writes.
type Plan struct {
	Chats []ChatRow
	Stats []StatDelta
	// Unmatched counts events sent while no broadcast was running (e.g. chat
	// in an offline room): they are acked but not stored, as before.
	Unmatched int
}

// MatchSession places an event by its own timestamp — not by "whatever is
// live now" — so a backlog processed after the stream ended (worker was
// down) still lands in the right broadcast. It picks the channel's latest
// session that had started by ev.At and had not ended yet.
func MatchSession(sessions []Session, ev Event) (string, bool) {
	var best *Session
	for i := range sessions {
		s := &sessions[i]
		if s.LivestreamID != ev.LivestreamID || s.StartedAt.After(ev.At) {
			continue
		}
		if s.EndedAt != nil && ev.At.After(*s.EndedAt) {
			continue
		}
		if best == nil || s.StartedAt.After(best.StartedAt) {
			best = s
		}
	}
	if best == nil {
		return "", false
	}
	return best.ID, true
}

// BuildPlan turns a batch of (already de-duplicated) events into rows and
// per-session totals. Hearts are summed, never stored one by one.
func BuildPlan(events []Event, sessions []Session) Plan {
	var p Plan
	deltas := map[string]*StatDelta{}
	for _, ev := range events {
		sid, ok := MatchSession(sessions, ev)
		if !ok {
			p.Unmatched++
			continue
		}
		d := deltas[sid]
		if d == nil {
			d = &StatDelta{SessionID: sid}
			deltas[sid] = d
		}
		if ev.At.After(d.LastEventAt) {
			d.LastEventAt = ev.At
		}
		switch ev.Type {
		case TypeHeart:
			d.Hearts++
		case TypeChat:
			d.Chats++
			p.Chats = append(p.Chats, ChatRow{
				EventID: ev.ID, SessionID: sid, UserID: ev.UserID,
				Username: ev.Username, Avatar: ev.Avatar, Text: ev.Text, At: ev.At,
			})
		}
	}
	for _, d := range deltas {
		p.Stats = append(p.Stats, *d)
	}
	// Stable lock order across concurrent workers (avoids deadlocks on the
	// stats upsert when two batches touch the same sessions).
	sort.Slice(p.Stats, func(i, j int) bool { return p.Stats[i].SessionID < p.Stats[j].SessionID })
	return p
}

// TimeBounds returns the earliest and latest event time in a batch.
func TimeBounds(events []Event) (time.Time, time.Time) {
	var lo, hi time.Time
	for i, ev := range events {
		if i == 0 || ev.At.Before(lo) {
			lo = ev.At
		}
		if i == 0 || ev.At.After(hi) {
			hi = ev.At
		}
	}
	return lo, hi
}
