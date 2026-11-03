package module

import (
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

var t0 = time.Date(2026, 10, 21, 20, 0, 0, 0, time.UTC)

func at(min int) time.Time { return t0.Add(time.Duration(min) * time.Minute) }

func entry(id string, kv ...string) redis.XMessage {
	vals := map[string]interface{}{}
	for i := 0; i+1 < len(kv); i += 2 {
		vals[kv[i]] = kv[i+1]
	}
	return redis.XMessage{ID: id, Values: vals}
}

func TestParseEntry(t *testing.T) {
	ok := entry("1-0", "v", "1", "type", "chat", "livestream_id", "ls1", "user_id", "u1",
		"username", "an", "avatar", "A", "text", "hi", "ts", "1792598400000")
	ev, err := ParseEntry(ok)
	if err != nil {
		t.Fatalf("valid entry rejected: %v", err)
	}
	if ev.ID != "1-0" || ev.Type != TypeChat || ev.UserID != "u1" || ev.Text != "hi" ||
		!ev.At.Equal(time.UnixMilli(1792598400000)) {
		t.Fatalf("wrong decode: %+v", ev)
	}

	bad := map[string]redis.XMessage{
		"old schema":   entry("2-0", "v", "0", "type", "chat", "livestream_id", "ls1", "text", "x", "ts", "1"),
		"unknown type": entry("3-0", "v", "1", "type", "boo", "livestream_id", "ls1", "ts", "1"),
		"no channel":   entry("4-0", "v", "1", "type", "heart", "ts", "1"),
		"empty chat":   entry("5-0", "v", "1", "type", "chat", "livestream_id", "ls1", "ts", "1"),
		"bad ts":       entry("6-0", "v", "1", "type", "heart", "livestream_id", "ls1", "ts", "soon"),
	}
	for name, m := range bad {
		if _, err := ParseEntry(m); !errors.Is(err, ErrBadEntry) {
			t.Errorf("%s: want ErrBadEntry, got %v", name, err)
		}
	}
}

func TestMatchSession_UsesEventTime(t *testing.T) {
	ended := at(30)
	sessions := []Session{
		{ID: "s-old", LivestreamID: "ls1", StartedAt: at(0), EndedAt: &ended},
		{ID: "s-new", LivestreamID: "ls1", StartedAt: at(60)},
		{ID: "s-other", LivestreamID: "ls2", StartedAt: at(0)},
	}
	cases := []struct {
		name    string
		ev      Event
		want    string
		matched bool
	}{
		{"during first broadcast", Event{LivestreamID: "ls1", At: at(10)}, "s-old", true},
		{"backlog after it ended still lands in it", Event{LivestreamID: "ls1", At: at(30)}, "s-old", true},
		{"between broadcasts (offline room)", Event{LivestreamID: "ls1", At: at(45)}, "", false},
		{"current broadcast", Event{LivestreamID: "ls1", At: at(61)}, "s-new", true},
		{"other channel", Event{LivestreamID: "ls2", At: at(10)}, "s-other", true},
		{"unknown channel", Event{LivestreamID: "ls9", At: at(10)}, "", false},
	}
	for _, c := range cases {
		got, ok := MatchSession(sessions, c.ev)
		if got != c.want || ok != c.matched {
			t.Errorf("%s: got (%q,%v), want (%q,%v)", c.name, got, ok, c.want, c.matched)
		}
	}
}

func TestBuildPlan_SumsHeartsAndKeepsChats(t *testing.T) {
	sessions := []Session{
		{ID: "s-b", LivestreamID: "ls2", StartedAt: at(0)},
		{ID: "s-a", LivestreamID: "ls1", StartedAt: at(0)},
	}
	events := []Event{
		{ID: "1-0", Type: TypeHeart, LivestreamID: "ls1", At: at(1)},
		{ID: "2-0", Type: TypeHeart, LivestreamID: "ls1", At: at(3)},
		{ID: "3-0", Type: TypeChat, LivestreamID: "ls1", UserID: "u1", Text: "hi", At: at(2)},
		{ID: "4-0", Type: TypeHeart, LivestreamID: "ls2", At: at(1)},
		{ID: "5-0", Type: TypeChat, LivestreamID: "ls9", Text: "lost", At: at(1)},
	}
	p := BuildPlan(events, sessions)

	if p.Unmatched != 1 {
		t.Errorf("unmatched = %d, want 1", p.Unmatched)
	}
	if len(p.Chats) != 1 || p.Chats[0].EventID != "3-0" || p.Chats[0].SessionID != "s-a" {
		t.Errorf("chats = %+v", p.Chats)
	}
	if len(p.Stats) != 2 || p.Stats[0].SessionID != "s-a" || p.Stats[1].SessionID != "s-b" {
		t.Fatalf("stats not sorted by session: %+v", p.Stats)
	}
	a := p.Stats[0]
	if a.Hearts != 2 || a.Chats != 1 || !a.LastEventAt.Equal(at(3)) {
		t.Errorf("s-a delta = %+v", a)
	}
	if b := p.Stats[1]; b.Hearts != 1 || b.Chats != 0 {
		t.Errorf("s-b delta = %+v", b)
	}
}
