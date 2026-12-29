package module

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Runs against a real Postgres with the backend migrations applied:
//
//	LIVE_AGG_TEST_PG_URL=postgres://user:pass@localhost:5435/db go test ./module/
func testStore(t *testing.T) (*Store, func(string, ...any)) {
	t.Helper()
	url := os.Getenv("LIVE_AGG_TEST_PG_URL")
	if url == "" {
		t.Skip("LIVE_AGG_TEST_PG_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	return &Store{Pool: pool}, exec
}

func TestApply_RedeliveredBatchCountsOnce(t *testing.T) {
	store, exec := testStore(t)
	ctx := context.Background()

	suffix := fmt.Sprint(time.Now().UnixNano())
	start := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	var userID, lsID, sessID string
	if err := store.Pool.QueryRow(ctx, `SELECT gen_random_uuid()::text, gen_random_uuid()::text`).Scan(&lsID, &sessID); err != nil {
		t.Fatal(err)
	}
	if err := store.Pool.QueryRow(ctx,
		`INSERT INTO users (id, username, email, password_hash)
		 VALUES (gen_random_uuid(), 'lagt-' || $1, 'lagt-' || $1 || '@t.local', 'x') RETURNING id::text`, suffix).
		Scan(&userID); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO livestreams (id, user_id, stream_key) VALUES ($1, $2, $3)`, lsID, userID, "lagt-"+suffix)
	exec(`INSERT INTO live_sessions (id, livestream_id, started_at) VALUES ($1, $2, $3)`, sessID, lsID, start)
	t.Cleanup(func() {
		exec(`DELETE FROM live_processed_events WHERE event_id LIKE $1`, suffix+"-%")
		exec(`DELETE FROM live_sessions WHERE id = $1`, sessID) // cascades to stats and chat lines
		exec(`DELETE FROM livestreams WHERE id = $1`, lsID)
		exec(`DELETE FROM users WHERE id = $1`, userID)
	})

	var events []Event
	for i := 0; i < 5; i++ {
		events = append(events, Event{ID: fmt.Sprintf("%s-%d", suffix, i), Type: TypeHeart,
			LivestreamID: lsID, At: start.Add(time.Duration(i+1) * time.Second)})
	}
	events = append(events,
		Event{ID: suffix + "-c1", Type: TypeChat, LivestreamID: lsID, UserID: userID, Username: "a", Text: "1", At: start.Add(10 * time.Second)},
		Event{ID: suffix + "-c2", Type: TypeChat, LivestreamID: lsID, UserID: "b", Username: "b", Text: "2", At: start.Add(11 * time.Second)},
		Event{ID: suffix + "-c3", Type: TypeChat, LivestreamID: lsID, UserID: userID, Username: "a", Text: "3", At: start.Add(12 * time.Second)},
		// Malformed IDs ("b" above, this channel) must not fail the whole batch.
		Event{ID: suffix + "-bad", Type: TypeHeart, LivestreamID: "not-a-uuid", At: start.Add(13 * time.Second)},
	)

	res, err := store.Apply(ctx, events)
	if err != nil {
		t.Fatal(err)
	}
	if res.Fresh != 9 || res.Hearts != 5 || res.Chats != 3 || res.Unmatched != 1 {
		t.Fatalf("first apply = %+v", res)
	}

	// Crash after COMMIT, before XACK: Redis redelivers the same entries.
	res, err = store.Apply(ctx, events)
	if err != nil {
		t.Fatal(err)
	}
	if res.Fresh != 0 || res.Duplicates != 9 {
		t.Fatalf("redelivery should be a no-op, got %+v", res)
	}

	var hearts, chats int64
	var chatters int
	if err := store.Pool.QueryRow(ctx,
		`SELECT hearts, chat_messages, unique_chatters FROM live_session_stats WHERE session_id = $1`, sessID).
		Scan(&hearts, &chats, &chatters); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := store.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM live_chat_messages WHERE session_id = $1`, sessID).
		Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if hearts != 5 || chats != 3 || chatters != 2 || rows != 3 {
		t.Fatalf("stats hearts=%d chats=%d chatters=%d rows=%d, want 5/3/2/3", hearts, chats, chatters, rows)
	}
}
