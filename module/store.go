package module

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Result summarises one applied batch.
type Result struct {
	Fresh      int // events applied for the first time
	Duplicates int // already applied before (redelivery after a crash)
	Chats      int
	Hearts     int64
	Unmatched  int
}

type Store struct {
	Pool *pgxpool.Pool
}

// Apply writes one batch exactly once, in a single transaction:
//  1. record every entry ID in live_processed_events; IDs already there were
//     committed by an earlier attempt (crash between COMMIT and XACK) and are
//     dropped from the batch
//  2. place the remaining events in their broadcast session
//  3. insert the chat lines and add the totals to live_session_stats
//
// Only after COMMIT does the caller XACK, so a crash at any point either
// rolls everything back (entries stay pending, get reclaimed) or leaves a
// committed batch whose redelivery is a no-op.
func (s *Store) Apply(ctx context.Context, events []Event) (Result, error) {
	var res Result
	if len(events) == 0 {
		return res, nil
	}

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return res, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	fresh, err := claimFresh(ctx, tx, events)
	if err != nil {
		return res, err
	}
	res.Fresh = len(fresh)
	res.Duplicates = len(events) - len(fresh)

	if len(fresh) > 0 {
		sessions, err := loadSessions(ctx, tx, fresh)
		if err != nil {
			return res, err
		}
		plan := BuildPlan(fresh, sessions)
		res.Unmatched = plan.Unmatched
		res.Chats = len(plan.Chats)
		for _, d := range plan.Stats {
			res.Hearts += d.Hearts
		}
		if err := insertChats(ctx, tx, plan.Chats); err != nil {
			return res, err
		}
		if err := upsertStats(ctx, tx, plan.Stats); err != nil {
			return res, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return res, fmt.Errorf("commit: %w", err)
	}
	return res, nil
}

func claimFresh(ctx context.Context, tx pgx.Tx, events []Event) ([]Event, error) {
	ids := make([]string, len(events))
	for i, ev := range events {
		ids[i] = ev.ID
	}
	rows, err := tx.Query(ctx,
		`INSERT INTO live_processed_events (event_id)
		 SELECT unnest($1::text[])
		 ON CONFLICT (event_id) DO NOTHING
		 RETURNING event_id`, ids)
	if err != nil {
		return nil, fmt.Errorf("record processed events: %w", err)
	}
	isFresh := make(map[string]bool, len(events))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan processed event: %w", err)
		}
		isFresh[id] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("record processed events: %w", err)
	}

	fresh := make([]Event, 0, len(isFresh))
	for _, ev := range events {
		if isFresh[ev.ID] {
			fresh = append(fresh, ev)
		}
	}
	return fresh, nil
}

func loadSessions(ctx context.Context, tx pgx.Tx, events []Event) ([]Session, error) {
	seen := map[string]bool{}
	var channels []string
	for _, ev := range events {
		if !seen[ev.LivestreamID] && uuidOrEmpty(ev.LivestreamID) != "" {
			seen[ev.LivestreamID] = true
			channels = append(channels, ev.LivestreamID)
		}
	}
	lo, hi := TimeBounds(events)

	rows, err := tx.Query(ctx,
		`SELECT id, livestream_id, started_at, ended_at
		 FROM live_sessions
		 WHERE livestream_id = ANY($1::text[]::uuid[])
		   AND started_at <= $2
		   AND (ended_at IS NULL OR ended_at >= $3)`,
		channels, hi, lo)
	if err != nil {
		return nil, fmt.Errorf("load sessions: %w", err)
	}
	defer rows.Close()

	var sessions []Session
	for rows.Next() {
		var s Session
		if err := rows.Scan(&s.ID, &s.LivestreamID, &s.StartedAt, &s.EndedAt); err != nil {
			return nil, fmt.Errorf("scan session: %w", err)
		}
		sessions = append(sessions, s)
	}
	return sessions, rows.Err()
}

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// uuidOrEmpty drops an ID that is not a UUID: one bad value would make
// PostgreSQL reject the whole batch, again on every retry.
func uuidOrEmpty(id string) string {
	if uuidPattern.MatchString(id) {
		return id
	}
	return ""
}

func insertChats(ctx context.Context, tx pgx.Tx, chats []ChatRow) error {
	if len(chats) == 0 {
		return nil
	}
	n := len(chats)
	eventIDs, sessionIDs, userIDs := make([]string, n), make([]string, n), make([]string, n)
	names, avatars, texts := make([]string, n), make([]string, n), make([]string, n)
	ats := make([]time.Time, n)
	for i, c := range chats {
		eventIDs[i], sessionIDs[i], userIDs[i] = c.EventID, c.SessionID, uuidOrEmpty(c.UserID)
		names[i], avatars[i], texts[i], ats[i] = c.Username, c.Avatar, c.Text, c.At
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO live_chat_messages (event_id, session_id, user_id, username, avatar, text, created_at)
		 SELECT c.event_id, c.session_id, u.id, c.username, c.avatar, c.text, c.created_at
		 FROM unnest($1::text[], $2::text[]::uuid[], $3::text[], $4::text[], $5::text[], $6::text[], $7::timestamptz[])
		      AS c(event_id, session_id, user_id, username, avatar, text, created_at)
		 LEFT JOIN users u ON u.id = NULLIF(c.user_id, '')::uuid
		 ON CONFLICT (event_id) WHERE event_id IS NOT NULL DO NOTHING`,
		eventIDs, sessionIDs, userIDs, names, avatars, texts, ats); err != nil {
		return fmt.Errorf("insert chat messages: %w", err)
	}
	return nil
}

func upsertStats(ctx context.Context, tx pgx.Tx, deltas []StatDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	n := len(deltas)
	ids, hearts, chats := make([]string, n), make([]int64, n), make([]int64, n)
	lasts := make([]time.Time, n)
	var chatted []string
	for i, d := range deltas {
		ids[i], hearts[i], chats[i], lasts[i] = d.SessionID, d.Hearts, d.Chats, d.LastEventAt
		if d.Chats > 0 {
			chatted = append(chatted, d.SessionID)
		}
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO live_session_stats AS st (session_id, hearts, chat_messages, last_event_at)
		 SELECT * FROM unnest($1::text[]::uuid[], $2::bigint[], $3::bigint[], $4::timestamptz[])
		 ON CONFLICT (session_id) DO UPDATE SET
		   hearts        = st.hearts + EXCLUDED.hearts,
		   chat_messages = st.chat_messages + EXCLUDED.chat_messages,
		   last_event_at = GREATEST(st.last_event_at, EXCLUDED.last_event_at),
		   updated_at    = NOW()`,
		ids, hearts, chats, lasts); err != nil {
		return fmt.Errorf("upsert session stats: %w", err)
	}

	// Recount distinct chatters from the stored lines (rows written before
	// user_id existed fall back to the username).
	if len(chatted) > 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE live_session_stats st SET unique_chatters = (
			   SELECT COUNT(DISTINCT COALESCE(m.user_id::text, 'name:' || m.username))
			   FROM live_chat_messages m WHERE m.session_id = st.session_id)
			 WHERE st.session_id = ANY($1::text[]::uuid[])`, chatted); err != nil {
			return fmt.Errorf("update unique chatters: %w", err)
		}
	}
	return nil
}

// Prune drops idempotency records older than the redelivery window.
func (s *Store) Prune(ctx context.Context, olderThan time.Duration) (int64, error) {
	tag, err := s.Pool.Exec(ctx,
		`DELETE FROM live_processed_events WHERE processed_at < NOW() - $1::interval`,
		fmt.Sprintf("%d seconds", int64(olderThan.Seconds())))
	if err != nil {
		return 0, fmt.Errorf("prune processed events: %w", err)
	}
	return tag.RowsAffected(), nil
}
