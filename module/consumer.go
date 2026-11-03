package module

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Consumer reads the live events stream as one member of the "live-agg"
// consumer group. Several replicas share the work: Redis hands each entry to
// exactly one of them, and entries a dead replica never acked are reclaimed
// by the others (XAUTOCLAIM) after ClaimIdle.
type Consumer struct {
	Redis  *redis.Client
	Store  *Store
	Logger *zap.Logger

	Name      string        // consumer name inside the group (unique per replica)
	Batch     int64         // max entries per read / per transaction
	Block     time.Duration // how long one XREADGROUP waits for new entries
	ClaimIdle time.Duration // pending entries idle longer than this are reclaimed

	// FaultExitBeforeAck makes the process exit right after a batch is
	// committed but before XACK — the crash window the idempotency log
	// exists for (scenario test in bench/scripts/live_events_check.mjs).
	FaultExitBeforeAck bool

	win window
}

// window accumulates numbers for the periodic progress log.
type window struct {
	start                time.Time
	batches, fresh, dups int
	chats, unmatched     int
	hearts               int64
	bad                  int
	lagSum, lagMax       time.Duration
}

const (
	reclaimEvery  = 10 * time.Second
	pruneEvery    = 5 * time.Minute
	processedKeep = time.Hour
	reportEvery   = 30 * time.Second
)

// EnsureGroup creates the group at the start of the stream ("0"), so entries
// written before the worker's very first start are processed too.
func (c *Consumer) EnsureGroup(ctx context.Context) error {
	err := c.Redis.XGroupCreateMkStream(ctx, StreamKey, GroupName, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func (c *Consumer) Run(ctx context.Context) {
	c.win = window{start: time.Now()}
	lastReclaim, lastPrune := time.Time{}, time.Now()

	for ctx.Err() == nil {
		if time.Since(lastReclaim) >= reclaimEvery {
			c.reclaim(ctx)
			lastReclaim = time.Now()
		}
		if time.Since(lastPrune) >= pruneEvery {
			if n, err := c.Store.Prune(ctx, processedKeep); err != nil {
				c.Logger.Warn("LiveAgg: prune failed", zap.Error(err))
			} else if n > 0 {
				c.Logger.Info("LiveAgg: pruned idempotency records", zap.Int64("rows", n))
			}
			lastPrune = time.Now()
		}
		if time.Since(c.win.start) >= reportEvery {
			c.report()
		}

		streams, err := c.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    GroupName,
			Consumer: c.Name,
			Streams:  []string{StreamKey, ">"},
			Count:    c.Batch,
			Block:    c.Block,
		}).Result()
		if errors.Is(err, redis.Nil) || ctx.Err() != nil {
			continue
		}
		if err != nil {
			if strings.Contains(err.Error(), "NOGROUP") {
				// Stream or group was deleted (e.g. FLUSHALL): recreate it.
				if gerr := c.EnsureGroup(ctx); gerr != nil {
					c.Logger.Error("LiveAgg: recreate group failed", zap.Error(gerr))
				}
			} else {
				c.Logger.Error("LiveAgg: XREADGROUP failed", zap.Error(err))
			}
			sleep(ctx, time.Second)
			continue
		}
		for _, s := range streams {
			c.handle(ctx, s.Messages)
		}
	}
	c.report()
}

// reclaim takes over entries another (crashed) replica read but never acked.
func (c *Consumer) reclaim(ctx context.Context) {
	start := "0-0"
	for ctx.Err() == nil {
		msgs, next, err := c.Redis.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   StreamKey,
			Group:    GroupName,
			Consumer: c.Name,
			MinIdle:  c.ClaimIdle,
			Start:    start,
			Count:    c.Batch,
		}).Result()
		if err != nil {
			if !strings.Contains(err.Error(), "NOGROUP") {
				c.Logger.Warn("LiveAgg: XAUTOCLAIM failed", zap.Error(err))
			}
			return
		}
		if len(msgs) > 0 {
			c.Logger.Info("LiveAgg: reclaimed pending entries", zap.Int("count", len(msgs)))
			if !c.handle(ctx, msgs) {
				return
			}
		}
		if next == "0-0" || next == "" {
			return
		}
		start = next
	}
}

// handle applies one batch and acks it. It returns false when the batch was
// left pending (database error) so the caller can back off.
func (c *Consumer) handle(ctx context.Context, msgs []redis.XMessage) bool {
	if len(msgs) == 0 {
		return true
	}
	events := make([]Event, 0, len(msgs))
	ids := make([]string, 0, len(msgs))
	for _, m := range msgs {
		ids = append(ids, m.ID)
		if m.Values == nil {
			continue // entry trimmed from the stream while pending
		}
		ev, err := ParseEntry(m)
		if err != nil {
			c.win.bad++
			c.Logger.Warn("LiveAgg: dropping malformed entry", zap.Error(err))
			continue
		}
		events = append(events, ev)
	}

	res, err := c.Store.Apply(ctx, events)
	if err != nil {
		// Not acked: the entries stay pending and are reclaimed after ClaimIdle.
		c.Logger.Error("LiveAgg: batch failed, left pending for retry",
			zap.Int("entries", len(msgs)), zap.Error(err))
		sleep(ctx, 2*time.Second)
		return false
	}

	if c.FaultExitBeforeAck && res.Fresh > 0 {
		c.Logger.Warn("LiveAgg: FAULT_EXIT_BEFORE_ACK — exiting after commit, before XACK",
			zap.Int("fresh", res.Fresh))
		os.Exit(3)
	}

	if err := c.Redis.XAck(ctx, StreamKey, GroupName, ids...).Err(); err != nil {
		// Committed but not acked: redelivery is filtered by the idempotency log.
		c.Logger.Warn("LiveAgg: XACK failed after commit", zap.Error(err))
	}

	now := time.Now()
	for _, ev := range events {
		lag := now.Sub(ev.At)
		c.win.lagSum += lag
		if lag > c.win.lagMax {
			c.win.lagMax = lag
		}
	}
	c.win.batches++
	c.win.fresh += res.Fresh
	c.win.dups += res.Duplicates
	c.win.chats += res.Chats
	c.win.hearts += res.Hearts
	c.win.unmatched += res.Unmatched
	if res.Duplicates > 0 {
		c.Logger.Info("LiveAgg: skipped already-applied entries", zap.Int("duplicates", res.Duplicates))
	}
	return true
}

func (c *Consumer) report() {
	w := c.win
	if w.batches > 0 || w.bad > 0 {
		var avg time.Duration
		if n := w.fresh + w.dups; n > 0 {
			avg = w.lagSum / time.Duration(n)
		}
		c.Logger.Info("LiveAgg: progress",
			zap.String("consumer", c.Name),
			zap.Duration("window", time.Since(w.start).Round(time.Second)),
			zap.Int("batches", w.batches),
			zap.Int("events", w.fresh),
			zap.Int("chats", w.chats),
			zap.Int64("hearts", w.hearts),
			zap.Int("unmatched", w.unmatched),
			zap.Int("duplicates", w.dups),
			zap.Int("malformed", w.bad),
			zap.Duration("lag_avg", avg.Round(time.Millisecond)),
			zap.Duration("lag_max", w.lagMax.Round(time.Millisecond)),
		)
	}
	c.win = window{start: time.Now()}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
