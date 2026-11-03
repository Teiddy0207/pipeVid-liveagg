// live-agg consumes the Redis Stream "live:events" (live chat lines and
// hearts written by the backend), stores chat in live_chat_messages and
// keeps per-broadcast totals in live_session_stats. Run 1..N replicas: they
// share the work through the "live-agg" consumer group.
package main

import (
	"context"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"pipevid/live-agg/module"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

func main() {
	logger := newLogger()
	defer logger.Sync()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pgURL := os.Getenv("PG_URL")
	if pgURL == "" {
		logger.Fatal("LiveAgg: PG_URL is not set")
	}
	pool, err := pgxpool.New(ctx, pgURL)
	if err != nil {
		logger.Fatal("LiveAgg: connect postgres", zap.Error(err))
	}
	defer pool.Close()

	rdb := redis.NewClient(&redis.Options{
		Addr:     redisAddr(),
		Password: os.Getenv("REDIS_PASSWORD"),
	})
	defer rdb.Close()
	if err := waitRedis(ctx, rdb); err != nil {
		logger.Fatal("LiveAgg: connect redis", zap.Error(err))
	}

	c := &module.Consumer{
		Redis:              rdb,
		Store:              &module.Store{Pool: pool},
		Logger:             logger,
		Name:               consumerName(),
		Batch:              int64(envInt("LIVE_AGG_BATCH", 200)),
		Block:              envDuration("LIVE_AGG_BLOCK", 2*time.Second),
		ClaimIdle:          envDuration("LIVE_AGG_CLAIM_IDLE", 30*time.Second),
		FaultExitBeforeAck: os.Getenv("LIVE_AGG_FAULT_EXIT_BEFORE_ACK") == "true",
	}
	if err := c.EnsureGroup(ctx); err != nil {
		logger.Fatal("LiveAgg: create consumer group", zap.Error(err))
	}

	logger.Info("LiveAgg: consuming",
		zap.String("stream", module.StreamKey), zap.String("group", module.GroupName),
		zap.String("consumer", c.Name), zap.Int64("batch", c.Batch),
		zap.Duration("claim_idle", c.ClaimIdle))
	c.Run(ctx)
	logger.Info("LiveAgg: stopped")
}

func newLogger() *zap.Logger {
	var cfg zap.Config
	if os.Getenv("LOG_MODE") == "console" {
		cfg = zap.NewDevelopmentConfig()
	} else {
		cfg = zap.NewProductionConfig()
	}
	if lvl, err := zap.ParseAtomicLevel(os.Getenv("LOG_LEVEL")); err == nil {
		cfg.Level = lvl
	}
	l, err := cfg.Build()
	if err != nil {
		panic(err)
	}
	return l
}

// redisAddr accepts REDIS_ADDR (view-sync's name) or REDIS_URL (backend's).
func redisAddr() string {
	for _, k := range []string{"REDIS_ADDR", "REDIS_URL"} {
		if v := os.Getenv(k); v != "" {
			return v
		}
	}
	return "localhost:6379"
}

func waitRedis(ctx context.Context, rdb *redis.Client) error {
	var err error
	for i := 0; i < 15; i++ {
		if err = rdb.Ping(ctx).Err(); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return err
}

func consumerName() string {
	if v := os.Getenv("LIVE_AGG_CONSUMER"); v != "" {
		return v
	}
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return "live-agg-" + strconv.Itoa(os.Getpid())
}

func envInt(k string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(k)); err == nil && n > 0 {
		return n
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(k)); err == nil && d > 0 {
		return d
	}
	return def
}
