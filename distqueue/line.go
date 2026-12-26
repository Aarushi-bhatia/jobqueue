package distqueue

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// line is the waiting line of job IDs, kept in a Redis sorted set.
//
// PostgreSQL could be asked "what is next?" over and over instead. Redis lets
// idle workers sleep until an ID arrives, and hands each ID to one worker.
//
// The line is only a hint. Losing it loses no jobs, because the sweep rebuilds
// it from PostgreSQL, and an ID that should not be in it is skipped by claim.
type line struct {
	rdb *redis.Client
	key string
}

// priorityGap separates priorities in the sorted set. It is larger than any
// job ID we will reach, so every high job sorts before every normal job.
const priorityGap = 1e12

// score is a job's position: priority first, then age (lower IDs are older).
func score(job Job) float64 {
	return float64(job.Priority)*priorityGap + float64(job.ID)
}

// push puts jobs in the line. A sorted set holds each ID only once, so pushing
// a job that is already waiting changes nothing.
func (l *line) push(ctx context.Context, jobs ...Job) error {
	if len(jobs) == 0 {
		return nil // Redis rejects a ZADD with no members
	}
	members := make([]redis.Z, len(jobs))
	for i, job := range jobs {
		members[i] = redis.Z{Score: score(job), Member: job.ID}
	}
	return l.rdb.ZAdd(ctx, l.key, members...).Err()
}

// pop removes and returns the first job ID, waiting up to wait for one.
// It returns errLineEmpty if none arrived.
func (l *line) pop(ctx context.Context, wait time.Duration) (int64, error) {
	res, err := l.rdb.BZPopMin(ctx, wait, l.key).Result()
	if errors.Is(err, redis.Nil) {
		return 0, errLineEmpty
	}
	if err != nil {
		return 0, err
	}
	id, err := strconv.ParseInt(fmt.Sprint(res.Member), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("bad job ID in Redis: %w", err)
	}
	return id, nil
}
