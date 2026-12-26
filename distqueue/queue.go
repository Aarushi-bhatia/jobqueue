// Package distqueue is the distributed version of package queue: workers can
// run in many processes, on many machines, and jobs survive restarts.
//
// PostgreSQL stores every job and is the source of truth. Redis holds the
// line of job IDs waiting to run.
//
// A job runs at least once, not exactly once: if a worker finishes the work but
// dies before recording that, the job runs again. Handlers must cope with that.
package distqueue

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

// Errors returned by Queue methods. Check for them with errors.Is.
var (
	ErrInvalidJob   = errors.New("invalid job")
	ErrNotClaimable = errors.New("job is not waiting to run")
	ErrLeaseLost    = errors.New("job no longer belongs to this worker")
	ErrNotDead      = errors.New("no dead job with this ID")

	errLineEmpty = errors.New("no jobs waiting")
)

// Priority decides which waiting jobs run first. Lower values run first.
type Priority int

// The available priorities.
const (
	High   Priority = 0
	Normal Priority = 1
	Low    Priority = 2
)

// String returns the priority's name. Printf calls it for %s and %v.
func (p Priority) String() string {
	switch p {
	case High:
		return "high"
	case Normal:
		return "normal"
	case Low:
		return "low"
	}
	return fmt.Sprintf("Priority(%d)", int(p))
}

// Status is the lifecycle state of a Job.
type Status string

// Status values a Job can have. A failed job with attempts left goes back to
// StatusPending. StatusDead is the dead-letter state: out of attempts, and
// kept so that a person can look at it and requeue it.
const (
	StatusPending Status = "pending"
	StatusRunning Status = "running"
	StatusDone    Status = "done"
	StatusDead    Status = "dead"
)

// Job is a copy of one row of the jobs table.
type Job struct {
	ID          int64
	Name        string
	Priority    Priority
	MaxAttempts int
	Attempts    int
	Status      Status
	LastError   string
}

// Config holds a Queue's settings.
type Config struct {
	// RedisKey names the waiting line in Redis.
	RedisKey string
	// JobTimeout is how long one attempt may take. The handler's context is
	// cancelled after that.
	JobTimeout time.Duration
	// Lease is how long a worker owns a job it started. After that, the worker
	// is assumed dead and the job is given to another. It must be longer than
	// JobTimeout, or jobs would be taken from workers that are still busy.
	Lease time.Duration
	// RetryDelay is the wait after the first failure. It doubles each time.
	RetryDelay time.Duration
	// SweepEvery is how often each worker process looks for retries that are
	// due and jobs that were abandoned.
	SweepEvery time.Duration
}

// DefaultConfig returns settings suited to the demo's short jobs.
func DefaultConfig() Config {
	return Config{
		RedisKey:   "jobqueue:waiting",
		JobTimeout: 5 * time.Second,
		Lease:      8 * time.Second,
		RetryDelay: time.Second,
		SweepEvery: time.Second,
	}
}

// Queue is a job queue shared by any number of processes. Create one with New.
type Queue struct {
	cfg    Config
	store  *store
	line   *line
	logger *log.Logger
}

// New returns a Queue that uses the given connections, and creates the jobs
// table if needed. The caller still owns the connections and closes them.
func New(ctx context.Context, cfg Config, db *pgxpool.Pool, rdb *redis.Client, logger *log.Logger) (*Queue, error) {
	if cfg.Lease <= cfg.JobTimeout {
		return nil, fmt.Errorf("new queue: Lease (%v) must be longer than JobTimeout (%v)", cfg.Lease, cfg.JobTimeout)
	}
	q := &Queue{
		cfg:    cfg,
		store:  &store{db: db},
		line:   &line{rdb: rdb, key: cfg.RedisKey},
		logger: logger,
	}
	if err := q.store.createSchema(ctx); err != nil {
		return nil, fmt.Errorf("new queue: create schema: %w", err)
	}
	return q, nil
}

// Add stores a new job and puts it in line. It returns an error wrapping
// ErrInvalidJob if name is empty, p is unknown or maxAttempts < 1.
func (q *Queue) Add(ctx context.Context, name string, p Priority, maxAttempts int) (Job, error) {
	if name == "" {
		return Job{}, fmt.Errorf("add job: name is empty: %w", ErrInvalidJob)
	}
	if p < High || p > Low {
		return Job{}, fmt.Errorf("add job %q: unknown priority %d: %w", name, int(p), ErrInvalidJob)
	}
	if maxAttempts < 1 {
		return Job{}, fmt.Errorf("add job %q: maxAttempts is %d, must be at least 1: %w", name, maxAttempts, ErrInvalidJob)
	}

	// PostgreSQL first: a job in the line but not in the table could not run.
	job, err := q.store.insert(ctx, name, p, maxAttempts)
	if err != nil {
		return Job{}, fmt.Errorf("add job %q: %w", name, err)
	}
	q.pushOrLeaveToSweep(ctx, job)
	return job, nil
}

// Requeue gives a dead job a fresh set of attempts and puts it back in line.
// It returns an error wrapping ErrNotDead if there is no dead job with this ID.
func (q *Queue) Requeue(ctx context.Context, id int64) (Job, error) {
	job, err := q.store.requeue(ctx, id)
	if err != nil {
		return Job{}, err
	}
	q.pushOrLeaveToSweep(ctx, job)
	return job, nil
}

// pushOrLeaveToSweep puts a stored job in line. A Redis error is only logged:
// the job is safe in PostgreSQL and the next sweep will push it. Returning the
// error would make callers add the job again and run it twice.
func (q *Queue) pushOrLeaveToSweep(ctx context.Context, job Job) {
	if err := q.line.push(ctx, job); err != nil {
		q.logger.Printf("job #%d saved, but Redis is unavailable; it will start later: %v", job.ID, err)
	}
}

// Dead returns the dead-letter jobs, oldest first.
func (q *Queue) Dead(ctx context.Context) ([]Job, error) {
	return q.store.dead(ctx)
}

// Counts returns how many jobs have each status.
func (q *Queue) Counts(ctx context.Context) (map[Status]int, error) {
	return q.store.counts(ctx)
}

// next waits up to wait for a job, claims it and returns it.
// It returns errLineEmpty or ErrNotClaimable if there is nothing to run now.
func (q *Queue) next(ctx context.Context, wait time.Duration) (Job, error) {
	id, err := q.line.pop(ctx, wait)
	if err != nil {
		return Job{}, err
	}
	return q.store.claim(ctx, id, q.cfg.Lease)
}

// retryDelay returns the wait after the given failed attempt: RetryDelay, then
// twice that, then four times, and so on. Waiting longer each time gives a
// struggling service room to recover.
func (q *Queue) retryDelay(attempt int) time.Duration {
	const maxDoublings = 10 // stops the delay growing without end
	return q.cfg.RetryDelay << min(attempt-1, maxDoublings)
}

// sweepLimit caps how many jobs one sweep puts in line. The rest wait for a
// later sweep; the most urgent go first.
const sweepLimit = 1000

// sweep repairs whatever has gone wrong since the last one:
//   - jobs abandoned by a dead worker become pending again (or dead)
//   - every job that is due is put in line: retries whose delay is over, and
//     jobs missing from Redis because it restarted or a worker died holding one
//
// Several processes may sweep at the same time without harm: the UPDATE changes
// each row once, and pushing a job twice changes nothing.
func (q *Queue) sweep(ctx context.Context) error {
	recovered, err := q.store.recoverAbandoned(ctx)
	if err != nil {
		return fmt.Errorf("sweep: recover abandoned jobs: %w", err)
	}
	for _, job := range recovered {
		q.logger.Printf("RECOVER job #%d %s: its worker stopped mid-job; now %s", job.ID, job.Name, job.Status)
	}

	due, err := q.store.due(ctx, sweepLimit)
	if err != nil {
		return fmt.Errorf("sweep: find due jobs: %w", err)
	}
	if err := q.line.push(ctx, due...); err != nil {
		return fmt.Errorf("sweep: push due jobs: %w", err)
	}
	return nil
}
