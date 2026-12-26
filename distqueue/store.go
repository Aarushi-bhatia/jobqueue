package distqueue

import (
	"context"
	_ "embed" // enables the go:embed line below
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

// schemaLock is an arbitrary number naming the lock that createSchema takes.
const schemaLock = 727001

// jobColumns lists the columns that fill a Job, matched by field name.
const jobColumns = "id, name, priority, max_attempts, attempts, status, last_error"

// store keeps jobs in PostgreSQL. It is the source of truth: whatever Redis
// says, a job's row here decides what may happen to it.
//
// There is no mutex, unlike the in-memory queue, because workers may be on
// different machines. Each change is one UPDATE that also checks the current
// status, and PostgreSQL lets only one UPDATE at a time change a row.
//
// All times use the database's now(), so machines' clocks need not agree.
type store struct {
	db *pgxpool.Pool
}

// createSchema creates the jobs table if it does not exist yet.
func (s *store) createSchema(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		// Several workers start at once, and simultaneous CREATE TABLE IF NOT
		// EXISTS can still collide. The lock makes them take turns.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", schemaLock); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schemaSQL)
		return err
	})
}

// insert stores a new pending job.
func (s *store) insert(ctx context.Context, name string, p Priority, maxAttempts int) (Job, error) {
	return s.one(ctx, `
		INSERT INTO jobs (name, priority, max_attempts)
		VALUES ($1, $2, $3)
		RETURNING `+jobColumns, name, p, maxAttempts)
}

// claim marks a pending job as running and counts an attempt.
// It returns ErrNotClaimable if the job is not waiting to run. If two workers
// try to claim the same job, PostgreSQL runs one UPDATE after the other, and
// the second finds the status is no longer pending.
func (s *store) claim(ctx context.Context, id int64, lease time.Duration) (Job, error) {
	job, err := s.one(ctx, `
		UPDATE jobs
		SET status = 'running', attempts = attempts + 1, lease_until = now() + $2::interval
		WHERE id = $1 AND status = 'pending' AND run_at <= now()
		RETURNING `+jobColumns, id, lease)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, fmt.Errorf("claim job %d: %w", id, ErrNotClaimable)
	}
	return job, err
}

// complete marks a running job as done.
//
// Checking attempts as well as status matters if this worker was so slow that
// its lease ran out and another worker started the next attempt: the late
// result must not overwrite the newer one.
func (s *store) complete(ctx context.Context, job Job) error {
	_, err := s.one(ctx, `
		UPDATE jobs
		SET status = 'done', lease_until = NULL, last_error = ''
		WHERE id = $1 AND status = 'running' AND attempts = $2
		RETURNING `+jobColumns, job.ID, job.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("complete job %d: %w", job.ID, ErrLeaseLost)
	}
	return err
}

// fail records a failed attempt. The job goes back to pending, to run again
// after delay, or to dead if it has no attempts left.
func (s *store) fail(ctx context.Context, job Job, reason string, delay time.Duration) (Job, error) {
	failed, err := s.one(ctx, `
		UPDATE jobs
		SET status = CASE WHEN attempts < max_attempts THEN 'pending' ELSE 'dead' END,
		    run_at = now() + $4::interval, lease_until = NULL, last_error = $3
		WHERE id = $1 AND status = 'running' AND attempts = $2
		RETURNING `+jobColumns, job.ID, job.Attempts, reason, delay)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, fmt.Errorf("fail job %d: %w", job.ID, ErrLeaseLost)
	}
	return failed, err
}

// recoverAbandoned finds running jobs whose lease has run out, which means
// their worker died, and makes them pending again, or dead if they have no
// attempts left. It returns the jobs it changed.
func (s *store) recoverAbandoned(ctx context.Context) ([]Job, error) {
	return s.many(ctx, `
		UPDATE jobs
		SET status = CASE WHEN attempts < max_attempts THEN 'pending' ELSE 'dead' END,
		    run_at = now(), lease_until = NULL, last_error = 'worker stopped mid-job'
		WHERE status = 'running' AND lease_until < now()
		RETURNING `+jobColumns)
}

// due returns up to limit pending jobs that may start now, most urgent first.
func (s *store) due(ctx context.Context, limit int) ([]Job, error) {
	return s.many(ctx, `
		SELECT `+jobColumns+` FROM jobs
		WHERE status = 'pending' AND run_at <= now()
		ORDER BY priority, id LIMIT $1`, limit)
}

// dead returns every dead-letter job, oldest first.
func (s *store) dead(ctx context.Context) ([]Job, error) {
	return s.many(ctx, `SELECT `+jobColumns+` FROM jobs WHERE status = 'dead' ORDER BY id`)
}

// requeue gives a dead job a fresh set of attempts.
func (s *store) requeue(ctx context.Context, id int64) (Job, error) {
	job, err := s.one(ctx, `
		UPDATE jobs
		SET status = 'pending', attempts = 0, run_at = now()
		WHERE id = $1 AND status = 'dead'
		RETURNING `+jobColumns, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, fmt.Errorf("requeue job %d: %w", id, ErrNotDead)
	}
	return job, err
}

// counts returns how many jobs have each status.
func (s *store) counts(ctx context.Context) (map[Status]int, error) {
	rows, err := s.db.Query(ctx, "SELECT status, count(*) FROM jobs GROUP BY status")
	if err != nil {
		return nil, err
	}
	counts := make(map[Status]int)
	var status Status
	var n int
	// ForEachRow scans each row into status and n, then calls the function.
	_, err = pgx.ForEachRow(rows, []any{&status, &n}, func() error {
		counts[status] = n
		return nil
	})
	return counts, err
}

// one runs a query that returns a single job, or pgx.ErrNoRows.
func (s *store) one(ctx context.Context, sql string, args ...any) (Job, error) {
	rows, err := s.db.Query(ctx, sql, args...)
	if err != nil {
		return Job{}, err
	}
	return pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Job])
}

// many runs a query that returns any number of jobs.
func (s *store) many(ctx context.Context, sql string, args ...any) ([]Job, error) {
	rows, err := s.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[Job])
}
