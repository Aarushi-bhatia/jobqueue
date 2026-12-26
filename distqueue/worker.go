package distqueue

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/Aarushi-bhatia/jobqueue-demo/queue"
)

const (
	// popWait is how long a worker waits on Redis before checking whether it
	// should shut down.
	popWait = time.Second
	// errorPause stops workers from retrying in a tight loop while Redis or
	// PostgreSQL is down.
	errorPause = time.Second
	// recordTimeout limits how long saving a result may take, so that a database
	// that hangs cannot block shutdown forever.
	recordTimeout = 5 * time.Second
)

// Work runs n workers and blocks until ctx is cancelled and the jobs already
// running have finished. Unlike queue.Pool it does not stop when the queue is
// empty, because another process may add jobs at any time.
//
// The handlers are the same ones the in-memory queue uses.
func (q *Queue) Work(ctx context.Context, n int, handlers *queue.Registry) error {
	if n < 1 {
		return fmt.Errorf("work: %d workers: %w", n, queue.ErrInvalidWorkers)
	}
	var wg sync.WaitGroup
	wg.Go(func() { q.sweepLoop(ctx) })
	for id := 1; id <= n; id++ {
		w := &worker{id: id, queue: q, handlers: handlers, logger: q.logger}
		wg.Go(func() { w.run(ctx) })
	}
	wg.Wait()
	return nil
}

// sweepLoop sweeps once at the start and then every SweepEvery.
func (q *Queue) sweepLoop(ctx context.Context) {
	for ctx.Err() == nil {
		// An error caused by shutting down is not worth reporting.
		if err := q.sweep(ctx); err != nil && ctx.Err() == nil {
			q.logger.Print(err)
		}
		pause(ctx, q.cfg.SweepEvery)
	}
}

// pause sleeps for d, or less if ctx is cancelled meanwhile.
func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// worker runs jobs one at a time in its own goroutine.
type worker struct {
	id       int
	queue    *Queue
	handlers *queue.Registry
	logger   *log.Logger
}

// run processes jobs until ctx is cancelled. As in the in-memory queue, ctx is
// only checked between jobs, so a running job is never abandoned.
func (w *worker) run(ctx context.Context) {
	for ctx.Err() == nil {
		job, err := w.queue.next(ctx, popWait)
		switch {
		case err == nil:
			w.process(ctx, job)
		case errors.Is(err, errLineEmpty), errors.Is(err, ErrNotClaimable):
			// Nothing to do right now. Ask again.
		case ctx.Err() != nil:
			// Shutting down interrupted the wait. The loop ends.
		default:
			w.logf("ERROR  cannot get a job: %v", err)
			pause(ctx, errorPause)
		}
	}
}

// process runs one job and records the result.
func (w *worker) process(ctx context.Context, job Job) {
	// From here on a shutdown must not interrupt us: neither the job nor saving
	// its result.
	ctx = context.WithoutCancel(ctx)
	label := fmt.Sprintf("job #%-3d %-15s %-6s attempt %d/%d",
		job.ID, job.Name, job.Priority, job.Attempts, job.MaxAttempts)

	w.logf("START  %s", label)
	handleErr := w.handle(ctx, job)

	recordCtx, cancel := context.WithTimeout(ctx, recordTimeout)
	defer cancel()

	// If saving the result fails, the job stays "running" until its lease runs
	// out, and then a sweep hands it to another worker.
	if handleErr == nil {
		if err := w.queue.store.complete(recordCtx, job); err != nil {
			w.logf("ERROR  %s: %v", label, err)
			return
		}
		w.logf("DONE   %s", label)
		return
	}

	delay := w.queue.retryDelay(job.Attempts)
	failed, err := w.queue.store.fail(recordCtx, job, handleErr.Error(), delay)
	if err != nil {
		w.logf("ERROR  %s: %v", label, err)
		return
	}
	if failed.Status == StatusDead {
		w.logf("DEAD   %s: %v (moved to dead letters)", label, handleErr)
	} else {
		w.logf("RETRY  %s: %v (again in %v)", label, handleErr, delay)
	}
}

// handle finds the job's handler and runs it, for at most JobTimeout.
func (w *worker) handle(ctx context.Context, job Job) (err error) {
	h, err := w.handlers.Lookup(job.Name)
	if err != nil {
		return err
	}

	// One buggy handler must not bring down the whole process, so a panic
	// becomes an ordinary failed attempt.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()

	ctx, cancel := context.WithTimeout(ctx, w.queue.cfg.JobTimeout)
	defer cancel()

	// Handlers are written for the in-memory queue's Job, so convert to that.
	return h.Handle(ctx, &queue.Job{
		ID:         int(job.ID),
		Name:       job.Name,
		MaxRetries: job.MaxAttempts,
		Status:     queue.StatusRunning,
		Attempts:   job.Attempts,
	})
}

// logf writes one log line that starts with the worker's number.
func (w *worker) logf(format string, args ...any) {
	w.logger.Printf("[worker %d] %s", w.id, fmt.Sprintf(format, args...))
}
