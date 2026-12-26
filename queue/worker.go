package queue

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"
)

// idleWait is how long a worker waits before asking an empty queue again.
// Without it, an idle worker would spin and burn a whole CPU core.
const idleWait = 20 * time.Millisecond

// worker takes jobs from the queue and runs them, one at a time.
// Pool creates them; each one runs in its own goroutine.
type worker struct {
	id       int
	queue    *Queue
	handlers *Registry
	logger   *log.Logger // safe to share: log.Logger has its own lock
}

// run processes jobs until every job is finished or ctx is cancelled.
func (w *worker) run(ctx context.Context) {
	// ctx is only checked between jobs. That is what makes shutdown graceful:
	// a cancelled worker takes no new job, but never abandons the current one.
	for ctx.Err() == nil {
		job, err := w.queue.Next()
		if errors.Is(err, ErrNoPendingJobs) {
			// Nothing to start now, but a job another worker is running may
			// still fail and need a retry. Only leave when nothing can come back.
			if w.queue.Stats().Finished() {
				return
			}
			w.waitIdle(ctx)
			continue
		}
		if err != nil {
			w.logf("STOP   cannot get next job: %v", err)
			return
		}
		w.process(ctx, job)
	}
}

// waitIdle pauses for idleWait, or less if ctx is cancelled meanwhile.
func (w *worker) waitIdle(ctx context.Context) {
	// select waits for whichever channel is ready first.
	select {
	case <-ctx.Done():
	case <-time.After(idleWait):
	}
}

// process runs one job and records the result in the queue.
func (w *worker) process(ctx context.Context, job *Job) {
	// Work on a copy from here on. As soon as Fail is called below, another
	// worker may start the retry and change the real job, so reading it
	// for the log line would be a data race. Copying now is safe: the job is
	// running, and only the worker running a job may change it.
	snapshot := *job
	label := fmt.Sprintf("job #%-2d %-15s attempt %d/%d",
		snapshot.ID, snapshot.Name, snapshot.Attempts, snapshot.MaxRetries)

	w.logf("START  %s", label)
	handleErr := w.handle(ctx, &snapshot)

	if handleErr == nil {
		if err := w.queue.Complete(job); err != nil {
			w.logf("ERROR  %s: %v", label, err)
			return
		}
		w.logf("DONE   %s", label)
		return
	}

	if err := w.queue.Fail(job); err != nil {
		w.logf("ERROR  %s: %v", label, err)
		return
	}
	if snapshot.CanRetry() {
		w.logf("RETRY  %s: %v", label, handleErr)
	} else {
		w.logf("FAILED %s: %v (no retries left)", label, handleErr)
	}
}

// handle finds the job's handler and runs it.
func (w *worker) handle(ctx context.Context, job *Job) (err error) {
	h, err := w.handlers.Lookup(job.Name)
	if err != nil {
		return err
	}

	// A panic in any goroutine kills the whole program, so one buggy handler
	// would take every other job down with it. recover turns the panic into an
	// ordinary failed attempt. Setting err works because it is a named result.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()

	// Handlers usually pass ctx to HTTP or database calls, which give up when
	// it is cancelled. We want Ctrl+C to let running jobs finish, so handlers
	// get a ctx that does not pass on the cancellation.
	return h.Handle(context.WithoutCancel(ctx), job)
}

// logf writes one log line that starts with the worker's number.
func (w *worker) logf(format string, args ...any) {
	w.logger.Printf("[worker %d] %s", w.id, fmt.Sprintf(format, args...))
}
