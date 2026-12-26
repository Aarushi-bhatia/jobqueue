package queue_test

import (
	"context"
	"errors"
	"io"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Aarushi-bhatia/jobqueue-demo/queue"
)

// testTimeout stops a broken test from hanging; passing tests never wait for it.
const testTimeout = 5 * time.Second

// newPool builds a pool whose only handler, h, runs jobs called "job".
func newPool(t *testing.T, workers int, q *queue.Queue, h queue.Handler, out io.Writer) *queue.Pool {
	t.Helper()
	r := queue.NewRegistry()
	if err := r.Register("job", h); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	p, err := queue.NewPool(workers, q, r, log.New(out, "", 0))
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	return p
}

// addJobs adds n jobs with the given name.
func addJobs(t *testing.T, q *queue.Queue, n int, name string, maxRetries int) {
	t.Helper()
	for range n {
		if _, err := q.Add(name, maxRetries); err != nil {
			t.Fatalf("Add(%q) error = %v", name, err)
		}
	}
}

func TestNewPoolInvalidWorkers(t *testing.T) {
	for _, n := range []int{0, -1} {
		_, err := queue.NewPool(n, queue.New(), queue.NewRegistry(), log.New(io.Discard, "", 0))
		if !errors.Is(err, queue.ErrInvalidWorkers) {
			t.Errorf("NewPool(%d) error = %v, want ErrInvalidWorkers", n, err)
		}
	}
}

// One worker and one job, so each case shows a single job's whole life.
func TestWorkerOutcomes(t *testing.T) {
	errBoom := errors.New("boom")

	tests := []struct {
		name         string
		jobName      string
		handler      handlerFunc
		wantStatus   queue.Status
		wantAttempts int
		wantLog      string
	}{
		{
			name:         "success",
			jobName:      "job",
			handler:      succeed,
			wantStatus:   queue.StatusDone,
			wantAttempts: 1,
			wantLog:      "DONE",
		},
		{
			name:    "fails once then succeeds",
			jobName: "job",
			handler: func(_ context.Context, job *queue.Job) error {
				if job.Attempts == 1 {
					return errBoom
				}
				return nil
			},
			wantStatus:   queue.StatusDone,
			wantAttempts: 2,
			wantLog:      "RETRY",
		},
		{
			name:         "always fails",
			jobName:      "job",
			handler:      func(context.Context, *queue.Job) error { return errBoom },
			wantStatus:   queue.StatusFailed,
			wantAttempts: 3,
			wantLog:      "boom (no retries left)",
		},
		{
			name:         "handler panics",
			jobName:      "job",
			handler:      func(context.Context, *queue.Job) error { panic("oh no") },
			wantStatus:   queue.StatusFailed,
			wantAttempts: 3,
			wantLog:      "handler panicked: oh no",
		},
		{
			name:         "no handler registered",
			jobName:      "unknown",
			handler:      succeed,
			wantStatus:   queue.StatusFailed,
			wantAttempts: 3,
			wantLog:      `job name "unknown": no handler registered`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := queue.New()
			job, err := q.Add(tt.jobName, 3)
			if err != nil {
				t.Fatalf("Add() error = %v", err)
			}

			var out strings.Builder
			newPool(t, 1, q, tt.handler, &out).Run(t.Context())

			if job.Status != tt.wantStatus || job.Attempts != tt.wantAttempts {
				t.Errorf("job = %+v, want Status %q, Attempts %d", job, tt.wantStatus, tt.wantAttempts)
			}
			if !strings.Contains(out.String(), tt.wantLog) {
				t.Errorf("log does not contain %q:\n%s", tt.wantLog, out.String())
			}
		})
	}
}

// Every job fails its first attempt, so 100 jobs must run exactly 200 times.
// One more would mean two workers grabbed the same job; one fewer, a lost job.
func TestPoolRunsEveryAttemptOnce(t *testing.T) {
	const jobs = 100
	q := queue.New()
	addJobs(t, q, jobs, "job", 2)

	var runs atomic.Int64 // a counter goroutines can safely share
	h := handlerFunc(func(_ context.Context, job *queue.Job) error {
		runs.Add(1)
		if job.Attempts == 1 {
			return errors.New("first attempt always fails")
		}
		return nil
	})
	newPool(t, 8, q, h, io.Discard).Run(t.Context())

	if got := runs.Load(); got != 2*jobs {
		t.Errorf("handler ran %d times, want %d", got, 2*jobs)
	}
	if got, want := q.Stats(), (queue.Stats{Done: jobs}); got != want {
		t.Errorf("Stats() = %+v, want %+v", got, want)
	}
}

// Each handler waits until all three are running, which can only happen if
// the workers really work at the same time.
func TestPoolRunsJobsConcurrently(t *testing.T) {
	const workers = 3
	q := queue.New()
	addJobs(t, q, workers, "job", 1)

	var together sync.WaitGroup
	together.Add(workers)
	h := handlerFunc(func(context.Context, *queue.Job) error {
		together.Done()
		allRunning := make(chan struct{})
		go func() {
			together.Wait()
			close(allRunning)
		}()
		select {
		case <-allRunning:
			return nil
		case <-time.After(testTimeout):
			return errors.New("other workers never started")
		}
	})
	newPool(t, workers, q, h, io.Discard).Run(t.Context())

	if got, want := q.Stats(), (queue.Stats{Done: workers}); got != want {
		t.Errorf("Stats() = %+v, want %+v", got, want)
	}
}

// A worker must not leave just because the queue looks empty: while a job is
// running, more work can still appear. Here job 1 adds job 2 after the other
// worker has gone idle, then waits for it, so only that idle worker can help.
func TestIdleWorkerWaitsForMoreWork(t *testing.T) {
	q := queue.New()
	addJobs(t, q, 1, "job", 1)

	secondRan := make(chan struct{})
	h := handlerFunc(func(_ context.Context, job *queue.Job) error {
		if job.ID == 2 {
			close(secondRan)
			return nil
		}
		time.Sleep(50 * time.Millisecond) // let the other worker find the queue empty
		if _, err := q.Add("job", 1); err != nil {
			return err
		}
		select {
		case <-secondRan:
			return nil
		case <-time.After(testTimeout):
			return errors.New("the idle worker had already left")
		}
	})
	newPool(t, 2, q, h, io.Discard).Run(t.Context())

	if got, want := q.Stats(), (queue.Stats{Done: 2}); got != want {
		t.Errorf("Stats() = %+v, want %+v", got, want)
	}
}

func TestShutdownFinishesRunningJobs(t *testing.T) {
	q := queue.New()
	addJobs(t, q, 5, "job", 1)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{}, 5)
	release := make(chan struct{})
	h := handlerFunc(func(ctx context.Context, _ *queue.Job) error {
		started <- struct{}{}
		<-release
		return ctx.Err() // must still be nil: running jobs do not see the shutdown
	})

	p := newPool(t, 2, q, h, io.Discard)
	stopped := make(chan struct{})
	go func() {
		p.Run(ctx)
		close(stopped)
	}()

	// Both workers are mid-job when the shutdown arrives.
	<-started
	<-started
	cancel()

	select {
	case <-stopped:
		t.Fatal("Run() returned while jobs were still running")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopped:
	case <-time.After(testTimeout):
		t.Fatal("Run() did not return after running jobs finished")
	}

	if got, want := q.Stats(), (queue.Stats{Done: 2, Pending: 3}); got != want {
		t.Errorf("Stats() = %+v, want %+v", got, want)
	}
}
