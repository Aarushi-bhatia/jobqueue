package distqueue

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/Aarushi-bhatia/jobqueue-demo/queue"
)

// These tests need a real PostgreSQL and Redis, because the guarantees they
// check come from those programs. Without them the tests are skipped. To run:
//
//	docker compose up -d postgres redis
//	JOBQUEUE_TEST=1 go test -race ./...

// testTimeout stops a broken test from hanging; passing tests never wait for it.
const testTimeout = 15 * time.Second

// handlerFunc turns a plain function into a queue.Handler.
type handlerFunc func(ctx context.Context, job *queue.Job) error

func (f handlerFunc) Handle(ctx context.Context, job *queue.Job) error { return f(ctx, job) }

// testCount keeps names unique when parallel tests read the same clock time.
var testCount atomic.Int64

// newTestQueue returns a Queue with its own PostgreSQL schema and Redis key, so
// tests cannot disturb each other or the demo's jobs.
func newTestQueue(t *testing.T) *Queue {
	t.Helper()
	if os.Getenv("JOBQUEUE_TEST") == "" {
		t.Skip("set JOBQUEUE_TEST=1 to run tests that need PostgreSQL and Redis")
	}
	ctx := context.Background()
	name := fmt.Sprintf("test_%d_%d", time.Now().UnixNano(), testCount.Add(1))

	dbCfg, err := pgxpool.ParseConfig("postgres://jobqueue:jobqueue@localhost:55432/jobqueue")
	if err != nil {
		t.Fatalf("ParseConfig() error = %v", err)
	}
	dbCfg.ConnConfig.RuntimeParams["search_path"] = name
	db, err := pgxpool.NewWithConfig(ctx, dbCfg)
	if err != nil {
		t.Fatalf("connect to PostgreSQL: %v", err)
	}
	t.Cleanup(db.Close)
	if _, err := db.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:56379"})
	t.Cleanup(func() {
		if _, err := db.Exec(ctx, "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Errorf("drop schema: %v", err)
		}
		if err := rdb.Del(ctx, name).Err(); err != nil {
			t.Errorf("delete Redis key: %v", err)
		}
		rdb.Close()
	})

	cfg := Config{
		RedisKey:   name,
		JobTimeout: 500 * time.Millisecond,
		Lease:      time.Second,
		RetryDelay: 10 * time.Millisecond,
		SweepEvery: 50 * time.Millisecond,
	}
	q, err := New(ctx, cfg, db, rdb, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return q
}

func mustAdd(t *testing.T, q *Queue, p Priority, maxAttempts int) Job {
	t.Helper()
	job, err := q.Add(t.Context(), "job", p, maxAttempts)
	if err != nil {
		t.Fatalf("Add() error = %v", err)
	}
	return job
}

func mustNext(t *testing.T, q *Queue) Job {
	t.Helper()
	job, err := q.next(t.Context(), time.Second)
	if err != nil {
		t.Fatalf("next() error = %v", err)
	}
	return job
}

func getJob(t *testing.T, q *Queue, id int64) Job {
	t.Helper()
	job, err := q.store.one(t.Context(), "SELECT "+jobColumns+" FROM jobs WHERE id = $1", id)
	if err != nil {
		t.Fatalf("get job %d: %v", id, err)
	}
	return job
}

// startWorkers runs n workers in the background. The returned function shuts
// them down and waits for them; it also runs when the test ends.
func startWorkers(t *testing.T, q *Queue, n int, h queue.Handler) (stop func()) {
	t.Helper()
	r := queue.NewRegistry()
	if err := r.Register("job", h); err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := q.Work(ctx, n, r); err != nil {
			t.Errorf("Work() error = %v", err)
		}
	})
	stop = func() { cancel(); wg.Wait() }
	t.Cleanup(stop)
	return stop
}

// waitCounts waits until the queue has exactly the wanted counts.
func waitCounts(t *testing.T, q *Queue, want map[Status]int) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for {
		got, err := q.Counts(t.Context())
		if err != nil {
			t.Fatalf("Counts() error = %v", err)
		}
		if fmt.Sprint(got) == fmt.Sprint(want) { // fmt prints maps in key order
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Counts() = %v, want %v", got, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestAddInvalid(t *testing.T) {
	q := &Queue{} // never reaches a database: validation comes first
	tests := []struct {
		name        string
		jobName     string
		priority    Priority
		maxAttempts int
	}{
		{name: "empty name", jobName: "", priority: Normal, maxAttempts: 1},
		{name: "unknown priority", jobName: "job", priority: 7, maxAttempts: 1},
		{name: "negative priority", jobName: "job", priority: -1, maxAttempts: 1},
		{name: "zero attempts", jobName: "job", priority: Normal, maxAttempts: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := q.Add(t.Context(), tt.jobName, tt.priority, tt.maxAttempts); !errors.Is(err, ErrInvalidJob) {
				t.Errorf("Add() error = %v, want ErrInvalidJob", err)
			}
		})
	}
}

func TestRetryDelay(t *testing.T) {
	q := &Queue{cfg: Config{RetryDelay: time.Second}}
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 1, want: time.Second},
		{attempt: 2, want: 2 * time.Second},
		{attempt: 3, want: 4 * time.Second},
		{attempt: 1000, want: 1024 * time.Second}, // capped, not overflowed
	}
	for _, tt := range tests {
		if got := q.retryDelay(tt.attempt); got != tt.want {
			t.Errorf("retryDelay(%d) = %v, want %v", tt.attempt, got, tt.want)
		}
	}
}

func TestNextOrdersByPriorityThenAge(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t)
	low := mustAdd(t, q, Low, 1)
	normal1 := mustAdd(t, q, Normal, 1)
	high := mustAdd(t, q, High, 1)
	normal2 := mustAdd(t, q, Normal, 1)

	for i, want := range []Job{high, normal1, normal2, low} {
		if got := mustNext(t, q); got.ID != want.ID {
			t.Errorf("next() #%d = job %d (%v), want job %d (%v)", i+1, got.ID, got.Priority, want.ID, want.Priority)
		}
	}
}

// Twenty goroutines claim the same job at once: exactly one may win.
func TestClaimHasOneWinner(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t)
	job := mustAdd(t, q, Normal, 5)

	var wins atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			_, err := q.store.claim(t.Context(), job.ID, time.Minute)
			if err == nil {
				wins.Add(1)
			} else if !errors.Is(err, ErrNotClaimable) {
				t.Errorf("claim() error = %v, want ErrNotClaimable", err)
			}
		})
	}
	wg.Wait()
	if got := wins.Load(); got != 1 {
		t.Errorf("%d goroutines claimed the job, want 1", got)
	}
}

// Two Work calls stand in for two processes. Every job fails once, so 50 jobs
// must run exactly 100 times.
func TestTwoProcessesRunEveryAttemptOnce(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t)
	const jobs = 50
	for range jobs {
		mustAdd(t, q, Normal, 3)
	}
	var runs atomic.Int64
	h := handlerFunc(func(_ context.Context, job *queue.Job) error {
		runs.Add(1)
		if job.Attempts == 1 {
			return errors.New("first attempt always fails")
		}
		return nil
	})
	startWorkers(t, q, 4, h)
	startWorkers(t, q, 4, h)

	waitCounts(t, q, map[Status]int{StatusDone: jobs})
	if got := runs.Load(); got != 2*jobs {
		t.Errorf("handler ran %d times, want %d", got, 2*jobs)
	}
}

func TestFailuresEndInDeadLettersAndCanBeRequeued(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		handler   handlerFunc
		wantError string
	}{
		{
			name:      "error",
			handler:   func(context.Context, *queue.Job) error { return errors.New("boom") },
			wantError: "boom",
		},
		{
			name:      "panic",
			handler:   func(context.Context, *queue.Job) error { panic("oh no") },
			wantError: "handler panicked: oh no",
		},
		{
			name: "too slow",
			handler: func(ctx context.Context, _ *queue.Job) error {
				<-ctx.Done()
				return ctx.Err()
			},
			wantError: context.DeadlineExceeded.Error(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			q := newTestQueue(t)
			job := mustAdd(t, q, Normal, 2)
			stop := startWorkers(t, q, 1, tt.handler)
			waitCounts(t, q, map[Status]int{StatusDead: 1})
			stop()

			dead, err := q.Dead(t.Context())
			if err != nil {
				t.Fatalf("Dead() error = %v", err)
			}
			if len(dead) != 1 || dead[0].Attempts != 2 || dead[0].LastError != tt.wantError {
				t.Errorf("Dead() = %+v, want one job with 2 attempts and error %q", dead, tt.wantError)
			}

			if _, err := q.Requeue(t.Context(), job.ID); err != nil {
				t.Fatalf("Requeue() error = %v", err)
			}
			startWorkers(t, q, 1, handlerFunc(func(context.Context, *queue.Job) error { return nil }))
			waitCounts(t, q, map[Status]int{StatusDone: 1})
		})
	}
}

func TestRequeueRefusesJobNotDead(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t)
	job := mustAdd(t, q, Normal, 1)
	for _, id := range []int64{job.ID, 999} {
		if _, err := q.Requeue(t.Context(), id); !errors.Is(err, ErrNotDead) {
			t.Errorf("Requeue(%d) error = %v, want ErrNotDead", id, err)
		}
	}
}

// A worker claims a job and then dies, which looks like silence to everyone
// else. The job must be recovered, and the dead worker's result must not count
// if it turns out to be alive after all.
func TestAbandonedJobIsRecovered(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t)
	mustAdd(t, q, Normal, 2)
	abandoned := mustNext(t, q) // never completed

	var attempt atomic.Int64
	startWorkers(t, q, 1, handlerFunc(func(_ context.Context, job *queue.Job) error {
		attempt.Store(int64(job.Attempts))
		return nil
	}))
	waitCounts(t, q, map[Status]int{StatusDone: 1})
	if got := attempt.Load(); got != 2 {
		t.Errorf("recovered job ran as attempt %d, want 2", got)
	}

	if err := q.store.complete(t.Context(), abandoned); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("late complete() error = %v, want ErrLeaseLost", err)
	}
	if _, err := q.store.fail(t.Context(), abandoned, "late", 0); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("late fail() error = %v, want ErrLeaseLost", err)
	}
}

// The late result must also be refused while the next attempt is still running,
// when the status alone looks right.
func TestLateResultCannotEndNextAttempt(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t)
	mustAdd(t, q, Normal, 3)
	first := mustNext(t, q)
	time.Sleep(q.cfg.Lease + 100*time.Millisecond)
	if err := q.sweep(t.Context()); err != nil {
		t.Fatalf("sweep() error = %v", err)
	}
	second := mustNext(t, q)

	if err := q.store.complete(t.Context(), first); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("late complete() error = %v, want ErrLeaseLost", err)
	}
	if got := getJob(t, q, second.ID); got.Status != StatusRunning || got.Attempts != 2 {
		t.Errorf("job = %+v, want still running attempt 2", got)
	}
}

func TestJobsSurviveLosingRedis(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t)
	for range 5 {
		mustAdd(t, q, Normal, 1)
	}
	if err := q.line.rdb.Del(t.Context(), q.cfg.RedisKey).Err(); err != nil {
		t.Fatalf("Del() error = %v", err)
	}
	startWorkers(t, q, 2, handlerFunc(func(context.Context, *queue.Job) error { return nil }))
	waitCounts(t, q, map[Status]int{StatusDone: 5})
}

func TestShutdownFinishesRunningJob(t *testing.T) {
	t.Parallel()
	q := newTestQueue(t)
	mustAdd(t, q, Normal, 1)
	mustAdd(t, q, Normal, 1)

	started := make(chan struct{}, 2)
	stop := startWorkers(t, q, 1, handlerFunc(func(ctx context.Context, _ *queue.Job) error {
		started <- struct{}{}
		time.Sleep(200 * time.Millisecond) // shutdown arrives during this
		return ctx.Err()                   // must still be nil
	}))
	<-started
	stop()
	waitCounts(t, q, map[Status]int{StatusDone: 1, StatusPending: 1})
}
