package queue_test

import (
	"errors"
	"testing"

	"github.com/Aarushi-bhatia/jobqueue-demo/queue"
)

func TestAdd(t *testing.T) {
	// TODO:
	//   - adding a valid job returns it with ID 1, the given name/MaxRetries, StatusPending
	//   - a second Add gets ID 2
	//   - table-driven invalid cases: empty name, maxRetries 0, maxRetries -1
	//     → nil job and errors.Is(err, queue.ErrInvalidJob)
	//   - an invalid Add must NOT use up an ID: the next valid Add still gets the next number
	q := queue.New()

	job, err := q.Add("send-email", 3)
	if err != nil {
		t.Fatalf("Add() error = %v, want nil", err)
	}
	if job.ID != 1 || job.Name != "send-email" || job.MaxRetries != 3 || job.Status != queue.StatusPending {
		t.Errorf("Add() = %+v, want ID 1, Name send-email, MaxRetries 3, Status pending", job)
	}

	second, err := q.Add("generate-report", 1)
	if err != nil {
		t.Fatalf("second Add() error = %v, want nil", err)
	}
	if second.ID != 2 {
		t.Errorf("second Add() ID = %d, want 2", second.ID)
	}

	invalid := []struct {
		name       string
		jobName    string
		maxRetries int
	}{
		{name: "empty name", jobName: "", maxRetries: 3},
		{name: "zero retries", jobName: "cleanup", maxRetries: 0},
		{name: "negative retries", jobName: "cleanup", maxRetries: -1},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			job, err := q.Add(tt.jobName, tt.maxRetries)
			if !errors.Is(err, queue.ErrInvalidJob) {
				t.Errorf("Add(%q, %d) error = %v, want ErrInvalidJob", tt.jobName, tt.maxRetries, err)
			}
			if job != nil {
				t.Errorf("Add(%q, %d) job = %+v, want nil", tt.jobName, tt.maxRetries, job)
			}
		})
	}

	// The three invalid Adds above must not have used up IDs 3, 4 and 5.
	third, err := q.Add("data-backup", 2)
	if err != nil {
		t.Fatalf("third Add() error = %v, want nil", err)
	}
	if third.ID != 3 {
		t.Errorf("Add() after invalid Adds: ID = %d, want 3", third.ID)
	}
}

func TestGet(t *testing.T) {
	// TODO:
	//   - Get on an ID you added returns that same job (compare the pointers with ==)
	//   - Get on a missing ID returns nil and errors.Is(err, queue.ErrJobNotFound)
	//   - Get on an empty queue also returns ErrJobNotFound
	q := queue.New()

	if _, err := q.Get(1); !errors.Is(err, queue.ErrJobNotFound) {
		t.Errorf("Get(1) on empty queue error = %v, want ErrJobNotFound", err)
	}

	added, err := q.Add("send-email", 3)
	if err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	got, err := q.Get(added.ID)
	if err != nil {
		t.Fatalf("Get(%d) error = %v, want nil", added.ID, err)
	}
	if got != added {
		t.Errorf("Get(%d) returned a different *Job than Add", added.ID)
	}

	missing, err := q.Get(99)
	if !errors.Is(err, queue.ErrJobNotFound) {
		t.Errorf("Get(99) error = %v, want ErrJobNotFound", err)
	}
	if missing != nil {
		t.Errorf("Get(99) job = %+v, want nil", missing)
	}
}

func TestNext(t *testing.T) {
	// TODO:
	//   - Next on an empty queue → nil and errors.Is(err, queue.ErrNoPendingJobs)
	//   - add 3 jobs; Next returns them in order 1, 2, 3, each with StatusRunning, Attempts 1
	//   - a 4th Next → ErrNoPendingJobs
	//   - the job Next returned is the SAME job Get returns (change via one, see via the other)
	q := queue.New()

	if _, err := q.Next(); !errors.Is(err, queue.ErrNoPendingJobs) {
		t.Errorf("Next() on empty queue error = %v, want ErrNoPendingJobs", err)
	}

	for _, name := range []string{"send-email", "generate-report", "data-backup"} {
		if _, err := q.Add(name, 3); err != nil {
			t.Fatalf("Add(%q) error = %v", name, err)
		}
	}

	for wantID := 1; wantID <= 3; wantID++ {
		job, err := q.Next()
		if err != nil {
			t.Fatalf("Next() #%d error = %v, want nil", wantID, err)
		}
		if job.ID != wantID {
			t.Errorf("Next() #%d ID = %d, want %d", wantID, job.ID, wantID)
		}
		if job.Status != queue.StatusRunning || job.Attempts != 1 {
			t.Errorf("Next() #%d = %+v, want Status running, Attempts 1", wantID, job)
		}
	}

	if _, err := q.Next(); !errors.Is(err, queue.ErrNoPendingJobs) {
		t.Errorf("Next() after all jobs started: error = %v, want ErrNoPendingJobs", err)
	}

	// Next and Get must hand out the same job, not copies.
	fromGet, err := q.Get(1)
	if err != nil {
		t.Fatalf("Get(1) error = %v", err)
	}
	if err := fromGet.Complete(); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	again, err := q.Get(1)
	if err != nil {
		t.Fatalf("Get(1) error = %v", err)
	}
	if again.Status != queue.StatusDone {
		t.Errorf("after Complete via one pointer, Get(1).Status = %q, want %q", again.Status, queue.StatusDone)
	}
}

func TestNextRetries(t *testing.T) {
	q := queue.New()
	if _, err := q.Add("flaky", 2); err != nil {
		t.Fatalf("Add() error = %v", err)
	}

	// Attempt 1 fails...
	first, err := q.Next()
	if err != nil {
		t.Fatalf("Next() attempt 1 error = %v", err)
	}
	if err := first.Fail(); err != nil {
		t.Fatalf("Fail() attempt 1 error = %v", err)
	}

	// ...so the same job comes back for attempt 2.
	second, err := q.Next()
	if err != nil {
		t.Fatalf("Next() attempt 2 error = %v, want the failed job again", err)
	}
	if second != first {
		t.Errorf("Next() attempt 2 returned job %d, want the same job %d", second.ID, first.ID)
	}
	if second.Attempts != 2 || second.Status != queue.StatusRunning {
		t.Errorf("attempt 2: %+v, want Attempts 2, Status running", second)
	}

	// Attempt 2 fails too: no retries left, so nothing is ready.
	if err := second.Fail(); err != nil {
		t.Fatalf("Fail() attempt 2 error = %v", err)
	}
	if _, err := q.Next(); !errors.Is(err, queue.ErrNoPendingJobs) {
		t.Errorf("Next() after retries exhausted: error = %v, want ErrNoPendingJobs", err)
	}
	if second.Status != queue.StatusFailed {
		t.Errorf("exhausted job Status = %q, want %q", second.Status, queue.StatusFailed)
	}
}

func TestNextRetryKeepsPlace(t *testing.T) {
	q := queue.New()
	for _, name := range []string{"first", "second"} {
		if _, err := q.Add(name, 3); err != nil {
			t.Fatalf("Add(%q) error = %v", name, err)
		}
	}

	job1, err := q.Next()
	if err != nil {
		t.Fatalf("Next() error = %v", err)
	}
	if err := job1.Fail(); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}

	// Option A, "retry in place": failed job 1 is ahead of pending job 2.
	got, err := q.Next()
	if err != nil {
		t.Fatalf("Next() error = %v", err)
	}
	if got.ID != 1 {
		t.Errorf("Next() after job 1 failed returned job %d, want job 1 (retry keeps its place)", got.ID)
	}
}

func TestStats(t *testing.T) {
	q := queue.New()
	if !q.Stats().Finished() {
		t.Error("empty queue: Finished() = false, want true")
	}

	// Next always takes the oldest ready job, so each job is added only when
	// it is its turn.
	start := func(maxRetries int) *queue.Job {
		t.Helper()
		if _, err := q.Add("job", maxRetries); err != nil {
			t.Fatalf("Add() error = %v", err)
		}
		job, err := q.Next()
		if err != nil {
			t.Fatalf("Next() error = %v", err)
		}
		return job
	}

	if err := q.Complete(start(1)); err != nil {
		t.Fatalf("Complete() error = %v", err)
	}
	if err := q.Fail(start(1)); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}
	if got, want := q.Stats(), (queue.Stats{Done: 1, Failed: 1}); got != want {
		t.Errorf("Stats() = %+v, want %+v", got, want)
	}
	if !q.Stats().Finished() {
		t.Error("all jobs done or failed for good: Finished() = false, want true")
	}

	start(1) // left running
	if err := q.Fail(start(2)); err != nil {
		t.Fatalf("Fail() error = %v", err)
	}
	if _, err := q.Add("job", 1); err != nil {
		t.Fatalf("Add() error = %v", err)
	}
	want := queue.Stats{Pending: 1, Running: 1, Retrying: 1, Done: 1, Failed: 1}
	if got := q.Stats(); got != want {
		t.Errorf("Stats() = %+v, want %+v", got, want)
	}
	if q.Stats().Finished() {
		t.Error("work remaining: Finished() = true, want false")
	}
}

func TestCompleteAndFailRefuseJobNotRunning(t *testing.T) {
	q := queue.New()
	job, err := q.Add("job", 1)
	if err != nil {
		t.Fatalf("Add() error = %v", err)
	}
	if err := q.Complete(job); !errors.Is(err, queue.ErrNotRunning) {
		t.Errorf("Complete() on pending job error = %v, want ErrNotRunning", err)
	}
	if err := q.Fail(job); !errors.Is(err, queue.ErrNotRunning) {
		t.Errorf("Fail() on pending job error = %v, want ErrNotRunning", err)
	}
}
