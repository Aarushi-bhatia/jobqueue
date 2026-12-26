package queue

import (
	"errors"
	"fmt"
	"sync"
)

// Errors returned by Queue methods. Check for them with errors.Is.
var (
	ErrInvalidJob    = errors.New("invalid job")
	ErrNoPendingJobs = errors.New("no pending jobs")
)

// Queue holds jobs and hands out pending ones in the order they were added.
// Create one with New.
//
// A Queue is safe for concurrent use. One mutex guards the job list and also
// the changing fields (Status, Attempts) of every job in it, so while workers
// are running, change jobs only through Next, Complete and Fail, and read
// progress with Stats, rather than touching a *Job directly.
//
// A lock per job would allow more to happen in parallel, but Next has to look
// at many jobs in one step anyway, and one lock is easier to get right.
type Queue struct {
	mu     sync.Mutex // guards everything below
	jobs   []*Job     // pointers, so jobs stay put when append grows the slice
	nextID int        // ID given to the next added job
}

// New returns an empty Queue whose first job will get ID 1.
func New() *Queue {
	// TODO: return a pointer to a Queue with nextID set to 1.
	q := &Queue{
		jobs:   []*Job{},
		nextID: 1,
	}
	return q
}

// Add creates a pending job with the next ID, stores it and returns it.
// It returns an error wrapping ErrInvalidJob if name is empty or maxRetries < 1.
func (q *Queue) Add(name string, maxRetries int) (*Job, error) {
	// TODO:
	//   1. validate name and maxRetries → return nil and a wrapped ErrInvalidJob
	//      (use fmt.Errorf with %w and say WHAT was wrong; add "fmt" to the imports)
	//   2. build a *Job with ID q.nextID, the name, maxRetries and StatusPending
	//   3. append it to q.jobs and increment q.nextID
	//   4. return the job
	if name == "" {
		return nil, fmt.Errorf("add job: name is empty: %w", ErrInvalidJob)
	}
	if maxRetries < 1 {
		return nil, fmt.Errorf("add job %q: maxRetries is %d, must be at least 1: %w", name, maxRetries, ErrInvalidJob)
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	job := &Job{
		ID:         q.nextID,
		Name:       name,
		MaxRetries: maxRetries,
		Status:     StatusPending,
	}
	q.jobs = append(q.jobs, job)
	q.nextID++
	return job, nil
}

// Get returns the job with the given ID.
// It returns an error wrapping ErrJobNotFound if there is no such job.
func (q *Queue) Get(id int) (*Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	// TODO: loop over q.jobs (same idea as findJob in exercise 5).
	for _, job := range q.jobs {
		if job.ID == id {
			return job, nil
		}
	}
	return nil, fmt.Errorf("get job %d: %w", id, ErrJobNotFound)
}

// Next starts and returns the oldest job that is Ready: pending, or failed
// with retries left. A retried job keeps its original place in line.
// It returns ErrNoPendingJobs if no job is ready.
func (q *Queue) Next() (*Job, error) {
	// Finding a ready job and starting it must be one step. If the lock were
	// released in between, two workers could find the same job.
	q.mu.Lock()
	defer q.mu.Unlock()

	// TODO (task 4): pick jobs using job.Ready() instead of checking for StatusPending.
	// TODO: find the first job whose Status is StatusPending, call Start() on it,
	// and return it. Start returns an error: handle it, don't ignore it.
	for _, job := range q.jobs {
		if !job.Ready() {
			continue
		}
		if err := job.Start(); err != nil {
			return nil, fmt.Errorf("start job %d: %w", job.ID, err)
		}
		return job, nil
	}
	return nil, ErrNoPendingJobs
}

// Complete marks a job handed out by Next as done.
// It returns an error wrapping ErrNotRunning if the job is not running.
func (q *Queue) Complete(job *Job) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	return job.Complete()
}

// Fail marks a job handed out by Next as failed. If it has retries left,
// Next will hand it out again.
// It returns an error wrapping ErrNotRunning if the job is not running.
func (q *Queue) Fail(job *Job) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	return job.Fail()
}

// Stats counts the jobs in a Queue by what will happen to them next.
type Stats struct {
	Pending  int // never started
	Running  int // being worked on right now
	Retrying int // failed, but will be tried again
	Done     int // succeeded
	Failed   int // failed for good: no retries left
}

// Finished reports whether every job is done or failed for good.
func (s Stats) Finished() bool {
	return s.Pending == 0 && s.Running == 0 && s.Retrying == 0
}

// Stats returns the current job counts.
func (q *Queue) Stats() Stats {
	q.mu.Lock()
	defer q.mu.Unlock()

	var s Stats
	for _, job := range q.jobs {
		switch job.Status {
		case StatusPending:
			s.Pending++
		case StatusRunning:
			s.Running++
		case StatusDone:
			s.Done++
		case StatusFailed:
			if job.CanRetry() {
				s.Retrying++
			} else {
				s.Failed++
			}
		}
	}
	return s
}
