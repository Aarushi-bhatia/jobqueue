// Package queue implements an in-memory job queue.
package queue

import (
	"errors"
	"fmt"
)

// Errors returned when a job operation is not allowed.
// Check for them with errors.Is.
var (
	ErrAlreadyRunning = errors.New("job is already running")
	ErrAlreadyDone    = errors.New("job is already done")
	ErrNoRetriesLeft  = errors.New("no retries left")
	ErrNotRunning     = errors.New("job is not running")
	ErrJobNotFound    = errors.New("job not found")
)

// Job is a unit of work tracked by the queue.
type Job struct {
	ID         int
	Name       string
	MaxRetries int
	Status     Status
	Attempts   int
}

// Describe returns a human-readable summary of the job.
func (j *Job) Describe() string {
	return fmt.Sprintf("Job #%d, %q [%s] (attempt %d of %d)", j.ID, j.Name, j.Status, j.Attempts, j.MaxRetries)
}

// CanRetry reports whether the job has attempts left.
func (j *Job) CanRetry() bool {
	return j.Attempts < j.MaxRetries
}

// Start moves the job to running and counts an attempt.
// It returns ErrAlreadyRunning, ErrAlreadyDone or ErrNoRetriesLeft,
// without changing the job, if the job cannot be started.
func (j *Job) Start() error {
	if j.Status == StatusRunning {
		return ErrAlreadyRunning
	}
	if j.Status == StatusDone {
		return ErrAlreadyDone
	}
	if !j.CanRetry() {
		return ErrNoRetriesLeft
	}
	j.Status = StatusRunning
	j.Attempts++
	return nil
}

// Complete marks a running job as done.
// It returns an error wrapping ErrNotRunning if the job is not running.
func (j *Job) Complete() error {
	if j.Status != StatusRunning {
		return fmt.Errorf("complete job %d (status %s): %w", j.ID, j.Status, ErrNotRunning)
	}
	j.Status = StatusDone
	return nil
}

// Fail marks a running job as failed. If it has retries left, Ready reports
// true and the queue will hand it out again.
// It returns an error wrapping ErrNotRunning if the job is not running.
func (j *Job) Fail() error {
	// TODO: same shape as Complete: refuse (wrapped ErrNotRunning) unless running,
	// otherwise set StatusFailed. Currently it fails jobs in any status.
	if j.Status != StatusRunning {
		return fmt.Errorf("fail job %d (status %s): %w", j.ID, j.Status, ErrNotRunning)
	}
	j.Status = StatusFailed
	return nil
}

// Ready reports whether the job can be started now: it is pending,
// or it failed and has retries left.
func (j *Job) Ready() bool {
	// TODO: one return statement using ||, && and CanRetry().
	return j.Status == StatusPending || (j.Status == StatusFailed && j.CanRetry())
}
