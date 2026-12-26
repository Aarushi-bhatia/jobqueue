package queue_test // external test package: sees only what package queue exports

import (
	"errors"
	"testing"

	"github.com/Aarushi-bhatia/jobqueue-demo/queue"
)

// TODO: port your TestStart, TestComplete and the CanRetry cases from
// exercises/04-pointers and exercises/05-errors.
// Everything from the package now needs the queue. prefix:
//   Job{...}           → queue.Job{...}
//   StatusRunning      → queue.StatusRunning
//   ErrAlreadyRunning  → queue.ErrAlreadyRunning
//
// (TestFindJob stays behind: findJob comes back later as a Queue method.)

func TestStart(t *testing.T) {
	tests := []struct {
		name         string
		job          queue.Job
		wantErr      error
		wantStatus   queue.Status
		wantAttempts int
	}{
		// TODO: paste and convert your cases
		{
			name:         "pending job starts fine",
			job:          queue.Job{ID: 1, Name: "send-email", MaxRetries: 3, Status: queue.StatusPending, Attempts: 0},
			wantErr:      nil,
			wantStatus:   queue.StatusRunning,
			wantAttempts: 1,
		},
		{
			name:         "failed job with retries left starts again",
			job:          queue.Job{ID: 2, Name: "generate-report", MaxRetries: 3, Status: queue.StatusFailed, Attempts: 1},
			wantErr:      nil,
			wantStatus:   queue.StatusRunning,
			wantAttempts: 2,
		},
		{
			name:         "already running",
			job:          queue.Job{ID: 3, Name: "data-backup", MaxRetries: 3, Status: queue.StatusRunning, Attempts: 1},
			wantErr:      queue.ErrAlreadyRunning,
			wantStatus:   queue.StatusRunning,
			wantAttempts: 1,
		},
		{
			name:         "already done",
			job:          queue.Job{ID: 4, Name: "cleanup", MaxRetries: 3, Status: queue.StatusDone, Attempts: 3},
			wantErr:      queue.ErrAlreadyDone,
			wantStatus:   queue.StatusDone,
			wantAttempts: 3,
		},
		{
			name:         "failed job no retries left",
			job:          queue.Job{ID: 5, Name: "archive", MaxRetries: 2, Status: queue.StatusFailed, Attempts: 2},
			wantErr:      queue.ErrNoRetriesLeft,
			wantStatus:   queue.StatusFailed,
			wantAttempts: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := tt.job
			err := job.Start()

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Start() error = %v, want %v", err, tt.wantErr)
			}
			if job.Status != tt.wantStatus {
				t.Errorf("Status = %q, want %q", job.Status, tt.wantStatus)
			}
			if job.Attempts != tt.wantAttempts {
				t.Errorf("Attempts = %d, want %d", job.Attempts, tt.wantAttempts)
			}
		})
	}
}

func TestComplete(t *testing.T) {
	// TODO: two cases (table-driven or two plain checks, your choice):
	//   - running job → no error, status becomes done
	//   - pending job → errors.Is(err, ErrNotRunning) is true, status unchanged
	runningJob := queue.Job{ID: 1, Name: "send-email", MaxRetries: 3, Status: queue.StatusRunning, Attempts: 1}
	err := runningJob.Complete()
	if err != nil {
		t.Fatalf("Complete() error = %v, want nil", err)
	}
	if runningJob.Status != queue.StatusDone {
		t.Errorf("Status = %q, want %q", runningJob.Status, queue.StatusDone)
	}

	pendingJob := queue.Job{ID: 2, Name: "generate-report", MaxRetries: 3, Status: queue.StatusPending, Attempts: 0}
	err = pendingJob.Complete()
	if !errors.Is(err, queue.ErrNotRunning) {
		t.Fatalf("Complete() error = %v, want ErrNotRunning", err)
	}
	if pendingJob.Status != queue.StatusPending {
		t.Errorf("Status = %q, want %q", pendingJob.Status, queue.StatusPending)
	}
}

func TestCanRetry(t *testing.T) {
	tests := []struct {
		name string
		job  queue.Job
		want bool
	}{
		// TODO: add cases:
		//   - no attempts yet
		//   - attempts below MaxRetries
		//   - attempts equal to MaxRetries
		//   - MaxRetries of 0

		{
			name: "no attempts yet",
			job:  queue.Job{ID: 1, Name: "send-email", MaxRetries: 3, Status: queue.StatusPending, Attempts: 0},
			want: true,
		},
		{
			name: "attempts below MaxRetries",
			job:  queue.Job{ID: 2, Name: "generate-report", MaxRetries: 3, Status: queue.StatusRunning, Attempts: 2},
			want: true,
		},
		{
			name: "attempts equal to MaxRetries",
			job:  queue.Job{ID: 3, Name: "data-backup", MaxRetries: 3, Status: queue.StatusFailed, Attempts: 3},
			want: false,
		},
		{
			name: "MaxRetries of 0",
			job:  queue.Job{ID: 4, Name: "no-retries", MaxRetries: 0, Status: queue.StatusPending, Attempts: 0},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.job.CanRetry(); got != tt.want {
				t.Errorf("%+v.CanRetry() = %v, want %v", tt.job, got, tt.want)
			}
		})
	}
}

func TestFail(t *testing.T) {
	tests := []struct {
		name       string
		status     queue.Status
		wantErr    error
		wantStatus queue.Status
	}{
		{name: "running job fails", status: queue.StatusRunning, wantErr: nil, wantStatus: queue.StatusFailed},
		{name: "pending job refuses", status: queue.StatusPending, wantErr: queue.ErrNotRunning, wantStatus: queue.StatusPending},
		{name: "done job refuses", status: queue.StatusDone, wantErr: queue.ErrNotRunning, wantStatus: queue.StatusDone},
		{name: "failed job refuses", status: queue.StatusFailed, wantErr: queue.ErrNotRunning, wantStatus: queue.StatusFailed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := queue.Job{ID: 1, Name: "send-email", MaxRetries: 3, Status: tt.status, Attempts: 1}
			err := job.Fail()

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Fail() error = %v, want %v", err, tt.wantErr)
			}
			if job.Status != tt.wantStatus {
				t.Errorf("Status = %q, want %q", job.Status, tt.wantStatus)
			}
		})
	}
}

func TestReady(t *testing.T) {
	tests := []struct {
		name     string
		status   queue.Status
		attempts int
		want     bool
	}{
		{name: "pending", status: queue.StatusPending, attempts: 0, want: true},
		{name: "failed with retries left", status: queue.StatusFailed, attempts: 1, want: true},
		{name: "failed with no retries left", status: queue.StatusFailed, attempts: 2, want: false},
		{name: "running", status: queue.StatusRunning, attempts: 1, want: false},
		{name: "done", status: queue.StatusDone, attempts: 1, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := queue.Job{ID: 1, Name: "send-email", MaxRetries: 2, Status: tt.status, Attempts: tt.attempts}
			if got := job.Ready(); got != tt.want {
				t.Errorf("Ready() with Status %q, Attempts %d/%d = %v, want %v",
					tt.status, tt.attempts, job.MaxRetries, got, tt.want)
			}
		})
	}
}
