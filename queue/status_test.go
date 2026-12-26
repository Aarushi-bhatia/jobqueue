package queue_test

import (
	"testing"

	"github.com/Aarushi-bhatia/jobqueue-demo/queue"
)

func TestStatusValid(t *testing.T) {
	tests := []struct {
		status queue.Status
		want   bool
	}{
		{status: queue.StatusPending, want: true},
		{status: queue.StatusRunning, want: true},
		{status: queue.StatusDone, want: true},
		{status: queue.StatusFailed, want: true},
		{status: "", want: false},        // zero value of Status
		{status: "banana", want: false},  // untyped literal converts to Status
		{status: "RUNNING", want: false}, // statuses are case-sensitive
	}

	for _, tt := range tests {
		t.Run(string(tt.status), func(t *testing.T) {
			if got := tt.status.Valid(); got != tt.want {
				t.Errorf("Status(%q).Valid() = %v, want %v", tt.status, got, tt.want)
			}
		})
	}
}
