package queue

// Status is the lifecycle state of a Job.
type Status string

// Status values a Job can be in.
const (
	StatusPending Status = "pending"
	StatusRunning Status = "running"
	StatusDone    Status = "done"
	StatusFailed  Status = "failed"
)

// Valid reports whether s is one of the known Status values.
func (s Status) Valid() bool {
	// TODO: use a switch: return true for the four known statuses, false otherwise.
	switch s {
	case StatusPending, StatusRunning, StatusDone, StatusFailed:
		return true
	}
	return false
}
