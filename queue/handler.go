package queue

import (
	"context"
	"errors"
	"fmt"
)

// Errors returned by Registry methods. Check for them with errors.Is.
var (
	ErrInvalidHandler = errors.New("invalid handler")
	ErrNoHandler      = errors.New("no handler registered")
)

// Handler does the actual work of one kind of job.
//
// It is an interface so the queue never needs to know what the work is: any
// type with this Handle method is a Handler, without declaring it anywhere.
// Returning nil means the job succeeded; returning an error means this attempt
// failed, and the queue decides whether there will be another one.
//
// Several workers may call the same Handler at once, so a Handler that changes
// its own fields must protect them.
type Handler interface {
	Handle(ctx context.Context, job *Job) error
}

// Registry maps job names to the Handlers that run them.
// Create one with NewRegistry.
//
// Register everything before starting workers. After that the map is only
// read, and any number of goroutines may read a map at once, so it needs no lock.
type Registry struct {
	handlers map[string]Handler
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return &Registry{handlers: make(map[string]Handler)}
}

// Register makes h run every job called name. It returns an error wrapping
// ErrInvalidHandler if name is empty, h is nil or name is already registered.
func (r *Registry) Register(name string, h Handler) error {
	if name == "" {
		return fmt.Errorf("register handler: name is empty: %w", ErrInvalidHandler)
	}
	if h == nil {
		return fmt.Errorf("register handler %q: handler is nil: %w", name, ErrInvalidHandler)
	}
	// Silently replacing a handler would hide a copy-paste mistake.
	if _, exists := r.handlers[name]; exists {
		return fmt.Errorf("register handler %q: already registered: %w", name, ErrInvalidHandler)
	}
	r.handlers[name] = h
	return nil
}

// Lookup returns the Handler registered for name.
// It returns an error wrapping ErrNoHandler if there is none.
func (r *Registry) Lookup(name string) (Handler, error) {
	h, ok := r.handlers[name]
	if !ok {
		return nil, fmt.Errorf("job name %q: %w", name, ErrNoHandler)
	}
	return h, nil
}
