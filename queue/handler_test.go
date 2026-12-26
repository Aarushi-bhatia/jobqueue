package queue_test

import (
	"context"
	"errors"
	"testing"

	"github.com/Aarushi-bhatia/jobqueue-demo/queue"
)

// handlerFunc turns a plain function into a queue.Handler, so each test can
// write its handler inline. A method can be defined on any named type, even a
// function type; here the method just calls the function.
type handlerFunc func(ctx context.Context, job *queue.Job) error

func (f handlerFunc) Handle(ctx context.Context, job *queue.Job) error {
	return f(ctx, job)
}

// succeed is a handler that always works.
var succeed = handlerFunc(func(context.Context, *queue.Job) error { return nil })

func TestRegister(t *testing.T) {
	tests := []struct {
		name    string
		jobName string
		handler queue.Handler
		wantErr error
	}{
		{name: "valid", jobName: "resize-image", handler: succeed, wantErr: nil},
		{name: "empty name", jobName: "", handler: succeed, wantErr: queue.ErrInvalidHandler},
		{name: "nil handler", jobName: "resize-image", handler: nil, wantErr: queue.ErrInvalidHandler},
		{name: "duplicate name", jobName: "send-email", handler: succeed, wantErr: queue.ErrInvalidHandler},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := queue.NewRegistry()
			if err := r.Register("send-email", succeed); err != nil {
				t.Fatalf("Register(send-email) error = %v", err)
			}
			if err := r.Register(tt.jobName, tt.handler); !errors.Is(err, tt.wantErr) {
				t.Errorf("Register(%q) error = %v, want %v", tt.jobName, err, tt.wantErr)
			}
		})
	}
}

func TestLookup(t *testing.T) {
	r := queue.NewRegistry()
	if err := r.Register("send-email", succeed); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	h, err := r.Lookup("send-email")
	if err != nil {
		t.Fatalf("Lookup(send-email) error = %v, want nil", err)
	}
	if h == nil {
		t.Error("Lookup(send-email) returned a nil handler")
	}

	if _, err := r.Lookup("unknown"); !errors.Is(err, queue.ErrNoHandler) {
		t.Errorf("Lookup(unknown) error = %v, want ErrNoHandler", err)
	}
}
