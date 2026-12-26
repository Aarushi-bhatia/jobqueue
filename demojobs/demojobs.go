// Package demojobs has the pretend handlers that both demo programs run.
package demojobs

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/Aarushi-bhatia/jobqueue-demo/queue"
)

// The three handlers below are different types with different settings, but
// each has a Handle method, so each is a queue.Handler. They only pretend to
// work: they sleep, then sometimes fail. Real ones would pass ctx on to the
// HTTP or database calls they make.

// emailHandler pretends to send an email.
type emailHandler struct {
	failRate float64 // chance of failing, from 0 (never) to 1 (always)
}

// Handle implements queue.Handler.
func (h emailHandler) Handle(_ context.Context, _ *queue.Job) error {
	simulateWork(400 * time.Millisecond)
	if rand.Float64() < h.failRate {
		return errors.New("mail server timed out")
	}
	return nil
}

// imageHandler pretends to resize an image.
type imageHandler struct {
	failRate float64
}

// Handle implements queue.Handler.
func (h imageHandler) Handle(_ context.Context, _ *queue.Job) error {
	simulateWork(700 * time.Millisecond)
	if rand.Float64() < h.failRate {
		return errors.New("ran out of memory")
	}
	return nil
}

// reportHandler pretends to generate a report.
type reportHandler struct {
	failRate float64
}

// Handle implements queue.Handler.
func (h reportHandler) Handle(_ context.Context, _ *queue.Job) error {
	simulateWork(1000 * time.Millisecond)
	if rand.Float64() < h.failRate {
		return errors.New("database is busy")
	}
	return nil
}

// NewHandlers registers one handler per kind of job.
func NewHandlers() (*queue.Registry, error) {
	r := queue.NewRegistry()
	if err := r.Register("send-email", emailHandler{failRate: 0.3}); err != nil {
		return nil, err
	}
	if err := r.Register("resize-image", imageHandler{failRate: 0.3}); err != nil {
		return nil, err
	}
	if err := r.Register("generate-report", reportHandler{failRate: 0.5}); err != nil {
		return nil, err
	}
	return r, nil
}

// simulateWork sleeps for base plus up to 50% more, so that workers drift
// apart instead of finishing in lockstep.
func simulateWork(base time.Duration) {
	time.Sleep(base + rand.N(base/2))
}
