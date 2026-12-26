package queue

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
)

// ErrInvalidWorkers is returned by NewPool for a worker count below 1.
var ErrInvalidWorkers = errors.New("invalid number of workers")

// Pool runs several workers that share one Queue. Create one with NewPool.
type Pool struct {
	workers []*worker
}

// NewPool returns a Pool of n workers that take jobs from q, run them with
// handlers and report progress to logger.
// It returns an error wrapping ErrInvalidWorkers if n < 1.
func NewPool(n int, q *Queue, handlers *Registry, logger *log.Logger) (*Pool, error) {
	if n < 1 {
		return nil, fmt.Errorf("new pool: %d workers, must be at least 1: %w", n, ErrInvalidWorkers)
	}
	p := &Pool{}
	for id := 1; id <= n; id++ {
		p.workers = append(p.workers, &worker{id: id, queue: q, handlers: handlers, logger: logger})
	}
	return p, nil
}

// Run starts all workers and blocks until they have all stopped, which
// happens when every job is finished, or when ctx is cancelled and the jobs
// already running have finished.
func (p *Pool) Run(ctx context.Context) {
	// A WaitGroup counts running goroutines. Go adds one to the count and starts
	// the goroutine, and the count drops by one when it returns. Without Wait,
	// Run would return at once and main could exit mid-job.
	var wg sync.WaitGroup
	for _, w := range p.workers {
		wg.Go(func() { w.run(ctx) })
	}
	wg.Wait()
}
