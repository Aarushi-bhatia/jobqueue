// Command demo runs a small job queue in the terminal: 10 jobs, 3 workers,
// random failures and retries. Press Ctrl+C to see a graceful shutdown.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Aarushi-bhatia/jobqueue-demo/queue"
)

const workerCount = 3

func main() {
	logger := log.New(os.Stdout, "", log.Ltime)
	if err := run(logger); err != nil {
		logger.Fatalf("demo: %v", err)
	}
}

// run holds the real program. Unlike main it can return an error, and its
// deferred calls always run (log.Fatal would skip them).
func run(logger *log.Logger) error {
	handlers, err := newHandlers()
	if err != nil {
		return err
	}
	q := queue.New()
	if err := addJobs(q); err != nil {
		return err
	}
	pool, err := queue.NewPool(workerCount, q, handlers, logger)
	if err != nil {
		return err
	}

	// ctx is cancelled on Ctrl+C (os.Interrupt) or a plain kill (SIGTERM).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// AfterFunc runs this function once, when ctx is cancelled. Calling stop
	// gives Ctrl+C its normal meaning back, so a second one quits at once.
	cancelNotice := context.AfterFunc(ctx, func() {
		stop()
		logger.Println("Shutting down: finishing running jobs, starting no new ones (Ctrl+C again to force quit)")
	})
	// On a normal exit the deferred stop above also cancels ctx. Defers run last
	// to first, so this removes the notice before that can trigger it.
	defer cancelNotice()

	total := q.Stats().Pending
	logger.Printf("Starting %d workers for %d jobs (Ctrl+C to stop)", workerCount, total)
	start := time.Now()
	pool.Run(ctx)
	printSummary(q.Stats(), total, time.Since(start))
	return nil
}

// newHandlers registers one handler per kind of job.
func newHandlers() (*queue.Registry, error) {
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

// addJobs fills the queue with the demo's jobs.
func addJobs(q *queue.Queue) error {
	jobs := []struct {
		name       string
		maxRetries int
	}{
		{name: "send-email", maxRetries: 3},
		{name: "resize-image", maxRetries: 3},
		{name: "generate-report", maxRetries: 2},
		{name: "send-email", maxRetries: 3},
		// No handler is registered for this name on purpose, so every run of
		// the demo has at least one job that uses up its retries.
		{name: "send-fax", maxRetries: 2},
		{name: "resize-image", maxRetries: 3},
		{name: "generate-report", maxRetries: 2},
		{name: "send-email", maxRetries: 3},
		{name: "resize-image", maxRetries: 3},
		{name: "send-email", maxRetries: 3},
	}
	for _, j := range jobs {
		if _, err := q.Add(j.name, j.maxRetries); err != nil {
			return err
		}
	}
	return nil
}

// printSummary prints the final counts.
func printSummary(s queue.Stats, total int, elapsed time.Duration) {
	fmt.Println()
	fmt.Printf("Summary (%d jobs in %.1fs)\n", total, elapsed.Seconds())
	fmt.Printf("  done:             %d\n", s.Done)
	fmt.Printf("  failed for good:  %d\n", s.Failed)
	// Only possible after Ctrl+C: otherwise workers stay until all is finished.
	if !s.Finished() {
		fmt.Printf("  not finished:     %d (%d never started, %d waiting for a retry)\n",
			s.Pending+s.Retrying, s.Pending, s.Retrying)
	}
}
