// Command jobqueue runs and controls the distributed job queue.
//
//	jobqueue worker        run workers until Ctrl+C
//	jobqueue add-demo      add 12 demo jobs with mixed priorities
//	jobqueue status        count jobs by status
//	jobqueue dead          list dead-letter jobs
//	jobqueue requeue ID    give a dead job another chance
//
// It connects to DATABASE_URL and REDIS_ADDR, which default to the ports that
// docker-compose.yml opens on this machine.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/Aarushi-bhatia/jobqueue-demo/demojobs"
	"github.com/Aarushi-bhatia/jobqueue-demo/distqueue"
)

const (
	defaultDatabaseURL = "postgres://jobqueue:jobqueue@localhost:55432/jobqueue"
	defaultRedisAddr   = "localhost:56379"

	workersPerProcess = 2
)

var errUsage = errors.New("usage: jobqueue worker | add-demo | status | dead | requeue ID")

func main() {
	// The host name shows which container or machine a log line came from.
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	logger := log.New(os.Stdout, host+" ", log.Ltime|log.Lmsgprefix)

	if err := run(os.Args[1:], logger); err != nil {
		fmt.Fprintln(os.Stderr, "jobqueue:", err)
		os.Exit(1)
	}
}

// run connects to PostgreSQL and Redis and carries out one command.
func run(args []string, logger *log.Logger) error {
	if len(args) == 0 {
		return errUsage
	}

	// ctx is cancelled on Ctrl+C, or on the SIGTERM that docker stop sends.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := pgxpool.New(ctx, envOr("DATABASE_URL", defaultDatabaseURL))
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	defer db.Close()
	rdb := redis.NewClient(&redis.Options{Addr: envOr("REDIS_ADDR", defaultRedisAddr)})
	defer rdb.Close()

	q, err := distqueue.New(ctx, distqueue.DefaultConfig(), db, rdb, logger)
	if err != nil {
		return err
	}

	switch args[0] {
	case "worker":
		return work(ctx, stop, q, logger)
	case "add-demo":
		return addDemo(ctx, q)
	case "status":
		return printStatus(ctx, q)
	case "dead":
		return printDead(ctx, q)
	case "requeue":
		if len(args) != 2 {
			return errUsage
		}
		return requeue(ctx, q, args[1])
	}
	return errUsage
}

// envOr returns an environment variable, or fallback if it is not set.
func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// work runs workers until ctx is cancelled.
func work(ctx context.Context, stop func(), q *distqueue.Queue, logger *log.Logger) error {
	handlers, err := demojobs.NewHandlers()
	if err != nil {
		return err
	}
	// Calling stop makes a second Ctrl+C quit at once.
	cancelNotice := context.AfterFunc(ctx, func() {
		stop()
		logger.Println("Shutting down: finishing running jobs, starting no new ones")
	})
	defer cancelNotice()

	logger.Printf("Started %d workers, waiting for jobs", workersPerProcess)
	if err := q.Work(ctx, workersPerProcess, handlers); err != nil {
		return err
	}
	logger.Println("Stopped cleanly")
	return nil
}

// addDemo adds jobs with the least urgent first, so that the log shows
// priorities changing the order.
func addDemo(ctx context.Context, q *distqueue.Queue) error {
	jobs := []struct {
		name     string
		priority distqueue.Priority
		count    int
	}{
		{name: "generate-report", priority: distqueue.Low, count: 4},
		{name: "resize-image", priority: distqueue.Normal, count: 4},
		{name: "send-email", priority: distqueue.High, count: 3},
		// No handler exists for this one on purpose, so it always ends up in the
		// dead letters.
		{name: "send-fax", priority: distqueue.High, count: 1},
	}
	const maxAttempts = 3
	for _, j := range jobs {
		for range j.count {
			job, err := q.Add(ctx, j.name, j.priority, maxAttempts)
			if err != nil {
				return err
			}
			fmt.Printf("added job #%-3d %-15s %s\n", job.ID, job.Name, job.Priority)
		}
	}
	return nil
}

// printStatus prints how many jobs have each status.
func printStatus(ctx context.Context, q *distqueue.Queue) error {
	counts, err := q.Counts(ctx)
	if err != nil {
		return err
	}
	for _, s := range []distqueue.Status{
		distqueue.StatusPending, distqueue.StatusRunning, distqueue.StatusDone, distqueue.StatusDead,
	} {
		fmt.Printf("%-8s %d\n", s, counts[s])
	}
	return nil
}

// printDead lists the dead-letter jobs.
func printDead(ctx context.Context, q *distqueue.Queue) error {
	jobs, err := q.Dead(ctx)
	if err != nil {
		return err
	}
	if len(jobs) == 0 {
		fmt.Println("no dead jobs")
	}
	for _, job := range jobs {
		fmt.Printf("job #%-3d %-15s %d attempts, last error: %s\n", job.ID, job.Name, job.Attempts, job.LastError)
	}
	return nil
}

// requeue gives one dead job another chance.
func requeue(ctx context.Context, q *distqueue.Queue, arg string) error {
	id, err := strconv.ParseInt(arg, 10, 64)
	if err != nil {
		return fmt.Errorf("requeue: %q is not a job ID", arg)
	}
	job, err := q.Requeue(ctx, id)
	if err != nil {
		return err
	}
	fmt.Printf("requeued job #%d %s\n", job.ID, job.Name)
	return nil
}
