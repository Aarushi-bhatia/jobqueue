# Job queue in Go

A job queue does slow work, such as sending emails or building reports, in the background. Workers
take jobs from the queue, run them at the same time, and retry the ones that fail.

There are two versions, and both run the same job handlers:

| | In-memory (`queue/`) | Distributed (`distqueue/`) |
|---|---|---|
| Runs in | one program | many processes or machines |
| Jobs stored in | memory | PostgreSQL |
| Waiting line | a Go slice | a Redis sorted set |
| Order | oldest first | priority, then oldest |
| Retries | at once | after a growing delay |
| Out of retries | marked failed | dead letters, can be requeued |
| Worker process dies | jobs are lost | another worker takes over |
| Needs | Go | Go and Docker |

The jobs in both demos only pretend to work: they sleep briefly and sometimes fail at random.

## Run the distributed version

Start PostgreSQL, Redis and 3 worker containers, and follow the workers' logs:

```sh
docker compose up -d --build
docker compose logs -f worker
```

In a second terminal, add 12 jobs and look at the results:

```sh
go run ./cmd/jobqueue add-demo
go run ./cmd/jobqueue status
go run ./cmd/jobqueue dead          # jobs that ran out of retries
go run ./cmd/jobqueue requeue 12    # try one of them again, by its job number
```

One job, `send-fax`, has no handler on purpose, so it always ends up in the dead letters.

**Kill a worker mid-job** and watch the others take over its jobs:

```sh
go run ./cmd/jobqueue add-demo && docker kill jobqueue-demo-worker-1
```

About 8 seconds later, the log shows a `RECOVER` line for each job it was holding. `docker compose up -d`
brings the worker back.

**Stop everything:** `docker compose down` keeps the jobs for next time. `docker compose down -v`
deletes them.

### Sample output

```
4f03e9dc418b [worker 1] START  job #10  send-email      high   attempt 2/3
4f03e9dc418b [worker 1] RETRY  job #10  send-email      high   attempt 2/3: mail server timed out (again in 2s)
4f03e9dc418b [worker 1] DEAD   job #12  send-fax        high   attempt 3/3: job name "send-fax": no handler registered (moved to dead letters)
4f03e9dc418b [worker 1] START  job #10  send-email      high   attempt 3/3
4f03e9dc418b [worker 1] DONE   job #10  send-email      high   attempt 3/3
4f03e9dc418b RECOVER job #26 generate-report: its worker stopped mid-job; now pending
```

The first column is the container the line came from.

## Run the in-memory version

This needs only Go 1.27.5 or newer:

```sh
go run ./cmd/demo
```

It runs 10 jobs with 3 workers in a few seconds and prints a summary. Press Ctrl+C to stop early:
running jobs finish first.

## Test it

```sh
docker compose up -d --wait postgres redis
JOBQUEUE_TEST=1 go test -race ./...
```

Without `JOBQUEUE_TEST=1`, the tests that need PostgreSQL and Redis are skipped.

## Code layout

| Path | What is in it |
|------|---------------|
| `queue/` | the in-memory queue, and the `Handler` interface both versions use |
| `distqueue/store.go`, `schema.sql` | jobs in PostgreSQL |
| `distqueue/line.go` | the waiting line in Redis |
| `distqueue/queue.go` | the queue that joins them, and the sweep that repairs problems |
| `distqueue/worker.go` | the workers |
| `demojobs/` | the pretend handlers |
| `cmd/demo/`, `cmd/jobqueue/` | the two programs |

How each version works: [in-memory](HOW_IT_WORKS.md), [distributed](HOW_DISTRIBUTED_WORKS.md).
