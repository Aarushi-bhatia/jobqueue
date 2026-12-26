# jobqueue-demo

A small in-memory job queue in Go. Several workers take jobs from one shared queue, run them at
the same time, and retry the ones that fail. It uses only the standard library.

## Run it

You need Go 1.27.5 or newer.

```sh
go run ./cmd/demo
```

The demo adds 10 jobs and runs them with 3 workers. The jobs only pretend to work: they sleep
briefly and sometimes fail at random, so every run is different. It takes a few seconds.

One job, `send-fax`, has no handler on purpose, so every full run shows a job running out of
retries.

Press **Ctrl+C** to stop early: running jobs finish and no new ones start. Press it again to quit
at once.

## Sample output

```
23:37:40 Starting 3 workers for 10 jobs (Ctrl+C to stop)
23:37:40 [worker 2] START  job #1  send-email      attempt 1/3
23:37:40 [worker 3] START  job #3  generate-report attempt 1/2
23:37:40 [worker 1] START  job #2  resize-image    attempt 1/3
23:37:41 [worker 2] RETRY  job #1  send-email      attempt 1/3: mail server timed out
23:37:41 [worker 2] START  job #1  send-email      attempt 2/3
...
23:37:41 [worker 2] FAILED job #5  send-fax        attempt 2/2: job name "send-fax": no handler registered (no retries left)
...
23:37:43 [worker 3] DONE   job #10 send-email      attempt 1/3
23:37:43 [worker 2] DONE   job #9  resize-image    attempt 1/3

Summary (10 jobs in 3.3s)
  done:             8
  failed for good:  2
```

| Log word | Meaning |
|----------|---------|
| `START`  | a worker began an attempt |
| `DONE`   | the job succeeded |
| `RETRY`  | the attempt failed; the job will be tried again |
| `FAILED` | the attempt failed and no retries are left |

## Test it

```sh
go test -race ./...
go vet ./...
gofmt -l .      # prints nothing when everything is formatted
```

## Code layout

| File | What is in it |
|------|---------------|
| `queue/job.go`, `queue/status.go` | a job, its statuses and the allowed changes between them |
| `queue/queue.go` | the shared job list and its mutex |
| `queue/handler.go` | the `Handler` interface and the registry of handlers by job name |
| `queue/worker.go` | what one worker does |
| `queue/pool.go` | starting N workers and waiting for them |
| `cmd/demo/` | the demo program |

[HOW_IT_WORKS.md](HOW_IT_WORKS.md) explains the design.
