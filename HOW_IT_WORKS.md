# How it works: the in-memory queue

This is the first version, where everything happens inside one program. It is the simplest place to
see the ideas. [HOW_DISTRIBUTED_WORKS.md](HOW_DISTRIBUTED_WORKS.md) covers the version that runs
across several machines.

## The idea

Some work is too slow to do while a user waits, such as sending an email or building a report. A job
queue writes the work down as a **job**, and **workers** do it in the background. If a job fails, the
queue tries it again.

## The parts

```
   Add("send-email", 3)
          |
          v
  +----------------+   Next()    +----------+  Lookup(name)  +----------+
  |     Queue      | ----------> | worker 1 | -------------> | Registry |
  |                |             | worker 2 |                | name ->  |
  | jobs + a mutex | <---------- | worker 3 | <------------- | Handler  |
  +----------------+  Complete() +----------+    Handler     +----------+
                      or Fail()      ^
                                     | starts them, waits for them
                                  +------+
                                  | Pool |
                                  +------+
```

- **Job**: a name, a status, and how many attempts it has used.
- **Queue**: the list of jobs. It decides which job is next.
- **Handler**: the code that does the work for one kind of job. It is an interface with one method,
  `Handle(ctx, job) error`, so the queue can run any kind of work without knowing what it is.
- **Registry**: finds the handler for a job name.
- **Worker**: a loop that gets a job, runs its handler and reports the result.
- **Pool**: starts the workers and waits for all of them to stop.

## The life of a job

```
             Next()              Complete()
  pending ----------> running ---------------> done
                       ^   |
      Next(), if       |   | Fail()
      retries are left |   v
                       failed ---------------> stays failed for good,
                                               if no retries are left
```

1. `Add` stores the job as **pending**.
2. `Next` picks the oldest job that is ready, marks it **running** and counts an attempt.
3. The worker runs the handler. No error means **done**. An error means **failed**.
4. A failed job with retries left is ready again. It keeps its place in line, so it goes ahead of
   newer jobs.

`MaxRetries` is the total number of attempts, including the first. With 3, a job runs at most 3 times.

## How the concurrency works

Each worker is a **goroutine**, a lightweight thread managed by Go. While one worker waits on a slow
job, the others keep going. A `sync.WaitGroup` counts the running workers, and `Pool.Run` waits until
that count is zero.

A worker that finds nothing to do cannot always leave, because a job running elsewhere may fail and
need a retry. It checks again every 20 ms, and leaves only when every job is done or failed for good.

## Why it is safe

**One mutex protects the queue.** A mutex is a lock that one goroutine can hold at a time. Every
`Queue` method takes it before touching the jobs.

**Finding a job and marking it running happen under the same lock.** If the lock were released in
between, two workers could find the same job.

**The lock is not held while a handler runs.** It is held only for quick bookkeeping, so slow jobs
do not block each other.

**Workers log from a copy of the job.** Once a worker reports a failure, another worker may start
the retry and change the job. Reading the original at that moment would be a data race.

The mutex matters in practice. One test runs 100 jobs that each need exactly 2 attempts. In a run
before the mutex was added, the handler ran 225 times instead of 200, because workers grabbed the
same jobs. With the mutex it is 200 every time, and Go's race detector (`go test -race`) reports
nothing.

### Why one lock for everything?

The other option was a lock on each job. But `Next` has to look through many jobs in one step, so
the queue would need its own lock as well. Two kinds of lock are easier to get wrong, and they would
gain little, because the lock is only ever held for a moment.

## What happens on Ctrl+C

1. `signal.NotifyContext` turns Ctrl+C into a cancelled `context`, which is Go's standard way to say
   "stop now".
2. Each worker checks the context before taking a job, so no new jobs start.
3. Running jobs finish normally. Handlers get a context that does *not* carry the cancellation
   (`context.WithoutCancel`); otherwise, a real handler's network call would be cut off halfway.
4. When the last worker stops, the program prints a summary, including the jobs it did not finish.

A second Ctrl+C quits immediately, in case a job is stuck.

## Likely questions

**What if two workers grab the same job?**
They cannot. `Next` finds a job and marks it running while holding the lock. The next worker to get
the lock sees that it is running and skips it.

**Why a mutex and not channels?**
Channels are good for handing values from one goroutine to another. Here the workers share a list
that has to be searched and updated, because a retried job keeps its place in line. A lock around
shared data fits that more simply.

**What happens if a worker crashes mid-job?**
If a handler panics, the worker recovers, counts it as a failed attempt and carries on. If the whole
program is killed, all jobs are lost, because they exist only in memory. The distributed version
fixes that.

**What if a job never finishes?**
It holds its worker forever, and the program will not exit until you press Ctrl+C twice. The
distributed version adds a time limit per job, using `context.WithTimeout`.

**Why use an interface for handlers?**
It lets us add a new kind of job without changing the queue: write a type with a `Handle` method and
register it. It also lets the tests use tiny fake handlers.

**What happens to a job with no handler?**
The attempt fails with "no handler registered". It is treated like any other failure, so it uses up
its retries and then fails for good. `send-fax` in the demo shows this. Failing it immediately would
be a sensible improvement, since retrying cannot help.

**Are jobs always done in order?**
They *start* in order, oldest first. They can *finish* in any order, because some take longer.

**Would more workers make it faster?**
For jobs that mostly wait, such as network calls, yes, until there are more workers than jobs or the
other service becomes the limit. For jobs that keep the processor busy, there is little gain beyond
the number of CPU cores.

**What is missing for production?**
Jobs are lost when the program stops, only one program can work on them, retries happen immediately,
and there are no priorities or time limits. The distributed version adds all of these.
