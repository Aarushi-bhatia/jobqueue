# How it works: the distributed queue

The in-memory queue lives inside one program. If that program stops, its jobs are gone. Here, the
jobs live in PostgreSQL and Redis instead, so many worker processes can share them and any one of
them can fail.

## The parts

```
  jobqueue add-demo
        |
        | 1. save the job          2. put its ID in line
        v                                  v
  +--------------+                  +--------------+
  |  PostgreSQL  |                  |    Redis     |
  |  every job   |                  | waiting IDs, |
  |  (the truth) |                  | most urgent  |
  +--------------+                  | first        |
        ^                           +--------------+
        | 4. claim the job,                |
        |    save the result               | 3. take the next ID
        |                                  v
  +--------------------------------------------------+
  |  worker container  |  worker container  |  ...   |
  +--------------------------------------------------+
```

**PostgreSQL is the source of truth.** Each job is a row with its status, attempts and last error.

**Redis is the waiting line.** It holds only job IDs. Idle workers sleep until Redis has one for
them, instead of asking the database over and over.

**Redis is only a hint.** Before running a job, a worker must *claim* it in PostgreSQL. If Redis has
a wrong ID, the claim fails and nothing happens. If Redis loses everything, the line is rebuilt from
PostgreSQL.

## The life of a job

```
              claim               success
  pending ------------> running ------------> done
     ^                   |   |
     |  failed, with     |   |  failed, with
     |  attempts left    |   |  no attempts left
     +---(after a delay)-+   +--------------> dead
     |                                          |
     +----------------- requeue ----------------+
```

- **Priority:** jobs are high, normal or low. The line is sorted by priority, then by age. A running
  job is never interrupted, so a new high job waits for a free worker.
- **Retries:** the wait doubles each time: 1 second, 2 seconds, 4 seconds. This gives a struggling
  service time to recover.
- **Dead letters:** a job that is out of attempts is kept with its last error, so a person can look
  into it and requeue it.

## Why two workers cannot run the same attempt

A mutex only works inside one program, so the database does this job. Claiming is one statement:

```sql
UPDATE jobs SET status = 'running', attempts = attempts + 1, ...
WHERE id = $1 AND status = 'pending' ...
```

PostgreSQL lets only one `UPDATE` change a row at a time. If two workers try, the second one finds
that the status is no longer `pending`, and gets nothing. It is the same idea as the mutex: checking
and changing happen as one step.

## What happens when a worker dies

A dead worker cannot report that it died, so every claim has a **lease** of 8 seconds.

1. A worker claims a job and is then killed. The row still says `running`.
2. Every second, each worker process does a **sweep**, which looks for running jobs whose lease has
   run out.
3. The sweep makes the job pending again, and another worker runs it.

Healthy workers never reach the lease, because a handler's context is cancelled after 5 seconds.

What if the first worker was only frozen, and comes back later with a result? Saving a result
requires the attempt number to match. The job is on a newer attempt by then, so the late result is
refused.

The sweep also puts every pending job that is due back in line. That one step handles delayed
retries, a Redis that lost its data, and a worker that died between taking an ID and claiming it.

## Likely questions

**Why both Redis and PostgreSQL?**
PostgreSQL keeps jobs safe and Redis hands them out quickly. PostgreSQL could do both, using
`SELECT ... FOR UPDATE SKIP LOCKED`, and for a small system that would be simpler. Redis takes the
constant "anything new?" questions away from the database.

**Can a job run twice?**
Yes. If a worker sends an email and dies before saving "done", the job runs again. This is called
at-least-once delivery, and it is the usual choice, because the alternative is losing jobs. Handlers
should be *idempotent*: safe to run twice, for example by checking whether that email was already sent.

**What if Redis goes down?**
No jobs are lost. Workers pause and keep trying. New jobs are still saved in PostgreSQL, and the
sweep puts them in line when Redis is back.

**What if PostgreSQL goes down?**
Everything stops until it returns, since it is the source of truth. Production systems run a standby
copy.

**Is it really distributed?**
The workers are: they share nothing but the network, so they can run on different machines. The demo
runs them as separate containers on one machine. PostgreSQL and Redis are single servers here.

**Can low-priority jobs wait forever?**
Yes, if high-priority jobs never stop arriving. A common fix is to raise a job's priority as it waits.

**What if a job takes longer than 5 seconds?**
Its context is cancelled and the attempt fails. Longer jobs need higher `JobTimeout` and `Lease`
settings. A handler that ignores its context can outlive the lease, and then two attempts can overlap.

**How do you add more workers?**
`docker compose up -d --scale worker=6`. Nothing else changes.

**Why does a job without a handler get retried?**
During an update, old and new workers run side by side, and a new kind of job may reach an old worker
first. A retry gives it a chance to reach a new one.

**What is still missing for production?**
- Input data for jobs. They have only a name, so a real `send-email` could not know whom to email.
- An API for other programs to add jobs.
- Metrics and alerts, for example when dead letters pile up.
- Deleting old finished jobs.
- Real passwords, encrypted connections and backups.
