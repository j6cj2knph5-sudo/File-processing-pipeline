# Design Decisions

## 1. Large File Handling

**Approach chosen:** streaming end to end. Uploads are written to disk in 1 MiB chunks while bytes
are counted and hashed (413 past 100 MiB). CSV is read row by row (`csv.reader`, strict, 10 MiB field
limit), JSON item by item (`ijson`), gzip/zip chunk by chunk. Each step writes a new file on disk.
File type is detected from content, not from the name.

**Why:** memory depends on one row or one chunk, not on the file size, so many concurrent uploads
stay safe. `pandas` / `json.load` were rejected: memory grows with the file, and `pandas` converts
types and hides the line number of a bad row.

**Memory usage:** a 107 MB CSV through validate → transform → convert → compress peaks at
**2.9 MB** of Python memory (automated test, bound 50 MB). Single steps on 60–110 MB files peak at
0.1–3.5 MB.

---

## 2. Step Failure Strategy

**Approach chosen:** classify errors.
- **Permanent** (bad data, bad params, type mismatch, webhook 4xx, an input file that is missing
  or whose size/sha256 no longer match its database row): no retry. Step `FAILED` with the line
  number, later steps `SKIPPED`, job `FAILED`.
- **Transient** (network, timeouts, webhook 5xx/408/429, disk full (`ENOSPC`), unexpected
  exceptions): retried with exponential backoff and jitter, up to `max_attempts` (2 by default,
  5 for `notify`, overridable per step). The worker doesn't sleep: the job returns to the queue
  with `available_at = now() + delay`.
- **Exception:** a failed `notify` leaves the job `COMPLETED`; only the notify step is `FAILED`.

**Why:** retry only where it can change the result. Storing the retry time in the database frees
the worker and survives crashes.

**Partial progress:** a step's output is written to a temp file, fsynced and atomically renamed;
only then is the step marked `COMPLETED`. So `COMPLETED` always means a complete file exists. A
retried, recovered or resumed (`POST /jobs/{id}/resume`) job continues from the first unfinished
step; finished steps are never re-run. The interrupted step is redone from its input.

---

## 3. File Cleanup Strategy

**Approach chosen:** a separate `cleaner` service, the only component that deletes files. It only
touches jobs in a final state, sets a deadline of `completed_at + RETENTION_HOURS` (24 by default),
and deletes expired files from disk first, then marks them in the database. Runs are idempotent, so
a crash is repaired on the next run.

**Input files:** kept while the job is active; deleted 24 h after it ends.

**Intermediate files:** same as input. Kept because resume and per-step downloads need them.

**Output files:** same. After deletion, downloads return 410; the job record remains.

Orphans (temp files from a crashed worker, uploads whose transaction failed) are deleted after a
2-hour grace period, longer than any job.

---

## 4. Progress Tracking

**Approach chosen:** each step reports input bytes consumed; progress = bytes consumed / input
size. Job progress = completed steps plus the running step's share. Status is durable; progress is
best-effort.

**Granularity:** steps report every 1000 rows or 16 MiB; the database is written at most every
2 s per step, and only when the value changes.

**Trade-offs:** about one small update every 2 s per running job (measured: 4 writes for a 5.7 s
job). Losing an update in a crash is harmless. Row-based percentages would need an extra pass;
Redis would remove the writes but add a service.

---

## 5. One Thing I Would Do Differently With More Time

I would stop oversized uploads while they are still arriving. Today Starlette writes the whole
multipart body to a temp file before my handler runs, so the 100 MB limit is checked too late:
any client can fill the temp directory before getting a 413. Even the early `Content-Length` check
I added runs after FastAPI has already parsed the body, so it never stops the transfer.

I would read `request.stream()` with a streaming multipart parser (`streaming-form-data`), abort as
soon as the limit is crossed, and have clients send `pipeline` before the file so a bad pipeline is
rejected before any data is read. In production I'd also set the limit at the reverse proxy.

I didn't, because the current approach is correct and memory-bounded; the risk is disk usage under
abuse, not wrong results. I spent the time on recovery and failure handling instead.

---

## Architectural Decisions

**Postgres as the queue.** The `jobs` table is the queue; workers claim with
`FOR UPDATE SKIP LOCKED`. The job and its queue entry are one row, committed in one transaction.
*Rejected:* SQS / RabbitMQ / Redis (dual write between the DB and the broker), an in-process queue
(lost on restart, not shared between containers), a dispatcher (single point of failure).

**Ownership and recovery.** Each claim increments a `lease_token`; every worker write is
conditional on it, so a stale worker can't overwrite a new owner. A heartbeat thread renews the
lease every 10 s. A separate `reaper` returns jobs with a heartbeat older than 60 s to `PENDING`,
keeping completed steps. After 3 recoveries the job fails, so a file that crashes every worker
can't loop forever. If Postgres is unreachable, the worker loop logs the error and waits
(1 s doubling to 30 s) instead of exiting; the reaper requeues the job it was running.
*Rejected:* no token (zombie workers), a lock service (heavy dependency), self-recovery on startup
(a dead worker never comes back).

**Webhook delivery.** One signed (HMAC) event per job with a stable `event_id`, so the receiver can
drop duplicates. Delivery is at-least-once; exactly-once isn't possible over HTTP. https only, and
private/loopback/metadata addresses are refused (SSRF).

---

## Assumptions

- Step order is the array order; nothing is reordered or inserted. `notify`, if present, is last.
- An incompatible chain of steps is rejected at upload (422), before a job is created.
- The PDF's `STEP_n` / `STEP_FAILED` states are `PROCESSING` + `current_step_index` and the step's
  own `FAILED` status.
- `compress` and `decompress` are separate steps. Zip input must contain exactly one file.
- JSON input is a top-level array of objects. CSV is UTF-8, and values stay strings.

## Known Limits

- A worker crash uses up one of the step's attempts.
- Checking each step's input (size + sha256) costs one extra read of the file per step.
- Recovery takes up to the heartbeat timeout (60 s).
- Local disk instead of object storage; static API keys instead of real auth.
- `Idempotency-Key` is checked after the file is uploaded (the file hash is part of the request
  fingerprint).
- No DNS-rebinding protection for webhooks; no webhook for failed jobs.
- Not built (nice to have): parallel steps, processing-time estimation.
