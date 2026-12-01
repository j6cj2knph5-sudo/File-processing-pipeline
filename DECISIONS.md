# Design Decisions

Sections 1 to 5 follow the template the assignment asks for. After them come the main
architectural decisions with the alternatives considered, then the assumptions and the
simplifications. Every statement describes code that exists and is tested; the measured numbers
come from the test suite or from runs against the containers.

---

## 1. Large File Handling

**Approach chosen:** streaming with bounded memory. No code path reads a whole file into memory.

- Uploads are copied to disk in 1 MiB chunks while the bytes are counted and hashed (SHA-256).
  Past 100 MiB the upload is refused with 413 and the partial file is discarded. A
  `Content-Length` far above the limit is refused before any bytes are read; that header can be
  forged, so the streamed count always runs as well.
- CSV is read row by row with `csv.reader` in strict mode, with a 10 MiB per-field limit, so an
  unclosed quote cannot swallow the rest of a file into one cell. JSON is read item by item with
  `ijson`. Compression and decompression run chunk by chunk.
- Every step reads one file and writes a new one (disk-based intermediates), through an atomic
  writer: temporary file, `fsync`, `os.replace`, then `fsync` of the directory. A reader sees no
  file or a complete file, never a partial one.
- The file type is detected from the content (magic bytes and parsing), never from the name or
  the client's `Content-Type`.

**Why:** memory then depends on the chunk size and one row, not on the file size. One 100 MB
file would fit in memory, but the API receives several uploads at once and the limit may grow;
bounded memory per request keeps the service safe in both cases.

Alternatives considered:
- `json.load` or `pandas`: simple, but memory grows with the file, and `pandas` converts types
  and hides row-level errors, while the pipeline must report the line number of a bad row.
- `pandas.read_csv(chunksize=…)`: bounds memory, but keeps the type conversion and adds a
  dependency for work the standard library already does.
- Trusting the extension or `Content-Type`: both can be wrong or forged.

**Memory usage:** bounded by one row, one item or one 1 MiB chunk. Measured with `tracemalloc`:

| Step | Input | Peak Python memory |
|---|---|---|
| validate (CSV / JSON) | 74 MB / 87 MB | 2.1 MB / 2.1 MB |
| transform (CSV / JSON) | 63 MB / 77 MB | 0.2 MB / 0.4 MB |
| convert CSV → JSON / JSON → CSV (two passes) | 74 MB / 108 MB | 0.1 MB / 0.6 MB |
| compress / decompress (gzip) | 91 MB | 2.4 MB / 3.5 MB |
| **whole job: validate, transform, convert, compress** | **107 MB** | **2.9 MB** (test bound: 50 MB) |

The last row is an automated test (`tests/integration/test_large_file.py`, marked `slow`).

Limits:
- `tracemalloc` does not see allocations inside C extensions (ijson's parser buffers), so the
  process uses slightly more; it is still independent of the file size.
- Starlette spools the multipart body to a temporary file before the handler runs, so the size
  limit applies after the upload arrives. A true mid-transfer abort needs a streaming multipart
  parser or a reverse-proxy limit.
- JSON floats are read as Python `float`: more than about 15 significant digits are lost.

---

## 2. Step Failure Strategy

**Approach chosen:** retry transient errors with backoff; fail the job on permanent errors and skip
the remaining steps.

- **Permanent** (malformed data, bad parameters, type mismatch, webhook 4xx): the step is
  `FAILED` with the line or item number, the later steps are `SKIPPED`, the job is `FAILED`.
- **Transient** (network errors, timeouts, webhook 5xx/408/429): the step is retried, up to its
  `max_attempts` (2 by default, 5 for `notify`, or a per-step `retry.max_attempts` from 1 to 10).
  The delay is `min(2 s × 2^(attempt−1), 60 s)` plus jitter of up to one base interval.
- **Unexpected exceptions**, including a full disk, are retried the same way; once the attempts
  are used up the job fails with "gave up after N attempts". There is no explicit `ENOSPC`
  classification, so a full disk is reported as an internal error.
- **A step over `STEP_TIMEOUT_SECONDS`** (900) is stopped at its next checkpoint and retried as a
  transient failure.
- **`notify` is the exception:** a webhook that cannot be delivered leaves the job `COMPLETED`, with
  the notify step `FAILED` and its reason (see [C](#c-webhook-delivery-notify)).

A retry does not sleep in the worker. The step goes back to `PENDING`, the job goes back to the
queue with `available_at = now() + delay` (database clock, so every worker agrees on it), and any
worker can take it when it is due.

**Why:** a retry is only spent where it can change the result. Retrying a malformed file wastes
work and delays the error the client needs; not retrying a network blip fails jobs that would have
succeeded. Keeping the retry time in the database frees the worker for other jobs and makes the
retry survive a crash. The alternative of sleeping inside the worker blocks it, and a crash during
the sleep loses the retry.

**Partial progress:** durable output before the state transition. A step's output is written,
synced and renamed into place first; only then, in one transaction, is the file registered and the
step marked `COMPLETED`. So `COMPLETED` always means a complete file exists, and that file stays on
shared storage until retention expires.

- A job that is retried, recovered after a worker crash, or resumed with `POST /jobs/{id}/resume`
  continues from its first step that is not `COMPLETED`, on any worker. Completed steps are never
  run again (tested).
- Work inside the interrupted step is redone from its input file: steps are idempotent, and
  re-running one step on 100 MB takes seconds. Checkpoints inside a step (resume from row N) were
  considered and not done: more complex for little gain at this size.
- Resume resets the failed and skipped steps, refuses (409) if a file the job needs has expired,
  and clears the files' retention deadline in the same transaction, so the cleaner cannot delete
  them while the job runs again.

---

## 3. File Cleanup Strategy

**Approach chosen:** a separate `cleaner` service, the only component that deletes files. It works
one job at a time, under that job's row lock (`FOR UPDATE SKIP LOCKED`), and only on jobs in a
final state (`COMPLETED`, `FAILED`, `CANCELLED`). Resume takes the same lock, so a job cannot be
reopened while its files are being removed. For each final job it sets a retention deadline,
`completed_at + RETENTION_HOURS` (24 by default), on every file of the job, and deletes the files
whose deadline has passed: from disk first, then marked deleted in the same transaction. A crash in
between is repaired by the next run, because a missing file is not an error.

**Input files:** kept while the job is active, whatever their deadline says; deleted
`RETENTION_HOURS` after the job ends. They are needed to re-run the first step.

**Intermediate files:** same deadline as the input. They are deliberately not deleted after each
step, because resume and the "download one step's output" endpoint need them.

**Output files:** same deadline. After deletion, downloads return 410 Gone; the job record and its
status remain.

Orphans and crashes: a file on disk that no database row refers to (a temporary file left by a
crashed worker, an upload whose transaction failed) is removed once older than
`ORPHAN_GRACE_HOURS` (2), which is longer than the longest job, so a file still being written is
never touched. Empty directories past the same age go too.

Measured in the containers: a finished job's 3 files and a planted 3-hour-old orphan were removed
in one pass once the deadline had passed; the download returned 410 and the job stayed `COMPLETED`.
Tests check that a running job and a resumed job keep their files even with a deadline in the past.

Limits: the deadline is set on the cleaner's first pass after a job ends, so a file can outlive
`RETENTION_HOURS` by one cleaner interval (5 minutes). Each pass scans all final jobs that still
have files, and the orphan check is one query per file on disk: fine at this scale, not at
millions of files.

---

## 4. Progress Tracking

**Approach chosen:** each step reports how many input bytes it has consumed (`ctx.checkpoint`), and
the worker writes `bytes consumed / input size` as the step's `progress_percent`. The job's overall
progress is the completed steps plus the running step's share, divided by the number of steps.
Status changes are durable; progress is best-effort telemetry.

**Granularity:** steps report every 1000 rows or every 16 chunks of 1 MiB. The writer is throttled:
at most one write per `PROGRESS_MIN_INTERVAL_SECONDS` (2) per step, only when the value changes. A
running step is shown at 99% at most; 100% is written when it completes.

**Trade-offs:**
- **Overhead, measured:** a two-step job on a 44 MB file (5.7 s of work) made 4 progress writes,
  each a single-row update by primary key. Nothing else is added to the processing path.
- **Visibility:** in the containers, a 3-step job's overall progress moved
  0 → 33 → 48 → 63 → 67 → 75 → 84 → 93 → 100%.
- **Fenced:** the write applies only while this worker holds the lease, so a stale worker cannot
  change the progress of a job another worker owns.
- **Not durable:** a lost update only means the client sees an older value for a moment.
- **Short steps:** a step that finishes within the write interval may go straight from 0% to 100%.
- Counting rows first would give row-based percentages but costs a full extra pass; live progress in
  Redis would remove the writes but add a service. Neither was needed.

---

## 5. One Thing I Would Do Differently With More Time

TODO (author): write this in your own words, honestly.

---

## Architectural decisions

### A. PostgreSQL as the queue and the single source of truth

**Decision.** The `jobs` table is the queue. A worker claims the oldest claimable job with
`SELECT … FOR UPDATE SKIP LOCKED` inside one `UPDATE`, which also sets `PROCESSING` and increments
the lease token. Creating a job and its steps is one transaction. Workers pull work; there is no
dispatcher.

**Alternatives.** SQS, RabbitMQ or Redis Streams would create a dual-write problem (the database
commit and the enqueue can disagree after a crash). A transactional outbox solves that, but adds a
relay process. An in-process queue is lost on restart and cannot be shared between containers. A
push model needs a controller that tracks worker health, which is only worth it for scheduling
policies the assignment does not need.

**Why.** The job record and the queue entry are the same row, so they commit together. `SKIP
LOCKED` gives each worker a different row without blocking: a correct multi-consumer queue with no
extra service.

**Evidence.** 200 jobs claimed by 8 threads: each exactly once (automated test). Stress run: 2000
jobs, 16 workers, no duplicates, each worker took 118 to 144 jobs. A claim skips a row locked by
another worker instead of waiting (tested).

**Limits.** The claim orders by creation time, not priority. Postgres is not a high-throughput
broker; at much higher volume, a broker with an outbox would replace the claim, and the job model
would stay.

### B. Job ownership and recovery: lease, fencing token, heartbeat, reaper

**Decision.**
- Every claim increments `jobs.lease_token`. Every worker write is conditional on
  `lease_token = mine` and the expected status. If no row changes, the worker has lost the lease
  and stops without writing. (A step write in the wrong state while the lease is held raises an
  error instead: that is a bug, not a lost lease.)
- A heartbeat thread with its own database connections renews `heartbeat_at` every 10 s. It stops
  renewing if the step reports no progress for 120 s, so a hung step looks like a dead worker. The
  same thread reads the cancel flag.
- A separate `reaper` process returns `PROCESSING` jobs whose heartbeat is older than 60 s to
  `PENDING`. Completed steps are kept; only the running step is reset. It writes status only.
- `recovery_count` counts recoveries; after `MAX_RECOVERIES` (3) the job is `FAILED` ("worker lost
  too many times"), so an input that crashes every worker cannot loop forever. The step's `attempt`
  is not reset: the crashed run counts as one of its attempts.
- Each step's output path includes the lease token, so two owners never write the same file.

**Alternatives.** No token: a paused worker wakes up and overwrites the new owner's state (the
"zombie worker"). A lock service (ZooKeeper, etcd): correct but a large dependency. A row lock held
for the whole run: ties ownership to one connection and gives no signal when the process hangs. The
worker recovering its own jobs at startup: fails exactly when it dies for good. A reaper inside the
API: couples recovery to the web tier. Resetting `attempt` on recovery: considered, not done; keeping
the count is simpler and also bounds a step that keeps crashing, at the cost of one retry.

**Why.** The lease answers "who may write", the heartbeat "is the owner alive", the reaper "who
takes over". The fencing check is part of the same conditional `UPDATE` as the write, so there is no
window between checking and writing. Several reapers can run safely: each job is locked with
`SKIP LOCKED` and every update repeats the stale-heartbeat condition.

**Evidence.** Automated: a worker dies mid-step, the reaper requeues the job, the next worker
resumes at the first unfinished step without re-running finished ones, and the dead worker's late
write is refused. In the containers: SIGKILL during a transform; the job was requeued 8 s later
(demo timeout) and completed by another worker about 14 s after the kill.

**Limits.** Recovery is as slow as the timeout: with 60 s, a client can wait about a minute after a
crash. A cancel reaches a running step within one heartbeat interval.

### C. Webhook delivery (`notify`)

**Decision.** `notify` is the last step. It posts one JSON event per job, signed with HMAC-SHA256
over the exact bytes (`X-Signature`), with a stable `event_id` (`<job_id>:completed`, also in
`X-Event-Id`). 2xx is success; 408, 429, 5xx, timeouts and network errors are retried with backoff
(5 attempts); other 4xx and any 3xx are permanent, and redirects are not followed. A webhook that
cannot be delivered does not fail the job. If an earlier step fails, `notify` is skipped.

**SSRF protection.** https only, and every address the host resolves to must be public: loopback,
private, link-local (including the cloud metadata address 169.254.169.254), reserved, multicast and
unspecified addresses are refused, also when written as IPv6. Checked on every attempt.
`WEBHOOK_ALLOW_PRIVATE` and `WEBHOOK_ALLOW_HTTP` exist for local demos only and default to false.

**Alternatives.** Failing the job when the webhook fails would report correct data as a failure and
make the client reprocess it. Exactly-once delivery is impossible over HTTP: a crash after a
successful send and before recording it always resends.

**Why.** The job's status describes the processing; delivery problems are reported on the notify
step. At-least-once delivery with a stable `event_id` lets the receiver drop duplicates (the body's
`completed_at` differs between attempts; `event_id` is the key).

**Evidence.** A local receiver answering 503 then 200: the retry came about 4 s later, with the same
`event_id` and a valid signature. With the secure defaults, the same plain-http private receiver was
refused, nothing was sent, and the job completed.

**Limits.** DNS rebinding: the host is resolved for the check and again for the request. No webhook
is sent for a failed job. The result link is relative unless `PUBLIC_BASE_URL` is set. The URL is
checked when the step runs, not at upload, so a bad URL is found after processing.

### D. Validation and security

- **Requests:** strict Pydantic models reject unknown keys. Filters use a closed set of operators;
  nothing is evaluated (`eval`/`exec`). The whole chain of step types is checked against the
  detected input type at upload, so an impossible pipeline gets 422 before anything runs.
- **API keys:** compared in constant time. Jobs store a 32-character SHA-256 prefix of the key,
  never the key. Another key's job answers 404, so job ids cannot be probed.
- **Idempotency:** `Idempotency-Key` plus a fingerprint of the pipeline and the file's hash. The same
  request returns the same job (200); a different request with the same key gets 409; a concurrent
  duplicate loses on a unique constraint. The file is uploaded before the key is checked (its hash is
  part of the fingerprint), so a replay costs bandwidth, not correctness. A request without a key
  always creates a new job: two identical uploads can be intended.
- **Files:** client filenames are reduced to one safe path component; storage paths that resolve
  outside the storage root, including through symlinks, are refused. A rejected upload leaves no
  file. Zip extraction accepts exactly one regular file and refuses `..`, absolute paths and
  encrypted members; it enforces a 500 MiB size limit and a 100:1 ratio limit (above 1 MiB), on the
  declared and the actual bytes. Measured: a 2 GB zip of zeros (2 MB on disk) is refused in 1 ms.
- **Errors:** one JSON shape, `{"error": {"code", "message", "details"}}`; stack traces stay in the
  logs. A client-supplied `X-Request-Id` is kept only if short and plain, so log lines cannot be
  forged.
- **Container:** non-root user; dependencies installed from `uv.lock` with `--frozen`; tests exist
  only in the `test` image target.

### E. Steps describe themselves

Each step declares the input types it accepts, its output type, whether its failure fails the job,
the setting that holds its retry default, and how it is built from the configuration. The executor,
the API and the chain check ask the step instead of checking step names, and the registry is the only
place that turns settings into runners. A new step is a params model, one runner module and one
registry line; a new conversion pair is one function and one map entry. A test registers a step from
outside the package to prove it.

While making this change, three settings turned out to have no effect: `MAX_JSON_COLUMNS`,
`MAX_DECOMPRESSED_BYTES` and `MAX_COMPRESSION_RATIO` (the steps used built-in defaults with the same
values). The step time limit had the same problem. All four are now applied and tested.

### F. Testing

- Unit tests need no database: steps are tested on files, rules and helpers in isolation.
- Integration tests run the real API, worker, reaper and cleaner in-process against Postgres, on
  their own database (`pipeline_test`). When they shared the stack's database, a running worker
  claimed test jobs; the concurrency test caught it.
- `make test` runs everything (691 tests, including the 100 MB memory test) in the `test` container.

---

## Assumptions

- Step order is exactly the array order; nothing is reordered or inserted. `notify`, if present,
  must be last and appear once. Nothing requires `validate` first.
- The PDF lifecycle `STEP_1 … STEP_n / STEP_FAILED` is represented as job `PROCESSING` +
  `current_step_index`, and `STEP_FAILED` is the step's own `FAILED` status.
- "Compress/Decompress" is two step types, `compress` (gzip) and `decompress` (gzip or zip).
- JSON input is a top-level array of objects. Content starting with `[` or `{` is never treated as
  CSV, so a CSV whose first character is `[` is refused (415).
- CSV input is UTF-8 (a BOM is allowed). CSV output is comma-separated with `\n` line endings. CSV
  values are strings; there is no type inference. A CSV with ragged rows is still accepted at upload,
  so `validate` can report the line.
- `transform` per row: filter (on the original values), then transforms, then select. Transforms only
  change strings. A numeric filter value converts the cell; a non-empty non-numeric cell is a
  permanent error naming the line or item. An empty cell (`""`, whitespace, `null`, `[]`, `{}`) never
  matches a comparison except `ne`; `is_empty` and `not_empty` test for blanks. In JSON, a missing key
  that the step refers to is a permanent error.
- `convert` JSON → CSV: the header is the ordered union of keys (first seen first, at most 1000),
  missing keys and `null` become empty cells, nested values become JSON text. An empty array is
  refused, because a CSV without a header could not be read back.
- `compress` writes gzip with `mtime=0` and no name, so the same input gives the same bytes.
- Zip input must contain exactly one file; a zip made on macOS with a `__MACOSX/` folder is refused.
- Files of a final job are kept `RETENTION_HOURS` (24) after it ends. Active jobs are never cleaned.

## Simplifications and known limits

- Not built ("nice to have"): parallel execution of independent steps, processing-time estimation.
- Uploads are spooled before the size limit applies (no mid-transfer abort).
- Local disk instead of object storage; static API keys instead of a real auth model.
- Webhooks: no DNS-rebinding protection; no "job failed" event.
- A crash uses up one of the step's attempts. A full disk is not classified explicitly.
- Progress is per step: the overall share weighs a 1-second step like a 10-minute one.
- CSV output does not neutralise spreadsheet formulas (cells starting with `=`, `+`, `-`, `@`).
- The claim has no priorities. The cleaner and the orphan scan are sized for this scale, not for
  millions of files.
