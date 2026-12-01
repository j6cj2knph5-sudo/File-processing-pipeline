# File Processing Pipeline

An HTTP service that accepts a file and a list of processing steps, runs the steps in the background,
and returns the result. It is built as a set of cooperating services on Postgres: an API, workers,
a reaper that recovers abandoned work, and a cleaner that removes expired files.

- **Steps:** `validate`, `transform` (filter, select, upper/lower/trim), `convert` (CSV ⇄ JSON),
  `compress` and `decompress` (gzip, single-file zip), `notify` (signed webhook).
- **Reliability:** streamed uploads and processing (bounded memory), retries with backoff, lease-fenced
  workers, crash recovery, cancellation, resume, retention and cleanup.
- **Design decisions and trade-offs:** [DECISIONS.md](DECISIONS.md). Read it first.
- **For coding agents:** [AGENTS.md](AGENTS.md) (commands, rules, conventions).

**Contents.** The four things the assignment asks for:
[How to run the project](#how-to-run-the-project) ·
[How to run tests](#how-to-run-tests) ·
[Example API calls](#example-api-calls) ·
[Processing steps implemented](#processing-steps-implemented).
How it is built: [High-level design](#high-level-design).

## How to run the project

Requirements: Docker (Docker Desktop, or Colima on macOS) and `python3` (for the sample files).
uv and Python 3.12 are optional, for running tests and demos on the host.

```bash
cp .env.example .env          # optional: change API_KEYS and the Postgres password
make up                       # builds the image and starts api, worker, reaper and cleaner
curl localhost:8000/healthz   # {"status":"ok","database":"ok"}
```

On macOS with Colima instead of Docker Desktop: `colima start --vm-type vz --cpu 2 --memory 4`, then the
same commands. The compose file is runtime-neutral.

Stop with `make down` (the data volumes are kept). `make db-reset` deletes the database.

## How to run tests

```bash
make test           # the whole suite in the test container (unit, integration, the 100 MB test)
make test-fast      # on the host, without the slow test (needs uv and make db-up)
make test-unit      # pure unit tests, no database
```

The integration tests use their own database (`pipeline_test`), created on first use, so they never
touch the data of a running stack. The 100 MB test checks that Python memory stays under 50 MB while a
107 MB CSV goes through four steps (measured: 2.9 MB).

## Example API calls

The examples use the development key `dev-key`. Set `API_KEYS` for anything else. They read
files from `samples/`, so create those first:

```bash
make sample-data   # writes samples/people.csv and other good and broken inputs
```

**Submit a job** (the pipeline is a JSON document in the `pipeline` form field; the file is `file`):

```bash
curl -s -H "X-API-Key: dev-key" \
  -F 'pipeline={"pipeline":[
        {"step":"validate","params":{"expected_type":"csv"}},
        {"step":"transform","params":{"filter":[{"column":"age","op":"gte","value":18}],
                                      "select_columns":["name","email"]}},
        {"step":"convert","params":{"output_format":"json"}},
        {"step":"compress","params":{"algorithm":"gzip"}}]}' \
  -F "file=@samples/people.csv;type=text/csv" \
  localhost:8000/jobs
# 202 {"job_id":"…","status":"PENDING","links":{"self":"/jobs/…","result":"/jobs/…/result"}}
```

Sending the same request again with an `Idempotency-Key: <your-key>` header returns the same job (200)
instead of creating a second one. Sending a different request with the same key returns 409.

**Status** (progress, steps, errors, result when ready):

```bash
curl -s -H "X-API-Key: dev-key" localhost:8000/jobs/<job_id>
# {"status":"COMPLETED","progress_percent":100.0,"steps":[{"index":0,"type":"validate",
#  "status":"COMPLETED","result_meta":{"row_count":200,...},...}, ...],
#  "result":{"download_url":"/jobs/<job_id>/result","size":…,"sha256":…,"expires_at":…}}
```

**Download the result** (200 when COMPLETED, 409 before that, 410 after the retention period):

```bash
curl -s -H "X-API-Key: dev-key" -OJ localhost:8000/jobs/<job_id>/result
```

**Download the output of one step** (intermediate results are kept too):

```bash
curl -s -H "X-API-Key: dev-key" localhost:8000/jobs/<job_id>/steps/1/result
```

**Cancel** (a pending job is cancelled at once, 200; a running job stops at its next check, 202):

```bash
curl -s -X POST -H "X-API-Key: dev-key" localhost:8000/jobs/<job_id>/cancel
```

**Resume** a FAILED job (it runs again from the first step that did not complete, 202):

```bash
curl -s -X POST -H "X-API-Key: dev-key" localhost:8000/jobs/<job_id>/resume
```

Errors always have the same shape: `{"error": {"code": "...", "message": "...", "details": {...}}}`.
Submitting can fail with 401 (key), 413 (over 100 MB), 415 (not CSV, JSON, gzip or zip), 422 (bad
or incompatible pipeline), 409 (idempotency key reused) or 507 (no disk space left to store the file).

## Processing steps implemented

| Step | Parameters | What it does |
|---|---|---|
| `validate` | `expected_type`: `csv` or `json` | Checks the type and every row or item. Reports row count, columns, size and sha256. Output is the input (passthrough). |
| `transform` | `filter` (list of `{column, op, value}`, AND-combined), `transforms` (`{column, op: upper\|lower\|trim}`), `select_columns` | Filters rows, changes text, selects columns. At least one of the three is required. |
| `convert` | `output_format`: `json` or `csv` | CSV → JSON (values stay strings), or JSON → CSV (header is the union of keys). |
| `compress` | `algorithm`: `gzip` | Gzip, deterministic (same input, same bytes). |
| `decompress` | `format` (optional: `gzip` or `zip`) | Gzip, or a zip that contains exactly one file. Size and ratio limits apply. |
| `notify` | `webhook_url` (must be last, at most once) | Posts a signed event (`X-Signature`, `X-Event-Id`). A failed delivery does not fail the job. |

Filter operators: `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `contains`, `in`, `is_empty`, `not_empty`.
Each step can also set `"retry": {"max_attempts": n}` (1 to 10).

Limits: at most 10 steps per pipeline (`MAX_PIPELINE_STEPS`); uploads up to 100 MiB (`MAX_UPLOAD_BYTES`).

## High-level design

### Components

Six containers, one image. Every service except Postgres runs the same code with a different command.

| Service | Command | Responsibility | How many |
|---|---|---|---|
| `api` | `uvicorn pipeline.api.app:create_app --factory` | Accepts uploads, validates the pipeline, streams the file to disk, queues the job. Serves status, downloads, cancel and resume. | Any number (stateless) |
| `worker` | `python -m pipeline.worker` | Claims a job, runs its steps in order, renews its lease (heartbeat), reports progress. | Any number (`--scale worker=N`) |
| `reaper` | `python -m pipeline.maintenance.reaper` | Finds jobs whose heartbeat stopped and requeues them, or fails them after `MAX_RECOVERIES`. Writes status only. | One or more (safe) |
| `cleaner` | `python -m pipeline.maintenance.cleaner` | Sets retention deadlines on finished jobs, deletes expired files and orphans. The only component that deletes files. | One or more (safe) |
| `migrate` | `alembic upgrade head` | Applies the schema; the other services start only after it succeeds. | Runs once |
| `postgres` | `postgres:16` | All state, and the job queue. | One |

```
                 ┌──────────┐   claim (SKIP LOCKED)   ┌──────────┐
 client ──────▶  │   api    │ ───────────────┐        │  worker  │ ×N
  POST /jobs     │ (FastAPI)│                ▼        │ steps,   │
  GET  /jobs/…   └────┬─────┘        ┌────────────┐   │ heartbeat│
                      │              │ postgres   │◀──┤          │
                      │ streamed     │ jobs,      │   └────┬─────┘
                      ▼ writes       │ job_steps, │        │ files
              ┌──────────────┐       │ file_refs  │        ▼
              │ /data volume │◀──────┤            │   ┌──────────┐   ┌──────────┐
              │ (files)      │       └────────────┘◀──│  reaper  │   │ cleaner  │
              └──────────────┘        recovers stale  └──────────┘   └──────────┘
                                      jobs (status only)            deletes expired
                                                                    files and orphans
```

Two ideas carry the design:

- **The database is the single source of truth, and it is also the queue.** Creating a job and queueing
  it is one transaction, so a job is never half-created. Workers pull work with
  `SELECT … FOR UPDATE SKIP LOCKED`, so they never wait for each other or receive the same job.
- **Every worker write is fenced by a lease token.** Each claim increments the job's `lease_token`, and
  every write a worker makes includes "…and the token is still mine". A worker that was presumed dead
  and comes back cannot overwrite the state written by the worker that took over.

### One job, end to end

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as api
    participant F as /data volume
    participant DB as Postgres
    participant W as worker
    C->>A: POST /jobs (file + pipeline JSON)
    A->>A: check key, validate pipeline, check the type chain
    A->>F: stream the file to disk (1 MiB chunks, sha256)
    A->>DB: insert file, job and steps in one transaction
    A-->>C: 202 job_id
    W->>DB: claim the oldest PENDING job (SKIP LOCKED, lease_token + 1)
    Note over W,DB: a heartbeat thread renews the lease every 10 s
    loop each step, in order
        W->>DB: step RUNNING (fenced by the lease token)
        W->>F: read the input, write the output to a temp file, rename it
        W->>DB: register the output and mark the step COMPLETED (one transaction)
    end
    W->>DB: job COMPLETED
    C->>A: GET /jobs/{id}
    A-->>C: status, progress per step, result link
    C->>A: GET /jobs/{id}/result
    A->>F: stream the output file
    A-->>C: 200 and the file
```

### Job and step states

```mermaid
stateDiagram-v2
    direction LR
    [*] --> PENDING: POST /jobs
    PENDING --> PROCESSING: a worker claims it
    PENDING --> CANCELLED: cancel
    PROCESSING --> COMPLETED: last step done
    PROCESSING --> FAILED: a step failed for good, or the worker was lost too often
    PROCESSING --> CANCELLED: cancel seen at a checkpoint
    PROCESSING --> PENDING: retry after backoff, or recovered by the reaper
    FAILED --> PENDING: POST /resume
    COMPLETED --> [*]
    CANCELLED --> [*]
```

```mermaid
stateDiagram-v2
    direction LR
    [*] --> PENDING
    PENDING --> RUNNING: started (attempt + 1)
    PENDING --> SKIPPED: an earlier step failed, or the job was cancelled
    RUNNING --> COMPLETED: output registered
    RUNNING --> FAILED: permanent error, or attempts used up
    RUNNING --> PENDING: transient error (retry), or the worker was lost
    RUNNING --> SKIPPED: cancelled while running
    FAILED --> PENDING: resume
    SKIPPED --> PENDING: resume
```

The PDF's `STEP_1 … STEP_n` states are `PROCESSING` plus `current_step_index`, and `STEP_FAILED` is the
step's own `FAILED` status. The allowed transitions are defined once, in
`src/pipeline/domain/state_machine.py`, and enforced in SQL by every update's `WHERE status = …`.

### Data model

```mermaid
erDiagram
    jobs ||--|{ job_steps : "has, in order"
    file_references ||--o{ jobs : "is the input or output of"
    file_references |o--o{ job_steps : "is the output of"
    jobs {
        uuid id PK
        string status
        int current_step_index
        int lease_token
        timestamptz heartbeat_at
        timestamptz available_at
        int recovery_count
        bool cancel_requested
        string idempotency_key
    }
    job_steps {
        uuid job_id PK
        int step_index PK
        string type
        jsonb params
        string status
        int attempt
        int max_attempts
        int progress_percent
        jsonb result_meta
        string error_type
    }
    file_references {
        uuid id PK
        string kind
        string storage_path
        bigint size
        string sha256
        timestamptz expires_at
        timestamptz deleted_at
    }
```

- `jobs` is both the record of a job and its place in the queue (`status = PENDING` and
  `available_at <= now()` means "claimable").
- `job_steps` has one row per step: its status, attempts, progress, error and output.
- `file_references` describes every file: the input, each step's output, and the final result.
  `expires_at` is the retention deadline and `deleted_at` records that the cleaner removed it.

### Code structure

The code is split into layers. An arrow means "imports"; there are no cycles, and the lower layers know
nothing about the upper ones.

```mermaid
flowchart LR
    api --> steps & db & storage
    worker --> steps & db & storage
    maintenance --> db & storage
    steps --> storage & webhooks & domain
    db --> domain
    storage --> domain
    webhooks --> domain
```

- `domain` (enums, errors, request schema, state machine) depends on nothing.
- `steps` is pure "file in, file out": it never imports `worker`, `db` or `api`. What a step needs from
  the worker (progress reporting, a stop signal) is passed in as small interfaces.
- Each step describes itself: the types it accepts and produces, whether its failure fails the job,
  and its retry default. The executor and the API ask the step instead of checking step names, so a new
  step is one module and one registry line ([Adding a step](#adding-a-step)).
- All SQL is in `db/repositories`; business code never writes queries.

### How reliability is achieved

| Concern | Mechanism | Details |
|---|---|---|
| Files up to 100 MB | Everything is streamed: upload in 1 MiB chunks, rows read and written one at a time. Measured peak: 2.9 MB of Python memory for a 107 MB file through four steps. | [DECISIONS §1](DECISIONS.md#1-large-file-handling) |
| A step fails | Permanent errors (bad data) fail the job at once. Transient errors (network, timeouts) and unexpected ones are retried with exponential backoff and jitter. Completed steps are never run again. | [DECISIONS §2](DECISIONS.md#2-step-failure-strategy) |
| A worker dies or hangs | Its heartbeat stops; the reaper requeues the job; the next worker resumes from the first unfinished step. The dead worker's late writes are refused by the lease token. | [Recovery](DECISIONS.md#architectural-decisions) |
| Two workers, one job | `SKIP LOCKED` claim plus lease-token fencing. | [Queue](DECISIONS.md#architectural-decisions) |
| Partial files | Outputs are written to a temp file, synced and renamed. A reader sees no file or a complete file. | [DECISIONS §1](DECISIONS.md#1-large-file-handling) |
| Duplicate requests | `Idempotency-Key`: the same request returns the same job, a different request with the same key gets 409. | [Known limits](DECISIONS.md#known-limits) |
| Disk full | A step that hits `ENOSPC` is retried as transient with the message "disk full"; an upload gets 507. The temp file is removed either way. | [DECISIONS §2](DECISIONS.md#2-step-failure-strategy) |
| Postgres unavailable | The worker loop logs the error and retries with a growing wait (1 s to 30 s) instead of exiting. A job that was running is requeued by the reaper once the database is back. | [Recovery](DECISIONS.md#architectural-decisions) |
| A stored file deleted or changed | Before each step, the input's size and SHA-256 are checked against its database row. A mismatch fails the step as permanent: "input file is missing" or "input file was modified". | [DECISIONS §2](DECISIONS.md#2-step-failure-strategy) |
| Disk filling up | The cleaner removes a finished job's files after `RETENTION_HOURS`, and orphans after `ORPHAN_GRACE_HOURS`. It never touches an active job. | [DECISIONS §3](DECISIONS.md#3-file-cleanup-strategy) |
| Webhook down | Retried; a webhook that cannot be delivered does not fail the job. Signed, deduplicated by `event_id`, SSRF-checked. | [Webhooks](DECISIONS.md#architectural-decisions) |
| Progress | Bytes consumed per step, written at most every 2 s, fenced by the lease token. | [DECISIONS §4](DECISIONS.md#4-progress-tracking) |

### Where files live

```
/data/jobs/<job_id>/input/<sanitised original name>      the upload
/data/jobs/<job_id>/l<lease_token>/step<n>_<type>.bin     one file per step that writes output
```

The lease token is part of the path, so a worker that lost its job can never overwrite a file written by
the worker that took over. The real type of each file is stored in `file_references`; downloads get a
proper name and extension.

## Adding a step

A step describes itself, so nothing outside its own module needs to change:

1. **Params model** in `src/pipeline/domain/pipeline_spec.py`, plus its entry in the `StepSpec` union
   (this is what validates requests at the API boundary).
2. **A runner module** in `src/pipeline/steps/`: a `StepRunner` subclass with `name`, `run()`, and any
   of these declarations it needs:
   - `accepts` and `output_type()`: which input types it takes and what it produces (checked for
     the whole chain at upload, and again before the step runs);
   - `failure_fails_job`: `False` if a failure should still complete the job (as `notify` does);
   - `max_attempts_setting`: the setting that holds its default number of attempts;
   - `from_settings()`: how to build it from the configuration (limits, secrets).
3. **One line** in `src/pipeline/steps/registry.py`.

The executor, the API and the chain check are not edited. A new conversion pair is one function and
one entry in `CONVERTERS` (`src/pipeline/steps/convert.py`). `tests/unit/test_registry.py` registers a
step from outside the package to prove it.

## Sample data and demos

```bash
make sample-data                       # writes samples/: good files and broken ones
uv run python scripts/run_chains.py    # six example pipelines, results printed in the terminal
```

The broken samples show the failure paths: `broken_ragged.csv` (wrong number of fields, reported with the
line), `broken_quote.csv` (unclosed quote), `broken_encoding.csv` (not UTF-8), and `broken_json.json`
(an object, not an array, refused at upload).

## Configuration

All settings are environment variables (see `.env.example`). The defaults are safe for local use.

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgresql+psycopg://pipeline:pipeline@localhost:5432/pipeline` | Postgres |
| `STORAGE_ROOT` | `data` (`/data` in the image) | where files are stored |
| `API_KEYS` | `dev-key` | comma-separated keys accepted by the API |
| `MAX_UPLOAD_BYTES` | 104857600 | largest upload (100 MiB) |
| `MAX_PIPELINE_STEPS` | 10 | steps per pipeline |
| `RETENTION_HOURS` | 24 | how long a finished job's files are kept |
| `ORPHAN_GRACE_HOURS` | 2 | age before a file with no database row is removed (longer than the longest job) |
| `CLEANER_INTERVAL_SECONDS` | 300 | how often the cleaner runs |
| `RETRY_MAX_ATTEMPTS_DEFAULT` / `_NOTIFY` | 2 / 5 | attempts per step |
| `RETRY_BACKOFF_BASE_SECONDS` / `_MAX_SECONDS` | 2 / 60 | exponential backoff with jitter |
| `HEARTBEAT_INTERVAL_SECONDS` | 10 | how often a worker renews its lease |
| `HEARTBEAT_TIMEOUT_SECONDS` | 60 | a job silent for longer is recovered by the reaper |
| `STALL_TIMEOUT_SECONDS` | 120 | a step without progress for this long stops renewing its lease |
| `STEP_TIMEOUT_SECONDS` | 900 | a step running longer is stopped at a checkpoint and retried |
| `MAX_RECOVERIES` | 3 | recoveries before a job fails as "worker lost too many times" |
| `REAPER_INTERVAL_SECONDS` | 30 | how often the reaper runs |
| `PROGRESS_MIN_INTERVAL_SECONDS` | 2 | at most one progress write per interval per step |
| `WORKER_POLL_INTERVAL_SECONDS` | 1 | how often an idle worker checks the queue |
| `WEBHOOK_SECRET` | dev value | HMAC key for webhook signatures. **Change it outside development.** |
| `WEBHOOK_TIMEOUT_SECONDS` | 5 | per webhook request |
| `WEBHOOK_ALLOW_PRIVATE` / `WEBHOOK_ALLOW_HTTP` | false / false | **local demos only**: allow private addresses and plain http |
| `PUBLIC_BASE_URL` | empty | prefix for result links in webhook payloads |
| `MAX_DECOMPRESSED_BYTES` | 524288000 | size limit for decompressed data |
| `MAX_COMPRESSION_RATIO` | 100 | ratio limit for zip members above 1 MiB |
| `MAX_JSON_COLUMNS` | 1000 | width limit for JSON to CSV |
| `LOG_LEVEL` | INFO | structured JSON logs go to stdout |

## Operations

- **Scale workers:** `docker compose up -d --scale worker=3`. Workers claim jobs independently.
- **Logs:** JSON, one event per line, each with `job_id`, `step_index` and `lease_token` where relevant.
  Follow them with `make logs`.
- **Health:** `GET /healthz` checks the database.
- **Recovery:** a worker that dies is detected by its silent heartbeat, and its job is requeued.
  `tests/integration/test_recovery.py` kills a worker mid-step to show this.

## Project layout

```
src/pipeline/
  api/          HTTP: routes, auth, streamed upload, error shape
  config.py     settings from the environment
  db/           models, Alembic-managed schema, fenced repositories
  domain/       enums, errors, pipeline definition (request schema), state machine
  maintenance/  reaper (recovers abandoned jobs) and cleaner (retention, orphans)
  steps/        one module per step (each declares its own type rules);
                registry.py builds runners from settings; chain.py checks a pipeline
  storage/      atomic writes, content sniffing, safe paths
  webhooks/     URL check (SSRF), signing, HTTP client, payload
  worker/       claim loop, executor, lease monitor, progress
migrations/     Alembic revisions
tests/          unit/ (no database) and integration/ (API, worker and database together)
scripts/        demos and the sample-data generator
```

## Known limits

Listed with their reasons in [DECISIONS.md](DECISIONS.md). The most important:

- Delivery of webhooks is at least once. The receiver must deduplicate on `event_id`.
- The SSRF check resolves the host once for the check and once for the request (DNS rebinding is not
  prevented).
- Progress is per step, and a step shorter than the write interval goes straight from 0 to 100%.
- Uploads are spooled by the framework before the size limit is applied, so an oversized request is
  refused after it arrives, not while it is streaming.
