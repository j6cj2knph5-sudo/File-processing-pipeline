# File Processing Pipeline

An HTTP service that accepts a file and a list of processing steps, runs the steps in the background,
and returns the result. It is built as a set of cooperating services on Postgres: an API, workers,
a reaper that recovers abandoned work, and a cleaner that removes expired files.

- **Steps:** `validate`, `transform` (filter, select, upper/lower/trim), `convert` (CSV ⇄ JSON),
  `compress` and `decompress` (gzip, single-file zip), `notify` (signed webhook).
- **Reliability:** streamed uploads and processing (bounded memory), retries with backoff, lease-fenced
  workers, crash recovery, cancellation, resume, retention and cleanup.
- **Design decisions and trade-offs:** [DECISIONS.md](DECISIONS.md). Read it first.

## Architecture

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

The database is the single source of truth, and it is also the queue. Every worker write is fenced
by the job's lease token, so a worker that lost its job cannot overwrite the new owner's state.

## Quick start

Requirements: Docker (Docker Desktop, or Colima on macOS), and optionally uv and Python 3.12 for running
tests on the host.

```bash
cp .env.example .env          # optional: change API_KEYS and the Postgres password
make up                       # builds the image and starts api, worker, reaper and cleaner
curl localhost:8000/healthz   # {"status":"ok","database":"ok"}
```

On macOS with Colima instead of Docker Desktop: `colima start --vm-type vz --cpu 2 --memory 4`, then the
same commands. The compose file is runtime-neutral.

Stop with `make down` (the data volumes are kept). `make db-reset` deletes the database.

## Example API calls

The examples use the development key `dev-key`. Set `API_KEYS` for anything else.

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

## Steps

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
uv run python scripts/run_cancel.py    # cancel while pending, and while running
uv run python scripts/run_progress.py  # live progress of a large job
uv run python scripts/run_cleanup.py   # retention: files removed, download returns 410
uv run python scripts/run_webhook.py --url http://host.docker.internal:9000/hook
                                       # a real receiver; see the script for the demo-only flags
```

The broken samples show the failure paths: `broken_ragged.csv` (wrong number of fields, reported with the
line), `broken_quote.csv` (unclosed quote), `broken_encoding.csv` (not UTF-8), and `broken_json.json`
(an object, not an array, refused at upload).

## Tests

```bash
make test           # the whole suite in the test container (unit, integration, the 100 MB test)
make test-fast      # on the host, without the slow test (needs uv and make db-up)
make test-unit      # pure unit tests, no database
```

The integration tests use their own database (`pipeline_test`), created on first use, so they never
touch the data of a running stack. The 100 MB test checks that Python memory stays under 50 MB while a
107 MB CSV goes through four steps (measured: 2.9 MB).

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
- **Recovery:** a worker that dies is detected by its silent heartbeat, and its job is requeued. The
  demo in the scripts' docstrings kills a worker mid-run to show this.

## Project layout

```
src/pipeline/
  api/          HTTP: routes, auth, streamed upload, error shape
  config.py     settings from the environment
  db/           models, Alembic-managed schema, fenced repositories
  domain/       enums, errors, pipeline definition, type rules, state machine
  maintenance/  reaper (recovers abandoned jobs) and cleaner (retention, orphans)
  steps/        one module per step; registry.py maps names to steps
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
