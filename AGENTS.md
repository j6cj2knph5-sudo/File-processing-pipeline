# AGENTS.md

Instructions for coding agents working in this repository. Humans: start with [README.md](README.md)
(how it works) and [DECISIONS.md](DECISIONS.md) (why).

## What this is

A file processing pipeline: an HTTP API takes a file and a list of steps, workers run the steps in the
background, results are downloaded later. Python 3.12, FastAPI, SQLAlchemy 2 (sync), Postgres 16 (also
the job queue), Docker Compose. Services: `api`, `worker`, `reaper`, `cleaner`, `migrate`, `postgres`.

## Commands

| Task | Command | Needs |
|---|---|---|
| Install | `uv sync` | uv |
| Lint (must stay clean) | `make lint` | — |
| Auto-fix and format | `make fmt` | — |
| Unit tests | `make test-unit` | — |
| All tests except the slow one | `make test-fast` | `make db-up` first |
| Everything, as CI would | `make test` | Docker (runs in the `tests` container) |
| Start the stack | `make up` (API on :8000, key `dev-key`) | Docker |
| Stop the stack | `make down` (keeps volumes) | — |
| New migration | `uv run alembic revision --autogenerate -m "…"`, then read and fix it | Postgres |
| Demo | `uv run python scripts/run_chains.py` (six pipelines, results printed) | running stack |

Before reporting a change as done: `make lint` and `make test-fast` pass. For changes to the
Dockerfile, compose, the worker or migrations, also run `make test`.

## Where things are

```
src/pipeline/
  domain/        enums, errors, request schema (pipeline_spec.py), state machine. Imports nothing.
  storage/       AtomicWriter (temp + fsync + rename), sniff (type from content), safe paths
  steps/         one module per step; base.py (contract), registry.py (builds runners from settings),
                 chain.py (type check of a pipeline), io/ (streaming CSV/JSON readers and writers)
  webhooks/      SSRF check, HMAC signing, HTTP client, payload
  db/            models, session, repositories/ (all SQL lives here)
  api/           app factory, deps (auth, session), routes/, errors (one JSON error shape)
  worker/        main (claim loop), executor (runs a job), monitor (heartbeat, cancel, timeout),
                 progress, backoff
  maintenance/   reaper (recovers jobs whose heartbeat stopped), cleaner (retention, orphans)
migrations/      Alembic
tests/unit/      no database; tests/integration/ real Postgres, API and worker together
```

## Rules that must not be broken

1. **Never read a whole user file into memory.** Stream in chunks or rows. A `.read()` without a size
   on user data is a bug. The slow test `tests/integration/test_large_file.py` enforces a 50 MB peak.
2. **Every worker write is fenced by the lease token.** Use the repository functions in
   `db/repositories/jobs.py` and `steps.py`; never write `UPDATE jobs …` from worker code. A fenced
   write returns `False` when the lease is lost (stop quietly). A step write whose step is in the wrong
   state, while the lease is still held, raises `InvalidTransitionError` (that is a bug, not a lost
   lease).
3. **Write files with `AtomicWriter`.** Mark a step COMPLETED only after its output is renamed into
   place, in the same transaction that registers the file.
4. **A step's input is verified before use** (size and sha256 against its `files` row, in the
   executor). Keep `size` and `sha256` correct when registering a file.
5. **Only the cleaner deletes files**, only for jobs in a final state, under the job's row lock.
6. **Layering.** `steps/` must not import `worker`, `db` or `api`. `domain/` imports nothing from the
   project. Steps never call `get_settings()`; the registry builds them from settings.
7. **No step-name checks outside `steps/`.** If the executor or the API needs to know something about a
   step, add a declaration on `StepRunner` (see `steps/base.py`) instead of `if step == "…"`.
8. **No `eval`, `exec` or free-form expressions**, including in filters (the operator set is closed).
9. **Error shape and messages.** API errors subclass `ApiError` (`domain/errors.py`) and leave as
   `{"error": {"code", "message", "details"}}`. Tests match on step error messages: keep them stable.
10. **Every setting must take effect.** A new field in `config.py` needs a use, an entry in
   `docker-compose.yml` (`x-app-env`) if containers should honour it, and a row in the README table.
   Four settings were once defined but ignored (three limits and the step time limit); do not repeat
   that.

## Adding a step

1. Params model and step model in `domain/pipeline_spec.py`, and add it to the `StepSpec` union.
2. A module in `steps/` with a `StepRunner` subclass: `name`, `run(ctx)`, and only the declarations
   that differ from the defaults (`accepts`, `output_type`, `failure_fails_job`,
   `max_attempts_setting`, `from_settings`). Report progress with `ctx.checkpoint(bytes_read)` every
   `CHECKPOINT_EVERY_ROWS` rows; raise `PermanentStepError` (bad data) or `TransientStepError`
   (retryable).
3. One line in `steps/registry.py`.
4. Unit tests on files (see `tests/unit/test_steps_*.py`), and a chain in
   `tests/integration/test_pipeline_chains.py`.

A new conversion pair is one function and one entry in `CONVERTERS` (`steps/convert.py`).

## Tests: conventions and traps

- Integration tests use their **own database, `pipeline_test`**, created on first use. Never point
  them at the stack's database: a running worker claims test jobs (this happened once).
- The `system` fixture (`tests/pipeline_system.py`) runs the real API and worker in-process:
  `system.submit(...)`, `system.work()`, `system.drain()`, `system.job(id)`.
- To replace a step in a test, patch `pipeline.worker.executor.get_runner`, and capture the original
  **once at import** (`ORIGINAL_GET_RUNNER = executor.get_runner`). Capturing it inside a helper after
  another patch nests the fakes.
- `system.work()` runs a job to the end. To get a job that is PROCESSING (a "dead worker"), claim it
  with `claim_next` and stop.
- Test files must have **unique names** across `unit/` and `integration/` (pytest import clash).
- Mark tests over a few seconds with `@pytest.mark.slow`.
- Tests that change settings through environment variables must call `get_settings.cache_clear()`.

## Process

- One branch per change, merged into `main` with `--no-ff` after lint and tests pass.
- Every change that alters behaviour updates `DECISIONS.md` (what was decided, why, measured numbers,
  known limits) and, if user-visible, the README.
- Do not write `AI_USAGE.md` or section 5 of `DECISIONS.md`: they belong to the author.
- Never commit `.env`, tokens or generated data (`samples/`, `data/`).
- The Docker image has two targets: `runtime` (default for the services) and `test`. Compose must name
  the target in every `build:`; a missing target once made every service run pytest.
