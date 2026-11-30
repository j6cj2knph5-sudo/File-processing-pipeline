"""The checkpoint for T7: many workers claiming at once never receive the same job twice."""

import uuid
from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import text
from sqlalchemy.orm import Session, sessionmaker

from pipeline.db.repositories.files import create_file
from pipeline.db.repositories.jobs import StepDraft, claim_next, create_job
from pipeline.domain.enums import FileKind

JOBS = 200
WORKERS = 8
STEP = [StepDraft(type="validate", params={"expected_type": "csv"}, max_attempts=2)]


def seed_jobs(session_factory: sessionmaker[Session], count: int) -> set[uuid.UUID]:
    session = session_factory()
    ids: set[uuid.UUID] = set()
    for _ in range(count):
        file = create_file(
            session,
            kind=FileKind.INPUT,
            storage_path=f"jobs/{uuid.uuid4()}/input/in.csv",
            original_filename="in.csv",
            size=1,
            content_type="text/csv",
            sha256="e" * 64,
        )
        ids.add(
            create_job(
                session, api_key_id="k", input_file_id=file.id, steps=STEP, max_recoveries=3
            ).id
        )
    session.commit()
    session.close()
    return ids


def drain_queue(session_factory: sessionmaker[Session], worker: str) -> list[uuid.UUID]:
    """Claim until the queue is empty, each claim in its own transaction."""
    claimed: list[uuid.UUID] = []
    while True:
        session = session_factory()
        try:
            job = claim_next(session, worker_id=worker)
            session.commit()
        finally:
            session.close()
        if job is None:
            return claimed
        claimed.append(job.id)


def test_every_job_is_claimed_exactly_once(db_session, session_factory, engine) -> None:
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE job_steps, jobs, file_references RESTART IDENTITY CASCADE"))
    expected = seed_jobs(session_factory, JOBS)

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = [pool.submit(drain_queue, session_factory, f"worker-{n}") for n in range(WORKERS)]
        results = [future.result() for future in futures]

    claimed = [job_id for batch in results for job_id in batch]
    assert len(claimed) == JOBS, "some jobs were never claimed"
    assert len(set(claimed)) == JOBS, "a job was claimed more than once"
    assert set(claimed) == expected
    assert sum(1 for batch in results if batch) > 1, "the work was not shared between workers"


def test_claim_skips_a_row_locked_by_another_worker(db_session, session_factory, engine) -> None:
    """A slow worker holding a lock must not block the others: they take the next job."""
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE job_steps, jobs, file_references RESTART IDENTITY CASCADE"))
    seed_jobs(session_factory, 2)

    slow = session_factory()
    slow.execute(
        text(
            "SELECT id FROM jobs WHERE status = 'PENDING' "
            "ORDER BY created_at, id LIMIT 1 FOR UPDATE"
        )
    )  # holds the lock until we roll back

    fast = session_factory()
    try:
        job = claim_next(fast, worker_id="fast")
        fast.commit()
        assert job is not None, "the claim waited on a locked row instead of skipping it"
    finally:
        fast.close()
        slow.rollback()
        slow.close()
