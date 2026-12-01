"""A ~100 MB file through every data step, with Python memory checked against a bound.

Marked `slow`: excluded by `make test-fast`. The file is written to disk in pieces, and the job is
created directly in the database (not through the upload endpoint, which would hold the whole body
in the test process).
"""

import gzip
import tracemalloc
from uuid import uuid4

import ijson
import pytest
from sqlalchemy import text

from pipeline.db.repositories.files import create_file
from pipeline.db.repositories.jobs import StepDraft, create_job
from pipeline.domain.enums import FileKind
from pipeline.storage.local import sha256_file
from pipeline.worker.main import run_once
from pipeline_system import System

TARGET_BYTES = 100 * 1024 * 1024
PEAK_BOUND_BYTES = 50 * 1024 * 1024  # the plan's bound for Python memory during processing
ROWS_PER_PIECE = 100_000


def write_100mb_csv(path) -> int:
    """Write the file in pieces so that the generator itself uses little memory."""
    rows = 0
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write("id,name,email,note\n")
        while f.tell() < TARGET_BYTES:
            f.writelines(
                f"{rows + i},user{rows + i},user{rows + i}@example.com,{'x' * 40}\n"
                for i in range(ROWS_PER_PIECE)
            )
            rows += ROWS_PER_PIECE
    return rows


@pytest.mark.slow
def test_100mb_csv_through_four_steps_stays_within_the_memory_bound(system: System) -> None:
    relative = f"jobs/{uuid4()}/input/big.csv"
    path = system.storage.resolve(relative)
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = write_100mb_csv(path)
    size = path.stat().st_size
    assert size >= TARGET_BYTES

    steps = [
        StepDraft("validate", {"expected_type": "csv"}, 2),
        StepDraft("transform", {"transforms": [{"column": "name", "op": "upper"}]}, 2),
        StepDraft("convert", {"output_format": "json"}, 2),
        StepDraft("compress", {"algorithm": "gzip"}, 2),
    ]
    with system.sessions() as session:
        file_row = create_file(
            session,
            kind=FileKind.INPUT,
            storage_path=relative,
            original_filename="big.csv",
            size=size,
            content_type="text/csv",
            sha256=sha256_file(path),  # the worker checks it before each step
        )
        job = create_job(session, api_key_id="large", input_file_id=file_row.id, steps=steps,
                         max_recoveries=3)  # fmt: skip
        session.commit()
        job_id = job.id

    tracemalloc.start()
    try:
        assert run_once(system.sessions, system.storage, "large-test") is True
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    print(
        f"\npeak Python memory over the whole job: {peak / 1e6:.1f} MB ({size / 1e6:.0f} MB input)"
    )
    assert peak < PEAK_BOUND_BYTES, f"peak Python memory {peak / 1e6:.1f} MB exceeds the bound"

    with system.sessions() as session:
        status = session.execute(
            text("SELECT status FROM jobs WHERE id = :id"), {"id": job_id}
        ).scalar_one()
        transform_meta = session.execute(
            text("SELECT result_meta FROM job_steps WHERE job_id = :id AND step_index = 1"),
            {"id": job_id},
        ).scalar_one()
    assert status == "COMPLETED"
    assert transform_meta["rows_in"] == rows  # every row was read, none lost

    with system.sessions() as session:
        output = session.execute(
            text("SELECT storage_path FROM file_references WHERE kind = 'OUTPUT'"),
        ).scalar_one()
    count = 0
    first = None
    with gzip.open(system.storage.resolve(output), "rb") as gz:
        for item in ijson.items(gz, "item"):  # streamed: the output is never loaded whole
            if first is None:
                first = item
            count += 1
    assert count == rows  # every row came out
    expected_first = {"id": "0", "name": "USER0", "email": "user0@example.com", "note": "x" * 40}
    assert first == expected_first
