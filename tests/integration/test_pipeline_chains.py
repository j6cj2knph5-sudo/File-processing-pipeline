"""T10: every step type chained through the real API and worker.

Each test uploads a real file, runs the whole pipeline, and checks the final bytes against a
value computed independently of the pipeline code.
"""

import gzip
import io
import json
import zipfile
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.orm import Session

from factories import make_csv, make_json
from pipeline.steps.io.csv_io import CsvSource
from pipeline_system import System

PEOPLE = [
    ["bob", "bob@example.com", 30],
    ["ann", "ann@example.com", 17],
    ["cat", "", 45],
    ["dan", "  DAN@example.com ", 22],
]
PEOPLE_JSON = [
    {"name": "bob", "email": "bob@example.com", "age": 30},
    {"name": "ann", "email": "ann@example.com", "age": 17},
    {"name": "cat", "email": "", "age": 45},
    {"name": "dan", "email": "  DAN@example.com ", "age": 22},
]


def csv_of(rows) -> bytes:
    with_header = [["name", "email", "age"], *rows]
    return "".join(",".join(str(c) for c in row) + "\n" for row in with_header).encode()


def read_csv_bytes(data: bytes) -> tuple[list[str], list[list[str]]]:
    """Parse bytes with the same reader the pipeline uses (strict, BOM-aware)."""
    import tempfile

    with tempfile.NamedTemporaryFile(suffix=".csv") as tmp:
        tmp.write(data)
        tmp.flush()
        with CsvSource(Path(tmp.name)) as source:
            return source.header, [row.values for row in source.rows()]


def step(name: str, **params) -> dict:
    return {"step": name, "params": params}


def download(system: System, job_id: str) -> bytes:
    response = system.client.get(f"/jobs/{job_id}/result", headers={"X-API-Key": "key-a"})
    assert response.status_code == 200, response.text
    return response.content


def run_job(system: System, data: bytes, steps: list[dict], name: str = "in.csv") -> dict:
    job_id = system.submit(data, steps, name=name)
    system.drain()
    job = system.job(job_id)
    assert job["status"] == "COMPLETED", job.get("error")
    return {"id": job_id, "job": job}


# --- chains ----------------------------------------------------------------------------------


class TestChains:
    def test_filter_transform_select_convert_compress(self, system: System, tmp_path: Path) -> None:
        """The example pipeline of the assignment, extended with a row filter."""
        data = make_csv(tmp_path / "in.csv", PEOPLE).read_bytes()
        steps = [
            step("validate", expected_type="csv"),
            step(
                "transform",
                filter=[{"column": "age", "op": "gte", "value": 22}],
                transforms=[{"column": "name", "op": "upper"}],
                select_columns=["name", "email"],
            ),
            step("convert", output_format="json"),
            step("compress", algorithm="gzip"),
        ]
        result = run_job(system, data, steps)

        output = json.loads(gzip.decompress(download(system, result["id"])))
        assert output == [
            {"name": "BOB", "email": "bob@example.com"},
            {"name": "CAT", "email": ""},
            {"name": "DAN", "email": "  DAN@example.com "},
        ]

    def test_compress_then_decompress_returns_the_input(
        self, system: System, tmp_path: Path
    ) -> None:
        data = make_csv(tmp_path / "in.csv", PEOPLE).read_bytes()
        result = run_job(system, data, [step("compress", algorithm="gzip"), step("decompress")])
        assert download(system, result["id"]) == data
        assert result["job"]["result"]["content_type"] == "text/csv"

    def test_zip_archive_is_unpacked_then_processed(self, system: System, tmp_path: Path) -> None:
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr("people.csv", csv_of(PEOPLE))
        steps = [
            step("decompress"),  # type unknown until the archive is opened
            step("validate", expected_type="csv"),
            step("transform", select_columns=["name"]),
            step("convert", output_format="json"),
        ]
        result = run_job(system, buffer.getvalue(), steps, name="archive.zip")

        assert json.loads(download(system, result["id"])) == [
            {"name": "bob"}, {"name": "ann"}, {"name": "cat"}, {"name": "dan"},
        ]  # fmt: skip

    def test_gzip_json_is_unpacked_validated_and_converted(
        self, system: System, tmp_path: Path
    ) -> None:
        data = gzip.compress(json.dumps(PEOPLE_JSON).encode())
        steps = [
            step("decompress"),
            step("validate", expected_type="json"),
            step("convert", output_format="csv"),
        ]
        result = run_job(system, data, steps, name="people.json.gz")

        header, rows = read_csv_bytes(download(system, result["id"]))
        assert header == ["name", "email", "age"]
        assert rows[0] == ["bob", "bob@example.com", "30"]

    def test_json_filtered_then_csv_then_selected(self, system: System, tmp_path: Path) -> None:
        data = make_json(tmp_path / "in.json", PEOPLE_JSON).read_bytes()
        steps = [
            step("validate", expected_type="json"),
            step("transform", filter=[{"column": "age", "op": "gt", "value": 20}]),
            step("convert", output_format="csv"),
            step("transform", select_columns=["name"]),
        ]
        result = run_job(system, data, steps, name="people.json")

        assert download(system, result["id"]) == b"name\nbob\ncat\ndan\n"

    def test_csv_to_json_and_back_keeps_every_cell(self, system: System, tmp_path: Path) -> None:
        data = make_csv(tmp_path / "in.csv", PEOPLE).read_bytes()
        steps = [
            step("validate", expected_type="csv"),
            step("convert", output_format="json"),
            step("convert", output_format="csv"),
        ]
        result = run_job(system, data, steps)
        assert read_csv_bytes(download(system, result["id"])) == read_csv_bytes(data)

    def test_ten_steps_the_maximum_length(self, system: System, tmp_path: Path) -> None:
        data = make_csv(tmp_path / "in.csv", PEOPLE).read_bytes()
        steps = [
            step("validate", expected_type="csv"),
            step("transform", transforms=[{"column": "name", "op": "upper"}]),
            step("convert", output_format="json"),
            step("transform", transforms=[{"column": "name", "op": "lower"}]),
            step("convert", output_format="csv"),
            step("compress", algorithm="gzip"),
            step("decompress", format="gzip"),
            step("validate", expected_type="csv"),
            step("transform", select_columns=["name"]),
            step("convert", output_format="json"),
        ]
        result = run_job(system, data, steps)

        assert len(result["job"]["steps"]) == 10
        assert json.loads(download(system, result["id"]))[0] == {"name": "bob"}

    def test_every_intermediate_output_can_be_downloaded(
        self, system: System, tmp_path: Path
    ) -> None:
        data = make_csv(tmp_path / "in.csv", PEOPLE).read_bytes()
        steps = [
            step("validate", expected_type="csv"),
            step("transform", select_columns=["name"]),
            step("convert", output_format="json"),
            step("compress", algorithm="gzip"),
        ]
        result = run_job(system, data, steps)

        outputs = [s["output_url"] for s in result["job"]["steps"]]
        assert outputs[0] is None  # validate passes its input through
        assert all(outputs[1:]), outputs
        for index in (1, 2):
            response = system.client.get(
                f"/jobs/{result['id']}/steps/{index}/result", headers={"X-API-Key": "key-a"}
            )
            assert response.status_code == 200
        assert gzip.decompress(download(system, result["id"]))  # final output is gzip

    def test_every_output_is_recorded_as_a_file_reference(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        data = make_csv(tmp_path / "in.csv", PEOPLE).read_bytes()
        result = run_job(
            system,
            data,
            [step("transform", select_columns=["name"]), step("convert", output_format="json")],
        )
        kinds = (
            db_session.execute(
                text(
                    "SELECT f.kind FROM job_steps s "
                    "JOIN file_references f ON f.id = s.output_file_id "
                    "WHERE s.job_id = :id ORDER BY s.step_index"
                ),
                {"id": result["id"]},
            )
            .scalars()
            .all()
        )
        assert kinds == ["INTERMEDIATE", "OUTPUT"]


# --- failures in the middle of a chain --------------------------------------------------------


class TestMidChainFailures:
    def test_bad_number_in_the_middle_stops_the_chain_and_keeps_earlier_outputs(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        bad = csv_of([["bob", "b@x.com", 30], ["ann", "a@x.com", "thirty"]])
        job_id = system.submit(
            bad,
            [
                step("validate", expected_type="csv"),
                step("transform", filter=[{"column": "age", "op": "gt", "value": 1}]),
                step("convert", output_format="json"),
                step("compress", algorithm="gzip"),
            ],
        )
        system.drain()

        job = system.job(job_id)
        assert job["status"] == "FAILED"
        assert [s["status"] for s in job["steps"]] == ["COMPLETED", "FAILED", "SKIPPED", "SKIPPED"]
        assert "line 3" in job["steps"][1]["error_message"]
        assert job["error"]["step_index"] == 1
        assert job["result"] is None

    def test_a_failed_chain_leaves_no_temporary_files(self, system: System, tmp_path: Path) -> None:
        bad = csv_of([["bob", "b@x.com", "x"]])
        system.submit(
            bad,
            [
                step("validate", expected_type="csv"),
                step("transform", filter=[{"column": "age", "op": "gt", "value": 1}]),
            ],
        )
        system.drain()
        assert not [p for p in system.store.rglob("*") if p.name.endswith(".tmp")]

    def test_an_incompatible_pipeline_is_refused_before_anything_runs(
        self, system: System, db_session: Session, tmp_path: Path
    ) -> None:
        data = make_csv(tmp_path / "in.csv", PEOPLE).read_bytes()
        bad_chain = [step("compress", algorithm="gzip"), step("convert", output_format="json")]
        response = system.client.post(
            "/jobs",
            headers={"X-API-Key": "key-a"},
            data={"pipeline": json.dumps({"pipeline": bad_chain})},
            files={"file": ("in.csv", data, "text/csv")},
        )  # fmt: skip
        assert response.status_code == 422
        assert response.json()["error"]["details"] == {"step_index": 1}
        count = db_session.execute(text("SELECT count(*) FROM jobs")).scalar_one()
        assert count == 0

    def test_notify_is_accepted_but_not_yet_implemented(
        self, system: System, tmp_path: Path
    ) -> None:
        """Temporary: notify arrives in T13. Until then the job fails with a clear message."""
        data = make_csv(tmp_path / "in.csv", PEOPLE).read_bytes()
        job_id = system.submit(
            data,
            [
                step("validate", expected_type="csv"),
                step("notify", webhook_url="https://example.com/h"),
            ],
        )
        system.drain()
        job = system.job(job_id)
        assert job["status"] == "FAILED"
        assert "not available" in job["error"]["message"]
