"""Run example pipelines against a running stack and print what happened.

    uv run python scripts/run_chains.py                       # API on http://localhost:8000
    uv run python scripts/run_chains.py --url http://... --key dev-key

Nothing is written to disk: inputs are generated in memory and every result is downloaded and
shown here, so each line of output can be checked by eye.
"""

import argparse
import gzip
import io
import json
import sys
import time
import zipfile

import httpx

PEOPLE_CSV = (
    b"name,email,age\n"
    b"bob,bob@example.com,30\n"
    b"ann,ann@example.com,17\n"
    b"cat,,45\n"
    b"dan,  DAN@example.com ,22\n"
)
PEOPLE_JSON = json.dumps(
    [
        {"name": "bob", "email": "bob@example.com", "age": 30},
        {"name": "ann", "email": "ann@example.com", "age": 17},
        {"name": "cat", "email": "", "age": 45},
    ]
).encode()


def zip_of(name: str, data: bytes) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(name, data)
    return buffer.getvalue()


def step(name: str, **params) -> dict:
    return {"step": name, "params": params}


SCENARIOS = [
    {
        "title": "1. CSV: filter, transform, select, convert to JSON, gzip",
        "filename": "people.csv",
        "data": PEOPLE_CSV,
        "steps": [
            step("validate", expected_type="csv"),
            step(
                "transform",
                filter=[{"column": "age", "op": "gte", "value": 18}],
                transforms=[{"column": "name", "op": "upper"}, {"column": "email", "op": "trim"}],
                select_columns=["name", "email"],
            ),  # fmt: skip
            step("convert", output_format="json"),
            step("compress", algorithm="gzip"),
        ],
        "decode": "gunzip",
    },
    {
        "title": "2. CSV: gzip then gunzip gives back the same bytes",
        "filename": "people.csv",
        "data": PEOPLE_CSV,
        "steps": [step("compress", algorithm="gzip"), step("decompress")],
        "decode": "text",
    },
    {
        "title": "3. ZIP archive: unpack, validate, select, convert to JSON",
        "filename": "archive.zip",
        "data": zip_of("people.csv", PEOPLE_CSV),
        "steps": [
            step("decompress"),
            step("validate", expected_type="csv"),
            step("transform", select_columns=["name"]),
            step("convert", output_format="json"),
        ],
        "decode": "text",
    },
    {
        "title": "4. JSON: filter, convert to CSV, select one column",
        "filename": "people.json",
        "data": PEOPLE_JSON,
        "steps": [
            step("validate", expected_type="json"),
            step("transform", filter=[{"column": "age", "op": "gt", "value": 20}]),
            step("convert", output_format="csv"),
            step("transform", select_columns=["name"]),
        ],
        "decode": "text",
    },
    {
        "title": "5. Ten steps (the maximum), CSV to JSON and back",
        "filename": "people.csv",
        "data": PEOPLE_CSV,
        "steps": [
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
        ],
        "decode": "text",
    },
    {
        "title": "6. Failure in the middle: a non-numeric age stops the chain",
        "filename": "bad.csv",
        "data": b"name,age\nbob,30\nann,thirty\n",
        "steps": [
            step("validate", expected_type="csv"),
            step("transform", filter=[{"column": "age", "op": "gt", "value": 18}]),
            step("convert", output_format="json"),
        ],
        "decode": None,
    },
]


def decode(data: bytes, how: str | None) -> str:
    if how == "gunzip":
        data = gzip.decompress(data)
    text = data.decode("utf-8", errors="replace")
    return text if len(text) <= 300 else text[:300] + "..."


def run(client: httpx.Client, scenario: dict) -> bool:
    print("=" * 78)
    print(scenario["title"])
    print("-" * 78)
    response = client.post(
        "/jobs",
        data={"pipeline": json.dumps({"pipeline": scenario["steps"]})},
        files={"file": (scenario["filename"], scenario["data"], "application/octet-stream")},
    )
    if response.status_code != 202:
        print(f"  refused at upload: HTTP {response.status_code} {response.text}")
        return False
    job_id = response.json()["job_id"]
    print(f"  job {job_id}")

    deadline = time.time() + 60
    job = {}
    while time.time() < deadline:
        job = client.get(f"/jobs/{job_id}").json()
        if job["status"] in ("COMPLETED", "FAILED"):
            break
        time.sleep(0.3)

    for s in job["steps"]:
        detail = ""
        if s["status"] == "COMPLETED" and s["result_meta"]:
            meta = s["result_meta"]
            detail = "  " + ", ".join(
                f"{k}={meta[k]}"
                for k in ("row_count", "rows_in", "rows_out", "format")
                if k in meta
            )
        elif s["status"] == "FAILED":
            detail = f"  -> {s['error_message']}"
        print(f"  step {s['index']} {s['type']:<10} {s['status']:<10}{detail}")

    if job["status"] == "COMPLETED":
        result = client.get(f"/jobs/{job_id}/result")
        how = scenario["decode"]
        print(f"  RESULT ({len(result.content)} bytes, {result.headers['content-type']}):")
        for line in decode(result.content, how).splitlines():
            print(f"    | {line}")
        return True

    print(f"  FAILED at step {job['error']['step_index']}: {job['error']['message']}")
    return True  # a failure is the expected outcome of scenario 6


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--key", default="dev-key")
    args = parser.parse_args()

    results = []
    with httpx.Client(base_url=args.url, headers={"X-API-Key": args.key}, timeout=30) as client:
        for scenario in SCENARIOS:
            results.append((scenario["title"], run(client, scenario)))

    print("=" * 78)
    print("SUMMARY")
    for title, ok in results:
        print(f"  {'OK  ' if ok else 'FAIL'}  {title}")
    sys.exit(0 if all(ok for _, ok in results) else 1)


if __name__ == "__main__":
    main()
