"""Progress demo: watch a large job's progress move while it runs.

uv run python scripts/run_progress.py
"""

import json
import time

import httpx

BASE = "http://localhost:8000"
HEADERS = {"X-API-Key": "dev-key"}
PIPELINE = [
    {"step": "validate", "params": {"expected_type": "csv"}},
    {"step": "transform", "params": {"transforms": [{"column": "name", "op": "upper"}]}},
    {"step": "convert", "params": {"output_format": "json"}},
]


def main() -> None:
    rows = b"name,age\n" + b"".join(f"user{i},{i % 90}\n".encode() for i in range(3_000_000))
    with httpx.Client(base_url=BASE, headers=HEADERS, timeout=60) as client:
        job_id = client.post(
            "/jobs",
            data={"pipeline": json.dumps({"pipeline": PIPELINE})},
            files={"file": ("big.csv", rows, "text/csv")},
        ).json()["job_id"]
        print(f"job {job_id}  ({len(rows) / 1e6:.0f} MB, {len(PIPELINE)} steps)")
        last = None
        started = time.time()
        while True:
            job = client.get(f"/jobs/{job_id}").json()
            line = (
                f"{time.time() - started:5.1f}s  overall {job['progress_percent']:5.1f}%  "
                + "  ".join(
                    f"{s['type']}={s['status'][:4]}:{s['progress_percent']}%" for s in job["steps"]
                )
            )  # fmt: skip
            if line != last:
                print(line)
                last = line
            if job["status"] in ("COMPLETED", "FAILED"):
                break
            time.sleep(0.25)
        print(f"final: {job['status']} after {time.time() - started:.1f}s")


if __name__ == "__main__":
    main()
