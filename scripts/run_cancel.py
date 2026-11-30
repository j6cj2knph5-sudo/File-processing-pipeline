"""Cancel demo against a running stack.

    uv run python scripts/run_cancel.py

1. A job that is still PENDING is cancelled at once (200), and nothing runs.
2. A job that is PROCESSING is asked to stop (202). The worker stops at its next check, and
   the running step and the rest are SKIPPED; the job is CANCELLED.
"""

import json
import time

import httpx

BASE = "http://localhost:8000"
HEADERS = {"X-API-Key": "dev-key"}
TRANSFORM = [{"step": "validate", "params": {"expected_type": "csv"}},
             {"step": "transform", "params": {"transforms": [{"column": "name", "op": "upper"}]}},
             {"step": "convert", "params": {"output_format": "json"}}]  # fmt: skip


def upload(client: httpx.Client, data: bytes) -> str:
    response = client.post(
        "/jobs",
        headers=HEADERS,
        data={"pipeline": json.dumps({"pipeline": TRANSFORM})},
        files={"file": ("big.csv", data, "text/csv")},
    )
    response.raise_for_status()
    return response.json()["job_id"]


def show(client: httpx.Client, job_id: str) -> dict:
    job = client.get(f"/jobs/{job_id}", headers=HEADERS).json()
    print(f"  status: {job['status']}  cancel_requested: {job['cancel_requested']}")
    for s in job["steps"]:
        print(f"    step {s['index']} {s['type']:<10} {s['status']}")
    return job


def main() -> None:
    with httpx.Client(base_url=BASE, timeout=30) as client:
        print("=" * 70)
        print("1. Cancel while PENDING (worker stopped, so the job waits in the queue)")
        print("-" * 70)
        job_id = upload(client, b"name,age\nbob,30\nann,25\n")
        print(f"  job {job_id}")
        response = client.post(f"/jobs/{job_id}/cancel", headers=HEADERS)
        print(f"  POST /cancel -> HTTP {response.status_code} {response.json()}")
        show(client, job_id)
        again = client.post(f"/jobs/{job_id}/cancel", headers=HEADERS)
        print(f"  cancel again -> HTTP {again.status_code} {again.json()['error']['message']}")

        print("=" * 70)
        print("2. Cancel while PROCESSING (a large file, cancelled as soon as it starts)")
        print("-" * 70)
        rows = b"name,age\n" + b"".join(f"user{i},{i % 90}\n".encode() for i in range(1_500_000))
        job_id = upload(client, rows)
        print(f"  job {job_id}  ({len(rows) / 1e6:.0f} MB)")
        for _ in range(100):
            if client.get(f"/jobs/{job_id}", headers=HEADERS).json()["status"] == "PROCESSING":
                break
            time.sleep(0.05)
        response = client.post(f"/jobs/{job_id}/cancel", headers=HEADERS)
        print(f"  POST /cancel -> HTTP {response.status_code} {response.json()}")
        deadline = time.time() + 30
        while time.time() < deadline:
            job = client.get(f"/jobs/{job_id}", headers=HEADERS).json()
            if job["status"] != "PROCESSING":
                break
            time.sleep(0.2)
        show(client, job_id)
        print("=" * 70)


if __name__ == "__main__":
    main()
