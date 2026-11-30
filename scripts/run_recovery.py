"""Kill-a-worker demo against a running stack (run with the timing from the README).

    HEARTBEAT_INTERVAL_SECONDS=2 HEARTBEAT_TIMEOUT_SECONDS=8 \
        docker compose up -d --force-recreate worker reaper
    uv run python scripts/run_recovery.py

Submits a large job, SIGKILLs the worker while it runs (no cleanup code runs), and prints the job
state until the reaper requeues it and a worker (the restarted one) finishes it.
"""

import json
import subprocess
import time

import httpx

BASE = "http://localhost:8000"
HEADERS = {"X-API-Key": "dev-key"}
PIPELINE = [
    {"step": "validate", "params": {"expected_type": "csv"}},
    {"step": "transform", "params": {"transforms": [{"column": "name", "op": "upper"}]}},
    {"step": "convert", "params": {"output_format": "json"}},
    {"step": "compress", "params": {"algorithm": "gzip"}},
]


def main() -> None:
    rows = b"name,age\n" + b"".join(f"user{i},{i % 90}\n".encode() for i in range(1_500_000))
    with httpx.Client(base_url=BASE, headers=HEADERS, timeout=60) as client:
        response = client.post(
            "/jobs",
            data={"pipeline": json.dumps({"pipeline": PIPELINE})},
            files={"file": ("big.csv", rows, "text/csv")},
        )
        job_id = response.json()["job_id"]
        print(f"job {job_id} submitted ({len(rows) / 1e6:.0f} MB, {len(PIPELINE)} steps)")

        def show(label: str) -> dict:
            job = client.get(f"/jobs/{job_id}").json()
            steps = " ".join(f"{s['type']}={s['status']}" for s in job["steps"])
            print(
                f"{time.strftime('%H:%M:%S')} {label:<11} {job['status']:<10} "
                f"recovery={job['recovery_count']} | {steps}"
            )
            return job

        for _ in range(300):
            job = show("running")
            if job["status"] == "PROCESSING" and job["current_step_index"] >= 1:
                break
            time.sleep(0.2)

        print(">>> SIGKILL the worker now (no cleanup code runs) <<<")
        subprocess.run(
            ["docker", "compose", "kill", "-s", "SIGKILL", "worker"],
            check=True,
            capture_output=True,
        )
        for _ in range(120):
            job = show("after kill")
            if job["status"] in ("COMPLETED", "FAILED"):
                break
            time.sleep(1)
        print(f"final: {job['status']}, recovery_count={job['recovery_count']}")
        print("steps:", [(s["type"], s["status"], s["attempt"]) for s in job["steps"]])


if __name__ == "__main__":
    main()
