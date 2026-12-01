"""Retention demo against a running stack (the cleaner must run with a short interval).

    CLEANER_INTERVAL_SECONDS=2 docker compose up -d --force-recreate cleaner
    uv run python scripts/run_cleanup.py

Shows a finished job's retention deadline, then moves the deadline into the past (a real
deployment waits 24 h; the UPDATE is the shortcut), and shows the cleaner removing the files
while the job record and its status remain. It also plants an old orphan file to show that too.
"""

import json
import subprocess
import time

import httpx

BASE = "http://localhost:8000"
HEADERS = {"X-API-Key": "dev-key"}
PIPELINE = [
    {"step": "validate", "params": {"expected_type": "csv"}},
    {"step": "transform", "params": {"select_columns": ["name"]}},
    {"step": "convert", "params": {"output_format": "json"}},
]


def compose(*args: str) -> str:
    return subprocess.run(
        ["docker", "compose", *args], capture_output=True, text=True
    ).stdout.strip()


def files_on_volume() -> str:
    return compose("exec", "-T", "api", "find", "/data", "-type", "f", "-name", "*") or "(none)"


def main() -> None:
    data = b"name,age\nbob,30\nann,25\n"
    with httpx.Client(base_url=BASE, headers=HEADERS, timeout=30) as client:
        job_id = client.post(
            "/jobs",
            data={"pipeline": json.dumps({"pipeline": PIPELINE})},
            files={"file": ("people.csv", data, "text/csv")},
        ).json()["job_id"]
        while client.get(f"/jobs/{job_id}").json()["status"] not in ("COMPLETED", "FAILED"):
            time.sleep(0.3)
        job = client.get(f"/jobs/{job_id}").json()
        print(f"job {job_id}: {job['status']}")
        print(f"  result.expires_at = {job['result']['expires_at']}  (set by the cleaner)")
        time.sleep(3)  # let the cleaner stamp the files
        job = client.get(f"/jobs/{job_id}").json()
        print(f"  result.expires_at = {job['result']['expires_at']}  (completed_at + 24 h)")
        print(f"  download -> HTTP {client.get(f'/jobs/{job_id}/result').status_code}")
        print("files on the volume:")
        print("  " + files_on_volume().replace("\n", "\n  "))

        compose(
            "exec", "-T", "api", "sh", "-c",
            "mkdir -p /data/jobs/stray/l9 && echo junk > /data/jobs/stray/l9/step0_x.bin.tmp "
            "&& touch -d '3 hours ago' /data/jobs/stray/l9/step0_x.bin.tmp",
        )  # fmt: skip
        print("planted an orphan: /data/jobs/stray/l9/step0_x.bin.tmp (3 h old, no database row)")

        print(">>> the retention deadline passes (moved into the past for this demo) <<<")
        compose(
            "exec", "-T", "postgres", "psql", "-U", "pipeline", "-d", "pipeline", "-c",
            "UPDATE file_references SET expires_at = now() - interval '1 minute' WHERE "
            f"id IN (SELECT input_file_id FROM jobs WHERE id = '{job_id}') OR id IN "
            f"(SELECT output_file_id FROM job_steps WHERE job_id = '{job_id}')",
        )  # fmt: skip
        time.sleep(6)

        response = client.get(f"/jobs/{job_id}/result")
        print(f"download -> HTTP {response.status_code}: {response.json()['error']['message']}")
        print(
            f"job status -> {client.get(f'/jobs/{job_id}').json()['status']} (the record is kept)"
        )
        print("files on the volume after the cleaner ran:")
        print("  " + files_on_volume().replace("\n", "\n  "))


if __name__ == "__main__":
    main()
