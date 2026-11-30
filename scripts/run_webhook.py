"""Webhook demo: a real receiver on this machine, a job that notifies it, and the checks.

    uv run python scripts/run_webhook.py --url http://host.docker.internal:9000/hook

The receiver answers the first request with 503 (so the worker retries) and then 200. It
verifies the HMAC signature of every request and prints what it received. The API and worker
must be configured to reach it (see the README: WEBHOOK_ALLOW_PRIVATE and WEBHOOK_ALLOW_HTTP
are for this demo only).
"""

import argparse
import hashlib
import hmac
import http.server
import json
import threading
import time

import httpx

BASE = "http://localhost:8000"
HEADERS = {"X-API-Key": "dev-key"}
SECRET = "dev-webhook-secret-change-me"
DATA = b"name,age\nbob,30\nann,25\ncat,45\n"
received: list[dict] = []
answers = iter([503, 200])  # the first request fails, the next succeeds


class Receiver(http.server.BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802 - the name is fixed by http.server
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        expected = "sha256=" + hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()
        signed = hmac.compare_digest(expected, self.headers.get("X-Signature", ""))
        status = next(answers, 200)
        received.append(
            {
                "event_id": self.headers.get("X-Event-Id"),
                "signature_ok": signed,
                "answered": status,
                "body": json.loads(body),
            }
        )
        self.send_response(status)
        self.end_headers()

    def log_message(self, *_args) -> None:  # keep the terminal for the demo output
        return


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--url", required=True, help="the webhook URL as the API container sees it")
    parser.add_argument("--port", type=int, default=9000)
    args = parser.parse_args()

    server = http.server.ThreadingHTTPServer(("0.0.0.0", args.port), Receiver)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"receiver listening on port {args.port}; the job will notify {args.url}")

    steps = [
        {"step": "validate", "params": {"expected_type": "csv"}},
        {"step": "transform", "params": {"select_columns": ["name"]}},
        {"step": "notify", "params": {"webhook_url": args.url}, "retry": {"max_attempts": 3}},
    ]
    with httpx.Client(base_url=BASE, headers=HEADERS, timeout=30) as client:
        response = client.post(
            "/jobs",
            data={"pipeline": json.dumps({"pipeline": steps})},
            files={"file": ("people.csv", DATA, "text/csv")},
        )
        job_id = response.json()["job_id"]
        print(f"job {job_id}: validate -> transform(name) -> notify")
        deadline = time.time() + 60
        while time.time() < deadline:
            job = client.get(f"/jobs/{job_id}").json()
            if job["status"] in ("COMPLETED", "FAILED"):
                break
            time.sleep(0.5)

        notify = job["steps"][2]
        print(f"job status: {job['status']}")
        print(f"notify step: {notify['status']}, attempts={notify['attempt']}, "
              f"error={notify['error_message']!r}, meta={notify['result_meta']}")  # fmt: skip

    print(f"receiver got {len(received)} request(s):")
    for i, item in enumerate(received, 1):
        print(f"  #{i} answered {item['answered']}  signature_ok={item['signature_ok']}  "
              f"event_id={item['event_id']}")  # fmt: skip
    if received:
        last = received[-1]["body"]
        print("last payload:", json.dumps(last, indent=2))
    server.shutdown()


if __name__ == "__main__":
    main()
