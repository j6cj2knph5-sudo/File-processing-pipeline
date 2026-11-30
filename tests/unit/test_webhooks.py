import hashlib
import hmac
import json
import uuid
from datetime import UTC, datetime

import httpx
import pytest

from pipeline.domain.errors import PermanentStepError, TransientStepError
from pipeline.webhooks import client as webhook_client
from pipeline.webhooks import payload as webhook_payload
from pipeline.webhooks.signing import sign, verify
from pipeline.webhooks.ssrf import check_webhook_url

JOB = uuid.UUID("12345678-1234-5678-1234-567812345678")


def resolver_returning(*addresses: str):
    return lambda host, port: list(addresses)


class TestSsrf:
    @pytest.mark.parametrize(
        "address",
        [
            "127.0.0.1",  # loopback
            "10.0.0.5",  # private
            "192.168.1.1",  # private
            "172.16.4.2",  # private
            "169.254.169.254",  # link-local: the cloud metadata service
            "0.0.0.0",  # unspecified
            "224.0.0.1",  # multicast
            "::1",  # IPv6 loopback
            "fe80::1",  # IPv6 link-local
            "fd00::1",  # IPv6 unique local (private)
            "::ffff:127.0.0.1",  # IPv4 loopback written as IPv6
        ],
    )
    def test_internal_addresses_are_refused(self, address: str) -> None:
        with pytest.raises(PermanentStepError, match="private or reserved"):
            check_webhook_url(
                "https://hook.example.com/x", allow_http=False, allow_private=False,
                resolve=resolver_returning(address),
            )  # fmt: skip

    @pytest.mark.parametrize("address", ["93.184.216.34", "2606:2800:220:1::1"])
    def test_public_addresses_are_accepted(self, address: str) -> None:
        check_webhook_url(
            "https://hook.example.com/x", allow_http=False, allow_private=False,
            resolve=resolver_returning(address),
        )  # fmt: skip

    def test_one_internal_address_among_public_ones_is_enough_to_refuse(self) -> None:
        with pytest.raises(PermanentStepError):
            check_webhook_url(
                "https://hook.example.com/x", allow_http=False, allow_private=False,
                resolve=resolver_returning("93.184.216.34", "10.0.0.1"),
            )  # fmt: skip

    def test_http_is_refused_unless_allowed(self) -> None:
        with pytest.raises(PermanentStepError, match="https"):
            check_webhook_url(
                "http://93.184.216.34/x", allow_http=False, allow_private=False,
                resolve=resolver_returning("93.184.216.34"),
            )  # fmt: skip
        check_webhook_url(
            "http://93.184.216.34/x", allow_http=True, allow_private=False,
            resolve=resolver_returning("93.184.216.34"),
        )  # fmt: skip

    def test_allow_private_is_for_local_tests_only(self) -> None:
        check_webhook_url(
            "http://127.0.0.1:9000/x", allow_http=True, allow_private=True,
            resolve=resolver_returning("127.0.0.1"),
        )  # fmt: skip

    @pytest.mark.parametrize(
        "url", ["ftp://example.com/x", "https:///nohost", "file:///etc/passwd"]
    )
    def test_non_web_urls_are_refused(self, url: str) -> None:
        with pytest.raises(PermanentStepError):
            check_webhook_url(
                url, allow_http=True, allow_private=False, resolve=resolver_returning()
            )

    def test_unresolvable_host_is_transient(self) -> None:
        def fails(host, port):
            raise TransientStepError("cannot resolve the webhook host")

        with pytest.raises(TransientStepError):
            check_webhook_url(
                "https://nope.example/x", allow_http=False, allow_private=False, resolve=fails
            )


class TestSigning:
    def test_matches_the_published_hmac_sha256_vector(self) -> None:
        # RFC 4231-style vector: key "key", message "The quick brown fox jumps over the lazy dog"
        expected = "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        assert sign("key", b"The quick brown fox jumps over the lazy dog") == f"sha256={expected}"

    def test_verify_accepts_the_right_secret_and_body_only(self) -> None:
        body = b'{"a":1}'
        signature = sign("s3cret", body)
        assert verify("s3cret", body, signature)
        assert not verify("other", body, signature)
        assert not verify("s3cret", b'{"a":2}', signature)

    def test_signature_is_computed_over_the_exact_bytes(self) -> None:
        body = webhook_payload.encode({"b": 1, "a": "ü"})
        assert body == b'{"a":"\xc3\xbc","b":1}'  # sorted keys, compact separators
        assert sign("k", body) == "sha256=" + hmac.new(b"k", body, hashlib.sha256).hexdigest()


class TestClassification:
    def _post(self, monkeypatch, status: int | Exception) -> None:
        def fake_client(*_args, **_kwargs):
            class Client:
                def __enter__(self):
                    return self

                def __exit__(self, *exc):
                    return False

                def post(self, *_a, **_k):
                    if isinstance(status, Exception):
                        raise status
                    return httpx.Response(status)

            return Client()

        monkeypatch.setattr(webhook_client.httpx, "Client", fake_client)

    @pytest.mark.parametrize("status", [200, 201, 204])
    def test_2xx_is_success(self, monkeypatch, status: int) -> None:
        self._post(monkeypatch, status)
        assert webhook_client.post_webhook("https://h/x", b"{}", {}, 1) == status

    @pytest.mark.parametrize("status", [408, 429, 500, 502, 503])
    def test_timeouts_rate_limits_and_server_errors_are_transient(
        self, monkeypatch, status: int
    ) -> None:
        self._post(monkeypatch, status)
        with pytest.raises(TransientStepError):
            webhook_client.post_webhook("https://h/x", b"{}", {}, 1)

    @pytest.mark.parametrize("status", [301, 400, 401, 403, 404, 410, 422])
    def test_other_4xx_and_redirects_are_permanent(self, monkeypatch, status: int) -> None:
        self._post(monkeypatch, status)
        with pytest.raises(PermanentStepError):
            webhook_client.post_webhook("https://h/x", b"{}", {}, 1)

    def test_timeout_is_transient(self, monkeypatch) -> None:
        self._post(monkeypatch, httpx.ReadTimeout("slow"))
        with pytest.raises(TransientStepError, match="timed out"):
            webhook_client.post_webhook("https://h/x", b"{}", {}, 1)

    def test_connection_error_is_transient(self, monkeypatch) -> None:
        self._post(monkeypatch, httpx.ConnectError("refused"))
        with pytest.raises(TransientStepError, match="unreachable"):
            webhook_client.post_webhook("https://h/x", b"{}", {}, 1)


class TestPayload:
    def test_shape_and_stable_event_id(self) -> None:
        when = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
        body = webhook_payload.build_payload(
            job_id=JOB, size=10, sha256="ab" * 32, content_type="text/csv",
            public_base_url="https://api.example/", completed_at=when,
        )  # fmt: skip
        assert body == {
            "event_id": f"{JOB}:completed",
            "job_id": str(JOB),
            "status": "COMPLETED",
            "result_url": f"https://api.example/jobs/{JOB}/result",
            "result": {
                "size": 10,
                "sha256": "ab" * 32,
                "content_type": "text/csv",
                "expires_at": None,
            },
            "completed_at": "2026-01-02T03:04:05+00:00",
        }  # fmt: skip

    def test_relative_result_url_when_no_public_base(self) -> None:
        assert webhook_payload.result_url(JOB, "") == f"/jobs/{JOB}/result"

    def test_encoding_is_valid_json_with_the_same_content(self) -> None:
        payload = webhook_payload.build_payload(
            job_id=JOB, size=1, sha256="0" * 64, content_type="application/json", public_base_url=""
        )  # fmt: skip
        assert json.loads(webhook_payload.encode(payload)) == payload
