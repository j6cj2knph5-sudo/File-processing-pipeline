"""Refuse webhook URLs that would reach the inside of our network.

A webhook URL comes from the client. Without this check a client could point the worker at
the metadata service, a database, or any other host that only the worker can reach.

Rules: https only (http only with WEBHOOK_ALLOW_HTTP, for local tests); every address the host
resolves to must be public (no loopback, private, link-local, reserved, multicast or unspecified
addresses), unless WEBHOOK_ALLOW_PRIVATE is set, again only for local tests.

Known gap: the name is resolved here and again when the request is sent. A DNS server that
answers differently the second time (DNS rebinding) can get past the check. A production fix
connects to the address that was checked.
"""

import ipaddress
import socket
from collections.abc import Callable
from urllib.parse import urlsplit

from pipeline.domain.errors import PermanentStepError, TransientStepError

Resolver = Callable[[str, int], list[str]]


def resolve_host(host: str, port: int) -> list[str]:
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as e:
        raise TransientStepError(f"cannot resolve the webhook host: {e}") from e
    return [str(info[4][0]) for info in infos]


def check_webhook_url(
    url: str,
    *,
    allow_http: bool,
    allow_private: bool,
    resolve: Resolver = resolve_host,
) -> None:
    """Raise PermanentStepError if the URL must not be called."""
    parts = urlsplit(url)
    if parts.scheme == "http" and not allow_http:
        raise PermanentStepError("webhook URLs must use https")
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise PermanentStepError("webhook URL is not a valid http(s) URL")
    if allow_private:
        return

    port = parts.port or (443 if parts.scheme == "https" else 80)
    for address in resolve(parts.hostname, port):
        if _is_internal(address):
            raise PermanentStepError("webhook host resolves to a private or reserved address")


def _is_internal(address: str) -> bool:
    ip = ipaddress.ip_address(address)
    if ip.version == 6 and ip.ipv4_mapped is not None:  # ::ffff:127.0.0.1 is still 127.0.0.1
        ip = ip.ipv4_mapped
    return (
        ip.is_loopback
        or ip.is_private
        or ip.is_link_local
        or ip.is_reserved
        or ip.is_multicast
        or ip.is_unspecified
    )
