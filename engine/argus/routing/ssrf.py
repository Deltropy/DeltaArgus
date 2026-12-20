"""URL canonicalization and SSRF address guards (ported from AIHOT url.ts)."""

from __future__ import annotations

import ipaddress
import re
import socket
from collections.abc import Callable, Sequence
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

_TRACKING_PARAM_RE = re.compile(
    r"^(utm_[a-z]+|spm|from|ref|ref_src|ref_url|source|share_source|share_token|"
    r"fbclid|gclid|igshid|mc_cid|mc_eid|_hsenc|_hsmi|scene|chksm|sessionid|srcid|"
    r"clicktime|enterid|mkt_tok)$",
    re.IGNORECASE,
)

# Cloud metadata addresses that are NEVER allowed even for private_feed_hosts.
_CLOUD_METADATA_V4 = {
    ipaddress.IPv4Address("169.254.169.254"),
    ipaddress.IPv4Address("100.100.100.200"),
}
_CLOUD_METADATA_V6 = {
    ipaddress.IPv6Address("fd00:ec2::254"),
}
_NAT64_PREFIX = ipaddress.IPv6Network("64:ff9b::/96")
_NAT64_LOCAL_PREFIX = ipaddress.IPv6Network("64:ff9b:1::/48")
_CGNAT_V4 = ipaddress.IPv4Network("100.64.0.0/10")
_BENCHMARK_V4 = ipaddress.IPv4Network("198.18.0.0/15")
_DISCARD_V6 = ipaddress.IPv6Network("100::/64")


class SSRFBlockedError(ValueError):
    """Raised when an outbound URL or resolved IP violates SSRF policy."""


def normalize_url(raw_url: str, *, keep_fragment: bool = False) -> str | None:
    """Canonical URL for deduplication: lowercase host without www., sorted query, no tracking params."""
    stripped = raw_url.strip()
    if not stripped:
        return None
    parts = urlsplit(stripped)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        return None
    host = parts.hostname.lower().removeprefix("www.")
    port = parts.port
    netloc = host if port in (None, 80, 443) else f"{host}:{port}"
    filtered_q = sorted(
        (k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if not _TRACKING_PARAM_RE.match(k)
    )
    query = urlencode(filtered_q, doseq=True)
    path = parts.path.rstrip("/") if parts.path != "/" else "/"
    if not path:
        path = "/"
    fragment = parts.fragment if keep_fragment else ""
    return urlunsplit(("https", netloc, path, query, fragment))


def _ipv4_blocked(ip: ipaddress.IPv4Address) -> bool:
    return (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
        or ip in _CGNAT_V4
        or ip in _BENCHMARK_V4
        or ip in _CLOUD_METADATA_V4
    )


def _ipv4_private_service(ip: ipaddress.IPv4Address) -> bool:
    if ip in _CLOUD_METADATA_V4 or ip.is_link_local or ip.is_multicast:
        return False
    return ip.is_private or ip.is_loopback or ip in _CGNAT_V4


def is_blocked_ip(address: str) -> bool:
    """True if an IP must never be fetched publicly (handles IPv4, IPv6, mapped, NAT64, 6to4, Teredo)."""
    cleaned = address.split("%", 1)[0].strip()
    try:
        ip = ipaddress.ip_address(cleaned)
    except ValueError:
        return True

    if isinstance(ip, ipaddress.IPv4Address):
        return _ipv4_blocked(ip)

    if ip.ipv4_mapped is not None:
        return _ipv4_blocked(ip.ipv4_mapped)
    if ip.sixtofour is not None:
        return _ipv4_blocked(ip.sixtofour)
    if ip.teredo is not None:
        return True
    if ip in _NAT64_PREFIX:
        embedded = ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
        return _ipv4_blocked(embedded)
    if ip in _NAT64_LOCAL_PREFIX or ip in _DISCARD_V6:
        return True
    return (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_site_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
        or ip in _CLOUD_METADATA_V6
    )


def _is_private_service_ip(address: str) -> bool:
    cleaned = address.split("%", 1)[0].strip()
    try:
        ip = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv4Address):
        return _ipv4_private_service(ip)
    if ip.ipv4_mapped is not None:
        return _ipv4_private_service(ip.ipv4_mapped)
    if ip in _CLOUD_METADATA_V6 or ip.is_link_local or ip.is_multicast:
        return False
    return ip.is_loopback or ip.is_private


def is_blocked_hostname(host: str) -> bool:
    name = host.rstrip(".").lower()
    return name == "localhost" or name.endswith((".localhost", ".internal")) or name == "metadata.google.internal"


def default_dns_resolver(host: str) -> list[str]:
    infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(str(info[4][0]) for info in infos))


def assert_public_url(
    url: str,
    *,
    allow_private: bool = False,
    private_hosts: Sequence[str] = (),
    via_egress_proxy: bool = False,
    resolver: Callable[[str], Sequence[str]] = default_dns_resolver,
) -> str:
    """Validate protocol, hostname, and resolved IPs against SSRF rules.

    When `via_egress_proxy=True`, non-IP hostnames skip local stub DNS (which may return
    synthetic fake-IPs like 198.18.x.x), while protocol, blocked hostnames, and IP literals
    remain strictly enforced.
    """
    parts = urlsplit(url.strip())
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise SSRFBlockedError(f"Blocked non-HTTP(S) URL: {url}")
    if allow_private:
        return url

    host = parts.hostname.lower()
    listed = host in {h.lower() for h in private_hosts}
    if not listed and is_blocked_hostname(host):
        raise SSRFBlockedError(f"Blocked hostname: {host}")

    addresses: Sequence[str]
    try:
        ipaddress.ip_address(host)
        addresses = [host]
    except ValueError:
        if via_egress_proxy:
            return url
        try:
            addresses = resolver(host)
        except OSError as exc:
            raise SSRFBlockedError(f"DNS lookup failed for {host}: {exc}") from exc

    if not addresses:
        raise SSRFBlockedError(f"No IP addresses resolved for {host}")

    for addr in addresses:
        if is_blocked_ip(addr) and not (listed and _is_private_service_ip(addr)):
            raise SSRFBlockedError(f"Blocked private/reserved address {addr} for {host}")

    return url
