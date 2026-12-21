"""Shared read-only HTTP transport, JSONL archive writer and CLI for service exporters."""
from __future__ import annotations

import argparse
import base64
from collections import OrderedDict
from contextlib import ExitStack, closing, contextmanager, nullcontext
from contextvars import ContextVar
from email.utils import parsedate_to_datetime
import hashlib
from http.client import HTTPSConnection, HTTPException, IncompleteRead
import ipaddress
import json
import os
from pathlib import Path, PurePosixPath
import re
import socket
import ssl
import sys
import tempfile
from threading import Lock
import time
from urllib.parse import quote, unquote, urlencode, urljoin, urlsplit, urlunsplit
from zipfile import BadZipFile, ZIP_DEFLATED, ZIP_STORED, ZipFile
import zlib

from .export_catalog import Catalogs
from .export_index import EncodedRow, IdSet, Index
from .export_guard import ActivityChecks, binary_key, selection, check_selection, comment_text, lost_history, segment
from .export_verify import design_version, verify_replacement
from .export_report import EXPORTER_VERSION, finalize, write_json
from .export_support import DEFAULT_WORKERS, archive_binary, archive_options, archive_path, timestamp
from .export_stop import pause as wait_retry
from .export_run import archive_only, checked_pages, download_file, export_run, retry_export, RetryGaps, history_reads
from .export_run import PREFIX_BYTES, RetryHistory, validate_prefix
from .http_support import (RETRYABLE_STATUSES, AdaptiveLimit, ConnectionPool, TruncatedJSON,
                           error_preview, json_response, request_settings)


_field_recovery = ContextVar("field_recovery", default=False)
_probe_timeout = ContextVar("probe_timeout", default=None)


@contextmanager
def discovery_request(timeout):
    """Try optional API discovery once, without changing regular requests or pooled sockets."""
    token = _probe_timeout.set(timeout)
    try:
        yield
    finally:
        _probe_timeout.reset(token)


@contextmanager
def field_recovery():
    """Let a field-aware reader narrow a broken projection without retrying each probe."""
    token = _field_recovery.set(True)
    try:
        yield
    finally:
        _field_recovery.reset(token)


class InvalidDownload(ValueError):
    """A rejected optional asset; other downloads can continue."""


_IMAGE_ERROR = re.compile(
    br"<(?:error|errors|exception)\b|(?:http/\S+\s+)?[45]\d\d\s+"
    br"|(?:access\s*denied|forbidden|unauthorized|unauthenticated|not found|"
    br"expiredtoken|request has expired|invalid signature|bad gateway|"
    br"service unavailable|internal server error)\b"
)


def download_asset(fetch, url, target, *, image=True):
    """Reject web error pages without decoding images or limiting their formats."""
    inspected = False

    def check(head, content_type=None):
        nonlocal inspected
        inspected = True
        mime = (content_type or "").partition(";")[0].strip().lower()
        head = head.removeprefix(b"\xef\xbb\xbf").lstrip().lower()
        if head.startswith((b"<!--", b"<?xml")):
            head = re.sub(br"<!--.*?-->|<\?xml[^>]+>", b"", head, flags=re.S).lstrip()
        if not head or mime in ("text/html", "application/xhtml+xml") or re.match(
            br"<!doctype\s+html\b|<(?:html|head|body|title|script|meta|form|div|iframe)\b", head
        ):
            raise InvalidDownload("Expected an asset, received an empty response or HTML")
        if not image or re.match(br"(?:<!doctype\s+svg|<svg)\b", head):
            return
        if (mime in ("application/json", "application/problem+json") or head.startswith((b"{", b"["))
                or _IMAGE_ERROR.match(head) or (mime == "text/plain" and head.isascii() and b"\0" not in head)):
            raise InvalidDownload("Expected an image, received a service error")

    with validate_prefix(check):
        size = fetch(url, target)
    if not inspected:
        with target.open("rb") as stream:
            check(stream.read(PREFIX_BYTES))
    return size


class ApiError(Exception):
    def __init__(self, status, message=None):
        self.status = status
        super().__init__(message or f"HTTP {status}")


HTTP_HINTS = {
    401: "Check the token or credentials.",
    403: "No permission for this resource, or the token is invalid or lacks a scope.",
    404: "Not found: check the server URL and path, and that this account can see the resource.",
    429: "Rate limited; retry later.",
}


# Documented service phrases mapped to fixed explanations; response bodies are never echoed.
KNOWN_REASONS = (
    ("invalid key", "Trello rejected the API key."),
    ("invalid token", "The service rejected the token (revoked, expired, or issued for another key)."),
    ("unauthorized permission requested", "This account cannot read that board, card or workspace."),
    ("invalid scope", "The token lacks a required scope."),
    ("limited by figma plan", "This resource is limited by the Figma plan."),
)


def known_reason(body):
    text = body[:300].decode("utf-8", "replace").lower() if body else ""
    return next((reason for phrase, reason in KNOWN_REASONS if phrase in text), "")


def http_error(status, url, body=b"", retry_after=None):
    """Name the request without its query string; URLs here never carry credentials."""
    u = urlsplit(url)
    hint = HTTP_HINTS.get(status, "Server error; retry later." if status >= 500 else "")
    if retry_after is not None:
        hint = f"{hint} The server asked to wait {retry_after:.0f} s."
    detail = known_reason(body) if 400 <= status < 500 else ""
    return ApiError(status, f"HTTP {status} on GET {urlunsplit((u.scheme, u.netloc, u.path, '', ''))}."
                            f"{' ' + hint if hint else ''}{' ' + detail if detail else ''}")


# Statuses that mean a single resource is unavailable to this account rather than a broken run.
# 429 is only tolerated for Figma, whose per-endpoint buckets expect long render waits.
OPTIONAL_STATUSES = frozenset({400, 402, 403, 404, 405, 410, 413, 414, 422, 449, 501})


# Browser page paths that are never part of the API base address.
CONFLUENCE_UI = frozenset({"spaces", "pages", "display", "people", "plugins", "rest", "api", "x", "label",
                           "search", "admin", "home", "dashboard.action", "login.action", "collector", "download"})
YOUTRACK_UI = frozenset({"issues", "issue", "agiles", "articles", "dashboard", "dashboards", "projects", "reports",
                         "users", "groups", "admin", "api", "hub", "timesheets", "gantt", "settings", "oauth",
                         "login", "newIssue", "tags", "saved-queries", "youtrack-help"})

WHOAMI = {
    "trello": ("1/members/me", {"fields": "fullName,username"}, ("fullName", "username")),
    "confluence": ("rest/api/user/current", None, ("displayName", "publicName", "email")),
    "figma": ("v1/me", None, ("handle", "email")),
    "youtrack": ("api/users/me", {"fields": "id,login,name"}, ("name", "login")),
}


def site_url(service, value):
    """Drop a page path copied from the browser; keep a context path such as /youtrack or /wiki."""
    u = urlsplit(value.strip().rstrip("/"))
    segments = [part for part in u.path.split("/") if part]
    cut = None
    if service == "confluence":
        if "wiki" in segments:
            cut = segments.index("wiki") + 1
        else:
            cut = next((i for i, part in enumerate(segments) if part in CONFLUENCE_UI), None)
    elif service == "youtrack":
        cut = next((i for i, part in enumerate(segments) if part in YOUTRACK_UI), None)
    if cut is not None and cut < len(segments):
        segments, query, fragment = segments[:cut], "", ""
    else:
        query, fragment = u.query, u.fragment
    if service == "confluence" and not segments:
        segments = ["wiki"]  # Atlassian Cloud serves Confluence under /wiki.
    return urlunsplit((u.scheme, u.netloc, "".join("/" + part for part in segments), query, fragment))


def verify_login(service, api):
    """Fail fast on bad credentials: Atlassian sites answer wrong credentials as anonymous, Figma with 403."""
    path, params, keys = WHOAMI[service]
    try:
        me = api.get(path, params)
    except ApiError as exc:
        if exc.status == 403 and service != "confluence":
            print(f"Could not verify the account, continuing. {exc}", file=sys.stderr)
            return None
        if exc.status == 403:
            raise ValueError("Login failed: this account has no Confluence access on this site, or the email "
                             f"and API token were rejected (Confluence then answers as an anonymous user). {exc}") from None
        if exc.status == 401:
            raise ValueError(f"Login failed. {exc}") from None
        if exc.status == 404:
            extra = (" Confluence Cloud answers only on the original <site>.atlassian.net address under /wiki, "
                     "not on a custom domain." if service == "confluence" else "")
            raise ValueError(f"The server URL does not answer as {service}.{extra} {exc}") from None
        raise
    name = next((me[key] for key in keys if isinstance(me, dict) and isinstance(me.get(key), str) and me[key]), None)
    if not name or (service == "confluence" and isinstance(me, dict) and me.get("type") == "anonymous"):
        raise ValueError(f"Login failed: {service} did not recognise the credentials and answered as an anonymous user.")
    if service == "confluence":
        # The v1 user endpoint also exists on Server / Data Center, where the v2 API this exporter needs is absent.
        try:
            api.get("api/v2/spaces", {"limit": 1})
        except ApiError as exc:
            if exc.status == 404:
                raise ValueError("This looks like Confluence Server / Data Center (no /wiki/api/v2). "
                                 f"The exporter supports Confluence Cloud only. {exc}") from None
            raise
    api.account_id = me.get("accountId") or me.get("id") or me.get("login") or me.get("username")
    print(f"Signed in to {service} as {name}.", file=sys.stderr)
    return name


def _url(value):
    u = urlsplit(value)
    if (u.scheme != "https" or not u.hostname or u.username is not None or u.password is not None
            or u.fragment or re.search(r"[\x00-\x20\x7f\\]", value)):
        raise ValueError("Expected an HTTPS URL without credentials or fragments.")
    return u


def _origin(u):
    return u.hostname, u.port or 443


class _PublicHTTPS(HTTPSConnection):
    """Connect to a checked public address; keep the original hostname for TLS."""
    def connect(self):
        for _, _, _, _, addr in socket.getaddrinfo(self.host, self.port, type=socket.SOCK_STREAM):
            ip = ipaddress.ip_address(addr[0])
            if not ip.is_global or ip.is_multicast:
                continue
            try:
                raw = socket.create_connection((str(ip), self.port), self.timeout)
            except OSError:
                continue
            try:
                self.sock = self._context.wrap_socket(raw, server_hostname=self.host)
            except BaseException:
                raw.close()
                raise
            return
        raise ValueError("External asset host has no reachable public address.")


def read_object(api, member, path, params=None):
    """Only opt in for a verbatim, single-object JSONL member, never list or verification reads."""
    if member and hasattr(type(api), "_object") and api.checkpoint:
        return api.get(path, params, member=member)
    return api.get(path, params)


class Api:
    def __init__(self, base_url, headers, workers=DEFAULT_WORKERS):
        self.base_url = base_url.rstrip("/")
        self.base = _url(self.base_url)
        if self.base.query:
            raise ValueError("Do not include a query in the server URL.")
        self.headers = headers
        self.progress = self.checkpoint = None
        self.slots = AdaptiveLimit(workers)
        self.timeout, self.retries = request_settings()
        self.tls = ssl.create_default_context()
        self.connections = self._api_pool(workers)
        self.public_pools = OrderedDict()
        self.denied = Index()
        self.failed_links = IdSet()
        self.retry_after = 0
        self.blocked_until = {}
        self.rate_lock = Lock()

    def _api_pool(self, capacity, timeout=None):
        return ConnectionPool(lambda: HTTPSConnection(
            self.base.hostname, self.base.port or 443, timeout=timeout or self.timeout, context=self.tls), capacity)

    def _local(self, path, params):
        if not isinstance(path, str) or path.startswith("//"):
            raise ValueError("Unexpected API path.")
        url = path if urlsplit(path).scheme else self.base_url + "/" + path.lstrip("/")
        u = _url(url)
        path_decoded = unquote(u.path)
        if (_origin(u) != _origin(self.base) or
                not (u.path == self.base.path or u.path.startswith(self.base.path.rstrip("/") + "/")) or
                any(s.partition(";")[0] in (".","..") for s in path_decoded.split("/")) or
                "\\" in path_decoded or re.search(r"%(25|2f|5c)", u.path, re.I)):
            raise ValueError("Refusing to send credentials outside the configured API.")
        query = "&".join(filter(None, (u.query, urlencode(params or {}, doseq=True))))
        return urlunsplit((u.scheme, u.netloc, u.path or "/", query, ""))

    def _rate_key(self, u):
        # A long wait on image rendering should not suppress comments or metadata.
        if self.base.hostname == "api.figma.com" and u.hostname == self.base.hostname:
            return re.sub(r"(/(?:files|images|teams|folders|projects|comments)/)[^/]+",
                          r"\1{id}", u.path)
        return None

    def close(self):
        self.connections.close()
        for pool in self.public_pools.values():
            pool.close()

    def _public_pool(self, u):
        origin = _origin(u)
        with self.rate_lock:
            if origin not in self.public_pools:
                if len(self.public_pools) >= 8:
                    self.public_pools.popitem(last=False)[1].close()
                self.public_pools[origin] = ConnectionPool(
                    lambda: _PublicHTTPS(*origin, timeout=self.timeout, context=self.tls), self.slots.maximum)
            self.public_pools.move_to_end(origin)
            return self.public_pools[origin]

    @contextmanager
    def _response(self, u, public, headers, transfer):
        path = urlunsplit(("", "", u.path or "/", u.query, ""))
        request_headers = {"Accept-Encoding": "identity" if transfer else "gzip", "User-Agent": "DataExporter/1.0"}
        if transfer:
            request_headers.update(transfer.headers(u.geturl()))
        if public:
            # CDN requests never share connections or credentials with the API.
            with self._public_pool(u).request(path, request_headers) as response:
                yield response
        else:
            request_headers.update(self.headers)
            request_headers.update(headers or {})
            timeout = _probe_timeout.get()
            pool = closing(self._api_pool(1, min(timeout, self.timeout))) if timeout else nullcontext(self.connections)
            with pool as connections, connections.request(path, request_headers) as response:
                yield response

    def _read(self, url, transfer, headers, external=False):
        if not self.checkpoint:
            return self._request(url, transfer, headers, external)
        key = hashlib.sha256(repr((url, headers, external, bool(transfer))).encode()).hexdigest()
        if self.checkpoint.retrying and (denied := self.denied.get(key)):
            raise ApiError(*denied)
        try:
            return self._request(url, transfer, headers, external)
        except ApiError as exc:
            if exc.status in (400, 401, 402, 403, 404, 405, 410, 413, 414, 422, 449, 501):
                self.denied[key] = (exc.status, str(exc))
            raise

    def _request(self, url, transfer, headers, external=False, *, validator=None):
        retries = 0 if _probe_timeout.get() or (self.checkpoint and self.checkpoint.retrying) else self.retries
        for attempt in range(retries + 1):
            current, public = url, external
            limited = False
            try:
                for _ in range(6):
                    u = _url(current)
                    bucket = self._rate_key(u)
                    if bucket:
                        with self.rate_lock:
                            if self.blocked_until.get(bucket, 0) > time.monotonic():
                                raise http_error(429, current)
                    with self.slots:
                        request_headers = headers
                        if validator and current == url and validator.get("previous"):
                            request_headers = {**(headers or {}), "If-None-Match": validator["previous"]}
                        with self._response(u, public, request_headers, transfer) as resp:
                            if validator is not None and current == url:
                                validator["etag"] = resp.getheader("ETag")
                                if resp.status == 304 and validator.get("previous"):
                                    return None
                            if resp.status in (301,302,303,307,308) and validator is not None:
                                validator.clear()
                            if transfer:
                                transfer.check_status(resp.status)
                            if resp.status in (301,302,303,307,308):
                                loc = resp.getheader("Location")
                                if not loc:
                                    raise http_error(resp.status, current)
                                current = urljoin(current, loc)
                                dest = _url(current)
                                if not public:
                                    if _origin(dest) == _origin(self.base):
                                        self._local(current, None)
                                    elif transfer:
                                        public = True
                                    else:
                                        raise ApiError(resp.status, "Cross-origin API redirect refused.")
                                continue
                            if resp.status == 500 and (_field_recovery.get() or (
                                    u.hostname == "api.figma.com" and u.path.startswith("/v1/images/"))):
                                # These readers retry with smaller field sets or batches of nodes.
                                raise http_error(resp.status, current)
                            if resp.status in RETRYABLE_STATUSES:
                                self.slots.retry(resp.status)
                                limited = resp.status == 429
                                delay = resp.getheader("Retry-After")
                                if delay:
                                    try:
                                        pause = (int(delay) if delay.isdecimal() else
                                                 max(0, parsedate_to_datetime(delay).timestamp()-time.time()))
                                    except (ValueError,TypeError,OverflowError):
                                        raise http_error(resp.status, current) from None
                                elif resp.status == 429 and u.hostname == "api.trello.com":
                                    pause = 10  # Trello limits per 10-second window and sends no Retry-After.
                                else:
                                    pause = min(2 ** attempt, 30)
                                # Honour a long Retry-After (Atlassian: up to the hourly reset; Figma: per-minute
                                # tiers) rather than silently turning the rest of the run into gaps.
                                if resp.status == 429 and bucket and (pause > 900 or attempt == retries):
                                    with self.rate_lock:
                                        self.blocked_until[bucket] = time.monotonic() + min(pause, 86400)
                                if pause > 900 or attempt == retries:
                                    if delay or limited:
                                        with self.rate_lock:
                                            self.retry_after = max(self.retry_after, time.monotonic() + pause)
                                    raise http_error(resp.status, current, retry_after=pause)
                                break
                            if transfer and resp.status in (200, 206, 304):
                                return transfer.receive(resp, u.geturl())
                            if resp.status != 200:
                                raise http_error(resp.status, current, error_preview(resp, 300))
                            try:
                                data, body = json_response(resp, self.progress)
                                # Preserve a header-only continuation on replay as well.
                                link = resp.getheader("Link")
                                if link and isinstance(data, dict) and "results" in data:
                                    match = re.search(r'<([^>]+)>\s*;[^,]*?\brel\s*=\s*"?next\b', link, re.I)
                                    if match and not data.get("_links", {}).get("next"):
                                        data.setdefault("_links", {})["next"] = match[1]
                                        body = json.dumps(data, separators=(",", ":")).encode()
                                return data, body
                            except ValueError:
                                u2 = urlsplit(current)
                                raise ValueError("Expected JSON but received another kind of response on GET "
                                                 f"{urlunsplit((u2.scheme, u2.netloc, u2.path, '', ''))}. "
                                                 "Check the server URL and its context path.") from None
                else:
                    raise ValueError("Too many HTTP redirects.")
            except (TimeoutError, ConnectionError, IncompleteRead) as exc:
                if attempt == retries or (isinstance(exc, TruncatedJSON) and _field_recovery.get()):
                    raise
                pause = min(2 ** attempt, 30)
            if limited:
                self.slots.cooldown(pause)
            else:
                wait_retry(pause)

    def _object(self, member, url, headers):
        checkpoint = self.checkpoint
        request = ["object", url, headers]
        prior = checkpoint.previous_file(request, member)
        validator = {"previous": prior[1]} if prior and prior[0] == member else {}
        response = self._request(url, None, headers, validator=validator)
        if response is None:
            etag = validator.get("etag") or prior[1]
            if etag == prior[1]:
                try:
                    raw = checkpoint.prior.read(member)
                    result = json.loads(raw)
                except (BadZipFile, EOFError, KeyError, ValueError, zlib.error):
                    pass
                else:
                    if isinstance(result, dict):
                        checkpoint.accept_object(member, request, etag, raw)
                        with checkpoint.lock:
                            checkpoint.hits += 1
                        return result, raw
            validator.clear()
            response = self._request(url, None, headers, validator=validator)
        value, raw = response
        if isinstance(value, dict):
            checkpoint.accept_object(member, request, validator.get("etag"), raw)
        return value, raw

    def get(self, path, params=None, *, headers=None, member=None):
        url = self._local(path, params)
        def read():
            if member and self.checkpoint and not temporary:
                return self._object(member, url, headers)
            return self._read(url, None, headers)
        # Render URLs and fill links are generated on demand, even without signed query parameters.
        parts = urlsplit(url)
        temporary = parts.hostname == "api.figma.com" and (
            parts.path.startswith("/v1/images/") or parts.path.endswith("/images"))
        if not self.checkpoint:
            return read()[0]
        data = self.checkpoint.json((url, headers), read, temporary=temporary)
        if self.checkpoint.retrying and self.failed_links and isinstance(data, dict):
            self._renew_figma_links(data, path, params, headers, temporary)
        return data

    def _renew_figma_links(self, data, path, params, headers, temporary):
        def image_map(payload):
            meta = payload.get("meta", payload)
            images = meta.get("images") if isinstance(meta, dict) else None
            return images if isinstance(images, dict) else {}

        def valid_link(value):
            if not isinstance(value, str):
                return False
            try:
                _origin(_url(value))  # Also check the port before replacing a usable URL.
            except ValueError:
                return False
            return True

        # Keep successful URLs so their binaries are reused on the recovery pass.
        if temporary:
            images = image_map(data)
            expired = [key for key, link in images.items() if isinstance(link, str) and link in self.failed_links]
            if not expired:
                return
            if urlsplit(path).path.lstrip("/").startswith("v1/images/"):
                params = {**(params or {}), "ids": ",".join(expired)}
        elif ("document" not in data or not data.get("version") or not isinstance(data.get("thumbnailUrl"), str)
              or data["thumbnailUrl"] not in self.failed_links):
            return
        try:
            fresh, _ = self._read(self._local(path, params), None, headers)
        except (ApiError, ValueError, ConnectionError, TimeoutError, socket.gaierror, ssl.SSLError, HTTPException):
            # The original failed download remains visible in the report.
            return
        if not isinstance(fresh, dict):
            return
        if temporary:
            links = image_map(fresh)
            for key in expired:
                if valid_link(links.get(key)):
                    images[key] = links[key]
        elif fresh.get("version") == data["version"] and valid_link(fresh.get("thumbnailUrl")):
            data["thumbnailUrl"] = fresh["thumbnailUrl"]

    def download(self, path, target, params=None, *, headers=None):
        return self._download(self._local(path, params), target, headers, False)

    def external_download(self, url, target):
        try:
            return self._download(url, target, None, True)
        except (ApiError, InvalidDownload) as exc:
            if (self.base.hostname == "api.figma.com" and self.checkpoint and not self.checkpoint.retrying
                    and getattr(exc, "status", None) in (None, 401, 403, 404, 408, 410, 500, 502, 503, 504)):
                self.failed_links.add(url)
            raise

    def _download(self, url, target, headers, external):
        return download_file(self, (url, headers, external), Path(target),
                             lambda transfer: self._read(url, transfer, headers, external), url=url)


def _write_design(row, stream):
    """Use the fast JSON encoder per bounded subtree, never for a whole large design."""
    options = dict(ensure_ascii=False, separators=(",", ":"), allow_nan=False)

    def fits(value):
        # Bound both many small geometry objects and long text/path values.
        budget = 256 * 1024
        pending = [value]
        while pending:
            item = pending.pop()
            if isinstance(item, (dict, list)):
                budget -= 32 * len(item)
                if budget < 0:
                    return False
                if isinstance(item, dict):
                    pending.extend(item.values())
                    pending.extend(item)
                else:
                    pending.extend(item)
            elif isinstance(item, str):
                budget -= len(item)
                if budget < 0:
                    return False
        return True

    def write(value):
        if not isinstance(value, (dict, list)) or fits(value):
            stream.write(json.dumps(value, **options))
        elif isinstance(value, list):
            stream.write("[")
            for i, child in enumerate(value):
                if i:
                    stream.write(",")
                write(child)
            stream.write("]")
        else:
            stream.write("{")
            for i, (key, child) in enumerate(value.items()):
                if i:
                    stream.write(",")
                stream.write(json.dumps(key, **options))
                stream.write(":")
                write(child)
            stream.write("}")

    write(row)


class _SmallRows:
    """Stage small JSONL members in one append-only file, flushing in batches."""
    def __init__(self, path):
        self.path = path
        self.buffer = bytearray()
        self.offset = 0

    def append(self, data):
        start = self.offset + len(self.buffer)
        self.buffer.extend(data)
        if len(self.buffer) >= 1 << 20:
            self.flush()
        return start, len(data)

    def flush(self):
        if self.buffer:
            with self.path.open("ab") as f:
                f.write(self.buffer)
            self.offset += len(self.buffer)
            self.buffer.clear()


class Archive:
    """Independent disk-backed resources; ZIP publication is serial and atomic."""
    def __init__(self, tmp, service, workers, progress=None, checkpoint=None):
        self.checkpoint = checkpoint
        self.tmp = Path(tmp)
        self.progress = progress
        self.service = service
        self.catalogs = Catalogs(service)
        self.small = _SmallRows(self.tmp / "small-jsonl")
        self.workers = workers
        self.started = timestamp()
        self.groups, self.resources, self.paths = {}, Index(), Index()
        replacing = bool(checkpoint and checkpoint.prior_output and checkpoint.prior_output.is_file())
        self.revision_reads = Index() if replacing else None
        self.activities = ActivityChecks(replacing) if service == "youtrack" and checkpoint else None
        self.check_designs = service == "figma" and not replacing
        self.active = {}
        self.sequence = 0
        self.mode = "full"
        self.notes = []
        self.lock = Lock()
        self.optional = set(OPTIONAL_STATUSES)

    def note(self, message):
        with self.lock:
            self.notes.append(str(message))

    def _begin(self, name, scope, kind, retry=False):
        name = str(name)
        parts = name.split("/")
        if (PurePosixPath(name).is_absolute() or any(p in ("",".","..") for p in parts)
                or re.search(r"[\\:\x00-\x1f]", name) or name in ("report.json","report.txt")):
            raise ValueError("Unsafe ZIP member name.")
        with self.lock:
            existing = self.resources.get(name)
            if name in self.active or existing and not (
                    retry and kind == existing["kind"] == "file" and existing["status"] == "unavailable"):
                raise ValueError(f"Duplicate archive resource: {name}")
            entry = self.active[name] = dict(scope=scope, kind=kind, status="reading", count=0)
            self.sequence += 1
            local = self.tmp / ("part-" + str(self.sequence))
        return entry, local

    def _end(self, path):
        with self.lock:
            self.resources[path] = self.active.pop(path)

    def gap(self, path, *, kind, scope, reason, status=None, retryable=False, projection=None):
        """Record a service-specific optional failure, including midway through a stream."""
        with self.lock:
            entry = self.active.get(path) or self.resources.get(path) or dict(scope=scope, kind=kind, count=0)
            entry.update(status="partial" if entry["count"] else "unavailable", reason=reason)
            if status is not None:
                entry["http_status"] = status
            if retryable:
                entry["retryable"] = True
            if projection is not None:
                entry["projection"] = projection
            if path not in self.active:
                self.resources[path] = entry

    @checked_pages(ValueError, KeyError, TypeError, AttributeError)
    def optional_rows(self, path, iterable, *, scope=None, extra=()):
        """A child read may fail independently of the combined JSONL it feeds."""
        try:
            yield from iterable
        except ApiError as exc:
            if exc.status not in self.optional and exc.status not in extra:
                raise
            self.gap(path, kind="jsonl", scope=scope, reason=str(exc), status=exc.status)

    @checked_pages(ValueError, KeyError, TypeError, AttributeError)
    def rows(self, path, iterable, *, scope=None):
        entry, local = self._begin(path, scope, "jsonl")
        digest = hashlib.sha256() if self.activities and self.activities.matches(path) else None
        versions = IdSet() if self.check_designs and path.startswith("files/") and path.endswith("/history.jsonl") else None
        comments = self.service in ("youtrack", "figma") and path.endswith("/comments.jsonl")
        actions = self.service == "trello" and path.endswith("/history.jsonl")
        missing_text = 0
        with ExitStack() as stack:
            f = None
            small = bytearray()
            try:
                for row in iterable:
                    line = None
                    if isinstance(row, EncodedRow):
                        row, line = row
                    if comments or (actions and row.get("type") == "commentCard"):
                        if (comment_text(self.service, row) is None and row.get("deleted") is not True
                                and not row.get("attachments") and not row.get("media")):
                            missing_text += 1
                    if versions is not None and not versions.add(design_version(path, row)):
                        raise ValueError(f"{path}: duplicate design version")
                    self.catalogs.observe(path, row)
                    if self.progress:
                        self.progress.advance(objects=1)
                    document = self.service == "figma" and isinstance(row, dict) and ("document" in row or "file" in row)
                    if not document:
                        if line is None:
                            line = json.dumps(row, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                        if digest is not None:
                            self.activities.add(path, row)
                            digest.update(line.encode("utf-8"))
                            digest.update(b"\n")
                        if f is None and len(small) + len(line) < 8192:
                            encoded = line.encode("utf-8")
                            if len(small) + len(encoded) < 8192:
                                small.extend(encoded)
                                small.append(10)
                                entry["count"] += 1
                                continue
                    if f is None:
                        f = stack.enter_context(local.open("w", encoding="utf-8", newline="\n"))
                        f.write(small.decode("utf-8"))
                        small.clear()
                    if document:
                        _write_design(row, f)
                        del row
                    else:
                        f.write(line)
                        del line
                    f.write("\n")
                    entry["count"] += 1
            except ApiError as exc:
                if exc.status not in self.optional:
                    raise
                entry.update(status="partial" if entry["count"] else "unavailable", http_status=exc.status, reason=str(exc))
            else:
                if entry["status"] == "reading":
                    entry["status"] = "read"
        if missing_text:
            self.gap(path + "#text", kind="jsonl", scope=scope,
                     reason=f"Missing text in {missing_text} comment(s)")
        if digest is not None:
            self.activities.digests[path] = digest.digest()
        if entry["count"] or entry["status"] == "read":
            with self.lock:
                self.paths[path] = self.small.append(small) if small else (local if entry["count"] else None)
        self._end(path)
        return entry["count"]

    def record(self, path, dictionary, *, scope=None):
        return self.rows(path, [dictionary], scope=scope)

    @contextmanager
    def history(self, path):
        with history_reads() as keys:
            yield keys
        if self.checkpoint and keys:
            if self.revision_reads is not None:
                self.revision_reads[path] = list(keys)
            if self.resources[path]["status"] != "read":
                self.checkpoint.forget_reads(keys)

    def _records(self, path):
        local = self.paths.get(path)
        if isinstance(local, tuple):
            offset, length = local
            with self.small.path.open("rb") as f:
                f.seek(offset)
                for line in f.read(length).splitlines():
                    yield json.loads(line)
        elif local is not None:
            with local.open("rb") as f:
                for line in f:
                    yield json.loads(line)

    def file(self, path, fetch, *, scope=None, retry=False, recoverable=(), direct=False):
        entry, local = self._begin(path, scope, "file", retry)
        try:
            with archive_only(direct, asset=binary_key(self.service, path)):
                n = fetch(local)
        except InvalidDownload as exc:
            entry.update(status="unavailable", reason=str(exc))
            if retry:
                entry["retryable"] = True
            self._end(path)
            return 0
        except ApiError as exc:
            entry.update(status="unavailable", http_status=exc.status, reason=str(exc))
            if exc.status not in self.optional and exc.status not in recoverable:
                raise
            self._end(path)
            return 0
        if self.checkpoint and (prior := self.checkpoint.deferred.get(str(local))):
            size = self.checkpoint.prior.getinfo(prior[0]).file_size
        else:
            size = local.stat().st_size
        if n is not None and n != size:
            raise ValueError("Downloaded file size mismatch.")
        self.paths[path] = local
        entry.update(status="saved", count=1, bytes=size)
        self._end(path)
        if self.progress:
            self.progress.advance(objects=1)
        return size

    def finish(self, output, overwrite, *, allow_retry=False):
        if self.active:
            raise ValueError("Unfinished archive resources; existing archive preserved.")
        if self.checkpoint and not self.checkpoint.deferred:
            # Downloads are done. Release the old ZIP's directory before building the new one.
            self.checkpoint.close_archive()
        report = dict(source=self.service, mode=self.mode, scope="Visible resources for this account and selection",
                      checks={"independent_recheck": "not_available"},
                      not_verified=["Live API pagination is not a snapshot. Hidden data has no independent total."],
                      workers=self.workers, started_utc=self.started, finished_utc=timestamp(),
                      groups=self.groups, resources=self.resources, notes=self.notes)
        finalize(report, overwrite and os.path.lexists(output), self.checkpoint)
        self.small.flush()
        if overwrite and output.is_file() and self.service in ("confluence", "youtrack"):
            # Evict every affected history before the single revision retry.
            reason = None
            for root, message in lost_history(output, self._records, self.paths):
                reason = reason or message
                if not self.checkpoint:
                    break
                keys = self.revision_reads and self.revision_reads.get(root + "/history.jsonl")
                if not keys:
                    self.checkpoint.discard_json()
                    break
                self.checkpoint.forget_reads(keys)
            if reason:
                if allow_retry:
                    raise RetryHistory
                raise RuntimeError(f"Missing or changed previously saved history: {reason}. Previous ZIP preserved.")
        zpath = self.tmp / "result.zip"
        if self.progress:
            self.progress.phase("packing", len(self.paths))
        with ExitStack() as stack, ZipFile(zpath, "x", ZIP_DEFLATED, compresslevel=2) as z:
            packed = stack.enter_context(self.small.path.open("rb")) if self.small.offset else None
            for name, local in self.paths.items(ordered=True):
                if self.progress:
                    self.progress.advance(steps=1)
                if local is None:
                    z.writestr(name, b"", compress_type=ZIP_STORED)
                    continue
                if isinstance(local, tuple):
                    offset, length = local
                    packed.seek(offset)
                    data = packed.read(length)
                    if len(data) != length:
                        raise ValueError(f"Truncated JSONL staging data for {name}")
                    z.writestr(name, data)
                    continue
                if self.resources[name]["kind"] == "file":
                    archive_binary(z, local, name, self.checkpoint)
                    self.catalogs.file(name, self.resources[name]["scope"])
                else:
                    z.write(local, name)
                local.unlink(missing_ok=True)
            if self.checkpoint:
                self.checkpoint.close_archive()
                self.checkpoint.tag_objects(z)
            self.catalogs.write(z, report)
            write_json(z, report)
            with z.open("report.txt", "w", force_zip64=True) as summary:
                def line(text):
                    summary.write((text + "\n").encode())
                line(f"{self.service} ({self.mode})")
                line(f"Outcome: {report['outcome']}")
                line(f"DataExporter {EXPORTER_VERSION}")
                line(f"Saved: {report['counts']}")
                line(f"Resources: {dict(report['resource_outcomes'])}")
                line("Groups:")
                for key, group in self.groups.items():
                    line(f"  {key}: {group}")
                line("Gaps:")
                for gap in report["gaps"].rows.values():
                    line(f"  {gap['path']}: {gap['reason']}")
                for note in self.notes + report["not_verified"]:
                    line(note)
        self.small.path.unlink(missing_ok=True)
        zpath.chmod(0o600)
        if self.checkpoint:
            self.checkpoint.check_publication(zpath, output, report)
        if overwrite and "selection" in report:
            check_selection(output, self.service, self.mode, report["selection"])
        verify_replacement(zpath, output if overwrite else None, self.checkpoint, report, self.progress,
                           activities=self.activities)
        if overwrite:
            os.replace(zpath, output)
        else:
            os.link(zpath, output)


def run_cli(service, export_fn, argv=None, configure=None, prepare=None):
    prefix = service.upper()
    parser = argparse.ArgumentParser(allow_abbrev=False, description=f"Export visible {service} data into a ZIP containing JSONL.")
    fixed = {"figma": "https://api.figma.com", "trello": "https://api.trello.com"}
    if service not in fixed:
        parser.add_argument("--url", default=os.environ.get(prefix+"_URL"))
    quick_help = {
        "trello": "Skip uploaded files and image assets",
        "confluence": "Skip attachment downloads and space icons",
        "youtrack": "Skip attachment downloads, keep metadata and history",
        "figma": "Skip PNGs, fills, thumbnails and historical document bodies",
    }
    archive_options(parser, quick_help[service], max_workers=12 if service == "youtrack" else DEFAULT_WORKERS)
    if configure:
        configure(parser)
    args = parser.parse_args(argv)
    def setting(key, label, hidden=False):
        value = os.environ.get(prefix+"_"+key)
        if not value and sys.stdin.isatty():
            value = input(label+": ")  # Tokens are shown while typing so pasting mistakes are visible.
        if not value:
            raise ValueError("Set "+prefix+"_"+key)
        return value.strip()
    try:
        args.output = archive_path(args, service)
        if not args.preflight and not args.overwrite and os.path.lexists(args.output):
            raise ValueError("Archive already exists; use --overwrite or REFRESH=1.")
        base = fixed.get(service) or args.url or setting("URL", "HTTPS server URL")
        entered, base = base, site_url(service, base)
        if base != entered.strip().rstrip("/"):
            print(f"Server URL adjusted to {base}: page path dropped.", file=sys.stderr)
        if service == "trello":
            key = setting("KEY","Trello API key",True)
            token = setting("TOKEN","Trello token",True)
            key, token = quote(key, safe=""), quote(token, safe="")
            headers = {"Authorization":f'OAuth oauth_consumer_key="{key}", oauth_token="{token}"'}
        elif service == "confluence":
            email = setting("EMAIL","Atlassian email")
            token = setting("TOKEN","Atlassian API token",True)
            headers = {"Authorization":"Basic "+base64.b64encode(f"{email}:{token}".encode()).decode()}
        elif service == "figma":
            headers = {"X-Figma-Token":setting("TOKEN","Figma personal access token",True)}
        else:
            headers = {"Authorization":"Bearer "+setting("TOKEN","YouTrack permanent token",True)}
        with closing(Api(base, headers, args.workers)) as api:
            verify_login(service, api)
            if prepare:
                prepare(args)
            if args.preflight:
                from .export_preview import preview
                return preview(service, api, args, ApiError)
            args.output.parent.mkdir(parents=True, exist_ok=True)
            settings = {k: v for k, v in vars(args).items() if k not in ("workers", "output", "overwrite", "preflight")}
            def attempt():
                with tempfile.TemporaryDirectory(dir=api.checkpoint.work, prefix=".export-") as tmp:
                    out = Archive(tmp, service, args.workers, api.progress, api.checkpoint)
                    out.mode = "quick" if args.quick else "full"
                    if service in ("trello", "figma"):
                        out.optional.add(401)  # Scope gap after a successful login.
                    if service == "figma":
                        out.optional.add(429)
                    export_fn(api, out, args)
                    allow_retry = getattr(api, "retry_after", 0) <= time.monotonic()
                    if allow_retry and RetryGaps not in api.checkpoint.retried:
                        if (service == "figma" and getattr(api, "failed_links", None)) or any(
                            e.get("http_status") in RETRYABLE_STATUSES or e.get("retryable")
                            or e.get("reason") == "binary transfer failed" for e in out.resources.values()
                        ):
                            raise RetryGaps
                    if api.checkpoint.hits or api.checkpoint.resumed_bytes:
                        out.note(api.checkpoint.summary())
                    out.finish(args.output, args.overwrite,
                               allow_retry=allow_retry and RetryHistory not in api.checkpoint.retried)

            filters = {name + "s": sorted(set(settings[name]))
                       for name in ("file", "team", "folder", "custom_content_type") if name in settings}
            selected = selection(base, getattr(api, "account_id", None), **filters)
            with export_run(api, service, args.output, (base, headers, settings), selection=selected, quick=args.quick):
                retry_export(api, attempt)
        print(f"Saved {args.output}. See report.txt for coverage and gaps.")
        return 0
    except KeyboardInterrupt:
        print("Export interrupted.", file=sys.stderr)
        return 130
    except (socket.gaierror, ConnectionError, TimeoutError, ssl.SSLError) as exc:
        host = urlsplit(locals().get("base") or "").hostname or "the server"
        print(f"Export failed: could not connect to {host} ({exc}). Check the server URL, VPN and network.", file=sys.stderr)
        return 1
    except (OSError, EOFError, ValueError, ApiError, RuntimeError, HTTPException) as exc:
        print(f"Export failed: {exc}", file=sys.stderr)
        return 1
    except (KeyError, TypeError, AttributeError) as exc:
        print(f"Export failed: {service} returned an unexpected response shape ({exc!r}). "
              "Retry; if it repeats, report it with report.json.", file=sys.stderr)
        return 1
