"""Shared read-only HTTP transport, JSONL archive writer and CLI for service exporters."""
from __future__ import annotations

import argparse
import base64
from collections import Counter
import getpass
from email.utils import parsedate_to_datetime
import hashlib
from http.client import HTTPSConnection, HTTPException, IncompleteRead
import ipaddress
from io import TextIOWrapper
import json
import os
from pathlib import Path, PurePosixPath
import re
import socket
import ssl
import sys
import tempfile
from threading import BoundedSemaphore, Lock
import time
import unicodedata
from urllib.parse import quote, unquote, urlencode, urljoin, urlsplit, urlunsplit
from zipfile import ZIP_DEFLATED, ZipFile

from export_support import DEFAULT_WORKERS, timestamp, worker_count


class ApiError(Exception):
    def __init__(self, status, message=None):
        self.status = status
        super().__init__(message or f"HTTP {status}")


def segment(value):
    value = str(value)
    if re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,100}", value) and not value.endswith(".") and not re.fullmatch(
            r"(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(\..*)?", value, re.I):
        return value
    # Keep useful extensions and readable names, while protecting against path
    # traversal, device names, normalization collisions and overlong ZIP names.
    leaf = re.split(r"[/\\]", value)[-1]
    clean = "".join(c if c.isalnum() or c in " ._-" else "_" for c in leaf).strip(" .")
    stem, suffix = os.path.splitext(clean)
    clipped = unicodedata.normalize("NFC", stem).encode()[:96].decode("utf-8","ignore")
    suffix = suffix if len(suffix.encode()) <= 20 else ""
    return "~" + hashlib.sha256(value.encode()).hexdigest()[:20] + "-" + clipped + suffix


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


class Api:
    def __init__(self, base_url, headers, workers=DEFAULT_WORKERS):
        self.base_url = base_url.rstrip("/")
        self.base = _url(self.base_url)
        if self.base.query:
            raise ValueError("Do not include a query in the server URL.")
        self.headers = headers
        self.slots = BoundedSemaphore(workers)
        self.tls = ssl.create_default_context()
        self.blocked_until = {}
        self.rate_lock = Lock()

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

    def _read(self, url, target, headers, external=False):
        for attempt in range(3):
            current, public = url, external
            try:
                for _ in range(6):
                    u = _url(current)
                    bucket = self._rate_key(u)
                    if bucket:
                        with self.rate_lock:
                            if self.blocked_until.get(bucket, 0) > time.monotonic():
                                raise ApiError(429)
                    conn = (_PublicHTTPS if public else HTTPSConnection)(
                        u.hostname, u.port or 443, timeout=60, context=self.tls)
                    with self.slots:
                        try:
                            request_headers = {"Accept-Encoding":"identity", "User-Agent":"DataExporter/1.0"}
                            if not public:
                                request_headers.update(self.headers)
                                request_headers.update(headers or {})
                            conn.request("GET", urlunsplit(("", "", u.path or "/", u.query, "")), headers=request_headers)
                            resp = conn.getresponse()
                            if resp.status in (301,302,303,307,308):
                                loc = resp.getheader("Location")
                                if not loc:
                                    raise ApiError(resp.status)
                                current = urljoin(current, loc)
                                dest = _url(current)
                                if not public:
                                    if _origin(dest) == _origin(self.base):
                                        self._local(current, None)
                                    elif target is not None:
                                        public = True
                                    else:
                                        raise ApiError(resp.status, "Cross-origin API redirect refused.")
                                continue
                            if resp.status in (429, 502, 503, 504):
                                delay = resp.getheader("Retry-After")
                                if delay:
                                    try:
                                        pause = (int(delay) if delay.isdecimal() else
                                                 max(0, parsedate_to_datetime(delay).timestamp()-time.time()))
                                    except (ValueError,TypeError,OverflowError):
                                        raise ApiError(resp.status) from None
                                else:
                                    pause = 2 ** attempt
                                if resp.status == 429 and bucket and (pause > 30 or attempt == 2):
                                    with self.rate_lock:
                                        self.blocked_until[bucket] = time.monotonic() + min(pause, 86400)
                                if pause > 30 or attempt == 2:
                                    raise ApiError(resp.status)
                                break
                            if resp.status != 200:
                                raise ApiError(resp.status)
                            if target is None:
                                return json.loads(resp.read())
                            if resp.getheader("Content-Encoding","identity").lower() != "identity":
                                raise ValueError("Unexpected compressed binary response.")
                            size = 0
                            with Path(target).open("wb") as out:
                                while chunk := resp.read(128 * 1024):
                                    out.write(chunk)
                                    size += len(chunk)
                            length = resp.getheader("Content-Length")
                            if length is not None and size != int(length):
                                raise IncompleteRead(b"", int(length) - size)
                            return size
                        finally:
                            conn.close()
                else:
                    raise ValueError("Too many HTTP redirects.")
            except (TimeoutError, ConnectionError, IncompleteRead):
                if attempt == 2:
                    raise
                pause = 2 ** attempt
            time.sleep(pause)

    def get(self, path, params=None, *, headers=None):
        return self._read(self._local(path, params), None, headers)

    def download(self, path, target, params=None, *, headers=None):
        return self._read(self._local(path, params), target, headers)

    def external_download(self, url, target):
        return self._read(url, target, None, external=True)


class Archive:
    """Independent disk-backed resources; ZIP publication is serial and atomic."""
    def __init__(self, tmp, service, workers):
        self.tmp = Path(tmp)
        self.service = service
        self.workers = workers
        self.started = timestamp()
        self.groups, self.resources, self.paths = {}, {}, {}
        self.notes = []
        self.lock = Lock()

    def note(self, message):
        with self.lock:
            self.notes.append(str(message))

    def _begin(self, name, scope, kind):
        name = str(name)
        parts = name.split("/")
        if (PurePosixPath(name).is_absolute() or any(p in ("",".","..") for p in parts)
                or re.search(r"[\\:\x00-\x1f]", name) or name in ("report.json","report.txt")):
            raise ValueError("Unsafe ZIP member name.")
        with self.lock:
            if name in self.resources:
                raise ValueError(f"Duplicate archive resource: {name}")
            entry = self.resources[name] = dict(scope=scope, kind=kind, status="reading", count=0)
            local = self.tmp / ("part-" + str(len(self.resources)))
        return entry, local

    def gap(self, path, *, kind, scope, reason, status=None):
        """Record a service-specific optional failure, including midway through a stream."""
        with self.lock:
            entry = self.resources.setdefault(path, dict(scope=scope, kind=kind, count=0))
            entry.update(status="partial" if entry["count"] else "unavailable", reason=reason)
            if status is not None:
                entry["http_status"] = status

    def rows(self, path, iterable, *, scope=None):
        entry, local = self._begin(path, scope, "jsonl")
        with local.open("w", encoding="utf-8", newline="\n") as f:
            try:
                for row in iterable:
                    json.dump(row, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                    f.write("\n")
                    entry["count"] += 1
            except ApiError as exc:
                if exc.status not in (400,402,403,404,405,410,413,414,422,429,501):
                    raise
                entry.update(status="partial" if entry["count"] else "unavailable", http_status=exc.status)
            else:
                if entry["status"] == "reading":
                    entry["status"] = "read"
        if entry["count"] or entry["status"] == "read":
            self.paths[path] = local
        return entry["count"]

    def record(self, path, dictionary, *, scope=None):
        return self.rows(path, [dictionary], scope=scope)

    def file(self, path, fetch, *, scope=None):
        entry, local = self._begin(path, scope, "file")
        try:
            n = fetch(local)
        except ApiError as exc:
            entry.update(status="unavailable", http_status=exc.status)
            if exc.status not in (400,402,403,404,405,410,413,414,422,429,501):
                raise
            return 0
        size = local.stat().st_size
        if n is not None and n != size:
            raise ValueError("Downloaded file size mismatch.")
        self.paths[path] = local
        entry.update(status="saved", count=1, bytes=size)
        return size

    def finish(self, output, overwrite):
        if self.resources and not any(e["status"] in ("read","saved","partial") for e in self.resources.values()):
            outcomes = dict(Counter(e.get("http_status",e["status"]) for e in self.resources.values()))
            raise ValueError(f"No requested resource could be read ({outcomes}); existing archive preserved.")
        counts = Counter(e["status"] for e in self.resources.values())
        report = dict(source=self.service, workers=self.workers, started_utc=self.started, finished_utc=timestamp(),
                      counts=dict(records=sum(e["count"] for e in self.resources.values() if e["kind"]=="jsonl"),
                                  files=sum(e["count"] for e in self.resources.values() if e["kind"]=="file"),
                                  file_bytes=sum(e.get("bytes",0) for e in self.resources.values())),
                      resource_outcomes=counts, groups=self.groups, resources=self.resources, notes=self.notes)
        zpath = self.tmp / "result.zip"
        with ZipFile(zpath, "x", ZIP_DEFLATED) as z:
            for name in sorted(self.paths):
                z.write(self.paths[name], name)
            with z.open("report.json", "w", force_zip64=True) as binary:
                with TextIOWrapper(binary, encoding="utf-8", newline="\n") as out:
                    json.dump(report, out, ensure_ascii=False, indent=2, sort_keys=True)
                    out.write("\n")
            lines = [self.service, f"Saved: {report['counts']}", f"Resources: {dict(counts)}", "Groups:"]
            lines.extend(f"  {k}: {v}" for k,v in self.groups.items())
            lines.extend(["Gaps:", *(f"  {k}: {v['status']} {v.get('reason') or ('HTTP ' + str(v.get('http_status')))}" for k,v in self.resources.items()
                                      if v['status'] in ('partial','unavailable')), *self.notes,
                          "Live reads are not a snapshot. Hidden data has no independent total. See report.json for each resource."])
            z.writestr("report.txt", "\n".join(lines)+"\n")
        zpath.chmod(0o600)
        if overwrite:
            os.replace(zpath, output)
        else:
            os.link(zpath, output)


def run_cli(service, export_fn, argv=None, configure=None):
    prefix = service.upper()
    parser = argparse.ArgumentParser(description=f"Export visible {service} data into a ZIP containing JSONL.")
    parser.add_argument("--url", default=os.environ.get(prefix+"_URL"))
    parser.add_argument("--output", type=Path, default=Path("exports")/(service+".zip"))
    parser.add_argument("--workers", type=worker_count, default=DEFAULT_WORKERS)
    parser.add_argument("--overwrite", action="store_true")
    if configure:
        configure(parser)
    args = parser.parse_args(argv)
    def setting(key, label, hidden=False):
        value = os.environ.get(prefix+"_"+key)
        if not value and sys.stdin.isatty():
            value = (getpass.getpass if hidden else input)(label+": ")
        if not value:
            raise ValueError("Set "+prefix+"_"+key)
        return value.strip()
    try:
        if not args.overwrite and os.path.lexists(args.output):
            raise ValueError("Archive already exists; use --overwrite or the refresh target.")
        defaults = {"figma":"https://api.figma.com", "trello":"https://api.trello.com"}
        base = args.url or defaults.get(service) or setting("URL", "HTTPS server URL")
        if service in defaults and base.rstrip("/") != defaults[service]:
            raise ValueError("Use the official "+service+" API base URL.")
        if service == "trello":
            key = setting("KEY","Trello API key",True)
            token = setting("TOKEN","Trello token",True)
            key, token = quote(key, safe=""), quote(token, safe="")
            headers = {"Authorization":f'OAuth oauth_consumer_key="{key}", oauth_token="{token}"'}
        elif service == "confluence":
            email = setting("EMAIL","Atlassian email")
            token = setting("TOKEN","Atlassian API token",True)
            headers = {"Authorization":"Basic "+base64.b64encode(f"{email}:{token}".encode()).decode()}
            if not urlsplit(base).path.rstrip("/"):
                base = base.rstrip("/") + "/wiki"
        elif service == "figma":
            headers = {"X-Figma-Token":setting("TOKEN","Figma personal access token",True)}
        else:
            headers = {"Authorization":"Bearer "+setting("TOKEN","YouTrack permanent token",True)}
        api = Api(base, headers, args.workers)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=args.output.parent, prefix=".export-") as tmp:
            out = Archive(tmp, service, args.workers)
            export_fn(api, out, args)
            out.finish(args.output, args.overwrite)
        print(f"Saved {args.output}. See report.txt for coverage and gaps.")
        return 0
    except (OSError, EOFError, ValueError, ApiError, RuntimeError, HTTPException) as exc:
        print(f"Export failed: {exc}", file=sys.stderr)
        return 1
