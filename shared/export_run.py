"""CLI run state: resumable network reads, independent of temporary ZIP staging."""
from __future__ import annotations

from collections import Counter, deque
from contextlib import ExitStack, contextmanager
from functools import wraps
import hashlib
from inspect import isgeneratorfunction
from http.client import IncompleteRead
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import tempfile
from threading import Lock, local
import time
import zlib
import struct
from contextvars import ContextVar
from urllib.parse import urlsplit
from weakref import WeakValueDictionary
from zipfile import BadZipFile, ZipFile, ZIP_DEFLATED, ZIP_STORED

from .http_support import PackedJSON, _SIGNED_LINK, unpack_json
from .export_index import Index
from .export_stop import check_stop, interruptible
from .export_guard import check_selection, output_lock


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


_CACHE_TTL = 24 * 3600
_STRONG_ETAG = re.compile(r'"[!#-~]*"')

_CHUNK = 64 * 1024
_SYNC_BYTES = 16 * 1024 * 1024


_validation = ContextVar("download_validation", default=None)
_file_version = ContextVar("download_version", default=None)
_prefix_check = ContextVar("download_prefix_check", default=None)
PREFIX_BYTES = 4096
_archive_only = ContextVar("archive_only", default=False)
_asset = ContextVar("download_asset", default=None)


def _file_source(url):
    """Keep the origin, path and variant parameters. Only a scoped asset may rotate its signature."""
    if _asset.get() is not None and _SIGNED_LINK.search(url.encode()):
        parts = urlsplit(url)
        query = "&".join(pair for pair in parts.query.split("&")
                         if not re.fullmatch(r"sign|sig|signature|token|expires|key-pair-id|policy|"
                                             r"x-(?:amz|goog)-(?:algorithm|credential|date|expires|security-token|"
                                             r"signature|signedheaders)", pair.partition("=")[0], re.I))
        url = parts._replace(query=query).geturl()
    return _digest(url)


@contextmanager
def scoped(variable, value):
    """Set a context variable only for this read, restoring nested scopes on exit."""
    token = variable.set(value)
    try:
        yield value
    finally:
        variable.reset(token)


@contextmanager
def archive_only(enabled=True, *, asset=None):
    """The consumer only needs the size until packing, never the staged bytes."""
    with scoped(_archive_only, enabled), scoped(_asset, asset):
        yield


class RetryPrior(Exception):
    """A previous ZIP failed its CRC while streaming; rebuild with normal downloads."""


def validate_prefix(check):
    """Inspect a bounded prefix before the transfer becomes a reusable file."""
    return scoped(_prefix_check, check)


def validate_download(check):
    """Check service-specific content before committing a shared download."""
    return scoped(_validation, check)


def checked_download(fetch, target, validate, *, version=None):
    """Validate before caching, or here when an alternate client writes the file directly."""
    checked = False

    def check(path, size):
        nonlocal checked
        validate(path, size)
        checked = True

    with validate_download(check), scoped(_file_version, version):
        size = fetch(target)
    if not checked:
        validate(target, size)
    return size


def _index_prior(archive):
    """Yield strong validators from private ZIP extra fields; retain only reusable entries."""
    reusable = {}
    for info in archive.infolist():
        if info.compress_type not in (ZIP_STORED, ZIP_DEFLATED) or info.flag_bits & 1:
            continue
        extra = info.extra
        while len(extra) >= 4:
            tag, length = struct.unpack_from("<HH", extra)
            data, extra = extra[4:4+length], extra[4+length:]
            if tag != 0xDAE1 or len(data) != length or not data.startswith(b"DEX1") or length > 1060:
                continue
            etag = data[36:].decode("latin1")
            if _STRONG_ETAG.fullmatch(etag) and archive.getinfo(info.filename) is info:
                reusable[info.filename] = info
                yield data[4:36].hex(), info.filename, etag, info.file_size
                break
    # This read-only handle is private to the checkpoint. Keep the original ZipInfo
    # (including CRC and overlap bounds), but release unrelated JSONL entries.
    if hasattr(archive, "NameToInfo") and hasattr(archive, "filelist"):
        archive.NameToInfo = reusable
        archive.filelist = list(reusable.values())


def publish_partial(candidate, output):
    """Atomically publish without replacing an earlier result, even on a concurrent stop."""
    partial = output.with_name(f"{output.stem}.partial{output.suffix}")
    try:
        os.link(candidate, partial)
    except FileExistsError:
        partial = output.with_name(f"{output.stem}.{time.time_ns()}.partial{output.suffix}")
        os.link(candidate, partial)
    return partial


def check_space(directory, needed=0):
    free = shutil.disk_usage(directory).free
    if free < needed + _SYNC_BYTES:
        raise RuntimeError(f"Not enough space in {directory}: {free / 1e6:.1f} MB free, "
                           f"need at least {(needed + _SYNC_BYTES) / 1e6:.1f} MB for the next operation.")


class RetryGaps(Exception):
    """Discard only staging; the next pass replays successful requests."""


class RetryHistory(RetryGaps):
    """Re-read changed revision feeds independently of transient request errors."""


class RetryPages(RuntimeError):
    """Rebuild staging because some rows of an invalid collection may already be written."""


_collection = ContextVar("collection_reads", default=None)
_history = ContextVar("history_reads", default=None)


def history_reads(keys=None):
    return scoped(_history, set() if keys is None else keys)


def checked_pages(*errors):
    """Track only reads made by this iterator, excluding work done by its consumer."""
    def decorate(fn):
        streaming = isgeneratorfunction(fn)

        @wraps(fn)
        def iterate(owner, *args, **kwargs):
            stream = fn(owner, *args, **kwargs) if streaming else None
            checkpoint = getattr(getattr(owner, "client", owner), "checkpoint", None)
            if not isinstance(checkpoint, Checkpoint):
                if streaming:
                    yield from stream
                else:
                    yield fn(owner, *args, **kwargs)
                return
            reads = set()
            while True:
                token = _collection.set(reads)
                try:
                    row = next(stream) if streaming else fn(owner, *args, **kwargs)
                except StopIteration:
                    return
                except errors as exc:
                    if reads and not hasattr(exc, "status"):
                        checkpoint.forget_reads(reads)
                        if checkpoint.retry_pages:
                            raise RetryPages(str(exc)) from exc
                    raise
                finally:
                    _collection.reset(token)
                yield row
                if not streaming:
                    return

        @wraps(fn)
        def read(*args, **kwargs):
            return next(iterate(*args, **kwargs))
        return iterate if streaming else read
    return decorate


def retry_export(client, operation):
    checkpoint = client.checkpoint
    checkpoint.retry_pages = True
    checkpoint.stream_prior = True
    while True:
        try:
            return operation()
        except RetryPrior:
            if not checkpoint.stream_prior:
                raise
            checkpoint.stream_prior = False
            print("Previous file failed validation. Retrying with staged downloads.", file=sys.stderr)
        except RetryPages:
            if not checkpoint.retry_pages:
                raise
            checkpoint.retry_pages = False
            print("Invalid pagination. Reading affected pages again.", file=sys.stderr)
        except RetryGaps as exc:
            if type(exc) in checkpoint.retried:
                raise
            checkpoint.retried.add(type(exc))
            label = "missing revisions" if isinstance(exc, RetryHistory) else "temporary gaps"
            print(f"Retrying {label} using completed reads.", file=sys.stderr)
            checkpoint.retrying = True
        checkpoint.replay()
        client.progress.phase("retrying reads")


class _RestartDownload(Exception):
    """Retry once without a rejected range or cache validator."""


class Download:
    """A single identity-encoded response, or matching ranges of the same version."""

    def __init__(self, path, expected, progress, checkpoint, key, request=None):
        self.path, self.expected, self.progress = path, expected, progress
        self.checkpoint, self.key = checkpoint, key
        self.request = request
        self.allow_prior = True
        self.counted = 0
        self.reset()

    def reset(self):
        self.offset = 0
        self.total = self.expected
        self.etag = self.source = None
        self.sha = hashlib.sha256()
        self.ranged = False
        self.revalidate = False
        self.conditional = False
        self.member = None
        self.deferred = False
        self.prefix = None
        self.content_type = None

    def restore(self, row):
        size, total, etag, source, checksum, complete, revalidate, request = row
        revalidate = complete and (revalidate or request != self.request)
        self.counted = size
        if (revalidate or not complete) and not (source and etag and _STRONG_ETAG.fullmatch(etag)):
            return False
        if not complete and not 0 < size < total:
            return False
        if (self.path.is_symlink() or not self.path.is_file() or self.path.stat().st_size < size
                or (self.expected is not None and total != self.expected)):
            return False
        # A hard stop can leave extra bytes after the last committed prefix.
        with self.path.open("rb") as f:
            remaining = size
            while remaining:
                chunk = f.read(min(remaining, 256 * 1024))
                if not chunk:
                    self.reset()
                    return False
                self.sha.update(chunk)
                remaining -= len(chunk)
        if self.sha.hexdigest() != checksum or (complete and (size != total or self.path.stat().st_size != size)):
            self.reset()
            return False
        self.offset, self.total, self.etag, self.source = size, total, etag, source
        self.revalidate = bool(revalidate)
        return complete and not revalidate

    def discard_bytes(self):
        # A full replacement supersedes both cached and in-flight bytes for this key.
        if self.progress and self.counted:
            self.progress.adjust_files(-self.counted)
        self.counted = 0

    def save(self, complete=False):
        if self.checkpoint and (complete or (self.etag and self.total and 0 < self.offset < self.total)):
            self.checkpoint.save_file((self.key, self.offset, self.total, self.etag, self.source,
                                       self.sha.hexdigest(), int(complete), self.request))

    def headers(self, url):
        # Recompute per redirect: a validator only applies to the URL that issued it.
        source = _file_source(url)
        if self.allow_prior and not self.etag and self.checkpoint:
            row = self.checkpoint.previous_file(self.key, source)
            if row and (self.expected is None or self.expected == row[2]):
                self.allow_prior = False
                self.member, self.etag, self.total = row
                self.source, self.revalidate = source, True
        same_source = bool(self.etag and self.source == source)
        self.conditional = same_source and self.revalidate
        self.ranged = same_source and self.total is not None and 0 < self.offset < self.total
        if self.conditional:
            return {"If-None-Match": self.etag}
        if self.ranged:
            return {"Range": f"bytes={self.offset}-", "If-Range": self.etag}
        return {}

    def check_status(self, status):
        if (self.ranged and status in (412, 416)) or (self.conditional and status == 412):
            raise _RestartDownload

    def receive(self, response, url):
        get = response.getheader if hasattr(response, "getheader") else response.headers.get
        if response.status == 304:
            if not self.conditional:
                raise ValueError("Unexpected 304 without a conditional file request.")
            # If-None-Match permits weak comparisons. Require the exact strong tag.
            if get("ETag") != self.etag:
                raise _RestartDownload
            if self.member:
                if (self.checkpoint.stream_prior and _archive_only.get()
                        and self.checkpoint.prior.getinfo(self.member).compress_type == ZIP_STORED):
                    self.deferred = True
                else:
                    self._copy_previous()
            with self.checkpoint.lock:
                self.checkpoint.hits += 1
            return self.total
        length = get("Content-Length")
        if length is not None:
            if not re.fullmatch(r"[0-9]{1,20}", length):
                raise ValueError("Invalid Content-Length.")
            length = int(length)
        if (get("Content-Encoding") or "identity").lower() != "identity":
            raise ValueError("Unexpected compressed binary response.")
        etag = get("ETag")
        content_range = get("Content-Range")
        if response.status == 206 and self.ranged:
            if (content_range != f"bytes {self.offset}-{self.total - 1}/{self.total}"
                    or etag != self.etag or (length is not None and length != self.total - self.offset)):
                raise _RestartDownload
        elif response.status == 200 and content_range is None:
            self.reset()
            if self.total is None:
                self.total = length
            elif length is not None and length != self.total:
                raise ValueError("Content-Length does not match file metadata.")
            if etag and _STRONG_ETAG.fullmatch(etag):
                self.etag, self.source = etag, _file_source(url)
        else:
            raise ValueError("Unexpected partial file response.")
        start = saved = self.offset
        self.content_type = get("Content-Type")
        capture = not start and _prefix_check.get() is not None
        if not start:
            # A full replacement can use the space held by the obsolete cached body.
            self.path.unlink(missing_ok=True)
            self.discard_bytes()
        check_space(self.path.parent, (self.total or 0) - start)
        with self.path.open("r+b" if start else "wb") as target:
            target.seek(start)
            target.truncate()
            try:
                while chunk := response.read(_CHUNK):
                    check_stop()
                    if self.total is not None and self.offset + len(chunk) > self.total:
                        self.reset()
                        raise ValueError("File exceeds its expected size.")
                    target.write(chunk)
                    if capture:
                        self.prefix = chunk[:PREFIX_BYTES]
                        capture = False
                    self.sha.update(chunk)
                    self.offset += len(chunk)
                    if self.progress:
                        self.counted += len(chunk)
                        self.progress.advance(file_bytes=len(chunk))
                    if self.offset - saved >= _SYNC_BYTES:
                        target.flush()
                        self.save()
                        saved = self.offset
                        remaining = self.total - saved if self.total is not None else _SYNC_BYTES
                        check_space(self.path.parent, min(_SYNC_BYTES, remaining))
            except BaseException:
                target.flush()
                self.save()
                raise
        if self.total is not None and self.offset != self.total:
            self.save()
            raise IncompleteRead(b"", self.total - self.offset)
        self.total = self.offset
        if start and self.checkpoint:
            with self.checkpoint.lock:
                self.checkpoint.resumed_bytes += start
        return self.offset

    def _copy_previous(self):
        check_space(self.path.parent, self.total)
        self.path.unlink(missing_ok=True)
        try:
            with self.checkpoint.prior.open(self.member) as source, self.path.open("xb") as target:
                # Read through EOF for ZIP CRC verification.
                while chunk := source.read(256 * 1024):
                    check_stop()
                    target.write(chunk)
                    self.sha.update(chunk)
                    self.offset += len(chunk)
        except (BadZipFile, EOFError, zlib.error, KeyError):
            raise _RestartDownload from None
        if self.offset != self.total:
            raise _RestartDownload


def download_key(key):
    return _digest(["file", key])


def download_file(client, key, target, fetch, expected=None, *, replace=False, url=None):
    """Only publish a complete file. Repeated references may share one cached path."""
    if not replace and os.path.lexists(target):
        raise FileExistsError(target)
    checkpoint = client.checkpoint
    exact = key = download_key(key)
    request = None
    asset = _asset.get()
    if asset and url and _SIGNED_LINK.search(url.encode()):
        # A service may confirm the version independently of an expiring signature.
        # Without that evidence a changed URL still requires HTTP validation.
        if not checkpoint or not (checkpoint.path / key).is_file():
            request, key = key, download_key(("asset", asset))
            if (version := _file_version.get()) is not None:
                request = download_key(("asset-version", asset, version))
    with ExitStack() as stack:
        if checkpoint:
            stack.enter_context(checkpoint.file_lock(key))
            path = checkpoint.path / key
        else:
            tmp = stack.enter_context(tempfile.TemporaryDirectory(dir=target.parent))
            path = Path(tmp) / "download"
        transfer = Download(path, expected, client.progress, checkpoint, key, request)
        row = checkpoint.file_row(key) if checkpoint else None
        # Upgrade an older asset record only on an exact URL match. Persist
        # the new fingerprint after both SHA-256 and service validation pass.
        upgrade = row and request and request != exact and row[-1] == exact
        if upgrade:
            row = (*row[:-1], request)
        cached = row and transfer.restore(row)
        for attempt in range(2):
            if not cached:
                try:
                    fetch(transfer)
                except _RestartDownload:
                    transfer.reset()
                    fetch(transfer)
            try:
                if not transfer.deferred and path.stat().st_size != transfer.total:
                    raise ValueError("Downloaded file size mismatch.")
                if inspect := _prefix_check.get():
                    # Resume and 304 reuse may have no fresh first chunk.
                    head = transfer.prefix
                    if head is None or len(head) < min(transfer.total, PREFIX_BYTES):
                        try:
                            with (checkpoint.prior.open(transfer.member) if transfer.deferred else path.open("rb")) as source:
                                head = source.read(PREFIX_BYTES)
                        except (BadZipFile, EOFError, zlib.error, KeyError) as exc:
                            raise ValueError("Invalid cached asset") from exc
                    inspect(head, transfer.content_type)
                if check := _validation.get():
                    check(path, transfer.total)
            except ValueError:
                path.unlink(missing_ok=True)
                transfer.discard_bytes()
                if checkpoint:
                    checkpoint.forget_file(key)
                if attempt:
                    raise
                cached = False
                transfer.reset()
                continue
            if transfer.deferred:
                checkpoint.deferred[str(target)] = (transfer.member, key, transfer.source, transfer.etag)
                return transfer.total
            if cached:
                with checkpoint.lock:
                    checkpoint.hits += 1
                    checkpoint.reused_files += 1
                    checkpoint.reused_file_bytes += transfer.total
            if not cached or upgrade:
                transfer.save(complete=True)
            break
        if replace and not checkpoint:
            path.replace(target)
        else:
            os.link(path, target)
            if checkpoint and (transfer.etag or transfer.total >= _SYNC_BYTES):
                with checkpoint.lock:
                    checkpoint.db.execute("INSERT OR REPLACE INTO staged VALUES (?,?)",
                                          (str(path.stat().st_ino), key))
        return transfer.total


class Checkpoint:
    """Replay JSON from earlier attempts and verify downloads before reusing them."""
    def __init__(self, path, prior_path=None, *, progress=None):
        self.path = path
        self.progress = progress
        self.lock = Lock()
        self.thread = local()
        self.active_files = WeakValueDictionary()
        self.object_tags = Index()
        self.hits = self.resumed_bytes = 0
        self.reused_files = self.reused_file_bytes = 0
        self.saved = 0
        self.invalid = False
        self.prior = None
        self.stream_prior = False
        self.deferred = Index()
        self.prior_output = self.prior_path = prior_path
        self.selection = None
        self.identity = path.name.rpartition("-")[2]
        self.retrying = False
        self.retried = set()
        self.retry_pages = False
        self.incomplete = False
        self.db = sqlite3.connect(path / "reads.sqlite", timeout=0, check_same_thread=False)
        try:
            self.db.execute("PRAGMA locking_mode=EXCLUSIVE")
            self.db.execute("PRAGMA synchronous=NORMAL")
            self.db.execute("BEGIN EXCLUSIVE")
            self.db.execute("CREATE TABLE IF NOT EXISTS reads (key TEXT UNIQUE, body BLOB)")
            self.db.execute("CREATE TABLE IF NOT EXISTS files (key TEXT PRIMARY KEY, size INTEGER, total INTEGER, "
                            "etag TEXT, source TEXT, checksum TEXT, complete INTEGER, revalidate INTEGER DEFAULT 0)")
            columns = {row[1] for row in self.db.execute("PRAGMA table_info(files)")}
            if "revalidate" not in columns:
                self.db.execute("ALTER TABLE files ADD COLUMN revalidate INTEGER DEFAULT 0")
            if "request" not in columns:
                self.db.execute("ALTER TABLE files ADD COLUMN request TEXT")
            self.db.execute("CREATE TABLE IF NOT EXISTS attempt (started REAL)")
            # File offsets already survive a restart, including in older checkpoints.
            # Compressed JSON on disk cannot tell us how many API bytes arrived.
            self.db.execute("CREATE TABLE IF NOT EXISTS traffic (id INTEGER PRIMARY KEY, api_bytes INTEGER)")
            if progress:
                progress.file_bytes = self.db.execute("SELECT COALESCE(SUM(size), 0) FROM files").fetchone()[0]
                row = self.db.execute("SELECT api_bytes FROM traffic WHERE id=1").fetchone()
                progress.api_bytes = row[0] if row else 0
                self.saved_api_bytes = progress.api_bytes
            started = self.db.execute("SELECT started FROM attempt").fetchone()
            now = time.time()
            if not started or not 0 <= now - started[0] < _CACHE_TTL:
                if started:
                    print("Refreshing expired API data. Completed files will be checked with the server.", file=sys.stderr)
                # Persist this per file: another interruption must not make unchecked files fresh.
                self.db.execute("UPDATE files SET revalidate=1 WHERE complete=1")
                self.db.execute("DELETE FROM reads")
                self.db.execute("DELETE FROM attempt")
                self.db.execute("INSERT INTO attempt VALUES (?)", (now,))
            # The exclusive lock proves no other run is using this staging area.
            self.work = path / "work"
            if self.work.is_symlink():
                raise ValueError("Invalid checkpoint staging directory.")
            if self.work.exists():
                shutil.rmtree(self.work)
            self.work.mkdir(mode=0o700)
            self.packed = path / "packing.zip"
            self.db.execute("CREATE TABLE IF NOT EXISTS packed (key TEXT PRIMARY KEY, offset INTEGER)")
            self.db.execute("CREATE TEMP TABLE volatile (key TEXT PRIMARY KEY, body BLOB)")
            self.db.execute("CREATE TEMP TABLE staged (inode TEXT PRIMARY KEY, key TEXT)")
            self._recover_packed()
            # A crash can leave bodies without any committed, verifiable prefix.
            for item in self.path.iterdir():
                if re.fullmatch("[0-9a-f]{64}", item.name) and not self.file_row(item.name):
                    item.unlink()
            self.previous = self.db.execute("SELECT IFNULL(MAX(rowid),0) FROM reads").fetchone()[0]
            self.db.commit()
        except BaseException:
            self.db.close()
            raise

    @contextmanager
    def live(self):
        self.thread.verifying = True
        try:
            yield
        finally:
            self.thread.verifying = False

    def _record(self, key, body):
        with self.lock:
            if self.invalid:
                return
            self.db.execute("INSERT OR REPLACE INTO reads(key,body) VALUES (?,?)", (key, body))
            self.saved += 1
            if self.saved % 32 == 0:
                self.commit()

    def commit(self):
        # Piggyback on checkpoint commits, never write SQLite per network chunk.
        if self.progress:
            current = self.progress.api_bytes
            if current != self.saved_api_bytes:
                self.db.execute("INSERT OR REPLACE INTO traffic VALUES (1, ?)", (current,))
                self.saved_api_bytes = current
        self.db.commit()

    def _lookup(self, key):
        if not self.previous:
            return None
        with self.lock:
            return self.db.execute("SELECT body FROM reads WHERE key=? AND rowid<=?",
                                   (key, self.previous)).fetchone()

    def has_json(self, key):
        """Check for a replayable request without loading a potentially large response."""
        if not self.previous or getattr(self.thread, "verifying", False):
            return False
        with self.lock:
            return self.db.execute("SELECT 1 FROM reads WHERE key=? AND rowid<=?",
                                   (_digest(["json", key]), self.previous)).fetchone() is not None

    def discard_json(self):
        """An inconsistent search invalidates the discovery pages and dependent details."""
        with self.lock:
            self.invalid = True
            self.db.execute("DELETE FROM reads")
            self.db.execute("DELETE FROM volatile")
            self.db.execute("UPDATE files SET revalidate=1 WHERE complete=1")
            self.commit()

    def forget_reads(self, reads):
        with self.lock:
            for table in ("reads", "volatile"):
                self.db.executemany(f"DELETE FROM {table} WHERE key=?", ((key,) for key in reads))
            self.commit()

    def replay(self):
        """Rebuild staging from good reads; invalid pages have already been evicted."""
        self.commit()
        self._recover_packed()
        self.reused_files = self.reused_file_bytes = 0
        self.deferred = Index()
        self.object_tags = Index()
        self.previous = self.db.execute("SELECT IFNULL(MAX(rowid),0) FROM reads").fetchone()[0]

    def json(self, key, read, *, temporary=False):
        """read returns (parsed value, original JSON bytes) to avoid re-serializing design trees."""
        if getattr(self.thread, "verifying", False):
            return read()[0]
        key = _digest(["json", key])
        if (reads := _collection.get()) is not None:
            reads.add(key)
        if (history := _history.get()) is not None:
            history.add(key)
        row = None if temporary else self._lookup(key)
        if not row and self.retrying:
            with self.lock:
                row = self.db.execute("SELECT body FROM volatile WHERE key=?", (key,)).fetchone()
        if row:
            try:
                result = unpack_json(row[0])
            except (ValueError, zlib.error):
                pass
            else:
                with self.lock:
                    self.hits += 1
                return result
        result, raw = read()
        # Short-lived download links can expire well before the checkpoint does.
        if isinstance(raw, PackedJSON):
            signed, data = raw.signed, raw.body
        else:
            signed = b"?" in raw and _SIGNED_LINK.search(raw)
            data = zlib.compress(raw, 1)
        if not temporary and not signed:
            self._record(key, data)
        elif not self.retrying:
            # Generated links must never be reused after a process restart.
            with self.lock:
                self.db.execute("INSERT OR REPLACE INTO volatile VALUES (?,?)", (key, data))
        return result

    def file_lock(self, key):
        # Holders and waiters keep the lock alive; finished downloads leave no entry.
        with self.lock:
            return self.active_files.setdefault(key, Lock())

    def file_row(self, key):
        with self.lock:
            return self.db.execute("SELECT size,total,etag,source,checksum,complete,revalidate,request FROM files WHERE key=?",
                                   (key,)).fetchone()

    def save_file(self, record):
        with self.lock:
            self.db.execute("INSERT OR REPLACE INTO files "
                            "(key,size,total,etag,source,checksum,complete,request) VALUES (?,?,?,?,?,?,?,?)", record)
            self.commit()

    def forget_file(self, key):
        with self.lock:
            self.db.execute("DELETE FROM files WHERE key=?", (key,))
            self.db.execute("DELETE FROM staged WHERE key=?", (key,))
            self.commit()

    def _open_prior(self):
        """Called under the checkpoint lock, at most once and only for binary requests."""
        output, self.prior_path = self.prior_path, None
        if not output.is_file() or output.is_symlink():
            return
        try:
            self.prior = ZipFile(output)
            self.db.execute("CREATE TEMP TABLE prior (identity TEXT PRIMARY KEY, member TEXT, etag TEXT, size INTEGER)")
            self.db.executemany("INSERT OR REPLACE INTO prior VALUES (?,?,?,?)", _index_prior(self.prior))
            if not self.db.execute("SELECT 1 FROM prior LIMIT 1").fetchone():
                self.close_archive()
        except (BadZipFile, EOFError, UnicodeError, NotImplementedError, FileNotFoundError):
            self.close_archive()

    def close_archive(self):
        self.prior_path = None
        if self.prior is not None:
            self.prior.close()
            self.prior = None
            self.db.execute("DROP TABLE IF EXISTS temp.prior")

    def previous_file(self, key, source):
        with self.lock:
            if self.prior_path is not None:
                self._open_prior()
            if self.prior is None:
                return None
            return self.db.execute("SELECT member,etag,size FROM prior WHERE identity=?",
                                   (_digest([self.identity, key, source]),)).fetchone()

    def accept_object(self, member, request, tag, body):
        if not tag or len(tag) > 1024 or not _STRONG_ETAG.fullmatch(tag):
            return
        signed = body.signed if isinstance(body, PackedJSON) else _SIGNED_LINK.search(body)
        if signed:
            return
        identity = _digest([self.identity, request, member])
        self.object_tags[member] = [identity, tag]

    def tag_objects(self, archive):
        # Only the central directory needs the validator; the JSONL stays portable.
        for member, (key, tag) in self.object_tags.items():
            info = archive.NameToInfo.get(member)
            if info and info.file_size:
                data = b"DEX1" + bytes.fromhex(key) + tag.encode("ascii")
                info.extra += struct.pack("<HH", 0xDAE1, len(data)) + data

    def _staged(self, local):
        # A previously packed file may have freed this inode for an unrelated download.
        row = self.db.execute("SELECT key,source,etag FROM staged JOIN files USING(key) WHERE inode=?",
                              (str(local.stat().st_ino),)).fetchone()
        if row:
            cached = self.path / row[0]
            if cached.exists() and cached.samefile(local):
                return row

    def validator(self, local):
        with self.lock:
            row = self._staged(local)
        return self.extra(*row) if row else b""

    def extra(self, key, source, tag):
        if not source or not tag or len(tag) > 1024 or not _STRONG_ETAG.fullmatch(tag):
            return b""
        data = b"DEX1" + bytes.fromhex(_digest([self.identity, key, source])) + tag.encode("ascii")
        return struct.pack("<HH", 0xDAE1, len(data)) + data

    def packed_file(self, archive, local, offset):
        """For large uncompressed ZIP members, keep a link to the ZIP, not a second file."""
        if local.stat().st_size < _SYNC_BYTES:
            return
        with self.lock:
            row = self._staged(local)
            if not row:
                return
            key = row[0]
            archive.fp.flush()
            if not self.packed.exists():
                os.link(archive.filename, self.packed)
            self.db.execute("INSERT OR REPLACE INTO packed VALUES (?,?)", (key, offset))
            self.db.commit()
            (self.path / key).unlink()

    def _recover_packed(self):
        # A previous attempt can stop before the ZIP central directory is written.
        # Extract raw STORED members backwards, reclaiming scratch space as we go.
        if self.packed.is_symlink():
            raise ValueError("Invalid checkpoint ZIP path.")
        if not self.packed.is_file():
            self.db.execute("DELETE FROM packed")
            return
        (self.path / "recover.tmp").unlink(missing_ok=True)
        rows = self.db.execute("SELECT packed.key,offset,size,checksum FROM packed JOIN files USING(key) "
                               "ORDER BY offset DESC").fetchall()
        with self.packed.open("r+b") as spool:
            for key, offset, size, checksum in rows:
                if not re.fullmatch("[0-9a-f]{64}", key) or offset < 0 or size < 0:
                    continue
                cached = self.path / key
                if cached.is_symlink():
                    raise ValueError("Invalid checkpoint member path.")
                if not cached.exists() and offset + size <= os.fstat(spool.fileno()).st_size:
                    check_space(self.path, size)
                    remaining = size
                    spool.seek(offset)
                    scratch = self.path / "recover.tmp"
                    sha = hashlib.sha256()
                    with scratch.open("xb") as out:
                        while remaining:
                            block = spool.read(min(remaining, 256 * 1024))
                            if not block:
                                break
                            out.write(block)
                            sha.update(block)
                            remaining -= len(block)
                    if remaining or sha.hexdigest() != checksum:
                        scratch.unlink()
                    else:
                        scratch.replace(cached)
                self.db.execute("DELETE FROM packed WHERE key=?", (key,))
                self.db.commit()
                # Never modify a ZIP published as e.g. Jira's .partial.zip.
                if os.fstat(spool.fileno()).st_nlink == 1 and offset <= os.fstat(spool.fileno()).st_size:
                    spool.truncate(offset)
        self.packed.unlink()

    def has_data(self):
        return bool(self.db.execute("SELECT 1 FROM reads UNION ALL SELECT 1 FROM files LIMIT 1").fetchone())

    def check_publication(self, candidate, output, report):
        """A failed first CLI run must not claim the destination or discard resumable reads."""
        if report["checks"]["core_data"] != "incomplete":
            return
        self.incomplete = True
        partial = publish_partial(candidate, output)
        gaps = report["gaps"]
        count = sum(1 for gap in gaps if gap.get("critical"))
        raise RuntimeError(f"Incomplete core data ({count} critical). First: {gaps.blocker}. "
                           f"Partial archive: {partial}. See report.txt for gaps.")

    def summary(self):
        return (f"Reused {self.hits} completed reads; continued downloads from "
                f"{self.resumed_bytes} previously saved bytes.")


@contextmanager
def export_run(client, service, output, scope, *, selection=None, quick=False):
    with output_lock(output):
        if selection is not None:
            check_selection(output, service, "quick" if quick else "full", selection)
        with interruptible(), _run_state(client, service, output, scope):
            client.checkpoint.selection = selection
            yield


@contextmanager
def _run_state(client, service, output, scope):
    """Use one private directory per destination, account, source and export selection."""
    output.parent.mkdir(parents=True, exist_ok=True)
    identity = _digest([1, service, scope])
    path = output.with_name(f".{output.name}.resume-{identity[:24]}")
    check_space(output.parent)
    path.mkdir(mode=0o700, exist_ok=True)
    if path.is_symlink() or (os.name == "posix" and path.stat().st_mode & 0o077):
        raise ValueError(f"Expected a private checkpoint directory: {path}")
    try:
        progress = Progress(service)
        checkpoint = Checkpoint(path, prior_path=output, progress=progress)
        client.checkpoint = checkpoint
        client.progress = progress
        if checkpoint.has_data():
            print(f"Resuming {service} from {path}. Downloaded: {downloaded(progress.total_bytes)}", file=sys.stderr)
        complete = False
        try:
            yield
            complete = True
        finally:
            client.progress.finish(checkpoint.hits, checkpoint.resumed_bytes)
            client.progress = client.checkpoint = None
            try:
                keep = not complete and (checkpoint.incomplete or checkpoint.has_data())
                if keep:
                    checkpoint.commit()
            finally:
                checkpoint.close_archive()
                checkpoint.db.close()
            if not keep:
                shutil.rmtree(path)
            else:
                print(f"Run the same command to resume. Checkpoint: {path}", file=sys.stderr)
    except sqlite3.Error as exc:
        raise RuntimeError(f"Export checkpoint error: {exc} ({path})") from None


def downloaded(size):
    return f"{size / 1e9:.2f} GB" if size >= 1e9 else f"{size / 1e6:.0f} MB"


class ItemProgress:
    """Render a rate for one kind of completed work, independently of API traffic."""
    def __init__(self, unit, context=None):
        self.unit = unit
        self.context = context
        self.samples = deque()

    def rate(self, progress, now):
        # Sample only when rendering. Keep the last reading at or before the
        # five-minute boundary as the baseline, or use the start of this phase.
        if not self.samples:
            self.samples.append((progress.since, 0))
        if now > self.samples[-1][0]:
            self.samples.append((now, progress.done))
        while len(self.samples) > 1 and self.samples[1][0] <= now - 300:
            self.samples.popleft()
        start, previous = self.samples[0]
        if now > start:
            return (progress.done - previous) * 60 / (now - start)
        return 0

    def __call__(self, progress, now):
        return self.format(progress, now, progress.total)

    def format(self, progress, now, total, status=None):
        done = progress.done
        unit = self.unit
        extra = self.context(progress) if callable(self.context) else self.context
        lines = [extra] if extra else []
        if total is not None and done > total:
            total = None  # The source may have changed since discovery.
        lines.append(f"{unit.capitalize()}: {done}/{total if total is not None else '?'}")
        if total:
            lines[-1] += f" ({done / total:.2%})"
        size = f"Downloaded: {downloaded(progress.total_bytes)}"
        if status or done == total:
            lines.append(size)
            if status:
                lines.append(status)
            return "\n".join(lines)
        rate = self.rate(progress, now)
        speed = eta = "--"
        if rate:
            speed = f"{rate:.0f}" if rate >= 1 else f"{rate:.2f}"
            if total and done < total:
                minutes = round((total - done) / rate)
                eta = f"{minutes // 60}h {minutes % 60:02}m" if minutes else "<1m"
        elif now - progress.since >= 300:
            speed = "0"
        return "\n".join([*lines, f"Speed: {speed} {unit}/min", size, f"ETA {unit}: {eta}"])


class Progress:
    """Rate-limit stderr output. ETA refers only to the named, measurable phase."""
    def __init__(self, service):
        self.service = service
        self.lock = Lock()
        self.last = time.monotonic()
        self.tty = sys.stderr.isatty()
        self.lines = 1
        self.bytes = 0  # Network traffic in this process only.
        self.api_bytes = self.file_bytes = 0
        self.phase("reading")

    @property
    def total_bytes(self):
        return self.api_bytes + self.file_bytes

    def adjust_files(self, delta):
        with self.lock:
            self.file_bytes += delta

    def phase(self, label, total=None, *, render=None):
        with self.lock:
            self.counts = Counter()
            self.objects = 0
            self.label = label
            self.render = render
            self.total = total
            self.done = 0
            self.since = time.monotonic()

    def items(self, unit, total=None, *, context=None):
        self.phase(unit, total, render=ItemProgress(unit, context))

    def advance(self, objects=0, received=0, steps=0, discovered=0, *, file_bytes=0, count=None, total=None, force=False):
        with self.lock:
            self.objects += objects
            self.bytes += received + file_bytes
            self.api_bytes += received
            self.file_bytes += file_bytes
            self.done += steps
            if count:
                self.counts[count] += 1
            if total is not None:
                self.total = total
            if discovered:
                self.total = (self.total or 0) + discovered
            now = time.monotonic()
            if force or now - self.last >= (1 if self.tty else 30):
                self._show(now)
                self.last = now

    def _show(self, now, final=None):
        if self.render is not None and final is None:
            self._write(self.render(self, now))
            return
        if final is not None:
            hits, continued = final
            text = f"{self.service} | Downloaded: {downloaded(self.total_bytes)} | {hits} reads reused"
            if continued:
                text += f", {continued / 1e6:.2f} MB resumed"
            self._write(text, final=True)
            return
        elapsed = max(now - self.since, 0.001)
        text = f"{self.service}: {self.label}"
        if self.total is not None:
            text += f" {self.done}/{self.total}"
        if self.total and 0 < self.done <= self.total:
            remaining = (self.total - self.done) * elapsed / self.done
            minutes, seconds = divmod(round(remaining), 60)
            text += f" ETA {minutes // 60}:{minutes % 60:02}:{seconds:02}"
        if self.objects:
            text += f" | Rows: {self.objects} ({self.objects / elapsed:.1f}/s)"
        self._write(f"{text} | Downloaded: {self.total_bytes / 1e9:.3f} GB")

    def _write(self, text, final=False):
        if self.tty:
            clear = f"\r\033[{self.lines - 1}A\033[J" if self.lines > 1 else "\r\033[K"
            self.lines = text.count("\n") + 1
            print(clear + text, end="\n" if final else "", file=sys.stderr, flush=True)
        else:
            print(text.replace("\n", " | "), file=sys.stderr, flush=True)

    def finish(self, reused, continued=0):
        with self.lock:
            self._show(time.monotonic(), (reused, continued))
