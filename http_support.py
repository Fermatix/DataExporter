"""HTTP helpers for read-only exporters. One pool per authenticated API origin."""
from contextlib import contextmanager
import gzip
from http.client import IncompleteRead
import math
import os
from queue import Empty, Full, LifoQueue
from threading import Condition, local
import time
import zlib

from export_stop import active_connection, check_stop, pause


def request_settings(timeout=60, retries=2):
    try:
        timeout = float(os.environ.get("EXPORT_TIMEOUT", timeout))
        retries = int(os.environ.get("EXPORT_RETRIES", retries))
        if not math.isfinite(timeout) or not 0 < timeout <= 86400 or not 0 <= retries <= 20:
            raise ValueError
    except ValueError:
        raise ValueError("Expected 0 < EXPORT_TIMEOUT <= 86400 seconds and EXPORT_RETRIES from 0 to 20.") from None
    return timeout, retries


class AdaptiveLimit:
    """One budget per client. Back off once per wave of concurrent 429s."""
    def __init__(self, maximum):
        self.maximum = self.limit = maximum
        self.active = self.paused = self.generation = self.successes = 0
        self.condition = Condition()
        self.request = local()

    def __enter__(self):
        with self.condition:
            while self.paused or self.active >= self.limit:
                check_stop()
                self.condition.wait(0.25)
            check_stop()
            self.active += 1
            self.request.generation = self.generation
            self.request.retrying = False

    def retry(self, status):
        self.request.retrying = True
        if status == 429:
            self.limited()

    def limited(self):
        with self.condition:
            if self.request.generation == self.generation:
                self.generation += 1
                self.limit = max(1, self.limit // 2)
                self.successes = 0

    def __exit__(self, kind, error, tb):
        with self.condition:
            self.active -= 1
            if getattr(error, "code", None) == 429:  # Jira raises HTTPError.
                self.limited()
            elif (error is None and not self.request.retrying and
                  self.request.generation == self.generation and self.limit < self.maximum):
                self.successes += 1
                if self.successes >= max(8, 2 * self.limit):
                    self.limit += 1
                    self.successes = 0
            self.condition.notify_all()

    def cooldown(self, delay):
        """Other workers also respect Retry-After; in-flight requests can drain."""
        with self.condition:
            self.paused += 1
        try:
            pause(delay)
        finally:
            with self.condition:
                self.paused -= 1
                self.condition.notify_all()


class _MeteredBody:
    def __init__(self, response, progress):
        self.response = response
        self.progress = progress

    def read(self, size=-1):
        data = self.response.read(size)
        self.progress.advance(received=len(data))
        return data


def json_body(response, progress=None):
    encoding = response.getheader("Content-Encoding") if hasattr(response, "getheader") else None
    if not encoding or encoding.lower() == "identity":
        data = response.read()
        if progress:
            progress.advance(received=len(data))
        return data
    if encoding.lower() != "gzip":
        raise ValueError("Unexpected JSON content encoding")
    try:
        source = _MeteredBody(response, progress) if progress else response
        with gzip.GzipFile(fileobj=source) as stream:
            data = stream.read()
    except (gzip.BadGzipFile, EOFError, zlib.error) as error:
        raise IncompleteRead(b"") from error
    # GzipFile uses sized reads, which may return EOF without validating Content-Length.
    if getattr(response, "length", None):
        raise IncompleteRead(b"", response.length)
    return data


def error_preview(response, limit):
    """Preserve diagnostic hints even when the server compresses HTTP errors."""
    if (response.getheader("Content-Encoding") or "").lower() == "gzip":
        try:
            with gzip.GzipFile(fileobj=response) as stream:
                return stream.read(limit)
        except (gzip.BadGzipFile, EOFError, zlib.error, IncompleteRead):
            return b""
    return response.read(limit)


class ConnectionPool:
    """Network concurrency is bounded by the client's request budget."""
    def __init__(self, factory, capacity=8):
        self.factory = factory
        self.idle = LifoQueue(capacity)
        self.closed = False

    @contextmanager
    def request(self, path, headers, *, method="GET", body=None):
        try:
            conn = self.idle.get_nowait()
        except Empty:
            conn = None
        # A server can close an idle connection without signalling Connection: close.
        # Retry once on a fresh socket before returning to the normal retry policy.
        reused = conn is not None
        if not reused:
            conn = self.factory()
        response = None
        try:
            for attempt in range(2):
                try:
                    with active_connection(conn):
                        if body is None:
                            conn.request(method, path, headers=headers)
                        else:
                            conn.request(method, path, body=body, headers=headers)
                        response = conn.getresponse()
                    break
                except (ConnectionError, TimeoutError):
                    if not reused or attempt:
                        raise
                    conn.close()
                    conn = self.factory()
            with active_connection(conn, response):
                yield response
            # Finish a bodyless conditional GET so the next file can use the same TLS connection.
            if response.status == 304 and getattr(response, "will_close", True) is False:
                response.read(1)
            # Never reuse redirects, error responses or partially consumed streams.
            if (response.status in (200, 304) and getattr(response, "will_close", True) is False
                    and response.isclosed()):
                try:
                    self.idle.put_nowait(conn)
                except Full:
                    pass
                else:
                    conn = None
                    if self.closed:  # Evicted CDN pool with requests still in flight.
                        self.close()
        finally:
            if conn is not None:
                conn.close()
                if response is not None and hasattr(response, "close"):
                    response.close()

    def close(self):
        self.closed = True
        while True:
            try:
                conn = self.idle.get_nowait()
            except Empty:
                return
            conn.close()
