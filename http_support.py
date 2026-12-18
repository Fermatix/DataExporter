"""HTTP helpers for read-only exporters. One pool per authenticated API origin."""
from contextlib import contextmanager
import gzip
from http.client import IncompleteRead
from queue import Empty, Full, LifoQueue
import zlib


def json_body(response):
    encoding = response.getheader("Content-Encoding") if hasattr(response, "getheader") else None
    if not encoding or encoding.lower() == "identity":
        return response.read()
    if encoding.lower() != "gzip":
        raise ValueError("Unexpected JSON content encoding")
    try:
        with gzip.GzipFile(fileobj=response) as stream:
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
    """Network concurrency is bounded by the client's existing semaphore."""
    def __init__(self, factory, capacity=8):
        self.factory = factory
        self.idle = LifoQueue(capacity)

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
            yield response
            # Never reuse redirects, error responses or partially consumed streams.
            if (response.status == 200 and getattr(response, "will_close", True) is False
                    and response.isclosed()):
                try:
                    self.idle.put_nowait(conn)
                except Full:
                    pass
                else:
                    conn = None
        finally:
            if conn is not None:
                conn.close()
                if response is not None and hasattr(response, "close"):
                    response.close()

    def close(self):
        while True:
            try:
                conn = self.idle.get_nowait()
            except Empty:
                return
            conn.close()
