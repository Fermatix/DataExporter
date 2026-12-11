"""Read-only Mattermost API v4 client, using only the Python standard library."""
from __future__ import annotations

import json
import re
import ssl
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from email.utils import parsedate_to_datetime
from http.client import HTTPException, HTTPResponse, HTTPSConnection, IncompleteRead
from itertools import chain, count
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import BinaryIO, TypeVar
from urllib.parse import unquote, urlsplit


class ExportError(Exception):
    """The export could not be completed."""


class _StatusError(ExportError):
    def __init__(self, status: int):
        super().__init__(f"Mattermost returned HTTP {status}.")
        self.status = status


_T = TypeVar("_T")
_ATTEMPTS = 3
_TIMEOUT = 30
_CHUNK = 64 * 1024
_RETRYABLE = {408, 429, 500, 502, 503, 504, 507}


def _retry_delay(header: str | None, attempt: int) -> float:
    delay = 0.5 * 2**attempt
    if header:
        try:
            if re.fullmatch(r"[0-9]+", header):
                requested = float(header)
            else:
                requested = parsedate_to_datetime(header).timestamp() - time.time()
            delay = max(delay, requested)
        except (ValueError, TypeError, OverflowError):
            pass
    if delay > 60:
        raise ExportError("Server requested a long retry delay; try the export later.")
    return delay


def _id(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        raise ExportError("Missing or invalid Mattermost ID.")
    return value


def _records(data: object, seen: set[str]) -> Iterator[dict]:
    if not isinstance(data, list):
        raise ExportError("Expected a list of Mattermost records.")
    for record in data:
        if not isinstance(record, dict):
            raise ExportError("Invalid Mattermost record.")
        key = _id(record.get("id"))
        if key not in seen:
            seen.add(key)
            yield record


def _copy_file(resp: HTTPResponse, target: BinaryIO, size: int) -> None:
    length = resp.getheader("Content-Length")
    if length is not None and (not re.fullmatch(r"[0-9]+", length)
                               or (length.lstrip("0") or "0") != str(size)):
        raise ExportError("File Content-Length does not match Mattermost metadata.")
    if resp.getheader("Content-Encoding", "identity").lower() != "identity":
        raise ExportError("Unexpected content encoding for file download.")
    # A retry starts at zero. No attempt ever writes beyond the expected size.
    try:
        target.seek(0)
    except OSError:
        raise ExportError("Could not seek in temporary file.") from None
    received = 0
    while chunk := resp.read(_CHUNK):
        received += len(chunk)
        if received > size:
            raise ExportError("Downloaded file exceeds the expected size.")
        try:
            target.write(chunk)
        except OSError:
            raise ExportError("Could not write downloaded file.") from None
    if received != size:
        # HTTPResponse.read(n) can return early EOF without raising.
        raise IncompleteRead(b"", size - received)


class Client:
    def __init__(self, url: str, token: str):
        if not isinstance(token, str) or not re.fullmatch(r"[!-~]+", token):
            raise ExportError("Expected a nonempty bearer token without whitespace.")
        try:
            if not isinstance(url, str) or re.search(r"[\\?#\x00-\x20\x7f]", url):
                raise ValueError
            parts = urlsplit(url)
            if (parts.scheme != "https" or not parts.hostname or parts.username is not None
                    or not parts.path.isascii() or "//" in parts.path or parts.port == 0):
                raise ValueError
            if (any(unquote(s) in {".", ".."} or "/" in unquote(s) or "\\" in unquote(s)
                    for s in parts.path.split("/"))
                    or not re.fullmatch(r"(?:\[[^\]]+\]|[^\[\]:@]+)(?::[0-9]+)?", parts.netloc)):
                raise ValueError
            self._host, self._port = parts.hostname.encode("idna").decode("ascii"), parts.port
        except ValueError:
            raise ExportError("Expected an HTTPS Mattermost site URL without credentials, query or fragment.") from None
        prefix = parts.path.rstrip("/")
        self._api = prefix if prefix.endswith("/api/v4") else prefix + "/api/v4"
        self._token = token

    def _get(self, path: str, consume: Callable[[HTTPResponse], _T]) -> _T:
        # Only send origin-form paths over TLS to the configured host. http.client
        # neither follows redirects nor consults proxy or netrc settings.
        headers = {"Authorization": "Bearer " + self._token, "Accept-Encoding": "identity"}
        for attempt in range(_ATTEMPTS):
            retry_after = None
            try:
                with closing(HTTPSConnection(self._host, self._port, timeout=_TIMEOUT)) as conn:
                    conn.request("GET", self._api + path, headers=headers)
                    with conn.getresponse() as resp:
                        if resp.status == 200:
                            return consume(resp)
                        if resp.status not in _RETRYABLE or attempt == _ATTEMPTS - 1:
                            raise _StatusError(resp.status)
                        retry_after = resp.getheader("Retry-After")
            except ssl.SSLError:
                raise ExportError("Mattermost TLS connection failed.") from None
            except IncompleteRead:
                if attempt == _ATTEMPTS - 1:
                    raise ExportError("Mattermost response was truncated after retries.") from None
            except (OSError, HTTPException):
                if attempt == _ATTEMPTS - 1:
                    raise ExportError("Mattermost connection failed after retries.") from None
            time.sleep(_retry_delay(retry_after, attempt))
        raise AssertionError("unreachable")

    def _json(self, path: str):
        def read(resp: HTTPResponse):
            try:
                return json.loads(resp.read())
            except (ValueError, RecursionError):
                raise ExportError("Invalid JSON in Mattermost response.") from None
        return self._get(path, read)

    def channels(self) -> Iterator[dict]:
        """Yield active joined channels, including teamless DMs and group DMs."""
        seen: set[str] = set()
        try:
            channels = self._json("/users/me/channels")
        except _StatusError as err:
            if err.status != 404:
                raise
        else:
            yield from _records(channels, seen)
            return
        # Pre-6.1 servers only expose the per-team membership endpoint. DMs
        # returned for multiple teams are the same channel.
        for team in _records(self._json("/users/me/teams"), set()):
            yield from _records(self._json(f"/users/me/teams/{team['id']}/channels"), seen)

    def posts(self, channel_id: str) -> Iterator[dict]:
        """Yield each API post once. Concurrent changes can shift page offsets."""
        path = f"/channels/{_id(channel_id)}/posts"
        ordered: set[str] = set()
        emitted: set[str] = set()
        # A 'before' cursor can skip posts sharing its creation millisecond.
        for page in count():
            data = self._json(f"{path}?page={page}&per_page=200&collapsedThreads=false&skipFetchThreads=true")
            if not isinstance(data, dict):
                raise ExportError("Expected a Mattermost post list.")
            order, posts = data.get("order"), data.get("posts")
            if not isinstance(order, list) or not isinstance(posts, dict):
                raise ExportError("Invalid Mattermost post list.")
            for key, post in posts.items():
                if (not isinstance(post, dict) or post.get("id") != _id(key)
                        or post.get("channel_id", channel_id) != channel_id):
                    raise ExportError("Invalid post in Mattermost response.")
            if any(_id(key) not in posts for key in order):
                raise ExportError("Mattermost post list references a missing post.")
            if order and ordered.issuperset(order):
                raise ExportError("Mattermost post pagination made no progress.")
            ordered.update(order)
            # Uncollapsed lists can also contain thread context outside 'order'.
            for key in chain(order, posts):
                if key not in emitted:
                    emitted.add(key)
                    yield posts[key]
            if not order:
                if data.get("has_next") or data.get("prev_post_id"):
                    raise ExportError("Mattermost returned an empty page with more history.")
                return

    def download(self, file_id: str, dest: Path) -> dict:
        """Publish the size-checked file at dest and return its original API metadata."""
        path = f"/files/{_id(file_id)}"
        info = self._json(path + "/info")
        if (not isinstance(info, dict) or info.get("id") != file_id
                or type(info.get("size")) is not int or info["size"] < 0):
            raise ExportError("Invalid Mattermost file metadata.")
        size = info["size"]
        tmp: Path | None = None

        try:
            with NamedTemporaryFile(dir=dest.parent, delete=False) as handle:
                tmp = Path(handle.name)
                self._get(path, lambda resp: _copy_file(resp, handle, size))
            tmp.replace(dest)
            tmp = None
        except OSError:
            raise ExportError("Could not save downloaded file.") from None
        finally:
            if tmp is not None:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    raise ExportError("Could not remove temporary file.") from None
        return info
