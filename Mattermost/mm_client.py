"""Read-only Mattermost API v4 client, using only the Python standard library."""
from __future__ import annotations

import json
import re
import ssl
import sys
import time
from collections.abc import Callable, Iterator
from email.utils import parsedate_to_datetime
from http.client import HTTPException, HTTPResponse, HTTPSConnection, IncompleteRead
from itertools import count
from pathlib import Path
from typing import BinaryIO, TypeVar
from urllib.parse import unquote, urlsplit, urlunsplit


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from http_support import AdaptiveLimit, ConnectionPool, error_preview, json_response, request_settings
from export_support import DEFAULT_WORKERS
from export_stop import pause
from export_run import checked_pages, download_file
from export_index import IdSet, Index


class ExportError(Exception):
    """The export could not be completed."""


_HINTS = {
    401: "Check the token.",
    403: "No permission for this resource, or the token lacks the required role.",
    404: "Check the site URL and its context path; the resource may also be hidden from this account.",
}


class _StatusError(ExportError):
    def __init__(self, status: int, url: str | None = None, detail: str = ""):
        where = f" on GET {url}" if url else ""
        hint = _HINTS.get(status, "Server error; retry later." if status >= 500 else "")
        super().__init__(f"Mattermost returned HTTP {status}{where}.{' ' + hint if hint else ''}{' ' + detail if detail else ''}")
        self.status = status


# Documented error ids mapped to fixed phrases; server bodies are never echoed.
_KNOWN_ERRORS = {
    "api.context.session_expired.app_error": "The token is invalid or expired.",
    "api.context.invalid_token.error": "The token is invalid or expired.",
    "app.user_access_token.disabled": "Personal access tokens are disabled on this server.",
    "app.user_access_token.invalid_or_missing": "The personal access token was revoked or is invalid.",
    "api.context.mfa_required.app_error": "Multi-factor authentication is required for this account.",
    "api.context.permissions.app_error": "The account lacks permission for this resource.",
}


def _known_reason(body: bytes) -> str:
    try:
        error = json.loads(body[:2048])
    except (ValueError, RecursionError):
        return ""
    return _KNOWN_ERRORS.get(error.get("id"), "") if isinstance(error, dict) else ""


def _redirect_message(url: str) -> str:
    # The target is not shown: a Location header may carry a signed or private address.
    return (f"Mattermost redirects GET {url} elsewhere; the site URL is probably different. "
            "Use the address shown in the browser when you are signed in.")


def is_server_error(exc: BaseException) -> bool:
    """HTTP 5xx after retries; an optional object may be skipped, a core read may not."""
    return isinstance(exc, _StatusError) and exc.status >= 500


# Browser page paths that are never part of the site address.
_TEAM_PAGES = frozenset({"channels", "messages", "pl", "threads", "drafts", "integrations", "emoji"})
_SITE_PAGES = frozenset({"login", "signup_user_complete", "signup_email", "select_team", "admin_console", "api",
                         "plugins", "error", "landing", "reset_password", "create_team", "terms_of_service",
                         "boards", "playbooks", "help", "oauth", "static", "files"})


def site_url(url: str) -> str:
    """Drop a page path copied from the browser; keep a context path such as /chat."""
    parts = urlsplit(url.strip().rstrip("/"))
    segments = [part for part in parts.path.split("/") if part]
    for index, segment in enumerate(segments):
        if segment in _TEAM_PAGES and index >= 1:
            cut = index - 1
        elif segment in _SITE_PAGES:
            cut = index
        else:
            continue
        return urlunsplit((parts.scheme, parts.netloc, "".join("/" + part for part in segments[:cut]), "", ""))
    return url.strip().rstrip("/")


class _ScheduledPostsDisabled(_StatusError):
    pass


def is_unavailable(exc: BaseException) -> bool:
    """Only explicit HTTP denial or absence, never auth, retries or I/O errors."""
    return isinstance(exc, _StatusError) and exc.status in (403, 404)


def is_unsupported(exc: BaseException) -> bool:
    """Some optional features (e.g. custom emoji) explicitly return HTTP 501."""
    return isinstance(exc, _ScheduledPostsDisabled) or isinstance(exc, _StatusError) and exc.status == 501


_T = TypeVar("_T")
_CHUNK = 64 * 1024
_RETRYABLE = {408, 429, 500, 502, 503, 504, 507}


def _retry_delay(header: str | None, attempt: int) -> float:
    delay = min(0.5 * 2**attempt, 30)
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


def _records(data: object, seen: set[str], key_field: str = "id") -> Iterator[dict]:
    if not isinstance(data, list):
        raise ExportError("Expected a list of Mattermost records.")
    for record in data:
        if not isinstance(record, dict):
            raise ExportError("Invalid Mattermost record.")
        key = _id(record.get(key_field))
        if key not in seen:
            seen.add(key)
            yield record


def _listed_posts(data: object) -> Iterator[dict]:
    # PostList.posts may also contain context outside the requested list.
    if not isinstance(data, dict) or not isinstance(data.get("order"), list) or not isinstance(data.get("posts"), dict):
        raise ExportError("Invalid Mattermost post list.")
    for key in data["order"]:
        post = data["posts"].get(_id(key))
        if not isinstance(post, dict) or post.get("id") != key:
            raise ExportError("Invalid post in Mattermost list.")
        yield post


def _copy_file(resp: HTTPResponse, target: BinaryIO, size: int, progress=None) -> None:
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
        if progress:
            progress.advance(received=len(chunk))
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
        self._own_id: str | None = None
        self.denied = Index()
        self.retry_after = 0
        self.network_slots = AdaptiveLimit(DEFAULT_WORKERS)
        self.progress = self.checkpoint = None
        timeout, self.retries = request_settings(timeout=30)
        self.connections = ConnectionPool(lambda: HTTPSConnection(self._host, self._port, timeout=timeout))

    def close(self):
        self.connections.close()

    def _route(self, path):
        if path == "/plugins/com.mattermost.calls/channels":
            return self._api.removesuffix("/api/v4") + path
        return self._api + path

    def calls_channels(self):
        path = "/plugins/com.mattermost.calls/channels"
        try:
            rows = self._json(path)
        except ExportError as exc:
            if isinstance(exc, _StatusError):
                raise
            if "non-JSON" in str(exc):
                raise _StatusError(501, self._url(path)) from exc
            raise
        if not isinstance(rows, list) or not all(isinstance(item, dict) for item in rows):
            raise _StatusError(501, self._url(path))
        return rows

    def admin_users(self):
        return self._pages("/users")

    def admin_channels(self):
        return self._pages("/channels")

    def _url(self, path: str) -> str:
        port = f":{self._port}" if self._port else ""
        return f"https://{self._host}{port}{self._route(path.partition('?')[0])}"

    def verify_login(self) -> str:
        """Fail fast with a clear reason when the token or site URL is wrong."""
        try:
            me = self._json("/users/me")
        except _StatusError as err:
            if err.status in (401, 403):
                raise ExportError(f"Login failed. {err}") from None
            if err.status == 404:
                raise ExportError(f"The URL does not answer as a Mattermost server. {err}") from None
            raise
        if not isinstance(me, dict) or not isinstance(me.get("username"), str) or not me["username"]:
            raise ExportError("Invalid Mattermost user profile.")
        self.account_id = me.get("id") or me["username"]
        return me["username"]

    def _get(self, path: str, consume: Callable[[HTTPResponse], _T], *, compressed=False, transfer=None) -> _T:
        # Only send origin-form paths over TLS to the configured host. http.client
        # neither follows redirects nor consults proxy or netrc settings.
        if self.checkpoint and self.checkpoint.retrying and path in self.denied:
            raise _StatusError(self.denied[path], self._url(path))
        headers = {"Authorization": "Bearer " + self._token, "Accept-Encoding": "gzip" if compressed else "identity"}
        retries = 0 if self.checkpoint and self.checkpoint.retrying else self.retries
        for attempt in range(retries + 1):
            retry_after = None
            limited = False
            try:
                request_headers = headers | transfer.headers(self._url(path)) if transfer else headers
                with self.network_slots, self.connections.request(self._route(path), request_headers) as resp:
                    if transfer:
                        transfer.check_status(resp.status)
                    if resp.status == 200 or (transfer and resp.status in (206, 304)):
                        return consume(resp)
                    if resp.status in _RETRYABLE:
                        self.network_slots.retry(resp.status)
                        limited = resp.status == 429
                    if resp.status in (301, 302, 303, 307, 308):
                        raise ExportError(_redirect_message(self._url(path)))
                    body = error_preview(resp, 8192) if 400 <= resp.status < 500 else b""
                    if resp.status == 400 and path.startswith("/posts/scheduled/team/"):
                        try:
                            error = json.loads(body)
                        except (ValueError, RecursionError):
                            error = None
                        if isinstance(error, dict) and error.get("id") in (
                            "api.scheduled_posts.feature_disabled", "api.scheduled_posts.license_error"
                        ):
                            raise _ScheduledPostsDisabled(400)
                    if self.checkpoint and resp.status in (403, 404, 501):
                        self.denied[path] = resp.status
                    retry_after = resp.getheader("Retry-After")
                    if resp.status not in _RETRYABLE or attempt == retries:
                        if resp.status in _RETRYABLE and retry_after:
                            try:
                                until = time.monotonic() + _retry_delay(retry_after, attempt)
                            except ExportError:
                                until = float("inf")  # Do not retry early in the final pass.
                            with self.network_slots.condition:
                                self.retry_after = max(self.retry_after, until)
                        raise _StatusError(resp.status, self._url(path), _known_reason(body))
            except ssl.SSLError:
                raise ExportError("Mattermost TLS connection failed.") from None
            except IncompleteRead:
                if attempt == retries:
                    raise ExportError("Mattermost response was truncated after retries.") from None
            except (OSError, HTTPException):
                if attempt == retries:
                    raise ExportError("Mattermost connection failed after retries.") from None
            delay = _retry_delay(retry_after, attempt)
            if limited:
                self.network_slots.cooldown(delay)
            else:
                pause(delay)
        raise AssertionError("unreachable")

    def _json(self, path: str):
        def read(resp: HTTPResponse):
            try:
                return json_response(resp, self.progress)
            except (ValueError, RecursionError):
                raise ExportError(f"Mattermost returned a non-JSON response on GET {self._url(path)}. "
                                  "If that address shows a web page, use the site root "
                                  "(https://host or https://host/subpath).") from None
        def fetch():
            return self._get(path, read, compressed=True)
        if self.checkpoint and path != "/users/me":
            return self.checkpoint.json(path, fetch)
        return fetch()[0]

    def sample_posts(self, channel_id):
        page = self._json(f"/channels/{_id(channel_id)}/posts?page=0&per_page=25")
        for post in _listed_posts(page):
            yield {"attachments": (post.get("metadata") or {}).get("files") or []}

    @checked_pages(ExportError)
    def channels(self) -> Iterator[dict]:
        """Yield active joined channels, including teamless DMs and group DMs."""
        seen = IdSet()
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

    @checked_pages(ExportError)
    def _pages(self, path: str, key_field: str = "id") -> Iterator[dict]:
        seen = IdSet()
        for page in count():
            data = self._json(f"{path}?page={page}&per_page=200")
            previous = len(seen)
            yield from _records(data, seen, key_field)
            if not data:
                return
            if len(seen) == previous:
                raise ExportError("Mattermost list pagination made no progress.")

    @checked_pages(ExportError)
    def joined_teams(self) -> Iterator[dict]:
        yield from _records(self._json("/users/me/teams"), set())

    def visible_teams(self) -> Iterator[dict]:
        yield from self._pages("/teams")

    @checked_pages(ExportError)
    def joined_including_archived(self, team_id: str | None = None) -> Iterator[dict]:
        prefix = "/users/me" if team_id is None else f"/users/me/teams/{_id(team_id)}"
        yield from _records(self._json(prefix + "/channels?include_deleted=true"), set())

    def public_channels(self, team_id: str) -> Iterator[dict]:
        yield from self._pages(f"/teams/{_id(team_id)}/channels")

    def team_members(self, team_id: str) -> Iterator[dict]:
        yield from self._pages(f"/teams/{_id(team_id)}/members", "user_id")

    def channel_members(self, channel_id: str) -> Iterator[dict]:
        yield from self._pages(f"/channels/{_id(channel_id)}/members", "user_id")

    def emoji(self) -> Iterator[dict]:
        yield from self._pages("/emoji")

    def emoji_image(self, emoji_id: str, target: BinaryIO) -> str:
        """Stage a complete image before writing a ZIP member; restart on retry."""
        def copy(resp: HTTPResponse) -> str:
            target.seek(0)
            target.truncate()
            length = resp.getheader("Content-Length")
            if length is None:
                while chunk := resp.read(_CHUNK):
                    target.write(chunk)
                    if self.progress:
                        self.progress.advance(received=len(chunk))
            elif re.fullmatch(r"[0-9]{1,19}", length):
                _copy_file(resp, target, int(length), self.progress)
            else:
                raise ExportError("Invalid Content-Length for Mattermost emoji.")
            if not target.tell():
                raise ExportError("Empty Mattermost emoji image.")
            target.seek(0)
            header = target.read(16)
            target.seek(0)
            if header.startswith(b"\x89PNG\r\n\x1a\n"):
                return "png"
            if header.startswith((b"GIF87a", b"GIF89a")):
                return "gif"
            if header.startswith(b"\xff\xd8\xff"):
                return "jpg"
            if header[:4] == b"RIFF" and header[8:12] == b"WEBP":
                return "webp"
            return "bin"
        return self._get(f"/emoji/{_id(emoji_id)}/image", copy)

    def bookmarks(self, channel_id: str) -> Iterator[dict]:
        yield from _records(self._json(f"/channels/{_id(channel_id)}/bookmarks"), set())

    def edit_history(self, post_id: str) -> Iterator[dict]:
        data = self._json(f"/posts/{_id(post_id)}/edit_history")
        # Preserve the order and every version, even if IDs repeat.
        if not isinstance(data, list):
            raise ExportError("Expected a list of Mattermost post revisions.")
        for version in data:
            if not isinstance(version, dict):
                raise ExportError("Invalid Mattermost post revision.")
            _id(version.get("id"))
            yield version

    def pinned(self, channel_id: str) -> Iterator[dict]:
        data = self._json(f"/channels/{_id(channel_id)}/pinned")
        for post in _listed_posts(data):
            if post.get("channel_id") != channel_id:
                raise ExportError("Pinned post belongs to another channel.")
            yield post

    @checked_pages(ExportError)
    def flagged(self) -> Iterator[dict]:
        seen = IdSet()
        for page in count():
            data = self._json(f"/users/me/posts/flagged?page={page}&per_page=200")
            rows = list(_listed_posts(data))
            if not rows:
                return
            previous = len(seen)
            yield from _records(rows, seen)
            if len(seen) == previous:
                raise ExportError("Flagged post pagination made no progress.")

    def _own_rows(self, data: object) -> Iterator[dict]:
        if data is None:  # An empty Go slice can encode as null.
            return
        if not isinstance(data, list):
            raise ExportError("Expected a list of personal Mattermost records.")
        for row in data:
            if self._own_id is None:
                me = self._json("/users/me")
                self._own_id = _id(me.get("id") if isinstance(me, dict) else None)
            if not isinstance(row, dict) or row.get("user_id") != self._own_id:
                raise ExportError("Personal Mattermost record does not match the authenticated account.")
            yield row

    def preferences(self) -> Iterator[dict]:
        yield from self._own_rows(self._json("/users/me/preferences"))

    def drafts(self, team_id: str) -> Iterator[dict]:
        for row in self._own_rows(self._json(f"/users/me/teams/{_id(team_id)}/drafts")):
            _id(row.get("channel_id"))
            if row.get("root_id", "") != "":
                _id(row["root_id"])
            yield row

    def scheduled_posts(self, team_id: str) -> Iterator[dict]:
        data = self._json(f"/posts/scheduled/team/{_id(team_id)}?includeDirectChannels=true")
        if not isinstance(data, dict) or not {team_id, "directChannels"} <= data.keys():
            raise ExportError("Invalid Mattermost scheduled post groups.")
        for group in (team_id, "directChannels"):
            for row in self._own_rows(data[group]):
                _id(row.get("id"))
                _id(row.get("channel_id"))
                yield row

    def user(self, user_id: str) -> dict:
        data = self._json(f"/users/{_id(user_id)}")
        if not isinstance(data, dict) or data.get("id") != user_id:
            raise ExportError("Invalid Mattermost user profile.")
        return data

    def reactions(self, post_id: str) -> Iterator[dict]:
        data = self._json(f"/posts/{_id(post_id)}/reactions")
        if not isinstance(data, list):
            raise ExportError("Expected a list of Mattermost reactions.")
        for reaction in data:
            if not isinstance(reaction, dict) or reaction.get("post_id") != post_id:
                raise ExportError("Invalid Mattermost reaction.")
            _id(reaction.get("user_id"))
            yield reaction

    def can_read_deleted_posts(self) -> bool:
        """Check the account's role; a particular channel request can still be denied."""
        me = self._json("/users/me")
        if not isinstance(me, dict) or not isinstance(me.get("roles"), str):
            raise ExportError("Invalid Mattermost account roles.")
        if "id" in me:
            self._own_id = _id(me["id"])
        return "system_admin" in me["roles"].split()

    @checked_pages(ExportError)
    def posts(self, channel_id: str, *, include_deleted: bool = False) -> Iterator[dict]:
        """Yield each API post once. Concurrent changes can shift page offsets."""
        path = f"/channels/{_id(channel_id)}/posts"
        deleted = "&include_deleted=true" if include_deleted else ""
        ordered = IdSet()
        context_only = IdSet()
        # A 'before' cursor can skip posts sharing its creation millisecond.
        for page in count():
            data = self._json(f"{path}?page={page}&per_page=200&collapsedThreads=false&skipFetchThreads=true{deleted}")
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
            for key in order:
                if key not in ordered:
                    ordered.add(key)
                    if key in context_only:
                        context_only.remove(key)
                    else:
                        yield posts[key]
            # A context post may appear in order on a later page. Track it
            # separately until then, keeping only one set entry per post ID.
            for key, post in posts.items():
                if key not in ordered and key not in context_only:
                    context_only.add(key)
                    yield post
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

        def fetch(transfer):
            return self._get(path, lambda resp: transfer.receive(resp, self._url(path)), transfer=transfer)

        try:
            download_file(self, (file_id, size), dest, fetch, size, replace=True)
        except (ValueError, OSError) as exc:
            raise ExportError(f"Could not save Mattermost file: {exc}") from None
        return info
