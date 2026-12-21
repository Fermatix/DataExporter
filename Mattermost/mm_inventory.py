"""GET-only supplements for full exports. Call Inventory hooks on the ZIP writer thread."""
from __future__ import annotations

import hashlib
import json
import re
import shutil
from collections import deque
from itertools import chain
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from tempfile import SpooledTemporaryFile
from typing import TypedDict
from zipfile import ZipFile

from shared.export_index import IdSet, Index, Records
from shared.export_support import StagedMembers, prefetch

if __package__:
    from .mm_client import Client, ExportError, is_unavailable, is_unsupported, is_server_error
else:
    from mm_client import Client, ExportError, is_unavailable, is_unsupported, is_server_error


# Directory exports exclude authentication fields, arbitrary user props,
# notification settings, and team invite IDs. Bookmark URLs are user content.
TEAM = "id name display_name type create_at update_at delete_at"
MEMBER = "user_id team_id channel_id roles scheme_admin scheme_user scheme_guest delete_at"
PROFILE = "id username email first_name last_name nickname position locale create_at update_at delete_at is_bot"
PROFILE_FIELDS = PROFILE.split()
EMOJI = "id name creator_id create_at update_at delete_at"
BOOKMARK = ("id channel_id owner_id file_id display_name type emoji sort_order "
            "link_url image_url target_id create_at update_at delete_at original_id parent_id file")
REACTION = "post_id user_id emoji_name create_at update_at delete_at"
POST_REF = "id channel_id"
REVISION = "id original_id channel_id user_id root_id type message create_at update_at edit_at delete_at file_ids"
FILE_INFO = ("id name extension size mime_type width height has_preview_image mini_preview "
             "user_id post_id create_at update_at delete_at")


class FileRef(TypedDict):
    channel_id: str
    origin_kind: str
    origin_id: str
    file_ids: list[str]
    metadata: dict


def _select(row: dict, fields: str) -> dict:
    result = {}
    for key in fields.split():
        if key in row:
            value = row[key]
            if value is None or isinstance(value, (str, bool, int, float)):
                result[key] = value
            elif key == "file" and isinstance(value, dict):
                result[key] = _select(value, FILE_INFO)
            elif key == "file_ids" and isinstance(value, list) and all(isinstance(v, str) for v in value):
                result[key] = value
            else:
                raise ExportError("Invalid Mattermost inventory field.")
    return result


def _file_ref(channel_id, kind, origin_id, ids, infos) -> FileRef | None:
    if not isinstance(ids, list) or not isinstance(infos, list):
        raise ExportError("Invalid Mattermost attachment references.")
    files = []
    for info in infos:
        if not isinstance(info, dict):
            raise ExportError("Invalid Mattermost attachment metadata.")
        files.append(_select(info, FILE_INFO))
    ids = [*ids, *(f["id"] for f in files if f.get("id"))]
    if not all(isinstance(key, str) and re.fullmatch(r"[a-zA-Z0-9_-]+", key) for key in ids):
        raise ExportError("Invalid Mattermost attachment ID.")
    if ids:
        return FileRef(channel_id=channel_id, origin_kind=kind, origin_id=origin_id,
                       file_ids=list(dict.fromkeys(ids)), metadata={"files": files})
    return None


RESERVED = {"con", "prn", "aux", "nul", "conin$", "conout$",
            *(prefix + i for prefix in ("com", "lpt") for i in "123456789¹²³")}


def id_component(value: str) -> str:
    # Preserve ordinary Mattermost IDs. The ~ namespace also avoids collisions
    # on case-insensitive filesystems for nonstandard IDs.
    if re.fullmatch(r"[a-z0-9_-]{1,80}", value) and value not in RESERVED:
        return value
    return "~" + hashlib.sha256(value.encode()).hexdigest()


class Inventory:
    """One instance per ZIP. Drain channels(), call site/channel/post once per object.

    coverage is a live JSON-compatible dict; serialize it AFTER all iterators finish.
    The caller owns post iteration and its per-channel coverage report.
    """

    def __init__(self, client: Client, archive: ZipFile, *, indexed=False):
        self.client = client
        self.catalogs = None
        self.admin_channels = Index()
        self.archive = archive
        self.coverage = {
            "objects": Records() if indexed else [],
            "limits": [
                "Discovery reflects this account's visible teams and channels; admin directories do not grant post access.",
                "Joined channels request include_deleted; older servers may ignore it. Public discovery lists active channels.",
                "Pages are read over time, not from a snapshot. See the core report for deleted-post request scope.",
                "Profiles cover encountered post authors. Reaction lists are requested for posts marked has_reactions "
                "or with inline reactions. Mattermost omits the false flag; unmarked posts are not probed.",
                "Edit history is requested only for edit_at > 0 and may be restricted to the author.",
                "Pinned posts are references. Bookmark URLs are saved without following them.",
                "Directories contain selected metadata only. Emoji images are fetched by ID from this server.",
            ],
            "reactions_marked_empty": 0,
        }
        self.positions = {}
        self._teams: dict[str, dict] = {}
        self._joined_team_ids: set[str] = set()
        self._teams_loaded = False
        self._profiles = IdSet()

    def _entry(self, kind, scope, key):
        entry = {"object": kind, "scope": scope, "id": key, "status": "in_progress", "count": 0, "reason": None}
        records = self.coverage["objects"]
        if isinstance(records, Records):
            self.positions[id(entry)] = str(len(records.rows))
        records.append(entry)
        return entry

    @contextmanager
    def _optional(self, entry: dict):
        try:
            yield
        except ExportError as exc:
            # Mattermost documents HTTP 500 for single optional objects such as emoji images.
            optional_calls = entry["object"] == "calls_channels" and getattr(exc, "status", None) in (400, 401, 405)
            if not (is_unavailable(exc) or is_unsupported(exc) or is_server_error(exc) or optional_calls):
                raise
            entry.update(status="partial" if entry["count"] else "unavailable", reason=f"HTTP {exc.status}")
        else:
            entry["status"] = "ok"
        finally:
            records = self.coverage["objects"]
            if isinstance(records, Records):
                records.rows[self.positions.pop(id(entry))] = entry

    def _observe(self, entry: dict, fetch: Callable[[], Iterable[dict]]) -> Iterator[dict]:
        with self._optional(entry):
            for row in fetch():
                entry["count"] += 1
                yield row

    def _write(self, kind, scope, key, fetch, fields, on_row=None):
        entry = self._entry(kind, scope, key)
        prefix = "" if scope == "site" else f"{scope}s/{id_component(key)}/"
        if kind == "emoji":
            prefix = "emoji/"
        entry["path"] = prefix + kind + ".jsonl"
        if kind in ("profile", "users", "channels"):
            entry["path"] = "channels.jsonl" if kind == "channels" else "users.jsonl"
            for row in self._observe(entry, fetch):
                selected = _select(row, fields)
                if kind == "channels":
                    self.admin_channels[selected["id"]] = selected
                elif self.catalogs:
                    self.catalogs.user(selected, profile=True)
                    # The directory may omit profile fields due to permissions.
                    # Keep individual reads for missing or incomplete records.
                    if (kind == "users" and selected.get("username") and selected.get("email")
                            and all(selected.get(field) is not None for field in PROFILE_FIELDS)):
                        self._profiles.add(selected["id"])
            return
        if scope == "post":
            history = kind == "edit_history"
            target = "history" if history else "reactions"
            entry["path"] = self.channel_prefix + target + ".jsonl"
            revisions = []
            for row in self._observe(entry, fetch):
                selected = _select(row, fields)
                if history:
                    revisions.append(selected)
                else:
                    self._line(self.reactions, dict(selected, post_id=key))
                if on_row:
                    on_row(row)
            if history and (revisions or entry["status"] == "ok"):
                self._line(self.history, {"post_id": key, "edit_history": revisions})
            return
        with self.archive.open(entry["path"], "w", force_zip64=True) as out:
            for row in self._observe(entry, fetch):
                self._line(out, _select(row, fields) if fields is not None else row)
                if on_row is not None:
                    on_row(row)

    @staticmethod
    def _line(out, data):
        out.write((json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n").encode())

    def _load_teams(self):
        if self._teams_loaded:
            return
        for kind, fetch in (("joined_teams", self.client.joined_teams), ("visible_teams", self.client.visible_teams)):
            for team in self._observe(self._entry(kind, "site", None), fetch):
                self._teams.setdefault(team["id"], _select(team, TEAM))
                if kind == "joined_teams":
                    self._joined_team_ids.add(team["id"])
        self._teams_loaded = True

    def supplements(self, admin):
        # The plugin exposes channel state and live calls, not a history endpoint.
        if hasattr(self.client, "calls_channels"):
            self._write("calls_channels", "site", None, self.client.calls_channels, None)
        if admin and hasattr(self.client, "admin_users"):
            self._write("users", "site", None, self.client.admin_users, PROFILE + " roles")
            self._write("channels", "site", None, self.client.admin_channels,
                        "id team_id name display_name type header purpose create_at update_at delete_at creator_id")

    def site(self, workers=1) -> None:
        self._load_teams()
        self._write("teams", "site", None, self._teams.values, TEAM)
        emoji_ids = []

        def custom_emoji():
            for row in self.client.emoji():
                emoji_ids.append(row["id"])
                yield row

        self._write("emoji", "site", None, custom_emoji, EMOJI)

        def prepare(item):
            kind, key = item
            local = Inventory(self.client, StagedMembers())
            if kind == "emoji":
                entry = local._entry("image", "emoji", key)
                def image(target):
                    suffix = self.client.emoji_image(key, target)
                    return f"emoji/{id_component(key)}.{suffix}"
                with local._optional(entry):
                    entry.update(count=1, path=local.archive.receive_file(image))
            else:
                local._write("members", "team", key, lambda: self.client.team_members(key), MEMBER)
            return local.archive, local.coverage["objects"][0]

        jobs = chain((("emoji", key) for key in emoji_ids), (("team", key) for key in self._teams))
        with prefetch(prepare, jobs, workers) as results:
            for spool, entry in results:
                spool.copy_to(self.archive)
                self.coverage["objects"].append(entry)

    def channels(self) -> Iterator[dict]:
        self._load_teams()
        seen: set[str] = set()
        team_ids = dict.fromkeys(self._teams)

        def unique(rows):
            for row in rows:
                if row.get("team_id"):
                    team_ids[row["team_id"]] = None
                if row["id"] not in seen:
                    seen.add(row["id"])
                    yield row

        all_joined = self._entry("joined_including_archived", "site", None)
        yield from unique(self._observe(all_joined, self.client.joined_including_archived))
        if all_joined["status"] != "ok":
            for key in sorted(self._joined_team_ids):
                entry = self._entry("joined_including_archived", "team", key)
                yield from unique(self._observe(entry, lambda: self.client.joined_including_archived(key)))
        for key in list(team_ids):
            entry = self._entry("public_channels", "team", key)
            yield from unique(self._observe(entry, lambda: self.client.public_channels(key)))

    def channel(self, channel: dict) -> list[FileRef]:
        key = channel["id"]
        refs = []

        def bookmark(row):
            ref = _file_ref(key, "bookmark", row["id"], [row["file_id"]] if row.get("file_id") else [],
                            [row["file"]] if row.get("file") else [])
            if ref:
                refs.append(ref)

        self._write("members", "channel", key, lambda: self.client.channel_members(key), MEMBER)
        self._write("bookmarks", "channel", key, lambda: self.client.bookmarks(key), BOOKMARK, bookmark)
        self._write("pinned", "channel", key, lambda: self.client.pinned(key), POST_REF)
        return refs

    def _plan_post(self, post):
        requests = []
        key = post["id"]
        refs = []

        def revision(row):
            files = (row.get("metadata") or {}).get("files") or []
            if row.get("file_ids") or files:
                ref = _file_ref(post["channel_id"], "edit_history", row["id"], row.get("file_ids") or [], files)
                if ref:
                    refs.append(ref)

        author = post.get("user_id")
        if author and self._profiles.add(author):
            requests.append(("profile", "user", author, lambda: [self.client.user(author)], PROFILE, None))
        if post.get("has_reactions") or (post.get("metadata") or {}).get("reactions"):
            requests.append(("reactions", "post", key, lambda: self.client.reactions(key), REACTION, None))
        else:
            self.coverage["reactions_marked_empty"] += 1
        if (post.get("edit_at") or 0) > 0:
            requests.append(("edit_history", "post", key, lambda: self.client.edit_history(key), REVISION, revision))
        return requests, refs

    def _post(self, post: dict) -> list[FileRef]:
        requests, refs = self._plan_post(post)
        for args in requests:
            self._write(*args)
        return refs

    def post_rows(self, channel_id, lines, pool, workers):
        self.channel_prefix = f"channels/{id_component(channel_id)}/"
        # Leave the ZIP writer free to drain completed attachments between posts.
        with (SpooledTemporaryFile(max_size=1 << 20) as self.reactions,
              SpooledTemporaryFile(max_size=1 << 20) as self.history):
            yield from self._post_rows(lines, pool, workers)
            for name, stream in (("history", self.history), ("reactions", self.reactions)):
                stream.seek(0)
                with self.archive.open(self.channel_prefix + name + ".jsonl", "w", force_zip64=True) as out:
                    shutil.copyfileobj(stream, out)

    def _post_rows(self, lines, pool, workers):
        """Queue bounded work ahead of the serial ZIP writer, including behind a slow post."""
        if pool is None:
            for line in lines:
                post = json.loads(line)
                yield line, post, self._post(post)
            return

        empty = object()

        def prime(fetch):
            # Each endpoint returns a single JSON response. Advance lazy client
            # iterators here to start that GET, without copying its rows into a list.
            rows = iter(fetch())
            first = next(rows, empty)
            return () if first is empty else chain((first,), rows)

        pending = deque()
        outstanding = 0

        def finish():
            nonlocal outstanding
            line, post, refs, requests = pending.popleft()
            outstanding -= len(requests)
            for args in requests:
                self._write(*args)
            return line, post, refs

        for line in lines:
            post = json.loads(line)
            requests, refs = self._plan_post(post)
            if not requests and not pending:
                yield line, post, refs
                continue
            while pending and outstanding + len(requests) > workers * 8:
                yield finish()
            ready = [(kind, scope, key, pool.submit(prime, fetch).result, fields, visit)
                     for kind, scope, key, fetch, fields, visit in requests]
            outstanding += len(ready)
            pending.append((line, post, refs, ready))
            if len(pending) >= workers * 8:
                yield finish()
        while pending:
            yield finish()
