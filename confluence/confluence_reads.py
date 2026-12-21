"""Small adapters for Confluence's JSON contracts. The shared client owns all I/O."""
from collections import Counter
from contextlib import closing
import json
import sqlite3
from threading import Lock
from urllib.parse import parse_qs, urlsplit
from shared.export_index import IdSet
from shared.export_run import checked_pages


ATTACHMENT_PARENTS = {"pages": "pageId", "blogposts": "blogPostId", "custom-content": "customContentId"}


class IncompleteListing(ValueError):
    """The offset or total announced by a v1 collection disagrees with its rows."""


def check_attachment(expected, actual):
    """Compare both owner type and ID; a listing may omit the owner."""
    key = expected["id"]
    if str(actual.get("id")) != str(key):
        raise ValueError(f"attachments/{key}: mismatched attachment ID")
    parents = {(field, str(row[field])) for row in (expected, actual)
               for field in ATTACHMENT_PARENTS.values() if row.get(field) not in (None, "")}
    if len(parents) > 1:
        raise ValueError(f"attachments/{key}: conflicting attachment parents")
    return dict(parents)


@checked_pages(ValueError, KeyError, TypeError, AttributeError)
def pages(api, path, params=None, *, offset=False):
    """Continue on the original authenticated route, never on a server-supplied host."""
    query = {"limit": 25, **(params or {})}
    seen = set()
    if offset:
        ids = IdSet()
        id_fields = ("id",)
        if path.endswith("/membersByGroupId"):
            id_fields = ("accountId", "id")
        elif "/template/" in path:
            id_fields = ("templateId", "id")
        elif path.endswith("/group"):
            id_fields = ("id", "groupId")
    expected = None
    received = 0
    while True:
        page = api.get(path, query.copy())
        if not isinstance(page, dict) or not isinstance(page.get("results"), list):
            raise ValueError(f"{path}: expected a paginated results array")
        rows = page["results"]
        if offset:
            start = int(page.get("start", query.get("start", 0)))
            if start != int(query.get("start", 0)) and "cursor" not in query:
                raise IncompleteListing(f"{path}: unexpected start {start}")
            total = page.get("totalSize")
            if type(total) is int:
                if expected is not None and expected != total:
                    raise IncompleteListing(f"{path}: totalSize changed during pagination")
                expected = total
            received += len(rows)
            if expected is not None and (received > expected or (not rows and received < expected)):
                raise IncompleteListing(f"{path}: received {received} of {expected} records")
            # A shifted boundary can repeat a row while still satisfying totalSize.
            # Audit events without identifiers may legitimately look identical.
            for item in rows:
                if not isinstance(item, dict):
                    continue
                for field in id_fields:
                    key = item.get(field)
                    if key is not None and key != "":
                        if not ids.add(str(key)):
                            raise IncompleteListing(f"{path}: duplicate {field} {key}")
                        break
        if path.endswith("/versions") and any(
            not isinstance(item, dict) or type(item.get("number")) is not int or item["number"] < 1
            for item in rows
        ):
            raise ValueError(f"{path}: invalid version number")
        yield from rows
        link = page.get("_links", {}).get("next")
        if link:
            fields = parse_qs(urlsplit(link).query)
            keys = [k for k in ("cursor", "start") if k in fields]
            if not keys or any(len(fields[k]) != 1 for k in keys):
                raise ValueError(f"{path}: unrecognized next link")
            continuation = {k: fields[k][0] for k in keys}
            if "next" in fields:
                continuation["next"] = fields["next"][0]
        elif page.get("meta", {}).get("hasMore"):
            raise ValueError(f"{path}: missing next link")
        elif offset and rows:
            # Some v1 collections expose start/limit but omit next. Respect the
            # server's effective page size, which may be lower than requested.
            end = start + len(rows)
            done = (received == expected if expected is not None
                    else len(rows) < int(page.get("limit", query["limit"])))
            if done:
                return
            continuation = {"start": str(end)}
        else:
            return
        marker = tuple(sorted(continuation.items()))
        if marker in seen:
            raise ValueError(f"{path}: repeated pagination continuation")
        seen.add(marker)
        query.pop("cursor", None)
        query.pop("start", None)
        query.update(continuation)


class Jobs:
    """Disk-backed deduplication: global inventories, searches and replies overlap."""
    def __init__(self, path, progress=None):
        self.progress = progress
        self.totals = Counter()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = Lock()
        self.db.execute("CREATE TABLE jobs (kind TEXT, id TEXT, data TEXT, deferred INTEGER, UNIQUE(kind,id))")
        self.deferred = False
        self.last = 0

    def add(self, kind, row):
        # Bodies stay in the archive spool; keep only fields needed for follow-up reads.
        keys = ("id", "key", "status", "pageId", "blogPostId", "customContentId",
                "title", "version", "fileSize", "downloadLink")
        data = {k: row[k] for k in keys if k in row}
        with self.lock:
            # A global attachment may have no download route until a later
            # traversal discovers its parent. Keep it in the second wave.
            defer = self.deferred or (kind == "attachments" and not any(
                data.get(k) for k in ATTACHMENT_PARENTS.values()))
            inserted = self.db.execute("INSERT OR IGNORE INTO jobs VALUES (?,?,?,?)",
                                       (kind, str(row["id"]), json.dumps(data), defer)).rowcount
            if kind == "attachments":
                previous = data
                if not inserted:
                    saved, = self.db.execute("SELECT data FROM jobs WHERE kind=? AND id=?",
                                             (kind, str(row["id"]))).fetchone()
                    previous = json.loads(saved)
                owner = check_attachment(previous, data)
                # The global listing may have no parent. Retain the first known
                # one even after the job was taken by a worker.
                if owner and not any(previous.get(k) for k in owner):
                    self.db.execute("UPDATE jobs SET data=? WHERE kind=? AND id=?",
                                    (json.dumps({**previous, **owner}), kind, str(row["id"])))
            if inserted:
                self.totals[kind] += 1
                if self.progress and kind == "pages":
                    self.progress.advance(total=self.totals[kind])
            if kind == "attachments":
                return owner

    def take(self, limit):
        with self.lock, closing(self.db.execute(
            "SELECT rowid,kind,data FROM jobs WHERE rowid>? AND deferred=? ORDER BY rowid LIMIT ?",
            (self.last, self.deferred, limit)
        )) as cursor:
            batch = cursor.fetchall()
            if batch:
                self.last = batch[-1][0]
        return [(kind, json.loads(data)) for _, kind, data in batch]

    def release_deferred(self):
        self.deferred = True
        self.last = 0

    def close(self):
        self.db.close()
