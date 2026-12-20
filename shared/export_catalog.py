"""Compact cross-service indexes populated while records are available."""
import json
from threading import RLock

from .export_index import Index


class Catalogs:
    def __init__(self, source):
        self.source = source.lower()
        self.users = Index()
        self.files = Index()
        self.lock = RLock()

    def user(self, row, *, profile=False):
        if not isinstance(row, dict):
            row = {"id": row}
        uid = row.get("accountId") or row.get("id") or row.get("key") or row.get("name")
        if type(uid) not in (str, int) or not uid:
            return
        name = (row.get("displayName") or row.get("fullName") or row.get("handle") or
                " ".join(str(row.get(k) or "") for k in ("first_name", "last_name")).strip()
                or row.get("name"))
        values = dict(source=self.source, id=str(uid), display_name=name,
                      username=row.get("username") or row.get("login"),
                      email=row.get("emailAddress") or row.get("email"))
        with self.lock:
            old = self.users.get(str(uid))
            if profile:
                # The caller selects public profile fields. Preserve false and zero values.
                values.update(row)
                values["id"] = str(uid)
            if old:
                # Incidental author references fill gaps but never displace directory data.
                base, preferred = (values, old) if not profile and self.source in ("mattermost", "youtrack") else (old, values)
                values = {**base, **{k: v for k, v in preferred.items() if v is not None and v != ""}}
            if old != values:
                self.users[str(uid)] = values

    def observe(self, path, row):
        if not isinstance(row, dict):
            return
        if self.source == "youtrack" and path == "users.jsonl":
            self.user(row, profile=True)
        if self.source == "youtrack" and isinstance(row.get("activity"), dict):
            self.user(row["activity"].get("author"))
        if self.source == "figma" and isinstance(row.get("version"), dict):
            self.user(row["version"].get("user"))
        if self.source == "trello" and path.endswith("/members.jsonl"):
            self.user(row)
        if self.source == "confluence":
            if path.endswith("/members.jsonl"):
                self.user(row)
            for field in ("authorId", "ownerId", "lastOwnerId"):
                self.user(row.get(field))
            self.user((row.get("version") or {}).get("authorId") if isinstance(row.get("version"), dict) else None)
        for key in ("author", "user", "memberCreator", "updatedBy", "reporter", "creator"):
            if isinstance(row.get(key), dict):
                self.user(row[key])
        if self.source == "jira":
            fields = row.get("fields") or {}
            for key in ("assignee", "creator", "reporter"):
                if isinstance(fields.get(key), dict):
                    self.user(fields[key])
            for group, key in ((fields.get("comment"), "comments"), (fields.get("worklog"), "worklogs"),
                               (row.get("changelog"), "histories")):
                if isinstance(group, dict):
                    for item in group.get(key) or []:
                        self.user(item.get("author"))
            for item in fields.get("attachment") or []:
                if isinstance(item, dict):
                    self.user(item.get("author"))
                    if item.get("archivePath"):
                        self.file(item["archivePath"], row.get("key"), item.get("id"), item.get("filename"))

    def file(self, path, scope, file_id=None, name=None):
        parts = path.split("/")
        if not file_id:
            if "/attachments/" in path or ("/files/" in path and self.source == "youtrack"):
                file_id = parts[-2]
            elif path.startswith("attachments/"):
                file_id = parts[1]
            else:
                file_id = parts[-1]
        self.files[path] = dict(source=self.source, file_id=str(file_id), origin_id=scope,
                                name=name or parts[-1], archive_path=path, status="saved")

    def write(self, archive, report):
        def write_rows(name, rows):
            with archive.open(name, "w", force_zip64=True) as out:
                for _, item in rows.items(ordered=True):
                    path = item.get("archive_path")
                    if path:
                        item["size"] = archive.getinfo(path).file_size
                    out.write((json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n").encode())
        write_rows("users.jsonl", self.users)
        if "files.jsonl" not in archive.NameToInfo and report["mode"] == "full":
            write_rows("files.jsonl", self.files)
        count = report["counts"].get("files", 0) + report["counts"].get("emoji_images", 0)
        report["catalogs"] = {"users": len(self.users), "files": count}
