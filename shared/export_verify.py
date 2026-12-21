"""Offline, streaming verification for DataExporter archives."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sqlite3
import zlib
from zipfile import ZipFile, BadZipFile

from .export_guard import (NO_COMMENT_TEXT, ActivityChecks, FailedSections, binary_key, identities, missing_comment_text,
                           protect_refresh, segment, stamp, tracked)
from .export_index import IdSet, Index
from .export_report import read_large_report


def design_version(name, row):
    version = row["version"]["id"]
    if "file" in row and (row["file"].get("version") != version or
                          not isinstance(row["file"].get("document"), dict)):
        raise ValueError(f"{name}: mismatched historical document")
    return version


class _Presence:
    """Accumulate required sections by ID. A zero bit records a reference only."""
    def __init__(self):
        self.batch = {}
        self.db = None

    def add(self, key, bit, digest=None):
        flags, previous = self.batch.get(key, (0, digest))
        if flags & bit:
            raise ValueError(f"Duplicate ID: {key}")
        if previous != digest:
            raise ValueError(f"Root and grouped records differ for {key}")
        self.batch[key] = (flags | bit, digest)
        if len(self.batch) > Index.limit:
            self.flush()

    def flush(self):
        if self.db is None:
            self.db = sqlite3.connect("")
            self.db.execute("PRAGMA journal_mode=OFF")
            self.db.execute("PRAGMA cache_size=-512")
            self.db.execute("CREATE TABLE seen (id TEXT PRIMARY KEY, flags INTEGER, digest BLOB) WITHOUT ROWID")
        # Merge a whole batch without SELECT per ID. Negative states preserve
        # conflicts across batches until the final scan, including later writes.
        self.db.executemany("""
            INSERT INTO seen VALUES (?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET flags = CASE
                WHEN flags < 0 THEN flags
                WHEN flags & excluded.flags THEN -1
                WHEN digest IS NOT excluded.digest THEN -2
                ELSE flags | excluded.flags END
        """, ((key, flags, digest) for key, (flags, digest) in self.batch.items()))
        self.batch.clear()

    def missing(self, expected):
        if self.db is None:
            for key, (flags, _) in self.batch.items():
                if flags != expected:
                    yield key
            return
        self.flush()
        for key, flags in self.db.execute("SELECT id, flags FROM seen WHERE flags != ?", (expected,)):
            if flags == -1:
                raise ValueError(f"Duplicate ID: {key}")
            if flags == -2:
                raise ValueError(f"Root and grouped records differ for {key}")
            yield key

    def __del__(self):
        if self.db is not None:
            self.db.close()


class HistoryLinks:
    """Track parent IDs independently of member order; spill large channels to disk."""
    def __init__(self, report):
        self.source = report["source"].lower()
        self.full = report["mode"] == "full"
        self.report = report
        self.links = _Presence()
        self.copies = _Presence()
        self.parents = _Presence()
        self.counts = Counter()
        self.groups = report.get("groups", {})

    def parent(self, kind, key, *, present=False):
        self.parents.add(json.dumps([kind, key]), int(present))

    def copy(self, name, row, line, grouped):
        key = row.get("id") or row.get("key")
        if not key:
            raise ValueError(f"{name}: missing {'post' if self.source == 'mattermost' else 'issue'} ID")
        key = str(key)
        digest = hashlib.sha256(line.strip()).digest()
        bit = 2 if grouped else 1
        self.copies.add(key, bit, digest)
        if self.source == "mattermost":
            if grouped:
                channel = row.get("channel_id")
                directory = self.groups.get(channel, {}).get("directory", channel)
                parent = name.split("/")[1]
                if channel and not parent.startswith("~") and parent != directory:
                    raise ValueError(f"{name}: post {key} belongs to another channel")
            else:
                self.parent("post", key, present=True)
                self.counts["deleted_posts"] += bool(row.get("delete_at"))
                self.counts["replies"] += bool(row.get("root_id"))
        elif not grouped:
            fields = row.get("fields") or {}
            for field, column in (("comment", "comments"), ("worklog", "worklogs")):
                collection = fields.get(field)
                if isinstance(collection, dict) and isinstance(collection.get(column), list):
                    self.counts[column] += len(collection[column])

    def observe(self, name, row, line):
        parts = name.split("/")
        leaf = parts[-1]
        if self.source == "jira":
            if name == "issues.jsonl" and self.report.get("counts", {}).get("pull_requests"):
                self.parent("issue", row.get("key") or row["id"], present=True)
            if name == "development/pull-requests.jsonl":
                if not row.get("issues"):
                    raise ValueError(f"{name}: missing Jira issue links")
                for issue in row["issues"]:
                    self.parent("issue", issue)
                self.counts["review_entries"] += (
                    sum(len(row.get(field, ())) for field in ("comments", "reviews", "review_comments"))
                    + sum(len(d["notes"]) for d in row.get("discussions", ())))
                if diff := row.get("diff"):
                    target = diff["archive_path"]
                    if not target.startswith("development/diffs/") or not target.endswith(".diff"):
                        raise ValueError(f"{name}: invalid diff path")
                    self.parent("diff", target, present=True)
                    self.counts["diffs"] += 1
                    self.counts["diff_bytes"] += diff["size"]
                    yield target
            if name == "issues.jsonl" or (len(parts) == 3 and parts[0] == "projects" and leaf == "issues.jsonl"):
                self.copy(name, row, line, len(parts) == 3)
            # Quick exports keep any changelog returned by search on the issue.
            if (not self.full and name == "issues.jsonl") or (
                    self.full and len(parts) == 3 and parts[0] == "projects" and leaf == "history.jsonl"):
                self.counts["histories"] += len((row.get("changelog") or {}).get("histories") or [])
        if self.source == "mattermost":
            if name == "posts.jsonl" or (len(parts) == 3 and parts[0] == "channels" and leaf == "posts.jsonl"):
                self.copy(name, row, line, len(parts) == 3)
            if name == "channels.jsonl" and row.get("export_status") != "directory_only" and row.get("id"):
                self.parent("channel", row["id"], present=True)
                self.counts["channels_discovered"] += 1
            if name == "calls.jsonl" and not row.get("unmatched"):
                self.parent("post", row["post_id"])
                self.counts["calls"] += 1
            if name == "files.jsonl" and row.get("post_id"):
                self.parent("post", row["post_id"])
        if self.source == "trello" and len(parts) == 3 and parts[0] == "boards" and leaf == "cards.jsonl":
            self.parent("card", row["id"], present=True)
            if "idBoard" in row and segment(row["idBoard"]) != parts[1]:
                raise ValueError(f"{name}: card {row['id']} belongs to another board")
        if self.source == "youtrack":
            if leaf in ("issues.jsonl", "articles.jsonl"):
                kind = "issue" if leaf == "issues.jsonl" else "article"
                if len(parts) == 1:
                    self.parent(kind, row["id"], present=True)
                elif len(parts) == 3 and parts[0] == "projects":
                    self.parent(kind, row["id"])
            if leaf == "history.jsonl" and "issue_id" in row:
                self.parent("issue", row["issue_id"])
        if self.source in ("figma", "youtrack"):
            if leaf == "comments.jsonl":
                self.parent(name + " comment", row["id"], present=True)
            if leaf == "reactions.jsonl":
                self.parent(name.removesuffix(leaf) + "comments.jsonl comment", row["comment_id"])
        if self.source == "confluence":
            if leaf in ("comments.jsonl", "comments-history.jsonl"):
                self.parent(name.removesuffix(leaf) + "comment", (row["comment_type"], row["comment_id"]),
                            present=leaf == "comments.jsonl")
            if parts[-1] in ("history.jsonl", "comments.jsonl", "comments-history.jsonl"):
                for image in row.get("embedded") or []:
                    if image.get("archive_path"):
                        yield image["archive_path"]
            if parts[-1] == "embedded.jsonl" and row.get("archive_path"):
                yield row["archive_path"]
        if len(parts) != 3:
            return
        kind, parent, filename = parts
        if self.source == "figma" and kind == "files" and filename == "history.jsonl":
            design_version(name, row)
        if not self.full:
            return
        if self.source == "jira" and kind == "projects":
            bit = {"issues.jsonl": 1, "history.jsonl": 2, "issue-details.jsonl": 4}.get(filename)
            if bit:
                key = json.dumps([parent, row.get("id"), row.get("key")])
                if not (row.get("id") or row.get("key")):
                    raise ValueError(f"{name}: duplicate or missing issue identity")
                self.links.add(key, bit)
        if self.source == "mattermost" and kind == "channels":
            if filename in ("history.jsonl", "reactions.jsonl"):
                self.links.add(json.dumps([parent, row["post_id"]]), 0)
            elif filename == "posts.jsonl":
                self.links.add(json.dumps([parent, row["id"]]), 1)

    def check(self, totals, archive):
        if self.full and self.source == "jira":
            counts = self.report.get("counts", {})
            if "pull_requests" in counts or "development/pull-requests.jsonl" in totals:
                self.counts["pull_requests"] = totals.get("development/pull-requests.jsonl", 0)
                for field in ("pull_requests", "diffs", "diff_bytes", "review_entries"):
                    if self.counts[field] != counts.get(field):
                        raise ValueError(f"{field}: count differs from report")
            for name in totals:
                if name.startswith("projects/") and name.endswith("/issues.jsonl"):
                    for child in ("history.jsonl", "issue-details.jsonl"):
                        if name.rsplit("/", 1)[0] + "/" + child not in totals:
                            raise ValueError(f"{name}: missing {child}")
        for key in self.links.missing(7 if self.source == "jira" else 1):
            if self.source == "jira":
                raise ValueError(f"Unmatched issue, history or details: {key}")
            raise ValueError(f"Reference to missing post: {key}")
        for key in self.copies.missing(3):
            raise ValueError(f"Root/grouped JSONL mismatch for ID {key}")
        if self.source == "mattermost":
            for key in self.groups:
                self.parent("channel", key)
        for key in self.parents.missing(1):
            kind, ident = json.loads(key)
            if self.source == "youtrack" and kind in ("issue", "article"):
                collection = kind + "s.jsonl"
                missing = collection + "#" + segment(ident)
                resources = self.report.get("resources", {})
                if (missing in resources or resources.get(collection, {}).get("status") in
                        ("partial", "unavailable")):
                    continue
            raise ValueError(f"Reference to missing {kind}: {ident}")
        if self.source not in ("jira", "mattermost"):
            return
        jira = self.source == "jira"
        root, collection = ("projects", "issues") if jira else ("channels", "posts")
        table = "issues.csv" if jira else "messages.csv"
        archive.getinfo(table)
        self.counts[collection] = totals[collection + ".jsonl"]
        if jira:
            self.counts["projects"] = len(self.groups)
        else:
            self.counts["channels_read"] = sum(g["status"] == "read" for g in self.groups.values())
        for key, group in self.groups.items():
            directory = group.get("directory", key)
            member = f"{root}/{directory}/{collection}.jsonl"
            if member not in totals and "directory" not in group and any(
                    n.startswith(root + "/~") for n in totals):
                continue  # Older v3 reports didn't record escaped directory names.
            if totals.get(member) != group[collection]:
                raise ValueError(f"{member}: record count differs from report")
            archive.getinfo(f"{root}/{directory}/{table}")
            if not jira and self.full:
                for child in ("history", "reactions"):
                    archive.getinfo(f"{root}/{directory}/{child}.jsonl")
        for column in (("issues", "projects", "comments", "worklogs", "histories") if jira else
                       ("posts", "calls", "deleted_posts", "replies", "channels_discovered", "channels_read")):
            if self.report["counts"][column] != self.counts[column]:
                raise ValueError(f"{column}: record count differs from report")


def check_resources(report, totals, archive):
    """Distinguish a reported API gap from a missing member or directory."""
    source = report["source"].lower()
    groups = report.get("groups", {})
    resources = report.get("resources")
    current = report.get("schema_version", 0) >= 3
    if current and source == "mattermost":
        for item in report.get("inventory", {}).get("objects", ()):
            path = item.get("path")
            # Posts and profiles are merged; these other collections map
            # one-to-one to ZIP members, including an empty successful list.
            if (item.get("scope") in ("site", "team", "channel") and path
                    and path not in ("channels.jsonl", "users.jsonl") and path.endswith(".jsonl")
                    and item.get("status") in ("ok", "partial") and totals.get(path) != item["count"]):
                raise ValueError(f"{path}: record count differs from inventory")
    if current and source in ("trello", "youtrack", "figma", "confluence") and not resources:
        raise ValueError("Missing resource inventory")
    if not resources:
        return
    expected = []
    if current and source == "trello" and groups:
        expected = ["boards.jsonl", "workspaces.jsonl"]
        for root in groups:
            if root.startswith("boards/"):
                expected.extend(root + "/" + key + ".jsonl" for key in ("board", "cards", "history"))
    elif current and source == "youtrack" and "youtrack_api" in groups:
        expected = ["issues.jsonl", "articles.jsonl", "projects.jsonl"]
    elif current and source == "confluence" and "knowledge_base_source" in groups:
        expected = ["pages.jsonl", "blogposts.jsonl", "spaces-current.jsonl", "spaces-archived.jsonl"]
    elif current and source == "figma":
        for key in groups:
            expected.extend(f"files/{segment(key)}/{leaf}.jsonl" for leaf in ("document", "history", "comments"))
    for path in expected:
        if path not in resources:
            raise ValueError(f"Missing resource: {path}")
    count = 0
    for name, info in resources.items():
        if info.get("status") in ("read", "partial") and info.get("kind") == "jsonl":
            if totals.get(name) != info["count"]:
                raise ValueError(f"{name}: record count differs from report")
            count += info["count"]
        if info.get("status") == "saved" and info.get("kind") == "file":
            if archive.getinfo(name).file_size != info["bytes"]:
                raise ValueError(f"{name}: size differs from report")
    if not current:
        return
    if count != report["counts"]["records"]:
        raise ValueError("JSONL record total differs from report")
    for name in totals:
        if name not in ("users.jsonl", "files.jsonl") and name not in resources:
            raise ValueError(f"Unreported JSONL member: {name}")


def verify_replacement(candidate, previous, checkpoint, report, progress, *, activities=None):
    """Check the closed staging ZIP before publishing it, including first runs."""
    if previous is not None and not previous.is_file():
        previous = None
    try:
        verify(candidate, previous=previous, checkpoint=checkpoint, prepared=report, progress=progress,
               activities=activities)
    except (OSError, EOFError, ValueError, BadZipFile, KeyError, TypeError, AttributeError,
            RuntimeError, zlib.error) as exc:
        if checkpoint:
            checkpoint.discard_json()
        if isinstance(exc, RuntimeError) and "Previous ZIP preserved" in str(exc):
            raise
        if previous is None:
            raise RuntimeError(f"Cannot verify new ZIP: {exc}. Archive not published.") from exc
        raise RuntimeError(f"Cannot verify replacement: {exc}. Previous ZIP preserved.") from exc


def verify(path, *, previous=None, checkpoint=None, prepared=None, progress=None, activities=None):
    with ZipFile(path) as archive:
        if len(archive.NameToInfo) != len(archive.filelist):
            raise ValueError("Duplicate archive member")
        if progress:
            progress.phase("checking ZIP", len(archive.filelist))
        large = archive.getinfo("report.json").file_size > 8 * 1024 * 1024
        if large and prepared is not None:
            # Large reports already have disk-backed indexes in the writer.
            # Check the serialized CRC without materializing another full copy.
            with archive.open("report.json") as stream:
                while stream.read(256 * 1024):
                    pass
            report = prepared
        elif large:
            report = read_large_report(archive, previous is not None)
        else:
            report = json.loads(archive.read("report.json"))
        source, mode = report["source"].lower(), report["mode"]
        retained = IdSet() if previous else None
        sections = FailedSections(source, report) if previous else None
        retained_batch = []
        links = HistoryLinks(report) if report.get("schema_version", 0) >= 3 else None
        if source == "youtrack" and activities is None and (links or previous):
            activities = ActivityChecks(previous is not None)
        if "selection" in report and archive.comment != stamp(source, mode, report["selection"]):
            raise ValueError("Selection metadata mismatch")
        for name in ("report.txt", "users.jsonl", "files.jsonl"):
            if name != "report.txt" and ("catalogs" not in report or (name == "files.jsonl" and mode == "quick")):
                continue
            archive.getinfo(name)
        for name in {"jira": ("issues.jsonl",), "mattermost": ("calls.jsonl","posts.jsonl","channels.jsonl")}.get(source, ()):
            archive.getinfo(name)
        files = IdSet()
        totals = {}
        records = 0
        for info in archive.infolist():
            if progress:
                progress.advance(steps=1)
            name = info.filename
            if name == "report.json":
                continue
            binary = binary_key(source, name)
            # The writer has already streamed these bytes. Validate names,
            # sizes and references below; offline verification still reads CRCs.
            if binary and prepared is not None and previous is None:
                continue
            with archive.open(info) as stream:
                if name.endswith(".json") and not binary:
                    json.load(stream)
                    continue
                if not name.endswith(".jsonl") or binary:
                    while stream.read(256 * 1024):
                        pass
                    continue
                totals[name] = 0
                protected = links and tracked(source, name)
                group = sections.group(name) if sections else None
                activity = activities and activities.matches(name)
                indexed = activity and name in activities.digests
                # Large designs were checked before encoding. On a first export
                # validate their CRC and row count without rebuilding the tree.
                design = (source == "figma" and prepared is not None and previous is None
                          and name.startswith("files/") and name.count("/") == 2
                          and name.endswith(("/document.jsonl", "/history.jsonl")))
                if (indexed and not group) or design:
                    digest = hashlib.sha256() if indexed else None
                    while chunk := stream.read(256 * 1024):
                        if digest is not None:
                            digest.update(chunk)
                        totals[name] += chunk.count(b"\n")
                    if digest is not None and digest.digest() != activities.digests[name]:
                        raise ValueError(f"{name}: staged history differs from written records")
                    records += totals[name]
                    continue
                if activity:
                    protected = False
                seen = IdSet() if protected else None
                legacy_edits = Counter() if name.endswith("/edit_history.jsonl") else None
                for i, line in enumerate(stream, 1):
                    try:
                        data = json.loads(line.decode("utf-8"))
                    except (UnicodeError, ValueError) as exc:
                        raise ValueError(f"{name}:{i}: not JSON: {exc}") from exc
                    records += 1
                    totals[name] += 1
                    if not isinstance(data, dict):
                        if protected or activity:
                            raise ValueError(f"{name}:{i}: expected an object")
                        del data, line
                        continue
                    if group:
                        retained_batch.extend(json.dumps(identity) for identity in sections.identities(group, data))
                    if activity and not indexed:
                        activities.add(name, data)
                    if protected:
                        for identity in identities(source, name, data, mode == "full",
                                                   inventory=report.get("inventory", {}), replacing=previous is not None,
                                                   legacy_edits=legacy_edits):
                            key = json.dumps(identity)
                            if name != "calls.jsonl" or identity[0] == "call":
                                if not seen.add(key):
                                    raise ValueError(f"{name}:{i}: duplicate ID {identity}")
                            if retained is not None:
                                # Tag incomplete rows only after duplicate detection. Keep one key per comment.
                                if missing_comment_text(source, identity, data):
                                    key = NO_COMMENT_TEXT + key
                                retained_batch.append(key)
                    if len(retained_batch) >= 1024:
                        retained.add_many(retained_batch)
                        retained_batch.clear()
                    if links:
                        for target in links.observe(name, data, line):
                            linked = archive.getinfo(target)
                            if source == "jira" and linked.file_size != data["diff"]["size"]:
                                raise ValueError(f"{name}:{i}: wrong diff size")
                    if name == "files.jsonl" and data.get("status") == "saved":
                        asset = archive.getinfo(data["archive_path"])
                        if asset.filename == "files.jsonl":
                            raise ValueError(f"{name}:{i}: invalid reference to the catalog")
                        if data.get("size") is not None and asset.file_size != data["size"]:
                            raise ValueError(f"{name}:{i}: wrong file size")
                        if files.add(asset.filename) and links and source == "mattermost" and asset.filename.startswith("files/"):
                            links.parent("call file", [data["file_id"], asset.filename], present=True)
                    if name == "issues.jsonl" and source == "jira":
                        for entry in (data.get("fields") or {}).get("attachment") or []:
                            if entry.get("archivePath"):
                                archive.getinfo(entry["archivePath"])
                    if name == "calls.jsonl":
                        for key in ("recordings", "transcriptions", "captions"):
                            for item in data.get(key, []):
                                if item.get("status") == "saved":
                                    archive.getinfo(item["archive_path"])
                                    if links:
                                        links.parent("call file", [item["file_id"], item["archive_path"]])
                    if source == "figma" and name.endswith(("renders.jsonl", "/fills.jsonl")):
                        if data.get("requested_path") and not data.get("error"):
                            archive.getinfo(data["requested_path"])
                    # A single Figma revision can occupy hundreds of MiB once parsed.
                    del data, line
        if links:
            if activities:
                for issue in activities.issues:
                    links.parent("issue", issue)
            links.check(totals, archive)
            if not report.get("catalogs"):
                raise ValueError("Missing archive catalog counts")
        check_resources(report, totals, archive)
        if "catalogs" in report:
            if totals.get("users.jsonl") != report["catalogs"]["users"]:
                raise ValueError("User catalog does not match the reported count")
            for name in archive.NameToInfo:
                if binary_key(source, name) and name not in files:
                    raise ValueError(f"{name}: missing from file catalog")
        if "catalogs" in report and len(files) != report["catalogs"]["files"]:
            raise ValueError("File catalog does not match the reported count")
        if links:
            counts = report["counts"]
            if len(files) != counts["files"] + counts.get("emoji_images", 0):
                raise ValueError("File count differs from report")
            if sum(archive.getinfo(name).file_size for name in files) != (
                    counts["file_bytes"] + counts.get("emoji_image_bytes", 0)):
                raise ValueError("File bytes differ from report")
        if previous:
            retained.add_many(retained_batch)
            if progress:
                progress.phase("checking previous IDs")
            protect_refresh(previous, archive, source, checkpoint, retained=retained, full=mode == "full",
                            report=report, sections=sections, activities=activities)
        return f"OK: {len(archive.filelist)} members, {records} JSONL rows. Export outcome: {report['outcome']}"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    try:
        print(verify(parser.parse_args().archive))
    except (OSError, EOFError, ValueError, BadZipFile, KeyError, TypeError, AttributeError,
            RuntimeError, zlib.error) as exc:
        parser.exit(1, f"Verification failed: {exc}\n")
