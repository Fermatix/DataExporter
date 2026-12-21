"""Optional, read-only enrichment of GitLab MRs and GitHub PRs linked from Jira."""
from __future__ import annotations

from collections import Counter
import hashlib
from http.client import HTTPException
import json
import os
import re
import shutil
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import Request

from jira_errors import ExportError
from shared.export_guard import segment
from shared.export_index import Index
from shared.export_run import download_file, download_key, history_reads, validate_download
from shared.export_stop import pause
from shared.export_support import archive_binary, prefetch
from shared.http_support import RETRYABLE_STATUSES, json_response


REVIEWS = "development/pull-requests.jsonl"
_HOSTS = {"github": "https://github.com", "gitlab": "https://gitlab.com"}
_PATHS = {
    "github": re.compile(r"([\w.-]+/[\w.-]+)/pull/([1-9]\d{0,18})(?:/(?:files|commits|checks))?", re.ASCII),
    "gitlab": re.compile(r"([\w.-]+(?:/[\w.-]+)*?)/(?:-/)?merge_requests/([1-9]\d{0,18})(?:/(?:diffs|commits|pipelines))?", re.ASCII),
}


def _site(value):
    if not isinstance(value, str) or re.search(r"[\x00-\x20\x7f\\]", value):
        raise ValueError
    url = urlsplit(value)
    if url.scheme != "https" or not url.hostname or url.username is not None or url.port == 0:
        raise ValueError
    return url.hostname, url.port or 443, url.path.rstrip("/")


def configure_reviews(client, transport):
    """Only explicitly configured hosts receive credentials. Never open a Jira-supplied URL."""
    for kind, default in _HOSTS.items():
        prefix = "JIRA_" + kind.upper()
        token = os.environ.get(prefix + "_TOKEN", "").strip()
        if not token:
            continue
        if not re.fullmatch(r"[!-~]+", token):
            raise ExportError(f"Invalid {prefix}_TOKEN")
        base = (os.environ.get(prefix + "_URL") or default).strip().rstrip("/")
        try:
            host, port, path = _site(base)
            if ("?" in base or "#" in base or not re.fullmatch(r"(/[\w.-]+)*", path, re.ASCII)
                    or any(p in (".", "..") for p in path.split("/"))):
                raise ValueError
        except ValueError:
            raise ExportError(f"Invalid {prefix}_URL: expected an HTTPS site URL") from None
        if kind == "github":
            api = "https://api.github.com" if (host, port, path) == ("github.com", 443, "") else base + "/api/v3"
            auth = ("Authorization", "Bearer " + token)
        else:
            api, auth = base + "/api/v4", ("PRIVATE-TOKEN", token)
        client.review_sources[kind] = Source(client, kind, base, api, auth, transport(api, client.timeout))


class Source:
    def __init__(self, client, kind, base, api, auth, opener):
        self.client, self.kind, self.base, self.api = client, kind, base, api
        self.auth, self.opener = auth, opener
        self.site = _site(base)
        self.cache_scope = (api, hashlib.sha256(auth[1].encode()).hexdigest())

    def match(self, link):
        try:
            host, port, path = _site(link)
        except ValueError:
            return
        prefix = self.site[2] + "/"
        if (host, port) != self.site[:2] or not path.startswith(prefix):
            return
        match = _PATHS[self.kind].fullmatch(path[len(prefix):])
        if not match:
            return
        repo, number = match.groups()
        if "/" not in repo or any(p in (".", "..", "-") for p in repo.split("/")):
            return
        if self.kind == "github":
            repo = repo.lower()
        marker = "pull" if self.kind == "github" else "-/merge_requests"
        return dict(url=f"{self.base}/{repo}/{marker}/{number}", provider=self.kind,
                    repository=repo, number=int(number))

    def request(self, path, transfer=None):
        client = self.client
        url = self.api + path
        accept = "application/json"
        if transfer:
            accept = "application/vnd.github.diff" if self.kind == "github" else "text/plain, */*"
        for attempt in range(client.retries + 1):
            headers = {"Accept": accept, "User-Agent": "DataExporter/1.0",
                       "Accept-Encoding": "identity" if transfer else "gzip"}
            if transfer:
                headers.update(transfer.headers(url))
            req = Request(url, headers=headers)
            req.add_unredirected_header(*self.auth)
            try:
                with client.network_slots, self.opener.open(req, timeout=client.timeout) as response:
                    if transfer:
                        return transfer.receive(response, url)
                    data, _ = json_response(response, client.progress)
                    return data, response.headers
            except HTTPError as exc:
                with exc:
                    if transfer:
                        transfer.check_status(exc.code)
                        if exc.code == 304 and transfer.conditional:
                            return transfer.receive(exc, url)
                    if exc.code not in RETRYABLE_STATUSES or attempt == client.retries:
                        raise ExportError(f"HTTP {exc.code}") from None
                    delay = client._retry_delay(exc.headers, attempt)
                    if exc.code == 429:
                        client.network_slots.cooldown(delay)
                        continue
            except (HTTPException, URLError, OSError):
                if attempt == client.retries:
                    raise ExportError("incomplete network read") from None
                delay = client._retry_delay(None, attempt)
            except ValueError:
                raise ExportError("invalid API response") from None
            pause(delay)

    def read(self, path):
        def network():
            data, headers = self.request(path)
            result = dict(data=data, next=headers.get("X-Next-Page"), total=headers.get("X-Total"),
                          more=bool(re.search(r'\brel="?next\b', headers.get("Link", ""))))
            return result, json.dumps(result, allow_nan=False, separators=(",", ":")).encode()

        checkpoint = self.client.checkpoint
        if checkpoint:
            return checkpoint.json(("reviews", self.cache_scope, path), network)
        return network()[0]

    def pages(self, path, rows, discussions=False):
        seen, notes = set(), set()
        page, total = 1, None
        while True:
            result = self.read(f"{path}?per_page=100&page={page}")
            batch = result["data"]
            if not isinstance(batch, list):
                raise ExportError("invalid comment page")
            for item in batch:
                _unique(item, seen)
                if discussions:
                    if not isinstance(item.get("notes"), list) or not item["notes"]:
                        raise ExportError("missing discussion notes")
                    for note in item["notes"]:
                        _unique(note, notes)
                rows.append(item)
            if result["total"] is not None:
                count = _count(result["total"])
                if count is None or total not in (None, count) or count < len(rows):
                    raise ExportError("invalid or changing total")
                total = count
            # Derive the next page locally, even when Link points off-site.
            following = result["next"]
            if following and following != str(page + 1):
                raise ExportError("invalid next page")
            more = following or result["more"]
            if not more and (following == "" or len(batch) < 100 or total == len(rows)):
                if total is not None and total != len(rows):
                    raise ExportError("incomplete pagination")
                return
            if not batch:
                raise ExportError("empty non-terminal page")
            page += 1


def _unique(item, seen):
    key = item.get("id") if isinstance(item, dict) else None
    if type(key) not in (str, int) or not key or str(key) in seen:
        raise ExportError("missing or duplicate record ID")
    seen.add(str(key))


def _count(value):
    if re.fullmatch(r"[0-9]{1,18}", str(value)):
        return int(value)


def _diff_stats(path, expected):
    """Scan raw bytes, including mode-only changes, renames and binary markers."""
    counts = Counter(files=0, additions=0, deletions=0)
    remaining_old = remaining_new = 0
    header_only = False
    with path.open("rb") as stream:
        start = True
        while chunk := stream.readline(65536):
            if start:
                if remaining_old or remaining_new:
                    prefix = chunk[:1]
                    if prefix == b"\\":  # "\ No newline at end of file"
                        pass
                    elif prefix in (b" ", b"+", b"-"):
                        remaining_old -= prefix != b"+"
                        remaining_new -= prefix != b"-"
                        counts["additions"] += prefix == b"+"
                        counts["deletions"] += prefix == b"-"
                    else:
                        raise ValueError("invalid diff hunk")
                    if min(remaining_old, remaining_new) < 0:
                        raise ValueError("invalid diff line counts")
                elif chunk.startswith(b"diff --git "):
                    if header_only:
                        raise ValueError("missing file diff")
                    counts["files"] += 1
                    header_only = True
                elif not counts["files"]:
                    raise ValueError("expected a Git diff")
                elif chunk.startswith(b"@@ "):
                    match = re.match(rb"@@ -\d+(?:,(\d{1,18}))? \+\d+(?:,(\d{1,18}))? @@", chunk)
                    if not match:
                        raise ValueError("invalid diff header")
                    remaining_old, remaining_new = map(int, match.groups(b"1"))
                    header_only = False
                elif chunk.startswith((b"old mode ", b"new file mode ", b"deleted file mode ",
                                       b"rename to ", b"copy to ", b"Binary files ", b"GIT binary patch")):
                    header_only = False
            start = chunk.endswith(b"\n")
    if header_only or remaining_old or remaining_new or not start:
        raise ValueError("truncated diff")
    if not counts["files"] and expected != 0:
        raise ValueError("unexpected empty diff")
    return counts


def _diff(source, path, row, meta, staging, gaps):
    github = source.kind == "github"
    expected = _count(meta.get("changed_files" if github else "changes_count"))
    url = row["url"]
    suffix = hashlib.sha256(url.encode()).hexdigest()[:16]
    repo = segment(row["repository"].split("/")[-1])
    name = f"development/diffs/{source.kind}/{repo}-{row['number']}-{suffix}.diff"
    target = staging / (suffix + ".diff")
    stats = {}

    def validate(local, size):
        stats.update(_diff_stats(local, expected))

    cache_key = ("review-diff", source.cache_scope, url, row.get("head_sha"))
    with validate_download(validate):
        size = download_file(source.client, cache_key, target,
                             lambda transfer: source.request(path, transfer))
    before = len(gaps)
    if expected is None:
        gaps.append("diff: exact changed file count unavailable")
    elif stats["files"] != expected:
        gaps.append(f"diff: received {stats['files']} of {expected} files")
    if github:
        for field in ("additions", "deletions"):
            if field in meta and stats[field] != meta[field]:
                gaps.append(f"diff: {field} differ from GitHub")
    partial = len(gaps) > before
    if partial and source.client.checkpoint:
        # Keep the staged hard link, but never replay a limited diff as a finished download.
        source.client.checkpoint.forget_file(download_key(cache_key))
    row["diff"] = dict(archive_path=name, size=size, **stats, status="partial" if partial else "saved")
    return target


def _fetch(source, row, staging):
    repo, number = row["repository"], row["number"]
    github = source.kind == "github"
    if github:
        path = f"/repos/{repo}/pulls/{number}"
        collections = {"comments": f"/repos/{repo}/issues/{number}/comments",
                       "reviews": path + "/reviews", "review_comments": path + "/comments"}
    else:
        path = f"/projects/{quote(repo, safe='')}/merge_requests/{number}"
        collections = {"discussions": path + "/discussions"}
    gaps = []
    target = None
    with history_reads() as reads:
        try:
            meta = source.read(path)["data"]
            if not isinstance(meta, dict) or meta.get("number" if github else "iid") != number:
                raise ExportError("wrong or missing request number")
            head = meta.get("head") if github else meta.get("diff_refs")
            head = head if isinstance(head, dict) else {}
            row["head_sha"] = head.get("sha" if github else "head_sha") or meta.get("sha")
            row["description"] = meta.get("body" if github else "description")
            for key in ("title", "state", "created_at", "updated_at", "merged_at", "closed_at",
                        "diff_refs", "user" if github else "author"):
                if key in meta:
                    row[key] = meta[key]
        except (ExportError, ValueError) as exc:
            gaps.append(f"metadata: {exc}")
            meta = {}

        for field, route in collections.items():
            rows = row[field] = []
            try:
                source.pages(route, rows, discussions=field == "discussions")
                if field == "discussions":
                    observed = sum(not n.get("system") for d in rows for n in d["notes"])
                    expected = meta.get("user_notes_count")
                    messages = (n for d in rows for n in d["notes"] if not n.get("system"))
                else:
                    observed = len(rows)
                    expected = meta.get(field) if field != "reviews" else None
                    messages = rows if field != "reviews" else ()  # Approvals need not have text.
                missing = sum(not isinstance(m.get("body"), str) or not m["body"] for m in messages)
                if missing:
                    gaps.append(f"{field}: missing body in {missing} messages")
                if expected is not None and observed != expected:
                    gaps.append(f"{field}: received {observed}, expected {expected}")
            except (ExportError, ValueError) as exc:
                gaps.append(f"{field}: {exc}")
        try:
            target = _diff(source, path if github else path + "/raw_diffs", row, meta, staging, gaps)
        except (ExportError, ValueError) as exc:
            gaps.append(f"diff: {exc}")
        if gaps and reads:
            source.client.checkpoint.forget_reads(reads)
    if gaps:
        row["gaps"] = gaps
    return row, target


class Reviews:
    """Collect relationships in Jira order, then read each distinct request once."""
    def __init__(self, client):
        self.client = client
        self.requests = Index()

    def collect(self, issue, links, inventory):
        for url, provider in links:
            for source in self.client.review_sources.values():
                match = source.match(url)
                if match:
                    key = match["url"]
                    record = self.requests.get(key, dict(match, issues=[]))
                    if issue not in record["issues"]:
                        record["issues"].append(issue)
                        self.requests[key] = record
                    break
            else:
                if provider is not None:
                    inventory[f"{REVIEWS}#{issue}/unmatched"] = dict(
                        status="skipped", count=0, reason="Missing PR/MR URL or unconfigured repository host")

    def fetch(self, request, staging):
        row, target = _fetch(self.client.review_sources[request["provider"]], request.copy(), staging)
        # Bound worker memory even for very long discussions waiting for the ZIP writer.
        local = staging / (hashlib.sha256(row["url"].encode()).hexdigest() + ".jsonl")
        with local.open("w", encoding="utf-8") as out:
            json.dump(row, out, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            out.write("\n")
        count = (sum(len(d["notes"]) for d in row.get("discussions", ()))
                 + sum(len(row.get(k, ())) for k in ("reviews", "comments", "review_comments")))
        entry = dict(status="complete", count=count)
        if row.get("gaps"):
            entry.update(status="partial", reason="; ".join(row["gaps"]))
        return local, target, row.get("diff"), row["url"], entry

    def write(self, archive, staging, report, inventory, workers):
        counts = report.data["counts"]
        counts.update(pull_requests=len(self.requests), review_entries=0, diffs=0, diff_bytes=0)
        if not self.requests:
            return
        if self.client.progress:
            self.client.progress.items("pull requests", len(self.requests))
        combined = staging / "pull-requests.jsonl"
        with combined.open("wb") as out, prefetch(
                lambda req: self.fetch(req, staging), self.requests.values(), workers) as results:
            for local, target, diff, url, entry in results:
                if target:
                    name = diff["archive_path"]
                    archive_binary(archive, target, name, self.client.checkpoint)
                    target.unlink()
                    report.catalogs.file(name, url, url)
                    counts["files"] += 1
                    counts["file_bytes"] += diff["size"]
                    counts["diffs"] += 1
                    counts["diff_bytes"] += diff["size"]
                with local.open("rb") as src:
                    shutil.copyfileobj(src, out, 256 * 1024)
                local.unlink()
                inventory[f"{REVIEWS}#{url}"] = entry
                counts["review_entries"] += entry["count"]
                if self.client.progress:
                    self.client.progress.advance(objects=1, steps=1)
        archive.write(combined, REVIEWS)
