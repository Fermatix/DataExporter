#!/usr/bin/env python3
"""Read-only, permission-scoped YouTrack REST export."""
from __future__ import annotations

import hashlib
import json
from contextlib import closing, nullcontext
from http.client import IncompleteRead
import sys
from concurrent.futures import FIRST_COMPLETED, wait
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.export_guard import missing_comment_text
from shared.export_index import EncodedRow, GroupedRows, IdSet, Index
from shared.export_run import ItemProgress, checked_pages, downloaded, history_reads, checked_download
from shared.export_support import WorkPool
from shared.http_support import TruncatedJSON, _SIGNED_LINK
from shared.service_export import ApiError, InvalidDownload, discovery_request, field_recovery, read_object, run_cli, segment
if __package__:
    from .yt_schema import Catalog, ReadPlan, narrow_fields, selections
else:
    from yt_schema import Catalog, ReadPlan, narrow_fields, selections


BUNDLES = "admin/customFieldSettings/bundles/"
CUSTOM_FIELDS = "admin/customFieldSettings/customFields"
PROJECTS = "admin/projects"
ROOTS = (
    PROJECTS, "issues", "articles", "workItems", "agiles", "users", "groups", "roles", "assignedRoles",
    "permissions", "admin/organizations", "issueLinkTypes", "savedQueries", "tags",
    CUSTOM_FIELDS, "admin/customFieldSettings/types",
    *(BUNDLES + name for name in ("build", "enum", "ownedField", "state", "user", "version")),
    "admin/timeTrackingSettings", "admin/timeTrackingSettings/workTimeSettings",
    "admin/timeTrackingSettings/workItemTypes",
    *("admin/globalSettings/" + name for name in
      ("appearanceSettings", "localeSettings", "notificationSettings", "restSettings", "systemSettings")),
)
CHILDREN = {
    "issues": ("attachments", "comments", "customFields", "links", "sprints", "tags",
               "timeTracking", "timeTracking/workItems", "vcsChanges"),
    "articles": ("attachments", "comments", "childArticles", "tags"),
    PROJECTS: ("articles", "issues", "customFields", "team", "team/groups", "team/ownUsers", "team/users",
               "timeTrackingSettings", "timeTrackingSettings/workItemTypes"),
    "agiles": ("sprints",), "groups": ("ownUsers", "subGroups", "users"),
    CUSTOM_FIELDS: ("fieldDefaults", "instances"),
    **{BUNDLES + n: ("values",) for n in ("build", "enum", "ownedField", "state", "version")},
    BUNDLES + "user": ("aggregatedUsers", "individuals", "groups"),
}
SCHEMA_TIMEOUT = 15
CHILD_ERRORS = (500, 502, 503, 504)
# Request only IDs alongside the normal projection. A nonempty nested list can
# be truncated by YouTrack, so it never substitutes for the paginated reader.
EMPTY_HINTS = {
    "issues": ("attachments", "comments", "tags", "links", "customFields"),
    "issues/{id}/comments": ("reactions",),
    "issues/{id}/links": ("issues",),
    "issues/{id}/timeTracking": ("workItems",),
}
TEMPLATES = set(ROOTS) | {
    PROJECTS + "/{id}", "activitiesPage", "issues/{id}/activitiesPage",
    "issues/{id}/links/{issueLinkId}/issues", "issues/{id}/comments/{issueCommentId}/reactions",
    "articles/{id}/comments/{articleCommentId}/reactions",
    *(f"{root}/{{id}}/{child}" for root, children in CHILDREN.items() for child in children),
}
# /activitiesPage requires explicit ActivityCategory IDs, even without a filter.
ISSUE_CATEGORIES = (
    "AttachmentsCategory", "AttachmentRenameCategory", "AttachmentRecognizedTextCategory",
    "AttachmentVisibilityCategory", "CommentsCategory",
    "CommentAttachmentsCategory", "CommentVisibilityCategory", "CommentTextCategory",
    "CustomFieldCategory", "DescriptionCategory", "IssueCreatedCategory",
    "IssueResolvedCategory", "LinksCategory", "ProjectCategory", "SprintCategory",
    "SummaryCategory", "TagsCategory", "VcsChangeCategory", "IssueVisibilityCategory",
    "VotersCategory", "TotalVotesCategory", "VcsChangeStateCategory", "PullRequestChangeCategory",
)
# Show version history uses this per-article feed even on installations whose
# published OpenAPI omits it. "Description", not "Content", is the body field.
ARTICLE_REVISION_CATEGORIES = ("ArticleDescriptionCategory", "ArticleSummaryCategory", "ArticleCreatedCategory")
ARTICLE_REVISION_FIELDS = "id,timestamp,author(id,login,name),category(id),field(id,name),targetMember,added,removed"
ARTICLE_CATEGORIES = ("ArticleCommentAttachmentsCategory", "ArticleTagsCategory")


def _blank_article(detail):
    # YouTrack represents a blank body as an explicit null. A reduced projection
    # or a missing key in the individual response cannot confirm a blank article.
    return ("content" in detail and detail["content"] is None
            and isinstance(detail.get("summary"), str) and bool(detail["summary"].strip())
            and type(detail.get("updated")) is int)


def _revision_readable(event, category):
    if category == "ArticleCreatedCategory":
        return True
    if category not in ARTICLE_REVISION_CATEGORIES or "added" not in event or "removed" not in event:
        return False
    added, removed = event["added"], event["removed"]
    if category == "ArticleDescriptionCategory" and (added is None or removed is None):
        # First text added to a blank page, or all text removed. Two nulls
        # provide no readable side of the edit, so keep that warning.
        return isinstance(added, str) or isinstance(removed, str)
    return isinstance(added, str) and isinstance(removed, str)


def identifier(row):
    value = row.get("id")
    if not isinstance(value, str) or not value or value in {".", ".."}:
        raise ValueError("Missing or invalid YouTrack resource ID")
    return value


def objects(value, path):
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ValueError(f"Expected an array of objects from {path}")
    return value


def _child_ids(items):
    return {item["id"] for item in items if isinstance(item, dict)
            and isinstance(item.get("id"), str) and item["id"]}


class _HintedRow(dict):
    """Hints belong to the traversal, never to the serialized service record."""
    __slots__ = ("empty", "child_ids")

    def __init__(self, row, names):
        super().__init__(row)
        self.empty, self.child_ids = set(), {}
        for name in names:
            items = self.pop(name, None)
            if items == []:
                self.empty.add(name)
            elif isinstance(items, list) and name != "reactions":
                # The embedded list is a lower bound, never a substitute for paging.
                self.child_ids[name] = _child_ids(items)


@field_recovery()
def _read_fields(api, path, fields, params, note, member=None, *, activity_page=None, compatibility=None,
                 hints=None, on_omission=None):
    """Read one consistent response. Never use probe rows as archive data."""
    def recoverable(exc):
        return (isinstance(exc, TruncatedJSON) or exc.status == 500 or
                (compatibility is not None and exc.status in (400, 422)))

    def fetch(projection, target=None):
        if activity_page is not None:
            projection = f"activities({projection}),afterCursor,hasAfter"
        # A resume checkpoint is keyed by the exact URL, including parameter order.
        return read_object(api, target, "api/" + path, {"fields": projection, **params})

    # Older checkpoints already have the full child pages, without optional
    # nested ID hints. Replay those pages and walk their children as usual.
    if (hints and path.startswith("issues/") and hasattr(type(api), "has_cached_page")
            and api.has_cached_page("api/" + path, {"fields": fields, **params})):
        hints = None
    if hints:
        names = tuple(hints)
        try:
            data = fetch(",".join([fields, *(f"{name}(id)" for name in names)]))
        except (ApiError, TruncatedJSON) as exc:
            if isinstance(exc, ApiError) and exc.status not in (400, 403, 413, 414, 422, 500):
                raise
            # Only a rejected projection disables the optimization for the
            # route. Timeouts, truncation and 500s can be specific to one page.
            if isinstance(exc, ApiError) and exc.status in (400, 403, 414, 422):
                hints.clear()
        else:
            def strip(row):
                return _HintedRow(row, names) if isinstance(row, dict) else row
            return list(map(strip, data)) if isinstance(data, list) else strip(data)

    try:
        return fetch(fields, member)
    except (ApiError, TruncatedJSON) as exc:
        if not recoverable(exc):
            raise
        reason = f"HTTP {exc.status}" if isinstance(exc, ApiError) else "truncated JSON"
        failure = exc

    incompatible = getattr(failure, "status", None) in (400, 422)

    def finish(projection, omitted):
        result = fetch(projection, member)
        # A multi-field reduction could hide healthy fields on another page.
        if incompatible and len(omitted) == 1:
            compatibility[fields] = projection, omitted
        if omitted and note is not None:
            location = path
            if activity_page is not None:
                location += f" on page {activity_page}"
            elif "$skip" in params:
                location += f" at offset {params['$skip']}"
            message = f"{location}: omitted {', '.join(omitted)} after {reason}"
            note(message)
            if on_omission:
                rows = result.get("activities") if activity_page is not None and isinstance(result, dict) else result
                if rows:
                    on_omission(location, message, omitted, rows if isinstance(rows, list) else [rows])
        return result

    failed = object()

    def attempt(projection, omitted=None):
        try:
            return fetch(projection) if omitted is None else finish(projection, omitted)
        except (ApiError, TruncatedJSON) as exc:
            if not recoverable(exc):
                raise
            return failed

    parts = list(selections(fields))
    # A different installation may reject newer fields. Reuse a working reduction
    # only after the full projection fails again, never on a healthy endpoint.
    if incompatible and fields in compatibility:
        result = attempt(*compatibility[fields])
        if result is not failed:
            return result
    # A cut-off project response still gets a full retry, including ID-only pages.
    retrying = getattr(getattr(api, "checkpoint", None), "retrying", False)
    known_failure = incompatible or (isinstance(failure, ApiError) and "startingNumber" in parts)
    if not known_failure and getattr(api, "retries", 1) and not retrying:
        result = attempt(fields, [])
        if result is not failed:
            return result
    if "id" not in parts or len(parts) == 1:
        raise failure
    if not incompatible and "startingNumber" in parts:
        reduced = ",".join(p for p in parts if p != "startingNumber")
        result = attempt(reduced, ["startingNumber"])
        if result is not failed:
            return result

    # Avoid a full diagnosis on every page containing a pull request.
    for part in parts:
        if part.startswith("pullRequest("):
            children = list(selections(part[len("pullRequest("):-1]))
            if "userNotFoundReason" in children and len(children) > 1:
                children.remove("userNotFoundReason")
                reduced = f"pullRequest({','.join(children)})"
                result = attempt(",".join(reduced if p == part else p for p in parts),
                                 ["pullRequest.userNotFoundReason"])
                if result is not failed:
                    return result

    probes = 0

    def accepts(projection):
        nonlocal probes
        probes += 1
        if probes > 64:
            raise failure
        return attempt(projection) is not failed

    # A server that cannot return IDs has not established a field-specific error.
    fetch("id")
    projection, omitted = narrow_fields(fields, accepts)
    if set(omitted) & {"id", "summary", "description", "content", "text", "added", "removed", "target",
                        "timestamp", "category", "pullRequest", "attachments", "url", "value"}:
        raise failure
    return finish(projection, omitted)


def _incomplete_child(path, row):
    if path.endswith("/comments"):
        if missing_comment_text("youtrack", row):
            return True
        files = row.get("attachments") or ()
    else:
        files = (row,)
    return any(not isinstance(item, dict) or not item.get("url") for item in files)


@checked_pages(ValueError, KeyError, TypeError)
def pages(api, path, fields, note, *, compatibility=None, hints=None, on_omission=None, reads=None):
    skip = 0
    seen = IdSet()
    first_permissions = None
    check_content = path.endswith(("/comments", "/attachments")) and getattr(api, "checkpoint", None)
    while True:
        params = {"$top": 100, "$skip": skip}
        if path == "issues":
            # The default order is "updated desc", so an edit during the export moves rows
            # between pages. Creation order is stable while paging by offset.
            params["query"] = "sort by: created asc"
        with history_reads() if check_content or reads is not None else nullcontext() as page_reads:
            response = _read_fields(api, path, fields, params, note, compatibility=compatibility, hints=hints,
                                    on_omission=on_omission)
        batch = objects(response, path)
        if reads is not None:
            reads.update(page_reads)
        # Evict before yielding: a stop during an attachment download must not
        # make a truncated page authoritative for the next run.
        if check_content and page_reads and any(_incomplete_child(path, row) for row in batch):
            api.checkpoint.forget_reads(page_reads)
        if not batch:
            return
        # Some YouTrack versions advertise paging for permissions but return
        # the entire directory even for a one-row request past its end.
        if path == "permissions":
            if not skip and 1 < len(batch) < params["$top"]:
                first_permissions = batch
            elif (skip == len(batch) == len(seen) and batch == first_permissions
                  and _read_fields(api, path, fields, {"$top": 1, "$skip": skip + 1}, note,
                                   compatibility=compatibility) == batch):
                note(f"permissions: server ignored $skip and $top; kept {skip} unique permissions once")
                return
        fresh = 0
        for row in batch:
            # Reject unusable IDs inside the tracked page read, before the
            # caller consumes the row and loses its checkpoint association.
            key = identifier(row) if path in CHILDREN or path == "permissions" or (
                path.startswith(PROJECTS + "/") and path.endswith(("/issues", "/articles"))
            ) else row.get("id")
            if key is not None and not seen.add(key):
                note(f"{path}: {key} appeared twice while paging (edited during the export); kept the first copy")
                continue
            fresh += 1
            yield row
        if not fresh:
            raise ValueError(f"Pagination of {path} repeated a full page without new IDs; retry on a stable instance")
        # The server can enforce a smaller page size than requested.
        skip += len(batch)


@checked_pages(ValueError, KeyError, TypeError)
def history(api, path, fields, categories, note=None, *, compatibility=None, on_omission=None, encoded=False):
    params = {"categories": ",".join(categories), "reverse": "false", "$top": 100}
    seen = IdSet()
    events = {}
    number = 1

    def encode(event):
        return json.dumps(event, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)

    def digest(line):
        return hashlib.sha256(line.encode()).hexdigest()

    while True:
        page = _read_fields(api, path, fields, params, note, activity_page=number, compatibility=compatibility,
                            on_omission=on_omission)
        if not isinstance(page, dict) or not isinstance(page.get("activities"), list):
            raise ValueError(f"Expected an activities page from {path}")
        # Compare short histories directly, holding at most one previous page.
        # Long feeds spill fingerprints, reusing the JSONL encoding for site events.
        if isinstance(events, dict) and page.get("hasAfter") and (encoded or number > 1):
            previous_page, events = events, Index()
            for key, event in previous_page.items():
                events[key] = digest(encode(event))
            del previous_page
        for event in objects(page["activities"], path):
            key = identifier(event)
            if isinstance(events, dict):
                if key not in events:
                    events[key] = event
                    yield event
                    continue
                value = event
            else:
                line = encode(event)
                value = digest(line)
                if events.insert(key, value):
                    yield EncodedRow(event, line) if encoded else event
                    continue
            if events[key] != value:
                raise ValueError(f"Conflicting activity {key} in {path}")
        if page.get("hasAfter") is False:
            return
        cursor = page.get("afterCursor")
        if page.get("hasAfter") is not True or not isinstance(cursor, str) or not cursor or cursor in seen:
            raise ValueError(f"Invalid or repeated activity cursor for {path}")
        seen.add(cursor)
        params["cursor"] = cursor
        number += 1


def download_source(base_url, url):
    """Return a service-relative path (including signature) or an explicit HTTPS URL."""
    base, src = urlsplit(base_url), urlsplit(url)
    if src.username is not None or src.password is not None or src.fragment or "\\" in url:
        raise ValueError("Invalid attachment URL")
    if src.scheme or src.netloc:
        def origin(parts):
            return parts.scheme, parts.hostname, parts.port or (443 if parts.scheme == "https" else 80)
        if src.scheme not in {"https", "http"} or not src.hostname:
            raise ValueError("Invalid absolute attachment URL")
        if origin(base) != origin(src):
            if src.scheme != "https":
                raise ValueError("External attachment requires HTTPS")
            return True, url
    context = base.path.rstrip("/") + "/"
    path = src.path
    if path.startswith(context):
        path = path[len(context):]
    elif not src.netloc and path.startswith("/api/files/"):
        path = path[1:]  # Some installations return a product-relative URL.
    elif src.netloc or path.startswith("/"):
        raise ValueError("Attachment outside configured YouTrack path")
    if not path or path.startswith("/") or any(p in {".", ".."} for p in unquote(path).split("/")):
        raise ValueError("Invalid attachment path")
    return False, path + ("?" + src.query if src.query else "")


def attachment_version(record, source):
    """Only the local, original file can be identified independently of its signature."""
    updated, size = record.get("updated"), record.get("size")
    if type(updated) is not int or updated <= 0 or type(size) is not int or size < 0:
        return None
    parts = urlsplit(source)
    if parts.path != "api/files/" + quote(identifier(record), safe="") or parts.scheme or parts.netloc:
        return None
    params = parts.query.split("&")
    if (len(params) == 2 and f"updated={updated}" in params
            and any(p.startswith("sign=") and p[5:] for p in params)):
        return updated, size
    return None


class Export:
    def __init__(self, api, out, catalog, quick=False, *, fallback=False):
        self.quick = quick
        self.compatibility = {} if fallback else None
        self.bundled_fields = {}
        self.hints = {route: list(names) for route, names in EMPTY_HINTS.items()}
        self.pool = None
        self.membership = {"issues": Index(), "articles": Index()}
        self.blank_articles = Index()
        self.projects = IdSet()
        self.issue_index_complete = True
        self.events = None
        self.api, self.out, self.catalog = api, out, catalog

    def available(self, template):
        return self.catalog.supports(template)

    def compatibility_for(self, template):
        return self.bundled_fields if template in getattr(self.catalog, "supplemental", {}) else self.compatibility

    def omissions(self, member, owner=None):
        # A reduced projection applies only to the rows on that page, not to
        # healthy neighbours in the same JSONL. It is not a failed collection.
        def record(location, message, fields, rows):
            ids = [str(row["id"]) for row in rows if isinstance(row, dict) and row.get("id") is not None]
            self.out.gap(member + "#fields/" + segment(location), kind="jsonl", scope=location, reason=message,
                         projection=dict(fields=fields, ids=ids, owner=owner))
        return record

    def child_rows(self, member, feed, scope):
        """Isolate supplementary reads. Authentication and local storage errors remain fatal."""
        try:
            yield from self.out.optional_rows(member, feed, scope=scope, extra=CHILD_ERRORS)
        except (ConnectionError, TimeoutError, IncompleteRead) as exc:
            self.out.gap(member, kind="jsonl", scope=scope, reason=f"Interrupted response: {type(exc).__name__}",
                         retryable=True)

    def project_objects(self, root, fields):
        # All project readers have finished before either global collection starts.
        def individual(key):
            path = f"{root}/" + quote(key, safe="")
            route = "api/" + path
            member = f"{root}.jsonl#" + segment(key)
            def fetch():
                with history_reads() as reads:
                    row = _read_fields(self.api, path, fields, {}, self.out.note, compatibility=self.compatibility,
                                       on_omission=self.omissions(root + ".jsonl"))
                valid = isinstance(row, dict) and row.get("id") == key
                if valid and root == "articles" and _blank_article(row):
                    self.blank_articles[key] = list(reads)
                elif reads and (not valid or root == "articles" and not isinstance(row.get("content"), str)):
                    self.api.checkpoint.forget_reads(reads)
                if not valid:
                    self.out.gap(member, kind="jsonl", scope=route, reason="Missing or mismatched object ID")
                    return
                yield row
            return next(self.child_rows(member, fetch(), route), None)

        listed = IdSet()
        interrupted = None
        try:
            for row in pages(self.api, root, fields, self.out.note, compatibility=self.compatibility,
                             hints=self.hints.get(root), on_omission=self.omissions(root + ".jsonl")):
                key = identifier(row)
                listed.add(key)
                if root == "articles" and not isinstance(row.get("content"), str):
                    detail = individual(key)
                    if detail:
                        row = {**row, **detail}
                yield row
        except ApiError as exc:
            if exc.status not in self.out.optional:
                raise
            interrupted = exc

        recovered = 0
        missing = (key for key in self.membership[root] if key not in listed)
        # A recovered object can include a whole article. Consume the ordered,
        # bounded results directly, without materializing the missing ID list.
        recovered_rows = self.pool.ordered(individual, missing) if self.pool else map(individual, missing)
        for row in recovered_rows:
            if row:
                recovered += 1
                yield row
        if recovered:
            self.out.note(f"Recovered {recovered} {root} from project membership missing in the global list.")
        if interrupted:
            # Archive.rows records the partial search even if every known ID was recovered.
            raise interrupted

    def checked_children(self, fetch, member, path, expected, required):
        """Recover missing IDs locally; never restart the whole export for a stale count."""
        seen = IdSet()
        missing = set(required)
        saved_live = 0
        for _ in range(2):
            received = read_live = 0
            reads = set()
            for item in fetch(reads):
                received += 1
                key = identifier(item)
                missing.discard(key)
                # commentsCount excludes deleted comments. Keep their rows and
                # IDs in the archive and still require all parent-listed IDs.
                live = item.get("deleted") is not True
                read_live += live
                if seen.add(key):
                    saved_live += live
                    yield item
            counts_match = received == len(seen) and read_live == saved_live == expected
            if not missing and (expected is None or counts_match):
                return
            if reads:
                self.api.checkpoint.forget_reads(reads)
            if not missing and expected is not None and saved_live > expected:
                break
        reason = (f"Missing {len(missing)} IDs listed by parent, including {min(missing)}" if missing else
                  f"commentsCount mismatch: expected {expected}, last read {read_live}, saved {saved_live} "
                  f"(excluding {len(seen) - saved_live} deleted)")
        self.out.gap(member, kind="jsonl", scope=path, reason=reason)

    def read(self, template, path, member, visit=None, *, expected_comments=None, required_ids=()):
        if not self.available(template):
            self.out.gap(member + ".jsonl", kind="jsonl", scope=path, reason="No available API projection")
            return
        fields, collection = self.catalog.response(template)
        compatibility = self.compatibility_for(template)
        if template in {"issues/{id}/links/{issueLinkId}/issues", "articles/{id}/childArticles",
                        "issues/{id}/sprints", "admin/projects/{id}/issues", "admin/projects/{id}/articles"}:
            # Membership edges have full records in their own inventories.
            fields = "id,$type"

        def rows():
            if template in self.membership:
                records = self.project_objects(template, fields)
            elif collection:
                def fetch(reads=None):
                    return pages(self.api, path, fields, self.out.note, compatibility=compatibility,
                                 hints=self.hints.get(template), on_omission=self.omissions(member + ".jsonl"),
                                 reads=reads)
                expected = expected_comments if type(expected_comments) is int and expected_comments >= 0 else None
                if expected is not None or required_ids:
                    records = self.checked_children(fetch, member + ".jsonl", path, expected, required_ids)
                else:
                    records = fetch()
            else:
                with history_reads() as reads:
                    record = _read_fields(self.api, path, fields, {}, self.out.note, member + ".jsonl",
                                          compatibility=compatibility, hints=self.hints.get(template),
                                          on_omission=self.omissions(member + ".jsonl"))
                if not isinstance(record, dict):
                    raise ValueError(f"Expected an object from {path}")
                if template == PROJECTS + "/{id}" and record.get("id") != unquote(path.rsplit("/", 1)[1]):
                    if reads:
                        self.api.checkpoint.forget_reads(reads)
                    self.out.gap(member + ".jsonl", kind="jsonl", scope=path,
                                 reason="Missing or mismatched project ID", retryable=True)
                    return
                records = (record,)
            for record in records:
                if visit is not None:
                    visit(record)
                yield record
        if template == "users":
            for user in self.child_rows("users.jsonl#directory", rows(), path):
                self.out.catalogs.observe("users.jsonl", user)
        else:
            feed = rows()
            if template not in (PROJECTS, "issues", "articles"):
                feed = self.child_rows(member + ".jsonl", feed, path)
            self.out.rows(member + ".jsonl", feed, scope=path)

    def activities(self, template, path, member, categories):
        if self.available(template):
            fields, _ = self.catalog.response(template)
            feed = history(self.api, path, fields, categories, self.out.note, encoded=True,
                           compatibility=self.compatibility_for(template), on_omission=self.omissions(member + ".jsonl"))
            self.out.rows(member + ".jsonl", self.child_rows(member + ".jsonl", feed, path), scope=path)

    def article_revisions(self, path, directory):
        member = directory + "/history.jsonl"
        last_has_text = False
        def events():
            nonlocal last_has_text
            try:
                for event in history(self.api, path + "/activitiesPage", ARTICLE_REVISION_FIELDS,
                                     ARTICLE_REVISION_CATEGORIES, self.out.note, on_omission=self.omissions(member)):
                    yield event
                    category = (event.get("category") or {}).get("id")
                    if category == "ArticleDescriptionCategory" and "added" in event:
                        last_has_text = bool(event["added"])
                    if not _revision_readable(event, category):
                        self.out.gap(member, kind="jsonl", scope=path,
                                     reason="An event lacks the requested category or readable revision text")
            except ApiError as exc:
                if exc.status not in (401, 500, 502, 503, 504):
                    raise  # Archive.rows already records 403, 404 and other optional statuses.
                self.out.gap(member, kind="jsonl", scope=path, status=exc.status,
                             reason=f"Article history request failed: HTTP {exc.status}")
            except (ConnectionError, TimeoutError, IncompleteRead) as exc:
                self.out.gap(member, kind="jsonl", scope=path, retryable=True,
                             reason=f"Interrupted article history: {type(exc).__name__}")
            except ValueError as exc:
                self.out.gap(member, kind="jsonl", scope=path, reason=str(exc))
        with self.out.history(member) as reads:
            self.out.rows(member, events(), scope=path)
        return last_has_text, reads

    def article_observation(self, path, directory, row):
        last_has_text, history_keys = self.article_revisions(path, directory)
        member = directory + "/observation.jsonl"
        content = row.get("content")
        observation = {k: row[k] for k in ("id", "idReadable", "summary", "content", "created",
                                            "updated", "updatedBy", "project") if k in row}
        observation.update(observed_in_run_started_utc=self.out.started,
                           history_kind="export_observation",
                           content_sha256=(hashlib.sha256(content.encode("utf-8")).hexdigest()
                                           if isinstance(content, str) else None))
        self.out.record(member, observation, scope=path)
        if isinstance(content, str):
            return
        detail_keys = self.blank_articles.get(row["id"])
        if detail_keys is None:
            reason = "Article returned without readable text after individual lookup"
        elif last_has_text:
            reason = "Blank article contradicts the last recorded body edit"
            if history_keys or detail_keys:
                self.api.checkpoint.forget_reads(history_keys.union(detail_keys))
        else:
            return
        self.out.gap(member, kind="jsonl", scope=path, reason=reason)

    def attachment(self, record, directory, saved, no_url, attempted=None):
        key = identifier(record)
        if key in saved:
            return
        prefix = f"{directory}/files/{segment(key)}"
        url = record.get("url")
        if not url:
            no_url.add(key)
            return
        try:
            external, source = download_source(self.api.base_url, url)
        except ValueError as exc:
            no_url.add(key)
            self.out.note(f"{prefix}: {exc}")
            return

        def validate(target, count):
            if type(record.get("size")) is int and count != record["size"]:
                raise InvalidDownload(f"Attachment size mismatch at {prefix}: expected {record['size']}, got {count}")

        def fetch(target):
            download = self.api.external_download if external else self.api.download
            version = None if external else attachment_version(record, source)
            try:
                return checked_download(lambda dest: download(source, dest), target, validate, version=version)
            except (ConnectionError, TimeoutError, IncompleteRead) as exc:
                raise InvalidDownload(f"Interrupted attachment: {type(exc).__name__}") from exc
            except InvalidDownload:
                raise
            except ValueError as exc:
                raise InvalidDownload(f"Invalid attachment response at {prefix}") from exc

        member = prefix + "/" + segment(record.get("name") or "attachment")
        if attempted is not None:
            member, urls = attempted.setdefault(key, (member, set()))
            if url in urls:
                return
            urls.add(url)
        # A later comment can supply a different signed URL for this attachment.
        self.out.file(member, fetch, scope=directory, retry=True, direct=True, recoverable=CHILD_ERRORS)
        if self.out.resources[member]["status"] == "saved":
            saved.add(key)

    def refresh_links(self, path, directory, failed, comment_files, attempted, saved, no_url):
        # A link can exist only on a comment. Scan each affected feed at most
        # once, and stop as soon as the missing downloads are recovered.
        pending = failed.keys() - saved
        if not pending:
            return
        checkpoint = getattr(self.api, "checkpoint", None)

        def metadata(route, fields):
            try:
                yield from pages(self.api, route, fields, self.out.note)
            except ApiError as exc:
                if exc.status not in self.out.optional and exc.status not in CHILD_ERRORS:
                    raise
            except (ConnectionError, TimeoutError, IncompleteRead, ValueError, KeyError, TypeError, AttributeError) as exc:
                # Only the optional lookup is isolated. The original download
                # gap stays in the report; local I/O and login failures propagate.
                self.out.note(f"{route}: could not refresh attachment links ({type(exc).__name__})")

        def recover(item, comment=None):
            if not isinstance(item, dict):
                return
            key = item.get("id")
            if not isinstance(key, str) or key not in pending or not isinstance(item.get("url"), str) or not item["url"]:
                return
            if comment is not None and comment not in comment_files.get(key, ()):
                return
            if failed[key] is not None and failed[key] != item.get("size"):
                return
            self.attachment(item, directory, saved, no_url, attempted)
            if key in saved:
                pending.remove(key)

        with checkpoint.live() if checkpoint else nullcontext():
            for item in metadata(path + "/attachments", "id,url,size,updated"):
                recover(item)
                if not pending:
                    return
            pending.intersection_update(comment_files)
            if pending:
                for comment in metadata(path + "/comments", "id,attachments(id,url,size,updated)"):
                    if not isinstance(comment.get("id"), str) or not isinstance(comment.get("attachments"), list):
                        continue
                    for item in comment["attachments"]:
                        recover(item, comment["id"])
                    if not pending:
                        return

    def details(self, root, row):
        key = identifier(row)
        path = root + "/" + quote(key, safe="")
        directory = ("projects" if root == PROJECTS else root) + "/" + segment(key)
        template = root + "/{id}"
        saved, no_url, attempted = set(), set(), {}

        if root == PROJECTS:
            self.projects.add(key)
            def project_section(child):
                if child == "settings":
                    self.read(template, path, directory + "/settings")
                    return
                def remember(item):
                    self.membership[child][identifier(item)] = key
                self.read(template + "/" + child, path + "/" + child, directory + "/" + child,
                          remember if child in self.membership else None)
                if child == "issues":
                    listing = self.out.resources.get(directory + "/issues.jsonl")
                    if not listing or listing["status"] != "read":
                        self.issue_index_complete = False

            sections = ("settings", *CHILDREN[root])
            reads = self.pool.ordered(project_section, sections) if self.pool else map(project_section, sections)
            for _ in reads:
                pass
            return
        if root == "articles":
            self.article_observation(path, directory, row)

        failed_links, comment_files = {}, {}
        def binary(item, comment_id=None):
            if not self.quick:
                self.attachment(item, directory, saved, no_url, attempted)
                ident = item["id"]
                if ident not in saved and ident in attempted:
                    entry = self.out.resources[attempted[ident][0]]
                    # A 200 with a rejected body can also need a fresh URL.
                    # The normal retry pass would replay the same metadata.
                    if entry.get("retryable") or (entry.get("http_status") in (403, 404, 410, *CHILD_ERRORS)
                                                  and _SIGNED_LINK.search((item.get("url") or "").encode())):
                        if failed_links.get(ident) is None:
                            failed_links[ident] = item.get("size")
                        if comment_id:
                            comment_files.setdefault(ident, set()).add(comment_id)

        comments = []
        def comment(item):
            cid = identifier(item)
            if "reactions" not in getattr(item, "empty", ()):
                comments.append(cid)
            for att in item.get("attachments") or ():
                binary(att, cid)

        def reactions():
            template_path = template + "/comments/{" + ("issue" if root == "issues" else "article") + "CommentId}/reactions"
            if not self.available(template_path):
                return
            fields, _ = self.catalog.response(template_path)
            def fetch(cid):
                route = path + "/comments/" + quote(cid, safe="") + "/reactions"
                feed = pages(self.api, route, fields, self.out.note, compatibility=self.compatibility_for(template_path),
                             on_omission=self.omissions(directory + "/reactions.jsonl", cid))
                for reaction in self.child_rows(directory + "/reactions.jsonl#" + segment(cid), feed, route):
                    yield dict(reaction, comment_id=cid)
            if self.pool is None:
                for cid in comments:
                    yield from fetch(cid)
            else:
                for batch in self.pool.ordered(lambda cid: list(fetch(cid)), comments):
                    yield from batch

        def link(item):
            lid = identifier(item)
            if "issues" in getattr(item, "empty", ()):
                self.out.rows(directory + "/links/" + segment(lid) + "/issues.jsonl", (),
                              scope=path + "/links/" + quote(lid, safe="") + "/issues")
                return
            self.read(template + "/links/{issueLinkId}/issues", path + "/links/" + quote(lid, safe="")
                      + "/issues", directory + "/links/" + segment(lid) + "/issues",
                      required_ids=getattr(item, "child_ids", {}).get("issues", ()))

        empty = set(getattr(row, "empty", ()))
        child_ids = dict(getattr(row, "child_ids", {}))
        if row.get("pinnedComments"):
            child_ids["comments"] = _child_ids(row["pinnedComments"]).union(child_ids.get("comments", ()))
        if row.get("commentsCount") or child_ids.get("comments"):
            empty.discard("comments")
        def tracker(item):
            if "workItems" in getattr(item, "empty", ()):
                empty.add("timeTracking/workItems")
            elif getattr(item, "child_ids", None):
                child_ids["timeTracking/workItems"] = item.child_ids.get("workItems", ())

        unsupported = ()
        if root == "groups":
            unsupported = getattr(self.catalog, "unsupported_group_fields", {}).get(row.get("$type"), ())
        for child in CHILDREN[root]:
            if child in unsupported and child not in row:
                continue
            if child in empty:
                # Preserve the same empty member, scope, counts and coverage.
                self.out.rows(directory + "/" + child + ".jsonl", (), scope=path + "/" + child)
                continue
            handler = {"attachments": binary, "comments": comment, "links": link, "timeTracking": tracker}.get(child)
            self.read(template + "/" + child, path + "/" + child, directory + "/" + child, handler,
                      required_ids=child_ids.get(child, ()),
                      expected_comments=row.get("commentsCount") if child == "comments" else None)
        if root in ("issues", "articles"):
            member = directory + "/reactions.jsonl"
            self.out.rows(member, reactions(), scope=path)
            if self.out.resources[directory + "/comments.jsonl"]["status"] != "read":
                self.out.gap(member, kind="jsonl", scope=path, reason="Source comments incomplete")
            elif any(member + "#" + segment(cid) in self.out.resources for cid in comments):
                self.out.gap(member, kind="jsonl", scope=path, reason="Reactions missing for one or more comments")
        if failed_links:
            self.refresh_links(path, directory, failed_links, comment_files, attempted, saved, no_url)
        for missing in sorted(no_url - saved):
            member = f"{directory}/files/{segment(missing)}"
            if missing not in attempted:
                self.out.gap(member, kind="file", scope=directory, reason="No usable download URL in attachment metadata")
                self.out.note(f"{member}: no download URL in attachment metadata")
        if root == "issues" and self.available(template + "/activitiesPage"):
            listed = self.membership["issues"].get(key)
            project = (row.get("project") or {}).get("id") or listed
            if project and (project not in self.projects or listed and project != listed):
                self.out.gap("issues.jsonl#membership/" + segment(key), kind="jsonl", scope=path,
                             reason=f"Project {project} conflicts with project inventory (listed: {listed})")
                if project not in self.projects:
                    project = None
            parent = "projects/" + segment(project) if project else "issues/unassigned"
            member = parent + "/history.jsonl"
            route = template + "/activitiesPage"
            fields, _ = self.catalog.response(route)
            feed = history(self.api, path + "/activitiesPage", fields,
                           ISSUE_CATEGORIES, self.out.note, compatibility=self.compatibility_for(route),
                           on_omission=self.omissions(member, key))
            for event in self.child_rows(member + "#" + segment(key), feed, path):
                self.events.add(member, {"issue_id": key, "activity": event})


def load_plan(api, out):
    timeout = min(SCHEMA_TIMEOUT, getattr(api, "timeout", SCHEMA_TIMEOUT))
    if out.progress:
        out.progress.phase("loading api/openapi.json")
        print(f"youtrack: loading api/openapi.json (timeout {timeout:g}s)...", file=sys.stderr, flush=True)
    with history_reads() as reads:
        try:
            with discovery_request(timeout):
                schema = api.get("api/openapi.json")
            plan = ReadPlan.from_openapi(schema, TEMPLATES)
        except ApiError as exc:
            if exc.status not in (403, 404, 405, 408, 410) and not 500 <= exc.status < 600:
                raise
            reason = f"HTTP {exc.status}"
        except TimeoutError:
            reason = "timeout"
        except (ConnectionError, IncompleteRead):
            reason = "interrupted response"
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
            reason = "invalid schema"
        else:
            if out.progress:
                print("youtrack: server schema ready.", file=sys.stderr, flush=True)
            return plan, None
    if reads:
        api.checkpoint.forget_reads(reads)
    plan = ReadPlan.bundled()
    warning = (f"api/openapi.json: {reason}. Using bundled YouTrack schema {plan.version}; "
               "fields and endpoints may differ from this server.")
    if out.progress:
        print("youtrack: " + warning, file=sys.stderr, flush=True)
    out.note(warning)
    return plan, reason


class IssueProgress(ItemProgress):
    """Project membership is an estimate until the global listing and recovery end."""
    def __init__(self, projects, known):
        super().__init__("issues", projects)
        self.known = known
        self.listing = None
        self.remaining = "remaining collections"
        self.cached = IdSet()
        self.checkpoint = None
        self.rebuilding = False

    def find_cached(self, export):
        # A cached last child is evidence of previous work, not permission to
        # skip an issue. Earlier runs did not persist assembled rows or history.
        api = export.api
        checkpoint = getattr(api, "checkpoint", None)
        route = "issues/{id}/vcsChanges"
        if not checkpoint or not checkpoint.previous or not export.available(route):
            return
        self.checkpoint = checkpoint
        params = {"fields": export.catalog.response(route)[0], "$top": 100, "$skip": 0}
        for key in export.membership["issues"]:
            if api.has_cached_page("api/issues/" + quote(key, safe="") + "/vcsChanges", params):
                self.cached.add(key)
        self.rebuilding = bool(self.cached)

    def __call__(self, progress, now):
        listing = self.listing
        known = self.known if listing is None else listing["status"] == "read"
        finished = listing is not None and progress.done >= listing["count"]
        previous = len(self.cached)
        if self.rebuilding and progress.counts["rebuilt"] < previous and not finished:
            text = (f"{self.context}\nCached issues: {previous}/{progress.total if known else '?'}"
                    f"\nRebuilt: {progress.counts['rebuilt']}/{previous}"
                    f"\nDownloaded: {downloaded(progress.total_bytes)}")
        else:
            if self.rebuilding:
                # Set a fresh baseline so replay never inflates the network rate.
                self.samples.append((now, progress.done))
                self.rebuilding = False
            text = self.format(progress, now, progress.total if known else None,
                               f"Reading {self.remaining} | ZIP pending" if finished else None)
        if self.checkpoint and self.checkpoint.reused_files:
            text += (f"\nFiles reused: {self.checkpoint.reused_files} "
                     f"({downloaded(self.checkpoint.reused_file_bytes)})")
        return text


def export_fn(api, out, args):
    catalog, fallback = load_plan(api, out)
    server_version = None if fallback else catalog.version
    export = Export(api, out, catalog, args.quick, fallback=bool(fallback))
    if args.quick:
        out.note("Quick mode: attachment metadata only; history included where available.")
    missing = sorted(t for t in TEMPLATES if not export.available(t))
    out.groups["knowledge_base_source"] = {
        "source_url": api.base_url, "openapi_version": server_version,
        "article_history": "per-article activitiesPage; server-supplied title/body changes",
        "revision_categories": ARTICLE_REVISION_CATEGORIES,
    }
    out.note("Article history.jsonl contains visible creation and title/body change events. "
             "The UI history route is installation-dependent; check each resource outcome.")
    out.groups["youtrack_api"] = {"version": server_version,
                                  "schema_source": "bundled" if fallback else "server",
                                  "issue_activity_categories": ISSUE_CATEGORIES,
                                  "article_activity_categories": ARTICLE_CATEGORIES,
                                  "not_advertised": missing}
    if fallback:
        out.groups["youtrack_api"].update(bundled_version=catalog.version, fallback_reason=fallback)
    if missing:
        catalog.supplement(missing)
        out.groups["youtrack_api"]["bundled_routes"] = sorted(catalog.supplemental)
        out.note("Trying bundled GET routes absent from this installation's OpenAPI: " + ", ".join(missing))
    out.note("Visibility is limited to the token; pagination is not a point-in-time snapshot. "
             "See the YouTrack README for omitted resources and embedded collection limits.")

    # The producer pages inventories. Workers handle independent parents; no
    # child job queues behind a waiting parent. Reserve one slot for discovery.
    workers = max(1, args.workers)
    pending = set()
    with closing(GroupedRows()) as events, WorkPool(max(1, workers - 1)) as pool:
        if workers > 1:
            export.pool = pool
        export.events = events
        def submit(fn, *values):
            if workers == 1:
                fn(*values)
            else:
                pending.add(pool.submit(fn, *values))
                if len(pending) >= 2 * workers:
                    done, _ = wait(pending, return_when=FIRST_COMPLETED)
                    pending.difference_update(done)
                    for future in done:
                        future.result()

        progress = out.progress

        def details(root, row):
            export.details(root, row)
            if progress and root in (PROJECTS, "issues"):
                rebuilt = root == "issues" and identifier(row) in issues.cached
                progress.advance(steps=1, count="rebuilt" if rebuilt else None)

        def collection(root):
            def visit(row):
                if progress and root == "issues" and identifier(row) not in export.membership[root]:
                    progress.advance(discovered=1)
                submit(details, root, row)
            export.read(root, root, "projects" if root == PROJECTS else root,
                        visit if root in CHILDREN else None)

        if progress:
            progress.phase("projects", render=lambda p, now:
                           f"Projects: {p.done}/?\nDownloaded: {downloaded(p.total_bytes)}")
        for root in ROOTS:
            # Only the producer submits child jobs. Leaf directories share the
            # same bounded queue as details and never wait for another worker.
            if progress and root not in (PROJECTS, "issues"):
                issues.remaining = root
            if root in CHILDREN:
                collection(root)
            else:
                submit(collection, root)
            if root == PROJECTS:
                # The issue list may lack project.id; its project membership is the fallback.
                for future in pending:
                    future.result()
                pending.clear()
                if progress:
                    projects = out.resources["projects.jsonl"]
                    complete = projects["status"] == "read"
                    count = projects["count"] if complete else "?"
                    total = len(export.membership["issues"])
                    known = complete and export.issue_index_complete and total > 0
                    issues = IssueProgress(f"Projects: {progress.done}/{count}", known)
                    issues.find_cached(export)
                    progress.phase("issues", total, render=issues)
                    progress.advance(force=True)
            elif root == "issues" and progress:
                # The last workers can still be reading details while articles start.
                issues.listing = out.resources["issues.jsonl"]
        if progress:
            issues.remaining = "article activity"
        export.activities("activitiesPage", "activitiesPage", "articles/activities", ARTICLE_CATEGORIES)
        # The site-wide cursor can include events for issues missed by the per-issue traversal.
        if not args.quick:
            if progress:
                issues.remaining = "issue activity"
            export.activities("activitiesPage", "activitiesPage", "issues/activities", ISSUE_CATEGORIES)
        if progress:
            issues.remaining = "remaining collections"
        for future in pending:
            future.result()
        if progress:
            progress.advance(force=True)
            progress.phase("writing history")
        for member in events.buckets():
            if member.startswith("issues/unassigned/"):
                out.note("Some issues lack a visible project. Their events are in " + member)
            out.rows(member, events.encoded(member), scope=member.rsplit("/", 1)[0])


if __name__ == "__main__":
    raise SystemExit(run_cli("youtrack", export_fn))
