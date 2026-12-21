#!/usr/bin/env python3
"""Read-only, permission-scoped YouTrack REST export."""
from __future__ import annotations

import hashlib
from collections import deque
from contextlib import closing
from http.client import IncompleteRead
import sys
from concurrent.futures import FIRST_COMPLETED, wait
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.export_index import GroupedRows, IdSet, Index
from shared.export_run import checked_pages, history_reads, validate_download
from shared.export_support import WorkPool
from shared.http_support import TruncatedJSON
from shared.service_export import ApiError, discovery_request, field_recovery, read_object, run_cli, segment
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


def identifier(row):
    value = row.get("id")
    if not isinstance(value, str) or not value or value in {".", ".."}:
        raise ValueError("Missing or invalid YouTrack resource ID")
    return value


def objects(value, path):
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ValueError(f"Expected an array of objects from {path}")
    return value


@field_recovery()
def _read_fields(api, path, fields, params, note, member=None, *, activity_page=None, compatibility=None):
    """Read one consistent response. Never use probe rows as archive data."""
    def recoverable(exc):
        return (isinstance(exc, TruncatedJSON) or exc.status == 500 or
                (compatibility is not None and exc.status in (400, 422)))

    def fetch(projection, target=None):
        if activity_page is not None:
            projection = f"activities({projection}),afterCursor,hasAfter"
        # A resume checkpoint is keyed by the exact URL, including parameter order.
        return read_object(api, target, "api/" + path, {"fields": projection, **params})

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
            note(f"{location}: omitted {', '.join(omitted)} after {reason}")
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


@checked_pages(ValueError, KeyError, TypeError)
def pages(api, path, fields, note, *, compatibility=None):
    skip = 0
    seen = IdSet()
    while True:
        params = {"$top": 100, "$skip": skip}
        if path == "issues":
            # The default order is "updated desc", so an edit during the export moves rows
            # between pages. Creation order is stable while paging by offset.
            params["query"] = "sort by: created asc"
        response = _read_fields(api, path, fields, params, note, compatibility=compatibility)
        batch = objects(response, path)
        if not batch:
            return
        fresh = 0
        for row in batch:
            key = row.get("id")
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
def history(api, path, fields, categories, note=None, *, compatibility=None):
    params = {"categories": ",".join(categories), "reverse": "false", "$top": 100}
    seen = IdSet()
    number = 1
    while True:
        page = _read_fields(api, path, fields, params, note, activity_page=number, compatibility=compatibility)
        if not isinstance(page, dict) or not isinstance(page.get("activities"), list):
            raise ValueError(f"Expected an activities page from {path}")
        yield from objects(page["activities"], path)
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


class Export:
    def __init__(self, api, out, catalog, quick=False, *, fallback=False):
        self.quick = quick
        self.compatibility = {} if fallback else None
        self.pool = None
        self.membership = {"issues": Index(), "articles": Index()}
        self.issue_index_complete = True
        self.events = None
        self.api, self.out, self.catalog = api, out, catalog

    def available(self, template):
        return self.catalog.supports(template)

    def project_objects(self, root, fields):
        # All project readers have finished before either global collection starts.
        def individual(key):
            path = f"{root}/" + quote(key, safe="")
            route = "api/" + path
            member = f"{root}.jsonl#" + segment(key)
            def fetch():
                row = _read_fields(self.api, path, fields, {}, self.out.note, compatibility=self.compatibility)
                if not isinstance(row, dict) or row.get("id") != key:
                    self.out.gap(member, kind="jsonl", scope=route, reason="Missing or mismatched object ID")
                    return
                yield row
            return next(self.out.optional_rows(member, fetch(), scope=route,
                                               extra=(500, 502, 503, 504)), None)

        listed = IdSet()
        interrupted = None
        try:
            for row in pages(self.api, root, fields, self.out.note, compatibility=self.compatibility):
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

    def read(self, template, path, member, visit=None):
        if not self.available(template):
            return
        fields, collection = self.catalog.response(template)
        if template in {"issues/{id}/links/{issueLinkId}/issues", "articles/{id}/childArticles",
                        "issues/{id}/sprints", "admin/projects/{id}/issues", "admin/projects/{id}/articles"}:
            # Membership edges have full records in their own inventories.
            fields = "id,$type"

        def rows():
            if template in self.membership:
                records = self.project_objects(template, fields)
            elif collection:
                records = pages(self.api, path, fields, self.out.note, compatibility=self.compatibility)
            else:
                record = _read_fields(self.api, path, fields, {}, self.out.note, member + ".jsonl",
                                      compatibility=self.compatibility)
                if not isinstance(record, dict):
                    raise ValueError(f"Expected an object from {path}")
                records = (record,)
            for record in records:
                if visit is not None:
                    visit(record)
                yield record
        if template == "users":
            for user in self.out.optional_rows("users.jsonl#directory", rows(), scope=path):
                self.out.catalogs.observe("users.jsonl", user)
        else:
            self.out.rows(member + ".jsonl", rows(), scope=path)

    def activities(self, template, path, member, categories):
        if self.available(template):
            self.out.rows(member + ".jsonl",
                          history(self.api, path, self.catalog.fields("ActivityItem"), categories, self.out.note,
                                  compatibility=self.compatibility),
                          scope=path)

    def article_revisions(self, path, directory):
        member = directory + "/history.jsonl"
        def events():
            seen = IdSet()
            try:
                for event in history(self.api, path + "/activitiesPage", ARTICLE_REVISION_FIELDS,
                                     ARTICLE_REVISION_CATEGORIES, self.out.note):
                    eid = identifier(event)
                    if not seen.add(eid):
                        continue
                    yield event
                    category = (event.get("category") or {}).get("id")
                    if category not in ARTICLE_REVISION_CATEGORIES or (
                        category != "ArticleCreatedCategory" and
                        not all(isinstance(event.get(k), str) for k in ("added", "removed"))
                    ):
                        self.out.gap(member, kind="jsonl", scope=path,
                                     reason="An event lacks the requested category or readable revision text")
            except ApiError as exc:
                if exc.status not in (401, 500, 502, 503, 504):
                    raise  # Archive.rows already records 403, 404 and other optional statuses.
                self.out.gap(member, kind="jsonl", scope=path, status=exc.status,
                             reason=f"Article history request failed: HTTP {exc.status}")
            except (ValueError, TruncatedJSON) as exc:
                self.out.gap(member, kind="jsonl", scope=path, reason=str(exc))
        with self.out.history(member):
            self.out.rows(member, events(), scope=path)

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
                raise ValueError(f"Attachment size mismatch at {prefix}: expected {record['size']}, got {count}")

        def fetch(target):
            download = self.api.external_download if external else self.api.download
            with validate_download(validate):
                count = download(source, target)
            validate(target, count)
            return count

        member = prefix + "/" + segment(record.get("name") or "attachment")
        if attempted is not None:
            member, urls = attempted.setdefault(key, (member, set()))
            if url in urls:
                return
            urls.add(url)
        # A later comment can supply a different signed URL for this attachment.
        self.out.file(member, fetch, scope=directory, retry=True, direct=True, recoverable=(500, 502, 503, 504))
        if self.out.resources[member]["status"] == "saved":
            saved.add(key)

    def details(self, root, row):
        key = identifier(row)
        path = root + "/" + quote(key, safe="")
        directory = ("projects" if root == PROJECTS else root) + "/" + segment(key)
        template = root + "/{id}"
        saved, no_url, attempted = set(), set(), {}

        if root == PROJECTS:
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
            self.article_revisions(path, directory)
            content = row.get("content")
            observation = {k: row[k] for k in ("id", "idReadable", "summary", "content", "created",
                                                "updated", "updatedBy", "project") if k in row}
            observation.update(observed_in_run_started_utc=self.out.started,
                               history_kind="export_observation",
                               content_sha256=(hashlib.sha256(content.encode("utf-8")).hexdigest()
                                               if isinstance(content, str) else None))
            self.out.record(directory + "/observation.jsonl", observation, scope=path)
            if not isinstance(content, str):
                self.out.gap(directory + "/observation.jsonl", kind="jsonl", scope=path,
                             reason="Article returned without readable text after individual lookup")

        def binary(item):
            if not self.quick:
                self.attachment(item, directory, saved, no_url, attempted)

        comments = []
        def comment(item):
            comments.append(identifier(item))
            for att in item.get("attachments") or ():
                binary(att)

        def reactions():
            template_path = template + "/comments/{" + ("issue" if root == "issues" else "article") + "CommentId}/reactions"
            if not self.available(template_path):
                return
            fields, _ = self.catalog.response(template_path)
            def fetch(cid):
                route = path + "/comments/" + quote(cid, safe="") + "/reactions"
                feed = pages(self.api, route, fields, self.out.note, compatibility=self.compatibility)
                for reaction in self.out.optional_rows(directory + "/reactions.jsonl#" + segment(cid), feed, scope=route):
                    yield dict(reaction, comment_id=cid)
            if self.pool is None:
                for cid in comments:
                    yield from fetch(cid)
            else:
                for batch in self.pool.ordered(lambda cid: list(fetch(cid)), comments):
                    yield from batch

        def link(item):
            lid = identifier(item)
            self.read(template + "/links/{issueLinkId}/issues", path + "/links/" + quote(lid, safe="")
                      + "/issues", directory + "/links/" + segment(lid) + "/issues")

        for child in CHILDREN[root]:
            handler = {"attachments": binary, "comments": comment, "links": link}.get(child)
            self.read(template + "/" + child, path + "/" + child, directory + "/" + child, handler)
        if root in ("issues", "articles"):
            self.out.rows(directory + "/reactions.jsonl", reactions(), scope=path)
        for missing in sorted(no_url - saved):
            member = f"{directory}/files/{segment(missing)}"
            if missing not in attempted:
                self.out.gap(member, kind="file", scope=directory, reason="No usable download URL in attachment metadata")
                self.out.note(f"{member}: no download URL in attachment metadata")
        if root == "issues" and self.available(template + "/activitiesPage"):
            project = (row.get("project") or {}).get("id") or self.membership["issues"].get(key)
            parent = "projects/" + segment(project) if project else "issues/unassigned"
            member = parent + "/history.jsonl"
            feed = history(self.api, path + "/activitiesPage", self.catalog.fields("ActivityItem"),
                           ISSUE_CATEGORIES, self.out.note, compatibility=self.compatibility)
            for event in self.out.optional_rows(member + "#" + segment(key), feed, scope=path):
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


def downloaded(size):
    return f"{size / 1e9:.2f} GB" if size >= 1e9 else f"{size / 1e6:.0f} MB"


class IssueProgress:
    """Project membership is an estimate until the global listing and recovery end."""
    def __init__(self, projects, known):
        self.projects = projects
        self.known = known
        self.listing = None
        self.samples = deque()

    def rate(self, progress, now):
        # Sample only when rendering. Keep the last reading at or before the
        # five-minute boundary as the baseline, or use the start of this phase.
        if not self.samples:
            self.samples.append((progress.since, 0))
        if now > self.samples[-1][0]:
            self.samples.append((now, progress.done))
        while len(self.samples) > 1 and self.samples[1][0] <= now - 300:
            self.samples.popleft()
        start, previous = self.samples[0]
        if now > start:
            return (progress.done - previous) * 60 / (now - start)
        return 0

    def __call__(self, progress, now):
        done = progress.done
        listing = self.listing
        known = self.known if listing is None else listing["status"] == "read"
        total = progress.total if known else None
        lines = [self.projects, f"Issues: {done}/{total if total is not None else '?'}"]
        if total:
            lines[-1] += f" ({done / total:.2%})"
        size = f"Downloaded: {downloaded(progress.bytes)}"
        if listing is not None and done >= listing["count"]:
            return "\n".join([*lines, size, "Reading remaining collections"])
        rate = self.rate(progress, now)
        speed = eta = "--"
        if rate:
            speed = f"{rate:.0f}" if rate >= 1 else f"{rate:.2f}"
            if total and done < total:
                minutes = round((total - done) / rate)
                eta = f"{minutes // 60}h {minutes % 60:02}m" if minutes else "<1m"
        elif now - progress.since >= 300:
            speed = "0"
        return "\n".join([*lines, f"Speed: {speed} issues/min", size, f"ETA issues: {eta}"])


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
        out.note("Endpoints absent from this installation's OpenAPI: " + ", ".join(missing))
    for root in ("articles", PROJECTS):
        if root in missing:
            out.gap(("projects" if root == PROJECTS else root) + ".jsonl", kind="jsonl", scope=root,
                    reason="Collection not advertised by this installation")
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
                progress.advance(steps=1)

        def collection(root):
            def visit(row):
                if progress and root == "issues" and identifier(row) not in export.membership[root]:
                    progress.advance(discovered=1)
                submit(details, root, row)
            export.read(root, root, "projects" if root == PROJECTS else root,
                        visit if root in CHILDREN else None)

        if progress:
            progress.phase("projects", render=lambda p, now:
                           f"Projects: {p.done}/?\nDownloaded: {downloaded(p.bytes)}")
        for root in ROOTS:
            # Only the producer submits child jobs. Leaf directories share the
            # same bounded queue as details and never wait for another worker.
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
                    progress.phase("issues", total, render=issues)
                    progress.advance(force=True)
            elif root == "issues" and progress:
                # The last workers can still be reading details while articles start.
                issues.listing = out.resources["issues.jsonl"]
        export.activities("activitiesPage", "activitiesPage", "articles/activities", ARTICLE_CATEGORIES)
        # The site-wide cursor can include events for issues missed by the per-issue traversal.
        if not args.quick:
            export.activities("activitiesPage", "activitiesPage", "issues/activities", ISSUE_CATEGORIES)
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
