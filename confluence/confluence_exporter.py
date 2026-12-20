#!/usr/bin/env python3
"""Read visible Confluence Cloud data using the v2 and supported v1 REST APIs."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from html.parser import HTMLParser
from hashlib import sha256
from http.client import HTTPException
from pathlib import Path
import socket
import ssl
import sys
from urllib.parse import parse_qs, quote, urlsplit

# The root Makefile executes this file directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from export_support import independent_reads, bounded_map
from export_run import validate_download
from service_export import read_object, ApiError, InvalidDownload, run_cli, segment
from confluence.confluence_reads import Jobs, pages


STORAGE = {"body-format": "storage"}
SPACE = {"description-format": "plain", "include-icon": "true"}
COMMENTS = ("footer-comments", "inline-comments")
TEXT = ("pages", "blogposts", *COMMENTS)
TREE = {"page": "pages", "folder": "folders", "whiteboard": "whiteboards",
        "database": "databases", "embed": "embeds"}


def component(value):
    """IDs in API paths are URL components; ZIP names independently use segment()."""
    return quote(str(value), safe="")


class Images(HTMLParser):
    """Only embedded image sources; ordinary hyperlinks are never fetched."""
    def __init__(self):
        super().__init__()
        self.in_image = False
        self.links = {}

    def handle_starttag(self, tag, attrs):
        if tag == "ac:image":
            self.in_image = True
        key = "src" if tag == "img" else "ri:value" if tag == "ri:url" and self.in_image else None
        if key and (url := dict(attrs).get(key)):
            self.links[url] = None

    def handle_endtag(self, tag):
        if tag == "ac:image":
            self.in_image = False


class Export:
    def __init__(self, api, out, args, jobs):
        self.api, self.out, self.args, self.jobs = api, out, args, jobs
        self.context = "" if urlsplit(api.base_url).path.rstrip("/").endswith("/wiki") else "wiki/"
        self.v1 = self.context + "rest/api/"
        self.v2 = self.context + "api/v2/"
        self.roles = False
        self.unknown_types = set()
        self.revision_pool = None

    def many(self, name, path, params=None, *, visit=None, scope=None, offset=False):
        def read():
            for item in pages(self.api, path, params, offset=offset):
                if visit:
                    visit(item)
                yield item
        return self.out.rows(name + ".jsonl", read(), scope=scope)

    def one(self, name, path, params=None, *, scope=None, expected_id=None, expected_version=None):
        value = None

        def read():
            nonlocal value
            value = read_object(self.api, name + ".jsonl", path, params)
            if not isinstance(value, dict):
                raise ValueError(f"{path}: expected an object")
            if expected_id is not None and str(value.get("id")) != str(expected_id):
                self.out.gap(name + ".jsonl", kind="jsonl", scope=scope, reason="Unexpected content ID")
                value = None
                return
            if expected_version is not None and (type(value.get("number")) is not int or
                                                 value["number"] != expected_version):
                self.out.gap(name + ".jsonl", kind="jsonl", scope=scope,
                             reason=f"Missing or mismatched version metadata for revision {expected_version}")
                value = None
                return
            yield value

        self.out.rows(name + ".jsonl", read(), scope=scope)
        return value

    def array(self, name, path, *, scope=None):
        def read():
            items = self.api.get(path)
            if not isinstance(items, list):
                raise ValueError(f"{path}: expected an array")
            yield from items
        self.out.rows(name + ".jsonl", read(), scope=scope)

    def discover(self, kind):
        return lambda row: self.jobs.add(kind, row)

    def tree_child(self, row):
        if row["type"] in TREE:
            self.jobs.add(TREE[row["type"]], row)
        else:
            self.out.note(f"Tree child {row['id']}: no detail reader for {row['type']}.")

    def search_result(self, row):
        item = row.get("content") or {}
        kind = item.get("type")
        if kind in TREE:
            self.jobs.add(TREE[kind], item)
        elif kind and ":" in kind:  # Connect and Forge custom types have namespaced keys.
            self.jobs.add("custom-content", item)
        elif kind and kind not in self.unknown_types:
            self.unknown_types.add(kind)
            self.out.note(f"Search results retained for type {kind}; no dedicated detail reader.")

    def templates(self, name, scope=None, key=None):
        params = {"expand": "body.storage"}
        if key:
            params["spaceKey"] = key
        for kind in ("blueprint", "page"):
            self.many(f"{name}/templates/{kind}", self.v1 + "template/" + kind, params,
                      offset=True, scope=scope)

    def inventory(self):
        for kind, params in [
            ("pages", STORAGE), ("blogposts", STORAGE), ("attachments", {}),
            *((c, STORAGE) for c in COMMENTS),
            ("tasks", {**STORAGE, "include-blank-tasks": "true"}), ("labels", {}),
        ]:
            self.many("inventory/" + kind, self.v2 + kind, params,
                      visit=None if kind in ("labels", "tasks") else self.discover(kind))
        if not self.args.quick:
            for kind in ("pages", "blogposts"):
                for status in (("archived", "trashed", "deleted") if kind == "pages" else ("trashed", "deleted")):
                    self.many(f"inventory/{kind}-{status}", self.v2 + kind, {**STORAGE, "status": status},
                              visit=self.discover(kind))
        for status in ("current", "archived"):
            self.many("inventory/spaces-" + status, self.v2 + "spaces", {**SPACE, "status": status},
                      visit=self.discover("spaces"))
        self.many("inventory/other-content", self.v1 + "search", {
            "cql": "type NOT IN (page, blogpost, attachment, comment)",
            "includeArchivedSpaces": "true",
        }, visit=self.search_result)
        for key in dict.fromkeys(self.args.custom_content_type):
            self.many("inventory/custom/" + segment(key), self.v2 + "custom-content", {"type": key},
                      visit=self.discover("custom-content"))
        self.many("site/groups", self.v1 + "group", offset=True, visit=self.discover("groups"))
        self.many("site/audit", self.v1 + "audit", offset=True)
        for path in ("settings/systemInfo", "settings/lookandfeel", "user/current", "audit/retention"):
            data = self.one("site/" + path, self.v1 + path)
            if path == "settings/systemInfo":
                self.out.groups["knowledge_base_source"] = {
                    "source_url": self.api.base_url, "api": "Confluence Cloud v2/v1",
                    **{k: (data or {}).get(k) for k in ("cloudId", "commitHash", "edition")},
                }
        self.array("site/content-states", self.v1 + "content-states")
        self.templates("site")
        mode = self.one("site/space-role-mode", self.v2 + "space-role-mode")
        self.roles = bool(mode and mode.get("mode") in ("ROLES", "ROLES_TRANSITION"))
        if self.roles:
            for path in ("space-roles", "space-permissions"):
                self.many("site/" + path, self.v2 + path)

    def file_link(self, url, target):
        # Space icons and parentless attachments can supply a site-context link.
        base = urlsplit(self.api.base_url)
        link = urlsplit(url)
        if link.netloc:
            if link.scheme != "https":
                raise ValueError("Expected an HTTPS asset link")
            if link.netloc.lower() != base.netloc.lower():
                return self.api.external_download(url, target)
            if (not base.path.rstrip("/") or
                    link.path.startswith(base.path.rstrip("/") + "/")):
                return self.api.download(url, target)
        elif link.scheme:
            raise ValueError("Unexpected asset link scheme")
        path = link.path.removeprefix("/wiki/").lstrip("/")
        try:
            return self.api.download(self.context + path + ("?" + link.query if link.query else ""), target)
        except ApiError as exc:
            if exc.status != 401:
                raise
            # Credentials were verified at start-up; Atlassian retired /wiki/download/attachments
            # for API-token access in November 2025 and now answers 401 there.
            raise ApiError(410, f"Legacy download route is no longer served for API tokens. {exc}") from None

    def space(self, row, name, route, scope):
        detail = self.one(name + "/detail", route, SPACE, scope=scope) or row
        for kind in ("pages", "blogposts"):
            self.many(name + "/" + kind, route + "/" + kind, scope=scope, visit=self.discover(kind))
        for path in ("properties", "labels", "permissions", "content/labels"):
            self.many(name + "/" + path, route + "/" + path, scope=scope)
        if self.roles:
            self.many(name + "/role-assignments", route + "/role-assignments", scope=scope)
        self.one(name + "/operations", route + "/operations", scope=scope)
        key = detail.get("key") or row.get("key")
        if key:
            self.templates(name, scope, key)
            space_route = self.v1 + "space/" + component(key)
            self.one(name + "/settings", space_route + "/settings", scope=scope)
            self.one(name + "/state-settings", space_route + "/state/settings", scope=scope)
            self.array(name + "/suggested-states", space_route + "/state", scope=scope)
        icon = detail.get("icon") or {}
        link = icon.get("apiDownloadLink") or icon.get("path")
        if link and not self.args.quick:
            self.out.file(name + "/icon", lambda target: self.file_link(link, target), scope=scope)
        self.out.groups[scope] = {k: detail[k] for k in ("key", "name", "status") if k in detail}

    def attachment_file(self, row, name, scope, version, current):
        if self.args.quick:
            return
        parent = next((row[k] for k in ("pageId", "blogPostId", "customContentId") if row.get(k)), None)
        link = row.get("downloadLink") or (row.get("_links") or {}).get("download")
        filename = segment(row.get("title") or "content")
        member = f"{name}/files/{segment(version or 'current')}/{filename}"
        # A current-only link may change between listing the versions and fetching it.
        matching_link = link and current and (version is None or
            parse_qs(urlsplit(link).query).get("version") == [str(version)])
        def validate(target, size):
            if current and row.get("fileSize") is not None and size != row["fileSize"]:
                raise ValueError(f"{scope}: downloaded size differs from attachment metadata")

        def fetch(target):
            if parent:
                path = (self.v1 + "content/" + component(parent) + "/child/attachment/" +
                        component(row["id"]) + "/download")
                params = {"version": version} if version is not None else {}
                if row.get("status"):
                    params["status"] = row["status"]
                try:
                    size = self.api.download(path, target, params)
                except ApiError as exc:
                    if exc.status not in (403, 404) or not matching_link:
                        raise
                    size = self.file_link(link, target)
            else:
                size = self.file_link(link, target)
            validate(target, size)
            return size

        if not parent and not matching_link:
            self.out.gap(member, kind="file", scope=scope, reason=f"No version-specific download route for {version}")
        else:
            with validate_download(validate):
                self.out.file(member, fetch, scope=scope)
        if current and link and not matching_link and self.out.resources[member]["status"] == "unavailable":
            # Keep bytes still obtainable from the live link without labelling them as revision N.
            self.out.file(f"{name}/files/current-observed/{filename}", lambda t: self.file_link(link, t), scope=scope)

    def embedded(self, detail, name, scope):
        if self.args.quick:
            return
        storage = ((detail.get("body") or {}).get("storage") or {}).get("value")
        if not isinstance(storage, str):
            return
        parser = Images()
        parser.feed(storage)
        parser.close()
        if not parser.links:
            return

        def records():
            for link in parser.links:
                path = name + "/embedded/" + sha256(link.encode()).hexdigest()
                def fetch(target):
                    try:
                        url = urlsplit(link)
                        # Never let page markup choose arbitrary authenticated API paths.
                        if (not url.netloc or url.netloc.lower() == urlsplit(self.api.base_url).netloc.lower()):
                            if not url.path.startswith(("/wiki/download/", "/download/")):
                                raise InvalidDownload("Unsupported local image URL")
                            size = self.file_link(link, target)
                        else:
                            size = self.api.external_download(link, target)
                        with target.open("rb") as stream:
                            if not size or stream.read(1024).lstrip().lower().startswith((b"<!doctype html", b"<html")):
                                raise InvalidDownload("Expected an image, received an empty response or HTML")
                        return size
                    except (ValueError, socket.gaierror, ssl.SSLError, ConnectionError, TimeoutError, HTTPException) as exc:
                        raise InvalidDownload("Invalid or inaccessible embedded image") from exc
                self.out.file(path, fetch, scope=scope, recoverable=(401, 500, 502, 503, 504))
                yield {"url": link, "archive_path": path if self.out.resources[path]["status"] == "saved" else None}
        self.out.rows(name + "/embedded.jsonl", records(), scope=scope)

    def draft(self, name, route, scope, key):
        def read():
            try:
                data = self.api.get(route, {**STORAGE, "get-draft": "true", "status": "draft"})
            except ApiError as exc:
                if exc.status == 404:
                    return
                raise
            if data.get("status") == "draft" and str(data.get("id")) == str(key):
                self.embedded(data, name + "/draft", scope)
                yield data
        self.out.rows(name + "/draft.jsonl", read(), scope=scope)

    def content(self, kind, row, name, route, scope):
        custom = kind == "custom-content"
        attachment = kind == "attachments"
        params = dict(STORAGE) if kind in TEXT or custom else {}
        if kind in ("pages", "blogposts") and row.get("status"):
            params["status"] = row["status"]
        if kind not in COMMENTS:
            params["include-collaborators"] = "true"

        # App content can use a raw body instead of Confluence storage.
        if custom:
            def get_custom():
                nonlocal params, detail
                try:
                    detail = self.api.get(route, params)
                except ApiError as exc:
                    if exc.status != 400:
                        raise
                if detail is None or not (detail.get("body") or {}).get("storage"):
                    params["body-format"] = "raw"
                    detail = self.api.get(route, params)
                yield detail
            detail = None
            self.out.rows(name + "/detail.jsonl", get_custom(), scope=scope)
        else:
            detail = self.one(name + "/detail", route, params, scope=scope,
                              expected_id=row["id"] if kind in ("pages", "blogposts") else None)
        if kind in ("pages", "blogposts") and detail is not None:
            if not isinstance(((detail.get("body") or {}).get("storage") or {}).get("value"), str):
                self.out.gap(name + "/detail.jsonl", kind="jsonl", scope=scope,
                             reason="Missing storage body")
        record = {**row, **(detail or {})}
        self.embedded(record, name, scope)
        if not self.args.quick and kind in ("pages", "blogposts") and row.get("status") not in ("trashed", "deleted"):
            self.draft(name, route, scope, row["id"])
        prop = self.v2 + "comments/" + component(row["id"]) if kind in COMMENTS else route
        self.many(name + "/properties", prop + "/properties", scope=scope)
        self.one(name + "/operations", route + "/operations", scope=scope)
        if kind in ("pages", "blogposts", "attachments", "custom-content"):
            self.many(name + "/labels", route + "/labels", scope=scope)
        if kind in TEXT:
            self.many(name + "/likes/users", route + "/likes/users", scope=scope)
            self.one(name + "/likes/count", route + "/likes/count", scope=scope)
        if kind in (*TREE.values(), "blogposts") and kind != "embeds":
            self.many(name + "/permissions", route + "/permissions", scope=scope)
            self.one(name + "/restriction-state", route + "/restriction-state", scope=scope)
        if kind in ("pages", "blogposts"):
            state_params = {"status": row["status"]} if row.get("status") in ("current", "archived") else {}
            self.one(name + "/state", self.v1 + "content/" + component(row["id"]) + "/state",
                     state_params, scope=scope)
        if kind in ("pages", "blogposts", "custom-content"):
            self.many(name + "/attachments", route + "/attachments", scope=scope,
                      visit=self.discover("attachments"))
        if kind in TREE.values():
            self.many(name + "/direct-children", route + "/direct-children", scope=scope,
                      visit=self.tree_child)
        if kind == "databases":
            for path in ("fields", "views", "entries"):
                self.many(name + "/" + path, route + "/" + path, scope=scope)
        if custom:
            self.many(name + "/children", route + "/children", scope=scope, visit=self.discover(kind))
        if kind in COMMENTS:
            self.many(name + "/children", route + "/children", STORAGE, scope=scope,
                      visit=self.discover(kind))
        if kind in ("pages", "blogposts", "attachments", "custom-content"):
            for c in COMMENTS if kind in ("pages", "blogposts") else COMMENTS[:1]:
                self.many(name + "/" + c, route + "/" + c, STORAGE, scope=scope, visit=self.discover(c))
        if kind in ("pages", "blogposts"):
            with self.out.history(name + "/versions.jsonl"):
                self.history(kind, record, name, route, scope, params.get("body-format"))
        elif kind in TEXT or custom or attachment:
            self.history(kind, record, name, route, scope, params.get("body-format"))

    def history(self, kind, row, name, route, scope, fmt):
        attachment = kind == "attachments"
        current = (row.get("version") or {}).get("number")
        if attachment:
            self.attachment_file(row, name, scope, current, True)
        params = {"body-format": fmt} if fmt else {}
        seen = set()

        key = {"pages": "page", "blogposts": "blogpost", "custom-content": "custom"}.get(kind, "comment")
        bodies = 0

        def matches(entity, number):
            if not isinstance(entity, dict) or str(entity.get("id")) != str(row["id"]):
                return False
            version = entity.get("version")
            if not isinstance(version, dict) or type(version.get("number")) is not int or version["number"] != number:
                return False
            body = entity.get("body")
            data = body.get(fmt) if isinstance(body, dict) else None
            return isinstance(data, dict) and isinstance(data.get("value"), str)

        def rows():
            nonlocal bodies
            def listing():
                try:
                    yield from pages(self.api, route + "/versions", params)
                except ApiError as exc:
                    if not params or exc.status not in (400, 413):
                        raise
                    self.out.note(f"{scope}: version listing rejected bodies; retrying metadata and individual revisions.")
                    yield from pages(self.api, route + "/versions", {})
            def unique():
                for item in listing():
                    number = item["number"]
                    if number not in seen:
                        seen.add(number)
                        yield item

            def read_version(item):
                number = item["number"]
                saved = 0
                stem = name + "/versions/" + segment(number)
                self.one(stem + "/detail", route + "/versions/" + component(number), scope=scope,
                         expected_version=number)
                if attachment:
                    if number != current:
                        self.attachment_file(row, name, scope, number, False)
                else:
                    entity = item.get(key) or {}
                    if matches(entity, number):
                        self.embedded(entity, stem, scope)
                        saved = 1
                    else:
                        # Never label a mismatched inline body as the requested revision.
                        if isinstance(entity, dict) and "body" in entity:
                            item = {**item, key: {k: v for k, v in entity.items() if k != "body"}}
                        member = stem + "/content.jsonl"
                        def historical_body():
                            content = read_object(self.api, member, route, {**params, "version": number, "include-version": "true"})
                            if not matches(content, number):
                                self.out.gap(member, kind="jsonl", scope=scope,
                                             reason=f"No matching object, revision {number} and {fmt} body in response")
                                return
                            self.embedded(content, stem, scope)
                            yield content
                        saved = self.out.rows(member, historical_body(), scope=scope)
                return item, saved

            for item, saved in bounded_map(self.revision_pool, read_version, unique(), self.out.workers):
                bodies += saved
                yield item

        member = name + "/versions.jsonl"
        self.out.rows(member, rows(), scope=scope)
        latest = max(seen | ({current} if type(current) is int else set()), default=0)
        if latest and len(seen) < latest and self.out.resources[member]["status"] == "read":
            self.out.gap(member, kind="jsonl", scope=scope,
                         reason=f"Only {len(seen)} distinct revisions visible in range 1..{latest}; revisions may be purged or hidden")
        self.out.groups[scope] = {"current_version": current, "visible_versions": len(seen)}
        if not attachment:
            self.out.groups[scope]["version_bodies_saved"] = bodies
            if bodies < len(seen) and self.out.resources[member]["status"] == "read":
                self.out.gap(member, kind="jsonl", scope=scope, reason="Missing one or more revision bodies")

    def process(self, job):
        kind, row = job
        name = f"{kind}/{segment(row['id'])}"
        route = self.v2 + kind + "/" + component(row["id"])
        if kind == "groups":
            self.many(name + "/members", self.v1 + "group/" + component(row["id"]) + "/membersByGroupId",
                      offset=True, scope=name)
        elif kind == "spaces":
            self.space(row, name, route, name)
        else:
            self.content(kind, row, name, route, name)


def export_fn(api, out, args):
    out.note("Drafts require discoverable page/blog IDs. Purged content or app internals may be inaccessible. Search indexing and concurrent edits can leave gaps.")
    if args.quick:
        out.note("Attachment binaries and space icons skipped by request.")
    if out.progress:
        out.progress.phase("known content")
    with (closing(Jobs(out.tmp / "confluence-jobs.sqlite", out.progress)) as jobs,
          ThreadPoolExecutor(max_workers=args.workers) as pool):
        export = Export(api, out, args, jobs)
        export.revision_pool = pool if args.workers > 1 else None
        export.inventory()
        for _ in independent_reads(export.process, jobs.take, args.workers):
            if out.progress:
                out.progress.advance(steps=1)


def configure(parser):
    parser.add_argument("--custom-content-type", action="append", default=[], metavar="KEY",
                        help="Also enumerate this app content type directly (repeatable)")


if __name__ == "__main__":
    sys.exit(run_cli("confluence", export_fn, configure=configure))
