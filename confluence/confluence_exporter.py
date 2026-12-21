#!/usr/bin/env python3
"""Read visible Confluence Cloud data using the v2 and supported v1 REST APIs."""
from __future__ import annotations

from contextlib import closing
from functools import partial
from html.parser import HTMLParser
from hashlib import sha256
from http.client import HTTPException
from pathlib import Path
import re
import socket
import ssl
import sys
from urllib.parse import parse_qs, quote, urlsplit

# The root Makefile executes this file directly.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.export_guard import confluence_comment, confluence_storage
from shared.export_index import GroupedRows, Index
from shared.export_support import WorkPool, independent_reads, bounded_map
from shared.export_run import history_reads, validate_download
from shared.service_export import download_asset, read_object, ApiError, InvalidDownload, run_cli, segment
from confluence.confluence_reads import ATTACHMENT_PARENTS, IncompleteListing, Jobs, check_attachment, pages


STORAGE = {"body-format": "storage"}
IMAGE_TAG = re.compile(r"<(?:img|ri:url)", re.IGNORECASE)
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
        self.owners, self.inferred, self.parents = Index(), Index(), Index()
        self.roles = False
        self.unknown_types = set()
        self.revision_pool = None

    def many(self, name, path, params=None, *, visit=None, scope=None, offset=False):
        def listing():
            for item in pages(self.api, path, params, offset=offset):
                nested = item.get("content")
                if item.get("status") == "draft" or (isinstance(nested, dict) and nested.get("status") == "draft"):
                    continue
                if visit:
                    visit(item)
                yield item

        def read():
            try:
                yield from listing()
            except IncompleteListing as exc:
                # checked_pages has already retried the inconsistent listing.
                self.out.gap(name + ".jsonl", kind="jsonl", scope=scope, reason=str(exc))

        return self.out.rows(name + ".jsonl", read(), scope=scope)

    def one(self, name, path, params=None, *, scope=None, listed=None, attachment=None):
        value = None
        owner = None

        def read():
            nonlocal value, owner
            with history_reads() as reads:
                value = read_object(self.api, name + ".jsonl", path, params)
            if not isinstance(value, dict):
                raise ValueError(f"{path}: expected an object")
            if attachment is not None:
                owner = check_attachment(attachment, value)
                if self.jobs is not None:
                    owner = self.jobs.add("attachments", value)
            if listed is not None:
                wrong = str(value.get("id")) != str(listed["id"])
                draft = value.get("status") == "draft"
                body, current = confluence_storage(value)
                _, expected = confluence_storage(listed)
                stale = (current or 0) < (expected or 0)
                if wrong or draft or stale or body is None:
                    if reads:
                        self.api.checkpoint.forget_reads(reads)
                    if wrong or draft or stale:
                        reason = "Unexpected content ID" if wrong else "Only draft content returned"
                        if stale:
                            reason = f"Expected at least revision {expected}, received {current}"
                        self.out.gap(name + ".jsonl", kind="jsonl", scope=scope, reason=reason, retryable=not draft)
                        value = None
                        return
                    yield value
                    self.out.gap(name + ".jsonl", kind="jsonl", scope=scope, reason="Missing storage body", retryable=True)
                    return
            yield value

        self.out.rows(name + ".jsonl", read(), scope=scope)
        # Preserve the raw response in the ZIP and use the known parent for downloads.
        return {**value, **owner} if owner else value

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

    def inventory(self, pool):
        # Keep each content type's current listing ahead of archived/deleted
        # variants. The first discovery supplies the status for detail reads.
        def discover(kind):
            if kind == "spaces":
                for status in ("current", "archived"):
                    self.many("spaces-" + status, self.v2 + "spaces", {**SPACE, "status": status},
                              visit=self.discover("spaces"))
            elif kind in COMMENTS:
                self.comment_list(kind, self.v2 + kind)
            elif kind == "groups":
                self.many("site/groups", self.v1 + "group", offset=True, visit=self.discover("groups"))
            else:
                self.many(kind, self.v2 + kind, STORAGE if kind in TEXT else {}, visit=self.discover(kind))
                if kind in ("pages", "blogposts") and not self.args.quick:
                    for status in (("archived", "trashed", "deleted") if kind == "pages" else ("trashed", "deleted")):
                        self.many(f"{kind}-{status}", self.v2 + kind, {**STORAGE, "status": status},
                                  visit=self.discover(kind))

        for _ in pool.ordered(discover, ("pages", "blogposts", "attachments", "spaces", *COMMENTS, "groups")):
            pass
        self.many("other-content", self.v1 + "search", {
            "cql": "type NOT IN (page, blogpost, attachment, comment)",
            "includeArchivedSpaces": "true",
        }, visit=self.search_result)
        for key in dict.fromkeys(self.args.custom_content_type):
            self.many("custom/" + segment(key), self.v2 + "custom-content", {"type": key},
                      visit=self.discover("custom-content"))
        mode = self.one("site/space-role-mode", self.v2 + "space-role-mode")
        self.roles = bool(mode and mode.get("mode") in ("ROLES", "ROLES_TRANSITION"))

    def site(self, pool):
        def setting(path):
            data = self.one("site/" + path, self.v1 + path)
            if path == "settings/systemInfo":
                self.out.groups["knowledge_base_source"] = {
                    "source_url": self.api.base_url, "api": "Confluence Cloud v2/v1",
                    **{k: (data or {}).get(k) for k in ("cloudId", "commitHash", "edition")},
                }
        reads = [
            partial(self.many, "tasks", self.v2 + "tasks", {**STORAGE, "include-blank-tasks": "true"}),
            partial(self.many, "labels", self.v2 + "labels", {}),
            partial(self.many, "site/audit", self.v1 + "audit", offset=True),
            partial(self.templates, "site"),
            *(partial(setting, path) for path in ("settings/systemInfo", "settings/lookandfeel", "audit/retention")),
        ]
        if self.roles:
            for path in ("space-roles", "space-permissions"):
                reads.append(partial(self.many, "site/" + path, self.v2 + path))
        for _ in pool.ordered(lambda read: read(), reads):
            pass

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
        parent = next((row[k] for k in ATTACHMENT_PARENTS.values() if row.get(k)), None)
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
                self.out.file(member, fetch, scope=scope, direct=True)
        if current and link and not matching_link and self.out.resources[member]["status"] == "unavailable":
            # Keep bytes still obtainable from the live link without labelling them as revision N.
            self.out.file(f"{name}/files/current-observed/{filename}", lambda t: self.file_link(link, t), scope=scope, direct=True)

    def embedded(self, detail, name, scope, *, inline=False):
        if self.args.quick:
            return
        storage, _ = confluence_storage(detail)
        return self.embedded_storage(storage, name, scope, inline=inline)

    def embedded_storage(self, storage, name, scope, *, inline=False):
        if not isinstance(storage, str) or not IMAGE_TAG.search(storage):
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
                            download = self.file_link
                        else:
                            download = self.api.external_download
                        return download_asset(download, link, target)
                    except (ValueError, socket.gaierror, ssl.SSLError, ConnectionError, TimeoutError, HTTPException) as exc:
                        raise InvalidDownload("Invalid or inaccessible embedded image") from exc
                self.out.file(path, fetch, scope=scope, recoverable=(401, 500, 502, 503, 504))
                yield {"url": link, "archive_path": path if self.out.resources[path]["status"] == "saved" else None}
        if inline:
            return list(records())
        self.out.rows(name + "/embedded.jsonl", records(), scope=scope)

    def comment_list(self, kind, route, *, owner=None, parent=None):
        label = (owner or (parent[0] if parent else "site")) + "#" + kind
        for row in self.out.optional_rows(label, pages(self.api, route, STORAGE), scope=label.partition("#")[0]):
            if row.get("status") == "draft":
                continue
            key = kind + "/" + segment(row["id"])
            self.jobs.add(kind, row)
            self.comment_rows.add(key, {"listed": row}, "listed:" + label)
            self.comment_links(kind, row, owner, parent)

    def comment_links(self, kind, row, owner=None, parent=None):
        key = kind + "/" + segment(row["id"])
        if owner:
            self.owners[key] = owner
        for field, root in (("attachmentId", "attachments"), ("customContentId", "custom-content"),
                            ("blogPostId", "blogposts"), ("pageId", "pages")):
            if row.get(field):
                self.inferred[key] = root + "/" + segment(row[field])
                break
        if row.get("parentCommentId"):
            parent = (kind + "/" + segment(row["parentCommentId"]), row["parentCommentId"])
        if parent:
            self.parents[key] = parent
        self.out.catalogs.observe(key, row)

    def comment(self, kind, row, name, route):
        def read(field, path, params=None):
            def single():
                yield self.api.get(path, params)
            return next(self.out.optional_rows(name + "#" + field, single(), scope=name), None)

        detail = read("detail", route, STORAGE)
        if detail and str(detail.get("id", row["id"])) != str(row["id"]):
            self.out.gap(name + "#detail", kind="jsonl", scope=name, reason="Unexpected comment ID")
            detail = None
        if detail and detail.get("status") == "draft":
            detail = None
        record = {**row, **(detail or {})}
        self.comment_links(kind, record)
        props = self.v2 + "comments/" + component(row["id"]) + "/properties"
        def many(field, path):
            return list(self.out.optional_rows(name + "#" + field, pages(self.api, path), scope=name))

        comment = dict(detail=detail, properties=many("properties", props),
                       operations=read("operations", route + "/operations"),
                       likes={"users": many("likes/users", route + "/likes/users"),
                              "count": read("likes/count", route + "/likes/count")})
        self.comment_list(kind, route + "/children", parent=(name, row["id"]))
        self.comment_rows.add(name, comment)
        self.history(kind, record, name, route, name, "storage")

    def publish_comments(self):
        # A reply may be seen by the site-wide cursor before its parent is read.
        def resolve(key):
            chain = set()
            while key and key not in chain:
                chain.add(key)
                if key in self.owners:
                    return self.owners[key]
                if key in self.inferred:
                    return self.inferred[key]
                key = self.parents[key][0] if key in self.parents else None
            return "unassigned-comments"

        def relocate(parent, item):
            # The owner is now known. Only move the staged file index, never its bytes.
            for image in item.get("embedded", ()):
                old = image.get("archive_path")
                if old:
                    new = parent + "/embedded/comments/" + sha256(old.encode()).hexdigest()
                    self.out.paths[new] = self.out.paths.pop(old)
                    self.out.resources[new] = dict(self.out.resources.pop(old), scope=parent)
                    image["archive_path"] = new
            return item

        def comments(parent):
            for key in owners.rows(parent):
                listed, extras = [], {}
                for item in self.comment_rows.rows(key):
                    if "listed" in item:
                        if item["listed"] not in listed:
                            listed.append(item["listed"])
                    else:
                        extras.update(item)
                row = dict(extras, comment_id=listed[0]["id"], comment_type=key.split("/")[0])
                if key in self.parents:
                    row["parent_comment_id"] = self.parents[key][1]
                for item in listed:
                    if item != extras.get("detail"):
                        row.setdefault("listings", []).append(item)
                yield key, row

        def finish(pair):
            # Later cursors can supply a newer body. Choose only after all listings arrive.
            key, row = pair
            storage, number = confluence_comment(row)
            group = self.out.groups[key]
            group["current_version"] = number
            if number and number > group["visible_versions"] and key + "/history.jsonl" not in self.out.resources:
                self.out.gap(key + "/history.jsonl", kind="jsonl", scope=key,
                             reason=f"Only {group['visible_versions']} revisions visible through revision {number}")
            if not self.args.quick and (embedded := self.embedded_storage(storage, key, key, inline=True)):
                row["embedded"] = embedded
            return row

        def revisions(parent):
            for key in owners.rows(parent):
                for staged in self.comment_versions.encoded(key):
                    # Relocation changes the serialized image paths.
                    yield relocate(parent, staged.data) if staged.data.get("embedded") else staged

        with closing(GroupedRows()) as owners:
            for key in self.comment_rows.buckets():
                owners.add(resolve(key), key)
            for parent in owners.buckets():
                rows = bounded_map(self.revision_pool, finish, comments(parent), self.out.workers)
                self.out.rows(parent + "/comments.jsonl", (relocate(parent, row) for row in rows), scope=parent)
                self.out.rows(parent + "/comments-history.jsonl", revisions(parent), scope=parent)

    def content(self, kind, row, name, route, scope):
        custom = kind == "custom-content"
        attachment = kind == "attachments"
        params = dict(STORAGE) if kind in TEXT or custom else {}
        if kind in ("pages", "blogposts") and row.get("status"):
            params["status"] = row["status"]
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
                              listed=row if kind in ("pages", "blogposts") else None,
                              attachment=row if attachment else None)
        record = {**row, **(detail or {})}
        self.embedded(record, name, scope)
        self.many(name + "/properties", route + "/properties", scope=scope)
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
        if kind in ATTACHMENT_PARENTS:
            def attachment_job(item):
                expected = {"id": item["id"], ATTACHMENT_PARENTS[kind]: row["id"]}
                check_attachment(expected, item)
                self.jobs.add("attachments", {**item, **expected})
            self.many(name + "/attachments", route + "/attachments", scope=scope,
                      visit=attachment_job)
        if kind in TREE.values():
            self.many(name + "/direct-children", route + "/direct-children", scope=scope,
                      visit=self.tree_child)
        if kind == "databases":
            for path in ("fields", "views", "entries"):
                self.many(name + "/" + path, route + "/" + path, scope=scope)
        if custom:
            self.many(name + "/children", route + "/children", scope=scope, visit=self.discover(kind))
        if kind in ("pages", "blogposts", "attachments", "custom-content"):
            for c in COMMENTS if kind in ("pages", "blogposts") else COMMENTS[:1]:
                self.comment_list(c, route + "/" + c, owner=name)
        if kind in ("pages", "blogposts"):
            with self.out.history(name + "/history.jsonl") as reads:
                self.history(kind, record, name, route, scope, params.get("body-format"), reads=reads)
        elif kind in TEXT or custom or attachment:
            self.history(kind, record, name, route, scope, params.get("body-format"))

    def history(self, kind, row, name, route, scope, fmt, *, reads=None):
        attachment = kind == "attachments"
        _, current = confluence_storage(row)
        if attachment:
            self.attachment_file(row, name, scope, current, True)
        params = {"body-format": fmt} if fmt else {}
        seen = set()

        key = {"pages": "page", "blogposts": "blogpost", "custom-content": "custom"}.get(kind, "comment")
        bodies = 0

        def matches(entity, number):
            if not isinstance(entity, dict) or entity.get("status") == "draft" or str(entity.get("id")) != str(row["id"]):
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
                    nested = item.get(key)
                    if item.get("status") == "draft" or (isinstance(nested, dict) and nested.get("status") == "draft"):
                        continue
                    if number not in seen:
                        seen.add(number)
                        yield item

            def read_version(item):
                number = item["number"]
                label = member + "#" + segment(number)
                stem = name + "/versions/" + segment(number)
                def read(part, url, query=None):
                    def single():
                        # Version bodies can run on a different worker from the listing.
                        with history_reads(reads):
                            value = self.api.get(url, query)
                        yield value
                    return next(self.out.optional_rows(label + "/" + part, single(), scope=scope), None)

                detail = read("detail", route + "/versions/" + component(number))
                result = {"version": item}
                if detail is not None:
                    if (type(detail.get("number")) is int and detail["number"] == number
                            and detail.get("status") != "draft"):
                        result["detail"] = detail
                    else:
                        self.out.gap(label + "/detail", kind="jsonl", scope=scope,
                                     reason=f"Mismatched version metadata for revision {number}")
                if attachment:
                    if number != current:
                        self.attachment_file(row, name, scope, number, False)
                    return result, 0

                entity = item.get(key)
                # The detail endpoint can repeat the listing body or supply it on its own.
                nested = result.get("detail", {}).get(key)
                if isinstance(nested, dict) and "body" in nested:
                    if not matches(nested, number):
                        self.out.gap(label + "/detail", kind="jsonl", scope=scope,
                                     reason="Discarded unverified body from version metadata")
                    result["detail"] = {**detail, key: {k: v for k, v in nested.items() if k != "body"}}
                if not matches(entity, number):
                    # Reject inline text belonging to a different object or version.
                    if isinstance(entity, dict) and "body" in entity:
                        result["version"] = {**item, key: {k: v for k, v in entity.items() if k != "body"}}
                    entity = nested if matches(nested, number) else read(
                        "content", route, {**params, "version": number, "include-version": "true"})
                    if not matches(entity, number):
                        if entity is not None:
                            self.out.gap(label + "/content", kind="jsonl", scope=scope,
                                         reason=f"No matching object, revision {number} and {fmt} body in response")
                        return result, 0
                    result["content"] = entity
                if embedded := self.embedded(entity, stem, scope, inline=True):
                    result["embedded"] = embedded
                return result, 1

            for item, saved in bounded_map(self.revision_pool, read_version, unique(), self.out.workers):
                bodies += saved
                self.out.catalogs.observe(member, item["version"])
                yield item

        member = name + "/history.jsonl"
        if kind in COMMENTS:
            for item in self.out.optional_rows(member, rows(), scope=scope):
                self.comment_versions.add(name, dict(item, comment_type=kind, comment_id=row["id"]))
        else:
            self.out.rows(member, rows(), scope=scope)
        complete = member not in self.out.resources or self.out.resources[member]["status"] == "read"
        newest = max(seen, default=0)
        latest = max(newest, current or 0)
        if kind in ("pages", "blogposts") and current and newest > current:
            self.out.gap(name + "/detail.jsonl", kind="jsonl", scope=scope,
                         reason=f"Current revision {current} precedes visible revision {newest}")
        if latest and len(seen) < latest and complete:
            self.out.gap(member, kind="jsonl", scope=scope,
                         reason=f"Only {len(seen)} distinct revisions visible in range 1..{latest}; revisions may be purged or hidden")
        self.out.groups[scope] = {"current_version": current, "visible_versions": len(seen)}
        if not attachment:
            self.out.groups[scope]["version_bodies_saved"] = bodies
            if bodies < len(seen) and complete and len(seen) >= latest:
                self.out.gap(member, kind="jsonl", scope=scope, reason="Missing one or more revision bodies")

    def process(self, job):
        kind, row = job
        name = f"{kind}/{segment(row['id'])}"
        route = self.v2 + kind + "/" + component(row["id"])
        if kind == "groups":
            self.many(name + "/members", self.v1 + "group/" + component(row["id"]) + "/membersByGroupId",
                      offset=True, scope=name)
        elif kind in COMMENTS:
            self.comment(kind, row, name, route)
        elif kind == "spaces":
            self.space(row, name, route, name)
        else:
            self.content(kind, row, name, route, name)
        return kind


def export_fn(api, out, args):
    out.note("Drafts are excluded. Purged content or app internals may be inaccessible. Search indexing and concurrent edits can leave gaps.")
    if args.quick:
        out.note("Attachment binaries and space icons skipped by request.")
    progress = out.progress
    if progress:
        progress.phase("listing spaces and pages")
    with (closing(Jobs(out.tmp / "confluence-jobs.sqlite")) as jobs,
          closing(GroupedRows()) as comments, closing(GroupedRows()) as revisions,
          WorkPool(args.workers) as pool):
        export = Export(api, out, args, jobs)
        export.comment_rows, export.comment_versions = comments, revisions
        export.revision_pool = pool if args.workers > 1 else None
        export.inventory(pool)
        if progress:
            def context(p):
                counts, totals = p.counts, jobs.totals
                return (f"Spaces: {counts['spaces']}/{totals['spaces']}\n"
                        f"Comments: {counts['comments']}/{sum(totals[k] for k in COMMENTS)}\n"
                        f"Attachments: {counts['attachments']}/{totals['attachments']}")

            # Space and tree traversal can still discover more pages.
            jobs.progress = progress
            progress.items("pages", jobs.totals["pages"], context=context)
        site = pool.submit(export.site, pool)
        def drain():
            for kind in independent_reads(export.process, jobs.take, pool):
                if progress:
                    progress.advance(steps=int(kind == "pages"), count="comments" if kind in COMMENTS else kind)
        drain()
        jobs.release_deferred()
        drain()
        site.result()
        if progress:
            progress.advance(force=True)
            progress.phase("writing comment history")
        export.publish_comments()


def configure(parser):
    parser.add_argument("--custom-content-type", action="append", default=[], metavar="KEY",
                        help="Also enumerate this app content type directly (repeatable)")


if __name__ == "__main__":
    sys.exit(run_cli("confluence", export_fn, configure=configure))
