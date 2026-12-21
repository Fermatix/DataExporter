"""Guard atomic replacement without loading the old ZIP directory for ordinary refreshes."""
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
import os
import re
import unicodedata
from urllib.parse import urlsplit
from zipfile import BadZipFile, ZipFile

from .export_index import IdSet, Index


@contextmanager
def output_lock(output):
    """Lock the destination independently of credentials, without locking the ZIP itself."""
    output.parent.mkdir(parents=True, exist_ok=True)
    path = output.with_name("." + output.name + ".lock")
    fd = os.open(path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            # A contender could have opened the old inode just before unlink.
            if not os.path.samestat(path.stat(), os.fstat(fd)):
                raise BlockingIOError
        except OSError as exc:
            raise RuntimeError(f"Cannot lock {output}; another export may be active.") from exc
        try:
            yield
        finally:
            if os.name != "nt":
                path.unlink(missing_ok=True)
    finally:
        os.close(fd)


def segment(value):
    value = str(value)
    if re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,100}", value) and not value.endswith(".") and not re.fullmatch(
            r"(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(\..*)?", value, re.I):
        return value
    # Keep useful extensions and readable names, while protecting against path
    # traversal, device names, normalization collisions and overlong ZIP names.
    leaf = re.split(r"[/\\]", value)[-1]
    clean = "".join(c if c.isalnum() or c in " ._-" else "_" for c in leaf).strip(" .")
    stem, suffix = os.path.splitext(clean)
    clipped = unicodedata.normalize("NFC", stem).encode()[:96].decode("utf-8","ignore")
    suffix = suffix if len(suffix.encode()) <= 20 else ""
    return "~" + hashlib.sha256(value.encode()).hexdigest()[:20] + "-" + clipped + suffix


def selection(server, account=None, **filters):
    url = urlsplit(server)
    host = url.hostname.lower()
    if ":" in host:
        host = f"[{host}]"
    if url.port and url.port != 443:
        host += f":{url.port}"
    result = {"server": f"{url.scheme}://{host}{url.path.rstrip('/')}", **filters}
    if account:
        result["account_id"] = str(account)
    return result


def stamp(source, mode, selection):
    data = json.dumps([source.lower(), mode, selection], sort_keys=True).encode()
    return b"DataExporter:1:" + hashlib.sha256(data).hexdigest().encode()


def check_selection(output, source, mode, selection):
    """The ZIP comment is at EOF, after the two-byte comment length."""
    if not os.path.lexists(output):
        return
    expected = stamp(source, mode, selection)
    if output.is_file() and not output.is_symlink():
        with output.open("rb") as f:
            length = len(expected)
            if f.seek(0, os.SEEK_END) >= length + 22:
                f.seek(-length - 22, os.SEEK_END)
                end = f.read()
                if (end[:4] == b"PK\x05\x06" and int.from_bytes(end[20:22], "little") == length
                        and end[22:] == expected):
                    return
    raise RuntimeError("Export selection differs or the previous archive has no selection metadata. "
                       "Previous ZIP preserved. Use another EXPORT_DIR or --output.")


_HISTORY = re.compile(r"(?:articles/[^/]+/(?:revisions|history)|"
                      r"(?:pages|blogposts)/[^/]+/(?:versions|history))\.jsonl")


def _revisions(root, rows, members):
    combined = root + "/history.jsonl"
    if root.startswith("articles/"):
        for event in rows(combined if combined in members else root + "/revisions.jsonl"):
            key = event["id"]
            yield key, "event", True
            for field in ("added", "removed"):
                if isinstance(event.get(field), str):
                    yield key, field, hashlib.sha256(event[field].encode()).digest()
        return
    kind = "page" if root.startswith("pages/") else "blogpost"
    for record in rows(combined if combined in members else root + "/versions.jsonl"):
        version = record["version"] if combined in members else record
        number = version["number"]
        yield number, "metadata", True
        entity = record.get("content") or version.get(kind) or {}
        text = ((entity.get("body") or {}).get("storage") or {}).get("value")
        path = f"{root}/versions/{number}/content.jsonl"
        if not isinstance(text, str) and path in members:
            entity = next(iter(rows(path)), {})
            text = ((entity.get("body") or {}).get("storage") or {}).get("value")
        if isinstance(text, str):
            yield number, "body", hashlib.sha256(text.encode()).digest()


def lost_history(output, rows, members):
    """Revision IDs are immutable. Compare the source text even when its length is unchanged."""
    try:
        with ZipFile(output) as old:
            roots = (p.rsplit("/", 1)[0] for p in old.NameToInfo
                     if p.count("/") == 2 and _HISTORY.fullmatch(p))
            def previous(path):
                if path in old.NameToInfo:
                    with old.open(path) as data:
                        for line in data:
                            yield json.loads(line)

            for root in roots:
                available = {(key, field): value for key, field, value in _revisions(root, rows, members)}
                for key, field, value in _revisions(root, previous, old.NameToInfo):
                    if available.get((key, field)) != value:
                        yield root, f"{root}: revision {key} ({field})"
                        break
    except (BadZipFile, EOFError, ValueError, KeyError, TypeError, AttributeError) as exc:
        raise RuntimeError("Could not verify previous article history. Previous ZIP preserved.") from exc


_PRIMARY = {
    "jira": ("issues.jsonl", "projects.jsonl", "projects/*/issues.jsonl"),
    "mattermost": ("channels.jsonl", "posts.jsonl", "channels/*/posts.jsonl"),
    "youtrack": ("issues.jsonl", "articles.jsonl", "projects.jsonl"),
    "confluence": ("pages.jsonl", "blogposts.jsonl",
                   "pages/*/detail.jsonl", "blogposts/*/detail.jsonl",
                   "databases/*/entries.jsonl", "databases/*/views.jsonl", "databases/*/fields.jsonl"),
    "trello": ("boards.jsonl", "workspaces.jsonl", "boards/*/board.jsonl", "boards/*/cards.jsonl"),
    "figma": ("files/*/document.jsonl",),
}

# These members are written even for an empty list. A missing member means
# that the reader did not run, not that the last label or checklist was removed.
_COLLECTIONS = {
    "youtrack": r"workItems|issues/[^/]+/(?:customFields|timeTracking/workItems|tags|links|sprints|vcsChanges)",
    "trello": r"boards/[^/]+/(?:checklists|labels|lists|customFields)",
    "confluence": r"(?:pages|blogposts)/[^/]+/(?:labels|properties)",
}
_COLLECTIONS = {service: re.compile(r"(?:" + paths + r")\.jsonl") for service, paths in _COLLECTIONS.items()}

# Only these JSONL members need to be read from the previous archive. A stable
# identity belongs to the underlying object, not its position in a listing.
_TRACKED = {
    "jira": r"issues|(?:archived-)?projects|projects/[^/]+/(?:history|issue-details)|development/pull-requests",
    "mattermost": r"channels|posts|calls|channels/[^/]+/(?:history|reactions)|inventory/post/[^/]+/(?:edit_history|reactions)",
    "trello": r"boards|workspaces|boards/[^/]+/cards|(?:boards|workspaces)/[^/]+/history",
    "youtrack": r"projects|issues|articles|(?:issues|articles)/activities|(?:issues|articles)/[^/]+/comments|issues/[^/]+/activities|"
                r"(?:projects/[^/]+|issues/unassigned)/history",
    "confluence": r"spaces-(?:current|archived)|(?:pages|blogposts)(?:-archived|-trashed|-deleted)?|attachments|"
                  r"databases/[^/]+/(?:fields|views|entries)|"
                  r"(?:[^/]+/[^/]+|unassigned-comments)/comments(?:-history)?|(?:attachments|custom-content)/[^/]+/history|"
                  r"(?:footer-comments|inline-comments|custom-content|attachments)/[^/]+/versions(?:/[^/]+/content)?",
    "figma": r"(?:teams|folders)/[^/]+/(?:folders|children|files)|files/[^/]+/(?:document|history|comments|versions(?:/[^/]+)?)",
}
_TRACKED = {service: re.compile(r"(?:" + paths + r")\.jsonl") for service, paths in _TRACKED.items()}


def tracked(service, path):
    return service in _TRACKED and _TRACKED[service].fullmatch(path)


class ActivityChecks:
    """One bounded index entry per YouTrack event, independent of project moves."""
    matches = re.compile(r"(?:(?:issues|articles|issues/[^/]+)/activities|"
                         r"(?:projects/[^/]+|issues/unassigned)/history)\.jsonl").fullmatch

    def __init__(self, replacing):
        self.replacing = replacing
        self.events = Index()
        self.issues = IdSet()
        self.digests = {}

    @staticmethod
    def event(path, row):
        if "issue_id" in row:
            owner, event = "issue/" + segment(row["issue_id"]), row["activity"]
        elif path.count("/") == 2:  # Older archives stored activities per issue.
            owner, event = "issue/" + path.split("/")[1], row
        else:
            owner, event = path.split("/")[0], row
        return owner + "/" + event["id"], event

    @staticmethod
    def fingerprint(value):
        # Activity values are immutable, embedded profiles and their order are not.
        if isinstance(value, str):
            return hashlib.sha256(value.encode()).hexdigest()
        if value is None or value == []:
            return None
        if isinstance(value, dict):
            return "id:" + str(value["id"]) if value.get("id") is not None else True
        if isinstance(value, list):
            if len(value) == 1 and isinstance(value[0], dict) and value[0].get("id") is not None:
                return "one:" + str(value[0]["id"])
            # Preserve multiplicity even for entries without an ID.
            keys = sorted(str(ActivityChecks.fingerprint(item)) for item in value)
            return "list:" + hashlib.sha256(json.dumps(keys).encode()).hexdigest()
        return "value:" + json.dumps(value)

    def add(self, path, row):
        key, event = self.event(path, row)
        if "issue_id" in row:
            self.issues.add(row["issue_id"])
        fields = None
        if self.replacing:
            fields = (self.fingerprint(event.get("added")), self.fingerprint(event.get("removed")))
        if not self.events.insert(key, fields):
            raise ValueError(f"{path}: duplicate activity {key}")

    def check_previous(self, path, row, fail):
        key, event = self.event(path, row)
        current = self.events.get(key)
        if current is None:
            fail(f"Missing previously saved activity in {path}: {key}")
        for field, value in zip(("added", "removed"), current):
            before = self.fingerprint(event.get(field))
            if before is not None and (value is None or before is not True and before != value):
                fail(f"Changed or missing {field} for event {event['id']} in {path}")


def _jira_sections(row):
    sections = {"watchers.json": row.get("watchers"), "votes.json": row.get("votes"),
                "remote-links.jsonl": row.get("remoteLinks"), "properties.jsonl": row.get("properties"),
                "development.json": row.get("development")}
    for field, value in (row.get("service") or {}).items():
        suffix = "json" if field == "request" else "jsonl"
        sections[f"service/{field}.{suffix}"] = value
    return sections


def _partial_detail(identity, value):
    data = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return (*identity, hashlib.sha256(data).hexdigest())


def _jira_details(path, row, inventory):
    """A complete, now empty list is legitimate; a failed read is not."""
    issue = str(row.get("id") or row["key"])
    prefix = f"{path}#{row.get('key') or issue}/"
    for field, value in _jira_sections(row).items():
        if value is None:
            continue
        identity = ("issue detail", issue, field)
        if inventory is None:  # Previous archive: protect data, not empty collections.
            if not value:
                continue
            if field == "watchers.json" and not (value.get("watchers") or value.get("watchCount")):
                continue
            if field == "votes.json" and not (value.get("voters") or value.get("votes")):
                continue
            if field == "development.json" and not any(
                    values for name, values in value.items() if name != "summary"):
                # Empty panels can have a nonempty summary of zero counters.
                if not any(isinstance(section, dict) and (section.get("overall") or section).get("count")
                           for section in value.get("summary", {}).values()):
                    continue
            yield identity
        else:
            status = inventory.get(prefix + field, {}).get("status")
            if status == "complete":
                yield identity
            elif status == "partial" and value:
                # An account may always see only a subset of users/properties.
                # Allow the same partial response again, never a smaller subset.
                yield _partial_detail(identity, value)


def _geometry(root, version, document):
    """Keep bounded fingerprints for node structure, text and optional geometry."""
    digests = {}
    pending = [document]
    while pending:
        node = pending.pop()
        children = node.get("children") or ()
        pending.extend(children)
        if version is not None and (node.get("id") or children or "characters" in node):
            if "nodes/text" not in digests:
                digests["nodes/text"] = hashlib.sha256()
            digests["nodes/text"].update(json.dumps(
                [node.get("id"), node.get("type"), len(children), node.get("characters")],
                ensure_ascii=False, separators=(",", ":")).encode())
        for field in ("fillGeometry", "strokeGeometry"):
            paths = node.get(field)
            if not paths:
                continue
            if field not in digests:
                digests[field] = hashlib.sha256()
            digests[field].update(json.dumps([node.get("id"), paths], sort_keys=True,
                                              separators=(",", ":")).encode())
    for field, digest in digests.items():
        yield "geometry", root, version, field, digest.hexdigest()


def _edit_ids(post, edits, occurrences):
    # Mattermost can return several revisions with the original post ID, even
    # with identical timestamps. Preserve identical copies as a multiset too.
    for edit in edits:
        identity = _partial_detail(("edit", post, edit["id"], edit.get("edit_at")),
                                   [edit.get("message"), edit.get("file_ids")])
        occurrences[identity] += 1
        yield (*identity, occurrences[identity])


def comment_text(service, row):
    """Read the native comment field without coercing nulls or malformed values."""
    if service == "trello":
        data = row.get("data")
        value = data.get("text") if isinstance(data, dict) else None
    else:
        value = row.get("text" if service == "youtrack" else "message")
    return value if isinstance(value, str) else None


# Retained IDs are JSON arrays, so this prefix cannot collide with a real ID.
NO_COMMENT_TEXT = "no-text:"


def missing_comment_text(service, identity, row):
    if service == "trello":
        return (identity[0] in ("boards action", "workspaces action")
                and row.get("type") in (None, "commentCard") and not comment_text(service, row))
    return (service in ("youtrack", "figma") and identity[0] == "comment"
            and row.get("deleted") is not True and not comment_text(service, row))


def identities(service, path, row, full, *, inventory=None, replacing=True, legacy_edits=None):
    """Yield stable IDs and distinguish a saved revision body from metadata alone."""
    root, _, leaf = path.removesuffix(".jsonl").rpartition("/")
    key = row.get("id") or row.get("key")
    if not root and leaf != "calls":
        if key is not None:
            yield leaf.removeprefix("archived-").partition("-")[0], str(key)
        if service != "jira" or leaf != "issues" or not full:
            return
        fields = row.get("fields") or {}
        for field, collection in (("comment", "comments"), ("worklog", "worklogs")):
            group = fields.get(field)
            if isinstance(group, dict):
                for item in group.get(collection) or ():
                    if item.get("id") is not None:
                        yield field, str(key), str(item["id"])
        # Older archives included the changelog on the issue itself.
    if service == "jira":
        if path == "development/pull-requests.jsonl":
            url = row["url"]
            yield "pull request", url
            for issue in row["issues"]:
                yield "linked issue", url, issue
            for field in ("comments", "reviews", "review_comments", "discussions"):
                for entry in row.get(field, ()):
                    yield field, url, str(entry["id"])
                    if field == "discussions":
                        for note in entry["notes"]:
                            yield "note", url, str(note["id"])
            if (row.get("diff") or {}).get("status") == "saved":
                yield "complete diff", url
            if not row.get("gaps"):
                yield "complete review", url
            return
        if leaf == "issue-details":
            if replacing:
                yield from _jira_details(path, row, inventory)
            return
        for item in (row.get("changelog") or {}).get("histories") or ():
            identity = ("changelog", str(key), str(item["id"]))
            yield identity
            if replacing and item.get("items"):
                # The search preview may retain an ID but omit its actual changes.
                yield _partial_detail((*identity, "items"), item["items"])
    elif service == "mattermost":
        post = row.get("post_id")
        if leaf == "edit_history":
            original = row.get("original_id") or root.split("/")[-1].removeprefix("id-")
            yield from _edit_ids(original, (row,), legacy_edits if legacy_edits is not None else Counter())
        elif leaf == "history":
            yield from _edit_ids(post, row["edit_history"], Counter())
        elif leaf == "reactions":
            yield "reaction", post, row.get("user_id"), row.get("emoji_name")
        elif leaf == "calls":
            if not row.get("unmatched"):
                yield "call", post
                for user in row.get("participants") or ():
                    yield "participant", post, user
            for group in ("recordings", "transcriptions", "captions"):
                for item in row.get(group) or ():
                    for field in ("job_id", "file_id"):
                        if item.get(field):
                            yield group, field, item[field]
                            if not row.get("unmatched"):
                                yield "call asset", post, group, field, item[field]
    elif service == "trello":
        yield ("cards" if leaf == "cards" else root.split("/")[0] + " action"), key
    elif service == "youtrack":
        yield "comment", root, key
    elif service == "confluence":
        if root.startswith("databases/") and leaf in ("fields", "views", "entries"):
            if key is not None:
                yield "database", root, leaf, str(key)
            return
        if leaf in ("versions", "content"):
            # v2 split revision bodies into separate members.
            owner = root.partition("/versions/")[0]
            kind, target = owner.split("/")
            version = row if leaf == "versions" else row["version"]
            if version.get("status") == "draft" or row.get("status") == "draft":
                return
            row = {"version": version, "content": row if leaf == "content" else None}
            leaf = "history"
            root = owner
            if kind in ("inline-comments", "footer-comments"):
                row.update(comment_type=kind, comment_id=target)
                leaf = "comments-history"
        if leaf == "history":
            identity = ("version", root, row["version"]["number"])
            entity = row.get("content") or row["version"].get("custom") or {}
        else:
            comment = (row["comment_type"], str(row["comment_id"]))
            if leaf == "comments":
                yield comment
                return
            identity = (*comment, row["version"]["number"])
            entity = row.get("content") or row["version"].get("comment") or {}
        yield identity
        for fmt, body in (entity.get("body") or {}).items():
            if isinstance(body, dict) and isinstance(body.get("value"), str):
                if replacing:
                    yield (*identity, "body", fmt, hashlib.sha256(body["value"].encode()).hexdigest())
                else:
                    yield (*identity, "body")
                    break
    elif service == "figma":
        if leaf == "document":
            if replacing and isinstance(row.get("document"), dict):
                version = row.get("version")
                yield "current version", root, version
                for _, owner, version, field, digest in _geometry(root, version, row["document"]):
                    yield "current geometry", owner, version, field, digest
        elif leaf == "versions":
            yield "version", root, row["id"]
        elif root.count("/") == 2 and root.endswith("/versions"):
            yield "document", root.removesuffix("/versions"), row["version"]
            if replacing and isinstance(row.get("document"), dict):
                yield from _geometry(root.removesuffix("/versions"), row["version"], row["document"])
        elif leaf == "history":
            version = row["version"]["id"]
            yield "version", root, version
            if isinstance((row.get("file") or {}).get("document"), dict):
                yield "document", root, version
                if replacing:
                    yield from _geometry(root, version, row["file"]["document"])
        elif leaf == "comments":
            yield "comment", root, key
        else:
            yield ("file" if leaf == "files" else "folder"), key


def _current_name(service, path):
    if service == "jira":
        if path == "inventory/site/projects.jsonl":
            return "projects.jsonl"
        return re.sub(r"^projects/([^/]+)\.jsonl$", r"projects/\1/issues.jsonl", path)
    if service == "confluence":
        return path.removeprefix("inventory/")
    if service == "trello":
        if re.fullmatch(r"(?:boards|workspaces)/[^/]+/(?:cards/[^/]+/)?actions\.jsonl", path):
            return "/".join(path.split("/")[:2]) + "/history.jsonl"
        return {"member/boards.jsonl": "boards.jsonl", "member/organizations.jsonl": "workspaces.jsonl"}.get(path, path)
    if service == "youtrack" and path == "admin/projects.jsonl":
        return "projects.jsonl"
    return path


def binary_key(service, path):
    """Match saved attachments by stable ID across display-name changes."""
    if service == "jira" and path.startswith("development/diffs/"):
        return path
    if service == "jira" and path.startswith("attachments/"):
        return path.partition("-")[0]
    if service == "mattermost" and path.startswith("inventory/emoji/"):
        key = path.split("/")[2]
        return "emoji/" + (key[3:] if key.startswith("id-") else "~" + key.removeprefix("sha256-"))
    if service == "mattermost" and path.startswith("emoji/") and path != "emoji/emoji.jsonl":
        return path.rsplit(".", 1)[0]
    if service == "mattermost" and path.startswith("files/"):
        return path.rsplit("/", 1)[0]
    if service == "youtrack" and "/files/" in path:
        return path.rsplit("/", 1)[0]
    if service == "confluence" and path.startswith("attachments/") and "/files/" in path:
        return path.rsplit("/", 1)[0]
    if service == "confluence" and "/embedded/" in path:
        if path.startswith(("inline-comments/", "footer-comments/")):
            return "comment-image/" + hashlib.sha256(path.encode()).hexdigest()
        if "/embedded/comments/" in path:
            return "comment-image/" + path.rsplit("/", 1)[1]
    if service == "trello" and "/attachments/" in path:
        # A card keeps its ID and uploaded files when it moves between boards.
        key = re.sub(r"^boards/[^/]+/", "", path.rsplit("/", 1)[0])
        return re.sub(r"^cards/([^/]+)/attachments/", r"attachments/\1/", key)
    if service == "figma" and path.startswith("files/") and re.search(r"/(png|fills|svg|pdf)/", path):
        return path
    if path.startswith("member/assets/") or path.endswith(("/icon", "/thumbnail")) or "/embedded/" in path:
        return path


def _corrected_call_assets(old, new):
    """Prove a legacy thread-root link was already contradicted by the bot reply."""
    def replies(archive):
        with archive.open("posts.jsonl") as stream:
            for line in stream:
                post = json.loads(line)
                if post.get("type") not in ("custom_calls_recording", "custom_calls_transcription"):
                    continue
                props = post.get("props")
                parent = props.get("call_post_id") if isinstance(props, dict) else None
                root = post.get("root_id")
                if parent and root and parent != root:
                    yield post["id"], (post.get("channel_id"), root, parent, post["type"])

    prior = Index()
    for reply, link in replies(old):
        prior[reply] = link
    confirmed = Index()
    for reply, link in replies(new):
        if prior.get(reply) == link:
            confirmed[reply] = link
    corrected = IdSet()
    with new.open("calls.jsonl") as stream:
        for line in stream:
            call = json.loads(line)
            for group in ("recordings", "transcriptions", "captions"):
                for item in call.get(group) or ():
                    reply = item.get("post_id")
                    link = reply and confirmed.get(reply)
                    if not link or (call.get("channel_id"), call.get("post_id")) != (link[0], link[2]):
                        continue
                    for field in ("job_id", "file_id"):
                        if item.get(field):
                            corrected.add(json.dumps([link[1], group, field, item[field], reply]))
    return corrected


def _personal_only(old):
    """Exclude a removed draft file only if no working reference also used it."""
    personal, work = IdSet(), IdSet()
    if "files.jsonl" in old.NameToInfo and any(name.startswith("inventory/") for name in old.NameToInfo):
        with old.open("files.jsonl") as stream:
            for line in stream:
                row = json.loads(line)
                name = row.get("archive_path")
                if name:
                    target = personal if row.get("origin") in ("draft", "scheduled_post") else work
                    target.add(name)
        for name in work:
            personal.pop(name, None)
    return personal


def _retired(service, path, personal):
    if service == "mattermost":
        return path in personal
    if service == "trello":
        return path.startswith("member/assets/")
    if service == "confluence":
        return bool(re.match(r"^(pages|blogposts)/[^/]+/draft/embedded/", path))
    if service == "figma":
        return bool(re.match(r"^files/[^/]+/versions/[^/]+/png/", path))
    return False


def _embedded_signatures(archive, paths):
    """Rotated links are equivalent only within the same owner and revision."""
    owners = Index()
    if any("/embedded/comments/" in p for p in paths):
        for name in archive.NameToInfo:
            if not name.endswith(("/comments.jsonl", "/comments-history.jsonl")):
                continue
            with archive.open(name) as stream:
                for line in stream:
                    row = json.loads(line)
                    for image in row.get("embedded") or ():
                        path = image.get("archive_path")
                        if path in paths:
                            owners[path] = [row["comment_type"], row["comment_id"],
                                            (row.get("version") or {}).get("number")]
    for path in paths:
        owner = path.partition("/embedded/")[0]
        comment = owners.get(path)
        if "/embedded/comments/" in path and not comment:
            yield path, path
            continue
        digest = hashlib.sha256()
        with archive.open(path) as stream:
            while block := stream.read(256 * 1024):
                digest.update(block)
        yield path, json.dumps([owner, comment, digest.hexdigest()])


def _lost_image(old, new, missing):
    # Match one-to-one. An unchanged neighbouring copy cannot hide a removal.
    added = IdSet()
    for path in new.NameToInfo:
        if "/embedded/" in path and path not in old.NameToInfo:
            added.add(path)
    counts = Index()
    for _, key in _embedded_signatures(new, added):
        counts[key] = counts.get(key, 0) + 1
    for path, key in _embedded_signatures(old, missing):
        if not counts.get(key):
            return path
        counts[key] -= 1


def _filled(value):
    return value is not None and value != "" and value != [] and value != {}


def _field_present(value, path):
    if not path:
        return _filled(value)
    if isinstance(value, list):
        return any(_field_present(v, path) for v in value)
    return isinstance(value, dict) and _field_present(value.get(path[0]), path[1:])


class FailedSections:
    """Map a failed subrequest to just the affected records inside a combined JSONL."""
    def __init__(self, service, report):
        self.service = service
        self.members = set()
        self.fields = Index()
        self.directory = False

        def watch(member, key, fields):
            self.members.add(member)
            index = json.dumps([member, key])
            self.fields[index] = self.fields.get(index, []) + fields

        for gap in report.get("gaps", ()):
            path = gap["path"]
            member, _, suffix = path.partition("#")
            if service == "jira" and path.startswith("issues/") and path.endswith(
                    ("/comment", "/worklog", "/comments", "/worklogs")):
                _, issue, field = path.split("/", 2)
                watch("issues.jsonl", issue, [field.removesuffix("s")])
            elif service == "trello" and member.endswith("/history.jsonl") and suffix == "board":
                self.members.add(member)
            elif service == "youtrack" and suffix.startswith("fields/"):
                spec = report["resources"][path]["projection"]
                for key in spec["ids"] or [None]:
                    watch(member, [spec["owner"], key], spec["fields"])
            elif path in ("users.jsonl", "users.jsonl#directory") and service in ("mattermost", "youtrack"):
                if gap.get("profile_id"):
                    watch(member, str(gap["profile_id"]), ["profile"])
                else:
                    self.directory = True
                    self.members.add(member)
            elif service == "figma" and member.endswith("/reactions.jsonl") and suffix:
                watch(member, suffix, ["reaction"])
            elif service == "trello" and member.endswith("/cards.jsonl") and "/" in suffix:
                card, field = suffix.split("/", 1)
                watch("cards.jsonl", card, [field])
            elif service == "confluence" and member.startswith(("inline-comments/", "footer-comments/")):
                if suffix in ("detail", "properties", "operations", "likes/users", "likes/count"):
                    watch("comments.jsonl", member, [suffix])

    def group(self, path):
        if not self.members:
            return None
        # Cards can change boards, replies can move between comment groups.
        if path in self.members:
            return path
        if self.service in ("trello", "confluence"):
            path = path.rsplit("/", 1)[-1]
        return path if path in self.members else None

    def identities(self, member, row):
        def watched(key):
            return self.fields.get(json.dumps([member, key]), ())

        uid = str(row.get("id"))
        if member == "users.jsonl" and (self.directory or watched(uid)):
            for name, value in row.items():
                if name != "source" and _filled(value):
                    yield "profile", uid, name
        if self.service == "jira":
            for field in watched(str(row.get("key") or uid)):
                collection = (row.get("fields") or {}).get(field) or {}
                for item in collection.get(field + "s") or ():
                    for attr in (("body",) if field == "comment" else ("timeSpentSeconds", "started", "comment")):
                        if item.get(attr) is not None:
                            yield _partial_detail(("section", uid, field, str(item.get("id")), attr), item[attr])
        elif self.service == "trello" and member.endswith("/history.jsonl"):
            for reaction in row.get("reactions") or ():
                yield _partial_detail(("reaction", member, uid), reaction)
        elif self.service == "youtrack":
            record = row.get("activity") or row
            owner = row.get("issue_id") or row.get("comment_id")
            key = str(record["id"]) if record.get("id") is not None else None
            for field in watched([owner, key]):
                if _field_present(record, field.split(".")):
                    yield "projected field", member, owner, key, field
        elif self.service == "figma":
            comment = str(row["comment_id"])
            if watched(comment):
                yield _partial_detail(("reaction", member, comment), row)
        elif self.service in ("trello", "confluence"):
            key = (segment(uid) if self.service == "trello" else
                   row["comment_type"] + "/" + segment(row["comment_id"]))
            for field in watched(key):
                value = row
                for part in field.split("/"):
                    value = value.get(part) if isinstance(value, dict) else None
                if _filled(value):
                    yield _partial_detail(("section", key, field), value)


def protect_refresh(output, new, service, checkpoint, *, retained=None, full=True, report=None, sections=None,
                    activities=None):
    if not output.is_file() or service not in _PRIMARY:
        return
    primary = re.compile("|".join(re.escape(s).replace(r"\*", "[^/]+") for s in _PRIMARY[service]))

    def fail(reason):
        if checkpoint:
            checkpoint.discard_json()
        raise RuntimeError(f"{reason}. Previous ZIP preserved. Use a new EXPORT_DIR for an intentional removal.")

    try:
        with ZipFile(output) as old:
            # Compare failed reads against actual previously saved data. A
            # successful empty response, or a gap that was already empty, is OK.
            for gap in (report or {}).get("gaps", ()):
                path = gap["path"]
                if path not in old.NameToInfo or not path.endswith((".json", ".jsonl")):
                    continue
                prior = old.getinfo(path)
                current = new.NameToInfo.get(path)
                if not prior.file_size or (current and (prior.file_size, prior.CRC) == (current.file_size, current.CRC)):
                    continue
                # Combined files have per-record protection below. A missing
                # profile, for instance, need not invalidate a whole directory.
                if path in ("users.jsonl", "channels.jsonl") or tracked(service, path):
                    continue
                fail(f"Incomplete previously saved collection: {path} ({gap['reason']})")
            collections = _COLLECTIONS.get(service)
            corrected_calls = None
            for info in old.infolist():
                path = _current_name(service, info.filename)
                if info.file_size and collections and collections.fullmatch(path) and path not in new.NameToInfo:
                    fail(f"Missing previously saved collection: {path}")
                if info.file_size and primary.fullmatch(path):
                    member = new.NameToInfo.get(path)
                    # The last card can move away; the ID check below still requires it.
                    moved_cards = service == "trello" and path.endswith("/cards.jsonl") and retained is not None
                    if member is None or (not member.file_size and not moved_cards):
                        fail(f"Previously populated collection is now empty: {path}")
                group = sections.group(path) if sections else None
                protected = tracked(service, path)
                if retained is not None and (protected or group):
                    activity = activities and activities.matches(path)
                    legacy_edits = Counter() if path.endswith("/edit_history.jsonl") else None
                    with old.open(info) as stream:
                        for line in stream:
                            row = json.loads(line)
                            if group:
                                for identity in sections.identities(group, row):
                                    if json.dumps(identity) not in retained:
                                        kind, *parts = identity
                                        if kind in ("reaction", "section"):
                                            parts.pop()  # Internal digest, not a record ID.
                                        detail = " / ".join(str(p) for p in parts if p is not None and p != path)
                                        fail(f"Incomplete previously saved {kind} in {path}: {detail}")
                            if not protected:
                                continue
                            if activity:
                                activities.check_previous(path, row, fail)
                                continue
                            for identity in identities(service, path, row, full, legacy_edits=legacy_edits):
                                key = json.dumps(identity)
                                if key not in retained:
                                    if NO_COMMENT_TEXT + key in retained:
                                        if not comment_text(service, row) or row.get("deleted") is True:
                                            continue
                                        fail(f"Missing previously saved comment text in {path}: {identity[-1]}")
                                    if identity[0] == "call asset":
                                        if corrected_calls is None:
                                            corrected_calls = _corrected_call_assets(old, new)
                                        _, post, group, field, value = identity
                                        if any(item.get(field) == value and
                                               json.dumps([post, group, field, value, item.get("post_id")]) in corrected_calls
                                               for item in row[group]):
                                            continue
                                    if identity[0] == "changelog" and len(identity) > 3:
                                        fail(f"Changed or missing changelog items in {path} for issue {identity[1]}, "
                                             f"event {identity[2]}")
                                    if service == "confluence" and len(identity) > 3 and identity[3] == "body":
                                        fail(f"Changed or missing revision body in {path}: {identity[:3]}")
                                    if identity[0] == "current version":
                                        continue
                                    if identity[0] == "current geometry":
                                        key = identity[1].split("/")[1]
                                        if identity[3] != "nodes/text" and (report or {}).get("groups", {}).get(key, {}).get("geometry_unavailable"):
                                            fail(f"Missing current vector geometry for {key}")
                                        version = ("current version", *identity[1:3])
                                        if json.dumps(version) not in retained:
                                            continue  # An edited design can legitimately have different paths.
                                        fail(f"Changed or missing {identity[3]} for {identity[1]} version {identity[2]}")
                                    if identity[0] == "issue detail":
                                        value = _jira_sections(row)[identity[2]]
                                        if json.dumps(_partial_detail(identity, value)) in retained:
                                            continue
                                    if identity[0] == "geometry":
                                        fail(f"Changed or missing {identity[3]} for {identity[1]} version {identity[2]}")
                                    fail(f"Missing previously saved record in {path}: {identity}")
                            del row, line
            saved = IdSet()
            for path in new.NameToInfo:
                if key := binary_key(service, path):
                    saved.add(key)
            personal = _personal_only(old) if service == "mattermost" else None
            missing = IdSet()
            for path in old.NameToInfo:
                if (key := binary_key(service, path)) and key not in saved and not _retired(service, path, personal):
                    if service == "confluence" and "/embedded/" in path:
                        missing.add(path)
                        continue
                    fail(f"Missing previously saved file: {path}")
            if missing and (path := _lost_image(old, new, missing)):
                fail(f"Missing previously saved file: {path}")
    except BadZipFile:
        if checkpoint:
            fail("Cannot verify previous archive")
