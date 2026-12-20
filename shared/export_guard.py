"""Guard atomic replacement without loading the old ZIP directory for ordinary refreshes."""
from contextlib import contextmanager
import hashlib
import json
import os
import re
from urllib.parse import urlsplit
from zipfile import BadZipFile, ZipFile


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
            yield key, "event", 0
            for field in ("added", "removed"):
                if isinstance(event.get(field), str):
                    yield key, field, len(event[field])
        return
    kind = "page" if root.startswith("pages/") else "blogpost"
    for record in rows(combined if combined in members else root + "/versions.jsonl"):
        version = record["version"] if combined in members else record
        number = version["number"]
        yield number, "metadata", 0
        entity = record.get("content") or version.get(kind) or {}
        text = ((entity.get("body") or {}).get("storage") or {}).get("value")
        path = f"{root}/versions/{number}/content.jsonl"
        if not isinstance(text, str) and path in members:
            entity = next(iter(rows(path)), {})
            text = ((entity.get("body") or {}).get("storage") or {}).get("value")
        if isinstance(text, str):
            yield number, "body", len(text)


def lost_history(output, rows, members):
    """A successful but shortened response can also drop previously saved revisions."""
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
                available = {(key, field): length for key, field, length in _revisions(root, rows, members)}
                for key, field, length in _revisions(root, previous, old.NameToInfo):
                    if available.get((key, field), -1) < length:
                        return f"{root}: revision {key} ({field})"
    except (BadZipFile, EOFError, ValueError, KeyError, TypeError, AttributeError) as exc:
        raise RuntimeError("Could not verify previous article history. Previous ZIP preserved.") from exc


_PRIMARY = {
    "jira": ("issues.jsonl", "projects.jsonl", "projects/*/issues.jsonl"),
    "mattermost": ("channels.jsonl", "posts.jsonl", "channels/*/posts.jsonl"),
    "youtrack": ("issues.jsonl", "articles.jsonl", "projects.jsonl"),
    "confluence": ("pages.jsonl", "blogposts.jsonl",
                   "pages/*/detail.jsonl", "blogposts/*/detail.jsonl"),
    "trello": ("boards.jsonl", "workspaces.jsonl", "boards/*/board.jsonl", "boards/*/cards.jsonl"),
    "figma": ("files/*/document.jsonl",),
}


def _current_name(service, path):
    if service == "jira":
        if path == "inventory/site/projects.jsonl":
            return "projects.jsonl"
        return re.sub(r"^projects/([^/]+)\.jsonl$", r"projects/\1/issues.jsonl", path)
    if service == "confluence":
        return path.removeprefix("inventory/")
    if service == "trello":
        return {"member/boards.jsonl": "boards.jsonl", "member/organizations.jsonl": "workspaces.jsonl"}.get(path, path)
    if service == "youtrack" and path == "admin/projects.jsonl":
        return "projects.jsonl"
    return path


def binary_key(service, path):
    """Match saved attachments by stable ID across display-name changes."""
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
        return re.sub(r"^(boards/[^/]+)/cards/([^/]+)/attachments/", r"\1/attachments/\2/", path.rsplit("/", 1)[0])
    if service == "figma" and path.startswith("files/") and re.search(r"/(png|fills|svg|pdf)/", path):
        return path
    if path.startswith("member/assets/") or path.endswith(("/icon", "/thumbnail")) or "/embedded/" in path:
        return path


def _personal_only(old):
    """Exclude a removed draft file only if no working reference also used it."""
    from .export_index import IdSet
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


def protect_refresh(output, new, service, checkpoint):
    if not output.is_file() or service not in _PRIMARY:
        return
    from .export_index import IdSet

    primary = re.compile("|".join(re.escape(s).replace(r"\*", "[^/]+") for s in _PRIMARY[service]))

    def fail(reason):
        if checkpoint:
            checkpoint.discard_json()
        raise RuntimeError(f"{reason}. Previous ZIP preserved. Use a new EXPORT_DIR for an intentional removal.")

    try:
        with ZipFile(output) as old:
            for info in old.infolist():
                path = _current_name(service, info.filename)
                if info.file_size and primary.fullmatch(path):
                    member = new.NameToInfo.get(path)
                    if member is None or not member.file_size:
                        fail(f"Previously populated collection is now empty: {path}")
            saved = IdSet()
            for path in new.NameToInfo:
                if key := binary_key(service, path):
                    saved.add(key)
            personal = _personal_only(old) if service == "mattermost" else None
            for path in old.NameToInfo:
                if (key := binary_key(service, path)) and key not in saved and not _retired(service, path, personal):
                    fail(f"Missing previously saved file: {path}")
    except BadZipFile:
        if checkpoint:
            fail("Cannot verify previous archive")
