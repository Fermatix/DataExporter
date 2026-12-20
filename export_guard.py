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


_HISTORY = re.compile(r"(articles/[^/]+)/revisions\.jsonl|"
                      r"((?:pages|blogposts)/[^/]+)/versions(?:/[0-9]+/content)?\.jsonl")


def _revisions(root, rows, members):
    if root.startswith("articles/"):
        for event in rows(root + "/revisions.jsonl"):
            key = event["id"]
            yield key, "event", 0
            for field in ("added", "removed"):
                if isinstance(event.get(field), str):
                    yield key, field, len(event[field])
        return
    kind = "page" if root.startswith("pages/") else "blogpost"
    for version in rows(root + "/versions.jsonl"):
        number = version["number"]
        yield number, "metadata", 0
        entity = version.get(kind) or {}
        body = (entity.get("body") or {}).get("storage") or {}
        text = body.get("value")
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
    "jira": ("issues.jsonl", "inventory/site/projects.jsonl", "projects/*.jsonl"),
    "mattermost": ("channels.jsonl", "posts.jsonl", "channels/*/posts.jsonl"),
    "youtrack": ("issues.jsonl", "articles.jsonl", "admin/projects.jsonl"),
    "confluence": ("inventory/pages.jsonl", "inventory/blogposts.jsonl",
                   "pages/*/detail.jsonl", "blogposts/*/detail.jsonl"),
    "trello": ("member/boards.jsonl", "boards/*/board.jsonl", "boards/*/cards.jsonl"),
    "figma": ("files/*/document.jsonl",),
}


def binary_key(service, path):
    """Match saved attachments by stable ID across display-name changes."""
    if service == "jira" and path.startswith("attachments/"):
        return path.partition("-")[0]
    if service == "mattermost" and path.startswith(("files/", "inventory/emoji/")):
        return path.rsplit("/", 1)[0]
    if service == "youtrack" and "/files/" in path:
        return path.rsplit("/", 1)[0]
    if service == "confluence" and path.startswith("attachments/") and "/files/" in path:
        return path.rsplit("/", 1)[0]
    if service == "trello" and "/attachments/" in path:
        return path.rsplit("/", 1)[0]
    if service == "figma" and path.startswith("files/") and re.search(r"/(png|fills|svg|pdf)/", path):
        return path
    if path.startswith("member/assets/") or path.endswith(("/icon", "/thumbnail")) or "/embedded/" in path:
        return path


def protect_refresh(output, new, service, checkpoint):
    if not output.is_file() or service not in _PRIMARY:
        return
    from export_index import IdSet

    primary = re.compile("|".join(re.escape(s).replace(r"\*", "[^/]+") for s in _PRIMARY[service]))

    def fail(reason):
        if checkpoint:
            checkpoint.discard_json()
        raise RuntimeError(f"{reason}. Previous ZIP preserved. Use a new EXPORT_DIR for an intentional removal.")

    try:
        with ZipFile(output) as old:
            for info in old.infolist():
                path = info.filename
                if info.file_size and primary.fullmatch(path):
                    member = new.NameToInfo.get(path)
                    if member is None or not member.file_size:
                        fail(f"Previously populated collection is now empty: {path}")
            saved = IdSet()
            for path in new.NameToInfo:
                if key := binary_key(service, path):
                    saved.add(key)
            for path in old.NameToInfo:
                if (key := binary_key(service, path)) and key not in saved:
                    fail(f"Missing previously saved file: {path}")
    except BadZipFile:
        if checkpoint:
            fail("Cannot verify previous archive")
