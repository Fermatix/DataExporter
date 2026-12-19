"""Guard atomic replacement without loading the old ZIP directory for ordinary refreshes."""
import hashlib
import json
import os
import re
from urllib.parse import urlsplit
from zipfile import BadZipFile, ZipFile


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
            yield key, "event"
            for field in ("added", "removed"):
                if isinstance(event.get(field), str):
                    yield key, field
        return
    kind = "page" if root.startswith("pages/") else "blogpost"
    for version in rows(root + "/versions.jsonl"):
        number = version["number"]
        yield number, "metadata"
        entity = version.get(kind) or {}
        body = (entity.get("body") or {}).get("storage") or {}
        if isinstance(body.get("value"), str) or f"{root}/versions/{number}/content.jsonl" in members:
            yield number, "body"


def lost_history(output, gaps, rows, members):
    """Compare only affected articles, including inline and separately saved bodies."""
    roots = set()
    for gap in gaps:
        if match := _HISTORY.fullmatch(gap["path"]):
            roots.add(match[1] or match[2])
    if not roots:
        return
    try:
        with ZipFile(output) as old:
            def previous(path):
                if path in old.NameToInfo:
                    with old.open(path) as data:
                        for line in data:
                            yield json.loads(line)

            for root in sorted(roots):
                available = set(_revisions(root, rows, members))
                for key, field in _revisions(root, previous, old.NameToInfo):
                    if (key, field) not in available:
                        return f"{root}: revision {key} ({field})"
    except (BadZipFile, EOFError, ValueError, KeyError, TypeError, AttributeError) as exc:
        raise RuntimeError("Could not verify previous article history. Previous ZIP preserved.") from exc
