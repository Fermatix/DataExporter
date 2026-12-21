"""Export Figma documents, rendered PNGs and image assets."""
from __future__ import annotations

from collections import deque
from contextlib import nullcontext
from http.client import HTTPException
import os
from pathlib import Path
import re
import socket
import ssl
import struct
import sys
from threading import Lock
from urllib.parse import urlsplit
import zlib

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.export_guard import FIGMA_PAINTS
from shared.export_support import WorkPool
from shared.export_run import checked_pages, validate_download
from shared.export_stop import check_stop
from shared.service_export import download_asset, read_object, ApiError, InvalidDownload, run_cli, segment


def valid_key(raw):
    if not isinstance(raw, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,160}", raw):
        raise ValueError("Invalid Figma file, team or folder ID.")
    return raw


def container_id(raw, kind):
    """Accept a team or project ID, or the browser link that contains it."""
    if "://" not in raw:
        return valid_key(raw)
    url = urlsplit(raw)
    parts = url.path.strip("/").split("/")
    markers = ("team",) if kind == "team" else ("project", "folder")
    if url.scheme == "https" and url.hostname in ("figma.com", "www.figma.com"):
        for index, part in enumerate(parts[:-1]):
            if part in markers:
                return valid_key(parts[index + 1])
    raise ValueError(f"Expected a Figma {kind} link such as https://www.figma.com/files/{markers[0]}/ID/... or a {kind} ID.")


def file_key(raw):
    if "://" not in raw:
        return valid_key(raw)
    url = urlsplit(raw)
    parts = url.path.strip("/").split("/")
    if url.scheme != "https" or url.hostname not in ("figma.com", "www.figma.com") or len(parts) < 2:
        raise ValueError("Expected a Figma design link or file key.")
    if parts[0] not in ("design","file","board","slides","proto","site","make","buzz","deck"):
        raise ValueError("Unrecognized Figma file link.")
    if len(parts) >= 4 and parts[2] == "branch":
        return valid_key(parts[3])
    return valid_key(parts[1])


def configure(p):
    for opt, env, desc in (("file","FIGMA_FILES","file keys or design URLs"),("team","FIGMA_TEAMS","team IDs or team links"),
                           ("folder","FIGMA_FOLDERS","project (folder) IDs or links")):
        p.add_argument("--"+opt, action="append", default=os.environ.get(env,"").split(),
                       help=f"Repeat for multiple {desc}; or set {env} (space-separated).")


def records(obj, field):
    rows = obj.get(field)
    if not isinstance(rows, list) or not all(isinstance(item, dict) for item in rows):
        raise ValueError(f"Figma returned no valid {field} list.")
    return rows


@checked_pages(ValueError, KeyError, TypeError, AttributeError)
def pages(api, path, prop, params=None):
    seen = set()
    versions = set()
    link = path
    while link:
        page = api.get(link, params)
        rows = records(page, prop)
        pagination = page["pagination"]
        link = pagination.get("next_page")
        if link:
            parsed = urlsplit(link)
            if parsed.path != path or not parsed.query or link in seen:
                raise ValueError("Invalid or repeated Figma pagination link.")
            seen.add(link)
        for row in rows:
            if prop == "versions":
                ver = valid_key(row["id"])
                if ver in versions:
                    raise ValueError("Figma repeated a version ID.")
                versions.add(ver)
            yield row
        params = None


def render_targets(doc, image_refs=None):
    def paints(node):
        if image_refs is None:
            return
        for field in FIGMA_PAINTS:
            for paint in node.get(field) or ():
                ref = paint.get("imageRef") if isinstance(paint, dict) else None
                if isinstance(ref, str) and ref:
                    image_refs.add(ref)

    for page in records(doc, "children"):
        paints(page)
        stack = [(node, True) for node in reversed(page.get("children", []))]
        while stack:
            node, top = stack.pop()
            paints(node)
            for style in (node.get("styleOverrideTable") or {}).values():
                paints(style)
            if top or node.get("exportSettings") or node.get("type") in ("FRAME","COMPONENT","COMPONENT_SET","SECTION","SLIDE"):
                # Holding the original node also retains every descendant and vector path.
                yield {"id": node["id"], "name": node.get("name"), "type": node.get("type")}
            stack.extend((child, False) for child in reversed(node.get("children", [])))


def _validate_png(path, size):
    """Verify chunk boundaries, ordering and CRCs without decoding the bitmap."""
    depths = {0: (1, 2, 4, 8, 16), 2: (8, 16), 3: (1, 2, 4, 8), 4: (8, 16), 6: (8, 16)}
    color = None
    palette = data_ended = False
    data_size = 0
    with path.open("rb") as f:
        if f.read(8) != b"\x89PNG\r\n\x1a\n":
            raise InvalidDownload("Figma render was not a PNG.")
        while True:
            header = f.read(8)
            if len(header) != 8:
                raise InvalidDownload("PNG truncated before IEND.")
            length, kind = struct.unpack(">I4s", header)
            if length > min(0x7fffffff, size - f.tell() - 4) or not kind.isalpha():
                raise InvalidDownload("Invalid PNG chunk.")
            crc = zlib.crc32(kind)
            if color is None:
                if kind != b"IHDR" or length != 13:
                    raise InvalidDownload("Missing PNG header.")
                fields = f.read(13)
                if len(fields) != 13:
                    raise InvalidDownload("Truncated PNG header.")
                crc = zlib.crc32(fields, crc)
                length = 0
                width, height, depth, color, compression, filtering, interlace = struct.unpack(">IIBBBBB", fields)
                if (not 0 < width <= 0x7fffffff or not 0 < height <= 0x7fffffff
                        or depth not in depths.get(color, ()) or compression or filtering or interlace > 1):
                    raise InvalidDownload("Invalid PNG header.")
            elif kind == b"PLTE":
                if (palette or data_size or color in (0, 4) or not 0 < length <= 768
                        or length % 3 or (color == 3 and length // 3 > 2**depth)):
                    raise InvalidDownload("Invalid PNG palette.")
                palette = True
            elif kind == b"IDAT":
                if data_ended or (color == 3 and not palette):
                    raise InvalidDownload("Invalid PNG data order.")
                data_size += length
            elif kind == b"IEND":
                if length or not data_size or f.tell() + 4 != size:
                    raise InvalidDownload("Invalid PNG end or missing data.")
            elif kind[:1].isupper():
                raise InvalidDownload("Unexpected critical PNG chunk.")
            elif data_size:
                data_ended = True
            while length:
                check_stop()
                part = f.read(min(length, 65536))
                if not part:
                    raise InvalidDownload("Truncated PNG chunk.")
                crc = zlib.crc32(part, crc)
                length -= len(part)
            if f.read(4) != crc.to_bytes(4, "big"):
                raise InvalidDownload("PNG checksum mismatch.")
            if kind == b"IEND":
                return


def _png(api, url, target):
    checked = False
    def validate(path, size):
        nonlocal checked
        _validate_png(path, size)
        checked = True
    with validate_download(validate):
        size = api.external_download(url, target)
    if not checked:
        validate(target, size)
    return size


def _render(api, url, target, fmt):
    if fmt == "png":
        return _png(api, url, target)

    def validate(path, size):
        with path.open("rb") as src:
            head = src.read(8192)
            if fmt == "pdf":
                src.seek(max(0, size - 1024))
                if head.startswith(b"%PDF-") and b"%%EOF" in src.read():
                    return
            elif re.match(br"^\s*(?:<\?xml[^>]*>\s*)?<svg[\s>]", head.removeprefix(b"\xef\xbb\xbf")):
                return
        raise InvalidDownload(f"Invalid {fmt.upper()} response")

    with validate_download(validate):
        size = api.external_download(url, target)
    validate(target, size)
    return size


def render_urls(api, key, nodes, version, fmt="png"):
    """Split the batch breadth first. Stop probing a likely outage after 13 failures."""
    pending = deque([[n["id"] for n in nodes]])
    images, failed = {}, set()
    failures = 0
    while pending and (images or failures < 13):
        ids = pending.popleft()
        params = {"format": fmt, "scale": 1, "ids": ",".join(ids)}
        if version:
            params["version"] = version
        try:
            result = api.get("/v1/images/" + key, params)["images"]
        except ApiError as exc:
            if exc.status != 500:
                raise
            failures += 1
            if len(ids) == 1:
                failed.add(ids[0])
            else:
                mid = len(ids) // 2
                pending.extend((ids[:mid], ids[mid:]))
        else:
            if isinstance(result, dict):
                images.update(result)
    return images, failed, {node for group in pending for node in group}


def resolve_selection(args):
    """Include prompted file IDs in the checkpoint identity before starting the run."""
    if not (args.file or args.folder or args.team):
        if not sys.stdin.isatty():
            raise ValueError("Supply --file, --team, --folder, or FIGMA_FILES/FIGMA_TEAMS/FIGMA_FOLDERS.")
        args.file = input("Figma file URLs or keys (space-separated): ").split()
        if not args.file:
            raise ValueError("At least one Figma file or team is needed.")
    args.file = list(map(file_key, args.file))
    args.folder = [container_id(value, "folder") for value in args.folder]
    args.team = [container_id(value, "team") for value in args.team]


def export(api, out, args):
    keys = list(map(file_key, args.file))
    folders = [container_id(folder, "folder") for folder in args.folder]
    progress = out.progress
    if progress:
        progress.items("folders")

    def team_folders(team):
        found = []
        def roots():
            try:
                payload = api.get(f"/v2/teams/{team}/folders")
            except ApiError as exc:
                if exc.status not in (403,404):
                    raise
                out.note(f"Team {team}: folder discovery returned HTTP {exc.status}; tried legacy projects instead.")
                for row in records(api.get(f"/v1/teams/{team}/projects"), "projects"):
                    found.append(valid_key(row["id"]))
                    yield row
            else:
                for row in records(payload, "folders"):
                    found.append(valid_key(row["id"]))
                    yield row
        out.rows(f"teams/{segment(team)}/folders.jsonl", roots(), scope=team)
        return found

    def folder_contents(folder):
        subfolders, found = [], []
        base = f"/v2/folders/{folder}"
        prefix = f"folders/{segment(folder)}"
        def children():
            for row in records(api.get(base+"/folders"), "folders"):
                subfolders.append(valid_key(row["id"]))
                yield row
        out.rows(prefix+"/children.jsonl", children(), scope=folder)
        # /v2/folders/{id}/meta accepts only plan tokens and OAuth, never personal access tokens, so it is not requested.
        def files():
            try:
                listing = api.get(base+"/files", {"branch_data":"true"})
            except ApiError as exc:
                if exc.status not in (403,404):
                    raise
                out.note(f"Folder {folder}: file listing returned HTTP {exc.status}; tried legacy project files.")
                listing = api.get(f"/v1/projects/{folder}/files", {"branch_data":"true"})
            for row in records(listing, "files"):
                found.append(valid_key(row["key"]))
                found.extend(valid_key(item["key"]) for item in row.get("branches") or [])
                yield row
        out.rows(prefix+"/files.jsonl", files(), scope=folder)
        return subfolders, found

    visited = set()
    with WorkPool(args.workers) as pool:
        teams = dict.fromkeys(container_id(team, "team") for team in args.team)
        for roots in pool.ordered(team_folders, teams):
            folders.extend(roots)
        while folders:
            batch = dict.fromkeys(folder for folder in folders if folder not in visited)
            visited.update(batch)
            folders = []
            for children, found in pool.ordered(folder_contents, batch):
                folders.extend(children)
                keys.extend(found)
                if progress:
                    progress.advance(steps=1)

    # Branches can appear inside documents and on multiple folder listings.
    # Count them on discovery without resetting the rate between batches.
    seen_files = set(keys)
    discovery_lock = Lock()
    if progress:
        def context(p):
            return (f"Folders: {len(visited)}\nVersions: {p.counts['versions']}"
                    + ("" if args.quick else f"\nRenders saved: {p.counts['renders']}"))
        progress.items("files", len(seen_files), context=context)
    def one_file(key):
        prefix = f"files/{segment(key)}/"
        path = f"/v1/files/{key}"
        branches = []
        stats = {"render_targets":0, "null_renders":0}
        out.groups[key] = stats
        def rows(name, it):
            return out.rows(prefix+name+".jsonl", it, scope=key)
        def one(name, fn):
            return rows(name, (fn() for _ in (0,)))
        current = {}
        def document():
            params = {"geometry":"paths","plugin_data":"shared","branch_data":"true"}
            try:
                data = read_object(api, prefix + "document.jsonl", path, params)
            except ApiError as exc:
                if exc.status not in (400,413):
                    raise
                del params["geometry"]
                data = read_object(api, prefix + "document.jsonl", path, params)
                stats["geometry_unavailable"] = exc.status
                out.note(f"{key}: full geometry rejected (HTTP {exc.status}); saved document without vector paths.")
            if not isinstance(data.get("document"),dict):
                raise ValueError("Figma returned no document.")
            stats["name"] = data.get("name")
            stats["version"] = data.get("version")
            stats["editor_type"] = data.get("editorType")
            if not args.quick:
                current.update(data)
            with discovery_lock:
                for item in data.get("branches") or []:
                    branch = valid_key(item["key"])
                    if branch not in seen_files:
                        seen_files.add(branch)
                        branches.append(branch)
                if progress and branches:
                    progress.advance(discovered=len(branches))
            return data
        one("document", document)
        if "version" in stats and not (isinstance(stats["version"], str) and stats["version"].strip()):
            out.gap(prefix+"document.jsonl#version", kind="jsonl", scope=key, reason="Missing document version")
        def renders(nodes, version, fmt):
            for offset in range(0, len(nodes), 40):
                batch = nodes[offset:offset+40]
                images, failed, unverified = render_urls(api, key, batch, version, fmt)
                if unverified:
                    out.note(f"{key}: stopped splitting after HTTP 500; {len(unverified)} {fmt} nodes unverified.")
                def render(node):
                    node_id = node["id"]
                    result = {**node, "node_id": node_id, "version": version, "format": fmt, "requested_path": None}
                    if node_id in failed or node_id in unverified:
                        result["error"] = "HTTP 500" if node_id in failed else "unverified"
                    elif url := images.get(node_id):
                        member = prefix + fmt + "/" + segment(node_id) + "." + fmt
                        out.file(member, lambda t: _render(api, url, t, fmt), scope=key, recoverable=(500, 502, 503, 504))
                        if out.resources[member]["status"] == "saved":
                            result["requested_path"] = member
                            if progress:
                                progress.advance(count="renders")
                        else:
                            result["error"] = out.resources[member]["reason"]
                    return result

                for result in pool.ordered(render, batch):
                    if not result["requested_path"]:
                        if fmt == "png":
                            category = ("unverified_renders" if result.get("error") == "unverified" else
                                        "failed_renders" if result.get("error") else "null_renders")
                            stats[category] = stats.get(category, 0) + 1
                        elif not images.get(result["node_id"]):
                            out.gap(prefix + fmt + "/" + segment(result["node_id"]) + "." + fmt,
                                    kind="file", scope=key, reason=result.get("error", "Null render"))
                    yield result

        image_refs = set()
        if current:
            thumbnail = current.get("thumbnailUrl")
            nodes = list(render_targets(current["document"], image_refs))
            current.clear()
            if thumbnail:
                out.file(prefix+"thumbnail", lambda target: download_asset(api.external_download, thumbnail, target), direct=True,
                         scope=key, recoverable=(500, 502, 503, 504))
            stats["render_targets"] = len(nodes)
            def render_format(fmt):
                rows("renders" if fmt == "png" else fmt + "-renders", renders(nodes, stats["version"], fmt))
            # With only two workers keep both available for the same asset batch.
            for _ in pool.ordered(render_format, ("png", "svg", "pdf"), window=3 if args.workers >= 3 else 1):
                pass
            nodes.clear()

        def fill(item):
            ref, url = item
            member = prefix+"fills/"+segment(ref)
            if not isinstance(url, str) or not url.strip():
                out.gap(member, kind="file", scope=key, reason="Missing image URL after recheck")
            else:
                out.file(member, lambda t: download_asset(api.external_download, url, t), scope=key, direct=True,
                         recoverable=(500, 502, 503, 504))
            if out.resources[member]["status"] != "saved":
                return dict(image_ref=ref, requested_path=None, error=out.resources[member]["reason"])
            return dict(image_ref=ref, requested_path=member)

        def fills():
            route = path + "/images"
            def read_images():
                payload = api.get(route)
                meta = payload.get("meta") if isinstance(payload, dict) else None
                links = meta.get("images") if isinstance(meta, dict) else None
                if not isinstance(links, dict):
                    raise ValueError("Figma returned no valid image map.")
                return links

            images = dict(read_images())
            for ref in sorted(image_refs.difference(images)):
                images[ref] = None
            missing = [ref for ref, url in images.items() if not isinstance(url, str) or not url.strip()]
            if missing:
                # One recheck for the whole file, preserving good URLs and their cached downloads.
                try:
                    with out.checkpoint.live() if out.checkpoint else nullcontext():
                        fresh = read_images()
                    for ref in missing:
                        images[ref] = fresh.get(ref)
                except ApiError as exc:
                    if exc.status not in out.optional and exc.status not in (500, 502, 503, 504):
                        raise
                    out.note(f"{key}: image URL recheck failed (HTTP {exc.status}).")
                except (ValueError, ConnectionError, TimeoutError, socket.gaierror, ssl.SSLError, HTTPException) as exc:
                    out.note(f"{key}: image URL recheck failed ({type(exc).__name__}).")
            yield from pool.ordered(fill, images.items())
        if not args.quick:
            rows("fills", fills())
        comment_ids = []
        def comments():
            for comment in records(api.get(path+"/comments"),"comments"):
                comment_ids.append(valid_key(comment["id"]))
                yield comment
        rows("comments", comments())

        def reactions():
            def fetch(cid):
                feed = pages(api, path+"/comments/"+cid+"/reactions", "reactions")
                for reaction in out.optional_rows(prefix+"reactions.jsonl#"+cid, feed, scope=key):
                    yield dict(reaction, comment_id=cid)
            for batch in pool.ordered(lambda cid: list(fetch(cid)), comment_ids):
                yield from batch
        if prefix+"comments.jsonl" in out.paths:
            rows("reactions", reactions())
        def metadata(name):
            one(name, lambda:api.get(path+"/"+name))
        for _ in pool.ordered(metadata, ("meta", "components", "component_sets", "styles", "variables/local",
                                         "variables/published", "dev_resources")):
            pass
        def version(item):
            result = {"version": item}
            if args.quick:
                return result
            ver = item["id"]
            member = prefix + "history.jsonl#" + segment(ver)
            query = {"version": ver, "geometry": "paths", "plugin_data": "shared"}
            def historical():
                try:
                    data = api.get(path, query)
                except ApiError as exc:
                    if exc.status not in (400, 413):
                        raise
                    del query["geometry"]
                    data = api.get(path, query)
                    out.gap(member + "/geometry", kind="jsonl", scope=key, status=exc.status,
                            reason=f"Version {ver} retried without vector paths after HTTP {exc.status}")
                if data.get("version") != ver or not isinstance(data.get("document"), dict):
                    out.gap(member, kind="jsonl", scope=key,
                            reason=f"Response missing document or does not match requested version {ver}")
                else:
                    yield data
            for data in out.optional_rows(member, historical(), scope=key):
                result["file"] = data
            return result

        def versions():
            listing = pages(api, path+"/versions", "versions", {"page_size":50})
            # A completed result holds an entire design: bound the lookahead.
            for record in pool.ordered(version, listing, window=1 if args.quick else min(2, args.workers)):
                yield record
                if progress:
                    progress.advance(count="versions")
        rows("history", versions())
        if progress:
            progress.advance(steps=1)
        return branches

    batch = sorted(seen_files)
    while batch:
        keys = []
        with WorkPool(args.workers) as pool:
            for branches in pool.ordered(one_file, batch):
                keys.extend(branches)
        batch = sorted(keys)
    if progress:
        progress.advance(force=True)
    if not args.quick:
        out.note("PNG: top-level objects, nested frames/components/sections/slides and nodes with export settings, at 1x. Null renders are counted per file.")
    out.note("Private plugin data and undiscovered teams/drafts are outside scope. Assets and comments can change during export.")
    if args.quick:
        out.note("Quick mode: no renders, thumbnails, fills or historical documents; version metadata retained.")


if __name__ == "__main__":
    raise SystemExit(run_cli("figma", export, configure=configure, prepare=resolve_selection))
