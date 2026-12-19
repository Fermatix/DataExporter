"""Export Figma documents, rendered PNGs and image assets."""
from __future__ import annotations

from collections import deque
import os
from pathlib import Path
import re
import sys
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from export_support import prefetch
from export_run import validate_download
from service_export import ApiError, run_cli, segment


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


def pages(api, path, prop, params=None):
    seen = set()
    link = path
    while link:
        page = api.get(link, params)
        yield from records(page, prop)
        pagination = page["pagination"]
        link = pagination.get("next_page")
        if link:
            parsed = urlsplit(link)
            if parsed.path != path or not parsed.query or link in seen:
                raise ValueError("Invalid or repeated Figma pagination link.")
            seen.add(link)
        params = None


def render_targets(doc):
    for page in records(doc, "children"):
        stack = [(node, True) for node in reversed(page.get("children", []))]
        while stack:
            node, top = stack.pop()
            if top or node.get("exportSettings") or node.get("type") in ("FRAME","COMPONENT","COMPONENT_SET","SECTION","SLIDE"):
                # Holding the original node also retains every descendant and vector path.
                yield {"id": node["id"], "name": node.get("name"), "type": node.get("type")}
            stack.extend((child, False) for child in reversed(node.get("children", [])))


def _png(api, url, target):
    def validate(path, size):
        with path.open("rb") as f:
            if f.read(8) != b"\x89PNG\r\n\x1a\n":
                raise ValueError("Figma render was not a PNG.")
    with validate_download(validate):
        size = api.external_download(url, target)
    validate(target, size)
    return size


def render_urls(api, key, nodes, version, budget):
    """Split only render errors; reserve requests for the unaffected sibling."""
    params = {"format": "png", "scale": 1, "ids": ",".join(n["id"] for n in nodes)}
    if version:
        params["version"] = version
    try:
        images = api.get("/v1/images/" + key, params)["images"]
    except ApiError as exc:
        if exc.status != 500:
            raise
        if len(nodes) == 1 or budget[0] < 2:
            return {}, {n["id"] for n in nodes}
        budget[0] -= 2
        mid = len(nodes) // 2
        left, failed = render_urls(api, key, nodes[:mid], version, budget)
        right, other = render_urls(api, key, nodes[mid:], version, budget)
        return {**left, **right}, failed | other
    return images if isinstance(images, dict) else {}, set()


def resolve_selection(args):
    """Include prompted file IDs in the checkpoint identity before starting the run."""
    if not (args.file or args.folder or args.team):
        if not sys.stdin.isatty():
            raise ValueError("Supply --file, --team, --folder, or FIGMA_FILES/FIGMA_TEAMS/FIGMA_FOLDERS.")
        args.file = input("Figma file URLs or keys (space-separated): ").split()
        if not args.file:
            raise ValueError("At least one Figma file or team is needed.")
    args.file = list(map(file_key, args.file))


def export(api, out, args):
    keys = list(map(file_key, args.file))
    folders = deque(container_id(folder, "folder") for folder in args.folder)

    for team in dict.fromkeys(container_id(team, "team") for team in args.team):
        def roots():
            try:
                payload = api.get(f"/v2/teams/{team}/folders")
            except ApiError as exc:
                if exc.status not in (403,404):
                    raise
                out.note(f"Team {team}: folder discovery returned HTTP {exc.status}; tried legacy projects instead.")
                for row in records(api.get(f"/v1/teams/{team}/projects"), "projects"):
                    folders.append(valid_key(row["id"]))
                    yield row
            else:
                for row in records(payload, "folders"):
                    folders.append(valid_key(row["id"]))
                    yield row
        out.rows(f"teams/{segment(team)}/folders.jsonl", roots(), scope=team)
    visited = set()
    while folders:
        folder = folders.popleft()
        if folder in visited:
            continue
        visited.add(folder)
        base = f"/v2/folders/{folder}"
        prefix = f"folders/{segment(folder)}"
        def children():
            for row in records(api.get(base+"/folders"), "folders"):
                folders.append(valid_key(row["id"]))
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
                keys.append(valid_key(row["key"]))
                keys.extend(valid_key(item["key"]) for item in row.get("branches") or [])
                yield row
        out.rows(prefix+"/files.jsonl", files(), scope=folder)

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
                data = api.get(path, params)
            except ApiError as exc:
                if exc.status not in (400,413):
                    raise
                del params["geometry"]
                data = api.get(path, params)
                out.note(f"{key}: full geometry rejected (HTTP {exc.status}); saved document without vector paths.")
            if not isinstance(data.get("document"),dict):
                raise ValueError("Figma returned no document.")
            current.update(data)
            branches.extend(valid_key(item["key"]) for item in data.get("branches") or [])
            return data
        one("document", document)
        if current:
            stats["name"] = current.get("name")
            stats["version"] = current.get("version")
            stats["editor_type"] = current.get("editorType")
        if current and not args.quick:
            thumbnail = current.get("thumbnailUrl")
            nodes = list(render_targets(current["document"]))
            current.clear()
            if thumbnail:
                out.file(prefix+"thumbnail", lambda target:api.external_download(thumbnail, target), scope=key)
            stats["render_targets"] = len(nodes)
            def renders():
                for offset in range(0,len(nodes),40):
                    batch = nodes[offset:offset+40]
                    images, failed = render_urls(api, key, batch, stats["version"], [12])
                    if failed:
                        out.note(f"{key}: {len(failed)} nodes still failed to render after HTTP 500.")
                        stats["failed_renders"] = stats.get("failed_renders", 0) + len(failed)
                    def png(n):
                        node_id = n["id"]
                        if node_id in failed:
                            return dict(node_id=node_id, name=n["name"], type=n["type"],
                                        requested_path=None, error="HTTP 500")
                        url = images.get(node_id)
                        member = prefix+"png/"+segment(node_id)+".png" if url else None
                        if member:
                            out.file(member, lambda t: _png(api, url, t), scope=key)
                        return dict(node_id=node_id, name=n["name"], type=n["type"], requested_path=member)

                    with prefetch(png, batch, min(asset_workers, len(batch))) as results:
                        for result in results:
                            if result["requested_path"] is None and not result.get("error"):
                                stats["null_renders"] += 1
                            yield result
            rows("renders", renders())
            nodes.clear()

        def fill(item):
            ref, url = item
            member = prefix+"fills/"+segment(ref) if url else None
            if member:
                out.file(member, lambda t: api.external_download(url, t), scope=key)
            return dict(image_ref=ref, requested_path=member)

        def fills():
            images = api.get(path+"/images")["meta"]["images"]
            with prefetch(fill, images.items(), min(asset_workers, len(images)) or 1) as results:
                yield from results
        if not args.quick:
            rows("fills", fills())
        def comments():
            for comment in records(api.get(path+"/comments"),"comments"):
                cid = valid_key(comment["id"])
                rows("reactions/"+segment(cid), pages(api, path+"/comments/"+cid+"/reactions","reactions"))
                yield comment
        rows("comments", comments())
        for name in ("meta","components","component_sets","styles","variables/local","variables/published","dev_resources"):
            one(name, lambda:api.get(path+"/"+name))
        def versions():
            seen_versions = set()
            for item in pages(api,path+"/versions","versions",{"page_size":50}):
                ver = valid_key(item["id"])
                if ver in seen_versions:
                    raise ValueError("Figma repeated a version ID.")
                seen_versions.add(ver)
                if not args.quick:
                    member = "versions/"+segment(ver)
                    def historical():
                        query = {"version":ver, "geometry":"paths", "plugin_data":"shared"}
                        try:
                            data = api.get(path, query)
                        except ApiError as exc:
                            if exc.status not in (400, 413):
                                raise
                            del query["geometry"]
                            data = api.get(path, query)
                            out.note(f"{key}: version {ver} retried without vector paths after HTTP {exc.status}.")
                        if data.get("version") != ver or not isinstance(data.get("document"), dict):
                            out.gap(prefix+member+".jsonl", kind="jsonl", scope=key,
                                    reason=f"Response missing document or does not match requested version {ver}")
                            return
                        yield data
                    rows(member, historical())
                yield item
        rows("versions", versions())
        return branches

    seen_files = set()
    while batch := sorted(set(keys)-seen_files):
        keys = []
        seen_files.update(batch)
        # Share the same request budget between files and independent CDN assets.
        asset_workers = max(1, args.workers // len(batch))
        if out.progress:
            out.progress.phase("designs", len(batch))
        with prefetch(one_file, batch, args.workers) as result:
            for branches in result:
                keys.extend(branches)
                if out.progress:
                    out.progress.advance(steps=1)
    if not args.quick:
        out.note("PNG: top-level objects, nested frames/components/sections/slides and nodes with export settings, at 1x. Null renders are counted per file.")
    out.note("Private plugin data and undiscovered teams/drafts are outside scope. Assets and comments can change during export.")
    if args.quick:
        out.note("Quick mode: no renders, thumbnails, fills or historical documents; version metadata retained.")


if __name__ == "__main__":
    raise SystemExit(run_cli("figma", export, configure=configure, prepare=resolve_selection))
