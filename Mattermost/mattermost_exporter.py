"""Export accessible Mattermost channels and posts into a portable ZIP."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import time
import unicodedata
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing, contextmanager, nullcontext
from functools import lru_cache
from zipfile import ZIP_DEFLATED, ZipFile

from mm_calls import ChannelCalls, write_index
from mm_client import Client, ExportError, is_unsupported, site_url
from mm_inventory import Inventory, RESERVED, id_component, is_unavailable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.export_support import DEFAULT_WORKERS, Report, StagedMembers, archive_binary, archive_options, archive_path, csv_formatter, prefetch, worker_count
from shared.http_support import AdaptiveLimit
from shared.export_run import ItemProgress, archive_only, export_run, history_reads, retry_export, RetryGaps
from shared.export_index import IdSet, Index
from shared.export_guard import selection, check_selection
from shared.export_verify import verify_replacement


COLUMNS = ("id", "channel_id", "user_id", "root_id", "type", "create_at",
           "update_at", "edit_at", "delete_at", "message", "file_ids")


def filename(name: str) -> str:
    leaf = unicodedata.normalize("NFC", re.split(r"[/\\]", name)[-1])
    leaf = "".join("_" if c in '<>:"|?*' or unicodedata.category(c).startswith("C")
                   else c for c in leaf).strip(" .")
    if not leaf:
        return "attachment"
    if leaf.split(".", 1)[0].rstrip().lower() in RESERVED:
        leaf = "_" + leaf
    # Allow room within the 255-byte component limit, even on filesystems
    # that decompose Unicode. Keep a short extension when shortening the stem.
    def bounded(text: str, budget: int) -> str:
        result = []
        for char in text:
            budget -= len(unicodedata.normalize("NFD", char).encode("utf-8"))
            if budget < 0:
                break
            result.append(char)
        return "".join(result)

    stem, suffix = os.path.splitext(leaf)
    suffix_bytes = len(unicodedata.normalize("NFD", suffix).encode("utf-8"))
    if suffix_bytes > 32:
        stem, suffix = leaf, ""
        suffix_bytes = 0
    return (bounded(stem, 240 - suffix_bytes) + suffix).rstrip(" .")


def json_line(handle, record: dict) -> None:
    handle.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")


@contextmanager
def post_table(directory: Path, formatter):
    with (directory / "messages.csv").open("w", encoding="utf-8-sig", newline="") as table:
        table.write(formatter.writeheader())
        yield table


def csv_cell(value):
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def add_post_outputs(archive: ZipFile, directory: Path, prefix: str = "") -> None:
    for name in ("posts.jsonl", "messages.csv"):
        archive.write(directory / name, prefix + name)
        (directory / name).unlink()


class AttachmentQueue:
    """Download each ID once; publish every reference in discovery order."""

    def __init__(self, client, archive, directory, manifest, groups, pool, workers):
        self.client, self.archive, self.directory = client, archive, directory
        self.manifest, self.groups, self.pool = manifest, groups, pool
        self.paths, self.denied = Index(), Index()
        self.pending = {}
        self.ready = Index()
        self.next_ref = 0
        self.active = set()
        self.window = workers * 2 if pool else 1
        self.sequence = 0

    def download(self, key, local):
        with archive_only():
            return self.client.download(key, local)

    def add(self, refs, post_id):
        for ref in refs:
            metadata = {f.get("id"): f for f in ref["metadata"].get("files") or [] if isinstance(f, dict)}
            for key in ref["file_ids"]:
                row = dict(file_id=key, post_id=post_id, channel_id=ref["channel_id"],
                           origin=ref["origin_kind"], origin_id=ref["origin_id"],
                           metadata=dict(metadata.get(key, {})))
                position = self.sequence
                self.sequence += 1
                if key in self.active or key in self.paths or key in self.denied:
                    # Repeated references alone may never fill the download window.
                    if self.pending and next(iter(self.pending)).done():
                        self.drain()
                    self.record(position, row)
                    continue
                self.active.add(key)
                local = self.directory / f"download-{position}"
                if self.pool:
                    job = self.pool.submit(self.download, key, local)
                    self.pending[job] = position, row, local
                    if len(self.pending) >= self.window:
                        self.drain()
                else:
                    self.publish(position, row, local, None)

    def drain(self):
        done, _ = wait(self.pending, return_when=FIRST_COMPLETED)
        for job in sorted(done, key=lambda j: self.pending[j][0]):
            self.publish(*self.pending.pop(job), job)

    def publish(self, position, row, local, job):
        key = row["file_id"]
        self.active.remove(key)
        try:
            row["metadata"].update(job.result() if job else self.download(key, local))
        except ExportError as exc:
            if not (is_unavailable(exc) or is_unsupported(exc)):
                raise
            self.denied[key] = str(exc)
        else:
            leaf = filename(row["metadata"].get("name") or "attachment")
            path = f"files/{id_component(key)}/{leaf}"
            archive_binary(self.archive, local, path, getattr(self.client, "checkpoint", None))
            self.paths[key] = path
            local.unlink(missing_ok=True)
            self.groups[row["channel_id"]]["files_saved_first_here"] += 1
            if progress := getattr(self.client, "progress", None):
                progress.advance(count="files")
        self.record(position, row)

    def record(self, position, row):
        # A slow download holds up only the manifest. Out-of-order references
        # spill to SQLite; their binaries can already be packed and released.
        if position != self.next_ref:
            self.ready[str(position)] = row
            return
        while row is not None:
            self.write_ref(row)
            self.next_ref += 1
            row = self.ready.pop(str(self.next_ref), None) if self.ready else None

    def write_ref(self, row):
        key = row["file_id"]
        if key in self.denied:
            row.update(status="unavailable", reason=self.denied[key])
        else:
            path = self.paths[key]
            row.update(status="saved", archive_path=path)
        row.update(source="mattermost", name=row["metadata"].get("name"),
                   size=self.archive.getinfo(row["archive_path"]).file_size if "archive_path" in row else None)
        json_line(self.manifest, row)

    def finish(self):
        while self.pending:
            self.drain()
        return self.paths, self.denied


def spool_channel(client, directory, channel, full, include_deleted, *, fresh=False):
    """Fetch concurrently into private files; never write a shared ZIP from a worker."""
    check = {"status": "not_requested"}
    state = "read"
    seen = IdSet()
    deleted_error = None
    progress = getattr(client, "progress", None)
    checkpoint = getattr(client, "checkpoint", None)

    def posts():
        if include_deleted:
            return client.posts(channel["id"], include_deleted=True)
        return client.posts(channel["id"])

    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n", dir=directory, delete=False) as spool, \
            history_reads() as reads, \
            (checkpoint.live() if fresh and checkpoint else nullcontext()):
        while True:
            try:
                for post in posts():
                    if not seen.add(post["id"]):
                        raise ExportError("Repeated post ID within a channel.")
                    json_line(spool, post)
                    if progress:
                        progress.advance(objects=1)
                break
            except ExportError as exc:
                # A channel this account cannot read (403/404) is recorded, not fatal, in both modes.
                if not is_unavailable(exc):
                    raise
                if include_deleted and not seen:
                    deleted_error = str(exc)
                    include_deleted = False
                    continue
                state = "partial" if seen else "unavailable"
                check = {"status": "unavailable", "reason": str(exc)}
                break
    if full and state == "read":
        try:
            # Client.posts yields unique IDs even across overlapping pages.
            saved = len(seen)
            extra = 0
            with checkpoint.live() if checkpoint else nullcontext():
                for post in posts():
                    key = post["id"]
                    if not seen.discard(key):
                        extra += 1
        except ExportError as exc:
            if not is_unavailable(exc):
                raise
            check = {"status": "unavailable", "reason": str(exc)}
        else:
            check = {"status": "changed" if seen or extra else "matched",
                     "saved": saved, "on_recheck": saved - len(seen) + extra,
                     "only_in_archive": len(seen), "only_on_recheck": extra}
            if reads and check["status"] == "changed":
                checkpoint.forget_reads(reads)
    return channel, Path(spool.name), state, check, deleted_error


def refresh_channel(client, directory, channel, include_deleted):
    """Retry a moving channel before any of its rows or file references enter the ZIP."""
    result = spool_channel(client, directory, channel, True, include_deleted)
    _, spool, _, check, deleted_error = result
    if check["status"] != "changed":
        return result
    spool.unlink()
    if progress := getattr(client, "progress", None):
        progress.advance(objects=-check["saved"])
    # Use the same visibility for both attempts, even if the admin fallback was needed.
    _, spool, state, check, denied = spool_channel(
        client, directory, channel, True, include_deleted and not deleted_error, fresh=True)
    if check["status"] != "matched" or denied:
        # Stop before downloading attachments. Other channels' cached reads are still valid.
        raise RuntimeError(f"Could not verify posts in channel {channel['id']} after a second read. "
                           "Previous ZIP preserved. Repeat the export.")
    check["retried"] = True
    return channel, spool, state, check, deleted_error


class PostProgress(ItemProgress):
    """Keep streaming channel discovery. Only finished spools establish the post total."""
    def __init__(self):
        self.channels = None
        super().__init__("posts", self.context_lines)

    def listing(self, channels):
        count = 0
        for channel in channels:
            count += 1
            yield channel
        self.channels = count

    def context_lines(self, p):
        total = self.channels if self.channels is not None else "?"
        return (f"Channels: {p.counts['channels']}/{total}\n"
                f"Posts read: {p.objects}\nFiles saved: {p.counts['files']}")

    def __call__(self, progress, now):
        total = progress.objects if progress.counts["fetched"] == self.channels else None
        return self.format(progress, now, total)


def build_zip(client: Client, directory: Path, target: Path, full: bool, workers: int, replacing=False) -> dict:
    formatter = csv_formatter(COLUMNS)
    channel_dir = directory / "channel"
    channel_dir.mkdir()
    manifest_path = directory / "files.jsonl"
    channels_path = directory / "channels.jsonl"
    calls_path = directory / "calls.jsonl"
    paths: dict[str, str] = {}
    denied = {}
    report = Report("Mattermost", full, workers, "Channels returned for the authenticated account")
    # Cache only ID references. Profile updates still go directly to the catalog.
    remember_author = lru_cache(maxsize=1024)(report.catalogs.user)
    r = report.data
    client.network_slots = AdaptiveLimit(workers)
    progress = getattr(client, "progress", None)
    if progress:
        progress.phase("reading teams and directories")

    with ZipFile(target, "x", ZIP_DEFLATED, compresslevel=2) as archive:
        inventory = Inventory(client, archive, indexed=True) if full else None
        include_deleted = False
        if inventory:
            inventory.catalogs = report.catalogs
            try:
                include_deleted = client.can_read_deleted_posts()
                r["checks"]["deleted_posts"] = ("Requested for each channel (system_admin)."
                    if include_deleted else "Not requested: account lacks the system_admin role.")
            except ExportError as exc:
                if not is_unavailable(exc):
                    raise
                r["checks"]["deleted_posts"] = f"Not requested: could not read account role ({exc})."
            inventory.site(workers)
            inventory.supplements(include_deleted)
        channels_iter = inventory.channels() if inventory else client.channels()
        if progress:
            posts = PostProgress()
            progress.phase("posts", render=posts)
            channels_iter = posts.listing(channels_iter)
        def fetch(channel):
            if full and replacing:
                result = refresh_channel(client, directory, channel, include_deleted)
            else:
                result = spool_channel(client, directory, channel, full, include_deleted)
            if progress:
                progress.advance(count="fetched")
            if not inventory or workers == 1:
                return result, None
            # Keep each worker's ZIP writes and coverage private until its turn.
            local = Inventory(client, StagedMembers())
            refs = local.channel(channel)
            return result, (local.archive, local.coverage["objects"], refs)

        with (ThreadPoolExecutor(max_workers=workers) if inventory and workers > 1 else nullcontext()) as post_pool, \
             calls_path.open("w", encoding="utf-8", newline="\n") as calls, \
             channels_path.open("w", encoding="utf-8", newline="\n") as channels, \
             manifest_path.open("w", encoding="utf-8", newline="\n") as manifest, \
             (directory / "posts.jsonl").open("w", encoding="utf-8", newline="") as all_raw, \
             post_table(directory, formatter) as all_csv, prefetch(fetch, channels_iter, workers) as results:
            files = AttachmentQueue(client, archive, directory, manifest, r["groups"], post_pool, workers)
            for (channel, spool, state, check, deleted_error), staged in results:
                channel_id = channel["id"]
                if channel_id in r["groups"]:
                    raise ExportError(f"Duplicate channel ID: {channel_id!r}")
                stats = {"name": channel.get("display_name") or channel.get("name"), "type": channel.get("type"),
                         "posts": 0, "deleted_posts": 0, "replies": 0, "file_references": 0, "files_saved_first_here": 0,
                         "status": state, "id_recheck": check}
                if deleted_error:
                    stats["deleted_posts_access_error"] = deleted_error
                r["groups"][channel_id] = stats
                if id_component(channel_id) != channel_id:
                    stats["directory"] = id_component(channel_id)
                call_index = ChannelCalls(channel_id)
                if inventory:
                    extra = inventory.admin_channels.pop(channel_id, {})
                    channel = {**extra, **channel, "export_status": state}
                json_line(channels, channel)
                def save_refs(refs, post_id=None):
                    stats["file_references"] += sum(len(ref["file_ids"]) for ref in refs)
                    files.add(refs, post_id)

                if staged:
                    members, entries, refs = staged
                    members.copy_to(archive)
                    for entry in entries:
                        inventory.coverage["objects"].append(entry)
                    save_refs(refs)
                elif inventory:
                    save_refs(inventory.channel(channel))
                with post_table(channel_dir, formatter) as table, spool.open(encoding="utf-8") as incoming:
                    rows = (inventory.post_rows(channel_id, incoming, post_pool, workers) if inventory else
                            ((line, json.loads(line), ()) for line in incoming))
                    for line, post, revision_refs in rows:
                        metadata = post.get("metadata") or {}
                        file_ids = list(dict.fromkeys([*(post.get("file_ids") or []),
                            *(f["id"] for f in metadata.get("files") or [] if isinstance(f, dict) and f.get("id"))]))
                        author = post.get("user_id")
                        if isinstance(author, str):
                            remember_author(author)
                        else:
                            report.catalogs.user(author)
                        call_files = call_index.observe(post, file_ids)
                        row = {key: post.get(key) for key in COLUMNS}
                        row.update(channel_id=channel_id, file_ids=json.dumps(file_ids))
                        row = {key: csv_cell(value) for key, value in row.items()}
                        all_raw.write(line)
                        csv_line = formatter.writerow(row)
                        table.write(csv_line)
                        all_csv.write(csv_line)
                        stats["posts"] += 1
                        stats["deleted_posts"] += bool(post.get("delete_at"))
                        if (not isinstance(post.get("message"), str) and not file_ids and not post.get("type")
                                and not post.get("delete_at") and not post.get("props")):
                            stats["missing_message_text"] = stats.get("missing_message_text", 0) + 1
                        stats["replies"] += bool(post.get("root_id"))
                        if inventory:
                            save_refs([dict(channel_id=channel_id, origin_kind="post", origin_id=post["id"],
                                            file_ids=file_ids, metadata=metadata)], post["id"])
                            save_refs(revision_refs, post["id"])
                            if call_files:
                                save_refs([dict(channel_id=channel_id, origin_kind="call", origin_id=post["id"],
                                                file_ids=call_files, metadata={})], post["id"])
                        else:
                            stats["file_references"] += len(file_ids) + len(call_files)
                        if progress:
                            progress.advance(steps=1)
                for call in call_index.rows():
                    if call.get("unmatched"):
                        stats["unmatched_call_assets"] = stats.get("unmatched_call_assets", 0) + 1
                    elif not call.get("started_at") or (
                            (call.get("status") == "ended" or call.get("ended_at"))
                            and call.get("duration_seconds") is None):
                        stats["missing_call_times"] = stats.get("missing_call_times", 0) + 1
                    json_line(calls, call)
                spool.replace(channel_dir / "posts.jsonl")
                add_post_outputs(archive, channel_dir, f"channels/{id_component(channel_id)}/")
                if progress:
                    progress.advance(count="channels")
            if full:
                checkpoint = getattr(client, "checkpoint", None)
                if (checkpoint and not checkpoint.retrying and getattr(client, "retry_after", 0) <= time.monotonic() and
                        any(e.get("reason") in ("HTTP 500", "HTTP 502", "HTTP 503", "HTTP 504")
                            for e in inventory.coverage["objects"])):
                    raise RetryGaps
                for channel in inventory.admin_channels.values():
                    json_line(channels, dict(channel, export_status="directory_only"))
                paths, denied = files.finish()
                for info in archive.infolist():
                    if info.filename.startswith("emoji/") and info.filename != "emoji/emoji.jsonl":
                        leaf = info.filename.split("/")[-1]
                        key = leaf.rsplit(".", 1)[0]
                        json_line(manifest, dict(source="mattermost", file_id=key, origin_kind="emoji",
                                                 origin_id=key, name=leaf, size=info.file_size,
                                                 status="saved", archive_path=info.filename))
        if progress:
            progress.advance(force=True)
            progress.phase("writing calls and channel files")
        call_count = write_index(archive, calls_path, paths, denied)
        archive.write(channels_path, "channels.jsonl")
        add_post_outputs(archive, directory)
        if full:
            archive.write(manifest_path, "files.jsonl")
            r["inventory"] = inventory.coverage
        r["unavailable_files"] = denied
        groups = list(r["groups"].values())
        r["counts"] = {k: sum(g[k] for g in groups) for k in ("posts", "deleted_posts", "replies", "file_references")}
        r["counts"].update(calls=call_count, channels_discovered=len(groups), channels_read=sum(g["status"] == "read" for g in groups),
                           files=len(paths), file_bytes=sum(archive.getinfo(name).file_size for name in paths.values()))
        if full:
            images = [item for item in archive.infolist() if item.filename.startswith("emoji/") and item.filename != "emoji/emoji.jsonl"]
            r["counts"].update(emoji_images=len(images), emoji_image_bytes=sum(i.file_size for i in images))
            r["checks"]["files"] = f"{len(paths)} unique attachment sizes matched server metadata."
            r["checks"]["post_ids"] = (f'{sum(g["id_recheck"]["status"] == "matched" for g in groups)} of '
                f'{len(groups)} channels matched a second read of post IDs. See each channel for differences or access errors.')
        else:
            r["checks"]["post_ids"] = "Read API pages; no second count or ID comparison was requested."
            r["not_verified"].append("Quick mode: joined channels only; files and extended inventory not requested.")
        r["not_verified"] += ["Live pagination is not a snapshot. Equal ID sets do not verify message versions or hidden history.",
                              "No assurance for other users' private conversations, purged records, plugins, credentials or server configuration."]
        checkpoint = getattr(client, "checkpoint", None)
        if checkpoint and (checkpoint.hits or checkpoint.resumed_bytes):
            r["checks"]["resume"] = checkpoint.summary()
        report.write(archive, replacing=replacing, checkpoint=checkpoint)
    return r


def export_archive(client: Client, output: Path, *, full: bool = False,
                   overwrite: bool = False, workers: int = DEFAULT_WORKERS) -> None:
    exists_message = f"Output exists: {output}. Use --overwrite to replace it."
    if not overwrite and os.path.lexists(output):
        raise ExportError(exists_message)
    output.parent.mkdir(parents=True, exist_ok=True)
    checkpoint = getattr(client, "checkpoint", None)
    with tempfile.TemporaryDirectory(dir=checkpoint.work if checkpoint else output.parent, prefix=".mattermost-") as tmp:
        directory = Path(tmp)
        target = directory / "archive.zip"
        report = build_zip(client, directory, target, full, worker_count(workers),
                           replacing=overwrite and os.path.lexists(output))
        target.chmod(0o600)
        if checkpoint:
            checkpoint.check_publication(target, output, report)
        if overwrite and checkpoint:
            checkpoint.close_archive()
            if checkpoint.selection is not None:
                check_selection(output, "mattermost", "full" if full else "quick", checkpoint.selection)
        verify_replacement(target, output if overwrite else None, checkpoint, report, getattr(client, "progress", None))
        if overwrite:
            os.replace(target, output)
        else:
            # Atomically publish without clobbering a concurrent export.
            try:
                os.link(target, output)
            except FileExistsError:
                raise ExportError(exists_message) from None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False, epilog=(
        "Set MATTERMOST_TOKEN for unattended use, or enter the token at the prompt."))
    parser.add_argument("--url", default=os.environ.get("MATTERMOST_URL"),
                        help="Server URL (default: MATTERMOST_URL)")
    archive_options(parser, "Joined channels only; skip files, supplemental data and post ID recheck")
    args = parser.parse_args(argv)
    try:
        output = archive_path(args, "mattermost")
        url = args.url or (input("Mattermost URL: ") if sys.stdin.isatty() else "")
        if not url.strip():
            raise ExportError("Supply --url or set MATTERMOST_URL.")
        entered, url = url.strip(), site_url(url)
        if url != entered.rstrip("/"):
            print(f"Server URL adjusted to {url}: page path dropped.", file=sys.stderr)
        token = os.environ.get("MATTERMOST_TOKEN")
        if not token:
            if not sys.stdin.isatty():
                raise ExportError("No prompt available. Set MATTERMOST_TOKEN.")
            token = input("Mattermost token: ")  # Shown while typing so pasting mistakes are visible.
        if not token.strip():
            raise ExportError("A Mattermost token is required.")
        with closing(Client(url, token.strip())) as client:
            print(f"Signed in to Mattermost as @{client.verify_login()}.", file=sys.stderr)
            if args.preflight:
                from shared.export_preview import preview
                return preview("mattermost", client, args, ExportError)
            if not args.overwrite and os.path.lexists(output):
                raise ExportError(f"Output exists: {output}. Use REFRESH=1 or --overwrite.")
            selected = selection(url, getattr(client, "account_id", None))
            with export_run(client, "Mattermost", output, (url, token.strip(), not args.quick),
                            selection=selected, quick=args.quick):
                retry_export(client, lambda: export_archive(
                    client, output, full=not args.quick, overwrite=args.overwrite, workers=args.workers))
    except KeyboardInterrupt:
        print("Export interrupted.", file=sys.stderr)
        return 130
    except (ExportError, OSError, EOFError, ValueError, RuntimeError) as exc:
        print(f"Export failed: {exc}", file=sys.stderr)
        return 1
    print(f"Exported to {output}. Read report.txt and report.json in the archive for coverage and verification.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
