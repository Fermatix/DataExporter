"""Export accessible Mattermost channels and posts into a portable ZIP."""
from __future__ import annotations

import argparse
import csv
import getpass
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import unicodedata
import warnings
from contextlib import contextmanager
from zipfile import ZIP_DEFLATED, ZipFile

from mm_client import Client, ExportError


COLUMNS = ("id", "channel_id", "user_id", "root_id", "type", "create_at",
           "update_at", "edit_at", "delete_at", "message", "file_ids")
RESERVED = {"con", "prn", "aux", "nul", "conin$", "conout$",
            *(prefix + i for prefix in ("com", "lpt") for i in "123456789¹²³")}


def id_component(value: str) -> str:
    # Preserve ordinary Mattermost IDs. The ~ namespace also avoids collisions
    # on case-insensitive filesystems for nonstandard IDs.
    if re.fullmatch(r"[a-z0-9_-]{1,80}", value) and value not in RESERVED:
        return value
    return "~" + hashlib.sha256(value.encode()).hexdigest()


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
def post_outputs(directory: Path):
    with (directory / "posts.jsonl").open("w", encoding="utf-8", newline="\n") as raw, \
         (directory / "messages.csv").open("w", encoding="utf-8-sig", newline="") as table:
        writer = csv.DictWriter(table, fieldnames=COLUMNS)
        writer.writeheader()
        yield raw, writer


def csv_cell(value):
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def add_post_outputs(archive: ZipFile, directory: Path, prefix: str = "") -> None:
    for name in ("posts.jsonl", "messages.csv"):
        archive.write(directory / name, prefix + name)


def add_files(client, archive, directory, manifest, paths, channel_id, post, file_ids):
    metadata = {entry.get("id"): entry for entry in (post.get("metadata") or {}).get("files") or []
                if isinstance(entry, dict)}
    for file_id in file_ids:
        info = metadata.get(file_id, {})
        if file_id not in paths:
            local = directory / "download"
            info = {**info, **client.download(file_id, local)}
            leaf = filename(info.get("name") or "attachment")
            path = f"files/{id_component(file_id)}/{leaf}"
            archive.write(local, path)
            local.unlink()
            paths[file_id] = path
        json_line(manifest, {"file_id": file_id, "post_id": post.get("id"),
                             "channel_id": channel_id, "archive_path": paths[file_id],
                             "metadata": info})


def build_zip(client: Client, directory: Path, target: Path, full: bool) -> None:
    channel_dir = directory / "channel"
    channel_dir.mkdir()
    manifest_path = directory / "files.jsonl"
    channels_path = directory / "channels.jsonl"
    paths: dict[str, str] = {}
    seen_channels: set[str] = set()

    with ZipFile(target, "x", ZIP_DEFLATED) as archive:
        with channels_path.open("w", encoding="utf-8", newline="\n") as channels, \
             manifest_path.open("w", encoding="utf-8", newline="\n") as manifest, \
             post_outputs(directory) as (all_raw, all_csv):
            for channel in client.channels():
                channel_id = channel["id"]
                if channel_id in seen_channels:
                    raise ExportError(f"Duplicate channel ID: {channel_id!r}")
                seen_channels.add(channel_id)
                json_line(channels, channel)
                with post_outputs(channel_dir) as (raw, table):
                    for post in client.posts(channel_id):
                        file_ids = post.get("file_ids") or []
                        row = {key: post.get(key) for key in COLUMNS}
                        row.update(channel_id=channel_id, file_ids=json.dumps(file_ids))
                        row = {key: csv_cell(value) for key, value in row.items()}
                        json_line(raw, post)
                        json_line(all_raw, post)
                        table.writerow(row)
                        all_csv.writerow(row)
                        if full and file_ids:
                            add_files(client, archive, directory, manifest, paths,
                                      channel_id, post, file_ids)
                add_post_outputs(archive, channel_dir, f"channels/{id_component(channel_id)}/")
        archive.write(channels_path, "channels.jsonl")
        add_post_outputs(archive, directory)
        if full:
            archive.write(manifest_path, "files.jsonl")


def export_archive(client: Client, output: Path, *, full: bool = False,
                   overwrite: bool = False) -> None:
    exists_message = f"Output exists: {output}. Use --overwrite to replace it."
    if not overwrite and os.path.lexists(output):
        raise ExportError(exists_message)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent, prefix=".mattermost-") as tmp:
        directory = Path(tmp)
        target = directory / "archive.zip"
        build_zip(client, directory, target, full)
        target.chmod(0o600)
        if overwrite:
            os.replace(target, output)
        else:
            # Atomically publish without clobbering a concurrent export.
            try:
                os.link(target, output)
            except FileExistsError:
                raise ExportError(exists_message) from None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, epilog=(
        "Set MATTERMOST_TOKEN for unattended use, or enter the token at the hidden prompt."))
    parser.add_argument("--url", default=os.environ.get("MATTERMOST_URL"),
                        help="Server URL (default: MATTERMOST_URL)")
    parser.add_argument("--full", action="store_true", help="Download attached files")
    parser.add_argument("--output", type=Path, help="ZIP path (default: exports/mattermost.zip, "
                        "or exports/mattermost-full.zip with --full)")
    parser.add_argument("--overwrite", action="store_true", help="Replace an existing ZIP on success")
    args = parser.parse_args(argv)
    output = args.output or Path("exports", "mattermost-full.zip" if args.full else "mattermost.zip")
    try:
        url = args.url or (input("Mattermost URL: ") if sys.stdin.isatty() else "")
        if not url.strip():
            raise ExportError("Supply --url or set MATTERMOST_URL.")
        token = os.environ.get("MATTERMOST_TOKEN")
        if not token:
            with warnings.catch_warnings():
                warnings.simplefilter("error", getpass.GetPassWarning)
                try:
                    token = getpass.getpass("Mattermost token: ")
                except getpass.GetPassWarning:
                    raise ExportError("No secure token prompt available. Set MATTERMOST_TOKEN.") from None
        if not token.strip():
            raise ExportError("A Mattermost token is required.")
        export_archive(Client(url.strip(), token.strip()), output, full=args.full, overwrite=args.overwrite)
    except (ExportError, OSError, EOFError) as exc:
        print(f"Export failed: {exc}", file=sys.stderr)
        return 1
    print(f"Exported to {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
