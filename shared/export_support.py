"""Reporting and bounded I/O concurrency shared by both command-line exporters."""
from __future__ import annotations

from contextvars import copy_context
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from shutil import copyfileobj
import sys
from zipfile import ZIP_STORED, ZipInfo

from .export_catalog import Catalogs
from .export_run import check_space
from .export_stop import check_stop
from .export_report import EXPORTER_VERSION, finalize, write_json


DEFAULT_WORKERS = 8


class _CsvLine:
    @staticmethod
    def write(line):
        return line


def csv_formatter(columns, *, delimiter=","):
    """Return formatted CSV lines so both tables can share one formatting pass."""
    return csv.DictWriter(_CsvLine(), fieldnames=columns, delimiter=delimiter)


def archive_binary(archive, local, name, checkpoint=None):
    """Skip redundant DEFLATE work for already compressed media, even without extensions."""
    with local.open("rb") as source:
        header = source.read(12)
        compressed = (header.startswith((b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff", b"GIF87a", b"GIF89a", b"OggS", b"\x1aE\xdf\xa3",
                                         b"PK\x03\x04", b"\x1f\x8b\x08", b"7z\xbc\xaf\x27\x1c"))
                      or header[4:8] == b"ftyp"
                      or (header[:4] == b"RIFF" and header[8:12] == b"WEBP"))
        info = ZipInfo.from_file(local, name)
        info.compress_type = ZIP_STORED if compressed else archive.compression
        if checkpoint:
            info.extra = checkpoint.validator(local)
        if compressed:
            check_space(local.parent, info.file_size)
        with archive.open(info, "w") as target:
            offset = archive.fp.tell()
            target.write(header)
            copyfileobj(source, target, 256 * 1024)
        if checkpoint and compressed:
            checkpoint.packed_file(archive, local, offset)


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def worker_count(value):
    count = int(value)
    if not 1 <= count <= 8:
        raise ValueError("workers must be between 1 and 8")
    return count


def archive_options(parser, quick_help):
    parser.add_argument("--preflight", action="store_true", help="Probe read access and sample sizes without writing a ZIP")
    parser.add_argument("--quick", action="store_true", help=quick_help + " (default: full export)")
    parser.add_argument("--output", type=Path, help="ZIP path (default directory: EXPORT_DIR or exports/)")
    parser.add_argument("--workers", type=worker_count, default=DEFAULT_WORKERS,
                        help="Maximum concurrent requests (1–8; default: %(default)s)")
    parser.add_argument("--overwrite", action="store_true", help="Replace the existing ZIP on success")


def archive_path(args, name):
    if args.output is not None:
        if args.output.suffix.lower() != ".zip":
            raise ValueError("--output must end in .zip")
        return args.output
    suffix = "-quick" if args.quick else ""
    return Path(os.environ.get("EXPORT_DIR") or "exports") / f"{name}{suffix}.zip"


def bounded_map(pool, fn, items, window, *, lookahead=None):
    """Refill free slots on completion; emit in order with bounded read-ahead."""
    if pool is None:
        yield from map(fn, items)
        return
    # Historical documents can be very large. Only allow one extra window
    # behind a slow read unless a caller explicitly requests more buffering.
    limit = lookahead or window * 2
    source = iter(items)
    pending, ready = {}, {}
    submitted = emitted = 0
    exhausted = False
    try:
        while True:
            check_stop()
            while not exhausted and len(pending) < window and submitted - emitted < limit:
                try:
                    item = next(source)
                except StopIteration:
                    exhausted = True
                    break
                pending[pool.submit(copy_context().run, fn, item)] = submitted
                submitted += 1
            if emitted in ready:
                yield ready.pop(emitted).result()
                emitted += 1
            elif pending:
                done, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    ready[pending.pop(future)] = future
                del done, future
            else:
                break
    finally:
        if pending:
            for task in pending:
                task.cancel()
            wait(pending)


def independent_reads(function, take, workers):
    """Keep independent reads bounded. Completed jobs may discover more work."""
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending = set()
        while True:
            check_stop()
            batch = take(2 * workers - len(pending))
            pending.update(pool.submit(function, item) for item in batch)
            if not pending:
                return
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                yield future.result()


@contextmanager
def prefetch(function, items, workers):
    """Bound submitted work; only the caller advances items and writes the ZIP."""
    worker_count(workers)
    if workers == 1:
        yield map(function, items)
        return
    pool = ThreadPoolExecutor(max_workers=workers)
    results = bounded_map(pool, function, items, workers, lookahead=workers * 8)
    try:
        yield results
    finally:
        results.close()
        pool.shutdown(wait=True, cancel_futures=True)


class Report:
    def __init__(self, source, full, workers, scope):
        self.catalogs = Catalogs(source)
        self.data = {"source": source, "mode": "full" if full else "quick",
                     "workers": workers, "scope": scope, "started_utc": timestamp(),
                     "counts": {}, "groups": {}, "checks": {}, "not_verified": []}

    def write(self, archive, *, replacing=False, checkpoint=None):
        d = self.data
        d["finished_utc"] = timestamp()
        if "inventory" in d:
            inventory = d["inventory"]
            # Jira keys are archive paths; Mattermost lists its discovery and data reads.
            entries = (inventory["objects"] if "objects" in inventory else
                       (dict(item, object=path.rsplit("/", 1)[-1].split(".")[0], path=path)
                        for path, item in inventory.items()))
            by_resource = {}
            status_counts = {}
            for entry in entries:
                status = entry["status"]
                status_counts[status] = status_counts.get(status, 0) + 1
                if entry.get("path"):
                    kind = entry["object"]
                    by_resource[kind] = by_resource.get(kind, 0) + entry.get("count", 0)
            d["inventory_summary"] = {"collections_by_outcome": status_counts,
                                      "reported_records_by_resource": by_resource}
        discrepancies = {
            "no_search_queries_to_verify": int(d.get("search_queries") == {} and d["mode"] == "full"),
            "issue_details_unavailable": sum(map(len, d.get("unavailable", {}).values())),
            "channels_with_deleted_post_access_errors": sum(
                "deleted_posts_access_error" in group for group in d["groups"].values()),
            "unique_files_unavailable": len(d.get("unavailable_files", {})),
            "issue_queries_changed_or_unverified": sum(
                q.get("id_recheck", {}).get("status") in {"changed", "incomplete", "unavailable"}
                for q in d.get("search_queries", {}).values()),
            "channels_changed_or_unverified": sum(
                group.get("id_recheck", {}).get("status") in {"changed", "unavailable"}
                for group in d["groups"].values()),
            "supplemental_collections_with_gaps": sum(
                n for state, n in d.get("inventory_summary", {}).get("collections_by_outcome", {}).items()
                if state in {"partial", "skipped", "unavailable"}),
        }
        d["findings"] = {key: n for key, n in discrepancies.items() if n}
        finalize(d, replacing, checkpoint)
        self.catalogs.write(archive, d)
        write_json(archive, d)
        lines = [f'{d["source"]} export ({d["mode"]})', f'DataExporter {EXPORTER_VERSION}', f'Outcome: {d["outcome"]}', f'Scope: {d["scope"]}',
                 f'{d["started_utc"]} — {d["finished_utc"]}']
        if d.get("interrupted"):
            stop = d["interrupted"]
            lines += ['', 'INTERRUPTED: the export was stopped (Ctrl+C). This archive is incomplete; run the export again.',
                      f'  Groups complete: {", ".join(stop.get("complete", [])) or "none"}',
                      f'  Group in progress (rows saved up to the stop): {stop.get("in_progress") or "none"}']
            if stop.get("note"):
                lines.append(f'  {stop["note"]}')
        lines += ['', 'Saved:']
        lines.extend(f'  {k}: {v}' for k, v in d["counts"].items())
        if d["findings"]:
            lines += ['', 'Review these gaps (individual reasons in report.json):']
            lines.extend(f'  {k}: {v}' for k, v in d["findings"].items())
        if d["gaps"].rows:
            lines += ["", f"Missing or incomplete resources: {len(d['gaps'].rows)}. See report.json → gaps."]
        lines += ['', 'Processed groups:']
        for key, group in d["groups"].items():
            lines.append(f'  {key}: ' + json.dumps(group, ensure_ascii=False))
        lines += ['', 'Checks:'] + [f'  {k}: {v}' for k, v in d["checks"].items()]
        lines += ['', 'Not independently verified or outside scope:']
        lines.extend('  ' + note for note in d["not_verified"])
        if "inventory" in d:
            lines += ['', 'Supplemental data (including empty or unavailable collections):',
                      json.dumps(d["inventory_summary"], ensure_ascii=False),
                      'See report.json → inventory for individual resources, reasons and counts.']
        if d["findings"]:
            warnings = ", ".join(f"{key}={value}" for key, value in d["findings"].items())
            print(f'{d["source"]}: review report.txt ({warnings}).', file=sys.stderr)
        archive.writestr("report.txt", '\n'.join(lines) + '\n')
