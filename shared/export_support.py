"""Reporting and bounded I/O concurrency shared by both command-line exporters."""
from __future__ import annotations

from contextvars import copy_context
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from shutil import copyfileobj
import sys
import tempfile
from threading import Lock, local
import weakref
from zipfile import BadZipFile, ZIP_STORED, ZipInfo

from .export_catalog import Catalogs
from .export_run import check_space, RetryPrior
from .export_stop import check_stop
from .export_report import EXPORTER_VERSION, finalize, write_json


DEFAULT_WORKERS = 8


class StagedMembers:
    """Collect one job’s ZIP members in a single bounded spool for the ordered writer."""
    def __init__(self):
        self.data = tempfile.SpooledTemporaryFile(max_size=128 * 1024)
        # A failed page or Ctrl+C can abandon a prepared result before publish().
        weakref.finalize(self, self.data.close)
        self.members = []

    @contextmanager
    def open(self, name, mode, *, force_zip64):
        start = self.data.tell()
        try:
            yield self.data
        finally:
            # Even a denied later page must keep the rows already read.
            self.members.append((name, start, self.data.tell()))

    def writestr(self, name, data):
        with self.open(name, "w", force_zip64=True) as out:
            out.write(data)

    def receive_file(self, fetch):
        """A single download whose name depends on its validated bytes."""
        if self.members:
            raise ValueError("A standalone download requires an empty spool")
        name = fetch(self.data)
        self.members.append((name, 0, self.data.seek(0, os.SEEK_END)))
        return name

    def copy_to(self, archive, rename=None):
        with self.data:
            for name, start, end in self.members:
                self.data.seek(start)
                with archive.open(rename(name) if rename else name, "w", force_zip64=True) as out:
                    while self.data.tell() < end:
                        out.write(self.data.read(min(end - self.data.tell(), 256 * 1024)))


class _CsvLine:
    @staticmethod
    def write(line):
        return line


def csv_formatter(columns, *, delimiter=","):
    """Return formatted CSV lines so both tables can share one formatting pass."""
    return csv.DictWriter(_CsvLine(), fieldnames=columns, delimiter=delimiter)


def archive_binary(archive, local, name, checkpoint=None):
    """Skip redundant DEFLATE work for already compressed media, even without extensions."""
    if checkpoint and (direct := checkpoint.deferred.pop(str(local), None)):
        member, key, url, tag = direct
        old = checkpoint.prior.getinfo(member)
        check_space(local.parent, old.file_size)
        info = ZipInfo(name, old.date_time)
        info.file_size = old.file_size
        info.extra = checkpoint.extra(key, url, tag)
        try:
            with checkpoint.prior.open(old) as source, archive.open(info, "w") as target:
                while chunk := source.read(256 * 1024):
                    check_stop()
                    target.write(chunk)
        except (BadZipFile, EOFError):
            raise RetryPrior from None
        if info.file_size != old.file_size or info.CRC != old.CRC:
            raise RetryPrior
        return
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


def archive_options(parser, quick_help, *, max_workers=DEFAULT_WORKERS):
    parser.add_argument("--preflight", action="store_true", help="Probe read access and sample sizes without writing a ZIP")
    parser.add_argument("--quick", action="store_true", help=quick_help + " (default: full export)")
    parser.add_argument("--output", type=Path, help="ZIP path (default directory: EXPORT_DIR or exports/)")
    parser.add_argument("--workers", type=int, choices=range(1, max_workers + 1),
                        metavar="WORKERS", default=DEFAULT_WORKERS,
                        help=f"Maximum concurrent requests (1–{max_workers}; default: %(default)s)")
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
                job = pool.submit(copy_context().run, fn, item)
                pending[job] = submitted
                submitted += 1
                # A saturated WorkPool may have run this job inline. Drain it
                # before building another potentially large historical document.
                if isinstance(pool, WorkPool) and job.done():
                    ready[pending.pop(job)] = job
                    del job
                    break
                del job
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


class WorkPool(ThreadPoolExecutor):
    """Lend idle threads to nested jobs without queuing a child behind its parent."""

    def __init__(self, workers):
        super().__init__(max_workers=workers)
        self.workers = workers
        self.busy = 0
        self.lock = Lock()
        self.thread = local()

    def submit(self, fn, /, *args, **kwargs):
        def run():
            self.thread.worker = True
            return fn(*args, **kwargs)

        # The producer may queue ahead. Count *queued* jobs as well as running
        # ones so that a parent only waits on a child with a reserved thread.
        with self.lock:
            if self.busy < self.workers or not getattr(self.thread, "worker", False):
                job = super().submit(run)
                self.busy += 1
            else:
                job = None
        if job is not None:
            job.add_done_callback(self._release)
            return job
        check_stop()
        ready = Future()
        try:
            ready.set_result(fn(*args, **kwargs))
        except Exception as exc:
            ready.set_exception(exc)
        return ready

    def _release(self, job):
        with self.lock:
            self.busy -= 1

    def ordered(self, fn, items, *, window=None):
        n = window or self.workers
        return bounded_map(self if n > 1 else None, fn, items, n, lookahead=n)


def independent_reads(function, take, pool):
    """Keep independent reads bounded. Completed jobs may discover more work."""
    pending = set()
    while True:
        check_stop()
        batch = take(2 * pool.workers - len(pending))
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
