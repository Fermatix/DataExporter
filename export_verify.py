"""Offline, streaming verification for DataExporter archives."""
import argparse
import json
from pathlib import Path
import zlib
from zipfile import ZipFile, BadZipFile

from export_guard import binary_key, stamp
from export_index import IdSet


def verify(path):
    with ZipFile(path) as archive:
        if len(archive.NameToInfo) != len(archive.filelist):
            raise ValueError("Duplicate archive member")
        report = json.loads(archive.read("report.json"))
        source, mode = report["source"].lower(), report["mode"]
        if "selection" in report and archive.comment != stamp(source, mode, report["selection"]):
            raise ValueError("Selection metadata mismatch")
        for name in ("report.txt", "users.jsonl", "files.jsonl"):
            if name != "report.txt" and ("catalogs" not in report or (name == "files.jsonl" and mode == "quick")):
                continue
            archive.getinfo(name)
        for name in {"jira": ("issues.jsonl",), "mattermost": ("calls.jsonl","posts.jsonl","channels.jsonl")}.get(source, ()):
            archive.getinfo(name)
        files = IdSet()
        totals = {}
        records = 0
        for info in archive.infolist():
            name = info.filename
            if name == "report.json":
                continue
            with archive.open(info) as stream:
                binary = binary_key(source, name)
                if name.endswith(".json") and not binary:
                    json.load(stream)
                    continue
                if not name.endswith(".jsonl") or binary:
                    while stream.read(256 * 1024):
                        pass
                    continue
                totals[name] = 0
                for i, line in enumerate(stream, 1):
                    try:
                        data = json.loads(line.decode("utf-8"))
                    except (UnicodeError, ValueError) as exc:
                        raise ValueError(f"{name}:{i}: not JSON: {exc}") from exc
                    records += 1
                    totals[name] += 1
                    if not isinstance(data, dict):
                        continue
                    if name == "files.jsonl" and data.get("status") == "saved":
                        asset = archive.getinfo(data["archive_path"])
                        if asset.filename == "files.jsonl":
                            raise ValueError(f"{name}:{i}: invalid reference to the catalog")
                        if data.get("size") is not None and asset.file_size != data["size"]:
                            raise ValueError(f"{name}:{i}: wrong file size")
                        files.add(asset.filename)
                    if name == "issues.jsonl" and source == "jira":
                        for entry in (data.get("fields") or {}).get("attachment") or []:
                            if entry.get("archivePath"):
                                archive.getinfo(entry["archivePath"])
                    if name == "calls.jsonl":
                        for key in ("recordings", "transcriptions", "captions"):
                            for item in data.get(key, []):
                                if item.get("status") == "saved":
                                    archive.getinfo(item["archive_path"])
                    if source == "figma" and name.endswith(("renders.jsonl", "/fills.jsonl")):
                        if data.get("requested_path") and not data.get("error"):
                            archive.getinfo(data["requested_path"])
        for name, info in report.get("resources", {}).items():
            if info.get("status") in ("read", "partial") and info.get("kind") == "jsonl":
                if totals.get(name) != info["count"]:
                    raise ValueError(f"{name}: record count differs from report")
            if info.get("status") == "saved" and info.get("kind") == "file":
                if archive.getinfo(name).file_size != info["bytes"]:
                    raise ValueError(f"{name}: size differs from report")
        if "catalogs" in report:
            if totals.get("users.jsonl") != report["catalogs"]["users"]:
                raise ValueError("User catalog does not match the reported count")
            for name in archive.NameToInfo:
                if binary_key(source, name) and name not in files:
                    raise ValueError(f"{name}: missing from file catalog")
        if "catalogs" in report and len(files) != report["catalogs"]["files"]:
            raise ValueError("File catalog does not match the reported count")
        return f"OK: {len(archive.filelist)} members, {records} JSONL rows. Export outcome: {report['outcome']}"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    try:
        print(verify(parser.parse_args().archive))
    except (OSError, EOFError, ValueError, BadZipFile, KeyError, TypeError, AttributeError,
            RuntimeError, zlib.error) as exc:
        parser.exit(1, f"Verification failed: {exc}\n")
