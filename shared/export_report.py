"""Common coverage fields and the publication policy for all six exporters."""
from collections import Counter
from io import TextIOWrapper
import json
import re

from .export_index import Index, Records
from .export_guard import stamp

EXPORTER_VERSION = "3.0.0"


class _ReportReader:
    """Stream the large maps and arrays emitted by write_json, one entry at a time."""
    def __init__(self, stream):
        self.stream = stream
        self.decoder = json.JSONDecoder()
        self.data = ""
        self.pos = 0

    def fill(self):
        chunk = self.stream.read(64 * 1024)
        self.data = self.data[self.pos:] + chunk
        self.pos = 0
        return bool(chunk)

    def peek(self):
        while True:
            while self.pos < len(self.data):
                char = self.data[self.pos]
                if char not in " \t\r\n":
                    return char
                self.pos += 1
            if not self.fill():
                return ""

    def expect(self, char):
        if self.peek() != char:
            raise ValueError(f"Invalid report.json: expected {char!r}")
        self.pos += 1

    def value(self, *, raw=False):
        self.peek()
        while True:
            try:
                value, end = self.decoder.raw_decode(self.data, self.pos)
            except json.JSONDecodeError as exc:
                # Strings, escapes and keywords can straddle block boundaries.
                if exc.pos < len(self.data) - 8 and not exc.msg.startswith("Unterminated string"):
                    raise
                if not self.fill():
                    raise
                continue
            # A number can end at a block boundary or just before a split exponent.
            if type(value) in (int, float) and (end == len(self.data) or self.data[end] in ".eE"):
                if self.fill():
                    continue
                raise ValueError("Invalid number at end of report.json")
            if raw:
                value = self.data[self.pos:end]
            self.pos = end
            return value

    def entries(self, opening):
        """Yield each key (None for arrays); the caller consumes its value."""
        closing = "}" if opening == "{" else "]"
        self.expect(opening)
        if self.peek() != closing:
            while True:
                key = None
                if opening == "{":
                    if self.peek() != '"':
                        raise ValueError("Expected object key in report.json")
                    key = self.value()
                    self.expect(":")
                yield key
                if self.peek() == closing:
                    break
                self.expect(",")
        self.expect(closing)

    def read(self, replacing):
        report = {}
        for name in self.entries("{"):
            if name in ("source", "mode", "schema_version", "selection", "catalogs", "counts", "outcome"):
                report[name] = self.value()
            elif name == "resources":
                report[name] = Index.from_json((key, self.value(raw=True)) for key in self.entries("{"))
            elif name == "groups" or name == "inventory":
                report[name] = index = Index()
                for key in self.entries("{"):
                    if name == "inventory" and key == "objects" and self.peek() == "[":
                        objects = Records()
                        for _ in self.entries("["):
                            item = self.value()
                            if item.get("scope") in ("site", "team", "channel") and item.get("path"):
                                objects.append(item)
                        report[name] = {"objects": objects}
                    elif name == "inventory" and not replacing:
                        self.value()
                    else:
                        index[key] = self.value()
            elif name == "gaps" and replacing:
                report[name] = gaps = Records()
                for _ in self.entries("["):
                    gaps.append(self.value())
            elif self.peek() == "{":
                for _ in self.entries("{"):
                    if self.peek() == "[":
                        self.skip_array()
                    else:
                        self.value()
            elif self.peek() == "[":
                self.skip_array()
            else:
                self.value()
        if self.peek():
            raise ValueError("Extra data after report.json")
        return report

    def skip_array(self):
        for _ in self.entries("["):
            self.value()


def read_large_report(archive, replacing):
    with archive.open("report.json") as raw, TextIOWrapper(raw, encoding="utf-8", newline="") as stream:
        return _ReportReader(stream).read(replacing)


_CORE = {
    "figma": r"teams/[^/]+/folders|folders/[^/]+/(?:children|files)|files/[^/]+/document",
    "confluence": r"(?:spaces-current|spaces-archived|pages|blogposts)|spaces/[^/]+/(?:pages|blogposts)|(?:pages|blogposts)/[^/]+/detail",
    "trello": r"(?:boards|workspaces)(?:\.jsonl#list)?|workspaces/[^/]+/boards|boards/[^/]+/(?:board|cards|cards\.jsonl#(?:list|[^/]+/detail))",
    "youtrack": r"(?:issues|articles)(?:\.jsonl#[^/]+)?|projects|articles/[^/]+/observation",
}


class Gaps(Records):
    def __init__(self):
        super().__init__()
        self.blocker = None

    def add(self, path, reason, *, critical=False, **details):
        if critical and not self.blocker:
            self.blocker = f"{path}: {reason}"
        self.append(dict(path=path, reason=reason, critical=critical, **details))

    def collect_resources(self, report, source):
        # Disk-backed entries are decoded just once for counts and gaps.
        outcomes = Counter()
        records = files = size = 0
        for path, entry in report["resources"].items():
            outcomes[entry["status"]] += 1
            if entry["kind"] == "jsonl":
                records += entry["count"]
            elif entry["kind"] == "file":
                files += entry["count"]
            size += entry.get("bytes", 0)
            if entry["status"] in ("read", "saved"):
                continue
            critical = bool(re.fullmatch(_CORE.get(source, r"(?!)"), path.removesuffix(".jsonl")))
            self.add(path, entry.get("reason") or entry["status"], critical=critical,
                     status=entry["status"], http_status=entry.get("http_status"))
        if not any(outcomes[state] for state in ("read", "saved", "partial")):
            failures = dict(Counter(e.get("http_status", e["status"]) for e in report["resources"].values()))
            first = next(iter(self), None)
            detail = f" {first['path']}: {first['reason']}" if first else ""
            raise ValueError(f"No requested resource could be read ({failures}); existing archive preserved.{detail}")
        report["counts"] = dict(records=records, files=files, file_bytes=size)
        report["resource_outcomes"] = outcomes

    def collect(self, report):
        source = report["source"].lower()
        if "resources" in report:
            self.collect_resources(report, source)
        if source == "figma":
            for key, group in report["groups"].items():
                if group.get("geometry_unavailable"):
                    self.add(f"files/{key}/document.jsonl#geometry", "Vector paths unavailable",
                             http_status=group["geometry_unavailable"])
                for kind in ("null_renders", "failed_renders", "unverified_renders"):
                    if group.get(kind):
                        self.add(f"files/{key}/renders.jsonl", kind, count=group[kind])
        for query, entry in report.get("search_queries", {}).items():
            status = entry.get("id_recheck", {}).get("status")
            if status in ("changed", "unavailable", "incomplete") or entry.get("check") == "incomplete":
                self.add(query, status or "incomplete", critical=True)
        for key, group in report["groups"].items():
            if source == "jira" and group.get("access_error"):
                self.add(f"projects/{key}", group["access_error"], critical=True)
            if source == "mattermost":
                state = group["status"]
                recheck = group["id_recheck"]["status"]
                if state != "read" or recheck in ("changed", "unavailable"):
                    self.add(f"channels/{key}", state if state != "read" else recheck, critical=True)
                if group.get("deleted_posts_access_error"):
                    self.add(f"channels/{key}/deleted", group["deleted_posts_access_error"])
                if group.get("missing_message_text"):
                    self.add(f"channels/{group.get('directory', key)}/posts.jsonl#message", "Missing message text",
                             count=group["missing_message_text"])
                if group.get("unmatched_call_assets"):
                    self.add(f"channels/{key}/calls", "Missing parent call for recording or transcript",
                             count=group["unmatched_call_assets"])
                if group.get("missing_call_times"):
                    self.add(f"calls.jsonl#{key}", "Missing or inconsistent call timestamps",
                             count=group["missing_call_times"])
        for key, entries in report.get("unavailable", {}).items():
            for e in entries:
                self.add(f"issues/{key}/{e['resource']}", e.get("note") or str(e["status"]), **e)
        for key, reason in report.get("unavailable_files", {}).items():
            self.add(f"files/{key}", reason)
        inventory = report.get("inventory", {})
        if source == "mattermost":
            objects = inventory.get("objects", [])
            fallback = any(e["object"] == "joined_including_archived" and e["scope"] == "team" for e in objects)
            for e in objects:
                if e["status"] == "ok":
                    continue
                discovery = e["object"] in ("joined_including_archived", "public_channels", "joined_teams", "visible_teams")
                if e["object"] == "joined_including_archived" and e["scope"] == "site" and fallback:
                    discovery = False
                details = {"profile_id": e["id"]} if e["object"] == "profile" else {}
                self.add(e.get("path") or f"{e['object']}/{e['id']}", e.get("reason") or e["status"],
                         critical=discovery, **details)
        elif source == "jira":
            for path, e in inventory.items():
                if e["status"] != "complete" or e.get("unavailable"):
                    self.add(path, e.get("reason") or e["status"], critical=e.get("critical", False))


def finalize(report, replacing, checkpoint):
    if checkpoint and checkpoint.selection is not None:
        report["selection"] = checkpoint.selection
    gaps = Gaps()
    gaps.collect(report)
    if replacing and gaps.blocker and not report.get("interrupted"):
        if checkpoint:
            checkpoint.discard_json()
        raise RuntimeError(f"Incomplete core data ({gaps.blocker}). Previous ZIP preserved. "
                           "Repeat the export after access or service availability is restored.")
    report["source"] = report["source"].lower()
    report["schema_version"] = 3
    report["exporter_version"] = EXPORTER_VERSION
    report["gaps"] = gaps
    report["checks"]["core_data"] = "incomplete" if gaps.blocker else "read"
    if report.get("interrupted"):
        outcome = "interrupted"
    elif gaps.rows or report.get("findings"):
        outcome = "partial"
    elif report["mode"] == "quick" or report["checks"].get("independent_recheck") == "not_available":
        outcome = "unverified"
    else:
        outcome = "complete"
    report["outcome"] = outcome


def write_json(archive, report):
    if "selection" in report:
        archive.comment = stamp(report["source"], report["mode"], report["selection"])
    # Avoid materializing large indexes or a second copy of the complete report.
    def emit(value):
        if isinstance(value, (Index, dict)):
            out.write("{")
            for n, (key, item) in enumerate(value.items()):
                if n:
                    out.write(",")
                out.write(json.dumps(str(key), ensure_ascii=False) + ":")
                if isinstance(value, Index):
                    out.write(json.dumps(item, ensure_ascii=False, allow_nan=False))
                else:
                    emit(item)
            out.write("}")
        elif isinstance(value, Records):
            out.write("[")
            for n, gap in enumerate(value.rows.values()):
                if n:
                    out.write(",")
                out.write(json.dumps(gap, ensure_ascii=False))
            out.write("]")
        else:
            out.write(json.dumps(value, ensure_ascii=False, allow_nan=False))

    with archive.open("report.json", "w", force_zip64=True) as binary:
        with TextIOWrapper(binary, encoding="utf-8", newline="\n") as out:
            emit(report)
            out.write("\n")
