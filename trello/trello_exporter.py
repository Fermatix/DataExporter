"""Read-only Trello REST v1 exporter. See README.md for archive layout and limits."""

from __future__ import annotations

from contextlib import closing, nullcontext
import socket
import ssl
import sys
from http.client import HTTPException
from itertools import islice, zip_longest
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.export_support import WorkPool, bounded_map, independent_reads
from shared.export_index import GroupedRows, IdSet, Index
from shared.export_run import checked_pages, validate_download
from shared.service_export import download_asset, read_object, ApiError, InvalidDownload, run_cli, segment


ME = "1/members/me"
ALL = {"fields": "all"}
INVENTORY = {"filter": "all", **ALL}
ACTIONS = {**INVENTORY, "memberCreator_fields": "all", "member_fields": "all"}


def part(value):
    """Quote one API path component; never follow a path supplied in a record."""
    if not isinstance(value, str) or value in ("", ".", "..") or "/" in value or "\\" in value:
        raise ValueError("Invalid Trello path component")
    return quote(value, safe="")


def _objects(api, path, params):
    data = api.get(path, params)
    if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
        raise ValueError(f"Expected a list of Trello records at {path}")
    return data


@checked_pages(ValueError)
def objects(api, path, params=None):
    yield from _objects(api, path, params)


@checked_pages(ValueError)
def single(api, path, params=None, *, expected_id, member=None):
    data = read_object(api, member, path, params)
    if not isinstance(data, dict) or data.get("id") != expected_id:
        raise ValueError(f"Trello returned a missing or mismatched ID at {path}")
    yield data


@checked_pages(ValueError, KeyError, TypeError)
def pages(api, path, params, limit=500):
    """Newest first. Continue through short/clamped pages until the server returns []."""
    seen = IdSet()
    before = None
    while True:
        query = {**params, "limit": limit}
        if before is not None:
            query["before"] = before
        page = _objects(api, path, query)
        if not page:
            return
        cursor = page[-1]["id"]
        if cursor in seen:
            raise ValueError(f"Trello pagination did not advance at {path}")
        for item in page:
            if seen.add(item["id"]):
                yield item
        before = cursor


def save(out, scope, name, rows, visit=None, *, extra=False):
    path = f"{scope}/{name}.jsonl"
    def stream():
        for row in rows:
            if visit:
                visit(row)
            yield row

    data = stream()
    if extra:
        data = out.optional_rows(path, data, scope=scope, extra=range(300, 600))
    count = out.rows(path, data, scope=scope)
    if extra and (status := out.resources[path].get("http_status")) and status not in (403, 404):
        state = "partial" if count else "unavailable"
        out.note(f"{path}: {state} (HTTP {status}).")
    return count


def resources(api, out, scope, base, endpoints, pool=None):
    def fetch(endpoint):
        name, params = endpoint
        save(out, scope, name, objects(api, f"{base}/{name}", params), extra=True)
    for _ in (pool.ordered(fetch, endpoints) if pool else map(fetch, endpoints)):
        pass


def optional_file(out, scope, path, writer, expected=None, *, direct=False):
    def validate(target, size):
        if type(expected) is int and expected >= 0 and size != expected:
            raise InvalidDownload(f"received {size} bytes, expected {expected}")

    def fetch(target):
        try:
            with validate_download(validate):
                size = writer(target)
            validate(target, size)
            return size
        except (socket.gaierror, ssl.SSLError, ConnectionError, TimeoutError, HTTPException) as exc:
            raise InvalidDownload("binary transfer failed") from exc
        except InvalidDownload:
            raise
        except ValueError as exc:
            raise InvalidDownload("transport rejected the binary URL or response") from exc

    out.file(path, fetch, scope=scope, recoverable=range(300, 600), direct=direct)
    entry = out.resources[path]
    if entry["status"] == "unavailable":
        status = entry.get("http_status")
        reason = f"binary unavailable (HTTP {status})" if status else entry["reason"]
        out.note(f"{path}: {reason}; metadata retained.")


def attachment_files(api, out, scope, card_id, attachments):
    for att in attachments:
        aid = att["id"]
        if att.get("isUpload") is not True:
            link = att.get("url")
            target = f"{scope}/{segment(aid)}/external"
            if not isinstance(link, str) or not link.lower().startswith("https://"):
                out.gap(target, kind="file", scope=scope, reason="External attachment needs a public HTTPS URL")
                continue
            def external(dest):
                return download_asset(api.external_download, link, dest, image=False)
            optional_file(out, scope, target, external, att.get("bytes"))
            continue
        # fileName is stable after display-name edits. Older records only have a URL.
        filename = att.get("fileName")
        if not filename:
            url_path = urlsplit(att.get("url") or "").path
            if "/download/" in url_path:
                filename = unquote(url_path.rsplit("/", 1)[-1])
        filename = filename or att.get("name")
        try:
            quoted = part(filename)
        except ValueError:
            out.gap(f"{scope}/{segment(aid)}", kind="file", scope=scope,
                    reason="Missing or unsafe download filename")
            out.note(f"{scope}: missing or unsafe download filename for attachment {segment(aid)}")
            continue
        route = f"1/cards/{part(card_id)}/attachments/{part(aid)}/download/{quoted}"
        target = f"{scope}/{segment(aid)}/{segment(filename)}"
        optional_file(out, scope, target, lambda dest: api.download(route, dest), att.get("bytes"), direct=True)


def combine(base, detail):
    """Fill omitted fields recursively; retain conflicting values from the list."""
    result = dict(base)
    previous = {}
    for key, value in detail.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            result[key] = combine(base[key], value)
        else:
            if key in base and base[key] != value:
                previous[key] = base[key]
            result[key] = value
    if previous:
        if "_listed" in base:
            previous["_listed"] = base["_listed"]
        result["_listed"] = previous
    return result


def board_record(row):
    return {k: v for k, v in row.items() if k != "myPrefs"}


def action_card(item):
    return ((item.get("data") or {}).get("card") or {}).get("id") or item.get("card_id")


def actions(api, out, store, scope, base, cid=None):
    member = scope + "/history.jsonl"
    params = ACTIONS if cid else {**ACTIONS, "reactions": "true"}
    feed = pages(api, base + "/actions", params)
    key = member + ("#" + segment(cid) if cid else "#board")
    for item in out.optional_rows(key, feed, scope=scope, extra=range(300, 600)):
        if cid and not action_card(item):
            item = dict(item, card_id=cid)
        store.add(member, item, item["id"], merge=combine)


def export_board(api, out, board_id, pool):
    scope = f"boards/{segment(board_id)}"
    base = f"1/boards/{part(board_id)}"
    save(out, scope, "board", map(board_record, single(api, base, {
        **ALL, "tags": "true", "pluginData": "true", "lists": "none",
    }, expected_id=board_id)), extra=True)
    resources(api, out, scope, base, [
        ("lists", INVENTORY), ("members", ALL),
        ("memberships", {"filter": "all", "member": "true", "member_fields": "all",
                         "orgMemberType": "true"}),
        ("customFields", None), ("checklists", {**ALL, "checkItems": "all", "checkItem_fields": "all"}),
        ("boardPlugins", None), ("plugins", None),
    ], pool)
    labels = save(out, scope, "labels", objects(api, base + "/labels", {**ALL, "limit": 1000}), extra=True)
    if labels == 1000:
        out.note(f"{scope}: labels reached Trello's 1000-label limit; there is no documented cursor.")
    out.groups[scope] = {"board_id": board_id}


def discover_cards(api, out, board_id, store, listings):
    scope = f"boards/{segment(board_id)}"
    base = f"1/boards/{part(board_id)}"
    # Board history must precede card history when merging the same action ID.
    actions(api, out, store, scope, base)
    member = scope + "/cards.jsonl"
    listing = pages(api, base + "/cards/all", {**ALL, "sort": "-id"}, limit=100)
    def overlap(first, second):
        return {"board": first["board"], "card": combine(first["card"], second["card"]), "overlap": True}
    for row in out.optional_rows(member + "#list", listing, scope=scope):
        listings.add("cards", {"board": board_id, "card": row}, row["id"], merge=overlap)


def export_card(api, out, listing, boards, files, store):
    board_id, listed = listing["board"], listing["card"]
    cid = listed["id"]
    scope = f"boards/{segment(board_id)}"
    member = scope + "/cards.jsonl"
    card_base = f"1/cards/{part(cid)}"
    detail = {**ALL, "attachments": "true", "attachment_fields": "all",
              "members": "true", "member_fields": "all", "membersVoted": "true",
              "memberVoted_fields": "all", "pluginData": "true", "stickers": "true",
              "sticker_fields": "all", "checkItemStates": "true", "customFieldItems": "true"}
    def optional(name, rows):
        return out.optional_rows(f"{member}#{segment(cid)}/{name}", rows, scope=scope, extra=range(300, 600))

    conflict = listing.get("overlap") or listed.get("idBoard", board_id) != board_id
    record = None if conflict else next(optional("detail", single(api, card_base, detail, expected_id=cid)), None)
    if conflict or (record is not None and record.get("idBoard", board_id) != board_id):
        # A move can place the same card on two listing pages, even across a resume.
        # Resolve the current parent before writing any card-specific files or actions.
        try:
            with out.checkpoint.live() if out.checkpoint else nullcontext():
                record = next(single(api, card_base, detail, expected_id=cid))
            confirmed = record.get("idBoard")
            if confirmed not in boards:
                raise ValueError(f"Trello card {cid}: current board missing or outside the export")
        except (ApiError, ValueError):
            if out.checkpoint:
                out.checkpoint.discard_json()
            raise
        out.note(f"Card {cid}: conflicting board membership; confirmed board {confirmed}.")
        scope = f"boards/{segment(confirmed)}"
        member = scope + "/cards.jsonl"
    values = dict(record or {})
    expected = None
    for badges in (values.get("badges"), listed.get("badges")):
        count = badges.get("attachments") if isinstance(badges, dict) else None
        if type(count) is int and count >= 0:
            expected = count
            break

    def short_attachments(items):
        return expected is not None and len({item.get("id") for item in items
                                              if isinstance(item, dict) and item.get("id")}) < expected

    for name in ("checkItemStates", "customFieldItems", "membersVoted", "pluginData", "stickers", "attachments"):
        embedded = values.get(name)
        if not isinstance(embedded, list) or (name == "attachments" and short_attachments(embedded)):
            params = None if name in ("pluginData", "customFieldItems") else ALL
            # A count conflict also invalidates a previously cached empty resource.
            recheck = name == "attachments" and expected and out.checkpoint
            with out.checkpoint.live() if recheck else nullcontext():
                rows = list(optional(name, objects(api, f"{card_base}/{name}", params)))
            # A denied subresource isn't an empty list. Keep the gap, but use
            # the board listing for both the card and the download queue.
            if not rows and f"{member}#{segment(cid)}/{name}" in out.resources:
                fallback = listed.get(name)
                if isinstance(fallback, list) and all(isinstance(item, dict) for item in fallback):
                    rows = fallback
            if name == "attachments" and short_attachments(rows):
                # Keep every usable ID from the same card, preferring the dedicated endpoint.
                known = {}
                for source in (listed.get(name), embedded, rows):
                    if isinstance(source, list):
                        for item in source:
                            if isinstance(item, dict) and item.get("id"):
                                known[item["id"]] = item
                rows = list(known.values())
                gap = f"{member}#{segment(cid)}/{name}"
                if len(rows) < expected and gap not in out.resources:
                    out.gap(gap, kind="jsonl", scope=scope,
                            reason=f"Attachment count mismatch: expected {expected}, saved {len(rows)}")
            values[name] = rows
    if files:
        attachment_files(api, out, scope + "/attachments/" + segment(cid), cid, values["attachments"])
    actions(api, out, store, scope, card_base, cid)
    return member, combine(listed, values)


def write_board(out, scope, cards, store):
    # Count the merged, unique actions as they are written, not the two overlapping feeds.
    remaining = Index()
    def card_rows():
        for row in cards.encoded(scope + "/cards.jsonl"):
            badges = row.data.get("badges")
            count = badges.get("comments") if isinstance(badges, dict) else None
            if type(count) is int and count > 0:
                remaining[row.data["id"]] = count
            yield row

    def history():
        for row in store.encoded(scope + "/history.jsonl"):
            if row.data.get("type") == "commentCard" and remaining:
                cid = action_card(row.data)
                if count := remaining.get(cid):
                    remaining[cid] = count - 1
            yield row

    out.rows(scope + "/cards.jsonl", card_rows(), scope=scope)
    out.rows(scope + "/history.jsonl", history(), scope=scope)
    for cid, count in remaining.items():
        if count:
            out.gap(scope + "/history.jsonl#" + segment(cid) + "/comments", kind="jsonl", scope=scope,
                    reason=f"Missing {count} comment(s) compared with card badges")


def export_trello(api, out, args):
    with closing(GroupedRows()) as store, closing(GroupedRows()) as cards, WorkPool(args.workers) as pool:
        export_workspaces(api, out, args, store, cards, pool)


def export_workspaces(api, out, args, store, cards, pool):
    boards, workspaces = set(), set()
    progress = out.progress
    if progress:
        progress.phase("listing workspaces and boards")

    def remember_board(row):
        boards.add(row["id"])
        store.add("boards.jsonl", board_record(row), row["id"], merge=combine)
        if row.get("idOrganization"):
            oid = row["idOrganization"]
            if oid not in workspaces:
                workspaces.add(oid)
                store.add("workspaces.jsonl", {"id": oid}, oid)

    for row in out.optional_rows("boards.jsonl#list", objects(api, ME + "/boards", INVENTORY)):
        remember_board(row)
    for row in out.optional_rows("workspaces.jsonl#list", objects(api, ME + "/organizations", INVENTORY)):
        workspaces.add(row["id"])
        store.add("workspaces.jsonl", row, row["id"])

    if not boards and not workspaces and all(name + ".jsonl#list" in out.resources for name in ("boards", "workspaces")):
        raise ValueError("Neither the board nor the workspace directory could be read.")

    if progress:
        progress.items("workspaces", len(workspaces))
    for oid in sorted(workspaces):
        base = f"1/organizations/{part(oid)}"
        scope = f"workspaces/{segment(oid)}"
        save(out, scope, "organization", single(api, base, ALL, expected_id=oid),
             lambda row: store.add("workspaces.jsonl", row, oid, merge=combine), extra=True)
        save(out, scope, "boards", map(board_record, objects(api, base + "/boards", INVENTORY)), remember_board)
        resources(api, out, scope, base, [
            ("members", ALL), ("memberships", {"filter": "all", "member": "true"}),
            ("tags", None), ("pluginData", None), ("exports", None),
        ], pool)
        save(out, scope, "history", pages(api, base + "/actions", ACTIONS), extra=True)
        out.groups[scope] = {"workspace_id": oid}
        if progress:
            progress.advance(steps=1)

    out.note("Trello exports are permission-limited, live reads. Action feeds omit some "
             "event types and cannot recover deleted data. See trello/README.md for scope.")
    if args.quick:
        out.note("Binary downloads disabled by --quick.")
    # Finish discovery before dispatching each unique card once. Keep listings
    # on disk, separate from the store the card workers populate concurrently.
    with closing(GroupedRows()) as listings:
        def discover(bid):
            discover_cards(api, out, bid, store, listings)
            if progress:
                progress.advance(steps=1)

        def jobs():
            # Alternate batches of independent metadata and unique cards so
            # neither queue waits for all the other boards to finish.
            for bid, listing in zip_longest(sorted(boards), listings.rows("cards")):
                if bid is not None:
                    yield bid, None
                if listing is not None:
                    yield None, listing

        def process(job):
            position, (bid, listing) = job
            if bid is not None:
                export_board(api, out, bid, pool)
                if progress:
                    progress.advance(count="boards")
                return
            member, row = export_card(api, out, listing, boards, not args.quick, store)
            cards.add(member, row, row["id"], position=position)
            if progress:
                progress.advance(steps=1)

        if progress:
            progress.items("boards", len(boards), context="Discovering cards")
        for _ in bounded_map(pool, discover, sorted(boards), args.workers):
            pass
        if progress:
            progress.items("cards", listings.count("cards"),
                           context=lambda p: f"Boards: {p.counts['boards']}/{len(boards)}")
        # Slow cards must not block other jobs or keep finished cards in RAM.
        queue = enumerate(jobs(), 1)
        for _ in independent_reads(process, lambda n: islice(queue, n), pool):
            pass

    if progress:
        progress.advance(force=True)
        progress.phase("writing cards and history")
    for member in ("boards.jsonl", "workspaces.jsonl"):
        out.rows(member, store.encoded(member))
    for bid in sorted(boards):
        write_board(out, "boards/" + segment(bid), cards, store)


def main(argv=None):
    return run_cli("trello", export_trello, argv)


if __name__ == "__main__":
    raise SystemExit(main())
