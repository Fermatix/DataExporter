"""Read-only Trello REST v1 exporter. See README.md for archive layout and limits."""

from __future__ import annotations

from collections import deque
import socket
import ssl
import sys
import tempfile
from http.client import HTTPException
from itertools import chain, repeat
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from export_support import independent_reads
from export_index import IdSet
from export_run import checked_pages, validate_download
from service_export import read_object, ApiError, run_cli, segment


ME = "1/members/me"
ALL = {"fields": "all"}
INVENTORY = {"filter": "all", **ALL}
ACTIONS = {**INVENTORY, "memberCreator_fields": "all", "member_fields": "all"}


def part(value):
    """Quote one API path component; never follow a path supplied in a record."""
    if not isinstance(value, str) or value in ("", ".", "..") or "/" in value or "\\" in value:
        raise ValueError("Invalid Trello path component")
    return quote(value, safe="")


def objects(api, path, params=None):
    data = api.get(path, params)
    if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
        raise ValueError(f"Expected a list of Trello records at {path}")
    yield from data


def single(api, path, params=None, *, member=None):
    data = read_object(api, member, path, params)
    if not isinstance(data, dict):
        raise ValueError(f"Expected a Trello object at {path}")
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
        page = list(objects(api, path, query))
        if not page:
            return
        cursor = page[-1]["id"]
        if cursor in seen:
            raise ValueError(f"Trello pagination did not advance at {path}")
        for item in page:
            ident = item["id"]
            if ident not in seen:
                seen.add(ident)
                yield item
        before = cursor


def optional_status(status):
    # The transport already attempted its retries. Keep writer-managed permission
    # gaps; isolate other HTTP failures on explicitly supplementary resources.
    return isinstance(status, int) and 300 <= status < 600 and status not in (403, 404)


def save(out, scope, name, rows, visit=None, *, extra=False):
    path = f"{scope}/{name}.jsonl"

    def stream():
        for row in rows:
            if visit:
                visit(row)
            yield row

    data = stream()
    if not extra:
        return out.rows(path, data, scope=scope)

    # Peek before registering an optional resource. Unsupported first requests
    # produce a named gap, not an apparently successful empty file.
    try:
        head = next(data, None)
    except ApiError as exc:
        if optional_status(exc.status):
            out.gap(path, kind="jsonl", scope=scope, reason=str(exc), status=exc.status)
            out.note(f"{path}: unavailable (HTTP {exc.status}).")
            return 0
        # The writer records permission gaps and decides which errors are fatal.
        def failed(error=exc):
            raise error
            yield from ()

        return out.rows(path, failed(), scope=scope)

    def remaining():
        try:
            yield from data
        except ApiError as exc:
            if not optional_status(exc.status):
                raise
            out.gap(path, kind="jsonl", scope=scope, reason=str(exc), status=exc.status)
            out.note(f"{path}: partial (HTTP {exc.status}); earlier records retained.")

    return out.rows(path, chain([head], remaining()) if head is not None else (), scope=scope)


def resources(api, out, scope, base, endpoints):
    for name, params in endpoints:
        save(out, scope, name, objects(api, f"{base}/{name}", params), extra=True)


def optional_file(out, scope, path, writer, expected=None):
    # Validate/fetch before registering a ZIP member: a skipped file is never a
    # zero-byte success. Renaming inside the shared staging directory is cheap.
    with tempfile.TemporaryDirectory(dir=out.tmp) as tmp:
        staged = Path(tmp) / "asset"
        try:
            def validate(target, size):
                if type(expected) is int and expected >= 0 and size != expected:
                    raise ValueError("Trello attachment size mismatch")
            with validate_download(validate):
                size = writer(staged)
        except ApiError as exc:
            if not (optional_status(exc.status) or exc.status in (403, 404)):
                raise
            out.gap(path, kind="file", scope=scope, reason=str(exc), status=exc.status)
            out.note(f"{path}: binary unavailable (HTTP {exc.status}); metadata retained.")
            return
        except (socket.gaierror, ssl.SSLError, ConnectionError, TimeoutError, HTTPException):
            out.gap(path, kind="file", scope=scope, reason="binary transfer failed")
            out.note(f"{path}: binary transfer failed; metadata retained.")
            return
        except ValueError:
            out.gap(path, kind="file", scope=scope, reason="transport rejected the binary URL or response")
            out.note(f"{path}: transport rejected the binary URL or response; metadata retained.")
            return

        if type(expected) is int and expected >= 0 and size != expected:
            out.gap(path, kind="file", scope=scope, reason=f"size mismatch: {size} vs {expected}")
            out.note(f"{path}: received {size} bytes, expected {expected}; binary omitted.")
            return

        def publish(target):
            staged.replace(target)
            return size

        out.file(path, publish, scope=scope)


def attachment_files(api, out, scope, card_id, attachments):
    for att in attachments:
        aid = att["id"]
        if att.get("isUpload") is not True:
            link = att.get("url")
            target = f"{scope}/attachments/{segment(aid)}/external"
            if not isinstance(link, str) or not link.lower().startswith("https://"):
                out.gap(target, kind="file", scope=scope, reason="External attachment needs a public HTTPS URL")
                continue
            def external(dest):
                size = api.external_download(link, dest)
                with dest.open("rb") as stream:
                    head = stream.read(1024).lstrip().lower()
                if not size or head.startswith((b"<!doctype html", b"<html")):
                    raise ValueError("External link returned a web page")
                return size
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
            out.gap(f"{scope}/attachments/{segment(aid)}", kind="file", scope=scope,
                    reason="Missing or unsafe download filename")
            out.note(f"{scope}: missing or unsafe download filename for attachment {segment(aid)}")
            continue
        route = f"1/cards/{part(card_id)}/attachments/{part(aid)}/download/{quoted}"
        target = f"{scope}/attachments/{segment(aid)}/{segment(filename)}"
        optional_file(out, scope, target, lambda dest: api.download(route, dest), att.get("bytes"))


def export_board(api, out, board_id, remember_action):
    scope = f"boards/{segment(board_id)}"
    base = f"1/boards/{part(board_id)}"
    save(out, scope, "board", single(api, base, {
        **ALL, "myPrefs": "true", "tags": "true", "pluginData": "true", "lists": "none",
    }, member=scope + "/board.jsonl"), extra=True)
    resources(api, out, scope, base, [
        ("lists", INVENTORY), ("members", ALL),
        ("memberships", {"filter": "all", "member": "true", "member_fields": "all",
                         "orgMemberType": "true"}),
        ("customFields", None), ("checklists", {**ALL, "checkItems": "all", "checkItem_fields": "all"}),
        ("boardPlugins", None), ("plugins", None),
    ])
    labels = save(out, scope, "labels", objects(api, base + "/labels", {**ALL, "limit": 1000}), extra=True)
    if labels == 1000:
        out.note(f"{scope}: labels reached Trello's 1000-label limit; there is no documented cursor.")
    save(out, scope, "actions", pages(api, base + "/actions", {**ACTIONS, "reactions": "true"}), remember_action, extra=True)

    card_ids = []
    save(out, scope, "cards", pages(api, base + "/cards/all", {
        **ALL, "sort": "-id",
    }, limit=100), lambda row: card_ids.append(row["id"]))
    out.groups[scope] = {"board_id": board_id}
    return card_ids


def export_card(api, out, board_id, cid, files, remember_action):
    scope = f"boards/{segment(board_id)}"
    card_scope = f"{scope}/cards/{segment(cid)}"
    card_base = f"1/cards/{part(cid)}"
    detail = {**ALL, "attachments": "true", "attachment_fields": "all",
              "members": "true", "member_fields": "all", "membersVoted": "true",
              "memberVoted_fields": "all", "pluginData": "true", "stickers": "true",
              "sticker_fields": "all", "checkItemStates": "true", "customFieldItems": "true"}
    records = []
    save(out, card_scope, "card", single(api, card_base, detail, member=card_scope + "/card.jsonl"), records.append, extra=True)
    if not records:
        resources(api, out, card_scope, card_base, [
            ("checkItemStates", ALL), ("customFieldItems", None), ("membersVoted", ALL),
            ("pluginData", None), ("stickers", ALL),
        ])
    if records and "pluginData" not in records[0]:
        resources(api, out, card_scope, card_base, [("pluginData", None)])
    if records and isinstance(records[0].get("attachments"), list):
        attachments = records[0]["attachments"]
    else:
        attachments = []
        save(out, card_scope, "attachments", objects(api, card_base + "/attachments", ALL),
             attachments.append, extra=True)
    if files:
        attachment_files(api, out, card_scope, cid, attachments)
    save(out, card_scope, "actions", pages(api, card_base + "/actions", ACTIONS), remember_action, extra=True)


def export_trello(api, out, args):
    files = not args.quick
    who = next(single(api, ME, ALL))  # A failed identity check is fatal, not an empty export.
    out.record("member/profile.jsonl", who, scope="member")
    boards = set()
    workspaces = set()

    def remember_board(row):
        boards.add(row["id"])
        if row.get("idOrganization"):
            workspaces.add(row["idOrganization"])

    save(out, "member", "boards", objects(api, ME + "/boards", INVENTORY), remember_board)
    save(out, "member", "organizations", objects(api, ME + "/organizations", INVENTORY),
         lambda row: workspaces.add(row["id"]))
    resources(api, out, "member", ME, [
        ("boardStars", None), ("savedSearches", None), ("boardsInvited", ALL),
        ("organizationsInvited", ALL), ("notificationChannelSettings", None),
        ("boardBackgrounds", {"filter": "all"}),
    ])
    for name in ("customEmoji", "customStickers", "customBoardBackgrounds"):
        assets = []
        save(out, "member", name, objects(api, f"{ME}/{name}"), assets.append, extra=True)
        for row in assets:
            url = row.get("url") or row.get("fullSizeUrl")
            if files and isinstance(url, str) and url.startswith("https://"):
                target = f"member/assets/{name}/{segment(row['id'])}"
                optional_file(out, "member", target, lambda dest: api.external_download(url, dest))

    referenced = set()

    def remember_notification(row):
        for source in (row, row.get("data")):
            if isinstance(source, dict):
                action_id = source.get("idAction")
                if isinstance(action_id, str) and action_id:
                    referenced.add(action_id)

    def already_saved(row):
        referenced.discard(row["id"])

    save(out, "member", "notifications", pages(api, ME + "/notifications", {
        **INVENTORY, "read_filter": "all", "entities": "true", "display": "true",
        "memberCreator_fields": "all",
    }), remember_notification, extra=True)
    save(out, "member", "actions", pages(api, ME + "/actions", ACTIONS), already_saved, extra=True)

    for oid in sorted(workspaces):
        base = f"1/organizations/{part(oid)}"
        scope = f"workspaces/{segment(oid)}"
        save(out, scope, "organization", single(api, base, ALL), extra=True)
        save(out, scope, "boards", objects(api, base + "/boards", INVENTORY),
             lambda row: boards.add(row["id"]))
        resources(api, out, scope, base, [
            ("members", ALL), ("memberships", {"filter": "all", "member": "true"}),
            ("tags", None), ("pluginData", None), ("exports", None),
        ])
        save(out, scope, "actions", pages(api, base + "/actions", ACTIONS), already_saved, extra=True)
        out.groups[scope] = {"workspace_id": oid}

    out.note("Trello exports are permission-limited, live reads. Action feeds omit some "
             "event types and cannot recover deleted data. See trello/README.md for scope.")
    if not files:
        out.note("Binary downloads disabled by --quick.")
    candidates = frozenset(referenced)
    # Feed discovered cards back to the same pool. Only the coordinator advances
    # these iterators; a large board never needs a second pool or a Future per card.
    board_job = object()
    queues = deque([zip(sorted(boards), repeat(board_job))])
    if out.progress:
        out.progress.phase("known boards/cards", len(boards))

    def take(limit):
        while limit and queues:
            job = next(queues[0], None)
            if job is None:
                queues.popleft()
            else:
                yield job
                limit -= 1

    def read(job):
        bid, cid = job
        found = set()

        def remember_action(row):
            if row["id"] in candidates:
                found.add(row["id"])

        if cid is board_job:
            cards = export_board(api, out, bid, remember_action)
            if out.progress:
                out.progress.advance(discovered=len(cards))
            return found, zip(repeat(bid), cards)
        export_card(api, out, bid, cid, files, remember_action)
        return found, None

    for found, cards in independent_reads(read, take, args.workers):
        if out.progress:
            out.progress.advance(steps=1)
        referenced.difference_update(found)
        if cards is not None:
            queues.appendleft(cards)

    # Some types are excluded from nested feeds but are retrievable by known ID.
    for aid in sorted(referenced):
        save(out, "member/referenced-actions", segment(aid),
             single(api, "1/actions/" + part(aid), ALL), extra=True)


def main(argv=None):
    return run_cli("trello", export_trello, argv)


if __name__ == "__main__":
    raise SystemExit(main())
