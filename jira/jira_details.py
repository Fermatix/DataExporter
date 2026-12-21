"""Fetch full, visible Jira issue details for an opt-in export."""

from __future__ import annotations

from itertools import islice
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from shared.export_index import Index
from shared.export_run import checked_pages
from jira_errors import ExportError, JiraHTTPError

if TYPE_CHECKING:
    from jira_exporter import JiraClient


@checked_pages(ExportError)
def _read_collection(client: JiraClient, path: str, member: str, *, server: bool = False,
                     expanded: bool = False, partial=None) -> dict[str, Any]:
    records: list[dict[str, Any]] = []
    seen: set[str] = set()
    expected_total = None

    def invalid(reason: str) -> ExportError:
        return ExportError(f"Не удалось полностью получить {path} ({member}): {reason}.")

    while True:
        start = len(records)
        # Older Server resources return everything and do not accept paging parameters.
        try:
            if expanded or (server and start == 0):
                page = client.request(path)
            else:
                page = client.request(f"{path}?startAt={start}&maxResults={client.page_size}")
        except JiraHTTPError as exc:
            if not records or partial is None or exc.status not in (403, 404):
                raise
            partial.append({"resource": member, "status": exc.status, "saved": len(records),
                            "server_total": expected_total, "note": "Later page was unavailable."})
            return {"startAt": 0, "total": expected_total, "isLast": False,
                    "histories" if member == "values" else member: records}
        if expanded and isinstance(page, dict):
            page = page.get("changelog")
        if not isinstance(page, dict) or not isinstance(page.get(member), list):
            raise invalid("ответ не содержит ожидаемого списка")
        batch = page[member]
        offset = page.get("startAt", 0 if server and start == 0 else None)
        if type(offset) is not int or offset != start:
            raise invalid(f"ожидался startAt={start}")
        if "maxResults" in page:
            limit = page["maxResults"]
            if type(limit) is not int or limit < len(batch):
                raise invalid("некорректный maxResults")

        end = start + len(batch)
        if "total" in page:
            total = page["total"]
            if type(total) is not int or total < end:
                raise invalid("некорректный total")
            if expected_total is not None and total != expected_total:
                raise invalid("total изменился во время выгрузки")
            expected_total = total
        last = page.get("isLast")
        if "isLast" in page and type(last) is not bool:
            raise invalid("некорректный isLast")
        if expected_total is not None:
            if last is not None and last != (end == expected_total):
                raise invalid("isLast не согласуется с total")
            last = end == expected_total
        elif last is None:
            raise invalid("нет total или isLast для проверки полноты")
        if last and page.get("nextPage"):
            raise invalid("последняя страница содержит nextPage")

        for item in batch:
            item_id = item.get("id") if isinstance(item, dict) else None
            if not isinstance(item_id, str) or not item_id.strip():
                raise invalid("у записи отсутствует корректный id")
            if item_id in seen:
                raise invalid("Jira вернула повторяющийся id")
            seen.add(item_id)
        records.extend(batch)
        if last:
            output_member = "histories" if member == "values" else member
            return {"startAt": 0, "maxResults": end, "total": end, output_member: records}
        if expanded:
            if partial is not None:
                partial.append({"resource": "changelog", "status": "partial", "saved": end,
                                "server_total": expected_total, "note": "Server returned a truncated expanded history."})
                return {**page, member: records}
            raise invalid(f"expand=changelog вернул только {end} записей истории")
        if not batch:
            raise invalid("получена пустая промежуточная страница")


def _bulk(client, ids):
    """Read all pages before trusting any issue. Missing issues use the individual endpoint."""
    payload = {"issueIdsOrKeys": ids, "maxResults": 1000}
    allowed, tokens, histories = set(ids), set(), {}
    # One page of issues may span many pages of changes. Spill the bodies, and
    # materialize only the next issue after validating the entire token chain.
    bodies = Index()
    while True:
        page = client.request("/rest/api/3/changelog/bulkfetch", payload.copy())
        entries = page.get("issueChangeLogs")
        if not isinstance(entries, list):
            return {}
        for entry in entries:
            if not isinstance(entry, dict):
                return {}
            key = str(entry.get("issueId"))
            changes = entry.get("changeHistories")
            if key not in allowed or not isinstance(changes, list):
                return {}
            refs = histories.setdefault(key, [])
            for change in changes:
                ident = change.get("id") if isinstance(change, dict) else None
                if not isinstance(ident, str) or not ident.strip():
                    return {}
                ref = f"{key}:{ident}"
                if ref in bodies:
                    return {}
                bodies[ref] = change
                refs.append(ref)
        token = page.get("nextPageToken")
        if token is None:
            return {key: map(bodies.__getitem__, refs) for key, refs in histories.items()}
        if not entries or not isinstance(token, str) or not token or token in tokens:
            return {}
        tokens.add(token)
        payload["nextPageToken"] = token


def _valid_items(value):
    return isinstance(value, list) and bool(value) and all(isinstance(item, dict) and item for item in value)


def with_histories(client, issues):
    enabled = client.detect_type() == "cloud" and not getattr(client, "bulk_unavailable", False)
    source = iter(issues)
    # Bound the working set to a search page (and Jira's 1,000-ID limit).
    while enabled and (batch := list(islice(source, min(1000, client.page_size)))):
        ids = [str(issue["id"]) for issue in batch if issue.get("id")]
        results = {}
        if len(ids) > 1:
            try:
                results = _bulk(client, ids)
            except JiraHTTPError as exc:
                if exc.status not in (400, 401, 403, 404, 405, 413, 422, 500, 501, 502, 503, 504):
                    raise
                if exc.status in (401, 403, 404, 405, 501):
                    client.bulk_unavailable = True
                    enabled = False
        for issue in batch:
            history = results.pop(str(issue.get("id")), None)
            if history is not None:
                history = list(history)
                preview = issue.get("changelog")
                total = preview.get("total") if isinstance(preview, dict) else None
                if ((type(total) is int and total != len(history))
                        or any(not _valid_items(change.get("items")) for change in history)):
                    # Individual access may be denied. Keep the known events as a
                    # preview on this issue only, without mutating search results.
                    fallback = {"startAt": 0, "total": len(history), "histories": history, "isLast": False}
                    _merge_preview(fallback, preview, "histories")
                    _restore_values(history, preview, "histories", "items")
                    issue = {**issue, "changelog": fallback}
                    history = None
            yield issue, history
    if not enabled:
        for issue in source:
            yield issue, None


def _merge_preview(detail, preview, member, *, partial=True):
    """Keep the fetched page in order; an overlapping detail supersedes preview fields."""
    records = detail[member]
    if not isinstance(preview, dict) or not isinstance(preview.get(member), list):
        return
    by_id = {str(item["id"]): item for item in records}
    for item in preview[member]:
        if not isinstance(item, dict) or not item.get("id"):
            continue
        key = str(item["id"])
        if key in by_id:
            for name, value in item.items():
                by_id[key].setdefault(name, value)
        else:
            by_id[key] = item.copy()
            records.append(by_id[key])
    totals = (detail.get("total"), preview.get("total"), len(records))
    expected = max(t for t in totals if type(t) is int)
    if partial or detail.get("total") != expected:
        detail.update(isLast=False, total=expected, maxResults=len(records))


def _restore_values(records, preview, member, field):
    """Some successful responses contain only IDs. Never revive deleted rows or overwrite edits."""
    def valid(value):
        if field == "items":
            return _valid_items(value)
        if field == "timeSpentSeconds":
            return type(value) is int and value >= 0
        return isinstance(value, (str, dict)) and bool(value)

    missing = {str(row["id"]): row for row in records if not valid(row.get(field))}
    if missing and isinstance(preview, dict) and isinstance(preview.get(member), list):
        for item in preview[member]:
            if isinstance(item, dict) and item.get("id") is not None and valid(item.get(field)):
                row = missing.pop(str(item.get("id")), None)
                if row is not None:
                    row[field] = item[field]
    return len(missing)


def enrich_issue(client: JiraClient, issue: dict[str, Any], skipped=None, histories=None) -> None:
    """Replace previews only for fully read collections; report optional permission gaps."""
    identifier = issue.get("key") or issue.get("id")
    if not isinstance(identifier, str) or not identifier.strip():
        raise ExportError("У задачи Jira отсутствует ключ или id.")
    fields = issue.get("fields")
    if not isinstance(fields, dict):
        raise ExportError(f"У задачи {identifier} отсутствует объект fields.")

    server = client.detect_type() == "server"
    base = f"/rest/api/{2 if server else 3}/issue/{quote(identifier, safe='')}"
    history = ((f"{base}?expand=changelog&fields=key", "histories") if server
               else (f"{base}/changelog", "values"))
    results = {}
    for key, path, member, attr in (("comment", f"{base}/comment", "comments", "body"),
                                    ("worklog", f"{base}/worklog", "worklogs", "timeSpentSeconds"),
                                    ("changelog", *history, "items")):
        if key == "changelog" and histories is not None:
            results[key] = {"startAt": 0, "maxResults": len(histories), "total": len(histories), "histories": histories}
            continue
        try:
            before = len(skipped) if skipped is not None else 0
            results[key] = _read_collection(client, path, member, server=server,
                                            expanded=server and key == "changelog", partial=skipped)
            partial = skipped is not None and len(skipped) > before
            collection = "histories" if key == "changelog" else member
            preview = issue.get(key) if key == "changelog" else fields.get(key)
            if partial or key == "changelog":
                _merge_preview(results[key], preview, collection, partial=partial)
            if partial:
                skipped[-1]["saved"] = len(results[key][collection])
            elif key == "changelog" and results[key].get("isLast") is False and skipped is not None:
                skipped.append({"resource": key, "status": "partial", "saved": len(results[key][collection]),
                                "note": "Individual history omitted known events; retained available previews."})
            missing = _restore_values(results[key][collection], preview, collection, attr)
            if missing and not partial and skipped is not None:
                skipped.append({"resource": key, "status": "partial",
                                "note": f"Missing {attr} in {missing} {collection} after preview lookup."})
        except JiraHTTPError as exc:
            if skipped is None or exc.status not in (403, 404):
                raise
            skipped.append({"resource": key, "status": exc.status, "note": "Retained any available preview."})
    if "changelog" in results:
        issue["changelog"] = results.pop("changelog")
    fields.update(results)
