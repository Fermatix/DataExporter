"""Fetch full, visible Jira issue details for an opt-in export."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from jira_errors import ExportError

if TYPE_CHECKING:
    from jira_exporter import JiraClient


def _read_collection(client: JiraClient, path: str, member: str, *, server: bool = False,
                     expanded: bool = False) -> dict[str, Any]:
    records: list[dict[str, Any]] = []
    seen: set[str] = set()
    expected_total = None

    def invalid(reason: str) -> ExportError:
        return ExportError(f"Не удалось полностью получить {path} ({member}): {reason}.")

    while True:
        start = len(records)
        # Older Server resources return everything and do not accept paging parameters.
        if expanded or (server and start == 0):
            page = client.request(path)
        else:
            page = client.request(f"{path}?startAt={start}&maxResults={client.page_size}")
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
            raise invalid(f"expand=changelog вернул только {end} записей истории")
        if not batch:
            raise invalid("получена пустая промежуточная страница")


def enrich_issue(client: JiraClient, issue: dict[str, Any]) -> None:
    """Replace search previews only after all three collections have been verified."""
    identifier = issue.get("key") or issue.get("id")
    if not isinstance(identifier, str) or not identifier.strip():
        raise ExportError("У задачи Jira отсутствует ключ или id.")
    fields = issue.get("fields")
    if not isinstance(fields, dict):
        raise ExportError(f"У задачи {identifier} отсутствует объект fields.")

    server = client.detect_type() == "server"
    base = f"/rest/api/{2 if server else 3}/issue/{quote(identifier, safe='')}"
    comments = _read_collection(client, f"{base}/comment", "comments", server=server)
    worklog = _read_collection(client, f"{base}/worklog", "worklogs", server=server)
    if server:
        history = _read_collection(client, f"{base}?expand=changelog&fields=key", "histories",
                                   server=True, expanded=True)
    else:
        history = _read_collection(client, f"{base}/changelog", "values")
    fields.update(comment=comments, worklog=worklog)
    issue["changelog"] = history
