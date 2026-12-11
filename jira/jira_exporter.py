#!/usr/bin/env python3
"""Read-only Jira Cloud / Server / Data Center issue exporter. Python 3.10+."""

from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager
import csv
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import getpass
from http.client import HTTPException
from itertools import groupby
import json
import math
import os
from pathlib import Path
import re
import ssl
import sys
import tempfile
import time
from typing import Any, Iterator
from zipfile import ZIP_DEFLATED, ZipFile
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


from jira_attachments import save_attachments
from jira_details import enrich_issue
from jira_errors import ExportError


CSV_FIELDS = (
    "summary", "status", "issuetype", "priority", "project", "assignee", "reporter",
    "created", "updated", "resolutiondate", "description", "labels", "components",
    "fixVersions", "parent", "timeoriginalestimate", "timeestimate", "timespent",
)
CSV_COLUMNS = (
    "key", "url", "summary", "status", "issue_type", "priority", "project",
    "assignee", "assignee_id", "reporter", "created", "updated", "resolved",
    "description", "labels", "components", "fix_versions", "parent",
    "original_estimate_hours", "remaining_estimate_hours", "time_spent_hours",
)


class NoRedirects(HTTPRedirectHandler):
    """Never forward an Authorization header to a redirect destination."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def normalize_url(value: str) -> str:
    value = value.strip().rstrip("/")
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ExportError("Адрес Jira содержит недопустимые управляющие символы.")
    try:
        parsed = urlsplit(value)
        parsed.port  # Validate malformed ports before passing the URL to urllib.
    except ValueError:
        raise ExportError("Некорректный адрес Jira: проверьте имя сервера и порт.") from None
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ExportError("Укажите полный адрес Jira, например https://company.atlassian.net.")
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ExportError("Адрес Jira не должен содержать логин, пароль, параметры или #fragment.")
    # A context path such as https://company.example/jira is supported.
    return value


class JiraClient:
    def __init__(
        self, url: str, token: str, email: str = "", jira_type: str = "auto",
        auth: str = "auto", cloud_id: str | None = None, timeout: float = 60,
        retries: int = 4, page_size: int = 100,
    ) -> None:
        self.url = normalize_url(url)
        self.jira_type = jira_type
        self.cloud_id = cloud_id
        self.timeout = timeout
        self.retries = retries
        self.page_size = page_size
        self.opener = build_opener(NoRedirects())
        if not token:
            raise ExportError("Не задан токен Jira. Используйте JIRA_TOKEN или введите его при запуске.")
        if auth == "auto":
            auth = "basic" if email else "bearer"
        if auth == "basic":
            if not email:
                raise ExportError("Для Basic-аутентификации укажите --email или JIRA_EMAIL.")
            encoded = base64.b64encode(f"{email}:{token}".encode()).decode("ascii")
            self.authorization = f"Basic {encoded}"
        else:
            self.authorization = f"Bearer {token}"
        if urlsplit(self.url).scheme != "https":
            raise ExportError("Для передачи токена нужен HTTPS. Укажите HTTPS-адрес Jira.")

    @property
    def api_url(self) -> str:
        if self.cloud_id:
            return f"https://api.atlassian.com/ex/jira/{quote(self.cloud_id, safe='')}"
        return self.url

    def _retry_delay(self, headers: Any, attempt: int) -> float:
        retry_after = headers.get("Retry-After") if headers else None
        if retry_after:
            try:
                seconds = float(retry_after)
                if math.isfinite(seconds):
                    return max(0, seconds)
            except ValueError:
                try:
                    return max(0, (parsedate_to_datetime(retry_after) - datetime.now(timezone.utc)).total_seconds())
                except (TypeError, ValueError, OverflowError):
                    pass
        return min(2 ** attempt, 30)

    def request(self, path: str, payload: dict[str, Any] | None = None, *, expect_list: bool = False) -> Any:
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        for attempt in range(self.retries + 1):
            req = Request(
                self.api_url + path, data=data,
                headers={"Authorization": self.authorization, "Accept": "application/json",
                         "Content-Type": "application/json", "User-Agent": "JiraExporter/1.0"},
                method="POST" if payload is not None else "GET",
            )
            try:
                with self.opener.open(req, timeout=self.timeout) as response:
                    body = response.read()
                result = json.loads(body)
                if not isinstance(result, list if expect_list else dict):
                    raise ExportError("Jira вернула неожиданный формат JSON.")
                return result
            except HTTPError as exc:
                if exc.code in {429, 502, 503, 504} and attempt < self.retries:
                    delay = self._retry_delay(exc.headers, attempt)
                    exc.close()
                    print(f"Jira временно недоступна или ограничила запросы. Повтор через {delay:g} с.", file=sys.stderr)
                    time.sleep(delay)
                    continue
                message = self._http_error(exc)
                exc.close()
                raise ExportError(message) from None
            except (URLError, OSError, HTTPException) as exc:
                reason = getattr(exc, "reason", exc)
                if isinstance(reason, ssl.SSLCertVerificationError):
                    raise ExportError("Не удалось проверить TLS-сертификат Jira. Установите доверенный сертификат корпоративного центра сертификации.") from None
                if attempt < self.retries:
                    time.sleep(min(2 ** attempt, 30))
                    continue
                raise ExportError("Не удалось подключиться к Jira. Проверьте адрес, VPN, сеть и доступность сервера.") from None
            except (json.JSONDecodeError, UnicodeDecodeError):
                raise ExportError("Вместо JSON получен другой ответ. Проверьте адрес Jira: возможна страница SSO или прокси.") from None
        raise ExportError("Не удалось получить ответ Jira.")

    @staticmethod
    def _http_error(exc: HTTPError) -> str:
        explanations = {
            400: "Проверьте JQL, ключ проекта и имена дополнительных полей.",
            401: "Проверьте токен и способ входа. Для Cloud обычно нужны email и API token; для Data Center — Personal Access Token.",
            403: "Недостаточно прав либо доступ блокируется SSO/прокси. Проверьте права пользователя и разрешения токена.",
            404: "Проверьте адрес Jira, путь /jira и тип сервера. Для Cloud с токеном со scopes укажите --cloud-id.",
            410: "Метод API больше недоступен. Проверьте тип Jira и версию экспортёра.",
            429: "Лимит запросов Jira: все повторные попытки исчерпаны. Повторите выгрузку позже.",
        }
        if 300 <= exc.code < 400:
            return f"Jira вернула перенаправление HTTP {exc.code}. Укажите конечный HTTPS-адрес REST API; переход на страницу входа SSO не поддерживается."
        # Do not echo arbitrary server bodies: they may contain credentials or HTML.
        return f"Jira: HTTP {exc.code}. {explanations.get(exc.code, 'Сервер отклонил запрос; проверьте его доступность.')}"

    def detect_type(self) -> str:
        if self.cloud_id:
            if self.jira_type == "server":
                raise ExportError("--cloud-id применим только к Jira Cloud.")
            self.jira_type = "cloud"
        if self.jira_type != "auto":
            return self.jira_type
        host = urlsplit(self.url).hostname or ""
        if host.endswith(".atlassian.net"):
            self.jira_type = "cloud"
        else:
            info = self.request("/rest/api/2/serverInfo")
            deployment = str(info.get("deploymentType", "")).lower().replace(" ", "")
            if deployment == "cloud":
                self.jira_type = "cloud"
            elif deployment in {"server", "datacenter"}:
                self.jira_type = "server"
            else:
                raise ExportError("Не удалось определить тип Jira. Укажите --jira-type cloud или --jira-type server (Server / Data Center).")
        return self.jira_type

    def project_keys(self) -> Iterator[str]:
        cloud = self.detect_type() == "cloud"
        start = 0
        seen: set[str] = set()
        while True:
            if cloud:
                page = self.request(f"/rest/api/3/project/search?orderBy=key&startAt={start}&maxResults={self.page_size}")
                batch = page.get("values")
                if page.get("startAt") != start or type(page.get("isLast")) is not bool:
                    raise ExportError("Jira вернула некорректную страницу списка проектов.")
                last = page["isLast"]
            else:
                batch = self.request("/rest/api/2/project", expect_list=True)
                last = True
            if not isinstance(batch, list) or (not batch and not last):
                raise ExportError("Не удалось прочитать полный список проектов Jira.")
            for project in batch:
                key = project.get("key") if isinstance(project, dict) else None
                if not isinstance(key, str) or not key.strip():
                    raise ExportError("В списке проектов Jira отсутствует ключ проекта.")
                if key not in seen:
                    seen.add(key)
                    yield key
            if last:
                return
            start += len(batch)

    def project_groups(self, fields: list[str]) -> Iterator[tuple[str, Iterator[dict[str, Any]]]]:
        projects = 0
        for key in self.project_keys():
            projects += 1
            yield key, self.project_issues(key, fields)
        print(f"Обработано проектов: {projects}.", file=sys.stderr)

    def project_issues(self, key: str, fields: list[str]) -> Iterator[dict[str, Any]]:
        print(f"Проект {key}: загружаю задачи…", file=sys.stderr)
        count = 0
        try:
            for issue in self.issues(project_jql(key), fields):
                count += 1
                yield issue
        except ExportError as exc:
            raise ExportError(f"Проект {key}: {exc}") from None
        print(f"Проект {key}: задач {count}.", file=sys.stderr)

    def issues(self, jql: str, fields: list[str]) -> Iterator[dict[str, Any]]:
        jira_type = self.detect_type()
        start = 0
        token = None
        seen_tokens: set[str] = set()
        while True:
            payload: dict[str, Any] = {"jql": jql, "fields": fields, "maxResults": self.page_size}
            if jira_type == "cloud":
                path = "/rest/api/3/search/jql"
                if token:
                    payload["nextPageToken"] = token
            else:
                path = "/rest/api/2/search"
                payload["startAt"] = start
            page = self.request(path, payload)
            batch = page.get("issues")
            if not isinstance(batch, list) or any(not isinstance(issue, dict) for issue in batch):
                raise ExportError("Ответ Jira не содержит корректного списка issues.")
            yield from batch
            if jira_type == "cloud":
                if page.get("isLast") is True:
                    break
                token = page.get("nextPageToken")
                if not token:
                    if page.get("isLast") is False:
                        raise ExportError("Jira сообщила о следующей странице, но не вернула nextPageToken.")
                    break
                if not isinstance(token, str) or token in seen_tokens:
                    raise ExportError("Jira повторила или вернула некорректный токен страницы; выгрузка прервана.")
                seen_tokens.add(token)
            else:
                total = page.get("total")
                if total is not None and (not isinstance(total, int) or isinstance(total, bool) or total < 0):
                    raise ExportError("Ответ поиска Jira не содержит корректного total.")
                returned_start = page.get("startAt", start)
                if not isinstance(returned_start, int) or isinstance(returned_start, bool) or returned_start != start:
                    raise ExportError("Jira вернула неожиданный startAt; выгрузка прервана, чтобы не пропустить задачи.")
                start = returned_start + len(batch)
                if total is not None and start >= total:
                    break
                if not batch:
                    if total is None:
                        break
                    raise ExportError("Jira вернула пустую страницу до завершения выгрузки. Повторите запрос.")


def project_jql(key: str) -> str:
    key = key.strip()
    if not key:
        raise ExportError("Ключ проекта не должен быть пустым.")
    return f"project = {json.dumps(key, ensure_ascii=False)} ORDER BY key ASC"


def rich_text(value: Any) -> str:
    """Flatten Jira Cloud's Atlassian Document Format, or preserve Server text."""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return "".join(rich_text(child) for child in value)
    if isinstance(value, dict):
        kind = value.get("type")
        if kind == "text":
            return str(value.get("text", ""))
        if kind == "hardBreak":
            return "\n"
        if kind in {"mention", "emoji", "inlineCard"}:
            attrs = value.get("attrs") or {}
            return str(attrs.get("text") or attrs.get("shortName") or attrs.get("url") or "")
        text = rich_text(value.get("content", []))
        return text + ("\n" if kind in {"paragraph", "heading", "listItem", "blockquote", "codeBlock", "tableRow"} else "")
    return str(value)


def field_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, dict):
        for name in ("displayName", "name", "value", "key"):
            if value.get(name) is not None:
                return str(value[name])
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, list):
        return "; ".join(field_text(item) for item in value)
    return str(value)


def safe_cell(value: Any) -> Any:
    """Prevent spreadsheet programs from interpreting issue text as formulas."""
    if isinstance(value, str) and value.lstrip(" \t\r\n").startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def issue_row(issue: dict[str, Any], url: str, extra_fields: list[str]) -> dict[str, Any]:
    fields = issue.get("fields") or {}
    assignee = fields.get("assignee") or {}
    key = str(issue.get("key", ""))
    row: dict[str, Any] = {"key": key, "url": f"{url}/browse/{quote(key, safe='')}",
                           "assignee_id": assignee.get("accountId") or assignee.get("key") or assignee.get("name") or ""}
    mapping = {
        "summary": "summary", "status": "status", "issue_type": "issuetype",
        "priority": "priority", "project": "project", "assignee": "assignee",
        "reporter": "reporter", "created": "created", "updated": "updated",
        "resolved": "resolutiondate", "labels": "labels", "components": "components",
        "fix_versions": "fixVersions", "parent": "parent",
    }
    for column, field in mapping.items():
        row[column] = field_text(fields.get(field))
    row["description"] = rich_text(fields.get("description")).strip()
    for column, field in (("original_estimate_hours", "timeoriginalestimate"),
                          ("remaining_estimate_hours", "timeestimate"),
                          ("time_spent_hours", "timespent")):
        seconds = fields.get(field)
        row[column] = round(seconds / 3600, 4) if isinstance(seconds, (int, float)) else ""
    for field in extra_fields:
        value = fields.get(field)
        # Preserve nested custom fields (for example cascading selects or sprints).
        row[field] = json.dumps(value, ensure_ascii=False) if isinstance(value, (dict, list)) else field_text(value)
    return {name: safe_cell(value) for name, value in row.items()}


def json_line(issue: dict[str, Any]) -> str:
    return json.dumps(issue, ensure_ascii=False, separators=(",", ":")) + "\n"


@contextmanager
def open_pair(stem: Path, columns: list[str], delimiter: str, append: bool = False):
    mode = "a" if append else "w"
    with stem.with_suffix(".csv").open(mode, encoding="utf-8-sig", newline="") as table, \
            stem.with_suffix(".jsonl").open(mode, encoding="utf-8", newline="") as raw:
        writer = csv.DictWriter(table, fieldnames=columns, delimiter=delimiter)
        if not append:
            writer.writeheader()
        yield writer, raw


def issue_project(issue: dict[str, Any]) -> str:
    project = (issue.get("fields") or {}).get("project") or {}
    key = project.get("key")
    if not isinstance(key, str) or not key.strip():
        raise ExportError(f"У задачи {issue.get('key', '?')} нет ключа проекта для группировки.")
    return key


def archive_issue_details(client: JiraClient, issue: dict[str, Any], staging: Path, archive: ZipFile) -> None:
    try:
        enrich_issue(client, issue)
        save_attachments(client, issue, staging)
        for attachment in issue["fields"].get("attachment") or []:
            name = attachment["archivePath"]
            if name in archive.NameToInfo:
                raise ExportError("Вложение с таким путём уже есть в архиве.")
            member = staging / name
            archive.write(member, name)
            member.unlink()
    except ExportError as exc:
        raise ExportError(f"Задача {issue.get('key', '?')}: {exc}") from None


def write_archive(client, jql, project, dest, staging, fields, extra_fields, delimiter, full):
    projects = staging / "projects"
    projects.mkdir(parents=True)
    if jql is None:
        groups = client.project_groups(fields)
    elif project is not None:
        groups = [(project.strip(), client.issues(jql, fields))]
    else:
        groups = groupby(client.issues(jql, fields), key=issue_project)

    columns = [*CSV_COLUMNS, *extra_fields]
    stems: dict[str, str] = {}
    used: set[str] = set()
    count = 0
    with ZipFile(dest, "w", compression=ZIP_DEFLATED) as archive:
        with open_pair(staging / "issues", columns, delimiter) as (all_csv, all_raw):
            for key, issues in groups:
                append = key in stems
                if not append:
                    # Keep names portable, unique even on case-insensitive filesystems.
                    portable = (re.fullmatch(r"[a-zA-Z0-9_-]{1,120}", key)
                                and not re.fullmatch(r"CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9]", key, re.I))
                    stem = key if portable and key.lower() not in used else f"~project-{len(stems)+1}"
                    stems[key] = stem
                    used.add(stem.lower())
                with open_pair(projects / stems[key], columns, delimiter, append) as (project_csv, project_raw):
                    for issue in issues:
                        if full:
                            archive_issue_details(client, issue, staging, archive)
                        row = issue_row(issue, client.url, extra_fields)
                        line = json_line(issue)
                        all_csv.writerow(row)
                        project_csv.writerow(row)
                        all_raw.write(line)
                        project_raw.write(line)
                        count += 1
                        if full and count % 100 == 0:
                            print(f"Выгружено задач с подробностями: {count}", file=sys.stderr)
        for stem in [staging / "issues", *(projects / name for name in stems.values())]:
            for ext in (".csv", ".jsonl"):
                member = stem.with_suffix(ext)
                archive.write(member, member.relative_to(staging))
                member.unlink()
    return count


def write_single(client, jql, dest, file_format, fields, extra_fields, delimiter):
    groups = client.project_groups(fields) if jql is None else [(None, client.issues(jql, fields))]
    count = 0
    with dest.open("w", encoding="utf-8-sig" if file_format == "csv" else "utf-8", newline="") as handle:
        if file_format == "csv":
            writer = csv.DictWriter(handle, fieldnames=[*CSV_COLUMNS, *extra_fields], delimiter=delimiter)
            writer.writeheader()
        elif file_format == "json":
            handle.write("[\n")
        for _, issues in groups:
            for issue in issues:
                if file_format == "csv":
                    writer.writerow(issue_row(issue, client.url, extra_fields))
                elif file_format == "jsonl":
                    handle.write(json_line(issue))
                else:
                    if count:
                        handle.write(",\n")
                    json.dump(issue, handle, ensure_ascii=False)
                count += 1
                if count % 100 == 0:
                    print(f"Выгружено задач: {count}", file=sys.stderr)
        if file_format == "json":
            handle.write("\n]\n")
    return count


def export_issues(
    client: JiraClient, jql: str | None, output: Path, file_format: str = "csv",
    extra_fields: list[str] | None = None, delimiter: str = ";", overwrite: bool = False,
    *, project: str | None = None, full: bool = False,
) -> int:
    if full and file_format != "zip":
        raise ExportError("--full сохраняет файлы вложений и требует формат ZIP.")
    extra_fields = list(dict.fromkeys(extra_fields or []))
    if any(field in CSV_COLUMNS for field in extra_fields):
        raise ExportError("Дополнительное поле совпадает с именем стандартной колонки CSV.")
    if output.exists() and not overwrite:
        raise ExportError(f"Файл уже существует: {output}. Выберите другое имя или добавьте --overwrite.")
    output.parent.mkdir(parents=True, exist_ok=True)
    fields = list(dict.fromkeys([*CSV_FIELDS, *extra_fields])) if file_format == "csv" else ["*all"]
    with tempfile.TemporaryDirectory(dir=output.parent, prefix=f".{output.name}.") as tmp:
        dest = Path(tmp) / "result"
        dest.touch(mode=0o600)
        if file_format == "zip":
            count = write_archive(client, jql, project, dest, Path(tmp) / "members", fields, extra_fields, delimiter, full)
        else:
            count = write_single(client, jql, dest, file_format, fields, extra_fields, delimiter)
        if overwrite:
            os.replace(dest, output)
        else:
            try:
                os.link(dest, output)
            except FileExistsError:
                raise ExportError(f"Файл уже существует: {output}. Выберите другое имя или добавьте --overwrite.") from None
        return count


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Экспорт задач Jira Cloud / Server / Data Center в ZIP с CSV и JSONL либо в отдельный CSV, JSONL или JSON.")
    result.add_argument("--url", default=os.environ.get("JIRA_URL"), help="Базовый адрес Jira; также JIRA_URL")
    result.add_argument("--email", default=os.environ.get("JIRA_EMAIL", ""), help="Email Cloud / логин Server для Basic; также JIRA_EMAIL")
    result.add_argument("--jira-type", choices=("auto", "cloud", "server"), default="auto", help="server = Server / Data Center (по умолчанию auto)")
    result.add_argument("--auth", choices=("auto", "basic", "bearer"), default="auto", help="auto: Basic при заданном email, иначе Bearer")
    result.add_argument("--cloud-id", default=os.environ.get("JIRA_CLOUD_ID"), help="Cloud ID для API tokens со scopes; также JIRA_CLOUD_ID")
    query = result.add_mutually_exclusive_group()
    query.add_argument("--all-projects", action="store_true", help="Все проекты, доступные через API (по умолчанию)")
    query.add_argument("--project", help="Ключ проекта, например TEAM")
    query.add_argument("--jql", help="Любой JQL-фильтр задач")
    result.add_argument("--output", type=Path, help="Путь результата; по умолчанию exports/issues.zip")
    result.add_argument("--full", action="store_true", help="Включить в ZIP вложения, историю, все видимые комментарии и трудозатраты")
    result.add_argument("--format", choices=("csv", "json", "jsonl", "zip"), help="По умолчанию определяется по расширению --output")
    result.add_argument("--extra-fields", default="", help="Дополнительные поля CSV через запятую, например customfield_10016,customfield_10020")
    result.add_argument("--delimiter", choices=(";", ",", "\t"), default=";", help="Разделитель CSV (по умолчанию ;)")
    result.add_argument("--page-size", type=int, default=100, help="Запрашиваемый размер страницы: 1–1000 (сервер может уменьшить)")
    result.add_argument("--timeout", type=float, default=60, help="Таймаут одного запроса в секундах")
    result.add_argument("--retries", type=int, default=4, help="Число повторов при сетевых ошибках и HTTP 429/502/503/504")
    result.add_argument("--overwrite", action="store_true", help="Разрешить замену существующего файла после успешной выгрузки")
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        if not 1 <= args.page_size <= 1000 or not math.isfinite(args.timeout) or args.timeout <= 0 or args.retries < 0:
            raise ExportError("Нужны --page-size от 1 до 1000, положительный --timeout и неотрицательный --retries.")
        suffix = args.output.suffix.lower()[1:] if args.output else "zip"
        file_format = args.format or (suffix if suffix in {"zip", "json", "jsonl"} else "csv")
        output = args.output or Path("exports/full.zip" if args.full else f"exports/issues.{file_format}")
        if args.full and file_format != "zip":
            raise ExportError("--full сохраняет файлы вложений и требует формат ZIP.")
        interactive = sys.stdin.isatty()
        if not args.url and interactive:
            args.url = input("Адрес Jira (https://…): ").strip()
        if not args.url:
            raise ExportError("Укажите --url или переменную окружения JIRA_URL.")
        args.url = normalize_url(args.url)
        if not args.email and args.auth != "bearer" and interactive:
            args.email = input("Email / логин (Enter, если используете Personal Access Token): ").strip()
        token = os.environ.get("JIRA_TOKEN", "")
        if not token and interactive:
            token = getpass.getpass("Токен Jira (ввод скрыт): ").strip()
        jql = None
        if args.project is not None:
            jql = project_jql(args.project)
        elif args.jql is not None:
            jql = args.jql.strip()
            if not jql:
                raise ExportError("JQL не должен быть пустым.")
        client = JiraClient(args.url, token, args.email, args.jira_type, args.auth,
                            args.cloud_id, args.timeout, args.retries, args.page_size)
        count = export_issues(client, jql, output, file_format,
                              [field.strip() for field in args.extra_fields.split(",") if field.strip()],
                              args.delimiter, args.overwrite, project=args.project, full=args.full)
        print(f"Готово. Выгружено задач: {count}. Файл: {output.resolve()}")
        return 0
    except ExportError as exc:
        print(f"Ошибка: {exc}", file=sys.stderr)
        return 1
    except OSError:
        print("Ошибка чтения или записи файла. Проверьте путь, права доступа и свободное место.", file=sys.stderr)
        return 1
    except (KeyboardInterrupt, EOFError):
        print("\nВыгрузка отменена.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
