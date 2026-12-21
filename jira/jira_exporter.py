#!/usr/bin/env python3
"""Read-only Jira Cloud / Server / Data Center issue exporter. Python 3.10+."""

from __future__ import annotations

import argparse
import base64
from contextlib import closing, contextmanager, ExitStack
from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPException, HTTPSConnection
from itertools import chain, groupby, islice
import json
import math
import os
from pathlib import Path
import re
import shutil
import ssl
import sys
import tempfile
from typing import Any, Iterator
from zipfile import ZIP_DEFLATED, ZipFile
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener, getproxies


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from jira_attachments import save_attachments
from jira_details import enrich_issue, with_histories
from shared.export_index import IdSet, Index
from shared.export_guard import selection, check_selection
from shared.export_verify import verify_replacement
from jira_errors import ExportError, JiraHTTPError
from jira_inventory import JiraInventory
from jira_reviews import Reviews, configure_reviews

from shared.export_support import DEFAULT_WORKERS, Report, StagedMembers, archive_binary, archive_options, archive_path, bounded_map, csv_formatter, prefetch, worker_count
from shared.http_support import (DEFAULT_TIMEOUT, RETRYABLE_STATUSES, AdaptiveLimit, ConnectionPool,
                                 json_response, request_settings)
from shared.export_stop import active_connection, pause
from shared.export_run import ItemProgress, checked_pages, export_run, history_reads, publish_partial, retry_export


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


# Path segments that start Jira pages or the API; nothing from them onwards belongs to the site address.
UI_SEGMENTS = frozenset({"browse", "secure", "projects", "issues", "plugins", "rest", "servicedesk", "login.jsp"})
# Cloud areas served under /jira/: there the /jira prefix is part of the page, not a context path.
CLOUD_UI_SEGMENTS = frozenset({"software", "core", "servicedesk", "your-work", "dashboards", "people", "plans",
                               "filters", "settings", "polaris", "discovery", "ops", "apps", "for-you"})


TYPE_HINT = ("Как понять тип: адрес company.atlassian.net это всегда Cloud, нужны email и API token; "
             "свой домен вроде jira.company.ru это почти всегда Server / Data Center, логин оставьте пустым и введите Personal Access Token "
             "(в Jira старше 8.14 PAT нет, там нужны логин и пароль). "
             "Точно скажет <адрес>/rest/api/2/serverInfo в браузере, поле deploymentType.")
BASIC_DISABLED = ("Jira отклонила Basic-аутентификацию (HTTP 403): в Jira 11 она отключена по умолчанию, "
                  "в 8.16+ её может отключить администратор. Оставьте логин пустым и введите Personal Access Token.")
# Jira Server / Data Center without a search index limit answers offset pages up to this window.
DEFAULT_RESULT_WINDOW = 10000


def strip_order_by(jql: str) -> str:
    """Remove a trailing ORDER BY clause outside quotes so the exporter can impose its own order."""
    lowered = jql.lower()
    quote_char = None
    cut = None
    index = 0
    while index < len(jql):
        char = jql[index]
        if quote_char:
            if char == "\\":
                index += 2
                continue
            if char == quote_char:
                quote_char = None
        elif char in "\"'":
            quote_char = char
        elif (re.match(r"order\s+by\b", lowered[index:]) and
              (index == 0 or not (jql[index - 1].isalnum() or jql[index - 1] == "_"))):
            cut = index
        index += 1
    return jql[:cut].rstrip() if cut is not None else jql


def site_path(hostname: str, path: str) -> str:
    """Drop a page path copied from the browser, keeping a Server / Data Center context path."""
    if hostname.lower().endswith(".atlassian.net"):
        return ""  # Cloud sites never have a context path.
    segments = path.strip("/").split("/")
    for index, segment in enumerate(segments):
        if segment == "jira" and index + 1 < len(segments) and segments[index + 1] in CLOUD_UI_SEGMENTS:
            return "".join("/" + part for part in segments[:index])
        if segment in UI_SEGMENTS:
            return "".join("/" + part for part in segments[:index])
    return path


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
    if parsed.username or parsed.password:
        raise ExportError("Адрес Jira не должен содержать логин и пароль.")
    path = site_path(parsed.hostname, parsed.path).rstrip("/")
    if path == parsed.path.rstrip("/") and (parsed.query or parsed.fragment):
        raise ExportError("Адрес Jira не должен содержать параметры или #fragment.")
    # A context path such as https://company.example/jira is supported.
    return urlunsplit((parsed.scheme, parsed.netloc, path, "", ""))


class JiraTransport:
    """Reuse direct connections to one site. Let urllib handle configured proxies."""
    def __init__(self, base_url, timeout):
        base = urlsplit(base_url)
        self.origin = (base.hostname, base.port if base.port is not None else 443)
        context = ssl.create_default_context()
        self.proxy = (build_opener(NoRedirects(), HTTPSHandler(context=context))
                      if getproxies().get("https") else None)
        self.pool = ConnectionPool(lambda: HTTPSConnection(
            base.hostname, base.port, timeout=timeout, context=context))

    @contextmanager
    def open(self, request, timeout):
        url = urlsplit(request.full_url)
        if (url.scheme != "https" or url.username is not None or
                (url.hostname, url.port if url.port is not None else 443) != self.origin):
            raise ExportError("Отказано в передаче токена за пределы настроенного сервера Jira.")
        if self.proxy:
            with self.proxy.open(request, timeout=timeout) as response, active_connection(response, response):
                yield response
            return
        path = urlunsplit(("", "", url.path or "/", url.query, ""))
        with self.pool.request(path, dict(request.header_items()),
                               method=request.get_method(), body=request.data) as response:
            if not 200 <= response.status < 300 and not (
                    response.status == 304 and request.has_header("If-none-match")):
                raise HTTPError(request.full_url, response.status, response.reason, response.headers, None)
            yield response

    def close(self):
        self.pool.close()


class IssueProgress(ItemProgress):
    """Only combine totals once every selected query has supplied its count."""
    def __init__(self, projects):
        self.queries = 1 if projects is None else projects
        context = None if projects is None else lambda p: f"Projects: {p.counts['projects']}/{projects}"
        super().__init__("issues", context)

    def __call__(self, progress, now):
        total = progress.total if progress.counts["queries"] == self.queries else None
        return self.format(progress, now, total)


class JiraClient:
    def __init__(
        self, url: str, token: str, email: str = "", jira_type: str = "auto",
        auth: str = "auto", cloud_id: str | None = None, timeout: float = DEFAULT_TIMEOUT,
        retries: int = 4, page_size: int = 100,
    ) -> None:
        self.url = normalize_url(url)
        self.jira_type = jira_type
        self.cloud_id = cloud_id
        self.timeout = timeout
        self.retries = retries
        self.page_size = page_size
        self.network_slots = AdaptiveLimit(DEFAULT_WORKERS)
        self.progress = self.checkpoint = None
        self.service_projects = set()
        self.search_checks = {}
        self.search_reads = {}
        self.review_sources = {}
        if not token:
            raise ExportError("Не задан токен Jira. Используйте JIRA_TOKEN или введите его при запуске.")
        if auth == "auto":
            auth = "basic" if email else "bearer"
        self.auth_scheme = auth
        if auth == "basic":
            if not email:
                raise ExportError("Для Basic-аутентификации укажите --email или JIRA_EMAIL.")
            encoded = base64.b64encode(f"{email}:{token}".encode()).decode("ascii")
            self.authorization = f"Basic {encoded}"
        else:
            self.authorization = f"Bearer {token}"
        if urlsplit(self.url).scheme != "https":
            raise ExportError("Для передачи токена нужен HTTPS. Укажите HTTPS-адрес Jira.")

        self.opener = JiraTransport(self.api_url, timeout)

    def close(self):
        self.opener.close()
        for source in self.review_sources.values():
            source.opener.close()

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
        def read():
            return self._request(path, payload, expect_list)
        # The independent ID search must always contact Jira, even after an interrupted recheck.
        if self.checkpoint and not (payload and payload.get("fields") == ["key"]):
            return self.checkpoint.json((path, payload, expect_list), read)
        return read()[0]

    def _request(self, path, payload, expect_list):
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        for attempt in range(self.retries + 1):
            req = Request(
                self.api_url + path, data=data,
                headers={"Authorization": self.authorization, "Accept": "application/json", "Accept-Encoding": "gzip",
                         "Content-Type": "application/json", "User-Agent": "DataExporter/1.0"},
                method="POST" if payload is not None else "GET",
            )
            try:
                with self.network_slots, self.opener.open(req, timeout=self.timeout) as response:
                    result, body = json_response(response, self.progress)
                if not isinstance(result, list if expect_list else dict):
                    raise ExportError("Jira вернула неожиданный формат JSON.")
                return result, body
            except HTTPError as exc:
                if exc.code in RETRYABLE_STATUSES and attempt < self.retries:
                    delay = self._retry_delay(exc.headers, attempt)
                    exc.close()
                    print(f"Jira временно недоступна или ограничила запросы. Повтор через {delay:g} с.", file=sys.stderr)
                    if exc.code == 429:
                        self.network_slots.cooldown(delay)
                    else:
                        pause(delay)
                    continue
                message = self._http_error(exc, req)
                exc.close()
                raise JiraHTTPError(exc.code, message) from None
            except (URLError, OSError, HTTPException) as exc:
                reason = getattr(exc, "reason", exc)
                if isinstance(reason, ssl.SSLCertVerificationError):
                    raise ExportError("Не удалось проверить TLS-сертификат Jira. Установите доверенный сертификат корпоративного центра сертификации.") from None
                if attempt < self.retries:
                    pause(min(2 ** attempt, 30))
                    continue
                raise ExportError("Не удалось подключиться к Jira. Проверьте адрес, VPN, сеть и доступность сервера.") from None
            except ValueError:
                raise ExportError("Вместо JSON получен другой ответ. Проверьте адрес Jira: возможна страница SSO или прокси.") from None
        raise ExportError("Не удалось получить ответ Jira.")

    @staticmethod
    def _http_error(exc: HTTPError, req: Request) -> str:
        explanations = {
            400: "Проверьте JQL, ключ проекта и имена дополнительных полей.",
            401: f"Проверьте токен и способ входа. {TYPE_HINT}",
            403: "Недостаточно прав либо доступ блокируется SSO/прокси. Проверьте права пользователя и разрешения токена.",
            404: f"Проверьте адрес Jira, путь /jira и тип сервера. {TYPE_HINT} Для Cloud с токеном со scopes укажите --cloud-id.",
            410: "Метод API больше недоступен. Проверьте тип Jira и версию экспортёра.",
            429: "Лимит запросов Jira: все повторные попытки исчерпаны. Повторите выгрузку позже.",
        }
        # The request URL carries no credentials; the query string is dropped to keep the message short.
        requested = f"{req.get_method()} {urlunsplit(urlsplit(req.full_url)._replace(query='', fragment=''))}"
        if 300 <= exc.code < 400:
            return f"Jira вернула перенаправление HTTP {exc.code} на {requested}. Укажите конечный HTTPS-адрес REST API; переход на страницу входа SSO не поддерживается."
        # Do not echo arbitrary server bodies: they may contain credentials or HTML.
        message = f"Jira: HTTP {exc.code} на {requested}. {explanations.get(exc.code, 'Сервер отклонил запрос; проверьте его доступность.')}"
        denied = (exc.headers.get("X-Authentication-Denied-Reason") or "") if exc.headers else ""
        if "CAPTCHA" in denied.upper():
            message += " Jira требует капчу после неудачных входов: войдите один раз через браузер и повторите."
        elif exc.headers and (exc.headers.get("X-Seraph-LoginReason") or "").upper().startswith("AUTHENTICA"):
            message += " Jira отвергла учётные данные (X-Seraph-LoginReason)."
        return message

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
            try:
                info = self.request("/rest/api/2/serverInfo")
            except JiraHTTPError as exc:
                if exc.status == 403 and self.auth_scheme == "basic":
                    raise ExportError(f"{BASIC_DISABLED} {exc}") from None
                raise
            deployment = str(info.get("deploymentType", "")).lower().replace(" ", "")
            if deployment == "cloud":
                self.jira_type = "cloud"
            elif deployment in {"server", "datacenter"}:
                self.jira_type = "server"
            else:
                raise ExportError(f"Не удалось определить тип Jira. {TYPE_HINT} Укажите --jira-type cloud или --jira-type server (Server / Data Center).")
        return self.jira_type

    def verify_login(self) -> str:
        """Fail fast on bad credentials: Jira Cloud answers many requests as anonymous instead of HTTP 401."""
        version = 3 if self.detect_type() == "cloud" else 2
        try:
            me = self.request(f"/rest/api/{version}/myself")
        except JiraHTTPError as exc:
            if exc.status == 403 and self.cloud_id:
                # A scoped API token without read:jira-user cannot read /myself although exports may work.
                print("Не удалось проверить пользователя: токену не хватает scope read:jira-user. Продолжаю.", file=sys.stderr)
                return "не проверен"
            if exc.status not in (401, 403):
                raise
            if exc.status == 403 and self.jira_type == "server" and self.auth_scheme == "basic":
                raise ExportError(f"{BASIC_DISABLED} {exc}") from None
            hint = ""
            if self.jira_type == "cloud" and self.auth_scheme == "bearer" and not self.cloud_id:
                hint = " Email не указан, поэтому токен отправлен как Bearer; для Cloud введите email учётки Atlassian и API token."
            raise ExportError(f"Вход в Jira не выполнен.{hint} {exc}") from None
        name = next((me[key] for key in ("displayName", "name", "emailAddress") if isinstance(me.get(key), str) and me[key]), None)
        if not name:
            raise ExportError("Jira не вернула данные текущего пользователя; проверьте токен и адрес.")
        self.account_id = me.get("accountId") or me.get("key") or me.get("name")
        return name

    @checked_pages(ExportError)
    def project_keys(self) -> Iterator[str]:
        cloud = self.detect_type() == "cloud"
        start = 0
        expected = None
        seen = {}
        ids = set()
        while True:
            if cloud:
                page = self.request(f"/rest/api/3/project/search?orderBy=key&startAt={start}&maxResults={self.page_size}")
                batch = page.get("values")
                if type(page.get("startAt")) is not int or page["startAt"] != start or type(page.get("isLast")) is not bool:
                    raise ExportError("Jira вернула некорректную страницу списка проектов.")
                last = page["isLast"]
            else:
                batch = self.request("/rest/api/2/project", expect_list=True)
                last = True
            if not isinstance(batch, list) or (not batch and not last):
                raise ExportError("Не удалось прочитать полный список проектов Jira.")
            end = start + len(batch)
            if cloud:
                limit = page.get("maxResults", self.page_size)
                if type(limit) is not int or limit < len(batch):
                    raise ExportError("Некорректный maxResults в списке проектов Jira.")
                total = page.get("total", expected)
                if "total" in page and (type(total) is not int or expected is not None and total != expected):
                    raise ExportError("Некорректный или изменившийся total проектов Jira.")
                expected = total
                if total is not None and (end > total or last != (end == total)):
                    raise ExportError(f"Список проектов Jira не соответствует total: получено {end}, ожидалось {total}.")
                link = page.get("nextPage")
                if link is not None:
                    try:
                        offsets = parse_qs(urlsplit(link).query, keep_blank_values=True).get("startAt")
                    except (AttributeError, TypeError, ValueError):
                        offsets = None
                    if last or offsets != [str(end)]:
                        raise ExportError("Некорректный nextPage в списке проектов Jira.")
            for project in batch:
                key = project.get("key") if isinstance(project, dict) else None
                if not isinstance(key, str) or not key.strip():
                    raise ExportError("В списке проектов Jira отсутствует ключ проекта.")
                ident = project.get("id")
                if key in seen or (ident is not None and str(ident) in ids):
                    raise ExportError(f"Повтор проекта Jira: {key}.")
                seen[key] = None
                if ident is not None:
                    ids.add(str(ident))
            if last:
                yield from seen
                return
            start = end

    def _search_page(self, jql, path, payload):
        if not self.checkpoint or payload["fields"] == ["key"]:
            return self.request(path, payload)
        # Associate both offset and ID-window pages with the original query.
        with history_reads() as keys:
            page = self.request(path, payload)
        self.search_reads.setdefault(jql, set()).update(keys)
        return page

    def _issues_by_id(self, jql: str, fields: list[str], expected: int) -> Iterator[dict[str, Any]]:
        base = strip_order_by(jql)
        last = None
        while True:
            condition = f"({base}) AND id > {last}" if last is not None else f"({base})"
            payload = {"jql": f"{condition} ORDER BY id ASC", "fields": fields, "maxResults": self.page_size, "startAt": 0}
            page = self._search_page(jql, "/rest/api/2/search", payload)
            batch = page.get("issues")
            if not isinstance(batch, list) or any(not isinstance(issue, dict) for issue in batch):
                raise ExportError("Ответ Jira не содержит корректного списка issues.")
            total = page.get("total")
            if (page.get("startAt", 0) != 0 or len(batch) > expected or
                    total is not None and (type(total) is not int or total != expected)):
                raise ExportError("Выборка по id не совпадает с total Jira. Повторите выгрузку.")
            if not batch:
                return
            for issue in batch:
                raw = issue.get("id")
                if not isinstance(raw, str) or not raw.isdigit() or (last is not None and int(raw) <= last):
                    raise ExportError("Jira вернула задачи без возрастающих числовых id; выборка по id невозможна.")
                last = int(raw)
            yield from batch
            expected -= len(batch)
            if not expected:
                return

    def project_groups(self, fields: list[str], archived=(), live=()) -> Iterator[tuple[str, Iterator[dict[str, Any]]]]:
        projects = dict.fromkeys(self.project_keys())
        # Expanded directory and issue discovery can disagree even with valid page totals.
        projects.update(dict.fromkeys(sorted(live)))
        projects.update(dict.fromkeys(sorted(archived)))
        if self.progress:
            self.progress.phase("issues", 0, render=IssueProgress(len(projects)))
        for key in projects:
            yield key, self.project_issues(key, fields)
        if not self.progress or not self.progress.tty:
            print(f"Обработано проектов: {len(projects)}.", file=sys.stderr)

    def project_issues(self, key: str, fields: list[str]) -> Iterator[dict[str, Any]]:
        count = 0
        try:
            for issue in self.issues(project_jql(key), fields):
                count += 1
                yield issue
        except JiraHTTPError as exc:
            raise JiraHTTPError(exc.status, f"Проект {key}: {exc}") from None
        except ExportError as exc:
            raise ExportError(f"Проект {key}: {exc}") from None
        if not self.progress or not self.progress.tty:
            print(f"Проект {key}: задач {count}.", file=sys.stderr)

    @checked_pages(ExportError)
    def issues(self, jql: str, fields: list[str]) -> Iterator[dict[str, Any]]:
        jira_type = self.detect_type()
        start = 0
        token = None
        seen_tokens: set[str] = set()
        expected_total = None
        received = 0
        track_total = self.progress and fields != ["key"]
        while True:
            payload: dict[str, Any] = {"jql": jql, "fields": fields, "maxResults": self.page_size}
            if jira_type == "cloud":
                path = "/rest/api/3/search/jql"
                if token:
                    payload["nextPageToken"] = token
            else:
                path = "/rest/api/2/search"
                payload["startAt"] = start
            page = self._search_page(jql, path, payload)
            batch = page.get("issues")
            if not isinstance(batch, list) or any(not isinstance(issue, dict) for issue in batch):
                raise ExportError("Ответ Jira не содержит корректного списка issues.")
            if track_total and type(page.get("total")) is int and page["total"] >= 0:
                self.progress.advance(count="queries", discovered=page["total"])
                track_total = False
            if jira_type == "server" and start == 0:
                total = page.get("total")
                window = page.get("maxResultWindow")
                window = window if type(window) is int and window > 0 else DEFAULT_RESULT_WINDOW
                if type(total) is int and total > window:
                    # Offset paging fails past the search index window (Jira DC 11+ / OpenSearch), so
                    # page by issue id instead, as Atlassian's knowledge base recommends.
                    print(f"Задач {total}, окно выборки {window}: перехожу на постраничную выборку по id.", file=sys.stderr)
                    expected_total = total
                    for issue in self._issues_by_id(jql, fields, total):
                        received += 1
                        yield issue
                    break
            received += len(batch)
            if jira_type == "cloud":
                token = None if page.get("isLast") is True else page.get("nextPageToken")
                if not token and page.get("isLast") is False:
                    raise ExportError("Jira сообщила о следующей странице, но не вернула nextPageToken.")
                if token is not None and (not isinstance(token, str) or token in seen_tokens):
                    raise ExportError("Jira повторила или вернула некорректный токен страницы; выгрузка прервана.")
                yield from batch
                if not token:
                    break
                seen_tokens.add(token)
            else:
                total = page.get("total")
                if total is not None and (not isinstance(total, int) or isinstance(total, bool) or total < 0):
                    raise ExportError("Ответ поиска Jira не содержит корректного total.")
                if total is not None:
                    if (expected_total is not None and total != expected_total) or received > total:
                        raise ExportError("Количество задач не совпадает с total Jira. Повторите выгрузку.")
                    expected_total = total
                returned_start = page.get("startAt", start)
                if not isinstance(returned_start, int) or isinstance(returned_start, bool) or returned_start != start:
                    raise ExportError("Jira вернула неожиданный startAt; выгрузка прервана, чтобы не пропустить задачи.")
                yield from batch
                start = returned_start + len(batch)
                if total is not None and start >= total:
                    break
                if not batch:
                    if total is None:
                        break
                    raise ExportError("Jira вернула пустую страницу до завершения выгрузки. Повторите запрос.")

        if expected_total is not None and received != expected_total:
            raise ExportError("Получены не все задачи, указанные в total Jira.")
        if track_total:
            self.progress.advance(count="queries", discovered=received)
        self.search_checks[jql] = {"rows": received, "server_total": expected_total,
                                   "check": "matched_total" if expected_total is not None else "pagination_only"}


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
def open_pair(stem: Path, formatter, append: bool = False):
    mode = "a" if append else "w"
    with stem.with_suffix(".csv").open(mode, encoding="utf-8-sig", newline="") as table, \
            stem.with_suffix(".jsonl").open(mode, encoding="utf-8", newline="") as raw:
        if not append:
            table.write(formatter.writeheader())
        yield table, raw


def issue_project(issue: dict[str, Any]) -> str:
    project = (issue.get("fields") or {}).get("project") or {}
    key = project.get("key")
    if not isinstance(key, str) or not key.strip():
        raise ExportError(f"У задачи {issue.get('key', '?')} нет ключа проекта для группировки.")
    return key


class IssueInventory(StagedMembers):
    def publish_project(self, inventory, stem, coverage, boards):
        def target(name):
            return name.replace("projects/_/", f"projects/{stem}/", 1)

        self.copy_to(inventory.archive, target)
        inventory.coverage.update((target(k), v) for k, v in coverage.items())
        inventory.board_details(boards)

    def publish(self, out, identity):
        """Assemble one line without deserializing large SLA or property lists."""
        with self.data:
            out.write(json_line(identity).rstrip().encode()[:-1])
            service = first = False
            for name, start, end in self.members:
                nested = "/service/" in name
                if nested != service:
                    out.write(b',"service":{' if nested else b"}")
                    service = nested
                    first = nested
                if not service or not first:
                    out.write(b",")
                first = False
                key = Path(name).stem
                key = {"remote-links": "remoteLinks", "sprint-changes": "sprintChanges"}.get(key, key)
                out.write(json.dumps(key).encode() + b":")
                self.data.seek(start)
                if name.endswith(".jsonl"):
                    out.write(b"[")
                    while self.data.tell() < end:
                        if self.data.tell() != start:
                            out.write(b",")
                        out.write(self.data.readline().rstrip())
                    out.write(b"]")
                else:
                    out.write(self.data.read(end - start))
            out.write(b"}}\n" if service else b"}\n")


def prepare_issue(client, issue, staging, histories=None):
    # Search pages retain their issue dicts until the last row is yielded. Keep
    # large comments, histories and worklogs owned only by the bounded worker queue.
    if isinstance(issue.get("fields"), dict):
        issue = {**issue, "fields": issue["fields"].copy()}
    try:
        skipped = []
        enrich_issue(client, issue, skipped, histories)
        local = save_attachments(client, issue, staging, skipped, isolated=True)
        spool = IssueInventory()
        inventory = JiraInventory(client, spool)
        try:
            spool.review_links = inventory.issue(issue)
        except BaseException:
            spool.data.close()
            raise
        return issue, local, skipped, inventory.coverage, spool
    except ExportError as exc:
        raise ExportError(f"Задача {issue.get('key', '?')}: {exc}") from None


@contextmanager
def quick_project_reads(groups, staging, workers):
    if workers == 1:
        yield groups
        return
    groups = iter(groups)
    first = list(islice(groups, 2))
    if len(first) < 2:
        yield first
        return

    # Pages within each query depend on one another. Fetch separate projects in
    # parallel and spool their rows to disk so the writer retains project order.
    def fetch(group):
        key, issues = group
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=staging, delete=False) as out:
            for issue in issues:
                out.write(json_line(issue))
        return key, Path(out.name)

    with prefetch(fetch, chain(first, groups), workers) as results:
        def read_groups():
            for key, path in results:
                with path.open(encoding="utf-8") as source:
                    yield key, map(json.loads, source)
                path.unlink()
        yield read_groups()


def visible_issues(client, source, key, stats, archived):
    try:
        yield from source
    except JiraHTTPError as exc:
        if exc.status not in (403, 404) and not (key in archived and exc.status == 400):
            raise
        stats["access_error"] = f"HTTP {exc.status}"
        client.search_checks[project_jql(key)] = {"check": "incomplete", "reason": str(exc)}


@contextmanager
def archive_projects(groups, staging, workers, inventory):
    if not inventory or workers == 1:
        with quick_project_reads(groups, staging, workers) as results:
            yield ((key, issues, None) for key, issues in results)
        return

    def start(group):
        key, issues = group
        spool = IssueInventory()
        local = JiraInventory(inventory.client, spool)
        local.archived_keys = inventory.archived_keys
        boards = local.project(key, "_", defer_boards=True)
        stats = {}
        source = visible_issues(inventory.client, issues, key, stats, inventory.archived_keys)
        # Finish singleton projects concurrently; larger ones retain bulk history
        # and the full per-issue window when the writer reaches the project.
        first = list(islice(source, 2))
        ready = None
        if len(first) == 1:
            ready = prepare_issue(inventory.client, first.pop(), staging)
        return key, chain(first, source), (spool, local.coverage, boards, stats, ready)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        yield bounded_map(pool, start, groups, workers, lookahead=workers)


@contextmanager
def attachment_workers(client, workers):
    with ThreadPoolExecutor(max_workers=workers) as pool:
        client.attachment_pool = pool if workers > 1 else None
        try:
            yield
        finally:
            client.attachment_pool = None


def write_archive(client, jql, project, dest, staging, fields, extra_fields, delimiter, full, workers, replacing=False):
    client.network_slots = AdaptiveLimit(workers)
    client.search_checks.clear()
    client.search_reads.clear()
    report = Report("Jira", full, workers if full or jql is None else 1, jql or "All projects returned by the project API")
    r = report.data
    seen_issues = Index()
    details = Index()
    reviews = Reviews(client) if full and getattr(client, "review_sources", None) else None
    query_counts = {}
    r["unavailable"] = Index()
    projects = staging / "projects"
    projects.mkdir(parents=True)
    if client.progress:
        client.progress.phase("reading project directory")

    formatter = csv_formatter([*CSV_COLUMNS, *extra_fields], delimiter=delimiter)
    stems: dict[str, str] = {}
    used: set[str] = set()
    count = 0
    with (ZipFile(dest, "w", compression=ZIP_DEFLATED, compresslevel=2) as archive,
          attachment_workers(client, workers)):
        inventory = JiraInventory(client, archive, workers) if full else None
        if inventory and jql is None:
            inventory.site()
            inventory.service_site()
        if jql is None:
            groups = (client.project_groups(fields, inventory.archived_keys, inventory.live_keys)
                      if inventory else client.project_groups(fields))
        else:
            if client.progress:
                client.progress.phase("issues", 0, render=IssueProgress(1 if project else None))
            found = client.issues(jql, fields)
            groups = [(project.strip(), found)] if project is not None else groupby(found, key=issue_project)
        project_workers = workers if jql is None else 1

        def add_members():
            for directory in [staging, *(projects / name for name in stems.values())]:
                for filename in ("issues.csv", "issues.jsonl", "history.jsonl", "issue-details.jsonl"):
                    member = directory / filename
                    if member.exists():
                        archive.write(member, member.relative_to(staging))
                        member.unlink()
            r["counts"] = {k: sum(g[k] for g in r["groups"].values())
                           for k in ("issues", "files", "file_bytes", "comments", "worklogs", "histories")}
            r["counts"]["projects"] = len(stems)

        in_progress = None
        try:
            with archive_projects(groups, staging, project_workers, inventory) as groups, open_pair(
                    staging / "issues", formatter) as (all_csv, all_raw):
                for key, issues, staged in groups:
                    in_progress = key
                    ready = None
                    append = key in stems
                    if not append:
                        # Keep names portable, unique even on case-insensitive filesystems.
                        portable = (re.fullmatch(r"[a-zA-Z0-9_-]{1,120}", key)
                                    and not re.fullmatch(r"CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9]", key, re.I))
                        stem = key if portable and key.lower() not in used else f"~project-{len(stems)+1}"
                        stems[key] = stem
                        used.add(stem.lower())
                        (projects / stem).mkdir()
                        if staged:
                            spool, coverage, boards, access, ready = staged
                            spool.publish_project(inventory, stem, coverage, boards)
                        elif inventory:
                            inventory.project(key, stem)
                        # The lazy search may still report a permission error on later pages.
                        r["groups"][key] = access if staged else {}
                        r["groups"][key].update(issues=0, files=0, file_bytes=0, comments=0, worklogs=0, histories=0)
                        if stem != key:
                            r["groups"][key]["directory"] = stem
                    stats = r["groups"][key]
                    if inventory and key in inventory.archived_keys:
                        stats["archived"] = True
                    if full and jql is None and not staged:
                        issues = visible_issues(client, issues, key, stats, inventory.archived_keys)
                    directory = projects / stems[key]
                    with ExitStack() as stack:
                        project_csv, project_raw = stack.enter_context(open_pair(directory / "issues", formatter, append))
                        if full:
                            history = stack.enter_context((directory / "history.jsonl").open("a", encoding="utf-8", newline="\n"))
                            extra = stack.enter_context((directory / "issue-details.jsonl").open("ab"))
                            issues = with_histories(client, issues)
                            prepare = lambda pair: prepare_issue(client, pair[0], staging, pair[1])
                        else:
                            prepare = lambda issue: (issue, None, [], {}, None)
                        with prefetch(prepare, issues, workers if full else 1) as prepared:
                            if ready is not None:
                                prepared = chain((ready,), prepared)
                            for issue, local, skipped, coverage, spool in prepared:
                                if skipped:
                                    r["unavailable"][issue.get("key") or issue["id"]] = skipped
                                identity = issue.get("id") or issue.get("key")
                                if not identity or identity in seen_issues:
                                    raise ExportError("Jira вернула задачу без ID/ключа или повторила её. Повторите выгрузку.")
                                query = jql or project_jql(key)
                                seen_issues[identity] = query
                                if full:
                                    query_counts[query] = query_counts.get(query, 0) + 1
                                    ref = {k: issue[k] for k in ("id", "key") if k in issue}
                                    location = f"projects/{stems[key]}/issue-details.jsonl#"
                                    for path, entry in coverage.items():
                                        details[location + path.removeprefix("issues/")] = entry
                                    if reviews:
                                        reviews.collect(ref.get("key") or identity, spool.review_links, details)
                                f = issue.get("fields") or {}
                                if full:
                                    for item in f.get("attachment") or []:
                                        name = item.get("archivePath")
                                        if not name:
                                            continue
                                        if name in archive.NameToInfo:
                                            raise ExportError(f"Повтор вложения задачи {issue.get('key')}.")
                                        archive_binary(archive, local / name, name, client.checkpoint)
                                        stats["files"] += 1
                                        stats["file_bytes"] += archive.getinfo(name).file_size
                                    spool.publish(extra, ref)
                                    if local is not None:
                                        shutil.rmtree(local)
                                stats["issues"] += 1
                                for column, collection, member in (
                                        ("comments", f.get("comment"), "comments"),
                                        ("worklogs", f.get("worklog"), "worklogs"),
                                        ("histories", issue.get("changelog"), "histories")):
                                    if isinstance(collection, dict) and isinstance(collection.get(member), list):
                                        stats[column] += len(collection[member])
                                report.catalogs.observe("issues.jsonl", issue)
                                if full:
                                    history.write(json_line({**ref, "changelog": issue.pop("changelog", None)}))
                                for field, attr in (("watches", "isWatching"), ("votes", "hasVoted")):
                                    if isinstance(f.get(field), dict):
                                        f[field] = {k: v for k, v in f[field].items() if k != attr}
                                row = issue_row(issue, client.url, extra_fields)
                                line = json_line(issue)
                                csv_line = formatter.writerow(row)
                                all_csv.write(csv_line)
                                project_csv.write(csv_line)
                                all_raw.write(line)
                                project_raw.write(line)
                                count += 1
                                if client.progress:
                                    client.progress.advance(objects=1, steps=1)
                    if client.progress and not append:
                        client.progress.advance(count="projects")
                    in_progress = None
        except KeyboardInterrupt as stop:
            # Ctrl+C: keep what was read. No further network requests; the files above are already closed.
            if count == 0:
                raise
            add_members()
            r["interrupted"] = {"complete": [key for key in stems if key != in_progress], "in_progress": in_progress,
                                "issues_saved": count}
            if jql is not None and project is None:
                r["interrupted"]["note"] = "JQL results are grouped as they arrive, so no project is guaranteed complete."
            r["search_queries"] = dict(client.search_checks)
            r["not_verified"].append("Interrupted: issue IDs were not rechecked and attachments of the stopped issue are absent.")
            report.write(archive)
            stop.partial_archive = True
            raise
        if client.progress:
            client.progress.advance(force=True)
            client.progress.phase("packing project files")
        add_members()
        r["search_queries"] = dict(client.search_checks)
        if full:
            archived_queries = {project_jql(key) for key in inventory.archived_keys}
            if client.progress:
                client.progress.items("issues", sum(query_counts.values()), context="Rechecking issue IDs")
            def recheck(item):
                query, check = item
                saved = query_counts.get(query, 0)
                again = IdSet()
                matched = 0
                if check["check"] == "incomplete":
                    check["id_recheck"] = {"status": "incomplete", "saved": saved}
                    return
                try:
                    for issue in client.issues(query, ["key"]):
                        identity = issue.get("id") or issue.get("key")
                        if not identity or identity in again:
                            raise ExportError("Некорректный ID при повторной сверке задач Jira.")
                        again.add(identity)
                        matched += seen_issues.get(identity) == query
                        if client.progress:
                            client.progress.advance(steps=1)
                except JiraHTTPError as exc:
                    if exc.status not in (403, 404) and not (query in archived_queries and exc.status == 400):
                        raise
                    check["id_recheck"] = {"status": "unavailable", "reason": f"HTTP {exc.status}", "saved": saved}
                else:
                    check["id_recheck"] = {
                        "status": "matched" if saved == matched == len(again) else "changed",
                        "saved": saved, "on_recheck": len(again),
                        "only_in_archive": saved - matched, "only_on_recheck": len(again) - matched}
                    if check["id_recheck"]["status"] == "changed" and client.checkpoint:
                        client.checkpoint.forget_reads(client.search_reads.get(query, ()))
            with prefetch(recheck, r["search_queries"].items(), workers) as checks:
                for _ in checks:
                    pass
            r["checks"]["id_recheck"] = ("No search queries to verify." if not r["search_queries"] else
                "Second search found the same issue IDs in every query."
                if all(q["id_recheck"]["status"] == "matched" for q in r["search_queries"].values())
                else "WARNING: some queries changed or could not be verified. See search_queries.")
        r["checks"]["issues"] = "One unique ID/key per row. See search_queries: matched_total compares with the API; pagination_only has no independent count."
        if inventory:
            details.update(inventory.coverage)
            r["inventory"] = details
            r["checks"]["details"] = "Read comment, worklog and history pages through total or final-page marker. Unavailable or truncated collections retain retrieved pages or previews and are listed in unavailable."
            r["checks"]["files"] = f'{r["counts"]["files"]} attachment sizes matched server metadata.'
            if reviews:
                reviews.write(archive, staging, report, details, workers)
                r["checks"]["development"] = (
                    "Jira Development and remote links: " + ", ".join(client.review_sources)
                    + ". See development/pull-requests.jsonl for linked discussions and diff paths.")
                r["not_verified"].append("Reviews cover visible comments and the current API diff, "
                                         "not deleted text, prior pushes or binary file contents.")
            else:
                r["checks"]["development"] = ("Jira Development panel only. See issue-details.jsonl and inventory "
                                              "for each issue's coverage. No direct source-control requests.")
            if jql is not None:
                r["not_verified"].append("Site-wide inventory was not requested for this filtered export.")
        else:
            r["not_verified"].append("Quick mode: detail counts cover only search previews; attachment bodies and extended inventory were not requested.")
        r["not_verified"] += ["Live API pagination is not a snapshot. Hidden, deleted and archived issues have no independent total.",
                              "Jira issue history excludes linked knowledge-base pages. For a Confluence Cloud knowledge base, also run make confluence with access to the linked spaces.",
                              "No guarantee for vendor app data, Jira Service Management Assets, automation, expired audit records or server configuration."]
        if client.checkpoint and (client.checkpoint.hits or client.checkpoint.resumed_bytes):
            r["checks"]["resume"] = client.checkpoint.summary()
        report.write(archive, replacing=replacing, checkpoint=client.checkpoint)
    return count, r


def write_single(client, jql, dest, file_format, fields, extra_fields, delimiter, workers):
    client.network_slots = AdaptiveLimit(workers)
    if client.progress and jql is not None:
        client.progress.phase("issues", 0, render=IssueProgress(None))
    groups = client.project_groups(fields) if jql is None else [(None, client.issues(jql, fields))]
    count = 0
    with quick_project_reads(groups, dest.parent, workers if jql is None else 1) as groups, dest.open(
            "w", encoding="utf-8-sig" if file_format == "csv" else "utf-8", newline="") as handle:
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
                if client.progress:
                    client.progress.advance(objects=1, steps=1)
            if client.progress and jql is None:
                client.progress.advance(count="projects")
        if file_format == "json":
            handle.write("\n]\n")
    if client.progress:
        client.progress.advance(force=True)
    return count


def export_issues(
    client: JiraClient, jql: str | None, output: Path, file_format: str = "csv",
    extra_fields: list[str] | None = None, delimiter: str = ";", overwrite: bool = False,
    *, project: str | None = None, full: bool = False, workers: int = DEFAULT_WORKERS,
) -> int:
    if full and file_format != "zip":
        raise ExportError("Полная выгрузка требует формат ZIP.")
    extra_fields = list(dict.fromkeys(extra_fields or []))
    if any(field in CSV_COLUMNS for field in extra_fields):
        raise ExportError("Дополнительное поле совпадает с именем стандартной колонки CSV.")
    if output.exists() and not overwrite:
        raise ExportError(f"Файл уже существует: {output}. Выберите другое имя или добавьте --overwrite.")
    output.parent.mkdir(parents=True, exist_ok=True)
    fields = list(dict.fromkeys([*CSV_FIELDS, *extra_fields])) if file_format == "csv" else ["*all"]
    staging = client.checkpoint.work if client.checkpoint else output.parent
    with tempfile.TemporaryDirectory(dir=staging, prefix=".jira-") as tmp:
        dest = Path(tmp) / "result"
        dest.touch(mode=0o600)
        try:
            if file_format == "zip":
                count, report = write_archive(client, jql, project, dest, Path(tmp) / "members", fields, extra_fields,
                                              delimiter, full, worker_count(workers),
                                              replacing=overwrite and os.path.lexists(output))
            else:
                count = write_single(client, jql, dest, file_format, fields, extra_fields, delimiter, worker_count(workers))
        except KeyboardInterrupt as stop:
            if getattr(stop, "partial_archive", False):
                partial = publish_partial(dest, output)
                print(f"\nЧастичный архив сохранён: {partial.resolve()}. Это неполная выгрузка, список дочитанных проектов в report.txt.",
                      file=sys.stderr)
            raise
        if file_format == "zip" and client.checkpoint:
            client.checkpoint.check_publication(dest, output, report)
        if overwrite and client.checkpoint:
            client.checkpoint.close_archive()
            if client.checkpoint.selection is not None:
                check_selection(output, "jira", "full" if full else "quick", client.checkpoint.selection)
        if file_format == "zip":
            verify_replacement(dest, output if overwrite else None, client.checkpoint, report, client.progress)
        if overwrite:
            os.replace(dest, output)
        else:
            try:
                os.link(dest, output)
            except FileExistsError:
                raise ExportError(f"Файл уже существует: {output}. Выберите другое имя или добавьте --overwrite.") from None
        return count


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(allow_abbrev=False, description="Экспорт задач Jira Cloud / Server / Data Center в ZIP с CSV и JSONL. По умолчанию — все доступные проекты.")
    result.add_argument("--url", default=os.environ.get("JIRA_URL"), help="Базовый адрес Jira; также JIRA_URL")
    result.add_argument("--email", default=os.environ.get("JIRA_EMAIL", ""), help="Email Cloud / логин Server для Basic; также JIRA_EMAIL")
    result.add_argument("--jira-type", choices=("auto", "cloud", "server"), default="auto", help="server = Server / Data Center (по умолчанию auto)")
    result.add_argument("--auth", choices=("auto", "basic", "bearer"), default="auto", help="auto: Basic при заданном email, иначе Bearer")
    result.add_argument("--cloud-id", default=os.environ.get("JIRA_CLOUD_ID"), help="Cloud ID для API tokens со scopes; также JIRA_CLOUD_ID")
    query = result.add_mutually_exclusive_group()
    query.add_argument("--project", help="Ключ проекта, например TEAM")
    query.add_argument("--jql", help="Любой JQL-фильтр задач")
    archive_options(result, "Skip attachment downloads, extended history, details and inventory")
    result.add_argument("--extra-fields", default="", help="Дополнительные поля CSV через запятую, например customfield_10016,customfield_10020")
    return result


def archive_name(project, jql):
    if project is not None:
        # Keep project names portable and distinct from "jira-quick" on case-insensitive disks.
        if re.fullmatch(r"[A-Za-z0-9_]{1,120}", project) and project.lower() != "quick":
            return "jira-" + project
        return "jira-project-" + hashlib.sha256(project.encode()).hexdigest()[:16]
    if jql is not None:
        return "jira-jql-" + hashlib.sha256(jql.encode()).hexdigest()[:16]
    return "jira"


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        timeout, retries = request_settings(retries=4)
        if args.project is not None:
            args.project = args.project.strip()
            jql = project_jql(args.project)
        elif args.jql is not None:
            jql = args.jql.strip()
            if not jql:
                raise ExportError("JQL не должен быть пустым.")
        else:
            jql = None
        output = archive_path(args, archive_name(args.project, jql))
        interactive = sys.stdin.isatty()
        if not args.url and interactive:
            args.url = input("Адрес Jira (https://…): ").strip()
        if not args.url:
            raise ExportError("Укажите --url или переменную окружения JIRA_URL.")
        entered = args.url
        args.url = normalize_url(args.url)
        if args.url != entered.strip().rstrip("/"):
            print(f"Адрес Jira приведён к {args.url}: путь страницы отброшен.", file=sys.stderr)
        if not args.email and args.auth != "bearer" and interactive:
            args.email = input("Email / логин (Enter, если используете Personal Access Token): ").strip()
        token = os.environ.get("JIRA_TOKEN", "")
        if not token and interactive:
            token = input("Токен Jira: ").strip()
        client = JiraClient(args.url, token, args.email, args.jira_type, args.auth,
                            args.cloud_id, timeout, retries)
        with closing(client):
            print(f"Вход в Jira выполнен: {client.verify_login()}", file=sys.stderr)
            if args.preflight:
                from shared.export_preview import preview
                return preview("jira", client, args, ExportError, jql)
            if os.path.lexists(output) and not args.overwrite:
                raise ExportError(f"Файл уже существует: {output}. Используйте REFRESH=1 или --overwrite.")
            if not args.quick:
                configure_reviews(client, JiraTransport)
            scope = (client.url, client.api_url, client.authorization, client.jira_type, jql, client.page_size,
                     not args.quick, "zip", args.extra_fields, ";")
            if client.review_sources:
                scope += (tuple(source.cache_scope for source in client.review_sources.values()),)
            selected = selection(client.url, getattr(client, "account_id", None), cloud_id=args.cloud_id or None,
                                 deployment=client.jira_type,
                                 project=args.project, jql=jql if not args.project else None)
            with export_run(client, "Jira", output, scope, selection=selected, quick=args.quick):
                count = retry_export(client, lambda: export_issues(client, jql, output, "zip",
                                      [field.strip() for field in args.extra_fields.split(",") if field.strip()],
                                      overwrite=args.overwrite, project=args.project, full=not args.quick, workers=args.workers))
        print(f"Готово. Выгружено задач: {count}. Файл: {output.resolve()}")
        print("Сверка и ограничения выгрузки: report.txt и report.json внутри архива.")
        return 0
    except (ExportError, ValueError, RuntimeError) as exc:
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
