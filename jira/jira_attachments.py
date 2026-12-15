"""Store Jira attachment bodies in the private staging directory of a full export.

API contracts:
https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-issue-attachments/
https://docs.atlassian.com/software/jira/docs/api/REST/9.12.0/#api/2/attachment
"""

from __future__ import annotations

from contextlib import ExitStack
from http.client import HTTPException, IncompleteRead
from pathlib import Path
import re
import ssl
import time
import unicodedata
from typing import TYPE_CHECKING, Any, BinaryIO
from urllib.error import HTTPError, URLError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import Request

from jira_errors import ExportError, JiraHTTPError

if TYPE_CHECKING:
    from jira_exporter import JiraClient


_CHUNK = 64 * 1024
_RETRYABLE = {408, 429, 500, 502, 503, 504}


def _lookup(client: JiraClient, issue: dict, version: str) -> list:
    identifier = issue.get("id") or issue.get("key")
    if not isinstance(identifier, (int, str)) or not re.fullmatch(r"[A-Za-z0-9_-]+", str(identifier)):
        raise ExportError("Нет корректного id или ключа для запроса вложений задачи.")
    api = f"/rest/api/{version}"
    result = client.request(f"{api}/issue/{quote(str(identifier), safe='')}?fields=attachment")
    fields = result.get("fields")
    if not isinstance(fields, dict):
        raise ExportError("Ответ Jira не содержит полей задачи.")
    if fields.get("attachment") is not None:
        return fields["attachment"]
    if client.request(f"{api}/attachment/meta").get("enabled") is False:
        return []
    raise ExportError("Jira не вернула запрошенное поле attachment; полноту выгрузки проверить нельзя.")


def _attachment_id(item: dict, cloud: bool) -> str:
    value = item.get("id")
    if value is None and not cloud:
        # Some Server versions expose the numeric ID only at the end of self.
        match = re.search(r"/attachments?/([0-9]+)/?$", str(item.get("self", "")))
        value = match[1] if match else None
    if not isinstance(value, (str, int)) or not re.fullmatch(r"[0-9]{1,32}", str(value)):
        raise ExportError("Некорректный id вложения Jira.")
    return str(value)


def _member_name(identifier: str, filename: Any) -> str:
    if not isinstance(filename, str):
        return identifier
    name = unicodedata.normalize("NFC", filename.replace("\\", "/").rsplit("/", 1)[-1])
    # Keep letters, accents and extensions. Remove control/bidi/surrogate
    # characters and replace punctuation forbidden on Windows.
    name = "".join(c for c in name if c.isprintable()).strip(" .")
    if not name or not name.strip('<>:"|?* '):
        return identifier
    name = re.sub(r'[<>:"|?*]', "_", name)
    stem, suffix = Path(name).stem, Path(name).suffix
    budget = 240 - len(identifier) - 1 - len(suffix.encode("utf-8"))
    if budget <= 0:
        return identifier
    stem = stem.encode("utf-8")[:budget].decode("utf-8", "ignore")
    return f"{identifier}-{stem}{suffix}" if stem else identifier


def _server_url(base: str, content: Any) -> str:
    # Treat content as untrusted. Do not send Jira credentials outside its HTTPS
    # origin *or* context path, including via ambiguous separators/dot segments.
    error = "Небезопасный или некорректный адрес содержимого вложения Jira."
    if not isinstance(content, str) or re.search(r"[\x00-\x20\x7f\\]", content):
        raise ExportError(error)
    try:
        target, site = urlsplit(content), urlsplit(base)
        if (target.scheme != "https" or site.scheme != "https" or not target.hostname
                or target.hostname != site.hostname
                or (443 if target.port is None else target.port) != (443 if site.port is None else site.port)
                or target.username is not None or target.password is not None or target.fragment
                or not target.path.startswith(site.path.rstrip("/") + "/")):
            raise ExportError(error)
        # Disallow nested escapes and encoded path separators as well as traversal.
        path = unquote(target.path)
        if (re.search(r"%(25|2f|5c)", target.path, re.I) or re.search(r"[\x00-\x1f\x7f\\]", path)
                or any(part.partition(";")[0] in (".", "..") for part in path.split("/"))):
            raise ExportError(error)
        content.encode("ascii")  # Jira must return a URI, including escaped filenames.
    except ValueError:
        raise ExportError(error) from None
    return content


def _download_url(base: str, item: dict, identifier: str) -> str:
    """Use Jira's content link only on the configured origin. Jira builds that link from its
    Base URL, which differs behind a reverse proxy, so fall back to the attachment servlet on
    the address the user typed; credentials never go to a server-supplied host."""
    try:
        return _server_url(base, item.get("content"))
    except ExportError:
        filename = item.get("filename")
        segment = quote(filename, safe="") if isinstance(filename, str) and filename not in ("", ".", "..") else "file"
        return f"{base}/secure/attachment/{identifier}/{segment}"


def _download(client: JiraClient, url: str, size: int, output: BinaryIO) -> None:
    for attempt in range(client.retries + 1):
        output.seek(0)
        output.truncate()
        request = Request(url, headers={"Accept-Encoding": "identity", "Accept": "*/*"})
        # Also prevent forwarding credentials if an opener ever enables redirects.
        request.add_unredirected_header("Authorization", client.authorization)
        headers = None
        try:
            with client.network_slots, client.opener.open(request, timeout=client.timeout) as response:
                if response.status != 200 or response.headers.get("Content-Range") is not None:
                    raise ExportError("Jira не вернула полное содержимое вложения (HTTP 200).")
                length = response.headers.get("Content-Length")
                if length is not None and (not re.fullmatch(r"[0-9]+", length)
                                           or (length.lstrip("0") or "0") != str(size)):
                    raise ExportError("Content-Length не совпадает с размером вложения Jira.")
                total = 0
                while chunk := response.read(min(_CHUNK, size - total + 1)):
                    total += len(chunk)
                    if total > size:
                        raise ExportError("Получено больше данных, чем указано в размере вложения Jira.")
                    try:
                        output.write(chunk)
                    except OSError:
                        raise ExportError("Не удалось записать вложение на диск.") from None
                if total != size:
                    raise IncompleteRead(b"", size - total)
            return
        except HTTPError as exc:
            with exc:
                if exc.code not in _RETRYABLE or attempt == client.retries:
                    raise JiraHTTPError(exc.code, f"Не удалось скачать вложение: HTTP {exc.code}.") from None
                headers = exc.headers
        except (URLError, OSError, HTTPException) as exc:
            if isinstance(getattr(exc, "reason", exc), ssl.SSLCertVerificationError):
                raise ExportError("Не удалось проверить TLS-сертификат Jira.") from None
            if attempt == client.retries:
                raise ExportError("Не удалось получить вложение Jira полностью: проверьте сеть и размер файла.") from None
        time.sleep(client._retry_delay(headers, attempt))


def save_attachments(client: JiraClient, issue: dict[str, Any], staging: Path, skipped=None) -> None:
    """Download all visible attachments; publish relative POSIX paths only on success.

    staging is an existing private export directory. The caller owns the files
    after return and may remove them once they have been added to the archive.
    JiraClient must use its normal TLS-verifying, non-redirecting opener.
    """
    fields = issue.get("fields", {})
    if not isinstance(fields, dict):
        raise ExportError("Некорректные поля задачи Jira.")
    items = fields.get("attachment")
    if isinstance(items, list) and not items:
        return
    cloud = client.detect_type() == "cloud"
    if items is None:
        try:
            items = _lookup(client, issue, "3" if cloud else "2")
        except JiraHTTPError as exc:
            if skipped is None or exc.status not in (403, 404):
                raise
            skipped.append({"resource": "attachment_list", "status": exc.status})
            return
    if not isinstance(items, list):
        raise ExportError("Поле attachment не содержит списка вложений Jira.")

    saved = []
    seen = set()
    directory = staging / "attachments"
    try:
        with ExitStack() as cleanup:
            if items:
                if staging.is_symlink() or not staging.is_dir():
                    raise ExportError("Некорректный временный каталог выгрузки.")
                directory.mkdir(mode=0o700, exist_ok=True)
                if directory.is_symlink() or not directory.is_dir():
                    raise ExportError("Небезопасный каталог для вложений.")
            for item in items:
                if not isinstance(item, dict):
                    raise ExportError("Некорректные метаданные вложения Jira.")
                identifier = _attachment_id(item, cloud)
                if identifier in seen:
                    raise ExportError("Jira вернула повторяющийся id вложения.")
                seen.add(identifier)
                size = item.get("size")
                if type(size) is not int or size < 0:
                    raise ExportError("Некорректный размер вложения Jira.")
                url = (f"{client.api_url}/rest/api/3/attachment/content/{identifier}?redirect=false"
                       if cloud else _download_url(client.url, item, identifier))
                path = directory / _member_name(identifier, item.get("filename"))
                gap = None
                with path.open("xb") as output:
                    cleanup.callback(path.unlink, missing_ok=True)
                    try:
                        _download(client, url, size, output)
                    except JiraHTTPError as exc:
                        # Server / Data Center answers a login redirect (3xx) or 401 on /secure/attachment when
                        # a Personal Access Token predates Jira 8.17 or SSO sits in front of the servlet.
                        login_wall = exc.status == 401 or 300 <= exc.status < 400
                        if skipped is None or not (exc.status in (403, 404) or login_wall):
                            raise
                        gap = {"resource": "attachment", "id": identifier, "status": exc.status}
                        if login_wall:
                            gap["note"] = ("Download redirected to a login page or denied. On Jira Server / Data Center "
                                           "attachments need Jira 8.17+ for Personal Access Tokens; SSO may intercept /secure/attachment.")
                if gap:
                    path.unlink(missing_ok=True)  # No empty placeholder for a skipped download.
                    skipped.append(gap)
                    item.pop("archivePath", None)
                    continue
                saved.append((item, path.relative_to(staging).as_posix()))
            for item, relative in saved:
                item["archivePath"] = relative
            fields["attachment"] = items
            issue["fields"] = fields
            cleanup.pop_all()
    except FileExistsError:
        raise ExportError("Путь вложения уже занят; файл не перезаписан.") from None
    except OSError:
        raise ExportError("Не удалось сохранить вложение в каталоге выгрузки.") from None
