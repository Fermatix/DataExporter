"""Read-only inventory of data visible to the authenticated Jira user.

Use one instance per open ZipFile. site(), project(key), issue(issue) are
independent, repeatable within the export, and return None. Only site() reads
global catalogs. Each coverage key names the intended ZIP member; skipped
members need not exist. count counts saved rows, one JSON object, or (for
watchers, votes and the role map) entries in the saved object. A complete
empty JSONL exists and contains zero bytes. After a fatal exception the caller
must discard the unfinished archive. The caller owns serialization of coverage.

API references:
https://developer.atlassian.com/cloud/jira/platform/rest/v3/
https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-dashboards/
https://developer.atlassian.com/cloud/jira/software/rest/api-group-board/
https://docs.atlassian.com/software/jira/docs/api/REST/9.12.0/
https://docs.atlassian.com/jira-software/REST/9.12.0/
"""

from __future__ import annotations

from contextlib import contextmanager
from itertools import chain
import json
import re
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from zipfile import ZipFile

from jira_development import development
from jira_errors import ExportError, JiraHTTPError
from shared.export_run import checked_pages
from shared.export_support import StagedMembers, prefetch

if TYPE_CHECKING:
    from jira_exporter import JiraClient


class _Incomplete(Exception):
    """The API returned data but its structure cannot establish completeness."""


def _segment(value):
    """Identifiers used for both URL and ZIP paths (including on Windows)."""
    if (type(value) not in (str, int)
            or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,199}", str(value))
            or re.fullmatch(r"CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9]", str(value), re.I)):
        raise ExportError("Invalid Jira identifier for archive path")
    return str(value)


def _records(batch, seen, field="id"):
    if not isinstance(batch, list):
        raise _Incomplete("Expected a list")
    for item in batch:
        value = item.get(field) if isinstance(item, dict) else None
        if type(value) not in (str, int) or not str(value).strip():
            raise _Incomplete(f"Missing or invalid {field}")
        key = str(value)
        if key in seen:
            raise _Incomplete(f"Duplicate {field}: {key}")
        seen.add(key)
        yield item


def _bytes(value):
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"), allow_nan=False).encode("ascii")


def _numeric_id(value):
    if not re.fullmatch(r"[0-9]{1,20}", str(value)):
        raise _Incomplete("Expected a numeric Jira ID")
    return str(value)


EXTENSION = (400, 401, 403, 404, 405, 410, 500, 501, 502, 503, 504)
ROLE_OPTIONAL = (401, 403, 404)


class JiraInventory:
    def __init__(self, client: JiraClient, archive: ZipFile, workers=1):
        self.client = client
        self.workers = workers
        if not hasattr(client, "service_projects"):
            client.service_projects = set()
        self.archive = archive
        self.coverage: dict[str, dict] = {}
        self.live_keys: set[str] = set()
        self.archived_keys: set[str] = set()
        self._archived_roots: set[str] = set()
        product = client.detect_type()
        if product not in ("cloud", "server"):
            raise ExportError("Unknown Jira deployment type")
        self.cloud = product == "cloud"
        self.api = "/rest/api/3" if self.cloud else "/rest/api/2"

    def _batch(self, items, fetch, visit=None):
        """Only the coordinator publishes staged members and updates shared coverage."""
        def prepare(item):
            local = self if self.workers == 1 else JiraInventory(self.client, StagedMembers())
            return local, fetch(local, item)

        with prefetch(prepare, items, self.workers) as results:
            for local, value in results:
                if local is not self:
                    local.archive.copy_to(self.archive)
                    self.coverage.update(local.coverage)
                if visit:
                    visit(value)

    @contextmanager
    def _resource(self, name, optional_status=(403, 404)):
        entry = self.coverage[name] = {"status": "complete", "count": 0}
        try:
            yield entry
        except _Incomplete as exc:
            entry.update(status="partial", reason=str(exc))
        except JiraHTTPError as exc:
            archived_project = "/".join(name.split("/", 2)[:2]) in self._archived_roots
            optional = exc.status in optional_status or (archived_project and exc.status == 400)
            status = ("partial" if entry["count"] else "skipped") if optional else "error"
            entry.update(status=status, http_status=exc.status, reason=f"HTTP {exc.status}: {exc}")
            if not optional:
                raise
        except Exception as exc:
            # Also account for local failures (e.g. a closed ZIP), then propagate.
            entry.update(status="error", reason=str(exc))
            raise

    @checked_pages(_Incomplete)
    def _array(self, path, *, field="id"):
        yield from _records(self.client.request(path, expect_list=True), set(), field)

    @checked_pages(_Incomplete)
    def _pages(self, path, *, member="values", field="id", dc_meta=False, dc_dashboard=False, payload=None, **params):
        start, expected = 0, None
        size = self.client.page_size
        seen = set()  # Retain identities across pages, not response bodies.
        while True:
            query = urlencode(dict(params, startAt=start, maxResults=size))
            url = f"{path}?{query}"
            page = self.client.request(url, payload) if payload else self.client.request(url)
            if payload and page.get("isLast") in ("true", "false"):
                page["isLast"] = page["isLast"] == "true"
            offset, terminal = ("start", "last") if dc_meta and isinstance(page, dict) and "start" in page else ("startAt", "isLast")
            if not isinstance(page, dict) or type(page.get(offset)) is not int or page[offset] != start:
                raise _Incomplete(f"Expected startAt={start}")
            batch = page.get(member)
            if not isinstance(batch, list):
                raise _Incomplete(f"Missing list: {member}")
            end = start + len(batch)
            if dc_meta and "size" in page and (type(page["size"]) is not int or page["size"] < len(batch)):
                raise _Incomplete("Invalid DC create metadata page size")
            if "maxResults" in page and (type(page["maxResults"]) is not int or page["maxResults"] < len(batch)):
                raise _Incomplete("Invalid maxResults")
            if "total" in page:
                total = page["total"]
                if type(total) is not int or total < end or (expected is not None and total != expected):
                    raise _Incomplete("Invalid or changing total")
                expected = total
            if expected is not None and end > expected:
                raise _Incomplete("Page exceeds total")
            last = page.get(terminal)
            if terminal in page and type(last) is not bool:
                raise _Incomplete("Invalid isLast")
            if expected is not None:
                if last is not None and last != (end == expected):
                    raise _Incomplete("isLast conflicts with total")
                last = end == expected
            successor = page.get("next" if dc_dashboard else "nextPage")
            if last is True and successor:
                raise _Incomplete("Terminal page has nextPage")
            yield from _records(batch, seen, field)
            if last is True:
                return
            if last is None and not successor:
                raise _Incomplete("Missing total or terminal isLast")
            if not batch:
                raise _Incomplete("Empty non-terminal page")
            if successor:
                try:
                    offsets = parse_qs(urlsplit(successor).query).get("startAt")
                except (TypeError, ValueError, AttributeError):
                    raise _Incomplete("Invalid next page URL") from None
                if offsets is not None and offsets != [str(end)]:
                    raise _Incomplete("Next page offset would skip or repeat rows")
            if dc_dashboard:
                # DC requires startAt to be a multiple of the effective maxResults.
                size = page.get("maxResults")
                if type(size) is not int or size != len(batch) or end % size:
                    raise _Incomplete("Short intermediate DC dashboard page or inconsistent maxResults")
            # No credentials are ever sent to URLs from a server response.
            start = end

    def _rows(self, name, rows, *, visit=None, optional_status=(403, 404)):
        """Open lazily so a denied collection is distinguishable from an empty one."""
        with self._resource(name, optional_status) as entry:
            rows = iter(rows)
            first = next(rows, None)
            with self.archive.open(name, "w", force_zip64=True) as out:
                if first is not None:
                    for row in chain((first,), rows):
                        if visit:
                            visit(row)
                        if name in ("site/filters.jsonl", "site/dashboards.jsonl"):
                            row = {k: v for k, v in row.items() if k != "favourite"}
                        out.write(_bytes(row) + b"\n")
                        entry["count"] += 1
        return entry

    def _object(self, name, path, *, check=None, optional_status=(403, 404)):
        with self._resource(name, optional_status) as entry:
            data = self.client.request(path)
            if not isinstance(data, dict):
                raise _Incomplete("Expected a JSON object")
            if name.startswith(("filters/", "dashboards/")):
                data = {k: v for k, v in data.items() if k != "favourite"}
            if name.endswith(("/votes.json", "/watchers.json")):
                data = {k: v for k, v in data.items() if k not in ("isWatching", "hasVoted")}
            self.archive.writestr(name, _bytes(data))
            entry["count"] = 1
            if check:
                check(data, entry)
            return data
        return None

    @checked_pages(_Incomplete)
    def _audit_records(self):
        offset, expected, seen = 0, None, set()
        while True:
            page = self.client.request(f"{self.api}/auditing/record?offset={offset}&limit={self.client.page_size}")
            total = page.get("total")
            if (page.get("offset") != offset or type(total) is not int or total < offset
                    or (expected is not None and total != expected)):
                raise _Incomplete("Audit offset or total changed during export")
            expected = total
            batch = page.get("records")
            yield from _records(batch, seen)
            offset += len(batch)
            if offset == total:
                return
            if not batch or offset > total:
                raise _Incomplete("Audit records do not match the reported total")

    def site(self):
        """Site directories and boards; no issue search, including archived projects."""
        root = "site"
        projects = "projects.jsonl"
        if projects in self.coverage:
            return
        archived = "archived-projects.jsonl"
        def remember(row, target):
            key = row.get("key")
            if isinstance(key, str) and key.strip():
                target.add(key.strip())

        def remember_live(row):
            remember(row, self.live_keys)

        def remember_archived(row):
            remember(row, self.archived_keys)

        if self.cloud:
            path = self.api + "/project/search"
            expand = "description,lead,issueTypes,projectKeys,url"
            for name, state in ((projects, "live"), (archived, "archived")):
                entry = self._rows(name, self._pages(path, status=state, orderBy="key", expand=expand),
                                   visit=remember_archived if state == "archived" else remember_live)
                if entry["status"] == "partial":
                    entry["critical"] = True  # A truncated index can omit whole projects.
        else:
            path = self.api + "/project"
            self._rows(projects, self._array(path + "?expand=description,lead"), visit=remember_live)
            classified = 0
            unmarked = 0

            def archive_rows():
                nonlocal classified, unmarked
                for p in self._array(path + "?includeArchived=true&expand=description,lead"):
                    if type(p.get("archived")) is bool:
                        classified += 1
                    else:
                        unmarked += 1
                    if p.get("archived") is True:
                        yield p

            entry = self._rows(archived, archive_rows(), visit=remember_archived)
            if entry["status"] == "complete" and (unmarked or not classified):
                # Older versions may silently ignore unknown query parameters.
                entry.update(status="partial", reason="DC did not confirm archive flags for all projects; includeArchived may be unsupported",
                             projects_without_archive_flag=unmarked)
        self.coverage[archived]["issue_search"] = "not verified for archived projects"
        self._object(f"{root}/server-info.json", self.api + "/serverInfo")
        self._rows(f"{root}/audit.jsonl", self._audit_records(), optional_status=(403, 404, 405, 410))
        arrays = {"fields": "field", "statuses": "status", "roles": "role",
                  "issue-types": "issuetype", "project-categories": "projectCategory",
                  "status-categories": "statuscategory"}
        def directory(local, item):
            name, endpoint = item
            local._rows(f"{root}/{name}.jsonl", local._array(f"{self.api}/{endpoint}"))
        self._batch(arrays.items(), directory)
        self._rows(f"{root}/link-types.jsonl", self._wrapped(self.api + "/issueLinkType", "issueLinkTypes"))
        for name, path in (("priorities", "priority"), ("resolutions", "resolution")):
            path = f"{self.api}/{path}"
            self._rows(f"{root}/{name}.jsonl", self._pages(path + "/search") if self.cloud else self._array(path))
        filters = f"{root}/filters.jsonl"
        if self.cloud:
            self._rows(filters, self._pages(self.api + "/filter/search",
                       expand="jql,description,owner,sharePermissions,editPermissions"))
        self._dashboards(root)
        self._boards(root)

    @checked_pages(_Incomplete)
    def _service_pages(self, route):
        start = 0
        while True:
            page = self.client.request(f"/rest/servicedeskapi/{route}?start={start}&limit=50")
            rows = page.get("values")
            if (not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows)
                    or page.get("start", start) != start or page.get("size", len(rows)) != len(rows)):
                raise _Incomplete("Invalid Service Management page or offset")
            yield from rows
            if page.get("isLastPage") is True:
                return
            if not rows or page.get("isLastPage") is not False:
                raise _Incomplete("Invalid Service Management continuation")
            start += len(rows)

    def service_site(self):
        base = "service"
        def service_child(local, path):
            local._rows(f"{base}/{path}.jsonl", local._service_pages(path), optional_status=EXTENSION)

        for resource, children in (("servicedesk", ("organization", "requesttype", "queue", "customer")),
                                  ("organization", ("user",))):
            ids = set()
            def remember(row):
                ids.add(_numeric_id(row.get("id")))
                if row.get("projectKey"):
                    self.client.service_projects.add(row["projectKey"])
            self._rows(f"{base}/{resource}.jsonl", self._service_pages(resource),
                       visit=remember, optional_status=EXTENSION)
            self._batch((f"{resource}/{key}/{child}" for key in sorted(ids) for child in children), service_child)
        if not self.cloud:
            return
        workspaces = set()
        self._rows(f"{base}/workspaces.jsonl", self._service_pages("assets/workspace"),
                   visit=lambda row: workspaces.add(_segment(row["workspaceId"])), optional_status=EXTENSION)
        for key in sorted(workspaces):
            root = f"{base}/assets/{key}"
            if not getattr(self.client, "cloud_id", None):
                self.coverage[root] = dict(status="skipped", count=0,
                                           reason="Assets requires JIRA_CLOUD_ID and API access to the workspace")
                continue
            path = f"/jsm/assets/workspace/{key}/v1"
            schemas = set()
            self._rows(root + "/schemas.jsonl", self._pages(path + "/objectschema/list"),
                       visit=lambda row: schemas.add(_numeric_id(row["id"])), optional_status=EXTENSION)
            def assets(local, schema):
                local._rows(f"{root}/{schema}/types.jsonl",
                            local._array(f"{path}/objectschema/{schema}/objecttypes/flat"), optional_status=EXTENSION)
                local._rows(f"{root}/{schema}/objects.jsonl",
                            local._pages(path + "/object/aql", payload={"qlQuery": f"objectSchemaId = {schema}"},
                                         includeAttributes="true"), optional_status=EXTENSION)
            self._batch(sorted(schemas), assets)

    def service_issue(self, root, key):
        route = f"request/{key}"
        details = self._object(f"{root}/service/request.json", f"/rest/servicedeskapi/{route}",
                               optional_status=EXTENSION)
        if details is not None:
            for part in ("sla", "approval", "status", "participant", "comment", "attachment", "transition"):
                self._rows(f"{root}/service/{part}.jsonl", self._service_pages(f"{route}/{part}"),
                           optional_status=EXTENSION)

    @checked_pages(_Incomplete)
    def _sprint_issues(self, sprint):
        if not self.cloud:
            yield from self._pages(f"/rest/agile/1.0/sprint/{sprint}/issue", member="issues", fields="key,status")
            return
        seen, tokens = set(), set()
        params = dict(maxResults=self.client.page_size, fields="key,status")
        while True:
            page = self.client.request(f"/rest/software/1.0/sprint/{sprint}/issue?{urlencode(params)}")
            yield from _records(page.get("issues"), seen)
            if page.get("isLast") is True:
                return
            token = page.get("nextPageToken")
            if not isinstance(token, str) or not token or token in tokens:
                raise _Incomplete("Missing or repeated sprint issue cursor")
            params["nextPageToken"] = token
            tokens.add(token)

    def sprint(self, sprint):
        root = f"sprints/{sprint}"
        if root + "/details.json" in self.coverage:
            return
        route = f"/rest/agile/1.0/sprint/{sprint}"
        self._object(root + "/details.json", route, optional_status=EXTENSION)
        self._rows(root + "/issues.jsonl", self._sprint_issues(sprint), optional_status=EXTENSION)
        self._properties(root, route)

    def _dashboards(self, root):
        path = self.api + "/dashboard"
        ids = []
        if self.cloud:
            rows = self._pages(path + "/search",
                               expand="description,owner,viewUrl,favouritedCount,sharePermissions,editPermissions")
        else:
            rows = self._pages(path, member="dashboards", dc_dashboard=True)
        self._rows(f"{root}/dashboards.jsonl", rows, visit=lambda d: ids.append(_numeric_id(d["id"])))
        def dashboard(local, id_):
            base = f"dashboards/{id_}"
            local._object(f"{base}/details.json", f"{path}/{id_}")
            if self.cloud:
                local._rows(f"{base}/gadgets.jsonl", local._wrapped(f"{path}/{id_}/gadget", "gadgets"))
        self._batch(ids, dashboard)

    def _boards(self, root, key=None, *, defer=False):
        path = "/rest/agile/1.0/board"
        refs = []
        params = {"projectKeyOrId": key} if key else {}
        def remember(board):
            refs.append((_numeric_id(board["id"]), board.get("type")))
        self._rows(f"{root}/boards.jsonl", self._pages(path, **params), visit=remember)
        if defer:
            return refs
        self.board_details(refs)

    def board_details(self, refs):
        # Deduplicate shared boards before dispatch, and their references before the second pass.
        boards, children = {}, {}
        for board, kind in refs:
            if f"boards/{board}/configuration.json" not in self.coverage:
                boards.setdefault(board, kind)

        def collect(result):
            ref, sprint_ids = result
            if isinstance(ref, dict) and re.fullmatch(r"[0-9]{1,20}", str(ref.get("id"))):
                fid = str(ref["id"])
                if f"filters/{fid}.json" not in self.coverage:
                    children["filter", fid] = None
            for sprint in sprint_ids:
                if f"sprints/{sprint}/details.json" not in self.coverage:
                    children["sprint", sprint] = None

        def detail(local, item):
            kind, key = item
            if kind == "sprint":
                local.sprint(key)
            else:
                # Jira may return 400 for inaccessible board filters.
                local._object(f"filters/{key}.json", f"{self.api}/filter/{key}", optional_status=(400, 403, 404))

        self._batch(boards.items(), JiraInventory._board, collect)
        self._batch(children, detail)

    def _board(self, item):
        board, kind = item
        base = f"boards/{board}"
        url = f"/rest/agile/1.0/board/{board}"
        data = self._object(f"{base}/configuration.json", f"{url}/configuration")
        sprints = f"{base}/sprints.jsonl"
        sprint_ids = []
        if kind == "kanban":
            self.coverage[sprints] = {"status": "skipped", "count": 0, "reason": f"{kind} board: no Scrum sprint catalog"}
        else:
            self._rows(sprints, self._pages(f"{url}/sprint"),
                       visit=lambda row: sprint_ids.append(_numeric_id(row["id"])),
                       optional_status=(403, 404) if kind == "scrum" else (400, 403, 404))
        if self.cloud:
            self._rows(f"{base}/quick-filters.jsonl", self._pages(f"{url}/quickfilter"))
        return (data or {}).get("filter"), sprint_ids

    def _wrapped(self, path, member, field="id"):
        data = self.client.request(path)
        if not isinstance(data, dict):
            raise _Incomplete(f"Expected an object containing {member}")
        rows = data.get(member)
        yield from _records(rows, set(), field)
        # These APIs document an unpaged list. Do not silently drop a preview
        # if a deployment adds an envelope indicating additional records.
        if (data.get("nextPage") or data.get("nextPageToken")
                or data.get("isLast", True) is not True
                or type(data.get("startAt", 0)) is not int or data.get("startAt", 0) != 0
                or type(data.get("total", 0)) is not int or data.get("total", len(rows)) != len(rows)):
            raise _Incomplete(f"Incomplete {member} list")

    def _create_fields(self, root, key):
        """Only issue types/fields the caller can use to create issues here."""
        path = f"{self.api}/issue/createmeta/{key}/issuetypes"
        ids = []
        # DC documents 400 when the project is missing or not visible.
        optional = (403, 404) if self.cloud else (400, 403, 404)
        types = self._pages(path, member="issueTypes" if self.cloud else "values", dc_meta=not self.cloud)
        self._rows(f"{root}/create-issue-types.jsonl", types,
                   visit=lambda t: ids.append(_numeric_id(t["id"])), optional_status=optional)
        for type_id in ids:
            fields = self._pages(f"{path}/{type_id}", member="fields" if self.cloud else "values",
                                 dc_meta=not self.cloud, field="fieldId")
            self._rows(f"{root}/create-fields/{type_id}.jsonl", fields, optional_status=optional)

    def project(self, key, directory=None, *, defer_boards=False):
        """Project metadata and boards returned by Jira for this project only."""
        key = _segment(key)
        root = f"projects/{directory or key}"
        if key in self.archived_keys:
            self._archived_roots.add(root)
        details = f"{root}/details.json"
        if details in self.coverage:
            return
        path = f"{self.api}/project/{key}"
        data = self._object(details, path + "?expand=description,lead,issueTypes,projectKeys")
        if data and data.get("projectTypeKey") == "service_desk":
            self.client.service_projects.add(key)
        if data and data.get("archived") is True:
            self.coverage[details]["issue_search"] = "not verified for archived projects"
        for plural, singular in (("components", "component"), ("versions", "version")):
            self._rows(f"{root}/{plural}.jsonl", self._pages(f"{path}/{singular}") if self.cloud
                       else self._array(f"{path}/{plural}"))
        self._rows(f"{root}/statuses.jsonl", self._array(path + "/statuses"))
        # Atlassian documents HTTP 401 for the role endpoints when the caller lacks Administer Projects,
        # not only for bad credentials, so it is a permission gap here rather than a broken login.
        roles = self._object(f"{root}/roles.json", path + "/role", optional_status=ROLE_OPTIONAL,
                             check=lambda data, entry: entry.update(count=len(data)))
        if roles is not None:
            def details_for_role(label, link):
                match = re.search(r"/role/([0-9]{1,20})/?$", link) if isinstance(link, str) else None
                if not match:
                    raise _Incomplete("Role URL lacks numeric role ID")
                role = self.client.request(f"{path}/role/{match[1]}")
                if str(role.get("id")) != match[1] or not isinstance(role.get("actors"), list):
                    raise _Incomplete("Missing matching role ID or actors list")
                return role
            self._children(f"{root}/role-details.jsonl", roles.items(), details_for_role, optional_status=ROLE_OPTIONAL)
        self._create_fields(root, key)
        self._properties(root, path)
        return self._boards(root, key, defer=defer_boards)

    def _children(self, name, pairs, fetch, optional_status=(403, 404)):
        """Keep accessible siblings after a denied or malformed individual child."""
        missing = []
        def values():
            for label, item in pairs:
                try:
                    data = fetch(label, item)
                    if not isinstance(data, dict):
                        raise _Incomplete("Expected an object")
                    yield data
                except JiraHTTPError as exc:
                    if exc.status not in optional_status:
                        raise
                    missing.append({"key": label, "status": "skipped", "reason": f"HTTP {exc.status}"})
                except _Incomplete as exc:
                    missing.append({"key": label, "status": "partial", "reason": str(exc)})
        try:
            entry = self._rows(name, values())
        finally:
            if missing:
                self.coverage[name]["unavailable"] = missing
        if missing and entry["status"] == "complete":
            entry.update(status="partial", reason="Some listed entries could not be retrieved")

    def issue(self, issue):
        """Read supplemental data for one issue; never mutates the search result."""
        key = _segment(issue.get("key") or issue.get("id"))
        root = f"issues/{key}"
        if f"{root}/watchers.json" in self.coverage:
            return
        project = (issue.get("fields") or {}).get("project") or {}
        if project.get("projectTypeKey") == "service_desk" or project.get("key") in getattr(self.client, "service_projects", ()):
            self.service_issue(root, key)
        changes = (dict(issue=key, history_id=event.get("id"), created=event.get("created"),
                        author=event.get("author"), change=item)
                   for event in (issue.get("changelog") or {}).get("histories") or []
                   for item in event.get("items") or [] if str(item.get("field")).casefold() == "sprint")
        first = next(changes, None)
        if first:
            self._rows(root + "/sprint-changes.jsonl", chain((first,), changes))
        path = f"{self.api}/issue/{key}"
        for endpoint, member, counter in (("watchers", "watchers", "watchCount"), ("votes", "voters", "votes")):
            def count_users(data, entry):
                users, reported = data.get(member), data.get(counter)
                entry["count"] = len(users) if isinstance(users, list) else 0
                if type(reported) is int:
                    entry["reported_total"] = reported
                if (not isinstance(users, list) or type(reported) is not int or len(users) != reported
                        or not all(isinstance(user, dict) for user in users)):
                    raise _Incomplete(f"Visible {member} list is missing or does not match {counter}")
            self._object(f"{root}/{endpoint}.json", f"{path}/{endpoint}", check=count_users)
        links = []
        def remember_link(link):
            obj = link.get("object")
            if isinstance(obj, dict) and obj.get("url"):
                links.append((obj["url"], None))
        self._rows(f"{root}/remote-links.jsonl", self._array(path + "/remotelink"),
                   visit=remember_link if getattr(self.client, "review_sources", None) else None)
        self._properties(root, path)
        name = f"{root}/development.json"
        with self._resource(name) as entry:
            data = development(self.client, _numeric_id(issue.get("id")), self.cloud, entry)
            if data is not None:
                self.archive.writestr(name, _bytes(data))
                links.extend((pr.get("url"), pr.get("provider", "")) for pr in data["pullRequests"])
        return links

    def _properties(self, root, path):
        prop_url = path + "/properties"
        def keys():
            for row in self._wrapped(prop_url, "keys", "key"):
                yield row["key"], row["key"]
        def fetch(key, _):
            if not isinstance(key, str) or key in (".", ".."):
                raise _Incomplete("Invalid property key for REST path")
            data = self.client.request(f"{prop_url}/{quote(key, safe='')}")
            if not isinstance(data, dict) or data.get("key") != key or "value" not in data:
                raise _Incomplete("Property response lacks its matching key/value")
            return data
        self._children(f"{root}/properties.jsonl", keys(), fetch)
