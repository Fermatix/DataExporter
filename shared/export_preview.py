"""Read-only, bounded capability probes. Never infer absence from a refused probe."""
from http.client import HTTPException
import json
from urllib.parse import quote


def preview(service, client, args, api_error, query=None):
    print(f"{service}: preflight only. Counts cover visible data; samples exclude file bodies; sizes do not predict the final ZIP size.")

    def probe(label, fetch, key=None):
        try:
            result = fetch()
        except (RuntimeError, ValueError, OSError, HTTPException, api_error) as exc:
            status = getattr(exc, "status", None)
            print(f"  {label}: HTTP {status}" if status else f"  {label}: unavailable ({type(exc).__name__})")
            return []
        rows = result.get(key) if isinstance(result, dict) and key else result
        total = result.get("total", result.get("totalSize")) if isinstance(result, dict) else None
        if not isinstance(rows, list):
            if key and rows is None:
                print(f"  {label}: unexpected response")
                return []
            rows = [rows]
        if total is None and isinstance(result, dict) and result.get("isLast") is True:
            total = len(rows)
        print(f"  {label}: accessible; {total if total is not None else 'sample '+str(len(rows))} records")
        sample = sum(len(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode()) + 1 for row in rows)
        print(f"    Sample metadata: {sample:,} bytes (uncompressed, selected fields only)")
        sizes = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            for item in [row, *((row.get("fields") or {}).get("attachment") or []), *(row.get("attachments") or [])]:
                if isinstance(item, dict):
                    size = item.get("fileSize", item.get("size", item.get("bytes")))
                    if type(size) is int and size >= 0:
                        sizes.append(size)
        if sizes:
            print(f"    File metadata: {sum(sizes):,} bytes in sample ({len(sizes)} files)")
            if rows and isinstance(total, int) and total > len(rows):
                print(f"    Rough extrapolation: {sum(sizes) * total // len(rows):,} bytes")
        return rows

    if service == "jira":
        cloud = client.detect_type() == "cloud"
        base = "/rest/api/3" if cloud else "/rest/api/2"
        if not query:
            projects = probe("projects", lambda: client.request(base + "/project/search?maxResults=10"
                            if cloud else base + "/project", expect_list=not cloud), "values" if cloud else None)
            if projects:
                query = 'project = "' + str(projects[0]["key"]).replace('"', '') + '"'
        if query:
            issues = probe("issues (selected query or first project)", lambda: client.request(
                base + ("/search/jql" if cloud else "/search"),
                {"jql": query, "fields": ["attachment"], "maxResults": 25}), "issues")
            if issues and isinstance(issues[0], dict) and issues[0].get("key"):
                key = quote(issues[0]["key"], safe="")
                probe("first issue comments", lambda: client.request(base + f"/issue/{key}/comment?maxResults=1"), "comments")
                if cloud:
                    probe("first issue history", lambda: client.request(base + f"/issue/{key}/changelog?maxResults=1"), "values")
        probe("service desks", lambda: client.request("/rest/servicedeskapi/servicedesk?limit=1"), "values")
    elif service == "mattermost":
        channels = probe("joined channels", lambda: client._json("/users/me/channels"))
        probe("teams", lambda: client._json("/users/me/teams"))
        if channels:
            probe("posts in first channel", lambda: list(client.sample_posts(channels[0]["id"])))
        probe("Calls channel state", client.calls_channels)
        probe("admin directory", lambda: client._json("/channels?page=0&per_page=1"))
    elif service == "confluence":
        for kind in ("spaces", "pages", "blogposts", "attachments"):
            rows = probe(kind, lambda: client.get("api/v2/" + kind, {"limit": 25}), "results")
            if kind == "pages" and rows:
                key = quote(str(rows[0]["id"]), safe="")
                probe("first page history", lambda: client.get(f"api/v2/pages/{key}/versions", {"limit": 1}), "results")
    elif service == "youtrack":
        for kind in ("admin/projects", "issues", "articles", "users"):
            fields = "id,attachments(id,size)" if kind in ("issues", "articles") else "id"
            probe(kind, lambda: client.get("api/" + kind, {"fields": fields, "$top": 25}))
    elif service == "trello":
        boards = probe("boards", lambda: client.get("1/members/me/boards", {"fields": "id", "filter": "all"}))
        if boards:
            from trello.trello_exporter import part
            probe("cards on first board", lambda: client.get("1/boards/" + part(boards[0]["id"]) + "/cards/all",
                  {"limit": 25, "fields": "id", "attachments": "true", "attachment_fields": "bytes"}))
    elif service == "figma":
        for team in args.team:
            probe("team folders", lambda: client.get("/v2/teams/" + team + "/folders"), "folders")
        for folder in args.folder:
            probe("folder files", lambda: client.get("/v2/folders/" + folder + "/files"), "files")
        for key in args.file:
            probe("document", lambda: client.get("/v1/files/" + key, {"depth": 1}), "document")
            probe("versions", lambda: client.get("/v1/files/" + key + "/versions", {"page_size": 10}), "versions")
    return 0
