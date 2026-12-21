"""Read the optional Jira Development panel using only the configured Jira client."""
from __future__ import annotations

import re
from urllib.parse import urlencode

from jira_errors import ExportError, JiraHTTPError
from shared.export_run import history_reads


# The private dev-status API uses singular summary keys and plural detail
# collections. A provider can return several collections in a single detail.
_COLLECTIONS = {
    "pullrequest": "pullRequests", "branch": "branches", "repository": "repositories",
    "build": "builds", "deployment-environment": "deployments", "review": "reviews",
    "deployment": "deployments", "commit": "commits",
}
_ALIASES = {"mergeRequests": "pullRequests", "deploymentEnvironments": "deployments",
            "environments": "deployments", "buildPlans": "builds"}


def _read(client, version, resource, **params):
    query = urlencode(params)
    for candidate in (version, "1.0" if version == "latest" else "latest"):
        try:
            data = client.request(f"/rest/dev-status/{candidate}/issue/{resource}?{query}")
        except JiraHTTPError as exc:
            if candidate != version or exc.status not in (404, 405, 410):
                raise
        else:
            return candidate, data


def _count(section):
    if isinstance(section, dict):
        value = section.get("count")
        if type(value) is int and value >= 0:
            return value
    return None


def _queries(summary, gaps):
    for kind, section in summary.items():
        if not isinstance(section, dict):
            gaps.append(f"{kind}: invalid summary")
            continue
        total = _count(section.get("overall", section))
        providers = section.get("byInstanceType")
        if not isinstance(providers, dict):
            providers = {}
        if section.get("isStale"):
            gaps.append(f"{kind}: stale summary")
        active = [(provider, _count(info)) for provider, info in providers.items()
                  if provider and _count(info) != 0]
        if not active and total == 0:
            continue
        if not active:
            gaps.append(f"{kind}: no provider in summary")
            continue
        if kind not in _COLLECTIONS:
            gaps.append(f"{kind}: unsupported detail type")
            continue
        if total is not None and all(n is not None for _, n in active) and sum(n for _, n in active) != total:
            gaps.append(f"{kind}: provider counts differ from summary")
        for provider, count in active:
            yield kind, provider, count if count is not None or len(active) > 1 else total


def _record(item, provider, instance, collection):
    row = dict(item)
    row.setdefault("provider", provider)
    if instance:
        row.setdefault("_instance", instance)
    if collection == "pullRequests":
        for side in ("source", "destination"):
            branch = row.get(side)
            if isinstance(branch, dict) and branch.get("branch"):
                row.setdefault(side + "Branch", branch["branch"])
    return row


def _identity(item, instance, key, collection):
    """Local PR numbers and branch names are unique only within a repository."""
    if item.get("url") and collection != "pullRequests":
        return key
    destination = item.get("destination")
    repository = item.get("repository") or (destination.get("repository") if isinstance(destination, dict) else None)
    if isinstance(repository, dict):
        repository = repository.get("id") or repository.get("url") or repository.get("name")
    repository = item.get("repositoryId") or repository
    if isinstance(instance, dict):
        instance = instance.get("id") or instance.get("baseUrl") or instance.get("name")
    if repository and item.get("id") is not None:
        key = str(item["id"])
    elif item.get("url"):
        return key
    return str(instance), str(repository), key


def _detail(data, result, kind, provider, expected, gaps, seen):
    label = f"{provider}/{kind}"
    if data.get("errors") or data.get("errorMessages") or data.get("isLast") is False:
        gaps.append(f"{label}: incomplete response")
    groups = data.get("detail")
    if not isinstance(groups, list):
        gaps.append(f"{label}: invalid detail")
        return
    found = set()
    scoped_urls = set()
    for group in groups:
        if not isinstance(group, dict):
            gaps.append(f"{label}: invalid instance")
            continue
        instance = group.get("_instance")
        extra = {}
        for field, values in group.items():
            if field == "_instance":
                continue
            collection = _ALIASES.get(field, field)
            if collection not in _COLLECTIONS.values() or not isinstance(values, list):
                extra[field] = values
                continue
            for item in values:
                if not isinstance(item, dict):
                    gaps.append(f"{label}: invalid {field} record")
                    continue
                row = _record(item, provider, instance, collection)
                # Branch and PR responses can include each other's records.
                # Keep different repositories, providers and richer variants.
                key = str(item.get("url") or item.get("id") or item.get("name") or "")
                if collection == "pullRequests" and item.get("url"):
                    key = re.sub(r"(/(?:pull|merge_requests)/\d+)/(?:files|commits|checks|diffs|pipelines)$", r"\1",
                                 key.partition("#")[0].partition("?")[0].rstrip("/"))
                identity = _identity(item, instance, key, collection)
                matches = seen.setdefault((provider, collection, identity), [])
                # Keep the richer copy when one PR row only adds fields (e.g. URL).
                # Conflicting attributes remain available in separate raw variants.
                for saved in matches:
                    if saved == row:
                        break
                    if collection == "pullRequests" and (saved.items() <= row.items() or row.items() <= saved.items()):
                        saved.update(row)
                        break
                else:
                    matches.append(row)
                    result.setdefault(collection, []).append(row)
                # Count this response independently of overlapping detail routes.
                if collection == _COLLECTIONS[kind]:
                    found.add(identity)
                    if kind == "pullrequest" and item.get("url") and identity != key:
                        scoped_urls.add(key)
        if extra:
            result.setdefault("other", []).append(dict(provider=provider, dataType=kind,
                                                       _instance=instance, data=extra))
    found.difference_update(scoped_urls)  # URL-only copies of an already counted PR.
    # Repository totals represent commits, not the number of repositories.
    if not found or (kind in ("pullrequest", "branch", "review") and expected and len(found) < expected):
        gaps.append(f"{label}: received {len(found)}, expected {expected or 'records'}")


def _failure(exc):
    return f"HTTP {exc.status}" if isinstance(exc, JiraHTTPError) else "Jira request failed"


def development(client, issue_id, cloud, entry):
    """Keep good responses even when one integration is unavailable."""
    version = "latest" if cloud else "1.0"
    with history_reads() as reads:
        try:
            version, data = _read(client, version, "summary", issueId=issue_id)
        except ExportError as exc:
            entry.update(status="skipped", reason=_failure(exc))
            if isinstance(exc, JiraHTTPError):
                entry["http_status"] = exc.status
            return None
        summary = data.get("summary")
        if not isinstance(summary, dict) or not summary and (data.get("errors") or data.get("errorMessages")):
            entry.update(status="skipped", reason="Missing Jira development summary")
            if reads:
                client.checkpoint.forget_reads(reads)
            return None
        gaps = []
        if data.get("errors") or data.get("errorMessages") or data.get("configErrors"):
            gaps.append("Jira reported errors in development summary")
        queries = list(_queries(summary, gaps))
        if gaps and reads:
            client.checkpoint.forget_reads(reads)

    result = dict(summary=summary, repositories=[], branches=[], pullRequests=[], builds=[], deployments=[])
    seen = {}
    for kind, provider, count in queries:
        with history_reads() as reads:
            try:
                _, details = _read(client, version, "detail", issueId=issue_id,
                                   applicationType=provider, dataType=kind)
            except ExportError as exc:
                gaps.append(f"{provider}/{kind}: {_failure(exc)}")
                continue
            before = len(gaps)
            _detail(details, result, kind, provider, count, gaps, seen)
            if len(gaps) != before and reads:
                client.checkpoint.forget_reads(reads)
    if gaps:
        entry.update(status="partial", reason="; ".join(gaps))
    entry["count"] = sum(len(rows) for rows in result.values() if isinstance(rows, list))
    return result
