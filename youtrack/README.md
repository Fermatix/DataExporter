# YouTrack exporter

Export the data visible to a YouTrack account into a ZIP containing JSON Lines and original attachment files. The exporter uses Python 3.10+ and the standard library. It makes GET requests to the official YouTrack REST API and uses the repository's [shared exporter](../shared/service_export.py) for authentication, transport, and archive writing.

## Run

Create a permanent token in your YouTrack profile with the **YouTrack** service scope. Its permissions are those of its owner. Choose an account that can read the projects, private issues, comments, articles, and work items you intend to export. Access to users, memberships, role assignments, and administration settings can require additional permissions.

From the repository root:

```sh
export YOUTRACK_URL='https://example.youtrack.cloud'
# Set YOUTRACK_TOKEN in the environment, or enter it at the interactive prompt.
make youtrack
# Or skip attachment files and keep metadata, comments and history:
make youtrack QUICK=1  # exports/youtrack-quick.zip
```

For a server under a context path, set the site URL to e.g. `https://tracker.example.org/youtrack`. **Do not append `/api`.** The shared CLI sends `YOUTRACK_TOKEN` as a Bearer token. Use `--url` to override the site URL and `--overwrite` to replace an archive. Unattended runs need both settings. The installed version must serve `<site>/api/openapi.json`; this lets the exporter select fields and resources advertised by that server.

## What is in the ZIP?

API records retain their nested data and type discriminators. The exporter requests explicit fields from the installation's schema. Grouped histories and reactions add IDs for joining records.

| Path or group | Contents |
| --- | --- |
| `issues.jsonl`, `issues/<id>/` | Issues, text and descriptions, visible voters/watchers, visibility, custom field values, comments and reactions, links and their paginated target IDs, sprint membership, tags, time tracking and work items, VCS changes and attachments. Issue history is grouped by project. |
| `articles.jsonl`, `articles/<id>/` | Knowledge base content, parent and child relationships, comments and reactions, tags, and attachments. `articles/activities.jsonl` contains the global activity feed filtered to the documented article tag and comment attachment categories. Each `articles/<id>/observation.jsonl` contains the text and title seen in this run, server update time and editor when returned, and a SHA-256 of the UTF-8 body. It is an export observation, not a server-supplied revision. See `history.jsonl` for historical text. Compare articles by source URL and stable ID. The report identifies the installation and its advertised OpenAPI version (not a server build number). |
| `projects.jsonl`, `projects/<id>/`, `admin/customFieldSettings/`, `admin/timeTrackingSettings*` | Projects, teams and memberships, project field instances, defaults, field types, build/enum/owned/state/user/version bundles and their members, time tracking configuration and work item types. |
| `agiles*`, `issueLinkTypes.jsonl`, `tags.jsonl`, `savedQueries.jsonl` | Boards and their configuration, sprints, link types, tags and saved search definitions. |
| `users.jsonl`, `groups*`, `roles.jsonl`, `assignedRoles.jsonl`, `permissions.jsonl` | Directory entries merged with observed identities by ID, group memberships, roles and grants. No separate current-account profile, per-user settings, tags or queries are requested. Shared tag and saved-query lists are retained as returned. |
| `admin/organizations.jsonl`, `admin/globalSettings/` | Organizations and visible appearance, locale, notification, REST, and system settings. |
| `report.json`, `report.txt` | Counts, read outcomes, partial or unavailable resources, notes for missing files, API version, and endpoint templates the server did not advertise. |

**Article revisions:** `articles/<id>/history.jsonl` contains server events from the per-article `activitiesPage` feed used by the editor's version history. For `ArticleDescriptionCategory`, `removed` and `added` hold the Markdown before and after the edit; for `ArticleSummaryCategory` they hold titles. Creation events can have no text. Each event retains its ID, timestamp and returned author. These are field changes, not numbered whole-article snapshots. The route is not listed in every installation's OpenAPI. A denied or unsupported read is recorded in the report; a failure on a later page keeps the events already read.

**Issue history:** `projects/<id>/history.jsonl` contains one `{issue_id, activity}` row per visible event. Issues without a known project use `issues/unassigned/history.jsonl`. Full mode also includes `issues/activities.jsonl` when available; events can overlap, so deduplicate by activity ID. Project settings and issue/article membership are under `projects/<id>/`. `workItems.jsonl` lists visible work items.

Comments on an issue or article share a single `reactions.jsonl` in that object's directory. Match `comment_id` to `id` in `comments.jsonl`.

For example, join an issue in `issues.jsonl` to `issues/<id>/comments.jsonl` using its database `id`, not the display key `idReadable`. Attachments are stored in the issue or article's `files/<attachment-id>/<safe-name>` directory. Metadata retains the original name and URL. Files referenced only by comments are also downloaded; repeated references within one parent reuse the same binary. A byte count differing from the attachment metadata fails the export. Same-site downloads use the shared authenticated client; an explicit external HTTPS URL or a redirect to a public HTTPS CDN is fetched without the YouTrack token. Treat the archive as sensitive: records can include private text, email addresses, and signed URLs.

If a download returns HTTP 500, 502, 503 or 504, another link for the same attachment in the issue, article or comments can still succeed. The archive reports a gap if all available links fail.

## Reading the coverage report

- Collections use `$skip` and `$top` until an empty response, including when a server returns short pages. Activity feeds instead follow `afterCursor` while `hasAfter` is true. Independent parent reads can run concurrently. This is a live export: changing records can move between pages, and the API does not expose a count of hidden items. A repeated collection ID or a stuck history cursor fails the run.
- A successful ZIP can contain gaps. Check `report.json` for individual read outcomes, including partial collections, inaccessible files, and missing endpoints. An empty successful page does not prove that the account could see every object. If a server fails to read the documented project `startingNumber` field, the exporter retries the page without it and notes the omission.
- The exporter pages child collections separately where the API provides a route. Relationships are represented by IDs or short references; it does not recursively copy entire object graphs. Collections available only as embedded fields (for example watchers or board settings) are limited to what YouTrack returns. Custom values and activity payloads have explicit projections for their different object types. History contains visible events in the requested categories, not a reconstruction of every past object state or every future category.
- Attachment bytes come from the API-provided download URL. Removed, hidden, or unavailable files may have metadata only. Thumbnails, avatars, links in Markdown, and external VCS content are not crawled. Inline base64 duplicates, license keys, and SSL key material are excluded from field selections.
- This is not a restorable YouTrack database backup. It does not retrieve server backups, Hub-only administration data, credentials, workflow source, apps, dashboards, mailboxes, or drafts/deleted content not exposed by the listed API resources. Saved search definitions are exported without running every search. An older installation without the OpenAPI description cannot run this exporter.

## JetBrains API references

- [Review article version history](https://www.jetbrains.com/help/youtrack/server/review-version-history.html) and [JetBrains issue showing the editor history request](https://youtrack.jetbrains.com/issue/JT-69948). The exporter was checked against public article history on the JetBrains tracker; other installations can differ.

- [REST API reference and installation-specific OpenAPI specification](https://www.jetbrains.com/help/youtrack/devportal/youtrack-openapi-specification.html)
- [Permanent token authentication](https://www.jetbrains.com/help/youtrack/devportal/authentication-with-permanent-token.html) and [field selection](https://www.jetbrains.com/help/youtrack/devportal/api-fields-syntax.html)
- [General pagination](https://www.jetbrains.com/help/youtrack/devportal/api-concept-pagination.html), [activity cursors](https://www.jetbrains.com/help/youtrack/devportal/operations-api-activitiesPage.html), and [activity categories](https://www.jetbrains.com/help/youtrack/devportal/api-entity-ActivityCategory.html)
- [Issue resources](https://www.jetbrains.com/help/youtrack/devportal/resource-api-issues.html), [article resources](https://www.jetbrains.com/help/youtrack/devportal/resource-api-articles.html), and [issue attachment attributes](https://www.jetbrains.com/help/youtrack/devportal/api-entity-IssueAttachment.html)
