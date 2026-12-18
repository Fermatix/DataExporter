# Confluence Cloud exporter

Export the Confluence data an Atlassian account can read into a ZIP containing JSONL records and attachment files. The exporter makes only GET requests and uses Python 3.10+ and the standard library. Run it from the repository root:

```sh
export CONFLUENCE_URL='https://your-site.atlassian.net/wiki'
export CONFLUENCE_EMAIL='you@example.com'
python3 confluence/confluence_exporter.py --output exports/confluence.zip
```

The shared CLI prompts for the **Atlassian API token** without echoing it. For unattended runs, provide it in `CONFLUENCE_TOKEN` through your secret manager. Authentication uses Basic auth with the email and token. A bare site URL also works: the shared CLI appends `/wiki`. For a **scoped API token**, set the URL to `https://api.atlassian.com/ex/confluence/<cloudId>/wiki`. Use the Cloud ID, not the site name. See Atlassian's [Basic auth instructions](https://developer.atlassian.com/cloud/confluence/basic-auth-for-rest-apis/) and [API token and scoped URL instructions](https://support.atlassian.com/atlassian-account/docs/manage-api-tokens-for-your-atlassian-account/).

Grant the account access to the spaces and content you intend to export. For scoped tokens, check the scopes on the individual endpoints: pages, attachments, comments, tasks and spaces have separate read scopes, and v1 search, group, settings, template and attachment-download endpoints have their own requirements. A token does not override the account's permissions. Group membership, audit records, space settings and permissions may require additional privileges; audit history is limited by the site's retention policy.

| Option | Effect |
| --- | --- |
| `--url URL` | Override `CONFLUENCE_URL`. |
| `--output PATH`, `--overwrite` | Choose the ZIP path and explicitly permit replacement. |
| `--workers N` | Read independent content records concurrently. Use `1` for sequential reads. |
| `--skip-binaries` | Keep attachment metadata and version history, but omit attachment bytes and space icons. |
| `--custom-content-type KEY` | Enumerate a known app content type directly, even if search missed it. Repeat for additional keys. |

**Reading the archive.** Start with `report.txt` and `report.json`. Check individual resource outcomes: a successful run can have missing resources or a collection that stopped partway through pagination. JSONL files contain the API records with nested fields intact; each line is one record, without the pagination envelope. Indexes and detail files intentionally overlap. Join on Confluence IDs rather than names. For example, find a page in `spaces/<space-id>/pages.jsonl`, read its body in `pages/<page-id>/detail.jsonl`, then follow an ID from its `inline-comments.jsonl` to `inline-comments/<comment-id>/children.jsonl`.

| Archive location | Contents |
| --- | --- |
| `inventory/`, `site/` | Current and archived spaces; visible pages, blog posts, attachments, footer and inline comments, tasks (including blank tasks), labels, other indexed content; groups, audit records and retention settings, current user, site settings, templates, the user's custom content states, and role definitions where enabled. |
| `spaces/<id>/`, `groups/<id>/` | Space descriptions and available icons, page/blog indexes, labels, properties, direct permission assignments, applicable role assignments, operations, settings, suggested states, and space templates/blueprints. Group files contain the visible members. |
| `pages/<id>/`, `blogposts/<id>/`, `custom-content/<id>/` | Detail and available storage-format body (raw for apps that use it), version records and details, properties, labels, allowed operations, attachment and comment indexes. Pages and blogs also have likes, direct permissions, restriction state and published content state. |
| `footer-comments/<id>/`, `inline-comments/<id>/` | Comment bodies, parent/child relationships, replies at every discovered depth, version history, properties, operations and likes. Inline comment detail retains returned anchor and resolution fields. |
| `attachments/<id>/` | Raw metadata, labels, properties, operations, footer comments and version history. Files are stored under `files/<version>/<safe-name>`. The original title remains in JSON, including when it cannot be used as a filename. |
| `folders/`, `whiteboards/`, `embeds/`, `databases/` | Discoverable hierarchy, detail records, properties and operations. Databases include available fields, views and entries. |

For a historical text body, read the nested body in `versions.jsonl`. When the list omits the body, the exporter requests that version explicitly and writes `versions/<number>/content.jsonl`. The fallback must return the requested object ID, version number and body; otherwise the report records a gap. Each object's report group counts visible versions and, for text objects, saved version bodies. The source group identifies the site and reports its cloud ID, edition and commit hash when system information is accessible. Version metadata is in `versions/<number>/detail.jsonl`. For attachments the exporter requests each visible version separately; it never substitutes the current binary for a missing historical version. A binary available only through a current, unversioned link goes under `files/current-observed/`. The shared client streams files and follows public HTTPS CDN redirects without forwarding Atlassian credentials.

**Coverage limits.** This is a live read, not a transactional snapshot or a restorable Confluence site backup. Private drafts, trash, deleted/purged content, hidden spaces, inaccessible history and the full organization user directory are outside the inventory. Account IDs may remain unresolved. Search indexing and concurrent edits can change which objects are found. Named app types and visible tree/reply edges supplement discovery, but cannot reveal inaccessible objects. The exporter uses the API's storage or raw body; it does not render macros, copy linked websites, capture a whiteboard canvas, or reconstruct third-party app state. Properties and permissions represent what their endpoints return at read time, not historical permissions or a calculation of effective access. External media embedded in a body is retained as a reference. Binaries without an accessible download route may be missing; compare the attachment inventory and report before relying on the archive. Atlassian retired the legacy `/wiki/download/attachments` route for API-token access in November 2025; a binary reachable only that way is recorded as a gap with HTTP 410. The exporter checks the login first (`rest/api/user/current`), accepts a page URL copied from the browser by cutting it back to `/wiki`, and waits for Atlassian's `Retry-After` instead of recording rate-limited reads as gaps.

**API references.** Request paths and parameters were checked against Atlassian's [Confluence Cloud v2 OpenAPI definition](https://dac-static.atlassian.com/cloud/confluence/openapi-v2.v3.json) and [v1 OpenAPI definition](https://dac-static.atlassian.com/cloud/confluence/swagger.v3.json). The exporter follows JSON `_links.next` cursors and v1 offset pagination. See [v2 pagination](https://developer.atlassian.com/cloud/confluence/rest/v2/intro/), [versions](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-version/), [comments](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-comment/), [CQL content types](https://developer.atlassian.com/cloud/confluence/cql-fields/#type) and the [v1 attachment download endpoint](https://developer.atlassian.com/cloud/confluence/rest/v1/api-group-content---attachments/).

For development, local fixture tests live under the git-ignored `confluence/tests/`. If present, run `python3 -m unittest discover -s confluence/tests -v` from the repository root. They use the shared archive writer and do not require credentials or contact a tenant.
