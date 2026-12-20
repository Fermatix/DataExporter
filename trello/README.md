# Trello exporter

Export Trello boards and workspaces visible to one member into a ZIP containing raw JSONL records and downloadable files. Requires Python 3.10+ and the repository's [shared exporter](../shared/service_export.py). No dependencies to install.

## Run

Get a Trello API key from the **Trello Auth** tab in your [Power-Up administration](https://trello.com/apps/admin), then authorize a user token for the same key with `scope=read`. The [authorization guide](https://developer.atlassian.com/cloud/trello/guides/rest-api/authorization/) has a one-day token example. Write and account scopes are unnecessary. Read scope alone does not grant access to the member's email address.

From the repository root:

```sh
make trello
# Or, to keep metadata but skip binary downloads:
make trello QUICK=1  # exports/trello-quick.zip
```

The shared CLI prompts for the key and token in a terminal; for automation supply **`TRELLO_KEY`** and **`TRELLO_TOKEN`** in the environment. The API base is fixed at **`https://api.trello.com`**, without `/1`. The exporter adds the version prefix. All API requests are GETs, with credentials in the OAuth Authorization header. Cross-origin file redirects use the shared public HTTPS downloader without credentials.

The default output is `exports/trello.zip`. Use `--overwrite` to replace it. Boards and their cards share one worker pool, so a single large board can use all workers. Both Make and Python default to eight workers; set `WORKERS=3 make trello` to reduce concurrency. Trello limits each token to 100 requests per 10 seconds. Large accounts can take time: each card has a detail read and a separate history feed. Check `report.txt` and `report.json` for inaccessible or partial resources and file counts. Check the report **notes** as well as resource outcomes: a supplementary endpoint that rejects its parameters or a download the transport rejects is named there.

## Archive contents

| Directory | Contents |
| --- | --- |
| `boards.jsonl`, `workspaces.jsonl` | Boards and workspaces discovered through membership and workspace listings, including closed boards. |
| `workspaces/<id>/` | Workspace record, boards, members, memberships, tags, Power-Up data, export metadata and workspace actions in `history.jsonl`. |
| `boards/<id>/` | Board settings, lists, members, memberships, labels, custom fields, checklists with items, Power-Ups, cards, history and attachments. |
| `boards/<id>/cards.jsonl` | One row per card, including returned attachment metadata, votes, members, stickers, check-item states, custom field values and Power-Up data. Detail reads supplement listing fields; `_listed` retains conflicting earlier values. |
| `boards/<id>/history.jsonl` | Board and card actions merged by action ID. Find comments by `type == "commentCard"` and read `data.text`. Join via `data.card.id` or `card_id`. |
| `boards/<id>/attachments/<card-id>/<attachment-id>/` | Uploaded file or an accessible external attachment. Original filenames remain in the card metadata. |

## Coverage and limits

- Cards and action feeds use the last ID as the next `before` cursor. Cards explicitly request descending ID order. The exporter follows short pages too, removes overlapping IDs and rejects a stuck cursor. Other collections use the documented list call. The board label endpoint supports a maximum of 1,000 labels and no documented cursor; hitting that ceiling generates a report note.
- The token is used for discovery and access. Personal settings, assets, notifications and the member activity feed are skipped. Actions referenced only by a personal notification are therefore not discovered.
- Trello omits some action types (including `updateComment`) from nested feeds. Comments and checklists reflect what Trello still returns; this is neither a complete change log nor a mechanism for recovering deleted objects, old comment text or previous file versions. Objects can move or disappear between reads. No point-in-time snapshot or restore is provided.
- Only workspaces and boards discovered from the member or those workspaces are traversed. Hidden boards, Enterprise administration/audit data, credentials, webhooks, third-party Power-Up storage, automation rules and billing history are outside this export. Plan and role restrictions affect results.
- Boards include available Power-Up metadata (`plugins.jsonl`, `boardPlugins.jsonl`) alongside board and card plugin data. Trello uploads use the authenticated attachment route. Full mode also attempts public HTTPS attachments without credentials, under `attachments/<card-id>/<attachment-id>/external`. Links requiring login or returning an HTML page can remain metadata-only; see the gaps report. Preview variants, member avatars, stock backgrounds and existing workspace export ZIPs are not downloaded.
- A rejected optional request does not discard other resources. A failed detailed card request falls back to the attachment list. Trello answers HTTP 401 both for bad credentials and for boards or workspaces this account cannot read, so after the identity check passes a 401 on a board is recorded as a gap, not a failure. A failed identity check, malformed records or a non-advancing cursor fails the run; the error names the request URL and Trello's short message such as `invalid token` or `unauthorized permission requested`. Review gaps before treating an archive as complete.

API references: [REST endpoint index](https://developer.atlassian.com/cloud/trello/rest/), [nested resources](https://developer.atlassian.com/cloud/trello/guides/rest-api/nested-resources/), [pagination](https://developer.atlassian.com/cloud/trello/guides/rest-api/api-introduction/), [action types and exclusions](https://developer.atlassian.com/cloud/trello/guides/rest-api/action-types/), and [Trello's authenticated attachment download guidance](https://community.developer.atlassian.com/t/update-authenticated-access-to-s3/43681).

Run local tests, when present, with `python3 -m unittest discover -s trello/tests -v`. The repository ignores that directory.
