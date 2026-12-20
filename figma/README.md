# Figma

From the repository root, set `FIGMA_TOKEN` to a personal access token or enter it at the prompt. Run:

```sh
FIGMA_FILES="https://www.figma.com/design/FILEKEY/Name" make figma
# Or discover files in a team or folder, including nested folders. A team or project link
# copied from the browser works too (https://www.figma.com/files/team/ID/... or .../project/ID/...):
FIGMA_TEAMS="TEAM_ID" make figma EXPORT_DIR=exports/team
```

Open `exports/figma.zip` and check `report.json` for gaps. Under `files/<key>/`:

- `document.jsonl` contains the current REST document, with vector paths and shared plugin data when available. Library metadata, variables and dev resources have separate files.
- `history.jsonl` contains one record per version: `version` is the listing metadata and `file` is the matching REST document when accessible in full mode. Check the report for any failed revision reads.
- `comments.jsonl` and `reactions.jsonl` join on the comment's `id` and each reaction's `comment_id`.
- `png/`, `svg/` and `pdf/` contain only current renders. The corresponding manifests are `renders.jsonl`, `svg-renders.jsonl` and `pdf-renders.jsonl`. Targets include top-level objects, nested frames, components, sections, slides and nodes with export settings. `fills/` stores original image assets separately.

The personal access token needs these scopes: `file_content:read`, `file_metadata:read`, `file_comments:read`, `file_versions:read`, `library_content:read`, `folders:read`, `file_dev_resources:read`, `current_user:read` (for the start-up login check) and, on Enterprise plans, `file_variables:read`. A missing scope can block refresh if it prevents file discovery or reading a selected document. On HTTP 429 the exporter reduces concurrency and respects `Retry-After`.

On HTTP 500, batches of up to 40 nodes are split into smaller groups. If the first 13 requests all fail, the remaining nodes are marked unverified. See `renders.jsonl` for individual outcomes. PNG chunk structure and checksums are verified before saving. A second invalid download is skipped and reported.

The archive does not contain editable .fig files. For the current JSON, comments and version metadata without historical documents, renders, thumbnails or fills, run `make figma QUICK=1` (Python: `--quick`). Provide file links for drafts outside the selected teams/folders.
