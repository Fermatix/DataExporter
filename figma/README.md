# Figma

From the repository root, set `FIGMA_TOKEN` to a personal access token or enter it at the prompt. Run:

```sh
FIGMA_FILES="https://www.figma.com/design/FILEKEY/Name" make figma
# Or discover files in a team or folder, including nested folders. A team or project link
# copied from the browser works too (https://www.figma.com/files/team/ID/... or .../project/ID/...):
FIGMA_TEAMS="TEAM_ID" make figma EXPORT_DIR=exports/team
```

Open `exports/figma.zip`. Each file has JSONL for the complete current REST document (including vector paths and shared plugin data), available versions and historical documents, comments/reactions, library metadata, variables and dev resources. PNGs at 1x cover top-level objects, nested frames/components/sections/slides and nodes with export settings. Full mode also renders current targets in SVG and PDF (`svg-renders.jsonl`, `pdf-renders.jsonl`) and retrieves PNGs for prior document versions under `versions/<id>/png/`. If the version matches the current document, use its existing `png/` directory. More versions mean more render requests and potentially longer rate-limit waits. Image fills are separate original binary assets. See `report.json` for permissions, rate limits and file counts.

The personal access token needs these scopes: `file_content:read`, `file_metadata:read`, `file_comments:read`, `file_versions:read`, `library_content:read`, `folders:read`, `file_dev_resources:read`, `current_user:read` (for the start-up login check) and, on Enterprise plans, `file_variables:read`. A missing scope can block refresh if it prevents file discovery or reading a selected document. On HTTP 429 the exporter reduces concurrency and respects `Retry-After`.

On HTTP 500, batches of up to 40 nodes are split into smaller groups. If the first 13 requests all fail, the remaining nodes are marked unverified. See `renders.jsonl` for individual outcomes. PNG chunk structure and checksums are verified before saving. A second invalid download is skipped and reported.

The archive does not contain editable .fig files. For the current JSON, comments and version metadata without historical documents, renders, thumbnails or fills, run `make figma QUICK=1` (Python: `--quick`). Provide file links for drafts outside the selected teams/folders.
