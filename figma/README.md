# Figma

From the repository root, set `FIGMA_TOKEN` to a personal access token or enter it at the prompt. Run:

```sh
FIGMA_FILES="https://www.figma.com/design/FILEKEY/Name" make figma-full
# Or discover files in a team or folder, including nested folders. A team or project link
# copied from the browser works too (https://www.figma.com/files/team/ID/... or .../project/ID/...):
FIGMA_TEAMS="TEAM_ID" make figma-full-refresh
```

Open `exports/figma.zip`. Each file has JSONL for the complete current REST document (including vector paths and shared plugin data), available versions and historical documents, comments/reactions, library metadata, variables and dev resources. PNGs at 1x cover top-level objects, nested frames/components/sections/slides and nodes with export settings. Image fills are separate original binary assets. See `report.json` for permissions, rate limits and file counts.

The personal access token needs these scopes: `file_content:read`, `file_metadata:read`, `file_comments:read`, `file_versions:read`, `library_content:read`, `folders:read`, `file_dev_resources:read`, `current_user:read` (for the start-up login check) and, on Enterprise plans, `file_variables:read`. A missing scope is recorded as a gap, not a failure. Figma allows only 10 to 20 file and image reads per minute depending on the plan, so two files are read in parallel by default and the exporter waits for the server's `Retry-After` before continuing; nodes Figma cannot render (HTTP 500) are listed in `renders.jsonl` with an error instead of stopping the export.

The archive does not contain editable .fig files. To keep version metadata without downloading historical documents, pass `--skip-version-documents` to the Python CLI. Provide file links for drafts outside the selected teams/folders.
