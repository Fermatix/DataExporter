# Figma

From the repository root, set `FIGMA_TOKEN` to a personal access token or enter it at the prompt. Run:

```sh
FIGMA_FILES="https://www.figma.com/design/FILEKEY/Name" make figma-full
# Or discover files in a team or folder, including nested folders:
FIGMA_TEAMS="TEAM_ID" make figma-full-refresh
```

Open `exports/figma.zip`. Each file has JSONL for the complete current REST document (including vector paths and shared plugin data), available versions and historical documents, comments/reactions, library metadata, variables and dev resources. PNGs at 1x cover top-level objects, nested frames/components/sections/slides and nodes with export settings. Image fills are separate original binary assets. See `report.json` for permissions, rate limits and file counts.

The archive does not contain editable .fig files. To keep version metadata without downloading historical documents, pass `--skip-version-documents` to the Python CLI. Provide file links for drafts outside the selected teams/folders.
