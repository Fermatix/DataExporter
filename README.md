# DataExporter

Python 3.10+ and Make. No third-party packages.

```sh
git clone https://github.com/Fermatix/DataExporter.git
cd DataExporter
make help
```

Run one command and enter credentials at the prompts, or set the variables below. **Make and Python both default to a full ZIP.**

| Command | Archive in `exports/` | Environment |
| --- | --- | --- |
| [make jira](jira/) | `jira.zip` | `JIRA_URL`, `JIRA_TOKEN`, `JIRA_EMAIL` for Basic auth |
| [make mattermost](Mattermost/) | `mattermost.zip` | `MATTERMOST_URL`, `MATTERMOST_TOKEN` |
| [make trello](trello/) | `trello.zip` | `TRELLO_KEY`, `TRELLO_TOKEN` |
| [make confluence](confluence/) | `confluence.zip` | `CONFLUENCE_URL`, `CONFLUENCE_EMAIL`, `CONFLUENCE_TOKEN` |
| [make youtrack](youtrack/) | `youtrack.zip` | `YOUTRACK_URL`, `YOUTRACK_TOKEN` |
| [make figma](figma/) | `figma.zip` | `FIGMA_TOKEN` and `FIGMA_FILES`, `FIGMA_TEAMS` or `FIGMA_FOLDERS` |

```sh
make jira PROJECT=TEAM               # jira-TEAM.zip
make jira QUICK=1                    # jira-quick.zip
make mattermost QUICK=1              # mattermost-quick.zip
make confluence REFRESH=1 WORKERS=4  # Replace the archive on success
python3 jira/jira_exporter.py --help # Service options
make test                            # Local tests, if installed
```

**Quick mode.** Add `QUICK=1` to any command (Python: `--quick`). Saves `<name>-quick.zip` without file downloads. Jira skips extended details and inventory. Mattermost reads joined channels only. Figma skips renders and historical document bodies but keeps version metadata. Trello, Confluence and YouTrack keep available history.

**Output.** Set `EXPORT_DIR` for the directory or pass `--output PATH.zip` to Python. Jira project and JQL exports have separate names. Before upgrading, rename any old quick `mattermost.zip` to `mattermost-quick.zip` if you want to keep it. The new `mattermost.zip` is full.

**Refresh.** `REFRESH=1` (Python: `--overwrite`) replaces a ZIP only for the same service, server, account (when available), mode and selection. Check `report.json` → `selection` for the saved filters. For a different selection or an older ZIP without this marker, move the ZIP first or use a new directory, e.g. `make figma EXPORT_DIR=exports/new`.

A failed core read or ID check keeps the previous ZIP intact. When Confluence or YouTrack reports a gap in article history, refresh also checks that previously saved revisions for that article are still present. Other optional gaps, such as a private attachment, can still result in a partial replacement. A successful empty list is accepted; hidden objects cannot be detected.

A new refresh reads the inventory again. With the same credentials and filters, files can come from the previous ZIP if the server confirms the same strong ETag at the same URL. Changed links, missing validators and older ZIPs require a fresh download.

**Network.** Optional environment variables: `EXPORT_TIMEOUT` in seconds (default 60, Mattermost 30), `EXPORT_RETRIES` after the first attempt (0–20; default 2, Jira 4).

Open **report.txt** for a summary. All six **report.json** files use schema v2: `source`, `mode`, `counts`, `groups`, `checks`, `gaps`, `not_verified` and `outcome` (`complete`, `partial`, `unverified` or `interrupted`). `unverified` means there was no independent ID check.

All sources include JSONL. Jira and Mattermost also include CSV, combined and split by project or channel. For linked Jira knowledge bases run the Confluence Cloud export too. YouTrack article changes are in `articles/<id>/revisions.jsonl`. Figma includes PNG and JSONL, not editable .fig files.

**Progress.** The terminal shows objects, average speed, downloaded GB and ETA for the current phase when its size is known. Estimates can change as new work is discovered. All exporters start with up to 8 simultaneous requests (`WORKERS=1..8`), reduce concurrency on HTTP 429 and gradually recover.

**Gaps.** Invalid pages are evicted from the resume cache. The exporter makes one recovery pass for malformed collections, reusing unrelated completed reads. Temporary failures get a separate retry when rate limits allow it. For denied resources, restore access and run again with `REFRESH=1`.

**Interrupted?** Press Ctrl+C once and wait for the command to exit. Repeat the same command with the same credentials, filters and output path. You can change `WORKERS`. For example, if `make mattermost REFRESH=1` stops, repeat `make mattermost REFRESH=1`. Saved API responses expire after 24 hours; older files require server confirmation. Successful runs remove their temporary data.
