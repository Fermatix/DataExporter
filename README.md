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

**Network.** Optional environment variables: `EXPORT_TIMEOUT` in seconds (default 60, Mattermost 30), `EXPORT_RETRIES` after the first attempt (0–20; default 2, Jira 4).

Open **report.txt** for counts, checks and gaps, then **report.json** for details. All sources include JSONL. Jira and Mattermost also include CSV, combined and split by project or channel. For linked Jira knowledge bases run the Confluence Cloud export too. YouTrack article changes are in `articles/<id>/revisions.jsonl`. Figma includes PNG and JSONL, not editable .fig files.

**Progress.** The terminal shows objects, average speed, downloaded GB and ETA for the current phase when its size is known. Estimates can change as new work is discovered. All exporters start with up to 8 simultaneous requests (`WORKERS=1..8`), reduce concurrency on HTTP 429 and gradually recover.

**Interrupted?** Repeat the same command with the same credentials, filters and output path. You can change `WORKERS`. For example, if `make mattermost REFRESH=1` stops, repeat `make mattermost REFRESH=1`.