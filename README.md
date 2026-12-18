# DataExporter

Requires Python 3.10+ and Make. Clone the repo, then run the exporter you need:

```sh
git clone https://github.com/Fermatix/DataExporter.git
cd DataExporter
make jira-full        # Jira → exports/full.zip
make mattermost-full  # Mattermost → exports/mattermost-full.zip
```

Enter your server URL and credentials when prompted. Unzip the result and read **report.txt** first: it lists projects or channels, counts, checks and gaps. **report.json** gives individual results. CSV is for Excel; JSONL keeps structured data. Jira and Mattermost include both formats, combined and split by project or channel. The other exporters use JSONL plus original binary assets where available.

| Task | Jira | Mattermost |
| --- | --- | --- |
| Quick export (no file downloads) | `make export` | `make mattermost` |
| Replace an existing full archive | `make full-refresh` | `make mattermost-full-refresh` |
| Run sequentially | `make jira-full WORKERS=1` | `make mattermost-full WORKERS=1` |

The default is 8 workers (range 1–8). A fatal error leaves the previous archive intact. A **successful** export can still have permission gaps or changes between reads; check the report before replacing your backup. See [Jira](jira/) and [Mattermost](Matermost/) for scope and limits.

| Additional service | Full export | Input |
| --- | --- | --- |
| [Trello](trello/) | `make trello-full` | `TRELLO_KEY`, `TRELLO_TOKEN` |
| [Confluence Cloud](confluence/) | `make confluence-full` | `CONFLUENCE_URL`, `CONFLUENCE_EMAIL`, `CONFLUENCE_TOKEN` |
| [YouTrack](youtrack/) | `make youtrack-full` | `YOUTRACK_URL`, `YOUTRACK_TOKEN` |
| [Figma](figma/) | `make figma-full` | `FIGMA_TOKEN` and file URLs (`FIGMA_FILES`), team IDs (`FIGMA_TEAMS`) or folder IDs (`FIGMA_FOLDERS`) |

Archives are written to `exports/<service>.zip`. Add `-refresh` to a full target to replace its archive, e.g. `make figma-full-refresh`. Credentials can also be entered at prompts. Read `report.txt` for gaps and `report.json` for per-resource counts. Figma includes PNGs and JSONL automatically. Editable .fig files are not included. See [Figma setup](figma/).

For a linked Jira Service Management knowledge base, run the **Confluence Cloud** exporter on the site that hosts the pages.
Confluence exports visible server revisions. **YouTrack** exports visible article title and body changes in `articles/<id>/revisions.jsonl`.
