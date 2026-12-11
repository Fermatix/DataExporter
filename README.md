# DataExporter: Jira and Mattermost

Requires Python 3.10+ and Make. Clone the repo, then run either exporter:

```sh
git clone https://github.com/Fermatix/DataExporter.git
cd DataExporter
make jira-full        # Jira → exports/full.zip
make mattermost-full  # Mattermost → exports/mattermost-full.zip
```

Enter your server URL and credentials when prompted. Unzip the result and read **report.txt** first: it lists projects or channels, counts, checks and gaps. **report.json** gives individual results. CSV is for Excel; JSONL keeps structured data. Both formats are included together, combined and split by project or channel.

| Task | Jira | Mattermost |
| --- | --- | --- |
| Quick export (no file downloads) | `make export` | `make mattermost` |
| Replace an existing full archive | `make full-refresh` | `make mattermost-full-refresh` |
| Run sequentially | `make jira-full WORKERS=1` | `make mattermost-full WORKERS=1` |

The default is 8 workers (range 1–8). A fatal error leaves the previous archive intact. A **successful** export can still have permission gaps or changes between reads; check the report before replacing your backup. See [Jira](jira/) and [Mattermost](Matermost/) for scope and limits.
