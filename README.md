# DataExporter

Requires Python 3.10+ and Make. No packages to install.

```sh
git clone https://github.com/Fermatix/DataExporter.git
cd DataExporter
```

Choose one command and follow the prompts:

| Service | Command | What you'll need |
| --- | --- | --- |
| [Jira](jira/README.md) | `make jira` | Site URL, token and email (Cloud) |
| [Mattermost](Mattermost/README.md) | `make mattermost` | Server URL and personal access token |
| [Trello](trello/README.md) | `make trello` | API key and token |
| [Confluence Cloud](confluence/README.md) | `make confluence` | Site URL, Atlassian email and API token |
| [YouTrack](youtrack/README.md) | `make youtrack` | Site URL and permanent token |
| [Figma](figma/README.md) | `make figma` | Personal access token and file links |

Full exports are the default. `make jira-full` is the same as `make jira`; all six commands support `-full`.

Open `exports/<service>.zip` and check `report.txt` for gaps. If core data is incomplete, the command fails and keeps the previous ZIP or saves a `.partial.zip` on first export. Repeat the command to resume.

```sh
make jira PREFLIGHT=1                # Check access without writing a ZIP
make jira QUICK=1                    # Skip file downloads; save jira-quick.zip
make jira REFRESH=1                  # Update the existing ZIP after checks
make jira WORKERS=4 EXPORT_DIR=out   # Use 4 workers and save to out/
make verify ARCHIVE=exports/jira.zip # Check a ZIP offline
make help                            # Show all Make options
```
