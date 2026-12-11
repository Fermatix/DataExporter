# Jira and Mattermost exporters

From the repository root, run one of these commands. Both tools require Make and Python 3.10+ and write ZIP files to `exports/`.

| Source | Quick export | Export with attachments | Full archive |
| --- | --- | --- | --- |
| [Jira](jira/) | `make export` | `make full` | `exports/full.zip` |
| [Mattermost](Matermost/) | `make mattermost` | `make mattermost-full` | `exports/mattermost-full.zip` |

Enter the server URL and credentials when prompted. Jira exports issues across projects; Mattermost exports messages from your joined channels. Each archive contains combined and per-project or per-channel CSV and JSONL files.

To replace a full archive, run `make full-refresh` (Jira) or `make mattermost-full-refresh` (Mattermost). A failed export leaves the previous archive in place.
