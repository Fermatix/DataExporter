# Jira Exporter

Export issues from all Jira Cloud, Server, or Data Center projects your account can access. Requires Python 3.10+ and Make.

1. From the project directory, run `make full` to include attachments, change history, comments, and worklogs.
2. Enter your Jira HTTPS URL. For Jira Cloud, enter your email and API token. For Server or Data Center with a personal access token, leave the login blank and enter the token.
3. Unzip `exports/full.zip`. Open `issues.csv` in Excel, or read `issues.jsonl` for issue details. The `projects/` directory contains the same exports split by project. Each attachment's `archivePath` in JSONL points to its file under `attachments/`.

To update the archive, run `make full-refresh`. If the export fails, the previous archive stays intact. For a faster export without the extra downloads, run `make export` (`exports/issues.zip`); use `make refresh` to update it. Run `make help` for CLI options.
