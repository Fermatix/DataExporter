# Jira exporter

1. From the repository root, run `make jira-full`. Enter your Jira HTTPS URL. For Cloud use your email and API token; for Server / Data Center with a personal access token, leave the login blank and enter the token.
2. Open `exports/full.zip`. Read `report.txt`, then open `issues.csv` in Excel or read `issues.jsonl` for all issue fields returned by search. Look under `projects/` for the same formats per project, including empty projects. In JSONL, each downloaded attachment has an `archivePath`.
3. To replace the archive, run `make full-refresh`. Full mode processes up to eight issues concurrently. Quick mode reads up to eight projects concurrently when exporting all projects; set `WORKERS=1` for serial reads or choose up to 8. For issues only, use `make export` or `make refresh` (`exports/issues.zip`). Run `make help` for filters and other options.

Full mode downloads visible comment, worklog and change-history pages and attachment files. Under `inventory/` it also attempts site catalogs, archived project metadata, filters, dashboards, boards and sprints; project roles, versions, components and field metadata; issue properties, remote links, watchers and votes. A project or JQL filter limits the inventory scope.

The full report compares saved issue IDs with a second search and attachment sizes with Jira metadata. Access denials and unsupported collections are listed in `report.json`. Jira may hide objects without reporting them. Full mode also tries an issue search for each archived project it discovers. Jira can exclude archived issues even when both searches agree. Neither mode is a snapshot or a backup of Jira configuration, app data or Assets.
