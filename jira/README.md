# Jira

From the [repository root](../README.md):

```sh
make jira               # All accessible projects → exports/jira.zip
make jira PROJECT=TEAM  # One project → exports/jira-TEAM.zip
make jira QUICK=1       # Skip file downloads and extended history
make jira REFRESH=1     # Update exports/jira.zip
```

Enter your Jira URL. For Cloud, enter your email and API token. For Server or Data Center with a personal access token, leave the login blank.

Environment: `JIRA_URL`, `JIRA_EMAIL`, `JIRA_TOKEN`. For scoped Cloud tokens, also set `JIRA_CLOUD_ID`.

Full exports save Jira Development data in `projects/<KEY>/issue-details.jsonl` when available.

## Optional: linked GitLab/GitHub discussions and code diffs

Set either or both tokens before running a full export. Use the site URL only for self-hosted servers.

```sh
export JIRA_GITLAB_TOKEN='...'  # read_api
# export JIRA_GITLAB_URL=https://gitlab.example.com
export JIRA_GITHUB_TOKEN='...'  # Selected repositories: Pull requests (read)
# export JIRA_GITHUB_URL=https://github.example.com
make jira                       # REFRESH=1 to update an existing ZIP
```

The exporter follows Jira Development and remote links. A shared MR/PR is saved once with all linked issue keys. The diff covers the current changes; earlier pushes, deleted comments and binary contents are excluded.

## Full archive layout

```text
jira.zip
├── issues.csv                        ← All issues for spreadsheets
├── issues.jsonl                      ← Issues, comments and worklogs
├── projects.jsonl                    ← Active projects
├── archived-projects.jsonl           ← Archived projects
├── projects/TEAM/
│   ├── issues.csv                    ← Project spreadsheet
│   ├── issues.jsonl                  ← Project issues
│   ├── history.jsonl                 ← Issue changelogs
│   ├── issue-details.jsonl           ← Watchers, votes, links, service requests and Jira Development
│   ├── details.json                  ← Project settings
│   └── …                             ← Components, versions, roles, fields and boards
├── development/                      ← Optional GitLab/GitHub data
│   ├── pull-requests.jsonl           ← Issue keys, discussions, reviews and diff paths
│   └── diffs/
│       ├── gitlab/backend-42-<hash>.diff  ← GitLab MR !42
│       └── github/web-15-<hash>.diff      ← GitHub PR #15
├── attachments/                      ← Issue attachments
├── boards/                           ← Board configurations and sprints
├── sprints/                          ← Sprint details and issues
├── dashboards/                       ← Dashboards and gadgets
├── filters/                          ← Board filters
├── site/                             ← Site settings, catalogs and audit log
├── service/                          ← Jira Service Management and Assets
├── users.jsonl                       ← Jira users
├── files.jsonl                       ← Attachment and diff paths
├── report.txt                        ← Export summary
└── report.json                       ← Counts, checks and missing data
```
