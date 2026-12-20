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
