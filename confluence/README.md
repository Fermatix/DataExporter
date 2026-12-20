# Confluence Cloud

From the [repository root](../README.md):

```sh
make confluence            # Full export → exports/confluence.zip
make confluence QUICK=1    # Keep page history, skip file downloads
make confluence REFRESH=1  # Update the existing ZIP
```

Enter your site URL, Atlassian email and API token, or set `CONFLUENCE_URL`, `CONFLUENCE_EMAIL` and `CONFLUENCE_TOKEN`.

Site URL: `https://your-site.atlassian.net/wiki`. For scoped tokens, use `https://api.atlassian.com/ex/confluence/<cloudId>/wiki`.
