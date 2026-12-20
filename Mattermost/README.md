# Mattermost

From the [repository root](../README.md):

```sh
make mattermost            # Full export → exports/mattermost.zip
make mattermost QUICK=1    # Joined channels only, no file downloads
make mattermost REFRESH=1  # Update the existing ZIP
```

Enter your server URL and personal access token, or set `MATTERMOST_URL` and `MATTERMOST_TOKEN`.

Open `messages.csv` for messages and `calls.jsonl` for calls and recording links.
