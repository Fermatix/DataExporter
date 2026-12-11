# Mattermost exporter

1. From the repository root, run `make mattermost` for messages or `make mattermost-full` to include uploaded files.
2. Enter the HTTPS URL of your Mattermost server and your personal access token. For unattended runs, set `MATTERMOST_URL` and `MATTERMOST_TOKEN`.
3. Unzip `exports/mattermost.zip` or `exports/mattermost-full.zip`. Open `messages.csv` in Excel, read `posts.jsonl` for raw messages, or look in `channels/` for a single conversation. In a full archive, `files.jsonl` maps each attachment under `files/` to its post. Use `channels.jsonl` to match channel IDs to names.

The export covers joined channels, including direct and group conversations returned for your account. It does not retrieve deleted messages or channels you have not joined. Run `make mattermost-help` for CLI options.
