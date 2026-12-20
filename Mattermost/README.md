# Mattermost exporter

1. From the repository root, run `make mattermost`. Enter your Mattermost HTTPS URL and personal access token, or set `MATTERMOST_URL` and `MATTERMOST_TOKEN`.
2. Unzip `exports/mattermost.zip`. Start with `report.txt`. Open `messages.csv` in Excel or read raw posts in `posts.jsonl`. Look under `channels/` for individual conversations; `channels.jsonl` maps IDs to names. `files.jsonl` maps references to downloaded files.
3. To replace the archive, run `make mattermost REFRESH=1`. Channel histories, author profiles, reactions, edit histories and attached files are downloaded concurrently (default 8 workers, range 1–8); add `WORKERS=1` for serial reads. For joined channels and messages only, use `make mattermost QUICK=1` (`exports/mattermost-quick.zip`). Run `python3 Mattermost/mattermost_exporter.py --help` for options.

Both modes include `calls.jsonl`: one line per visible `custom_calls` post, linked to `posts.jsonl` by `post_id`. The start date (`YYYY-MM-DD`), `started_at` and `ended_at` use the export machine's time zone; timestamps include the UTC offset. Missing or invalid times are `null`. To use a specific zone on macOS/Linux, run e.g. `TZ=Asia/Yekaterinburg make mattermost`.

If a recording or transcription reply has no visible call post, `calls.jsonl` retains it with `unmatched: true` and a null call date. These rows do not inflate the call count. Full mode also requests the Calls plugin’s visible channel and live call state in `calls_channels.jsonl`. The historical index is built from posts. System admin directories merge into `users.jsonl` and `channels.jsonl`. Channels seen only in the directory have `export_status: "directory_only"`.

Each call includes the initiator (`started_by`), server-reported participant IDs (`participants`), status and `duration_seconds`. Unknown participants and missing or inconsistent times yield `null` for the affected fields. The `recordings`, `transcriptions` and `captions` arrays link Calls job metadata and bot replies by post and file ID. Full mode also requests caption files referenced only in Calls props. Each file has a status and an `archive_path` when saved. Quick mode keeps references only. The index covers visible Calls posts; it cannot infer missing attendees or create a recording.

Full mode requests joined channels (including archived channels and direct/group messages returned by the API), discovers public channels in visible teams, and attempts to read their posts without joining.

- `channels/<id>/posts.jsonl` and `messages.csv` contain the channel's posts. In full mode, `history.jsonl` holds one `{post_id, edit_history}` row per retrieved edit history, and `reactions.jsonl` holds reactions with `post_id`. Join both to `posts.jsonl` on `id`.
- `members.jsonl`, `bookmarks.jsonl` and `pinned.jsonl` are also per channel. `teams.jsonl` and `teams/<id>/members.jsonl` cover teams. `users.jsonl` combines available author profiles. `emoji/` contains `emoji.jsonl` and available images.
- The exporter skips personal flags, preferences, drafts, scheduled posts and files referenced only by them.

Full exports compare post IDs from two reads per channel and check downloaded attachment sizes. When replacing an existing ZIP, a mismatch triggers one fresh read and a new ID check for that channel only. If the check still fails, the old ZIP stays in place. A successful retry appears as `id_recheck.retried` in `report.json`.

The export can only see what the server returns to this account. For a system admin, full mode also requests retained deleted posts; a channel that refuses this request is retried without it if no posts were received. Purged posts, hidden edits, other plugin data and server configuration are outside the checks. Attachments from posts, calls, bookmarks and revisions are included when accessible.
