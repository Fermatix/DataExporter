# Trello

From the [repository root](../README.md):

```sh
make trello            # Accessible boards and workspaces → exports/trello.zip
make trello QUICK=1    # Keep card history, skip file downloads
make trello REFRESH=1  # Update the existing ZIP
```

Enter your [Trello API key](https://trello.com/apps/admin) and a token with read access for that key, or set `TRELLO_KEY` and `TRELLO_TOKEN`.

Card history includes the actions Trello returns. Earlier versions of edited comments may be missing.
