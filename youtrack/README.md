# YouTrack

From the [repository root](../README.md):

```sh
make youtrack            # Issues and knowledge base → exports/youtrack.zip
make youtrack WORKERS=12 # Up to 12 concurrent requests (default: 8)
make youtrack QUICK=1    # Keep history, skip attachment downloads
make youtrack REFRESH=1  # Update the existing ZIP
```

Enter your site URL without `/api` and a permanent token with the YouTrack scope, or set `YOUTRACK_URL` and `YOUTRACK_TOKEN`.

If `api/openapi.json` times out (15s) or omits endpoints, the exporter tries bundled field lists for the missing routes. Check `report.txt` for gaps.
