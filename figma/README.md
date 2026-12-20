# Figma

From the [repository root](../README.md), choose one:

```sh
make figma                         # Paste file links when prompted
FIGMA_FILES="KEY1 KEY2" make figma  # Specific files
FIGMA_TEAMS="123456" make figma     # Team
FIGMA_FOLDERS="789012" make figma  # Folder
```

Enter your personal access token or set `FIGMA_TOKEN`. Replace the example keys and IDs with your own IDs or links.

`exports/figma.zip` contains JSONL, version history and current PNG, SVG and PDF renders. Add `QUICK=1` to skip renders and historical document bodies.
