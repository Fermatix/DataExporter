.DEFAULT_GOAL := export
PYTHON ?= python3
EXPORT_DIR ?= exports

.PHONY: export full refresh full-refresh help test

refresh export: ARCHIVE = mattermost.zip
full full-refresh: ARCHIVE = mattermost-full.zip
full full-refresh: MODE = --full
refresh full-refresh: OVERWRITE = --overwrite

full export refresh full-refresh:
	@$(PYTHON) mattermost_exporter.py --output "$(EXPORT_DIR)/$(ARCHIVE)" $(MODE) $(OVERWRITE)

help:
	@$(PYTHON) mattermost_exporter.py --help

test:
	@$(PYTHON) -m unittest discover -s tests -v
