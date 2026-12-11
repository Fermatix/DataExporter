PYTHON ?= python3

.PHONY: export refresh test help

export:
	@$(PYTHON) jira_exporter.py

refresh:
	@$(PYTHON) jira_exporter.py --overwrite

test:
	@$(PYTHON) -m unittest discover -s tests -v

help:
	@$(PYTHON) jira_exporter.py --help

.PHONY: full full-refresh

full:
	@$(PYTHON) jira_exporter.py --full

full-refresh:
	@$(PYTHON) jira_exporter.py --full --overwrite
