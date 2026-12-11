PYTHON ?= python3
EXPORT_DIR ?= exports
WORKERS ?= 8

.PHONY: export refresh test help

export:
	@$(PYTHON) jira_exporter.py --workers "$(WORKERS)" --output "$(EXPORT_DIR)/issues.zip"

refresh:
	@$(PYTHON) jira_exporter.py --workers "$(WORKERS)" --output "$(EXPORT_DIR)/issues.zip" --overwrite

test:
	@$(PYTHON) -m unittest discover -s tests -v

help:
	@$(PYTHON) jira_exporter.py --help

.PHONY: jira-full full-refresh

jira-full:
	@$(PYTHON) jira_exporter.py --full --workers "$(WORKERS)" --output "$(EXPORT_DIR)/full.zip"

full-refresh:
	@$(PYTHON) jira_exporter.py --full --workers "$(WORKERS)" --output "$(EXPORT_DIR)/full.zip" --overwrite
