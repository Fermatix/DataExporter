PYTHON ?= python3
EXPORT_DIR ?= exports

.PHONY: export refresh test help

export:
	@$(PYTHON) jira_exporter.py --output "$(EXPORT_DIR)/issues.zip"

refresh:
	@$(PYTHON) jira_exporter.py --output "$(EXPORT_DIR)/issues.zip" --overwrite

test:
	@$(PYTHON) -m unittest discover -s tests -v

help:
	@$(PYTHON) jira_exporter.py --help

.PHONY: full full-refresh

full:
	@$(PYTHON) jira_exporter.py --full --output "$(EXPORT_DIR)/full.zip"

full-refresh:
	@$(PYTHON) jira_exporter.py --full --output "$(EXPORT_DIR)/full.zip" --overwrite
