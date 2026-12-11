.DEFAULT_GOAL := export
EXPORT_DIR ?= $(CURDIR)/exports

.PHONY: export refresh jira-full full-refresh help test mattermost mattermost-full mattermost-refresh mattermost-full-refresh mattermost-help

jira-full export refresh full-refresh help:
	@$(MAKE) -C jira $@ EXPORT_DIR="$(abspath $(EXPORT_DIR))"

mattermost:
	@$(MAKE) -C Matermost export EXPORT_DIR="$(abspath $(EXPORT_DIR))"

mattermost-full mattermost-refresh mattermost-full-refresh mattermost-help:
	@$(MAKE) -C Matermost $(@:mattermost-%=%) EXPORT_DIR="$(abspath $(EXPORT_DIR))"

test:
	@$(MAKE) -C jira test
	@$(MAKE) -C Matermost test
	@for d in tests $(addsuffix /tests,$(SERVICES)); do $(PYTHON) -m unittest discover -s "$$d" -v || exit 1; done

PYTHON ?= python3
WORKERS ?= 8
SERVICES := trello confluence youtrack figma
SERVICE_TARGETS := $(addsuffix -full,$(SERVICES)) $(addsuffix -full-refresh,$(SERVICES)) $(addsuffix -help,$(SERVICES))
.PHONY: $(SERVICE_TARGETS)

$(SERVICE_TARGETS): service = $(firstword $(subst -, ,$@))
$(SERVICE_TARGETS):
	@$(PYTHON) $(service)/$(service)_exporter.py $(if $(filter %-help,$@),--help,--workers "$(WORKERS)" --output "$(EXPORT_DIR)/$(service).zip" $(if $(filter %-refresh,$@),--overwrite))
