.DEFAULT_GOAL := export
EXPORT_DIR ?= $(CURDIR)/exports

.PHONY: export refresh full full-refresh help test mattermost mattermost-full mattermost-refresh mattermost-full-refresh mattermost-help

full export refresh full-refresh help:
	@$(MAKE) -C jira $@ EXPORT_DIR="$(abspath $(EXPORT_DIR))"

mattermost:
	@$(MAKE) -C Matermost export EXPORT_DIR="$(abspath $(EXPORT_DIR))"

mattermost-full mattermost-refresh mattermost-full-refresh mattermost-help:
	@$(MAKE) -C Matermost $(@:mattermost-%=%) EXPORT_DIR="$(abspath $(EXPORT_DIR))"

test:
	@$(MAKE) -C jira test
	@$(MAKE) -C Matermost test
