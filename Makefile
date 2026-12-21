.DEFAULT_GOAL := help
PYTHON ?= python3
EXPORT_DIR ?= exports
WORKERS ?= 8
QUICK ?= 0
REFRESH ?= 0
PREFLIGHT ?= 0
export PREFLIGHT ARCHIVE
export EXPORT_DIR WORKERS QUICK REFRESH PROJECT

SERVICES := jira mattermost trello confluence youtrack figma
FULL_ALIASES := $(addsuffix -full,$(SERVICES))
.PHONY: $(SERVICES) $(FULL_ALIASES) help test verify

$(FULL_ALIASES): %-full: %

help:
	@echo "Full exports: make jira | mattermost | trello | confluence | youtrack | figma"
	@echo "  make <service>-full is an alias for make <service> (e.g. make jira-full)"
	@echo "  REFRESH=1    Reuse confirmed files; keep the old ZIP if core reads fail"
	@echo "  PREFLIGHT=1  Probe access and sample sizes without writing a ZIP"
	@echo "make verify ARCHIVE=exports/jira.zip   Offline ZIP and JSONL check"
	@echo "  QUICK=1      Skip file downloads; see README for each service"
	@echo "  PROJECT=KEY  Jira: export one project"
	@echo "  WORKERS=N    Maximum concurrent requests (1..12 for YouTrack, 1..8 otherwise; default 8)"
	@echo "  EXPORT_DIR   Output directory (default exports/)"
	@echo "  Network:     EXPORT_TIMEOUT (seconds, default 600), EXPORT_RETRIES (0..20)"
	@echo "Repeat the same command after interruption to resume."
	@echo "Examples: make jira PROJECT=TEAM REFRESH=1; make mattermost QUICK=1"
	@echo "make test      Run local tests"

$(SERVICES): directory = $(if $(filter mattermost,$@),Mattermost,$@)
$(SERVICES):
	@case "$$REFRESH:$$QUICK:$$PREFLIGHT" in [01]:[01]:[01]) ;; *) echo "REFRESH, QUICK and PREFLIGHT must be 0 or 1" >&2; exit 2;; esac
	@if [ -n "$$PROJECT" ] && [ "$@" != jira ]; then echo "PROJECT requires jira" >&2; exit 2; fi
	@$(PYTHON) $(directory)/$@_exporter.py --workers "$$WORKERS" \
		$(if $(filter 1,$(PREFLIGHT)),--preflight) $(if $(filter 1,$(QUICK)),--quick) \
		$(if $(filter 1,$(REFRESH)),--overwrite) $(if $(strip $(PROJECT)),--project="$$PROJECT")

verify:
	@$(PYTHON) -m shared.export_verify "$$ARCHIVE"

test:
	@found=0; for d in jira Mattermost . trello confluence youtrack figma; do \
		if [ -d "$$d/tests" ]; then \
			found=1; PYTHONPATH="$$d:." $(PYTHON) -m unittest discover -s "$$d/tests" -v || exit 1; \
		fi; \
	done; if [ "$$found" = 0 ]; then echo "No local tests installed (tests/ is git-ignored)."; fi
