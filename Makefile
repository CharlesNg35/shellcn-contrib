.PHONY: fmt lint test build tag readme

PLUGIN ?=

fmt:
	./scripts/fmt.sh

lint:
	./scripts/lint.sh
	./scripts/dupl.sh

readme:
	./scripts/readme-plugins.sh

test:
	./scripts/check.sh
	./scripts/manifest-check.sh
	./scripts/readme-plugins.sh --check

build:
	@test -n "$(PLUGIN)" || (echo "usage: make build PLUGIN=<name>" >&2; exit 1)
	./scripts/build-plugin.sh "$(PLUGIN)"

tag:
	./scripts/create-tag.sh
