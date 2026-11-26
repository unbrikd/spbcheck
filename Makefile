UV          ?= uv
TEST_JUNIT  ?=
MAVEN_IMAGE := maven:3.9-eclipse-temurin-17@sha256:1a352420f7aba21f5ad08df31bab55f74c013fb491f1ae8ab1dd7ff9ed698584
MAVEN_REPO  ?= $(HOME)/.m2/repository
JUNIT        = $(if $(TEST_JUNIT),--junitxml="$(TEST_JUNIT)")

.PHONY: help sync format lint test check interop

help: ## Show the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F ':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

sync: ## Install the locked dependencies
	$(UV) sync --locked --all-packages

format: sync ## Format the code
	$(UV) run ruff format .
	$(UV) run ruff check --fix .

lint: sync ## Check formatting, lint and strict types
	$(UV) run ruff format --check .
	$(UV) run ruff check .
	$(UV) run pyright

test: sync ## Run the tests with coverage (broker tests need Docker)
	$(UV) run pytest -m "not interop and not encoder" --cov --cov-fail-under=85 $(JUNIT)

check: lint test ## lint and test: what CI runs on every PR

interop: sync ## Cross-check against Eclipse Tahu Java (Docker)
	mkdir -p $(MAVEN_REPO)
	docker run --rm -u $$(id -u):$$(id -g) -e HOME=/tmp -v $(MAVEN_REPO):/m2 \
		-v $(CURDIR)/interop/tahu-java:/src -w /src $(MAVEN_IMAGE) \
		mvn -q -B -Dmaven.repo.local=/m2 package
	$(UV) run pytest -m interop -p no:cacheprovider $(JUNIT)
