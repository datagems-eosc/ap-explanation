.PHONY: install
install: ## Install the virtual environment and install the pre-commit hooks
	@echo "🚀 Creating virtual environment using uv"
	@uv sync
	@uv run pre-commit install

.PHONY: check
check: ## Run code quality tools.
	@echo "🚀 Checking lock file consistency with 'pyproject.toml'"
	@uv lock --locked
	@echo "🚀 Linting code: Running pre-commit"
	@uv run pre-commit run -a

.PHONY: test
test: ## Test the code with pytest
	@echo "🚀 Testing code: Running pytest"
	@uv run python -m pytest --doctest-modules

.PHONY: build
build: clean-build ## Build wheel file
	@echo "🚀 Creating wheel file"
	@uvx --from build pyproject-build --installer uv

.PHONY: clean-build
clean-build: ## Clean build artifacts
	@echo "🚀 Removing build artifacts"
	@uv run python -c "import shutil; import os; shutil.rmtree('dist') if os.path.exists('dist') else None"

.PHONY: docs-test
docs-test: ## Test if documentation can be built without warnings or errors
	@uv run mkdocs build -s --config-file docs/mkdocs.yml

.PHONY: docs
docs: ## Build and serve the documentation
	@uv run mkdocs serve --config-file docs/mkdocs.yml


.PHONY: help
help:
	@uv run python -c "import re; \
	[[print(f'\033[36m{m[0]:<20}\033[0m {m[1]}') for m in re.findall(r'^([a-zA-Z_-]+):.*?## (.*)$$', open(makefile).read(), re.M)] for makefile in ('$(MAKEFILE_LIST)').strip().split()]"

PG_MAJOR ?= 17
PROVSQL_VERSION ?= v1.14.1

.PHONY: build-postgres-provsql
build-postgres-provsql: ## Build the Docker image for PostgreSQL with ProvSQL (PG_MAJOR=17, PROVSQL_VERSION=v1.14.1)
	@echo "🚀 Building postgres-provsql image (PG=$(PG_MAJOR), ProvSQL=$(PROVSQL_VERSION))"
	@docker build \
		--build-arg PG_MAJOR=$(PG_MAJOR) \
		--build-arg PROVSQL_VERSION=$(PROVSQL_VERSION) \
		--build-arg FIXTURES_PATH=fixtures/postgres-seed \
		-f dependencies/postgres-provsql/Dockerfile \
		-t sotrx/postgres-provsql:$(PG_MAJOR)-$(PROVSQL_VERSION) \
		-t ghcr.io/datagems-eosc/postgres-provsql:$(PG_MAJOR)-$(PROVSQL_VERSION) \
		.
	@docker push sotrx/postgres-provsql:$(PG_MAJOR)-$(PROVSQL_VERSION)
	@docker push ghcr.io/datagems-eosc/postgres-provsql:$(PG_MAJOR)-$(PROVSQL_VERSION)

.DEFAULT_GOAL := help
