SHELL := /bin/bash
COMPOSE := docker compose
CYPHER_SHELL := $(COMPOSE) exec -T neo4j cypher-shell -u neo4j -p $${NEO4J_PASSWORD:-changeme}
DATASET ?= gleif

.DEFAULT_GOAL := help

.PHONY: help
help:
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

.PHONY: up
up: ## Start the Docker stack (Neo4j + Spark + Jupyter)
	$(COMPOSE) up -d
	@scripts/healthcheck.sh

.PHONY: down
down: ## Stop the stack and remove volumes
	$(COMPOSE) down -v

.PHONY: ps
ps: ## Show running services
	$(COMPOSE) ps

.PHONY: logs
logs: ## Tail logs (use SVC=neo4j to scope)
	$(COMPOSE) logs -f $(SVC)

.PHONY: ontology
ontology: ## Bootstrap n10s, load FIBO + altdata + SHACL shapes
	$(CYPHER_SHELL) < scripts/bootstrap_neo4j.cypher
	$(CYPHER_SHELL) < scripts/load_ontology.cypher
	$(CYPHER_SHELL) < scripts/load_shapes.cypher

.PHONY: universe
universe: ## Build the semiconductor universe lookup
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset universe

.PHONY: ingest
ingest: ## Run a single dataset pipeline (DATASET=gleif|edgar|form4|form13f|gdelt|usaspending|opensupplyhub)
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset $(DATASET)

.PHONY: bootstrap
bootstrap: ## One-shot end-to-end bootstrap (FIBO -> stack -> ontology -> downloads -> ingest -> validate)
	scripts/bootstrap.sh

.PHONY: bootstrap-quick
bootstrap-quick: ## Same as bootstrap but with smaller raw-data windows for a fast first run
	scripts/bootstrap.sh --quick

.PHONY: lookups
lookups: ## Build SEC ticker->cik lookup parquet (resolver dependency)
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset lookups

.PHONY: ingest-all
ingest-all: ## Run all dataset pipelines in dependency order
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset lookups
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset gleif-lookup
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset universe
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset gleif
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset edgar
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset form4
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset form13f
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset gdelt
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset usaspending
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --dataset opensupplyhub

.PHONY: validate
validate: ## Run pyshacl on staged data + n10s SHACL on Neo4j
	$(COMPOSE) exec jupyter python -m pipelines.orchestrate --validate-only
	$(CYPHER_SHELL) "CALL n10s.validation.shacl.validate() YIELD severity RETURN severity, count(*) AS n;"

.PHONY: demo
demo: ## Print the Jupyter URL for the demo notebook
	@echo "Open http://localhost:8888/lab/tree/02_alpha_queries.ipynb"
	@echo "Token: $${JUPYTER_TOKEN:-changeme}"

.PHONY: test
test: ## Run unit tests
	pytest -q tests/unit

.PHONY: smoke
smoke: ## Run integration smoke tests against the running stack
	pytest -q tests/integration

.PHONY: lint
lint: ## Lint code with ruff
	ruff check pipelines tests
	ruff format --check pipelines tests

.PHONY: fmt
fmt: ## Auto-format with ruff
	ruff format pipelines tests
	ruff check --fix pipelines tests

.PHONY: clean
clean: ## Remove derived data + caches (keeps raw/)
	rm -rf data/staged data/curated data/rejected
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	find . -type d -name .pytest_cache -prune -exec rm -rf {} +
	find . -type d -name .ruff_cache -prune -exec rm -rf {} +
