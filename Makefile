# =============================================================================
#  Makefile — convenience wrappers around docker compose
# =============================================================================
.DEFAULT_GOAL := help
COMPOSE := docker compose

.PHONY: help init build up down logs ps data ingest aggregate api-test clean nuke

help:  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

init:  ## Copy .env.example -> .env (edit it afterwards: set HOST_PROJECT_DIR)
	@test -f .env || cp .env.example .env
	@echo "Created .env — set HOST_PROJECT_DIR to: $$(pwd)"

build:  ## Build ALL images (including the on-demand job images)
	$(COMPOSE) build
	$(COMPOSE) --profile jobs build

up:  ## Start the standing stack (postgres, minio, airflow, api)
	$(COMPOSE) up -d

down:  ## Stop all containers (keeps volumes/data)
	$(COMPOSE) down

logs:  ## Tail logs of the standing services
	$(COMPOSE) logs -f

ps:  ## List running services
	$(COMPOSE) ps

data:  ## Generate ~1.05M rows of synthetic monthly CSVs
	python scripts/generate_sample_data.py

ingest:  ## Manually ingest one month: make ingest Y=2010 M=12
	$(COMPOSE) run --rm ingestion --year $(Y) --month $(M)

aggregate:  ## Manually run the Spark job end-to-end (writes + promotes)
	$(COMPOSE) run --rm spark --promote

api-test:  ## Hit the delivery API
	@curl -s localhost:8000/health && echo "" && curl -s localhost:8000/aggregates/summary && echo ""

clean:  ## Stop containers and remove the named volumes (DELETES DATA)
	$(COMPOSE) down -v

nuke: clean  ## clean + remove built images
	-docker rmi batch-data-pipeline-airflow:latest batch-data-pipeline-api:latest \
	            batch-data-pipeline-ingestion:latest batch-data-pipeline-spark:latest
