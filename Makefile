.DEFAULT_GOAL := help
START ?= 2023-01
END   ?= 2023-03
COMPOSE := docker compose

.PHONY: help env up run all status logs psql test down clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-8s\033[0m %s\n", $$1, $$2}'

env: ## Create .env from .env.example if missing
	@test -f .env || cp .env.example .env

up: env ## Build and start the stack (SeaweedFS, Postgres, Airflow)
	$(COMPOSE) up -d --build --wait

run: ## Trigger the DAG and follow it (make run START=2023-01 END=2023-03)
	./scripts/run_pipeline.sh $(START) $(END)

all: up run ## up + run: the whole pipeline in one command

status: ## Show containers status
	$(COMPOSE) ps

logs: ## Tail Airflow scheduler logs (task execution happens there)
	$(COMPOSE) logs -f airflow-scheduler

psql: ## Open a SQL shell on the gold serving layer
	$(COMPOSE) exec postgres psql -U warehouse -d warehouse

test: ## Run unit + local integration tests inside the Airflow/Spark image
	$(COMPOSE) run --rm --no-deps --entrypoint bash airflow-scheduler -c \
		"pip install -q pytest && cd /opt/airflow && python -m pytest -q tests"

down: ## Stop the stack (data is kept)
	$(COMPOSE) down

clean: ## Stop the stack and delete all data volumes
	$(COMPOSE) --profile bi down -v
