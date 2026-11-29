# Common tasks. `make help` lists them.
-include .env
export

PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
PIPELINE = PYTHONPATH=src $(PYTHON) -m taxi_pipeline
MONTHS ?= 2024-01
SAMPLE_ROWS ?= 50000

.DEFAULT_GOAL := help
.PHONY: help setup demo sample ingest transform load dbt run test lint format benchmark tf-init tf-apply tf-destroy airflow-up airflow-down clean

help: ## Show this help
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

setup: ## Create .venv and install everything (Python 3.10-3.12 and Java 17 needed)
	python3 -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -r requirements-dev.txt -e .

demo: ## End to end on synthetic data, no download, no cloud: Spark -> DuckDB -> dbt
	$(PYTHON) scripts/make_sample_data.py --month $(MONTHS) --rows $(SAMPLE_ROWS)
	$(PIPELINE) --mode local run --months $(MONTHS) --skip-ingest

sample: ## Only generate the synthetic month
	$(PYTHON) scripts/make_sample_data.py --month $(MONTHS) --rows $(SAMPLE_ROWS)

ingest: ## Download real TLC data, e.g. make ingest MONTHS=2024-01:2024-03
	$(PIPELINE) ingest --months $(MONTHS)

transform: ## Clean with Spark (local or Dataproc, see SPARK_ENGINE)
	$(PIPELINE) transform --months $(MONTHS)

load: ## Load clean months into DuckDB or BigQuery and reconcile row counts
	$(PIPELINE) load --months $(MONTHS)

dbt: ## dbt build: seeds, models and tests
	$(PIPELINE) dbt

run: ## All steps: ingest -> transform -> load -> dbt
	$(PIPELINE) run --months $(MONTHS)

test: ## Unit tests (Spark tests are skipped if Java is missing)
	$(PYTHON) -m pytest

lint: ## Ruff lint and format check
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

format: ## Auto-format the code
	$(PYTHON) -m ruff check --fix .
	$(PYTHON) -m ruff format .

benchmark: ## Bytes scanned: partitioned vs unpartitioned (gcp mode)
	$(PYTHON) scripts/benchmark_partitioning.py --create-copy --execute

tf-init: ## terraform init
	terraform -chdir=terraform init

tf-apply: ## Create the bucket, datasets, service account and subnet
	terraform -chdir=terraform apply

tf-destroy: ## Delete every cloud resource of this project
	terraform -chdir=terraform destroy

airflow-up: ## Local Airflow on http://localhost:8080
	docker compose up --build -d
	@echo "Admin password: docker compose logs airflow | grep -i password"

airflow-down: ## Stop local Airflow
	docker compose down

clean: ## Delete local data, warehouse and dbt artifacts
	rm -rf data dbt/nyc_taxi/target dbt/nyc_taxi/logs logs .pytest_cache
