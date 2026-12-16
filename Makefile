.PHONY: install lint typecheck test test-postgres demo demo-csv dbt-build docs up seed down clean

export WAREHOUSE_PATH ?= $(CURDIR)/warehouse/retail.duckdb
export SOURCE_DB_URL ?= postgresql+psycopg://retail:retail@localhost:5432/retail_source

install:            ## create .venv and install the package with dev tools
	python -m venv .venv && .venv/bin/pip install -U pip && .venv/bin/pip install -e ".[dev]"

lint:               ## ruff lint + format check, mypy --strict, dbt parse
	ruff check src tests dags
	ruff format --check src tests dags
	mypy
	cd dbt && dbt parse --profiles-dir . --no-use-colors

typecheck:          ## mypy --strict over src (config in pyproject.toml)
	mypy

test:               ## unit + dbt tests on SQLite/DuckDB (no services needed)
	pytest

test-postgres:      ## same tests against the docker Postgres source
	TEST_SOURCE_DB_URL=$(SOURCE_DB_URL) pytest

demo:               ## full cycle against the docker Postgres: seed, load, build, change, load, build
	retail-elt seed-source
	retail-elt run
	cd dbt && dbt build --profiles-dir .
	retail-elt simulate-changes --bad-row
	retail-elt run
	cd dbt && dbt build --profiles-dir .
	retail-elt watermarks

demo-csv:           ## dry-run load of the sample CSV drop (no database or warehouse needed)
	retail-elt run --dry-run --table customers --table products --source csv://examples/csv_drop

dbt-build:
	cd dbt && dbt build --profiles-dir .

docs:               ## dbt docs with lineage graph at http://localhost:8081
	cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir . --port 8081

up:                 ## start Postgres + Airflow (http://localhost:8080)
	docker compose up -d --build

seed:               ## seed the source database inside docker
	docker compose run --rm airflow bash -c "retail-elt seed-source"

down:
	docker compose down

clean:              ## remove generated warehouse and dbt artifacts
	rm -rf warehouse/*.duckdb* dbt/target dbt/logs
