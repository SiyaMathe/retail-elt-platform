# retail-elt-platform

[![CI](https://github.com/SiyaMathe/retail-elt-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/SiyaMathe/retail-elt-platform/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12-blue)
![dbt](https://img.shields.io/badge/dbt-1.9%2B-orange)
![Airflow](https://img.shields.io/badge/Airflow-3.x-017CEE)

An incremental ELT platform for a retail business: change data capture from a Postgres
OLTP database into a DuckDB warehouse, data contracts at ingestion, a Kimball star schema
with SCD Type 2 history built in dbt, and hourly orchestration in Airflow. Everything runs
locally for free; the dbt models also target Snowflake.

## What this project demonstrates

| Skill | Where |
| --- | --- |
| Incremental loading / query-based CDC with watermarks | [`extract.py`](src/retail_elt/extract.py), [`pipeline.py`](src/retail_elt/pipeline.py) |
| OOP design: protocols, Strategy, Factory, Template Method, Repository | [Code design](#code-design) |
| Idempotent, atomic loads (safe retries and re-runs) | [`warehouse.py`](src/retail_elt/warehouse.py) |
| Data contracts, schema-drift detection, quarantine | [`contracts/`](src/retail_elt/contracts) |
| Soft deletes, late-arriving data, lookback windows | [`pipeline.py`](src/retail_elt/pipeline.py), tests |
| dbt: staging → snapshot → marts, enforced model contracts | [`dbt/`](dbt) |
| Kimball star schema, SCD Type 2, point-in-time joins | [`dim_customer`](dbt/models/marts/dim_customer.sql), [`fct_order_lines`](dbt/models/marts/fct_order_lines.sql) |
| Incremental fact model with reconciliation test | [`fct_order_lines`](dbt/models/marts/fct_order_lines.sql), [`tests/`](dbt/tests) |
| Orchestration: mapped tasks, retries, freshness gate | [`dags/retail_elt_dag.py`](dags/retail_elt_dag.py) |
| Testing and CI: pytest, mypy --strict, Postgres service, DAG integrity | [`tests/`](tests), [`ci.yml`](.github/workflows/ci.yml) |

## Architecture

```
  ┌──────────────────────┐      hourly (Airflow 3)
  │  Postgres (OLTP)     │      ┌──────────────────────────────────────────────────┐
  │  customers products  │      │ extract_load[table]   ×4, one at a time, retries │
  │  orders order_items  │─────▶│   1. read rows WHERE updated_at >= watermark     │
  │  updated_at,         │      │   2. validate against the data contract          │
  │  deleted_at (soft)   │      │   3. ONE DuckDB transaction:                     │
  └──────────────────────┘      │        upsert raw · quarantine bad rows ·        │
                                │        advance watermark · write load log        │
                                └───────────────────────┬──────────────────────────┘
                                                        ▼
  ┌──────────────────────────────── DuckDB warehouse ───────────────────────────────┐
  │ raw.*          latest version per key, is_deleted flag, _batch_id, _loaded_at   │
  │ quarantine.*   rows that broke a contract, with reasons (reviewed, not lost)    │
  │ meta.*         watermarks, load_log                                             │
  │                                                                                 │
  │   dbt source freshness ──▶ dbt build                                            │
  │   staging.stg_*  (views: rename, cast, normalise)                               │
  │        │                                                                        │
  │        ├──▶ snapshots.customers_snapshot   (SCD2 history)                       │
  │        ▼                                                                        │
  │   marts.dim_customer (SCD2) ─┐                                                  │
  │   marts.dim_product  (T1)  ──┼──▶ marts.fct_order_lines (incremental)           │
  │   marts.dim_date           ──┘     grain: one row per order line                │
  └─────────────────────────────────────────────────────────────────────────────────┘
```

### Star schema

```
                    dim_date (date_key)
                           │
 dim_customer ──── fct_order_lines ──── dim_product
 SCD Type 2        one row per order    Type 1
 customer_sk       line: quantity,      product_sk
 valid_from/to     unit_price,
 is_current        discount,
                   line_amount, is_void
```

## Quickstart

### Option A: Docker (Postgres + Airflow UI)

```bash
cp .env.example .env
echo "AIRFLOW_UID=$(id -u)" >> .env          # Linux/macOS: lets Airflow write ./warehouse
docker compose up -d --build                 # Postgres source, Airflow metadata DB, Airflow
docker compose run --rm airflow bash -c "retail-elt seed-source"
```

Open <http://localhost:8080>, unpause and trigger **retail_elt**. To give the next run some
work, apply a batch of source changes (one row deliberately breaks the contract):

```bash
docker compose run --rm airflow bash -c "retail-elt simulate-changes --bad-row"
```

### Option B: local Python, no Airflow

```bash
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
docker compose up -d source-db                        # or point SOURCE_DB_URL at any Postgres
make demo     # seed → load → dbt build → change source → load → dbt build → watermarks
make docs     # dbt docs + lineage graph on http://localhost:8081
```

Other ways to run a load:

```bash
retail-elt run --dry-run                          # validate everything; write nothing
retail-elt run --table products --source csv://examples/csv_drop  # load a folder of CSVs
make demo-csv                                     # dry run of the sample CSV drop
WAREHOUSE_SINK=memory retail-elt run              # pick the sink from the environment
```

### Tests

```bash
make test             # 93 tests on SQLite + DuckDB, no services needed
make typecheck        # mypy --strict
make test-postgres    # the same tests against the Postgres container
```

## Code design

The loader is built around two small interfaces (ports) and swappable implementations
(adapters). `IncrementalLoader` depends only on the `Source` and `Sink` protocols. It never
knows whether rows come from Postgres or a CSV drop, or whether they go to DuckDB or memory.

```
              ┌──────────────── IncrementalLoader ────────────────┐
              │ watermark → extract → validate (contract) → write │
              └───────┬─────────────────────────────────┬─────────┘
                      │ Source (Protocol)               │ Sink (Protocol)
           ┌──────────┴──────────┐           ┌──────────┴──────────┐
       SqlSource             CsvSource   DuckDBSink           InMemorySink
   Postgres / SQLite       csv://folder   (Warehouse)          --dry-run, tests
                                           │ uses
                          WatermarkRepository · LoadLogRepository · QuarantineRepository
```

| Pattern / principle | Where | Why it is there |
| --- | --- | --- |
| **Strategy** via `typing.Protocol` | [`ports.py`](src/retail_elt/ports.py), [`sources/`](src/retail_elt/sources), [`sinks/`](src/retail_elt/sinks) | Sources and sinks are interchangeable; the loader is written once. |
| **Dependency inversion** | [`IncrementalLoader`](src/retail_elt/pipeline.py) | The high-level policy (CDC, watermarks, quarantine) depends on interfaces, not on DuckDB or SQLAlchemy. Adapters are injected. |
| **Factory + registry** | [`factories.py`](src/retail_elt/factories.py) | `make_source(url)` picks the adapter from the URL scheme, `make_sink(settings)` from `WAREHOUSE_SINK`. New adapters register with a decorator. There is no `if/elif` chain to edit (open/closed). |
| **Template Method** | [`contracts/checks.py`](src/retail_elt/contracts/checks.py) | `ColumnCheck.run()` fixes the algorithm (does it apply? → evaluate → explain). `NotNull`, `OfType`, `AllowedValues`, `MatchesPattern`, `Minimum` and `Maximum` fill in the steps. A new rule is a new subclass. |
| **Repository** | [`repositories.py`](src/retail_elt/repositories.py) | Watermark, load-log and quarantine SQL is in one place. Repositories join the caller's transaction, so a batch stays all-or-nothing. |
| **Value objects** | `Batch`, `QuarantinedRow`, `LoadResult`, `LoadLogEntry`, `Contract`, `Settings` | Frozen dataclasses: immutable, comparable and safe to pass between layers. |
| **Liskov substitution, tested** | [`tests/test_sink_contract.py`](tests/test_sink_contract.py) | One behavioural suite runs against every sink. A new sink that passes it can replace any other. |
| **Static typing** | `mypy --strict` in CI | Interfaces are checked, not just documented. |

**Adding a sink, for example Snowflake:** write a class with `get_watermark`, `write` and
`close`, and register it with `@register_sink("snowflake")`. Then add it to the fixture in
`test_sink_contract.py`. `IncrementalLoader`, the CLI and the DAG need no changes.

## Design decisions

**Inclusive watermark (`>=`) plus an optional lookback window.** A strict `>` loses rows
from transactions that commit after the extract but carry a timestamp equal to the last
watermark. Re-reading boundary rows is harmless because the load is an idempotent upsert;
`WATERMARK_LOOKBACK_SECONDS` widens the window for sources with long-running transactions.
Both behaviours have tests.

**The watermark moves in the same transaction as the data.** Upsert, quarantine, watermark
and load log commit together or not at all. A failed or retried task re-reads exactly the
same window, so Airflow retries can never skip or duplicate data.

**An older version never overwrites a newer one.** The upsert only applies when the incoming
`updated_at` is at least the stored one, which protects against out-of-order replays.

**Contracts at the boundary.** Each feed has a YAML contract with types, nullability, allowed
values, patterns and ranges. A missing contracted column stops the load (breaking change);
an extra column is logged and ignored; a bad row is quarantined with its reasons and the feed
keeps flowing. Quarantine is keyed on primary key plus version, so re-reads never duplicate
entries.

**SCD Type 2 with a dbt snapshot, then a back-dated first version.** The first version of
each customer gets `valid_from = 1900-01-01`, so orders placed before the customer was first
snapshotted still resolve. A not-null test on `fct_order_lines.customer_sk` proves the
point-in-time join never orphans a fact.

**Point-in-time join in the fact.** Each order line joins the customer version valid at
`order_ts`, so a customer moving city later doesn't rewrite last quarter's revenue by region.

**Incremental fact on the later of the item and order timestamps.** An order status change
(for example, cancelled) re-processes its lines even though the items didn't change.
`delete+insert` on `order_item_id` keeps the model idempotent, and a reconciliation test
compares totals with a full recompute from staging on every build.

**Soft deletes, not hard deletes.** Deleted and cancelled lines stay in the fact with
`is_void = true`, so history and audit totals remain explainable.

**DuckDB means one writer.** The DAG runs table loads one at a time
(`max_active_tis_per_dagrun=1`). On Snowflake or Postgres that limit would be lifted.

## Running the models on Snowflake

`dbt/profiles.yml` has a `snowflake` target and the SQL uses only portable functions and
dbt cross-database macros. Load the `raw` tables into Snowflake (for example, with Snowpipe
or `COPY INTO` from stage), set the `SNOWFLAKE_*` variables in `.env`, then:

```bash
cd dbt && DBT_TARGET=snowflake dbt build --profiles-dir .
```

## Limitations and next steps

- **Hard deletes aren't captured.** Query-based CDC only sees rows that still exist. The fix
  is log-based CDC (Debezium reading the Postgres WAL into Kafka), which is the next project.
- The loader moves rows through Python, which suits thousands of rows per batch. For larger
  volumes, bulk-copy to Parquet and load with `COPY`.
- Raw tables are created from the contract. A contract version change would need a migration
  step (add the column, backfill), which is out of scope here.

## Project structure

```
├── dags/retail_elt_dag.py          Airflow DAG (mapped loads → freshness → dbt build)
├── dbt/                            dbt project (DuckDB + Snowflake targets)
│   ├── models/staging/             sources, freshness, stg_* views
│   ├── snapshots/                  customers_snapshot (SCD2)
│   ├── models/marts/               dims + incremental fact, enforced contracts
│   ├── macros/                     surrogate_key, schema naming
│   └── tests/                      reconciliation, SCD2 overlap, generic tests
├── docker/airflow.Dockerfile       Airflow 3 image + loader + dbt-duckdb
├── src/retail_elt/
│   ├── ports.py                    Source and Sink protocols, Batch value object
│   ├── sources/                    SqlSource (Postgres/SQLite), CsvSource
│   ├── sinks/                      DuckDBSink, InMemorySink
│   ├── factories.py                make_source / make_sink + adapter registries
│   ├── repositories.py             watermark, load-log and quarantine repositories
│   ├── contracts/                  YAML contracts + Template Method column checks
│   ├── extract.py                  watermark extraction from any Source
│   ├── warehouse.py                DuckDB sink: atomic upsert, owns the transaction
│   ├── pipeline.py                 IncrementalLoader, run_table, run_all
│   ├── source_db.py                OLTP schema, seed data, change simulator
│   └── cli.py                      retail-elt seed-source | simulate-changes | run | watermarks
├── tests/                          pytest: contracts, checks, adapters, shared sink suite,
│                                   loader, CLI, pipeline, dbt end-to-end, DAG integrity
├── docker-compose.yml
├── Makefile
└── .github/workflows/ci.yml        lint + mypy → tests (SQLite + Postgres) → demo; DAG integrity
```

## License

MIT
