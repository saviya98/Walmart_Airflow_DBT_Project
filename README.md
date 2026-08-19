# Walmart Sales — End-to-End ELT Pipeline

An end-to-end **ELT (Extract, Load, Transform)** data platform that ingests Walmart-style CDC sales data, lands it in a data lake, loads it into a lakehouse, and transforms it through a medallion architecture (bronze → silver → gold) into an analytics-ready star schema — fully orchestrated and scheduled with Airflow.

This project was built to demonstrate practical, production-style data engineering: incremental CDC ingestion, layered transformations with dbt, slowly changing dimensions, automated data quality testing, and containerized orchestration.

## Tech stack

| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow 3.3 (CeleryExecutor, Docker Compose) |
| Landing zone | Amazon S3 |
| Lakehouse / compute | Databricks (Delta Lake) |
| Transformation | dbt (dbt-databricks adapter) |
| Metadata | PostgreSQL (Airflow metadata DB) |
| Language | Python, SQL, Jinja |

## Architecture

![Architecture](Screenshots/walmart_architecture.png)

Raw CDC files from the source system land in **S3**. A Databricks job — triggered and polled from Airflow via the Databricks SDK — ingests those files into **bronze** Delta tables. From there, **dbt** takes over and transforms the data through three progressively refined layers, all running on Databricks compute.

## Medallion layers

**Bronze** — Raw CDC data as ingested by the Databricks job (`orders`, `customers`, `products`, `order_items`, `employees`, `stores`). Registered as dbt sources in `models/source/sources.yml`.

**Silver — Technical** (`models/silver_technical/`) — One incremental model per source entity (`customers_t`, `orders_t`, `order_items_t`, `products_t`, `employees_t`, `stores_t`). Each model:
- is materialized incrementally with a unique key (e.g. `customer_id`)
- only pulls rows where `updated_timestamp` is newer than the max timestamp already loaded, so only new/changed CDC records are processed on each run
- stamps a `processed_at` audit column

**Silver — Business** (`models/silver_business/obt_b.sql`) — A denormalized "one big table" that left-joins all six technical models on their natural keys (`order_id`, `customer_id`, `product_id`, `store_id`, `employee_id`) into a single wide, business-friendly table. Built with a Jinja-driven config loop so each joined table's alias, columns, and join condition are defined in one place.

**Gold** (`models/gold/`) — The analytics-ready layer, split into three pieces:
- `ephemeral/` — one ephemeral (non-materialized) model per dimension (`eph_customers`, `eph_employees`, `eph_products`, `eph_stores`, `eph_orders`) that deduplicates `obt_b` down to entity-level grain. These exist purely to keep dbt lineage explicit and to feed the snapshots below — they don't persist a table.
- **Dimensions** — dbt `snapshot`s on top of each ephemeral model, using the `timestamp` strategy against `updated_timestamp`, giving true **SCD Type 2** dimensions (`dim_customers`, `dim_employees`, `dim_orders`, `dim_products`, `dim_stores`) with full change history (`dbt_valid_from` / `dbt_valid_to`).
- **Fact** — `fact_orders`, a order-line-grain fact table with foreign keys to every dimension plus the core measures (`total_amount`, `quantity`, `unit_price`, `line_amount`).

The result is a conventional **star schema** in the gold layer: `fact_orders` surrounded by `dim_customers`, `dim_employees`, `dim_products`, `dim_stores`, and `dim_orders`.

## Source system: Ghost Postgres + SQL Chatbot

The pipeline's source of truth is **Ghost Postgres**, an operational Postgres database modeled on Walmart-style retail data (orders, customers, products, order items, employees, stores). Its schema and sample data were built with GitHub Copilot in VS Code. Sitting in front of it is a **SQL Chatbot** that lets business users ask questions in plain language and get answers pulled from that live database, without writing SQL themselves — an "agentic DB" experience layered on top of a conventional OLTP store. This chatbot is a separate, user-facing component from the ELT pipeline itself; the pipeline consumes the same Postgres instance's change data independently via CDC.

## Orchestration

A single Airflow DAG (`dags/orchestrate.py`, DAG id `orchestrate`) runs the whole pipeline daily at 11:00 UTC:

![Orchestration](Screenshots/orchestrate-graph.png)

```
ingest_cdc → clean_target → source_freshness → silver_technical → silver_technical_tests
           → silver_business → silver_business_tests → gold_ephemeral → gold_dimensions → gold_facts
```

| Task | What it does |
|---|---|
| `ingest_cdc` | Triggers the Databricks ingestion job via the Databricks SDK and polls `jobs.get_run` until it terminates, raising on failure |
| `clean_target` | Clears the dbt `target/` and `logs/` directories before each run |
| `source_freshness` | Runs `dbt source freshness` against the bronze sources |
| `silver_technical` / `silver_technical_tests` | `dbt run` / `dbt test --select silver_technical` |
| `silver_business` / `silver_business_tests` | `dbt run` / `dbt test --select silver_business` |
| `gold_ephemeral` | `dbt run --select gold/ephemeral` (lineage only — nothing materializes) |
| `gold_dimensions` | `dbt snapshot` — builds the SCD Type 2 dimensions |
| `gold_facts` | `dbt run --select gold/fact` |

Airflow itself runs on **CeleryExecutor**, backed by a **PostgreSQL** metadata database and a **Redis** broker, all defined in `docker-compose.yaml`. This Postgres instance only stores Airflow's own state (DAG runs, task instances, connections) — it is not part of the data pipeline.

## Data quality

- **Schema tests** (`models/silver_technical/properties.yml`): `not_null` and `unique` tests on primary keys, including a conditional `unique` test on `products_t.product_id` scoped to `price > 0`.
- **Singular test** (`tests/test_obt.sql`): flags any row in `obt_b` with a null foreign key (`order_id`, `product_id`, `employee_id`, `store_id`, `order_item_id`, `customer_id`), configured with `severity: warn` so it surfaces issues without blocking the pipeline.
- **Source freshness**: checked on every run before transformations start, so stale upstream data is caught early.
- **dbt_utils** package installed for reusable macros.

## Project structure

```
airflow_dbt_project/
├── dags/
│   └── orchestrate.py          # main Airflow DAG
├── docker-compose.yaml         # Airflow (CeleryExecutor) + Postgres + Redis
├── Dockerfile                  # extends apache/airflow, installs dbt-databricks
├── requirements.txt
└── walmart_project/            # dbt project
    ├── dbt_project.yml
    ├── profiles.yml
    ├── packages.yml
    ├── models/
    │   ├── source/              # source declarations
    │   ├── silver_technical/    # incremental, CDC-driven staging models
    │   ├── silver_business/     # obt_b — denormalized wide table
    │   └── gold/
    │       ├── ephemeral/       # per-entity dedup views (lineage only)
    │       └── fact/            # fact_orders
    ├── snapshots/                # SCD Type 2 dimension snapshots
    ├── macros/                   # custom macros (cents_to_dollars, custom_schema)
    ├── tests/                    # singular tests
    └── seeds/                    # sample CSVs for local development
```

## Running locally

**Prerequisites:** Docker, Docker Compose, a Databricks workspace (with a SQL warehouse/cluster and an ingestion job), a Postgres instance for the source data ("Ghost Postgres"), and an S3 bucket the Databricks job can read from.

1. Set Airflow's required environment variables in a `.env` file (`AIRFLOW_UID`, `FERNET_KEY`, etc.) — see the comments at the top of `docker-compose.yaml`.
2. Add Databricks host/token/job ID to the `ingest_cdc` task in `dags/orchestrate.py` (currently placeholders — move these to Airflow Connections/Variables for anything beyond local dev).
3. Fill in `walmart_project/profiles.yml` with your Databricks host, HTTP path, and access token (or better, source these from environment variables).
4. Start the stack:
   ```bash
   docker compose up airflow-init
   docker compose up
   ```
5. Open the Airflow UI at `localhost:8080` (default credentials `airflow` / `airflow`) and trigger the `orchestrate` DAG.

## Notes on this repo

This is a personal portfolio project. A few things called out deliberately as "in progress" rather than production-ready:

- Databricks host/token/job ID are hardcoded as placeholders in `dags/orchestrate.py` — in a real deployment these belong in Airflow Connections or a secrets backend, not in DAG code.
- `dags/test.py` is a scratch script used to prototype the Databricks job-polling logic before it became the `ingest_cdc` task.
- `seeds/` contains sample CSVs for local/offline development against a non-Databricks target.

## Author

Built by Savith as part of a transition from software engineering into data engineering, applying dbt, Airflow, and lakehouse (Databricks) patterns to a realistic retail dataset.
