<p align="center">
  <img src="docs/assets/walmart-project-banner.svg" alt="Walmart Data Engineering Project - Databricks, dbt, and Apache Airflow" width="100%">
</p>

# Walmart Data Engineering Project — Databricks + dbt + Airflow

An end-to-end ELT pipeline for Walmart retail data (orders, order items, customers, employees, stores, products). Raw CSVs are ingested into Databricks with Auto Loader, landed as Bronze Delta tables in Unity Catalog, then transformed through Silver and Gold layers with dbt. The entire workflow is orchestrated by an Apache Airflow DAG that triggers the Databricks ingestion job via the Databricks SDK and runs every dbt stage in order.

## Architecture

```
                        ┌─────────────────────────────────────────────┐
                        │              Apache Airflow                 │
                        │           (orchestrate DAG, daily)          │
                        └───────┬─────────────────────────┬─────────┘
                                │                         │
                 Databricks SDK │                         │ dbt CLI
                (run_now + poll) │                         │ (BashOperator)
                        ┌───────▼────────┐        ┌───────▼────────┐
                        │   Databricks   │        │      dbt       │
                        │ Lakeflow Job   │        │ (core +        │
                        │ (Auto Loader   │        │  databricks    │
                        │  ingestion)    │        │  adapter)      │
                        └───────┬────────┘        └───────┬────────┘
                                │                         │
   Raw CSVs in UC Volume ─► Bronze (Delta) ─► Silver (technical + business) ─► Gold (dims + fact)
```

### Data layers

| Layer | Schema | Contents |
| --- | --- | --- |
| Bronze | `walmart.bronze` | Raw, as-ingested Delta tables (orders, order_items, customers, employees, stores, products) loaded by Auto Loader from `/Volumes/walmart/source/raw/` |
| Silver (technical) | `walmart.silver_t` | Incrementally transformed tables (`*_t`) with audit columns (`processed_at`, `is_active`, created/updated timestamps) |
| Silver (business) | `walmart.silver_b` | `obt_b` — a One Big Table joining all six silver_t entities |
| Gold | `walmart.gold` | Ephemeral staging models, SCD Type 2 snapshots (dimension tables), and `fact_orders` |

## Tools & Technologies

| Tool | Version | Role in the project |
| --- | --- | --- |
| Databricks | — | Cloud data platform: Unity Catalog (catalog `walmart`), Delta Lake tables, UC Volumes for raw data and checkpoints, serverless compute |
| Apache Spark (PySpark) | — | Auto Loader (`cloudFiles` streaming source) for incremental CSV ingestion into Bronze Delta tables |
| Databricks Lakeflow Jobs | — | Hosted job (ID `565619473391434`) running the ingestion notebook; triggered remotely by Airflow |
| dbt-core | >= 1.12.5 | Transformation framework: models, snapshots, tests, macros, source freshness |
| dbt-databricks | >= 1.10.9 | dbt adapter for Databricks SQL warehouses / Unity Catalog |
| Apache Airflow | >= 2.7.0 | Orchestration: TaskFlow API DAG (`@dag` / `@task`) + `BashOperator`, LocalExecutor |
| Databricks SDK (Python) | — | `WorkspaceClient` to trigger the Databricks job (`run_now`) and poll run state (`RunLifeCycleState` / `RunResultState`) until completion |
| Docker / Docker Compose | — | Containerized Airflow webserver/scheduler/worker + Postgres metadata DB |
| Git / GitHub | — | Version control and CI-friendly project structure |

## Skills Demonstrated

* **Medallion architecture** — Bronze → Silver → Gold layering on Delta Lake / Unity Catalog
* **Incremental ingestion** — Auto Loader with checkpointing and schema evolution for CSV-to-Delta loads
* **Incremental dbt models** — `is_incremental()` with `unique_key` and watermark filters on `updated_timestamp`
* **One Big Table (OBT) pattern** — `obt_b` is built from a Jinja config list, looping over tables/columns/join conditions to assemble a wide business table
* **Ephemeral models** — `emp_*` gold models exist only at compile time and are inlined into downstream snapshots/facts
* **SCD Type 2 snapshots** — timestamp-strategy snapshots (`dim_*`) with `dbt_valid_to_current` set to `9999-12-31` for current records
* **Data quality testing** — `dbt source freshness` on bronze sources, model tests on silver layers, and a custom singular test (`obt_t_test.sql`) checking for null keys in the OBT
* **Custom dbt macros** — overridden `generate_schema_name` macro so custom schemas (`silver_t`, `silver_b`, `gold`) are created exactly as named instead of being prefixed
* **External job orchestration** — Airflow `@task` triggering and polling a Databricks job with the Databricks SDK, failing the task on non-success result states
* **Dockerized Airflow** — custom Dockerfile (Airflow 2.7 + Python 3.10 + dbt/Airflow packages) and docker-compose stack with Postgres, LocalExecutor, and mounted `dags/` + `walmart/` dbt project

## Project Structure

```
airflow_dbt_project/
├── Dockerfile                  # Airflow image with dbt + SDK dependencies
├── docker-compose.yaml         # Airflow stack (webserver, scheduler, worker, Postgres)
├── requirements.txt            # airflow, dbt-core, dbt-databricks, databricks sdk
├── dags/
│   └── orchestrate.py          # Daily DAG: ingestion → dbt silver_t → silver_b → gold
├── walmart_data_ingestion.ipynb# Databricks notebook: Auto Loader CSV → Bronze ingestion
├── config/
│   └── airflow.cfg
└── walmart/                    # dbt project
    ├── dbt_project.yml
    ├── macros/custom_schema.sql
    ├── models/
    │   ├── source/sources.yml           # bronze tables as dbt sources
    │   ├── silver_t/                    # *_t incremental models + properties.yml
    │   ├── silver_b/obt_b.sql           # One Big Table (Jinja-driven join)
    │   └── gold/
    │       ├── ephemeral/emp_*.sql      # ephemeral staging models
    │       └── fact/fact_orders.sql     # final fact table
    ├── snapshots/dim_*.yml             # SCD2 dimension snapshots
    └── tests/obt_t_test.sql            # singular data test
```

## The Airflow DAG (`dags/orchestrate.py`)

Runs daily at 12:00 UTC (`0 12 * * *`, no catchup). Task chain:

1. **ingest_cdc** — Python `@task`: creates a `WorkspaceClient` with `DATABRICKS_HOST` / `DATABRICKS_TOKEN`, triggers Databricks job `565619473391434` with `jobs.run_now`, and polls the run every 10s until it terminates; raises if the result state is not `SUCCESS`
2. **clean_target** — removes stale dbt artifacts (`target/`, `logs/`, `dbt_packages/`)
3. **source_freshness** — `dbt source freshness` against the bronze sources
4. **silver_technical / silver_technical_test** — builds and tests the `silver_t` incremental models
5. **silver_business / silver_business_test** — builds and tests the `obt_b` One Big Table
6. **gold_ephemeral** — builds the ephemeral gold staging models
7. **gold_dimension** — runs the SCD2 snapshots (`dim_*`)
8. **gold_fact** — builds `fact_orders` from the OBT

## Setup

1. Clone the repo.
2. Create a `.env` (or exported variables) with:

   ```
   DATABRICKS_HOST=https://<your-workspace-host>
   DATABRICKS_TOKEN=<your-token>
   FERNET_KEY=<optional>
   ```

3. Add a dbt `profiles.yml` entry for the `walmart` profile using the `databricks` adapter (Databricks SQL warehouse + Unity Catalog).
4. Update the job ID in `dags/orchestrate.py` if your Databricks ingestion job differs.
5. Start the stack:

   ```bash
   cd airflow_dbt_project
   docker compose up -d --build
   ```

6. Open the Airflow UI (`localhost:8080`), unpause `orchestrate`, and trigger a run.

## Data Model Summary

* **Sources** (bronze): `orders`, `order_items`, `customers`, `employees`, `stores`, `products`
* **Silver technical**: `orders_t`, `orders_items_t`, `customers_t`, `employees_t`, `stores_t`, `products_t` (incremental, watermark on `updated_timestamp`)
* **Silver business**: `obt_b` — one wide table joining all silver_t tables
* **Gold**: `dim_customers`, `dim_employees`, `dim_orders`, `dim_products`, `dim_stores` (SCD2 snapshots) + `fact_orders` (order line grain: order, item, customer, product, employee, store, amounts, quantity)
