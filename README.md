# DBT + Airflow + SQL Server DataOps Pipeline

[![DBT CI Pipeline](https://github.com/HVK2500/dbt-airflow-dataops/actions/workflows/dbt-ci.yml/badge.svg)](https://github.com/HVK2500/dbt-airflow-dataops/actions/workflows/dbt-ci.yml)
[![Python Code Quality](https://github.com/HVK2500/dbt-airflow-dataops/actions/workflows/python-quality.yml/badge.svg)](https://github.com/HVK2500/dbt-airflow-dataops/actions/workflows/python-quality.yml)
[![Deploy Pipeline](https://github.com/HVK2500/dbt-airflow-dataops/actions/workflows/deploy.yml/badge.svg)](https://github.com/HVK2500/dbt-airflow-dataops/actions/workflows/deploy.yml)

End-to-end **DataOps** data transformation pipeline extracting from **SQL Server (`AdventureWorks2014`)**, transforming through a **Medallion Architecture (Bronze → Silver → Gold)** with **DBT**, orchestrating with **Apache Airflow**, and automating quality gates and multi-environment deployments with **GitHub Actions**.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Source["Source Database"]
        AW["SQL Server 2019\nAdventureWorks2014\n(Sales, Production, Person)"]
    end

    subgraph DBT["DBT Medallion Layers"]
        B["Bronze Layer\n(4 Views)\nRaw Ingestion & Freshness"]
        S["Silver Layer\n(5 Models)\nCleaning & Business Logic"]
        G["Gold Layer\n(5 Tables)\nAnalytics Marts & KPIs"]
        T["186 Automated Tests\nSchema + 4 Custom Generic\n+ 2 Singular Reconciliation"]
        B --> S --> G
        G -.-> T
    end

    subgraph Orchestration["Apache Airflow"]
        DAG["dbt_transform DAG (@daily)\n10 Layered Tasks + Retries\n+ Failure Alerts (Logs/Slack)"]
        PG["PostgreSQL 13\nAirflow Metadata"]
        DAG --- PG
    end

    subgraph CICD["GitHub Actions CI/CD"]
        CI["CI on PR\nSQLFluff, Black, Flake8,\nPR Checks, dbt compile/test"]
        CD["CD on Merge\ndevelop -> dev schemas\nmain -> prod_* schemas\nBackup, Health Check, Rollback"]
    end

    AW --> B
    DAG --> DBT
    CI --> CD
    CD --> DBT
```

Detailed diagrams and lineage: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

---

## Tech Stack

| Component | Technology |
|---|---|
| Source & Target Warehouse | Microsoft SQL Server 2019 (`AdventureWorks2014`) |
| Transformation & Testing | DBT Core `1.8.7` + `dbt-sqlserver 1.8.7` + `dbt_utils` |
| Orchestration | Apache Airflow (`LocalExecutor` + PostgreSQL 13 metadata) |
| Containerization | Docker & Docker Compose |
| CI/CD & Quality Gates | GitHub Actions, SQLFluff, Black, Flake8, Pre-commit |

---

## Data Models & Automated Testing Summary

- **14 DBT Models** across 3 layers:
  - **Bronze (`bronze` / `prod_bronze`):** `brnz_customers`, `brnz_products`, `brnz_sales_orders`, `brnz_example`
  - **Silver (`silver` / `prod_silver`):** `slvr_customers`, `slvr_products`, `slvr_sales_orders`, `slvr_customer_metrics`, `slvr_product_performance`
  - **Gold (`gold` / `prod_gold`):** `gld_customer_metrics`, `gld_customer_analytics`, `gld_product_performance`, `gld_product_analytics`, `gld_sales_summary`
- **186 Automated Data Tests** (100% passing on both `dev` and `prod` targets):
  - Built-in schema tests: `not_null`, `unique`, `relationships`, `accepted_values`, `dbt_utils.unique_combination_of_columns`
  - **4 Custom Generic Tests** (`dbt/tests/generic/`): `positive_value`, `non_negative`, `date_not_in_future`, `column_gte_other_column`
  - **2 Singular Business Logic Tests** (`dbt/tests/`): `assert_order_dates_logical`, `assert_gold_revenue_matches_silver`
- **6 Source Freshness Checks** configured across `Sales`, `Production`, and `Person` schemas with documented SLAs.

Full testing documentation: [docs/TESTING_GUIDE.md](docs/TESTING_GUIDE.md)

---

## Quick Start (Under 15 Minutes)

### Prerequisites
- Docker & Docker Compose (`docker compose` v2)
- Git
- (Optional) `pre-commit` for local commit hooks

### 1. Clone & Start Containers
```bash
git clone https://github.com/HVK2500/dbt-airflow-dataops.git
cd dbt-airflow-dataops
docker compose up -d
```

### 2. Restore AdventureWorks2014 & Create DBT User
```bash
docker compose exec -T sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'YourStrong@Passw0rd' \
  -Q "IF DB_ID('AdventureWorks2014') IS NULL RESTORE DATABASE AdventureWorks2014 FROM DISK = '/tmp/AdventureWorks2014.bak' WITH MOVE 'AdventureWorks2014_Data' TO '/var/opt/mssql/data/AdventureWorks2014.mdf', MOVE 'AdventureWorks2014_Log' TO '/var/opt/mssql/data/AdventureWorks2014_log.ldf'"

docker compose exec -T sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'YourStrong@Passw0rd' \
  -Q "IF SUSER_ID('imrandbtnew') IS NULL CREATE LOGIN imrandbtnew WITH PASSWORD = 'Imran@12345', CHECK_POLICY = OFF;"

docker compose exec -T sqlserver /opt/mssql-tools/bin/sqlcmd -S localhost -U sa -P 'YourStrong@Passw0rd' -d AdventureWorks2014 \
  -Q "IF USER_ID('imrandbtnew') IS NULL CREATE USER imrandbtnew FOR LOGIN imrandbtnew; ALTER ROLE db_owner ADD MEMBER imrandbtnew;"
```

### 3. Run DBT Pipeline Locally
```bash
docker compose exec dbt dbt deps
docker compose exec dbt dbt source freshness
docker compose exec dbt dbt run --target dev
docker compose exec dbt dbt test --target dev
docker compose exec dbt dbt docs generate --target dev
```

### 4. Access Airflow UI
- URL: `http://localhost:8080`
- DAG: `dbt_transform` (scheduled `@daily`, 10 layered tasks with retries and failure callbacks)
- Trigger manually:
  ```bash
  docker compose exec airflow-scheduler airflow dags unpause dbt_transform
  docker compose exec airflow-scheduler airflow dags trigger dbt_transform
  ```

---

## CI/CD & Automated Deployment

| Workflow | Trigger | Purpose |
|---|---|---|
| [dbt-ci.yml](.github/workflows/dbt-ci.yml) | Push / PR to `main`, `develop`, `feature/**` | SQLFluff lint, SQL Server restore, `dbt parse`/`compile`/`freshness`/`run`/`test`/`docs` |
| [python-quality.yml](.github/workflows/python-quality.yml) | Push / PR on Python & Airflow files | `py_compile`, `black --check`, `flake8` |
| [pr-checks.yml](.github/workflows/pr-checks.yml) | PR to `main`, `develop` | Conventional Commit title check, >1MB file check, merge conflict check, PR size report |
| [deploy.yml](.github/workflows/deploy.yml) | Push to `develop` (`dev`) or `main` (`prod`), or manual `workflow_dispatch` | Pre-deploy backup, `dbt deps`/`parse`/`freshness`/`run`/`test`, Gold row-count health check, auto-rollback on failure, deployment summary & Slack notification |

Full deployment & rollback procedures: [docs/DEPLOYMENT_RUNBOOK.md](docs/DEPLOYMENT_RUNBOOK.md)

---

## Troubleshooting

- **Airflow `permission denied` on Docker socket (Linux):** Ensure `group_add` in `docker-compose.yml` matches the host `docker` group GID (`getent group docker`). See [SETUP_LINUX_NOTES.md](SETUP_LINUX_NOTES.md).
- **Port 1433 already in use:** `docker-compose.yml` maps host port `14330 -> 1433` to avoid conflicts with other local SQL Server instances.
- **DBT connection refused:** Verify SQL Server is up (`docker compose ps`) and run `docker compose exec dbt dbt debug --profiles-dir .`.
- **More issues:** See [TROUBLESHOOTING.md](TROUBLESHOOTING.md).

---

## Project Documentation

- [Project Requirements Solution & Evidence Matrix](docs/PROJECT_REQUIREMENTS_SUMMARY.md)
- [Architecture & Lineage](docs/ARCHITECTURE.md) | [Architecture Diagram (PNG)](docs/architecture_diagram.png)
- [Testing & Data Quality Guide](docs/TESTING_GUIDE.md)
- [Deployment Runbook & Rollback Guide](docs/DEPLOYMENT_RUNBOOK.md)
- [Presentation Slides (HTML)](presentation.html)
- [Video Demo (YouTube)](https://youtu.be/nF4Wu8NIlEY)
- [Linux Setup Notes](SETUP_LINUX_NOTES.md)
- [Troubleshooting Guide](TROUBLESHOOTING.md)

---

## Author & Individual Contributions

| Student Name | Student ID (MSSV) | Contribution | Responsibilities |
|---|---|---|---|
| **Hồ Văn Khải** | `23127059` | 100% (Solo Project) | DBT Medallion models (14 models), Automated testing (186 tests, 4 custom generic, 2 singular, 6 freshness SLAs), Airflow 10-task DAG & alerting, GitHub Actions CI/CD & multi-env rollback, SonarCloud hardening, Documentation, Slides & Video Demo |
