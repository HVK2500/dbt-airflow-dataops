# DataOps Project Requirements — Solution & Evidence Matrix

- **Author:** Hồ Văn Khải (MSSV: `23127059` — Solo Project)
- **Repository:** https://github.com/HVK2500/dbt-airflow-dataops
- **Video Demo (YouTube, 5m 32s, 1080p):** https://youtu.be/nF4Wu8NIlEY
- **Reference Rubric:** [4. DATAOPS_PROJECT_REQUIREMENTS.md](../4.%20DATAOPS_PROJECT_REQUIREMENTS.md)

This document maps every requirement across **Parts 1–5** (100 points) and **Bonus Features** directly to real source code, configuration files, and verified execution evidence in this repository for straightforward fact-checking.

---

## Executive Scorecard

| Part | Weight | Status | Primary Evidence |
|---|---:|:---:|---|
| **Part 1: DBT Data Models** | 25 pts | Complete | 14 Medallion models (4 Bronze, 5 Silver, 5 Gold), multi-env schema macro, `dbt run` 14/14 PASS |
| **Part 2: Automated Testing** | 20 pts | Complete | 186/186 `dbt test` PASS (schema tests + 4 custom generic + 2 singular) + 6 source freshness checks |
| **Part 3: Airflow Orchestration** | 15 pts | Complete | `airflow/dags/dbt_dag.py` (10 layered tasks, `@daily`, exponential retries, JSON + Slack failure callback, `doc_md`) |
| **Part 4: CI/CD & Deployment Automation** | 35 pts | Complete | 4 GitHub Actions workflows (12/12 recent runs `success`), Dev/Prod auto-deploy, backup/health-check/rollback, SonarCloud Passed |
| **Part 5: Documentation & Presentation** | 5 pts | Complete | `README.md`, `docs/ARCHITECTURE.md`, `docs/architecture_diagram.png`, `docs/TESTING_GUIDE.md`, `docs/DEPLOYMENT_RUNBOOK.md`, `presentation.html` (12 slides) |
| **Bonus: Video Demo & Multi-Env Setup** | +10 pts | Complete | YouTube demo (`5m 32s`), isolated `dev` vs `prod_*` schemas |

---

## Part 1: DBT Data Models (25 points)

### 1.1 Bronze Layer (8 points)
**Requirements:** Extract ≥3 source tables from AdventureWorks, implement basic cleaning/standardization, add source freshness checks, document all columns.

**How we solved it:**
- Extracted **6 AdventureWorks2014 source tables** across 3 schemas (`Sales.SalesOrderHeader`, `Sales.SalesOrderDetail`, `Sales.Customer`, `Production.Product`, `Production.ProductSubcategory`, `Person.Person`) into **4 Bronze views**:
  - `dbt/models/bronze/brnz_customers.sql`
  - `dbt/models/bronze/brnz_products.sql`
  - `dbt/models/bronze/brnz_sales_orders.sql`
  - `dbt/models/bronze/brnz_example.sql`
- Configured `materialized: view` and `+schema: bronze` in `dbt/dbt_project.yml`.
- Documented all columns and tests in `dbt/models/bronze/schema.yml` and configured `loaded_at_field` + freshness thresholds in `dbt/models/bronze/src_adventureworks.yml`.

**Real Code Evidence (`dbt/models/bronze/brnz_sales_orders.sql`, lines 1–27):**
```sql
with sales_order_header as (
    select
        SalesOrderID as sales_order_id,
        OrderDate as order_date,
        DueDate as due_date,
        ShipDate as ship_date,
        Status as status,
        OnlineOrderFlag as online_order_flag,
        SalesOrderNumber as sales_order_number,
        PurchaseOrderNumber as purchase_order_number,
        CustomerID as customer_id,
        SalesPersonID as sales_person_id,
        TerritoryID as territory_id
    from {{ source('adventureworks', 'SalesOrderHeader') }}
),

sales_order_detail as (
    select
        SalesOrderDetailID as order_detail_id,
        SalesOrderID as sales_order_id,
        ProductID as product_id,
        OrderQty as order_qty,
        UnitPrice as unit_price,
        UnitPriceDiscount as unit_price_discount,
        LineTotal as line_total
    from {{ source('adventureworks', 'SalesOrderDetail') }}
)
```

---

### 1.2 Silver Layer (8 points)
**Requirements:** Create ≥2 silver models, implement business logic transformations, join/reference bronze models, add appropriate tests.

**How we solved it:**
- Built **5 Silver models** (`slvr_customers`, `slvr_products`, `slvr_sales_orders`, `slvr_customer_metrics`, `slvr_product_performance`) implementing null coalescing (`Unknown`, `N/A`, `Uncategorized`), channel standardization (`Online`/`Offline`), derived amounts (`gross_amount`, `effective_unit_price`, `has_discount`), invalid-row filtering (`order_qty > 0 and unit_price >= 0`), and intermediate entity aggregations (`DATEDIFF` tenure, LTV).

**Real Code Evidence (`dbt/models/silver/slvr_sales_orders.sql`, lines 19–43):**
```sql
        case 
            when online_order_flag = 1 then 'Online'
            else 'Offline'
        end as order_channel,
        sales_order_number,
        purchase_order_number,
        customer_id,
        sales_person_id,
        territory_id,
        product_id,
        order_qty,
        unit_price,
        unit_price_discount,
        line_total,
        -- Calculated fields
        unit_price * order_qty as gross_amount,
        line_total / nullif(order_qty, 0) as effective_unit_price,
        case 
            when unit_price_discount > 0 then 1
            else 0
        end as has_discount
    from bronze_sales
    where order_qty > 0
        and unit_price >= 0
```

---

### 1.3 Gold Layer & Multi-Environment Optimization (9 points)
**Requirements:** Create ≥2 business-ready mart models, implement aggregations and metrics, optimize for query performance, ensure models are analysis-ready.

**How we solved it:**
- Built **5 Gold mart tables** (`+materialized: table` in `dbt/dbt_project.yml` for fast BI reads):
  - `gld_sales_summary.sql` — daily sales, unique customers, online/offline order split, discounted revenue
  - `gld_customer_metrics.sql` — customer order counts, total revenue, discount usage
  - `gld_customer_analytics.sql` — LTV segmentation (`High Value`/`Medium Value`/`Low Value`) & tenure classification (`Loyal`/`Regular`/`New`)
  - `gld_product_performance.sql` — product profitability & `profit_margin_pct`
  - `gld_product_analytics.sql` — revenue-based performance tiering (`Top Seller`/`Good Seller`/`Low Seller`/`No Sales`)
- Added `dbt/macros/generate_schema_name.sql` so `dev` builds into `bronze`/`silver`/`gold` while `prod` builds into isolated `prod_bronze`/`prod_silver`/`prod_gold` schemas.

**Real Code Evidence (`dbt/macros/generate_schema_name.sql`, lines 1–10):**
```jinja
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if target.name == 'prod' and custom_schema_name is not none -%}
        prod_{{ custom_schema_name | trim }}
    {%- elif custom_schema_name is not none -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ default_schema }}
    {%- endif -%}
{%- endmacro %}
```

**Verified Execution Evidence (`docker compose exec -T dbt dbt run --target prod`):**
```text
Finished running 6 view models, 8 table models in 0 hours 0 minutes and 2.02 seconds (2.02s).
Completed successfully
Done. PASS=14 WARN=0 ERROR=0 SKIP=0 TOTAL=14
```

---

## Part 2: Automated Testing (20 points)

### 2.1 Schema Tests (8 points)
**Requirements:** `not_null` on primary keys, `unique` on identifiers, `relationships` on foreign keys, `accepted_values` where appropriate.

**How we solved it:**
- Added comprehensive schema test coverage across all 14 models in `dbt/models/bronze/schema.yml`, `dbt/models/silver/schema.yml`, and `dbt/models/gold/schema.yml`, including `not_null`, `unique`, `relationships`, `accepted_values`, and composite key uniqueness (`dbt_utils.unique_combination_of_columns`).

**Real Code Evidence (`dbt/models/silver/schema.yml`, lines 102–130):**
```yaml
      - name: order_channel
        description: Standardized order channel (Online or Offline)
        tests:
          - not_null
          - accepted_values:
              values: ['Online', 'Offline']
      - name: customer_id
        description: Foreign key to slvr_customers
        tests:
          - not_null
          - relationships:
              to: ref('slvr_customers')
              field: customer_id
      - name: product_id
        description: Foreign key to slvr_products
        tests:
          - not_null
          - relationships:
              to: ref('slvr_products')
              field: product_id
```

---

### 2.2 Custom Generic & Business Logic Tests (7 points)
**Requirements:** Create ≥3 custom generic tests, implement business logic validation tests, add data quality checks (positive values, date ranges).

**How we solved it:**
- Created **4 custom generic tests** in `dbt/tests/generic/`:
  1. `test_positive_value.sql` (`column_name <= 0`)
  2. `test_non_negative.sql` (`column_name < 0`)
  3. `test_date_not_in_future.sql` (`column_name > getdate()`)
  4. `test_column_gte_other_column.sql` (`column_name < other_column`)
- Created **2 singular business logic tests** in `dbt/tests/`:
  1. `assert_order_dates_logical.sql` — ensures `due_date >= order_date` and `ship_date >= order_date`
  2. `assert_gold_revenue_matches_silver.sql` — reconciles total Gold daily revenue against Silver `SUM(line_total)` within `0.01`

**Real Code Evidence (`dbt/tests/generic/test_column_gte_other_column.sql`):**
```sql
{% test column_gte_other_column(model, column_name, other_column) %}

select *
from {{ model }}
where {{ column_name }} is not null
  and {{ other_column }} is not null
  and {{ column_name }} < {{ other_column }}

{% endtest %}
```

**Real Code Evidence (`dbt/tests/assert_gold_revenue_matches_silver.sql`):**
```sql
with silver_total as (
    select coalesce(sum(line_total), 0) as total_rev
    from {{ ref('slvr_sales_orders') }}
),
gold_total as (
    select coalesce(sum(total_revenue), 0) as total_rev
    from {{ ref('gld_sales_summary') }}
)
select
    s.total_rev as silver_revenue,
    g.total_rev as gold_revenue,
    abs(s.total_rev - g.total_rev) as diff
from silver_total s
cross join gold_total g
where abs(s.total_rev - g.total_rev) > 0.01
```

**Verified Execution Evidence (`docker compose exec -T dbt dbt test --target dev` & `--target prod`):**
```text
Finished running 186 data tests in 0 hours 0 minutes and 3.83 seconds (3.83s).
Completed successfully
Done. PASS=186 WARN=0 ERROR=0 SKIP=0 TOTAL=186
```

---

### 2.3 Source Freshness (5 points)
**Requirements:** Configure freshness checks for all sources, set warning/error thresholds, document expected data latency.

**How we solved it:**
- Configured `loaded_at_field: ModifiedDate` and `freshness` thresholds across all 6 active source tables in `dbt/models/bronze/src_adventureworks.yml`, documenting operational SLAs (`24 hours` for Sales/Person, `7 days` for Production) and explaining the static-dataset `error_after` guard (`10000 days`) for historical AdventureWorks2014 data.

**Real Code Evidence (`dbt/models/bronze/src_adventureworks.yml`, lines 3–18):**
```yaml
sources:
  - name: adventureworks
    description: >
      AdventureWorks2014 Sales schema tables. Expected production data latency:
      24 hours (daily batch sync). Note: AdventureWorks2014 is a historical sample
      dataset (2011-2014), so warn_after flags operational SLA breaches (24h) while
      error_after is set to 10000 days to avoid false-positive pipeline blocks on static data.
    database: AdventureWorks2014
    schema: Sales
    loaded_at_field: ModifiedDate
    freshness:
      warn_after: {count: 24, period: hour}
      error_after: {count: 10000, period: day}
```

---

## Part 3: Airflow Orchestration (15 points)

**Requirements:** DAG running DBT models in correct order, proper task dependencies, daily/hourly scheduling, error handling & retry logic, data quality checks in pipeline, failure notifications, DAG documentation.

**How we solved it:**
- Upgraded `airflow/dags/dbt_dag.py` (`dbt_transform`) into a **10-task Medallion DAG** with fail-fast quality gates between every layer, `@daily` schedule, 2 retries with exponential backoff, 30-minute task timeout, Markdown `doc_md`, and `on_failure_callback` (`send_failure_notification`) that logs structured JSON alerts to `/opt/airflow/logs/alerts/` and posts to Slack when `SLACK_WEBHOOK_URL` is configured.

**Real Code Evidence (`airflow/dags/dbt_dag.py`, lines 110–194):**
```python
default_args = {
    "owner": "dataops-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": send_failure_notification,
}

with DAG(
    dag_id="dbt_transform",
    default_args=default_args,
    description="Daily Medallion DBT transformation and data quality pipeline on SQL Server",
    doc_md=DAG_DOC_MD,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["dbt", "sqlserver", "dataops", "medallion"],
    on_success_callback=log_pipeline_success,
) as dag:
    ...
    (
        dbt_deps
        >> dbt_source_freshness
        >> dbt_run_bronze
        >> dbt_test_bronze
        >> dbt_run_silver
        >> dbt_test_silver
        >> dbt_run_gold
        >> dbt_test_gold
        >> dbt_test_singular
        >> dbt_docs_generate
    )
```

**Verified Execution Evidence (`airflow dags list-import-errors` & `airflow tasks list dbt_transform --tree`):**
```text
No data found
<Task(BashOperator): dbt_deps>
    <Task(BashOperator): dbt_source_freshness>
        <Task(BashOperator): dbt_run_bronze>
            <Task(BashOperator): dbt_test_bronze>
                <Task(BashOperator): dbt_run_silver>
                    <Task(BashOperator): dbt_test_silver>
                        <Task(BashOperator): dbt_run_gold>
                            <Task(BashOperator): dbt_test_gold>
                                <Task(BashOperator): dbt_test_singular>
                                    <Task(BashOperator): dbt_docs_generate>
```

---

## Part 4: CI/CD Pipeline & Deployment Automation (35 points)

### 4.1 Continuous Integration — CI Workflows (10 points)
**Requirements:** DBT compilation & test on PRs, Python linting (`flake8`, `black`), SQL linting (`sqlfluff`), PR validation (title format, file size, conflicts), automated docs generation.

**How we solved it:**
- `.github/workflows/dbt-ci.yml`: Runs `sqlfluff lint models/ --config .sqlfluff`, then spins up a real `mcr.microsoft.com/mssql/server:2019-latest` container, restores `AdventureWorks2014.bak`, and executes `dbt deps`, `dbt parse`, `dbt compile`, `dbt source freshness`, `dbt run`, `dbt test` (186 tests), and `dbt docs generate` + uploads artifacts (`dbt-ci-artifacts`).
- `.github/workflows/python-quality.yml`: Runs `python -m py_compile airflow/dags/*.py`, `black --check --line-length=120 airflow/dags/`, and `flake8 airflow/dags/ --max-line-length=120`.
- `.github/workflows/pr-checks.yml`: Enforces Conventional Commits PR title regex (using `env:` binding to prevent script injection), blocks files >1MB, checks for merge conflict markers (`^<{7} `), and posts changed DBT models & PR size into `$GITHUB_STEP_SUMMARY`.
- `.pre-commit-config.yaml`: Configures local pre-commit hooks (`trailing-whitespace`, `end-of-file-fixer`, `check-yaml`, `check-added-large-files`, `black`, `flake8`).

**Real Code Evidence (`.github/workflows/pr-checks.yml`, lines 18–26):**
```yaml
      - name: Check PR title format (Conventional Commits)
        env:
          PR_TITLE: ${{ github.event.pull_request.title }}
        run: |
          if [[ ! "$PR_TITLE" =~ ^(feat|fix|docs|style|refactor|test|chore|ci|perf)(\(.+\))?: ]]; then
            echo "::error::PR title must follow Conventional Commits format (e.g. 'feat: add gold mart model')"
            exit 1
          fi
          echo "PR title format OK: $PR_TITLE"
```

---

### 4.2 Continuous Deployment — Automated Deployment (20 points)
**Requirements:** Auto-trigger on merge to `develop`/`main`, `dbt deps` → `dbt run` → `dbt test`, environment-specific deployments (`dev` vs `prod`), notifications, status badges, rollback capability, pre-deploy validation & post-deploy health checks.

**How we solved it:**
- `.github/workflows/deploy.yml`:
  - Auto-routes `develop` → `target=dev` (`bronze/silver/gold`) and `main` → `target=prod` (`prod_bronze/prod_silver/prod_gold`).
  - Creates a SQL Server backup snapshot (`/tmp/pre_deploy_backup.bak`) before deployment.
  - Executes pre-deployment validation (`dbt deps` + `dbt parse`), `dbt source freshness`, `dbt run --target <env>`, and `dbt test --target <env>`.
  - Runs **Post-Deployment Health Checks** verifying row counts across all 5 Gold mart tables.
  - Implements **Automatic Rollback on Failure** (`if: failure()`) restoring `/tmp/pre_deploy_backup.bak`, plus **Manual Rollback** via `workflow_dispatch` (`rollback_ref` Git SHA/tag).
  - Publishes a Markdown Deployment Report to `$GITHUB_STEP_SUMMARY`, uploads 30-day deployment logs & docs artifacts, and sends optional Slack alerts.
  - Displays live CI/CD status badges at the top of `README.md`.

**Real Code Evidence (`.github/workflows/deploy.yml`, lines 165–176):**
```yaml
      - name: Automatic Rollback on Failure
        if: failure()
        run: |
          echo "::warning::Deployment failed! Executing automatic database rollback from pre_deploy_backup.bak..."
          SQLCMD="/opt/mssql-tools/bin/sqlcmd"
          if ! docker exec sqlserver test -x "$SQLCMD"; then
            SQLCMD="/opt/mssql-tools18/bin/sqlcmd -C"
          fi
          docker exec sqlserver bash -c "$SQLCMD -S localhost -U sa -P 'YourStrong@Passw0rd' -Q \"
            ALTER DATABASE AdventureWorks2014 SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
            RESTORE DATABASE AdventureWorks2014 FROM DISK = '/tmp/pre_deploy_backup.bak' WITH REPLACE;
            ALTER DATABASE AdventureWorks2014 SET MULTI_USER;
          \"" || echo "Rollback skipped (SQL Server not initialized)."
```

---

### 4.3 Documentation, Monitoring & Verified GitHub Evidence (5 points)
- Deployment process, rollback procedures, and monitoring metrics are documented in `docs/DEPLOYMENT_RUNBOOK.md` and `README.md`.
- **Verified Pull Requests (GitFlow):**
  - PR #1 (`feature/dataops-ci-cd` → `develop`, MERGED): https://github.com/HVK2500/dbt-airflow-dataops/pull/1
  - PR #2 (`develop` → `main`, MERGED): https://github.com/HVK2500/dbt-airflow-dataops/pull/2
  - PR #3 (`fix/sonar-security-hardening` → `main`, MERGED — 4/4 checks PASS incl. SonarCloud): https://github.com/HVK2500/dbt-airflow-dataops/pull/3
- **Verified Green GitHub Actions Runs (12/12 recent runs `success`):**
  - `Deploy Pipeline` (`main` / `prod`): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50598309684
  - `DBT CI Pipeline` (`main`): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50598309702
  - `Deploy Pipeline` (`develop` / `dev`): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50598312504
  - `DBT CI Pipeline` (`develop`): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50598312641
  - `Pull Request Checks` (PR #3): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50585153122

---

## Part 5: Documentation & Presentation (5 points) + Bonus

| Deliverable | File / URL | Fact-Check Details |
|---|---|---|
| Comprehensive README | [README.md](../README.md) | Live CI/CD badges, Mermaid architecture diagram, 15-min Quick Start, Troubleshooting, Author/Contribution table (`23127059`) |
| Architecture Documentation & Diagram | [docs/ARCHITECTURE.md](ARCHITECTURE.md) & [docs/architecture_diagram.png](architecture_diagram.png) | Full Medallion lineage, multi-env schema table, Airflow DAG graph, Docker topology, and `1920x1080` PNG diagram |
| Testing Documentation | [docs/TESTING_GUIDE.md](TESTING_GUIDE.md) | Inventory of all 186 tests, 4 custom generic macros, 2 singular reconciliation tests, and 6 source freshness SLAs |
| Deployment Runbook | [docs/DEPLOYMENT_RUNBOOK.md](DEPLOYMENT_RUNBOOK.md) | GitFlow diagram, 9-step CD workflow, automatic & manual rollback procedures, monitoring & Slack alerts |
| Setup & Troubleshooting | [SETUP_LINUX_NOTES.md](../SETUP_LINUX_NOTES.md) & [TROUBLESHOOTING.md](../TROUBLESHOOTING.md) | macOS + Ubuntu 24.04 Docker setup notes and common error resolutions |
| 15-Minute Presentation Deck | [presentation.html](../presentation.html) | 12-slide self-contained HTML deck (16:9 fixed stage, 0 overflow verified) covering Overview, Architecture, Decisions, Challenges & Solutions, Live Demo, Lessons Learned |
| Video Demo (+5 Bonus) | https://youtu.be/nF4Wu8NIlEY | 5m 32s, 1080p 30fps, Vietnamese deep-male voiceover + subtitles, showing end-to-end Docker/DBT execution, DBT Docs Lineage, Airflow UI, and GitHub Actions CI/CD |
