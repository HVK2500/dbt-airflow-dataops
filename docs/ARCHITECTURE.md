# System Architecture & Data Lineage

## 1. Medallion Architecture Lineage

```mermaid
flowchart TD
    subgraph Sources["AdventureWorks2014 Sources"]
        S1["Sales.Customer"]
        S2["Person.Person"]
        S3["Production.Product"]
        S4["Production.ProductSubcategory"]
        S5["Sales.SalesOrderHeader"]
        S6["Sales.SalesOrderDetail"]
    end

    subgraph Bronze["Bronze Layer (Views)"]
        B1["brnz_customers"]
        B2["brnz_products"]
        B3["brnz_sales_orders"]
        B4["brnz_example"]
    end

    subgraph Silver["Silver Layer (Tables & Views)"]
        V1["slvr_customers (table)"]
        V2["slvr_products (table)"]
        V3["slvr_sales_orders (table)"]
        V4["slvr_customer_metrics (view)"]
        V5["slvr_product_performance (view)"]
    end

    subgraph Gold["Gold Layer (Analytics Mart Tables)"]
        G1["gld_customer_metrics"]
        G2["gld_customer_analytics"]
        G3["gld_product_performance"]
        G4["gld_product_analytics"]
        G5["gld_sales_summary"]
    end

    S1 --> B1
    S2 --> B1
    S1 --> B4
    S3 --> B2
    S4 --> B2
    S5 --> B3
    S6 --> B3

    B1 --> V1
    B2 --> V2
    B3 --> V3
    B3 --> V4
    B3 --> V5

    V1 --> G1
    V3 --> G1
    V1 --> G2
    V4 --> G2
    V2 --> G3
    V3 --> G3
    V2 --> G4
    V5 --> G4
    V3 --> G5
```

## 2. Multi-Environment Schema Isolation

Custom schema routing is implemented in `dbt/macros/generate_schema_name.sql`:

| Target | Branch | Bronze Schema | Silver Schema | Gold Schema |
|---|---|---|---|---|
| `dev` | `develop` / `feature/*` | `bronze` | `silver` | `gold` |
| `prod` | `main` | `prod_bronze` | `prod_silver` | `prod_gold` |

## 3. Airflow Orchestration Graph (`dbt_transform`)

```mermaid
flowchart LR
    A["dbt_deps"] --> B["dbt_source_freshness"]
    B --> C["dbt_run_bronze"]
    C --> D["dbt_test_bronze"]
    D --> E["dbt_run_silver"]
    E --> F["dbt_test_silver"]
    F --> G["dbt_run_gold"]
    G --> H["dbt_test_gold"]
    H --> I["dbt_test_singular"]
    I --> J["dbt_docs_generate"]
```

- **Schedule:** `@daily` (`catchup=False`, `max_active_runs=1`)
- **Retry Policy:** 2 retries, 5-minute initial delay with exponential backoff (max 30 minutes)
- **Failure Handling:** `on_failure_callback` logs structured JSON alerts, writes audit files to `/opt/airflow/logs/alerts/`, and posts to Slack when `SLACK_WEBHOOK_URL` is configured.

## 4. Docker Container Topology

All 5 services communicate on the isolated bridge network `dbt_airflow_network`:
- `sqlserver` (`1433` internal, `14330` host): Source & target SQL Server 2019 database
- `postgres` (`5432` internal): Airflow metadata database
- `airflow-webserver` (`8080` host): Airflow UI & REST API
- `airflow-scheduler`: DAG parser & task scheduler (mounts Docker socket to execute DBT commands)
- `dbt`: Python 3.9 + `dbt-sqlserver 1.8.7` + ODBC Driver 18 container
