# Automated Testing & Data Quality Guide

The DBT project enforces **186 automated data tests** plus **6 source freshness checks** across all 14 models.

---

## 1. Schema Tests (`schema.yml`)

Configured in `dbt/models/{bronze,silver,gold}/schema.yml`:

| Test Type | Purpose | Examples |
|---|---|---|
| `not_null` | Ensures primary keys, foreign keys, and required metrics are populated | `CustomerID`, `ProductID`, `sales_order_id`, `total_revenue` |
| `unique` | Enforces entity uniqueness on single-column keys | `brnz_customers.CustomerID`, `gld_sales_summary.order_date` |
| `dbt_utils.unique_combination_of_columns` | Enforces composite primary key uniqueness | `(sales_order_id, order_detail_id)` in `brnz_sales_orders` & `slvr_sales_orders` |
| `relationships` | Enforces referential integrity across models | `slvr_sales_orders.customer_id -> slvr_customers.customer_id`, `product_id -> slvr_products.product_id` |
| `accepted_values` | Validates categorical domains and flags | `order_channel in ('Online', 'Offline')`, `customer_segment in ('High Value', 'Medium Value', 'Low Value')`, `product_performance in ('Top Seller', 'Good Seller', 'Low Seller', 'No Sales')` |

---

## 2. Custom Generic Tests (`dbt/tests/generic/`)

| Macro | File | Validation Rule |
|---|---|---|
| `positive_value` | `test_positive_value.sql` | Fails if non-null value is `<= 0` (e.g., `order_qty`, `total_orders`, daily `total_revenue`) |
| `non_negative` | `test_non_negative.sql` | Fails if non-null value is `< 0` (e.g., `unit_price`, `list_price`, `standard_cost`, `lifetime_value`) |
| `date_not_in_future` | `test_date_not_in_future.sql` | Fails if timestamp/date exceeds `GETDATE()` (e.g., `order_date`, `last_modified_date`) |
| `column_gte_other_column` | `test_column_gte_other_column.sql` | Fails if `column_name < other_column` (e.g., `due_date >= order_date`, `last_order_date >= first_order_date`) |

---

## 3. Singular Business Logic Tests (`dbt/tests/`)

1. **`assert_order_dates_logical.sql`**: Verifies no sales order has `due_date < order_date` or `ship_date < order_date`.
2. **`assert_gold_revenue_matches_silver.sql`**: Reconciles total revenue in `gld_sales_summary` against `SUM(line_total)` in `slvr_sales_orders` (tolerance `<= 0.01`).

---

## 4. Source Freshness SLAs (`dbt/models/bronze/src_adventureworks.yml`)

| Source Schema | Tables | `loaded_at_field` | Expected Production Latency (`warn_after`) | Static Dataset Guard (`error_after`) |
|---|---|---|---|---|
| `Sales` (`adventureworks`) | `SalesOrderHeader`, `SalesOrderDetail`, `Customer` | `ModifiedDate` | 24 hours | 10,000 days |
| `Production` (`adventureworks_production`) | `Product`, `ProductSubcategory` | `ModifiedDate` | 7 days | 10,000 days |
| `Person` (`adventureworks_person`) | `Person` | `ModifiedDate` | 24 hours | 10,000 days |

> **Note:** Because `AdventureWorks2014` is a historical dataset (2008–2014), `warn_after` surfaces SLA staleness as warnings while `error_after` prevents false-positive CI/CD pipeline failures.

---

## 5. Running Tests Locally

```bash
# Run all 186 tests
docker compose exec dbt dbt test

# Run tests for a specific layer
docker compose exec dbt dbt test --select path:models/bronze
docker compose exec dbt dbt test --select path:models/silver
docker compose exec dbt dbt test --select path:models/gold

# Run only singular business logic tests
docker compose exec dbt dbt test --select test_type:singular

# Run source freshness checks
docker compose exec dbt dbt source freshness
```
