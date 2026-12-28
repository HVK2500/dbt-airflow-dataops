# Tổng Kết Giải Pháp & Bằng Chứng Theo Project Requirements (DataOps)

- **Tác giả:** Hồ Văn Khải (MSSV: `23127059` — Đồ án cá nhân)
- **Kho mã nguồn GitHub:** https://github.com/HVK2500/dbt-airflow-dataops
- **Video Demo (YouTube, 5 phút 32 giây, 1080p):** https://youtu.be/nF4Wu8NIlEY
- **Tài liệu đề bài gốc:** [4. DATAOPS_PROJECT_REQUIREMENTS.md](../4.%20DATAOPS_PROJECT_REQUIREMENTS.md)

Tài liệu này tổng kết chi tiết cách dự án giải quyết **từng yêu cầu của cả 5 phần (100 điểm)** và **các hạng mục Bonus**, kèm **mã nguồn thực tế (real code)**, **kết quả chạy trực tiếp (logs)** và **đường dẫn GitHub Actions / Pull Request** để giảng viên và người đánh giá có thể đối chiếu (fact-check) trực tiếp với yêu cầu đề bài.

---

## Bảng Tổng Hợp Kết Quả

| Phần | Trọng số | Trạng thái | Bằng chứng chính trong dự án |
|---|---:|:---:|---|
| **Part 1: DBT Data Models** | 25 điểm | Hoàn thành | 14 model Medallion (4 Bronze, 5 Silver, 5 Gold), macro tách schema `dev`/`prod`, `dbt run` đạt **14/14 PASS** |
| **Part 2: Automated Testing** | 20 điểm | Hoàn thành | **186/186 `dbt test` PASS** (schema tests + 4 custom generic tests + 2 singular tests) + 6 source freshness checks |
| **Part 3: Airflow Orchestration** | 15 điểm | Hoàn thành | `airflow/dags/dbt_dag.py` (10 task theo tầng, lịch `@daily`, retry exponential backoff, cảnh báo JSON + Slack, `doc_md`) |
| **Part 4: CI/CD & Deployment Automation** | 35 điểm | Hoàn thành | 4 GitHub Actions workflows (12/12 lượt chạy gần nhất `success`), auto-deploy `dev`/`prod`, backup, health check, auto/manual rollback, SonarCloud Passed |
| **Part 5: Documentation & Presentation** | 5 điểm | Hoàn thành | `README.md`, `docs/ARCHITECTURE.md`, `docs/architecture_diagram.png`, `docs/TESTING_GUIDE.md`, `docs/DEPLOYMENT_RUNBOOK.md`, `presentation.html` (12 slides) |
| **Bonus: Video Demo & Multi-Env Setup** | +10 điểm | Hoàn thành | Video demo YouTube (`5m 32s`, 1080p), tách biệt hoàn toàn schema `dev` và `prod_*` |

---

## Part 1: DBT Data Models (25 điểm)

### 1.1 Tầng Bronze (8 điểm)
**Yêu cầu đề bài:** Trích xuất tối thiểu 3 bảng nguồn từ AdventureWorks, làm sạch và chuẩn hóa cơ bản, bổ sung kiểm tra độ tươi dữ liệu nguồn (source freshness), mô tả đầy đủ các cột.

**Cách giải quyết:**
- Trích xuất **6 bảng nguồn** từ `AdventureWorks2014` trên 3 schema (`Sales.SalesOrderHeader`, `Sales.SalesOrderDetail`, `Sales.Customer`, `Production.Product`, `Production.ProductSubcategory`, `Person.Person`) thành **4 Bronze views**:
  - `dbt/models/bronze/brnz_customers.sql`
  - `dbt/models/bronze/brnz_products.sql`
  - `dbt/models/bronze/brnz_sales_orders.sql`
  - `dbt/models/bronze/brnz_example.sql`
- Cấu hình `+materialized: view` và `+schema: bronze` trong `dbt/dbt_project.yml`.
- Tài liệu hóa đầy đủ các cột và test trong `dbt/models/bronze/schema.yml`, cấu hình `loaded_at_field` và ngưỡng freshness trong `dbt/models/bronze/src_adventureworks.yml`.

**Bằng chứng mã nguồn thực tế (`dbt/models/bronze/brnz_sales_orders.sql`, dòng 1–27):**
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

### 1.2 Tầng Silver (8 điểm)
**Yêu cầu đề bài:** Tạo tối thiểu 2 silver model, áp dụng các phép biến đổi logic nghiệp vụ, join/tham chiếu từ nhiều bronze model, bổ sung test phù hợp.

**Cách giải quyết:**
- Xây dựng **5 Silver models** (`slvr_customers`, `slvr_products`, `slvr_sales_orders`, `slvr_customer_metrics`, `slvr_product_performance`) xử lý giá trị thiếu (`Unknown`, `N/A`, `Uncategorized`), chuẩn hóa kênh bán hàng (`Online`/`Offline`), tính các trường dẫn xuất (`gross_amount`, `effective_unit_price`, `has_discount`), lọc bản ghi bất hợp lệ (`order_qty > 0 and unit_price >= 0`) và tổng hợp chỉ số trung gian theo khách hàng/sản phẩm (`DATEDIFF` tenure, LTV).

**Bằng chứng mã nguồn thực tế (`dbt/models/silver/slvr_sales_orders.sql`, dòng 19–43):**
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

### 1.3 Tầng Gold & Tối ưu Đa môi trường (9 điểm)
**Yêu cầu đề bài:** Tạo tối thiểu 2 mart model sẵn sàng phân tích, xây dựng phép tổng hợp & chỉ số KPI, tối ưu hiệu năng truy vấn.

**Cách giải quyết:**
- Xây dựng **5 bảng Gold mart** với `+materialized: table` trong `dbt/dbt_project.yml` để tối ưu tốc độ truy vấn BI:
  - `gld_sales_summary.sql` — doanh thu theo ngày, số khách hàng duy nhất, tỷ trọng đơn Online/Offline, doanh thu có chiết khấu
  - `gld_customer_metrics.sql` — tổng số đơn, tổng doanh thu, số đơn áp dụng chiết khấu theo khách hàng
  - `gld_customer_analytics.sql` — phân khúc khách hàng theo LTV (`High Value`/`Medium Value`/`Low Value`) và thâm niên (`Loyal`/`Regular`/`New`)
  - `gld_product_performance.sql` — lợi nhuận và biên lợi nhuận `profit_margin_pct` theo sản phẩm
  - `gld_product_analytics.sql` — phân hạng hiệu suất sản phẩm (`Top Seller`/`Good Seller`/`Low Seller`/`No Sales`)
- Bổ sung macro `dbt/macros/generate_schema_name.sql` để môi trường `dev` ghi vào `bronze`/`silver`/`gold`, còn môi trường `prod` tự động cô lập sang `prod_bronze`/`prod_silver`/`prod_gold`.

**Bằng chứng mã nguồn thực tế (`dbt/macros/generate_schema_name.sql`, dòng 1–10):**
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

**Bằng chứng chạy thực tế (`docker compose exec -T dbt dbt run --target prod`):**
```text
Finished running 6 view models, 8 table models in 0 hours 0 minutes and 2.02 seconds (2.02s).
Completed successfully
Done. PASS=14 WARN=0 ERROR=0 SKIP=0 TOTAL=14
```

---

## Part 2: Automated Testing (20 điểm)

### 2.1 Schema Tests (8 điểm)
**Yêu cầu đề bài:** Thêm `not_null` cho khóa chính, `unique` cho định danh, `relationships` cho khóa ngoại, `accepted_values` cho các trường phân loại.

**Cách giải quyết:**
- Phủ đầy đủ schema tests cho toàn bộ 14 model trong `dbt/models/bronze/schema.yml`, `dbt/models/silver/schema.yml`, `dbt/models/gold/schema.yml`, bao gồm `not_null`, `unique`, `relationships`, `accepted_values` và khóa tổ hợp `dbt_utils.unique_combination_of_columns`.

**Bằng chứng mã nguồn thực tế (`dbt/models/silver/schema.yml`, dòng 102–130):**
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

### 2.2 Custom Generic Tests & Kiểm thử Logic Nghiệp vụ (7 điểm)
**Yêu cầu đề bài:** Tạo tối thiểu 3 custom generic tests, cài đặt test kiểm chứng logic nghiệp vụ và kiểm tra chất lượng dữ liệu (giá trị dương, khoảng thời gian hợp lệ).

**Cách giải quyết:**
- Tạo **4 custom generic tests** trong `dbt/tests/generic/`:
  1. `test_positive_value.sql` (kiểm tra giá trị `> 0`)
  2. `test_non_negative.sql` (kiểm tra giá trị `>= 0`)
  3. `test_date_not_in_future.sql` (kiểm tra mốc thời gian không vượt quá `getdate()`)
  4. `test_column_gte_other_column.sql` (kiểm tra `column_name >= other_column`, ví dụ `due_date >= order_date`, `last_order_date >= first_order_date`)
- Tạo **2 singular business logic tests** trong `dbt/tests/`:
  1. `assert_order_dates_logical.sql` — xác minh ngày giao hàng (`ship_date`) và ngày đến hạn (`due_date`) không nhỏ hơn ngày đặt hàng (`order_date`).
  2. `assert_gold_revenue_matches_silver.sql` — đối soát tổng doanh thu bảng `gld_sales_summary` khớp với tổng `line_total` của `slvr_sales_orders` (sai số cho phép `<= 0.01`).

**Bằng chứng mã nguồn thực tế (`dbt/tests/generic/test_column_gte_other_column.sql`):**
```sql
{% test column_gte_other_column(model, column_name, other_column) %}

select *
from {{ model }}
where {{ column_name }} is not null
  and {{ other_column }} is not null
  and {{ column_name }} < {{ other_column }}

{% endtest %}
```

**Bằng chứng mã nguồn thực tế (`dbt/tests/assert_gold_revenue_matches_silver.sql`):**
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

**Bằng chứng chạy thực tế (`docker compose exec -T dbt dbt test --target dev` & `--target prod`):**
```text
Finished running 186 data tests in 0 hours 0 minutes and 3.83 seconds (3.83s).
Completed successfully
Done. PASS=186 WARN=0 ERROR=0 SKIP=0 TOTAL=186
```

---

### 2.3 Source Freshness (5 điểm)
**Yêu cầu đề bài:** Cấu hình kiểm tra độ tươi dữ liệu cho toàn bộ bảng nguồn, thiết lập ngưỡng warning/error và tài liệu hóa độ trễ kỳ vọng.

**Cách giải quyết:**
- Cấu hình `loaded_at_field: ModifiedDate` và khối `freshness` cho cả 6 bảng nguồn trong `dbt/models/bronze/src_adventureworks.yml`, ghi rõ SLA vận hành (`24 giờ` cho Sales/Person, `7 ngày` cho Production) và giải thích ngưỡng `error_after: 10000 days` để tránh báo lỗi giả trên tập dữ liệu lịch sử tĩnh AdventureWorks2014.

**Bằng chứng mã nguồn thực tế (`dbt/models/bronze/src_adventureworks.yml`, dòng 3–18):**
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

## Part 3: Airflow Orchestration (15 điểm)

**Yêu cầu đề bài:** Xây dựng DAG chạy DBT theo đúng thứ tự, thiết lập phụ thuộc task, lập lịch chạy (daily/hourly), xử lý lỗi & retry, tích hợp kiểm tra chất lượng dữ liệu trong pipeline, gửi thông báo khi lỗi và viết tài liệu cho DAG.

**Cách giải quyết:**
- Nâng cấp `airflow/dags/dbt_dag.py` (`dbt_transform`) thành **DAG 10 task theo tầng Medallion** với các cổng kiểm thử chặn lỗi giữa từng tầng, lịch chạy `@daily`, retry 2 lần với exponential backoff, giới hạn timeout 30 phút, tài liệu `doc_md` hiển thị trực tiếp trên Airflow UI, và hàm `on_failure_callback` (`send_failure_notification`) tự động ghi file JSON cảnh báo vào `/opt/airflow/logs/alerts/` đồng thời gửi thông báo qua Slack Webhook nếu có biến `SLACK_WEBHOOK_URL`.

**Bằng chứng mã nguồn thực tế (`airflow/dags/dbt_dag.py`, dòng 110–194):**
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

**Bằng chứng kiểm tra thực tế trên container Airflow (`airflow dags list-import-errors` & `airflow tasks list dbt_transform --tree`):**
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

## Part 4: CI/CD Pipeline & Deployment Automation (35 điểm)

### 4.1 Continuous Integration — CI Workflows (10 điểm)
**Yêu cầu đề bài:** Biên dịch và chạy test DBT trên Pull Request, lint mã nguồn Python (`flake8`, `black`), lint SQL (`sqlfluff`), kiểm tra hợp lệ PR (định dạng tiêu đề, kích thước file, xung đột merge), tự động sinh tài liệu DBT.

**Cách giải quyết:**
- `.github/workflows/dbt-ci.yml`: Chạy `sqlfluff lint models/ --config .sqlfluff`, sau đó dựng trực tiếp container `mcr.microsoft.com/mssql/server:2019-latest`, khôi phục `AdventureWorks2014.bak`, rồi chạy đầy đủ `dbt deps`, `dbt parse`, `dbt compile`, `dbt source freshness`, `dbt run`, `dbt test` (186 tests) và `dbt docs generate` + upload artifact (`dbt-ci-artifacts`).
- `.github/workflows/python-quality.yml`: Chạy `python -m py_compile airflow/dags/*.py`, `black --check --line-length=120 airflow/dags/` và `flake8 airflow/dags/ --max-line-length=120`.
- `.github/workflows/pr-checks.yml`: Kiểm tra tiêu đề PR theo chuẩn Conventional Commits (truyền qua `env:` để tránh lỗi script injection), chặn file >1MB, phát hiện dấu xung đột merge (`^<{7} `) và xuất tóm tắt các model DBT thay đổi vào `$GITHUB_STEP_SUMMARY`.
- `.pre-commit-config.yaml`: Cấu hình pre-commit hooks cục bộ (`trailing-whitespace`, `end-of-file-fixer`, `check-yaml`, `check-added-large-files`, `black`, `flake8`).

**Bằng chứng mã nguồn thực tế (`.github/workflows/pr-checks.yml`, dòng 18–26):**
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

### 4.2 Continuous Deployment — Tự động hóa Triển khai (20 điểm)
**Yêu cầu đề bài:** Tự động kích hoạt khi merge vào `develop`/`main`, chạy `dbt deps` → `dbt run` → `dbt test`, triển khai theo môi trường (`dev` vs `prod`), thông báo kết quả, huy hiệu trạng thái trên README, cơ chế rollback, kiểm tra trước và sau triển khai.

**Cách giải quyết:**
- `.github/workflows/deploy.yml`:
  - Tự động ánh xạ `develop` → `target=dev` (`bronze/silver/gold`) và `main` → `target=prod` (`prod_bronze/prod_silver/prod_gold`).
  - Tạo bản sao lưu cơ sở dữ liệu (`/tmp/pre_deploy_backup.bak`) trước khi triển khai.
  - Thực hiện kiểm tra tiền triển khai (`dbt deps` + `dbt parse`), `dbt source freshness`, `dbt run --target <env>` và `dbt test --target <env>`.
  - Thực hiện **Post-Deployment Health Checks** truy vấn số lượng bản ghi của cả 5 bảng Gold mart.
  - Tích hợp **Automatic Rollback on Failure** (`if: failure()`) tự động khôi phục từ `/tmp/pre_deploy_backup.bak`, cùng **Manual Rollback** thông qua `workflow_dispatch` theo mã commit/tag (`rollback_ref`).
  - Xuất báo cáo triển khai vào `$GITHUB_STEP_SUMMARY`, lưu artifact log & docs trong 30 ngày và hỗ trợ gửi thông báo Slack.
  - Gắn 3 huy hiệu trạng thái CI/CD trực tiếp trên đầu `README.md`.

**Bằng chứng mã nguồn thực tế (`.github/workflows/deploy.yml`, dòng 165–176):**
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

### 4.3 Tài liệu Vận hành, Giám sát & Bằng chứng GitHub Thực tế (5 điểm)
- Quy trình triển khai, hướng dẫn rollback tự động/thủ công và giám sát được viết chi tiết trong `docs/DEPLOYMENT_RUNBOOK.md` và `README.md`.
- **Các Pull Request đã thực hiện theo GitFlow:**
  - PR #1 (`feature/dataops-ci-cd` → `develop`, ĐÃ MERGE): https://github.com/HVK2500/dbt-airflow-dataops/pull/1
  - PR #2 (`develop` → `main`, ĐÃ MERGE): https://github.com/HVK2500/dbt-airflow-dataops/pull/2
  - PR #3 (`fix/sonar-security-hardening` → `main`, ĐÃ MERGE — 4/4 checks PASS bao gồm SonarCloud): https://github.com/HVK2500/dbt-airflow-dataops/pull/3
- **Các lượt chạy GitHub Actions xanh thực tế (12/12 lượt gần nhất đều `success`):**
  - `Deploy Pipeline` (`main` / `prod`): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50598309684
  - `DBT CI Pipeline` (`main`): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50598309702
  - `Deploy Pipeline` (`develop` / `dev`): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50598312504
  - `DBT CI Pipeline` (`develop`): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50598312641
  - `Pull Request Checks` (PR #3): https://github.com/HVK2500/dbt-airflow-dataops/actions/runs/50585153122

---

## Part 5: Documentation & Presentation (5 điểm) + Bonus

| Hạng mục bàn giao | Tệp / Đường dẫn | Chi tiết đối chiếu (Fact-check) |
|---|---|---|
| Tài liệu README tổng quan | [README.md](../README.md) | Huy hiệu CI/CD thực tế, sơ đồ kiến trúc Mermaid, hướng dẫn cài đặt nhanh (<15 phút), khắc phục sự cố, bảng thông tin tác giả (`23127059`) |
| Tài liệu & Ảnh Sơ đồ Kiến trúc | [docs/ARCHITECTURE.md](ARCHITECTURE.md) & [docs/architecture_diagram.png](architecture_diagram.png) | Sơ đồ dòng chảy dữ liệu Medallion, bảng tách schema `dev`/`prod`, đồ thị DAG Airflow, kiến trúc Docker và ảnh kiến trúc `1920x1080` PNG |
| Tài liệu Kiểm thử | [docs/TESTING_GUIDE.md](TESTING_GUIDE.md) | Danh mục đầy đủ 186 bài kiểm thử, 4 macro generic test, 2 bài test đối soát singular và 6 ngưỡng SLA freshness |
| Sổ tay Triển khai & Rollback | [docs/DEPLOYMENT_RUNBOOK.md](DEPLOYMENT_RUNBOOK.md) | Quy trình GitFlow, 9 bước CD, hướng dẫn rollback tự động/thủ công, giám sát & cảnh báo Slack |
| Hướng dẫn Cài đặt & Xử lý lỗi | [SETUP_LINUX_NOTES.md](../SETUP_LINUX_NOTES.md) & [TROUBLESHOOTING.md](../TROUBLESHOOTING.md) | Ghi chú triển khai Docker trên macOS & Ubuntu 24.04 và cách xử lý các lỗi thường gặp |
| Slide Thuyết trình 15 phút | [presentation.html](../presentation.html) | Bộ slide 12 trang HTML độc lập (khung cố định 16:9, không tràn chữ) đủ 6 nội dung đề bài: Tổng quan, Kiến trúc, Quyết định kỹ thuật, Thách thức & Giải pháp, Demo trực tiếp, Bài học rút ra |
| Video Demo (+5 điểm Bonus) | https://youtu.be/nF4Wu8NIlEY | Thời lượng 5 phút 32 giây, Full HD 1080p 30fps, thuyết minh tiếng Việt giọng nam trầm + phụ đề, quay đầy đủ Docker/DBT, DBT Docs Lineage, Airflow UI và GitHub Actions CI/CD |
