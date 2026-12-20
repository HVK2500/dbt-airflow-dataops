# Deployment Runbook & Rollback Procedures

## 1. Branching & Deployment Flow

```mermaid
flowchart LR
    F["feature/* branch"] -->|Open PR| CI["CI Checks\n(SQLFluff, Black, Flake8,\nPR Checks, dbt test)"]
    CI -->|Approve & Merge| DEV["develop branch"]
    DEV -->|Auto-Deploy| D_ENV["dev target\n(bronze/silver/gold)"]
    DEV -->|Release PR| MAIN["main branch"]
    MAIN -->|Auto-Deploy| P_ENV["prod target\n(prod_bronze/prod_silver/prod_gold)"]
```

- **Feature branches (`feature/*`, `bugfix/*`):** Never deploy directly. Must pass `dbt-ci.yml`, `python-quality.yml`, and `pr-checks.yml` before merge.
- **`develop` branch:** Automatically triggers `.github/workflows/deploy.yml` targeting `dev`.
- **`main` branch:** Automatically triggers `.github/workflows/deploy.yml` targeting `prod`.

---

## 2. Automated Deployment Steps (`deploy.yml`)

1. **Environment Resolution:** Maps `develop -> dev` and `main -> prod` (or reads manual `workflow_dispatch` inputs).
2. **Pre-Deployment Backup:** Creates a full SQL Server backup snapshot (`/tmp/pre_deploy_backup.bak`) before mutating schemas.
3. **Pre-Deployment Validation:** Runs `dbt deps` and `dbt parse --target <env>`.
4. **Source Freshness Check:** Runs `dbt source freshness --target <env>` to verify SLA compliance.
5. **Model Execution:** Runs `dbt run --target <env>` to build all 14 models.
6. **Data Quality Gate:** Runs `dbt test --target <env>` (186 tests). Any failure aborts deployment and triggers rollback.
7. **Post-Deployment Health Checks:** Queries all 5 Gold mart tables (`gld_sales_summary`, `gld_customer_metrics`, `gld_customer_analytics`, `gld_product_performance`, `gld_product_analytics`) to verify non-empty row counts.
8. **Documentation & Artifacts:** Generates `dbt docs` and uploads logs + `manifest.json` + `run_results.json` for 30 days.
9. **Notification:** Writes a structured Deployment Report to GitHub Actions Step Summary and optionally posts to Slack (`SLACK_WEBHOOK_URL` secret).

---

## 3. Rollback Procedures

### A. Automatic Rollback (Built-in)
If `dbt run`, `dbt test`, or Post-Deployment Health Checks fail during `deploy.yml`, the `Automatic Rollback on Failure` step (`if: failure()`) automatically restores `AdventureWorks2014` from `/tmp/pre_deploy_backup.bak`.

### B. Manual Rollback via GitHub Actions
To roll back `dev` or `prod` to a previously known-good commit:
1. Go to **GitHub → Actions → Deploy Pipeline → Run workflow**.
2. Select **Target deployment environment** (`dev` or `prod`).
3. Enter the known-good commit SHA or Git tag in **`rollback_ref`**.
4. Click **Run workflow**. GitHub Actions checks out that exact revision, re-runs all models and tests, and verifies health checks.

### C. Manual Rollback via Git Revert
```bash
git checkout main
git pull origin main
git revert <bad-commit-sha>
git push origin main
```
Pushing the revert commit to `main` automatically triggers `deploy.yml` to restore the previous model state.

---

## 4. Monitoring & Deployment Metrics

- **Deployment History & Success Rate:** Tracked in GitHub Actions (**Actions → Deploy Pipeline**) and archived as 30-day artifacts (`deployment-<target>-<run_number>`).
- **Airflow Pipeline Health:** Monitored via Airflow UI (`http://localhost:8080`) and structured JSON failure logs in `airflow/logs/alerts/`.
- **Alerting Configuration:** Set repository secret `SLACK_WEBHOOK_URL` (GitHub Settings → Secrets and variables → Actions) and container env var `SLACK_WEBHOOK_URL` in `docker-compose.yml` to receive real-time Slack alerts.
