"""Airflow DAG for orchestrating the AdventureWorks DBT DataOps pipeline.

Executes DBT models in Medallion Architecture order (Bronze -> Silver -> Gold),
enforces data quality gates between layers, validates source freshness SLAs,
generates DBT documentation/lineage, and sends failure notifications.
"""

from datetime import datetime, timedelta
import json
import logging
import os
from urllib import error as urllib_error
from urllib import request as urllib_request

from airflow import DAG
from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)

DBT_CONTAINER = os.getenv("DBT_CONTAINER_NAME", "dbt_airflow_project-dbt-1")
DBT_TARGET = os.getenv("DBT_TARGET", "dev")
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "")
ALERT_LOG_DIR = "/opt/airflow/logs/alerts"


def _dbt_cmd(command: str) -> str:
    """Build a docker exec command targeting the DBT container."""
    return f"docker exec {DBT_CONTAINER} {command} --target {DBT_TARGET}"


def send_failure_notification(context: dict) -> None:
    """Log failure details and optionally post an alert to Slack."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown"
    task_id = ti.task_id if ti else "unknown"
    execution_date = str(context.get("execution_date", "unknown"))
    log_url = ti.log_url if ti else ""
    exception = str(context.get("exception", "No exception details"))

    payload = {
        "status": "FAILED",
        "dag_id": dag_id,
        "task_id": task_id,
        "execution_date": execution_date,
        "log_url": log_url,
        "error": exception,
    }

    logger.error("PIPELINE FAILURE ALERT: %s", json.dumps(payload, indent=2))

    try:
        os.makedirs(ALERT_LOG_DIR, exist_ok=True)
        timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
        alert_file = os.path.join(ALERT_LOG_DIR, f"failure_{dag_id}_{task_id}_{timestamp}.json")
        with open(alert_file, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2)
    except OSError as exc:
        logger.warning("Could not write alert log file: %s", exc)

    if SLACK_WEBHOOK_URL:
        slack_body = json.dumps(
            {
                "text": (
                    f":rotating_light: *Airflow Pipeline Failure*\n"
                    f"*DAG:* `{dag_id}`\n"
                    f"*Task:* `{task_id}`\n"
                    f"*Execution Date:* `{execution_date}`\n"
                    f"*Error:* `{exception[:300]}`\n"
                    f"*Logs:* {log_url}"
                )
            }
        ).encode("utf-8")
        req = urllib_request.Request(
            SLACK_WEBHOOK_URL,
            data=slack_body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib_request.urlopen(req, timeout=10) as resp:
                logger.info("Slack failure notification sent (HTTP %s).", resp.status)
        except urllib_error.URLError as exc:
            logger.warning("Failed to send Slack notification: %s", exc)


def log_pipeline_success(context: dict) -> None:
    """Log structured summary when the full pipeline succeeds."""
    dag_run = context.get("dag_run")
    dag_id = dag_run.dag_id if dag_run else "dbt_transform"
    run_id = dag_run.run_id if dag_run else "unknown"
    logger.info("PIPELINE SUCCEEDED: dag_id=%s run_id=%s target=%s", dag_id, run_id, DBT_TARGET)


DAG_DOC_MD = """
### DBT AdventureWorks DataOps Pipeline (`dbt_transform`)

Orchestrates the end-to-end Medallion Architecture transformation pipeline on SQL Server:

1. **`dbt_deps`** — Installs DBT packages (`dbt_utils`).
2. **`dbt_source_freshness`** — Validates source table freshness SLAs.
3. **`dbt_run_bronze` → `dbt_test_bronze`** — Builds and validates Bronze views.
4. **`dbt_run_silver` → `dbt_test_silver`** — Builds and validates Silver cleaned tables.
5. **`dbt_run_gold` → `dbt_test_gold`** — Builds and validates Gold analytics marts.
6. **`dbt_test_singular`** — Runs cross-layer business logic & revenue reconciliation tests.
7. **`dbt_docs_generate`** — Refreshes DBT catalog and lineage artifacts.

**Schedule:** Daily (`@daily`) | **Retries:** 2 (5m exponential backoff)
**Alerting:** Logs + JSON alert file + optional Slack webhook (`SLACK_WEBHOOK_URL`).
"""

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
    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"docker exec {DBT_CONTAINER} dbt deps",
    )

    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=_dbt_cmd("dbt source freshness"),
    )

    dbt_run_bronze = BashOperator(
        task_id="dbt_run_bronze",
        bash_command=_dbt_cmd("dbt run --select path:models/bronze"),
    )

    dbt_test_bronze = BashOperator(
        task_id="dbt_test_bronze",
        bash_command=_dbt_cmd("dbt test --select path:models/bronze"),
    )

    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=_dbt_cmd("dbt run --select path:models/silver"),
    )

    dbt_test_silver = BashOperator(
        task_id="dbt_test_silver",
        bash_command=_dbt_cmd("dbt test --select path:models/silver"),
    )

    dbt_run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=_dbt_cmd("dbt run --select path:models/gold"),
    )

    dbt_test_gold = BashOperator(
        task_id="dbt_test_gold",
        bash_command=_dbt_cmd("dbt test --select path:models/gold"),
    )

    dbt_test_singular = BashOperator(
        task_id="dbt_test_singular",
        bash_command=_dbt_cmd("dbt test --select test_type:singular"),
    )

    dbt_docs_generate = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=_dbt_cmd("dbt docs generate"),
    )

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
