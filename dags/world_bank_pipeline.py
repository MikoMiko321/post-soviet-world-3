"""World Bank API → STG → ODS → DDS → DM под управлением Airflow."""

import os
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context


POSTGRES_CONN_ID = "world_bank_postgres"


@dag(
    dag_id="world_bank_pipeline",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=20)},
    params={
        "batch_id": Param(
            "wb_1991_2024",
            type="string",
            pattern=r"^[a-zA-Z0-9_-]{1,64}$",
        ),
        "start_year": Param(1991, type="integer", minimum=1991, maximum=2026),
        "end_year": Param(2024, type="integer", minimum=1991, maximum=2026),
    },
    tags=["hse", "hw3", "world-bank", "dbt", "bi"],
    doc_md="""
    Инкрементальный учебный пайплайн. Сырой API-ответ фиксируется по batch_id,
    dbt типизирует текущий интервал в ODS, snapshot сохраняет SCD2-историю.
    """,
)
def world_bank_pipeline():
    @task
    def start_batch():
        from src.batch_control import begin_batch

        params = get_current_context()["params"]
        return begin_batch(
            POSTGRES_CONN_ID,
            params["batch_id"],
            int(params["start_year"]),
            int(params["end_year"]),
        )

    @task(
        retries=2,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
    )
    def extract_to_stg(batch):
        from src.extract import extract_batch

        return extract_batch(
            POSTGRES_CONN_ID,
            os.environ["WB_API_BASE_URL"],
            batch,
        )

    @task
    def validate_stg(batch):
        from src.extract import validate_raw_batch

        return validate_raw_batch(POSTGRES_CONN_ID, batch)

    @task
    def verify_result(batch):
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        connection = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM ods.world_development_indicators
                    WHERE year BETWEEN %s AND %s
                    """,
                    (batch["start_year"], batch["end_year"]),
                )
                ods_rows = cursor.fetchone()[0]
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM (
                        SELECT record_key
                        FROM ods.world_development_indicators
                        GROUP BY record_key
                        HAVING COUNT(*) > 1
                    ) AS duplicates
                    """
                )
                duplicates = cursor.fetchone()[0]
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM (
                        SELECT record_key
                        FROM dds.world_development_indicator_history
                        WHERE is_current
                        GROUP BY record_key
                        HAVING COUNT(*) > 1
                    ) AS duplicate_current_versions
                    """
                )
                current_duplicates = cursor.fetchone()[0]
            if ods_rows <= 0 or duplicates or current_duplicates:
                raise ValueError(
                    f"Verification failed: rows={ods_rows}, "
                    f"duplicates={duplicates}, current_duplicates={current_duplicates}"
                )
            return {**batch, "ods_row_count": ods_rows}
        finally:
            connection.close()

    @task
    def finish_batch(batch):
        from src.batch_control import complete_batch

        complete_batch(
            POSTGRES_CONN_ID,
            batch["batch_id"],
            batch["ods_row_count"],
        )

    dbt_env = {
        "DBT_VARS": (
            '{"batch_id":"{{ params.batch_id }}",'
            '"start_year":{{ params.start_year }},'
            '"end_year":{{ params.end_year }}}'
        )
    }
    dbt_command = "/opt/dbt-venv/bin/dbt"
    dbt_options = "--project-dir /app/dbt --profiles-dir /app/dbt"

    dbt_run_ods = BashOperator(
        task_id="dbt_run_ods",
        bash_command=(
            f"{dbt_command} run {dbt_options} "
            "--select stg_world_bank_observations ods_world_development_indicators "
            "--vars \"$DBT_VARS\""
        ),
        env=dbt_env,
        append_env=True,
        skip_on_exit_code=None,
    )
    dbt_snapshot_history = BashOperator(
        task_id="dbt_snapshot_history",
        bash_command=(
            f"{dbt_command} snapshot {dbt_options} "
            "--select world_development_indicator_history_snapshot "
            "--vars \"$DBT_VARS\""
        ),
        env=dbt_env,
        append_env=True,
        skip_on_exit_code=None,
    )
    dbt_run_history = BashOperator(
        task_id="dbt_run_history",
        bash_command=(
            f"{dbt_command} run {dbt_options} "
            "--select world_development_indicator_history "
            "--vars \"$DBT_VARS\""
        ),
        env=dbt_env,
        append_env=True,
        skip_on_exit_code=None,
    )
    dbt_run_mart = BashOperator(
        task_id="dbt_run_mart",
        bash_command=(
            f"{dbt_command} run {dbt_options} "
            "--select post_soviet_development"
        ),
        skip_on_exit_code=None,
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{dbt_command} test {dbt_options} --vars \"$DBT_VARS\"",
        env=dbt_env,
        append_env=True,
        skip_on_exit_code=None,
    )

    batch = start_batch()
    raw_batch = extract_to_stg(batch)
    checked_batch = validate_stg(raw_batch)
    verified_batch = verify_result(checked_batch)
    finish_batch(verified_batch)

    checked_batch >> dbt_run_ods
    dbt_run_ods >> dbt_snapshot_history >> dbt_run_history >> dbt_run_mart >> dbt_test
    dbt_test >> verified_batch


world_bank_pipeline()
