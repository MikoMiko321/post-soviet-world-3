import re

from airflow.providers.postgres.hooks.postgres import PostgresHook


BATCH_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")


def validate_batch(batch_id, start_year, end_year):
    if not BATCH_ID_PATTERN.fullmatch(batch_id):
        raise ValueError("batch_id должен содержать только буквы, цифры, _ и -")
    if not 1991 <= start_year <= end_year <= 2026:
        raise ValueError("Интервал должен находиться внутри 1991–2026")


def begin_batch(conn_id, batch_id, start_year, end_year):
    validate_batch(batch_id, start_year, end_year)
    connection = PostgresHook(postgres_conn_id=conn_id).get_conn()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT start_year, end_year, status
                    FROM ctl.load_batches
                    WHERE batch_id = %s
                    FOR UPDATE
                    """,
                    (batch_id,),
                )
                existing = cursor.fetchone()
                if existing:
                    if existing[:2] != (start_year, end_year):
                        raise ValueError(
                            "Существующий batch_id имеет другие границы интервала"
                        )
                    status = existing[2]
                    if status == "failed":
                        cursor.execute(
                            """
                            UPDATE ctl.load_batches
                            SET status = 'running', started_at = NOW(), completed_at = NULL
                            WHERE batch_id = %s
                            """,
                            (batch_id,),
                        )
                else:
                    status = "running"
                    cursor.execute(
                        """
                        INSERT INTO ctl.load_batches (
                            batch_id, start_year, end_year, status
                        )
                        VALUES (%s, %s, %s, 'running')
                        """,
                        (batch_id, start_year, end_year),
                    )
        return {
            "batch_id": batch_id,
            "start_year": start_year,
            "end_year": end_year,
            "previous_status": status,
        }
    finally:
        connection.close()


def complete_batch(conn_id, batch_id, ods_row_count):
    connection = PostgresHook(postgres_conn_id=conn_id).get_conn()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE ctl.load_batches
                    SET status = 'completed',
                        ods_row_count = %s,
                        completed_at = NOW()
                    WHERE batch_id = %s
                    """,
                    (ods_row_count, batch_id),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError(f"Не найден пакет {batch_id}")
    finally:
        connection.close()
