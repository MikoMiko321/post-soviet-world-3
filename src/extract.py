import hashlib
import json
import logging
from datetime import date

import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import Json


INDICATOR_CODES = (
    "NY.GDP.MKTP.PP.KD",
    "NY.GDP.PCAP.PP.KD",
    "SP.POP.TOTL",
    "SP.POP.0014.TO.ZS",
    "SP.POP.1564.TO.ZS",
    "SP.POP.65UP.TO.ZS",
    "SI.POV.DDAY",
    "SI.POV.GINI",
    "SP.DYN.LE00.IN",
    "SH.DYN.MORT",
    "NV.AGR.TOTL.ZS",
    "EG.ELC.ACCS.ZS",
    "EG.ELC.RNEW.ZS",
)


def payload_hash(payload):
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _existing_raw_summary(cursor, batch_id):
    cursor.execute(
        """
        SELECT
            COUNT(*) AS page_count,
            COUNT(DISTINCT indicator_code) AS indicator_count,
            COALESCE(SUM(jsonb_array_length(payload -> 1)), 0) AS row_count
        FROM stg.world_bank_raw_pages
        WHERE batch_id = %s
        """,
        (batch_id,),
    )
    return cursor.fetchone()


def extract_batch(conn_id, api_base_url, batch):
    batch_id = batch["batch_id"]
    start_year = batch["start_year"]
    end_year = batch["end_year"]
    connection = PostgresHook(postgres_conn_id=conn_id).get_conn()
    try:
        with connection.cursor() as cursor:
            page_count, indicator_count, row_count = _existing_raw_summary(
                cursor, batch_id
            )
            if page_count and indicator_count == len(INDICATOR_CODES):
                logging.info(
                    "Reuse raw batch=%s pages=%s rows=%s",
                    batch_id,
                    page_count,
                    row_count,
                )
                return {
                    **batch,
                    "page_count": page_count,
                    "raw_row_count": row_count,
                    "reused": True,
                }

        last_updated = None
        with requests.Session() as session:
            for indicator_code in INDICATOR_CODES:
                page = 1
                total_pages = 1
                while page <= total_pages:
                    url = (
                        f"{api_base_url.rstrip('/')}/country/all/indicator/"
                        f"{indicator_code}"
                    )
                    response = session.get(
                        url,
                        params={
                            "format": "json",
                            "source": 2,
                            "date": f"{start_year}:{end_year}",
                            "per_page": 10000,
                            "page": page,
                        },
                        timeout=60,
                    )
                    response.raise_for_status()
                    payload = response.json()
                    if not isinstance(payload, list) or len(payload) < 2:
                        raise ValueError(
                            f"Некорректный ответ {indicator_code}, page={page}"
                        )
                    metadata, rows = payload[0], payload[1] or []
                    if not isinstance(metadata, dict) or not isinstance(rows, list):
                        raise ValueError(
                            f"Некорректная структура {indicator_code}, page={page}"
                        )
                    total_pages = int(metadata.get("pages", 1))
                    updated_text = metadata.get("lastupdated")
                    updated_date = (
                        date.fromisoformat(updated_text) if updated_text else None
                    )
                    last_updated = updated_date or last_updated
                    digest = payload_hash(payload)

                    with connection:
                        with connection.cursor() as cursor:
                            cursor.execute(
                                """
                                INSERT INTO stg.world_bank_raw_pages (
                                    batch_id,
                                    indicator_code,
                                    page_number,
                                    start_year,
                                    end_year,
                                    source_last_updated,
                                    payload,
                                    payload_hash
                                )
                                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                                ON CONFLICT DO NOTHING
                                RETURNING payload_hash
                                """,
                                (
                                    batch_id,
                                    indicator_code,
                                    page,
                                    start_year,
                                    end_year,
                                    updated_date,
                                    Json(payload),
                                    digest,
                                ),
                            )
                            inserted = cursor.fetchone()
                            if inserted is None:
                                cursor.execute(
                                    """
                                    SELECT payload_hash
                                    FROM stg.world_bank_raw_pages
                                    WHERE batch_id = %s
                                      AND indicator_code = %s
                                      AND page_number = %s
                                    """,
                                    (batch_id, indicator_code, page),
                                )
                                existing_hash = cursor.fetchone()[0].strip()
                                if existing_hash != digest:
                                    raise RuntimeError(
                                        "API изменился для существующего batch_id; "
                                        "используйте новый идентификатор"
                                    )
                    logging.info(
                        "Extract batch=%s indicator=%s page=%s/%s rows=%s",
                        batch_id,
                        indicator_code,
                        page,
                        total_pages,
                        len(rows),
                    )
                    page += 1

        with connection:
            with connection.cursor() as cursor:
                page_count, indicator_count, row_count = _existing_raw_summary(
                    cursor, batch_id
                )
                cursor.execute(
                    """
                    UPDATE ctl.load_batches
                    SET status = 'raw_ready',
                        source_last_updated = %s,
                        raw_row_count = %s
                    WHERE batch_id = %s
                    """,
                    (last_updated, row_count, batch_id),
                )
        return {
            **batch,
            "page_count": page_count,
            "raw_row_count": row_count,
            "reused": False,
        }
    finally:
        connection.close()


def validate_raw_batch(conn_id, batch):
    connection = PostgresHook(postgres_conn_id=conn_id).get_conn()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    indicator_code,
                    COUNT(*) AS actual_pages,
                    MAX((payload -> 0 ->> 'pages')::integer) AS expected_pages,
                    SUM(jsonb_array_length(payload -> 1)) AS row_count,
                    BOOL_AND(jsonb_typeof(payload -> 1) = 'array') AS valid_payload
                FROM stg.world_bank_raw_pages
                WHERE batch_id = %s
                GROUP BY indicator_code
                ORDER BY indicator_code
                """,
                (batch["batch_id"],),
            )
            checks = cursor.fetchall()
        if len(checks) != len(INDICATOR_CODES):
            raise ValueError(
                f"Ожидалось {len(INDICATOR_CODES)} показателей, найдено {len(checks)}"
            )
        for indicator_code, pages, expected_pages, rows, valid_payload in checks:
            if pages != expected_pages or rows <= 0 or not valid_payload:
                raise ValueError(
                    f"Неполный STG для {indicator_code}: "
                    f"pages={pages}/{expected_pages}, rows={rows}"
                )
        logging.info(
            "Validated batch=%s indicators=%s rows=%s",
            batch["batch_id"],
            len(checks),
            batch["raw_row_count"],
        )
        return batch
    finally:
        connection.close()
