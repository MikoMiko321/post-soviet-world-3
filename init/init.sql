CREATE SCHEMA IF NOT EXISTS ctl;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dds;

-- Таблица ДЗ-1 сохранена для обратной совместимости с ноутбуком.
CREATE TABLE IF NOT EXISTS stg.world_development_indicators (
    entity_code VARCHAR(3) NOT NULL,
    entity_name TEXT NOT NULL,
    indicator_code VARCHAR(64) NOT NULL,
    indicator_name TEXT NOT NULL,
    year SMALLINT NOT NULL CHECK (year >= 1991),
    value NUMERIC(30, 10) NOT NULL,
    is_derived BOOLEAN NOT NULL DEFAULT FALSE,
    source_last_updated DATE,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (entity_code, indicator_code, year)
);

CREATE TABLE IF NOT EXISTS ctl.load_batches (
    batch_id TEXT PRIMARY KEY,
    start_year SMALLINT NOT NULL,
    end_year SMALLINT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('running', 'raw_ready', 'completed', 'failed')
    ),
    source_last_updated DATE,
    raw_row_count INTEGER,
    ods_row_count INTEGER,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    CHECK (start_year BETWEEN 1991 AND 2026),
    CHECK (end_year BETWEEN start_year AND 2026)
);

CREATE TABLE IF NOT EXISTS stg.world_bank_raw_pages (
    batch_id TEXT NOT NULL REFERENCES ctl.load_batches(batch_id),
    indicator_code TEXT NOT NULL,
    page_number INTEGER NOT NULL CHECK (page_number > 0),
    start_year SMALLINT NOT NULL,
    end_year SMALLINT NOT NULL,
    source_last_updated DATE,
    payload JSONB NOT NULL,
    payload_hash CHAR(64) NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (batch_id, indicator_code, page_number),
    CHECK (end_year >= start_year)
);

CREATE INDEX IF NOT EXISTS idx_raw_pages_batch
    ON stg.world_bank_raw_pages(batch_id);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        CREATE ROLE bi_reader LOGIN PASSWORD 'bi_password';
    END IF;
END
$$;

SELECT format(
    'GRANT CONNECT ON DATABASE %I TO bi_reader',
    current_database()
) \gexec
