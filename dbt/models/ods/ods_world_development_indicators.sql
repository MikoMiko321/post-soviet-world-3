{{
    config(
        alias='world_development_indicators',
        materialized='incremental',
        unique_key='record_key',
        incremental_strategy='delete+insert',
        pre_hook=delete_current_interval()
    )
}}

select
    record_key,
    entity_id,
    entity_iso3_code,
    entity_name,
    indicator_code,
    indicator_name,
    year,
    value,
    source_last_updated,
    batch_id,
    row_hash,
    current_timestamp as loaded_at
from {{ ref('stg_world_bank_observations') }}
