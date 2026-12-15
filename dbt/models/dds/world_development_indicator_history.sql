select
    dbt_scd_id as version_key,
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
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    dbt_valid_to is null as is_current
from {{ ref('world_development_indicator_history_snapshot') }}
