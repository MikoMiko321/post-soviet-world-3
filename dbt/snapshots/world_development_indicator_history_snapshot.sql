{% snapshot world_development_indicator_history_snapshot %}

{{
    config(
        target_schema='dds',
        unique_key='record_key',
        strategy='check',
        check_cols=['row_hash'],
        invalidate_hard_deletes=True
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
    loaded_at
from {{ ref('ods_world_development_indicators') }}

{% endsnapshot %}
