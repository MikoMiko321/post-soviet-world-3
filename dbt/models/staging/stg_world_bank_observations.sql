{{ config(alias='world_bank_observations') }}

with pages as (
    select
        batch_id,
        source_last_updated,
        extracted_at,
        payload
    from {{ source('world_bank_raw', 'world_bank_raw_pages') }}
    where batch_id = '{{ var("batch_id") }}'
),

observations as (
    select
        pages.batch_id,
        pages.source_last_updated,
        pages.extracted_at,
        observation
    from pages
    cross join lateral jsonb_array_elements(
        case
            when jsonb_typeof(payload -> 1) = 'array' then payload -> 1
            else '[]'::jsonb
        end
    ) as observation
),

typed as (
    select
        nullif(btrim(observation -> 'country' ->> 'id'), '') as entity_id,
        nullif(btrim(observation ->> 'countryiso3code'), '') as entity_iso3_code,
        nullif(btrim(observation -> 'country' ->> 'value'), '') as entity_name,
        nullif(btrim(observation -> 'indicator' ->> 'id'), '') as indicator_code,
        nullif(btrim(observation -> 'indicator' ->> 'value'), '') as indicator_name,
        nullif(observation ->> 'date', '')::smallint as year,
        nullif(observation ->> 'value', '')::numeric(30, 10) as value,
        source_last_updated,
        batch_id,
        extracted_at
    from observations
    where observation ->> 'value' is not null
),

ranked as (
    select
        *,
        row_number() over (
            partition by entity_id, indicator_code, year
            order by extracted_at desc
        ) as row_number
    from typed
    where entity_id is not null
      and entity_name is not null
      and indicator_code is not null
      and indicator_name is not null
      and year between {{ var('start_year') }} and {{ var('end_year') }}
      and value is not null
)

select
    md5(concat_ws('|', entity_id, indicator_code, year::text)) as record_key,
    entity_id,
    entity_iso3_code,
    entity_name,
    indicator_code,
    indicator_name,
    year,
    value,
    source_last_updated,
    batch_id,
    md5(concat_ws(
        '|',
        coalesce(entity_iso3_code, ''),
        entity_name,
        indicator_name,
        value::text
    )) as row_hash
from ranked
where row_number = 1
