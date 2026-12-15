select
    first_version.record_key,
    first_version.version_key as first_version_key,
    second_version.version_key as second_version_key
from {{ ref('world_development_indicator_history') }} as first_version
join {{ ref('world_development_indicator_history') }} as second_version
  on first_version.record_key = second_version.record_key
 and first_version.version_key < second_version.version_key
 and first_version.valid_from < coalesce(second_version.valid_to, 'infinity'::timestamptz)
 and second_version.valid_from < coalesce(first_version.valid_to, 'infinity'::timestamptz)
