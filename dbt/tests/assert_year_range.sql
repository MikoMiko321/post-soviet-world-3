select *
from {{ ref('ods_world_development_indicators') }}
where year not between 1991 and 2026
