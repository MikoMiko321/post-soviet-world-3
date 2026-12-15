select entity_iso3_code, year
from {{ ref('post_soviet_development') }}
group by entity_iso3_code, year
having count(*) > 1

