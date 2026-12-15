select record_key
from {{ ref('world_development_indicator_history') }}
group by record_key
having count(*) filter (where is_current) > 1
