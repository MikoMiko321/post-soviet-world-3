select *
from {{ ref('post_soviet_development') }}
where gdp_ppp < 0
   or population <= 0
   or gdp_per_capita_ppp < 0
   or life_expectancy < 0
   or life_expectancy > 120

