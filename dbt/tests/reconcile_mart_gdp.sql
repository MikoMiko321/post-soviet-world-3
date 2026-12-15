with expected as (
    select entity_iso3_code, year, value as gdp_ppp
    from {{ ref('ods_world_development_indicators') }}
    where entity_iso3_code in (
        'ARM', 'AZE', 'BLR', 'EST', 'GEO',
        'KAZ', 'KGZ', 'LVA', 'LTU', 'MDA',
        'RUS', 'TJK', 'TKM', 'UKR', 'UZB'
    )
      and indicator_code = 'NY.GDP.MKTP.PP.KD'
),
actual as (
    select entity_iso3_code, year, gdp_ppp
    from {{ ref('post_soviet_development') }}
    where gdp_ppp is not null
)
select
    coalesce(expected.entity_iso3_code, actual.entity_iso3_code) as entity_iso3_code,
    coalesce(expected.year, actual.year) as year
from expected
full join actual using (entity_iso3_code, year)
where expected.gdp_ppp is distinct from actual.gdp_ppp

