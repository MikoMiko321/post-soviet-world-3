with selected as (
    select
        entity_iso3_code,
        entity_name,
        year,
        indicator_code,
        value,
        loaded_at
    from {{ ref('ods_world_development_indicators') }}
    where entity_iso3_code in (
        'ARM', 'AZE', 'BLR', 'EST', 'GEO',
        'KAZ', 'KGZ', 'LVA', 'LTU', 'MDA',
        'RUS', 'TJK', 'TKM', 'UKR', 'UZB'
    )
      and indicator_code in (
          'NY.GDP.MKTP.PP.KD',
          'SP.POP.TOTL',
          'SP.DYN.LE00.IN'
      )
),

pivoted as (
    select
        entity_iso3_code,
        max(entity_name) as entity_name,
        year,
        max(value) filter (
            where indicator_code = 'NY.GDP.MKTP.PP.KD'
        ) as gdp_ppp,
        max(value) filter (
            where indicator_code = 'SP.POP.TOTL'
        ) as population,
        max(value) filter (
            where indicator_code = 'SP.DYN.LE00.IN'
        ) as life_expectancy,
        max(loaded_at) as source_loaded_at
    from selected
    group by entity_iso3_code, year
),

calculated as (
    select
        *,
        make_date(year, 1, 1) as year_date,
        gdp_ppp / nullif(population, 0) as gdp_per_capita_ppp,
        lag(population) over (
            partition by entity_iso3_code order by year
        ) as previous_population
    from pivoted
)

select
    entity_iso3_code,
    entity_name,
    year,
    year_date,
    gdp_ppp,
    population,
    gdp_per_capita_ppp,
    life_expectancy,
    100 * (population - previous_population)
        / nullif(previous_population, 0) as population_growth_pct,
    source_loaded_at
from calculated

