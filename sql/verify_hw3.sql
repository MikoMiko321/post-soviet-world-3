\pset pager off

SELECT
    COUNT(*) AS mart_rows,
    COUNT(DISTINCT (entity_iso3_code, year)) AS unique_keys,
    COUNT(DISTINCT entity_iso3_code) AS countries,
    MIN(year) AS min_year,
    MAX(year) AS max_year
FROM dm.post_soviet_development;

SELECT *
FROM dm.post_soviet_development
ORDER BY year DESC, entity_iso3_code
LIMIT 15;

-- Те же фильтры и формулы использует дашборд Superset.
SELECT
    SUM(population) AS total_population,
    ROUND(SUM(gdp_ppp) / NULLIF(SUM(population), 0), 2) AS gdp_per_capita_ppp,
    ROUND(
        SUM(life_expectancy * population)
            / NULLIF(SUM(population) FILTER (WHERE life_expectancy IS NOT NULL), 0),
        2
    ) AS weighted_life_expectancy
FROM dm.post_soviet_development
WHERE year = 2020;

