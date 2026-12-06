CREATE OR REPLACE TABLE mart_indicator AS
WITH indicators AS (select distinct indicator_id from cfg_indicator),
     countries  AS (select distinct country_id from cfg_country)
SELECT
  c.country_id,
  i.indicator_id,
  y.year,
  s.value,
  s.value IS NULL AS is_missing
FROM countries c
CROSS JOIN cfg_indicator i
CROSS JOIN cfg_year y
LEFT JOIN stg_indicator s
    on s.country_id = c.country_id
    and s.indicator = i.indicator_id
    and s.year = y.year
