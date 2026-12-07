CREATE OR REPLACE TABLE mart_indicator AS
SELECT
  c.country_id,
  i.indicator_id,
  y.year,
  s.value,
  s.run_id,
  s.source_url,
  s.page,
  s.source_lastupdated,
  s.payload_hash,
  s.value IS NULL AS is_missing
FROM cfg_country c
CROSS JOIN cfg_indicator i
CROSS JOIN cfg_year y
LEFT JOIN stg_indicator s
  ON s.country_id   = c.country_id
 AND s.indicator_id = i.indicator_id
 AND s.year         = y.year;