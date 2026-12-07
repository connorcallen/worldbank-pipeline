CREATE OR REPLACE TABLE dim_country AS
SELECT
  payload->>'$.id'                      AS country_id,
  payload->>'$.iso2Code'                AS iso2_code,
  trim(payload->>'$.name')              AS country_name,
  payload->>'$.region.id'               AS region_id,
  trim(payload->>'$.region.value')      AS region_name,
  payload->>'$.incomeLevel.id'          AS income_group_id,
  trim(payload->>'$.incomeLevel.value') AS income_group_name,
  run_id,
  source_url,
  loaded_at
FROM raw_country
WHERE payload->>'$.id' IN (SELECT country_id FROM cfg_country)
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY country_id
  ORDER BY loaded_at DESC) = 1;