CREATE OR REPLACE TABLE stg_indicator AS
SELECT
  payload->>'$.countryiso3code'  AS country_id,
  payload->>'$.indicator.id'     AS indicator_id,
  payload->>'$.indicator.value'  AS indicator,
  (payload->>'$.date')::integer  AS year,
  (payload->>'$.value')::double  AS value,
  run_id,
  source_url,
  page,
  source_lastupdated,
  payload_hash,
  loaded_at
FROM raw_indicator
WHERE payload->>'$.countryiso3code' IN (SELECT country_id FROM cfg_country)
  AND payload->>'$.indicator.id'    IN (SELECT indicator_id FROM cfg_indicator)
  AND (payload->>'$.date')::integer IN (SELECT year FROM cfg_year)
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY country_id, indicator_id, year
  ORDER BY loaded_at DESC) = 1;