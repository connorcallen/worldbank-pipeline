CREATE OR REPLACE TABLE dim_indicator AS
SELECT
  payload->>'$.indicator.id'    AS indicator_id,
  payload->>'$.indicator.value' AS indicator_name
FROM raw_indicator
WHERE payload->>'$.indicator.id' IN (SELECT indicator_id FROM cfg_indicator)
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY indicator_id
  ORDER BY loaded_at DESC) = 1;