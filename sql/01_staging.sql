create or replace table stg_indicator as 
SELECT
  payload->>'$.countryiso3code'  AS country_id,
  payload->>'$.indicator.id'     AS indicator_id,
  payload->>'$.indicator.value'  AS indicator,
  (payload->>'$.date')::integer    AS year,
  (payload->>'$.value')::double    AS value,
  loaded_at
  FROM raw_indicator
qualify ROW_NUMBER() over (partition by country_id,indicator_id,year order by loaded_at desc) = 1
order by country_id, year asc 
;