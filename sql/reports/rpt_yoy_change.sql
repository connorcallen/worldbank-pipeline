CREATE OR REPLACE VIEW rpt_yoy_change AS
WITH lagged AS (
  SELECT
    country_id, indicator_id, year, value,
    LAG(value) OVER (
      PARTITION BY country_id, indicator_id
      ORDER BY year) AS prior_value
  FROM mart_indicator
)
SELECT
  l.country_id,
  l.indicator_id,
  di.indicator_name,
  l.year,
  l.value,
  l.prior_value,
  round(l.value - l.prior_value, 2) AS abs_change,
  CASE
    WHEN l.value IS NULL OR l.prior_value IS NULL OR l.prior_value = 0 THEN NULL
    ELSE round((l.value - l.prior_value) / l.prior_value * 100, 2)
  END AS yoy_change_pct,
  CASE
    WHEN l.value IS NULL                           THEN 'missing_value'
    WHEN l.year = (SELECT min(year) FROM cfg_year) THEN 'no_prior_year'
    WHEN l.prior_value IS NULL                     THEN 'missing_prior'
    WHEN l.prior_value = 0                         THEN 'zero_prior'
    ELSE 'ok'
  END AS yoy_status
FROM lagged l
LEFT JOIN dim_indicator di USING (indicator_id)
ORDER BY l.country_id, l.indicator_id, l.year;