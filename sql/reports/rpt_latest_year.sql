CREATE OR REPLACE VIEW rpt_latest_year AS
WITH grid AS (
  SELECT DISTINCT country_id, indicator_id FROM mart_indicator
),
latest AS (                       -- latest year with a real value, per country + indicator
  SELECT country_id, indicator_id, max(year) AS country_latest_year
  FROM mart_indicator
  WHERE NOT is_missing
  GROUP BY ALL
),
overall AS (                      -- newest year any country has, per indicator
  SELECT indicator_id, max(country_latest_year) AS indicator_latest_year
  FROM latest
  GROUP BY ALL
),
picked AS (
  SELECT
    g.country_id,
    g.indicator_id,
    o.indicator_latest_year,
    l.country_latest_year,
    o.indicator_latest_year - l.country_latest_year AS years_behind,
    m.value
  FROM grid g
  LEFT JOIN latest l  USING (country_id, indicator_id)
  LEFT JOIN overall o USING (indicator_id)
  LEFT JOIN mart_indicator m
    ON m.country_id = g.country_id
   AND m.indicator_id = g.indicator_id
   AND m.year = l.country_latest_year
)
SELECT
  p.country_id,
  dc.country_name,
  p.indicator_id,
  di.indicator_name,
  p.indicator_latest_year,
  p.country_latest_year,
  p.years_behind,
  p.value,
  -- rank 1 = highest value; only countries reporting the indicator's latest year are ranked
  CASE WHEN p.years_behind = 0
       THEN rank() OVER (PARTITION BY p.indicator_id, (p.years_behind = 0)
                         ORDER BY p.value DESC)
  END AS rank_in_latest_year,
  CASE
    WHEN p.country_latest_year IS NULL THEN 'no_data'
    WHEN p.years_behind = 0            THEN 'latest_year'
    ELSE 'older_year'
  END AS comparison_status
FROM picked p
LEFT JOIN dim_country dc   USING (country_id)
LEFT JOIN dim_indicator di USING (indicator_id);
