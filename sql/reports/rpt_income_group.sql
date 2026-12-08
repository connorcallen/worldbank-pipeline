CREATE OR REPLACE VIEW rpt_income_group AS
SELECT
  dc.income_group_name,
  di.indicator_name,
  m.indicator_id,
  m.year,
  count(*)                  AS countries_total,
  count(m.value)            AS countries_reporting,
  round(avg(m.value::DECIMAL(38, 6)), 2) AS avg_value,   -- exact sum, so the result does not depend on row order
  round(median(m.value), 2) AS median_value,
  min(m.value)              AS min_value,
  max(m.value)              AS max_value
FROM mart_indicator m
LEFT JOIN dim_country dc USING (country_id)
LEFT JOIN dim_indicator di USING (indicator_id)
GROUP BY ALL
ORDER BY 1, 2, 3; 