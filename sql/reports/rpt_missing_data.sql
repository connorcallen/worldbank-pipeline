CREATE OR REPLACE VIEW rpt_missing_data AS
SELECT
  m.country_id,
  m.indicator_id,
  di.indicator_name,
  count(*)                  AS expected_years,
  count(m.value)            AS available_years,
  count(*) - count(m.value) AS missing_years,
  coalesce(string_agg(m.year::VARCHAR, ', ' ORDER BY m.year)
           FILTER (WHERE m.is_missing), '') AS missing_year_list,
  CASE
    WHEN count(m.value) = count(*) THEN 'complete'
    WHEN count(m.value) = 0        THEN 'missing'
    ELSE 'incomplete'
  END AS completeness_status
FROM mart_indicator m
LEFT JOIN dim_indicator di USING (indicator_id)
GROUP BY ALL
ORDER BY m.country_id, m.indicator_id;