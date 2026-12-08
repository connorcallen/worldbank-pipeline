-- Each check counts violating rows; 0 = pass. The pipeline fails if any check fails.
CREATE OR REPLACE TABLE dq_results AS
WITH pivoted AS (                     -- one row per country + year, indicators side by side
  SELECT
    country_id, year,
    max(value) FILTER (WHERE indicator_id = 'NY.GDP.MKTP.CD') AS gdp,
    max(value) FILTER (WHERE indicator_id = 'NY.GDP.PCAP.CD') AS gdp_per_capita,
    max(value) FILTER (WHERE indicator_id = 'SP.POP.TOTL')    AS population
  FROM mart_indicator
  GROUP BY ALL
),
checks AS (
  SELECT 'stg_duplicate_keys' AS check_name,
         'staging has more than one row per country+indicator+year' AS description,
         count(*) AS failed_rows
  FROM (SELECT 1 FROM stg_indicator GROUP BY country_id, indicator_id, year HAVING count(*) > 1)

  UNION ALL SELECT 'mart_duplicate_keys',
         'mart has more than one row per country+indicator+year',
         count(*)
  FROM (SELECT 1 FROM mart_indicator GROUP BY country_id, indicator_id, year HAVING count(*) > 1)

  UNION ALL SELECT 'dim_duplicate_keys',
         'dim_country or dim_indicator has a repeated key',
         (SELECT count(*) FROM (SELECT 1 FROM dim_country GROUP BY country_id HAVING count(*) > 1))
       + (SELECT count(*) FROM (SELECT 1 FROM dim_indicator GROUP BY indicator_id HAVING count(*) > 1))

  UNION ALL SELECT 'mart_null_keys',
         'mart rows with a null country, indicator or year',
         count(*) FROM mart_indicator
  WHERE country_id IS NULL OR indicator_id IS NULL OR year IS NULL

  UNION ALL SELECT 'mart_grid_row_count',
         'mart rows differ from countries x indicators x years in config (0 = exact match)',
         abs((SELECT count(*) FROM mart_indicator)
           - (SELECT count(*) FROM cfg_country) * (SELECT count(*) FROM cfg_indicator)
             * (SELECT count(*) FROM cfg_year))

  UNION ALL SELECT 'country_missing_income_group',
         'mart countries with no dim_country row or no income group',
         count(DISTINCT m.country_id)
  FROM mart_indicator m
  LEFT JOIN dim_country dc USING (country_id)
  WHERE dc.income_group_name IS NULL

  UNION ALL SELECT 'indicator_missing_dimension',
         'mart indicators with no dim_indicator row',
         count(DISTINCT m.indicator_id)
  FROM mart_indicator m
  LEFT JOIN dim_indicator di USING (indicator_id)
  WHERE di.indicator_id IS NULL

  UNION ALL SELECT 'non_missing_without_traceability',
         'real values with no run_id, source_url or payload_hash',
         count(*) FROM mart_indicator
  WHERE NOT is_missing
    AND (run_id IS NULL OR source_url IS NULL OR payload_hash IS NULL)

  UNION ALL SELECT 'value_not_positive',
         'population, GDP or GDP per capita that is zero or negative',
         count(*) FROM mart_indicator
  WHERE indicator_id IN ('SP.POP.TOTL', 'NY.GDP.MKTP.CD', 'NY.GDP.PCAP.CD') AND value <= 0

  UNION ALL SELECT 'life_expectancy_out_of_range',
         'life expectancy outside 30-100 years',
         count(*) FROM mart_indicator
  WHERE indicator_id = 'SP.DYN.LE00.IN' AND value NOT BETWEEN 30 AND 100

  UNION ALL SELECT 'gdp_per_capita_inconsistent',
         'GDP / population differs from GDP per capita by more than 0.5%',
         count(*) FROM pivoted
  WHERE gdp IS NOT NULL AND population > 0 AND gdp_per_capita > 0
    AND abs(gdp / population / gdp_per_capita - 1) > 0.005
)
SELECT check_name, description, failed_rows, failed_rows = 0 AS passed FROM checks;
