# World Bank indicators pipeline

A small, local, config-driven pipeline. It pulls country metadata and indicator observations from the public World Bank API, stores every response untouched, builds a clean model on top, and produces four analytics outputs, automated data-quality checks and tests.

- **Stack:** Node.js (ingest) + DuckDB (single-file database, all transformations in SQL) + optional Python/Plotly dashboard.
- **No keys, no cloud, no paid accounts.** Everything runs on a laptop.

## Quick start

Requirements: Node 20+. Python 3.10+ is only needed for the optional dashboard.

```bash
npm install
npm run pipeline      # fetch -> raw -> staging -> marts -> reports -> DQ checks -> CSVs in output/
npm test              # 17 tests, no network
```

Optional dashboard:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
npm run dashboard     # writes output/dashboard.html (needs internet to load plotly.js)
```

Notes:
- DuckDB allows one writer. Close the DuckDB UI or CLI before `npm run pipeline`.
- `node ingest/query.js "SELECT ..."` runs one ad-hoc SQL statement against `data/pipeline.duckdb`.
- Re-running is safe (see *Idempotency*). Sample output from a real run is committed in `output/`.

## Add a country, indicator or year

Edit `config/pipeline.json` and run `npm run pipeline`. Nothing else changes.

```json
{
  "countries": ["BRA", "CAN", "DEU", "GBR", "IND", "JPN", "MEX", "USA", "ZAF"],
  "indicators": ["NY.GDP.MKTP.CD", "NY.GDP.PCAP.CD", "SP.DYN.LE00.IN", "SP.POP.TOTL"],
  "years": { "min": 2018, "max": 2024 },
  "pageSize": 100
}
```

The config is loaded into `cfg_*` tables on every run, and the SQL reads the grid from those tables, so there are no hard-coded lists in SQL. I checked this by adding `SI.POV.DDAY` (poverty headcount): it flowed through staging, the mart, the reports and the dashboard, and it produced real gaps (see *Assumptions*). I reverted it afterwards.

## Project layout

```
config/pipeline.json        what to pull
ingest/fetch.js             entry point: fetch, run, export
ingest/lib.js               paging, retries, raw loading, runPipeline()
ingest/query.js             ad-hoc SQL helper
sql/01_*.sql, 02_marts.sql  staging, dimensions, mart
sql/reports/rpt_*.sql       the four analytics outputs (+ missing-data)
sql/checks/dq_checks.sql    data-quality checks
tests/                      node:test + fixture (no live API)
output/                     sample CSVs (committed)
viz/build_report.py         optional Plotly dashboard
```

## Data model

```
raw_indicator  raw_country          (append-only history, one row per version)
      |             |
stg_indicator   dim_country         (latest version per key)
      |             |
      |        dim_indicator
      |             |
mart_indicator ----(FKs)            (full config grid, one row per country x indicator x year)
      |
rpt_* views  ->  output/*.csv
```

| Table | Grain | Key |
|---|---|---|
| `raw_indicator` | one version of one observation | `business_key` = `country\|indicator\|year`, plus `payload_hash` |
| `raw_country` | one version of one country | `business_key` = country id |
| `stg_indicator` | one latest observation per country, indicator, year | (`country_id`, `indicator_id`, `year`) |
| `dim_country` | one row per country (id, name, region, income group) | `country_id` |
| `dim_indicator` | one row per indicator | `indicator_id` |
| `mart_indicator` | one row per configured country x indicator x year | (`country_id`, `indicator_id`, `year`), FKs to both dims |
| `cfg_country`, `cfg_indicator`, `cfg_year` | rebuilt from config each run | the config values |

- **Raw is separate from clean.** `raw_*` keep the API payload as JSON, exactly as received, and are never replaced. Everything downstream is rebuilt from them with `CREATE OR REPLACE`.
- **Traceability.** Every mart row carries `run_id`, `source_url` (the exact page URL), `page`, `source_lastupdated` (the API's `meta.lastupdated`) and `payload_hash`, so any value can be traced back to the raw record and the HTTP response it came from. The country endpoint returns no `lastupdated`, so that column is null for countries.
- **`run_id`, `source_url` and `page` describe the load that first captured this exact version of the record.** A re-run that sees an unchanged record (same hash) does not create a new row, so it keeps all three. This keeps provenance honest, but it means a database that has been through config changes (for example, a country added later) can carry older request URLs than a fresh one. A fresh database gives every row a new `run_id`, which is the only column that differs between a clean run and the committed sample in `output/`.

## Pipeline steps

1. **Fetch** (`ingest/lib.js`): one request covers all countries and indicators. It follows `meta.pages`, checks that the rows received match `meta.total`, retries failures 3 times with exponential backoff and a 15 s timeout, and fails the run if the API returns an error body with HTTP 200. All fetching finishes before the database is touched, so a failed fetch leaves the database unchanged.
2. **Raw load:** each record is hashed (SHA-256 of its JSON). It is inserted only if the hash differs from the latest saved version of the same business key.
3. **Staging and dimensions:** extract typed columns from the JSON and keep the latest version per key, filtered to what is in the config.
4. **Mart:** `cfg_country x cfg_indicator x cfg_year` LEFT JOIN staging, with `is_missing`.
5. **Reports:** every file in `sql/reports/` is run in order.
6. **DQ checks:** `sql/checks/dq_checks.sql` builds `dq_results`. The run fails (non-zero exit) before exporting if any check fails.
7. **Export:** each `rpt_*` view, `mart_indicator` and `dq_results` are written to `output/*.csv`, sorted so identical data gives identical files. Aggregates that add many floating-point values (the income-group average) are computed with exact decimals, because a double-precision sum can change its last digit depending on the order DuckDB adds the rows.

## Analytics outputs

| Output | File | What it shows |
|---|---|---|
| Missing / incomplete combinations | `rpt_missing_data` | per country + indicator: expected vs available years, list of missing years, status `complete` / `incomplete` / `missing` |
| Year-over-year change | `rpt_yoy_change` | value, prior-year value, absolute and % change, and a `yoy_status` of `ok`, `no_prior_year`, `missing_value`, `missing_prior` or `zero_prior` |
| Country comparison, latest year | `rpt_latest_year` | each country's latest available year per indicator, how many years behind it is, its value, and rank among countries at the indicator's latest year |
| Indicators by income group by year | `rpt_income_group` | countries in group vs reporting, average, median, min and max |

## Data-quality checks and tests

`dq_checks.sql` has 11 checks, each counting violating rows (0 = pass): duplicate keys in staging, mart and dimensions; null keys; mart row count equals countries x indicators x years; every country has an income group; every indicator has a dimension row; every real value has `run_id`, `source_url` and `payload_hash`; population, GDP and GDP per capita are positive; life expectancy is between 30 and 100; and the related-indicator check below.

**Related-indicator check:** GDP / population must match GDP per capita within 0.5%. On the real data the largest difference is about 5e-15, because the World Bank derives per-capita GDP from the other two, so 0.5% leaves room for rounding or a revision while still catching a mismatched or corrupted series.

`npm test` runs 17 tests against `tests/fixtures/sample_response.json`, a hand-built two-country response. They cover paging, an API error body, a row-count mismatch, retry and give-up, idempotent re-runs, a corrected value kept as a new raw version, null and absent observations treated as missing (never 0), a real 0 kept as a value, every `yoy_status`, the latest-year ranking, income-group totals versus reporting, and the DQ checks passing on clean data and failing on bad data. I also ran the full flow on the real data to confirm 252 mart rows and all checks passing.

## Assumptions

- **Missing means null.** A null value from the API and a row the API does not return are both missing. Neither is converted to 0 or filled with the last known value. The mart is built from the config grid, so an absent row still appears as a row with `is_missing = true`.
- **Real data has no gaps** for these 4 indicators across 2018-2024. I checked the API output against the World Bank's own Excel download for the same query. To prove gap handling works on real data, I temporarily added `SI.POV.DDAY`, which has many gaps, and the reports behaved correctly. The fixture tests cover the same cases.
- **Income group is the current World Bank classification**, applied to all years. The API does not give historical classifications, so a country that changed group is shown in its current group for every year.
- **Group averages are unweighted** (each country counts once), computed with exact decimal arithmetic so the CSV is identical on every run. To keep that honest, the report also gives the median, min and max, and `countries_total` versus `countries_reporting`.
- **"Latest available year"** is per country and indicator, within the configured window, ignoring nulls. Rank 1 is the highest value, and only countries at the indicator's latest year are ranked so that values from different years are never compared.
- **YoY uses the true prior calendar year.** If last year is missing, the status says so, and there is no fallback to an older year. A prior value of exactly 0 gives `zero_prior` and a null percentage, not a divide-by-zero.
- **Source:** WDI (`source=2`), required by the API for multi-indicator requests. Values are stored exactly as returned.

## Trade-offs and key decisions

- **DuckDB over Postgres or SQLite.** One file, no server, strong JSON and window-function support, and the SQL is close to Snowflake's, which makes the production mapping easy.
- **Raw JSON in the database.** I keep the payload as received and parse it in SQL, so a new field or a changed parsing rule needs only a re-run, not a re-fetch.
- **Hash-based versioning instead of overwrite.** Re-runs are no-ops, and a corrected value from the API is kept next to the old one. The cost is a few more rows and a `QUALIFY` in staging.
- **Full window each run, not incremental.** About 252 values is cheap, and a full pull is simple and self-healing. It would not scale, which is covered in the production note.
- **Fetch before writing.** A failed or partial fetch cannot leave half-loaded data.
- **Checks fail the run.** A bad load stops before the outputs are written, so a CSV in `output/` always comes from a run whose checks passed.
- **SQL for logic, JS for plumbing.** Fetching, retries, hashing and loading are in JS. Every business rule is in a SQL file you can read on its own.
- **Interactive dashboard is optional and read-only.** It opens the database in read-only mode and is not part of the main flow.

## AI usage


I used Claude (Anthropic) as a pairing partner and reviewer throughout. I wrote and ran the core code and SQL myself (the ingest script, staging, marts and the YoY and income-group reports), and used the assistant to explain unfamiliar pieces (DuckDB, Node's `node:test`, git), review my code, suggest process improvement/redundant fixes, and draft the missing-data and latest-year reports, the data-quality checks, the test fixture and suite, the dashboard script and this README. I checked its output by running it: row counts at every layer (28, 56, 84, then 252), comparing against the World Bank's own Excel download, injecting gaps and bad values to confirm the reports and checks react, and reading every file before committing. It made mistakes that I caught this way, for example a join on the wrong column that made every value look missing while the row count still looked right.

## Production design note

**Scheduling and incremental loads.** An orchestrator (Airflow, Snowflake Tasks or Azure Data Factory triggers) would run the job daily; WDI changes only a few times a year, so more often is wasted effort. The fetch step would stop re-pulling the whole window: pull the full history once, then ask only for the most recent years (for example the last 3, to catch revisions) and compare `meta.lastupdated` with the last stored value to skip the call entirely when nothing changed. The business key plus the payload hash already make loads idempotent, so overlapping windows are harmless.

**Late and corrected data.** A revised value arrives with the same business key and a different hash, so it becomes a new raw version, and the old one stays for audit. Staging always uses the latest. To explain a changed number, compare versions by `loaded_at` and `source_lastupdated`. A "was X, now Y" report and an alert on large revisions (for example more than 5%) would be the next addition. Newly published years appear automatically when the year window moves.

**Monitoring, alerting and data quality.** Alerts on a failed run, on any failed check (the same `dq_results` table, loaded to a monitoring table with run id and timestamp), on a row count that drops below the grid size, and on freshness (no new raw versions for N days when updates are expected). The checks would grow with the data: thresholds from history rather than fixed bounds, year-on-year jumps beyond a tolerance, and completeness by country over time. Alerts go to Slack or PagerDuty; an owner would be named for each check.

**Backfills and replay.** Because raw is append-only and everything else is `CREATE OR REPLACE` from it, any logic fix is a replay: re-run the SQL against stored raw data without calling the API. A backfill for a new country or indicator is a config change and one run. Wider history uses the same code with a larger `years` range, split into chunks if it gets large. Raw should never be edited in place; a bad load is superseded by a later version.

**Mapping to a cloud stack.**
- **Snowflake + AWS:** Lambda or Glue Python-shell fetches to S3 as partitioned JSON (`run_id/page`), Snowpipe or `COPY INTO` loads it into raw tables with `VARIANT`, and the SQL files run as dbt models or Snowflake Tasks (very little changes, since `payload->>'$.x'` becomes `payload:x::string`). Dynamic Tables or Streams could replace the full rebuilds. Glue or EMR (Spark) only becomes necessary at a volume where one fetch no longer fits in a single worker. Orchestration in Airflow or MWAA.
- **Azure:** Data Factory (or a Function) lands JSON in ADLS Gen2, then loads into Synapse, Fabric or Databricks with the same SQL layers. Checks run as dbt tests or Great Expectations, with Azure Monitor alerts.
- **Governance:** secrets in Secrets Manager or Key Vault (none needed here), role-based access to raw versus marts, and column-level lineage from the traceability columns already in the model.

**Unfinished work and next steps.**
1. Incremental fetch with the freshness check described above.
2. A raw-schema contract: alert when the API response changes shape.
3. A revisions report and an alert on large changes.
4. Historical income-group classifications (a slowly changing dimension) instead of the current one.
5. A CI run of `npm test` plus a pipeline smoke run on a pull request.
6. Population-weighted group averages as an option next to the unweighted ones.
7. A `last_checked_at` column, so unchanged records show when they were last confirmed, not only when first captured.
