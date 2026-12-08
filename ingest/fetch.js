import { mkdirSync, readFileSync } from 'node:fs';
import { DuckDBInstance } from '@duckdb/node-api';
import { buildUrls, fetchAllPages, runPipeline } from './lib.js';

const config = JSON.parse(readFileSync('config/pipeline.json', 'utf8'));
const { indicatorUrl, countryUrl } = buildUrls(config);

// 1. get the data (before touching the database)
const indicatorRows = await fetchAllPages(indicatorUrl);
const countryRows = await fetchAllPages(countryUrl);

// 2. open the database
mkdirSync('data', { recursive: true });
const instance = await DuckDBInstance.create('data/pipeline.duckdb');
const db = await instance.connect();

try {
  // 3. raw -> staging -> marts -> reports -> data-quality checks
  const { dq } = await runPipeline(db, { config, indicatorRows, countryRows });
  console.table(dq);
  const failedChecks = dq.filter(r => !r.passed).map(r => r.check_name);
  if (failedChecks.length) throw new Error(`Data-quality checks failed: ${failedChecks.join(', ')}`);

  // 4. export reports + clean mart + DQ results to CSV (sorted so re-runs give identical files)
  mkdirSync('output', { recursive: true });
  const views = await db.runAndReadAll(
    `SELECT table_name FROM information_schema.tables
     WHERE table_name LIKE 'rpt\\_%' ESCAPE '\\' ORDER BY 1`);
  for (const name of [...views.getColumnsJson()[0], 'mart_indicator', 'dq_results']) {
    await db.run(`COPY (SELECT * FROM ${name} ORDER BY ALL)
                  TO 'output/${name}.csv' (HEADER, DELIMITER ',')`);
    console.log(`exported output/${name}.csv`);
  }

  // 5. check counts
  const counts = await db.runAndReadAll(`
    SELECT (SELECT count(*) FROM raw_indicator) AS raw_indicator,
           (SELECT count(*) FROM raw_country)   AS raw_country,
           (SELECT count(*) FROM stg_indicator) AS staging,
           (SELECT count(*) FROM dim_indicator) AS dim_indicator,
           (SELECT count(*) FROM dim_country)   AS dim_country,
           (SELECT count(*) FROM mart_indicator) AS mart`);
  console.log(counts.getRowObjectsJson());
} finally {
  db.closeSync();
}
