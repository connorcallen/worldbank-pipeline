import { mkdirSync, readFileSync, readdirSync } from 'node:fs';
import { DuckDBInstance } from '@duckdb/node-api';
import { createHash, randomUUID } from 'node:crypto';

const config = JSON.parse(readFileSync('config/pipeline.json', 'utf8'));
const { countries, indicators, years: yearRange, pageSize } = config;

const baseUrl = 'https://api.worldbank.org/v2/country';

// source=2 (World Development Indicators) is required for multi-indicator requests
const indicatorUrl = `${baseUrl}/${countries.join(';')}/indicator/${indicators.join(';')}`
  + `?source=2&date=${yearRange.min}:${yearRange.max}&per_page=${pageSize}&format=json`;

const countryUrl = `${baseUrl}/${countries.join(';')}?per_page=${pageSize}&format=json`;

async function getJson(requestUrl, tries = 3) {
  for (let attempt = 1; attempt <= tries; attempt++) {
    try {
      const res = await fetch(requestUrl, { signal: AbortSignal.timeout(15000) });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return await res.json();
    } catch (err) {
      if (attempt === tries) throw err;
      await new Promise(r => setTimeout(r, 1000 * 2 ** attempt));
    }
  }
}

async function fetchAllPages(baseQueryUrl) {
  const rows = [];
  let page = 1, pages = 1, total = 0;
  while (page <= pages) {
    const pageUrl = `${baseQueryUrl}&page=${page}`;
    const [meta, records] = await getJson(pageUrl);
    if (!records) throw new Error(JSON.stringify(meta));
    pages = meta.pages;
    total = meta.total;
    for (const record of records) {
      rows.push({ record, page, pageUrl, lastupdated: meta.lastupdated });
    }
    page++;
  }
  if (rows.length !== total) throw new Error('Row count mismatch');
  return rows;
}

async function createRawTable(db, table) {
  await db.run(`CREATE TABLE IF NOT EXISTS ${table} (
    payload JSON,
    business_key VARCHAR,
    payload_hash VARCHAR,
    run_id VARCHAR,
    source_url VARCHAR,
    page INTEGER,
    source_lastupdated VARCHAR,
    loaded_at TIMESTAMPTZ DEFAULT now()
  )`);
}

// insert a row only if it differs from the latest saved version of the same key
async function loadRaw(db, table, rows, keyOf, runId) {
  for (const { record, page, pageUrl, lastupdated } of rows) {
    const payload = JSON.stringify(record);
    const key = keyOf(record);
    const hash = createHash('sha256').update(payload).digest('hex');
    await db.run(
      `INSERT INTO ${table}
         (payload, business_key, payload_hash, run_id, source_url, page, source_lastupdated)
       SELECT $1::JSON, $2, $3, $4, $5, $6, $7
       WHERE COALESCE((SELECT payload_hash FROM ${table}
                       WHERE business_key = $2
                       ORDER BY loaded_at DESC LIMIT 1), '') <> $3`,
      [payload, key, hash, runId, pageUrl, page, lastupdated ?? null]
    );
  }
}

// 1. get the data (before touching the database)
const indicatorRows = await fetchAllPages(indicatorUrl);
const countryRows = await fetchAllPages(countryUrl);

// 2. open the database
mkdirSync('data', { recursive: true });
const instance = await DuckDBInstance.create('data/pipeline.duckdb');
const db = await instance.connect();

try {
  // 3. raw tables (history, never replaced)
  await createRawTable(db, 'raw_indicator');
  await createRawTable(db, 'raw_country');

  // 3b. config tables (rebuilt from config every run)
  await db.run(`CREATE OR REPLACE TABLE cfg_country   (country_id VARCHAR PRIMARY KEY)`);
  await db.run(`CREATE OR REPLACE TABLE cfg_indicator (indicator_id VARCHAR PRIMARY KEY)`);
  await db.run(`CREATE OR REPLACE TABLE cfg_year      (year INTEGER PRIMARY KEY)`);

  for (const c of countries)
    await db.run('INSERT INTO cfg_country VALUES ($1)', [c]);
  for (const i of indicators)
    await db.run('INSERT INTO cfg_indicator VALUES ($1)', [i]);
  for (let y = yearRange.min; y <= yearRange.max; y++)
    await db.run('INSERT INTO cfg_year VALUES ($1)', [y]);

  // 4. load raw
  const runId = randomUUID();
  await loadRaw(db, 'raw_indicator', indicatorRows,
    r => `${r.countryiso3code}|${r.indicator.id}|${r.date}`, runId);
  await loadRaw(db, 'raw_country', countryRows, r => r.id, runId);

  // 5. transform
  for (const file of ['01_staging', '01_dim_country','01_dim_indicator', '02_marts']) {
    await db.run(readFileSync(`sql/${file}.sql`, 'utf8'));
  }
  // 5b. reports
  for (const file of readdirSync('sql/reports').filter(f => f.endsWith('.sql')).sort()) {
    await db.run(readFileSync(`sql/reports/${file}`, 'utf8'));
  }

  // 5c. data-quality checks: print results, fail the run before exporting if any check fails
  await db.run(readFileSync('sql/checks/dq_checks.sql', 'utf8'));
  const dq = (await db.runAndReadAll(
    'SELECT check_name, failed_rows, passed FROM dq_results ORDER BY 1')).getRowObjectsJson();
  console.table(dq);
  const failedChecks = dq.filter(r => !r.passed).map(r => r.check_name);
  if (failedChecks.length) throw new Error(`Data-quality checks failed: ${failedChecks.join(', ')}`);

  // 5d. export reports + clean mart to CSV (sorted so re-runs give identical files)
  mkdirSync('output', { recursive: true });
  const views = await db.runAndReadAll(
    `SELECT table_name FROM information_schema.tables
     WHERE table_name LIKE 'rpt\\_%' ESCAPE '\\' ORDER BY 1`);
  for (const name of [...views.getColumnsJson()[0], 'mart_indicator', 'dq_results']) {
    await db.run(`COPY (SELECT * FROM ${name} ORDER BY ALL)
                  TO 'output/${name}.csv' (HEADER, DELIMITER ',')`);
    console.log(`exported output/${name}.csv`);
  }

  // 6. check counts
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