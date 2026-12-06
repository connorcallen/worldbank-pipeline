import { mkdirSync, readFileSync } from 'node:fs';
import { DuckDBInstance } from '@duckdb/node-api';
import { createHash, randomUUID } from 'node:crypto';


const config = JSON.parse(readFileSync('config/pipeline.json', 'utf8'));
const { countries, indicators, years: yearRange, pageSize } = config;

const baseUrl = 'https://api.worldbank.org/v2/country';

// source=2 (World Development Indicators) is required for multi-indicator requests
const url = `${baseUrl}/${countries.join(';')}/indicator/${indicators.join(';')}`
  + `?source=2&date=${yearRange.min}:${yearRange.max}&per_page=${pageSize}&format=json`;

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

// 1. get the data
const rows = await fetchAllPages(url);

// 2. open the database / create tables
mkdirSync('data', { recursive: true });
const instance = await DuckDBInstance.create('data/pipeline.duckdb');
const db = await instance.connect();

try {
  // 3. raw table (history, never replaced)
  await db.run(`CREATE TABLE IF NOT EXISTS raw_indicator (
  payload JSON,
  business_key VARCHAR,
  payload_hash VARCHAR,
  run_id VARCHAR,
  source_url VARCHAR,
  page INTEGER,
  source_lastupdated VARCHAR,
  loaded_at TIMESTAMPTZ DEFAULT now()
)`);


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

for (const { record, page, pageUrl, lastupdated } of rows) {
  const payload = JSON.stringify(record);
  const key = `${record.countryiso3code}|${record.indicator.id}|${record.date}`;
  const hash = createHash('sha256').update(payload).digest('hex');
  await db.run(
    `INSERT INTO raw_indicator
       (payload, business_key, payload_hash, run_id, source_url, page, source_lastupdated)
     SELECT $1::JSON, $2, $3, $4, $5, $6, $7
     WHERE COALESCE((SELECT payload_hash FROM raw_indicator
                     WHERE business_key = $2
                     ORDER BY loaded_at DESC LIMIT 1), '') <> $3`,
    [payload, key, hash, runId, pageUrl, page, lastupdated ?? null]
  );
}

  // 5. transform
  for (const file of ['01_staging', '02_marts']) {
    await db.run(readFileSync(`sql/${file}.sql`, 'utf8'));
  }

  // 6. check counts
  const counts = await db.runAndReadAll(`
    SELECT (SELECT count(*) FROM raw_indicator) AS raw,
           (SELECT count(*) FROM stg_indicator) AS staging,
           (SELECT count(*) FROM mart_indicator) AS mart`);
  console.log(counts.getRowObjectsJson());
} finally {
  db.closeSync();
}