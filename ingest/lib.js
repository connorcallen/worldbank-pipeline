import { readFileSync, readdirSync } from 'node:fs';
import { createHash, randomUUID } from 'node:crypto';

const baseUrl = 'https://api.worldbank.org/v2/country';

export function buildUrls({ countries, indicators, years, pageSize }) {
  // source=2 (World Development Indicators) is required for multi-indicator requests
  return {
    indicatorUrl: `${baseUrl}/${countries.join(';')}/indicator/${indicators.join(';')}`
      + `?source=2&date=${years.min}:${years.max}&per_page=${pageSize}&format=json`,
    countryUrl: `${baseUrl}/${countries.join(';')}?per_page=${pageSize}&format=json`,
  };
}

// retries with exponential backoff; fetchImpl and backoffMs are injectable so tests need no network
export async function getJson(requestUrl, { tries = 3, fetchImpl = fetch, backoffMs = 1000 } = {}) {
  for (let attempt = 1; attempt <= tries; attempt++) {
    try {
      const res = await fetchImpl(requestUrl, { signal: AbortSignal.timeout(15000) });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return await res.json();
    } catch (err) {
      if (attempt === tries) throw err;
      await new Promise(r => setTimeout(r, backoffMs * 2 ** attempt));
    }
  }
}

export async function fetchAllPages(baseQueryUrl, getJsonFn = getJson) {
  const rows = [];
  let page = 1, pages = 1, total = 0;
  while (page <= pages) {
    const pageUrl = `${baseQueryUrl}&page=${page}`;
    const [meta, records] = await getJsonFn(pageUrl);
    if (!records) throw new Error(JSON.stringify(meta));   // API can return HTTP 200 with an error body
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

export async function createRawTable(db, table) {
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
export async function loadRaw(db, table, rows, keyOf, runId) {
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

// everything after the API calls: raw -> config -> staging/dims/mart -> reports -> DQ checks.
// Takes already-fetched rows, so tests can feed it a fixture.
export async function runPipeline(db, { config, indicatorRows, countryRows, sqlDir = 'sql' }) {
  const { countries, indicators, years } = config;

  await createRawTable(db, 'raw_indicator');
  await createRawTable(db, 'raw_country');

  await db.run(`CREATE OR REPLACE TABLE cfg_country   (country_id VARCHAR PRIMARY KEY)`);
  await db.run(`CREATE OR REPLACE TABLE cfg_indicator (indicator_id VARCHAR PRIMARY KEY)`);
  await db.run(`CREATE OR REPLACE TABLE cfg_year      (year INTEGER PRIMARY KEY)`);
  for (const c of countries) await db.run('INSERT INTO cfg_country VALUES ($1)', [c]);
  for (const i of indicators) await db.run('INSERT INTO cfg_indicator VALUES ($1)', [i]);
  for (let y = years.min; y <= years.max; y++) await db.run('INSERT INTO cfg_year VALUES ($1)', [y]);

  const runId = randomUUID();
  await loadRaw(db, 'raw_indicator', indicatorRows,
    r => `${r.countryiso3code}|${r.indicator.id}|${r.date}`, runId);
  await loadRaw(db, 'raw_country', countryRows, r => r.id, runId);

  for (const file of ['01_staging', '01_dim_country', '01_dim_indicator', '02_marts']) {
    await db.run(readFileSync(`${sqlDir}/${file}.sql`, 'utf8'));
  }
  for (const file of readdirSync(`${sqlDir}/reports`).filter(f => f.endsWith('.sql')).sort()) {
    await db.run(readFileSync(`${sqlDir}/reports/${file}`, 'utf8'));
  }
  await db.run(readFileSync(`${sqlDir}/checks/dq_checks.sql`, 'utf8'));

  const dq = (await db.runAndReadAll(
    'SELECT check_name, failed_rows, passed FROM dq_results ORDER BY 1')).getRowObjectsJson();
  return { runId, dq };
}
