// Run with: npm test   (no network: the API is replaced by tests/fixtures/sample_response.json)
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { DuckDBInstance } from '@duckdb/node-api';
import { buildUrls, getJson, fetchAllPages, runPipeline } from '../ingest/lib.js';

const fixture = () => structuredClone(
  JSON.parse(readFileSync('tests/fixtures/sample_response.json', 'utf8')));

async function newDb() {
  const instance = await DuckDBInstance.create(':memory:');
  return instance.connect();
}
async function rows(db, sql) {
  return (await db.runAndReadAll(sql)).getRowObjectsJson();
}
async function build(db, fx = fixture()) {
  return runPipeline(db, fx);
}

// ---------- API handling (fake responses, no network) ----------

test('buildUrls uses source=2, the year range and all countries/indicators', () => {
  const { indicatorUrl, countryUrl } = buildUrls(fixture().config);
  assert.match(indicatorUrl, /country\/AAA;BBB\/indicator\/NY\.GDP\.MKTP\.CD;/);
  assert.match(indicatorUrl, /source=2&date=2019:2021&per_page=100/);
  assert.match(countryUrl, /country\/AAA;BBB\?per_page=100/);
});

test('fetchAllPages follows every page and records page + url per row', async () => {
  const pages = {
    1: [{ pages: 2, total: 3, lastupdated: 'd' }, [{ id: 1 }, { id: 2 }]],
    2: [{ pages: 2, total: 3, lastupdated: 'd' }, [{ id: 3 }]],
  };
  const fake = async url => pages[Number(url.match(/page=(\d+)/)[1])];
  const out = await fetchAllPages('http://x?a=1', fake);
  assert.equal(out.length, 3);
  assert.deepEqual(out.map(r => r.page), [1, 1, 2]);
  assert.equal(out[2].pageUrl, 'http://x?a=1&page=2');
});

test('fetchAllPages fails on an API error body returned with HTTP 200', async () => {
  const fake = async () => [{ message: [{ id: '120', value: 'Invalid value' }] }];
  await assert.rejects(fetchAllPages('http://x?a=1', fake), /Invalid value/);
});

test('fetchAllPages fails when the rows received do not match meta.total', async () => {
  const fake = async () => [{ pages: 1, total: 5, lastupdated: 'd' }, [{ id: 1 }]];
  await assert.rejects(fetchAllPages('http://x?a=1', fake), /Row count mismatch/);
});

test('getJson retries a failing request and then succeeds', async () => {
  let calls = 0;
  const flaky = async () => {
    calls++;
    if (calls < 3) throw new Error('boom');
    return { ok: true, json: async () => ({ hello: 'world' }) };
  };
  const out = await getJson('http://x', { fetchImpl: flaky, backoffMs: 1 });
  assert.deepEqual(out, { hello: 'world' });
  assert.equal(calls, 3);
});

test('getJson gives up after the last try and surfaces the error', async () => {
  let calls = 0;
  const down = async () => { calls++; return { ok: false, status: 503 }; };
  await assert.rejects(getJson('http://x', { fetchImpl: down, backoffMs: 1 }), /HTTP 503/);
  assert.equal(calls, 3);
});

// ---------- idempotency and raw history ----------

test('re-running with identical data adds no raw rows (idempotent)', async () => {
  const db = await newDb();
  await build(db);
  const first = await rows(db, 'SELECT count(*) AS n FROM raw_indicator');
  await build(db);
  const second = await rows(db, 'SELECT count(*) AS n FROM raw_indicator');
  const mart = await rows(db, 'SELECT count(*) AS n FROM mart_indicator');
  assert.equal(first[0].n, '20');
  assert.equal(second[0].n, '20');
  assert.equal(mart[0].n, '24');
});

test('a corrected value is kept as a new raw version; staging uses the latest', async () => {
  const db = await newDb();
  await build(db);
  const fx = fixture();
  const gdp2021 = fx.indicatorRows.find(r =>
    r.record.countryiso3code === 'AAA' && r.record.indicator.id === 'NY.GDP.MKTP.CD'
    && r.record.date === '2021');
  gdp2021.record.value = 1300;
  await build(db, fx);

  const raw = await rows(db, `SELECT count(*) AS n FROM raw_indicator
                              WHERE business_key = 'AAA|NY.GDP.MKTP.CD|2021'`);
  assert.equal(raw[0].n, '2');                       // old and new version both kept
  const stg = await rows(db, `SELECT value FROM stg_indicator
                              WHERE country_id='AAA' AND indicator_id='NY.GDP.MKTP.CD' AND year=2021`);
  assert.equal(stg.length, 1);                       // one row per key
  assert.equal(stg[0].value, 1300);
});

// ---------- missing data is meaningful ----------

test('mart covers the full config grid; null and absent observations are missing, never 0', async () => {
  const db = await newDb();
  await build(db);
  const mart = await rows(db, 'SELECT count(*) AS n FROM mart_indicator');
  assert.equal(mart[0].n, '24');                     // 2 countries x 4 indicators x 3 years

  const apiNull = await rows(db, `SELECT value, is_missing FROM mart_indicator
    WHERE country_id='BBB' AND indicator_id='NY.GDP.MKTP.CD' AND year=2020`);
  assert.deepEqual(apiNull, [{ value: null, is_missing: true }]);

  const absent = await rows(db, `SELECT value, is_missing, run_id FROM mart_indicator
    WHERE country_id='BBB' AND indicator_id='SP.POP.TOTL' AND year=2021`);
  assert.deepEqual(absent, [{ value: null, is_missing: true, run_id: null }]);

  const zeros = await rows(db, `SELECT count(*) AS n FROM mart_indicator
    WHERE is_missing AND value = 0`);
  assert.equal(zeros[0].n, '0');
});

test('a real zero is kept as a value, not treated as missing', async () => {
  const db = await newDb();
  await build(db);
  const r = await rows(db, `SELECT value, is_missing FROM mart_indicator
    WHERE country_id='AAA' AND indicator_id='SI.POV.DDAY' AND year=2020`);
  assert.deepEqual(r, [{ value: 0, is_missing: false }]);
});

test('missing-data report flags complete, incomplete and fully missing combinations', async () => {
  const db = await newDb();
  await build(db);
  const r = await rows(db, `SELECT country_id, indicator_id, completeness_status, missing_year_list
                            FROM rpt_missing_data`);
  const status = (c, i) => r.find(x => x.country_id === c && x.indicator_id === i);
  assert.equal(status('AAA', 'NY.GDP.MKTP.CD').completeness_status, 'complete');
  assert.equal(status('BBB', 'NY.GDP.MKTP.CD').completeness_status, 'incomplete');
  assert.equal(status('BBB', 'NY.GDP.MKTP.CD').missing_year_list, '2020');
  assert.equal(status('BBB', 'SI.POV.DDAY').completeness_status, 'missing');
});

// ---------- year-over-year change ----------

test('YoY handles first year, missing value, missing prior and zero prior', async () => {
  const db = await newDb();
  await build(db);
  const get = async (c, i, y) => (await rows(db, `SELECT yoy_change_pct, yoy_status FROM rpt_yoy_change
    WHERE country_id='${c}' AND indicator_id='${i}' AND year=${y}`))[0];

  assert.deepEqual(await get('AAA', 'NY.GDP.MKTP.CD', 2019), { yoy_change_pct: null, yoy_status: 'no_prior_year' });
  assert.deepEqual(await get('AAA', 'NY.GDP.MKTP.CD', 2020), { yoy_change_pct: 10, yoy_status: 'ok' });
  assert.deepEqual(await get('BBB', 'NY.GDP.MKTP.CD', 2020), { yoy_change_pct: null, yoy_status: 'missing_value' });
  // prior year is null: do not fall back to 2019 (last known value)
  assert.deepEqual(await get('BBB', 'NY.GDP.MKTP.CD', 2021), { yoy_change_pct: null, yoy_status: 'missing_prior' });
  // prior year is exactly 0: no division by zero
  assert.deepEqual(await get('AAA', 'SI.POV.DDAY', 2021), { yoy_change_pct: null, yoy_status: 'zero_prior' });
});

// ---------- latest-year comparison and income groups ----------

test('latest-year report ranks only countries at the indicator latest year', async () => {
  const db = await newDb();
  await build(db);
  const r = await rows(db, `SELECT country_id, indicator_id, country_latest_year, years_behind,
                                   rank_in_latest_year, comparison_status FROM rpt_latest_year`);
  const get = (c, i) => r.find(x => x.country_id === c && x.indicator_id === i);

  assert.equal(Number(get('BBB', 'NY.GDP.MKTP.CD').rank_in_latest_year), 1);   // 2200 > 1210
  assert.equal(Number(get('AAA', 'NY.GDP.MKTP.CD').rank_in_latest_year), 2);
  const old = get('BBB', 'SP.POP.TOTL');                                  // newest value is 2020
  assert.equal(old.comparison_status, 'older_year');
  assert.equal(Number(old.years_behind), 1);
  assert.equal(old.rank_in_latest_year, null);
  assert.equal(get('BBB', 'SI.POV.DDAY').comparison_status, 'no_data');
});

test('income-group report separates countries in the group from countries reporting', async () => {
  const db = await newDb();
  await build(db);
  const r = (await rows(db, `SELECT countries_total, countries_reporting, avg_value
    FROM rpt_income_group
    WHERE income_group_name='Lower middle income' AND indicator_id='NY.GDP.MKTP.CD' AND year=2020`))[0];
  assert.equal(r.countries_total, '1');
  assert.equal(r.countries_reporting, '0');
  assert.equal(r.avg_value, null);                                        // not 0
});

// ---------- data-quality checks ----------

test('all data-quality checks pass on the clean fixture', async () => {
  const db = await newDb();
  const { dq } = await build(db);
  assert.deepEqual(dq.filter(c => !c.passed), []);
  assert.ok(dq.length >= 10);
});

test('related-indicator check fails when GDP / population disagrees with GDP per capita', async () => {
  const db = await newDb();
  const fx = fixture();
  fx.indicatorRows.find(r => r.record.countryiso3code === 'AAA'
    && r.record.indicator.id === 'NY.GDP.PCAP.CD' && r.record.date === '2020').record.value = 200;
  const { dq } = await build(db, fx);
  const failed = dq.filter(c => !c.passed).map(c => c.check_name);
  assert.deepEqual(failed, ['gdp_per_capita_inconsistent']);
});

test('value-range checks fail on a negative population and impossible life expectancy', async () => {
  const db = await newDb();
  const fx = fixture();
  fx.config.indicators.push('SP.DYN.LE00.IN');
  const pop = fx.indicatorRows.find(r => r.record.indicator.id === 'SP.POP.TOTL');
  pop.record.value = -5;
  fx.indicatorRows.push({ ...structuredClone(pop),
    record: { ...structuredClone(pop.record), indicator: { id: 'SP.DYN.LE00.IN', value: 'Life expectancy' },
              date: '2019', value: 130 } });
  const { dq } = await build(db, fx);
  const failed = dq.filter(c => !c.passed).map(c => c.check_name);
  assert.ok(failed.includes('value_not_positive'));
  assert.ok(failed.includes('life_expectancy_out_of_range'));
});
