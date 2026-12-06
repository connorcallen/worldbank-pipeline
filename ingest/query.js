import { readFileSync } from 'node:fs';
import { DuckDBInstance } from '@duckdb/node-api';

const [flag, value] = process.argv.slice(2);
const sql = flag === '--file' ? readFileSync(value, 'utf8') : flag;

const instance = await DuckDBInstance.create('data/pipeline.duckdb');
const db = await instance.connect();
const result = await db.runAndReadAll(sql);
console.table(result.getRowObjectsJson());
db.closeSync();