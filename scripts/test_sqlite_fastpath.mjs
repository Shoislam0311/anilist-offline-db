#!/usr/bin/env node
/* SQLite hot-path check: expression indexes are ensured at first use, idMal
 * lookups hit the indexed column, and projected Page hydration assembles
 * `genres` from child tables instead of parsing raw_json. */
import { Readable } from 'node:stream';
import { rmSync } from 'node:fs';
import { createClient } from '@libsql/client';

const dbPath = `/tmp/opencode/fastpath-${process.pid}.db`;
const url = `file:${dbPath}`;
let failed = 0;
const ok = (cond, msg) => { if (!cond) throw new Error(msg); };
const test = async (name, fn) => {
  try { await fn(); console.log(`  \u2713 ${name}`); }
  catch (e) { failed++; console.log(`  \u2717 ${name}\n      ${e.message}`); }
};

const c = createClient({ url, authToken: 'local' });
await c.batch([
  `CREATE TABLE anime (
    id INTEGER PRIMARY KEY, type TEXT, status TEXT, format TEXT,
    season TEXT, season_year INTEGER,
    start_year INTEGER, start_month INTEGER, start_day INTEGER,
    end_year INTEGER, end_month INTEGER, end_day INTEGER,
    average_score REAL, popularity INTEGER, id_mal INTEGER,
    title_romaji TEXT, title_english TEXT, title_native TEXT,
    title_user_preferred TEXT, raw_json TEXT
  )`,
  `CREATE TABLE genres (id INTEGER PRIMARY KEY, name TEXT)`,
  `CREATE TABLE anime_genres (anime_id INTEGER, genre_id INTEGER, UNIQUE(anime_id, genre_id))`,
  `CREATE TABLE sync_state (key TEXT PRIMARY KEY, value TEXT)`,
  `INSERT INTO sync_state VALUES ('bootstrap_complete', '1')`,
  `INSERT INTO genres VALUES (1, 'Action'), (2, 'Comedy')`,
  `INSERT INTO anime (id, type, status, format, season, season_year, average_score, popularity, id_mal, title_romaji, title_english, raw_json)
    VALUES (10, 'ANIME', 'RELEASING', 'TV', 'FALL', 2026, 80, 5000, 1, 'Alpha', 'Alpha EN', '{"id":10,"genres":["RAW"]}'),
           (20, 'ANIME', 'FINISHED', 'TV', 'SPRING', 2024, 90, 9000, 2, 'Beta', 'Beta EN', '{"id":20}'),
           (30, 'ANIME', 'FINISHED', 'MOVIE', 'WINTER', 2020, 70, 1000, 3, 'Gamma', 'Gamma EN', '{"id":30}')`,
  `INSERT INTO anime_genres VALUES (10, 1), (10, 2), (20, 1)`,
], 'write');
c.close();

process.env.TURSO_URL = url;
process.env.TURSO_AUTH_TOKEN = 'local';
process.env.TURSO_REQUIRED = '1';
process.env.DATA_BASE_URL = 'http://127.0.0.1:9';

const apiUrl = new URL('../api/index.js', import.meta.url).href;
const { default: handler } = await import(`${apiUrl}?fastpath=1`);

function call(query, variables = {}) {
  return new Promise((resolve, reject) => {
    const body = Buffer.from(JSON.stringify({ query, variables }));
    const req = new Readable({ read() {} });
    req.method = 'POST';
    req.url = '/';
    req.headers = { 'content-type': 'application/json', 'content-length': String(body.length) };
    const chunks = [];
    const res = {
      writeHead(status) { this.status = status; },
      end(data) { if (data) chunks.push(Buffer.from(data)); resolve({ status: this.status, body: Buffer.concat(chunks).toString() }); },
    };
    req.push(body); req.push(null);
    handler(req, res).catch(reject);
  });
}

try {
  await test('Page media projection assembles genres from child tables (not raw_json)', async () => {
    const r = await call(`{ Page(page: 1, perPage: 2) { pageInfo { total } media(sort: POPULARITY_DESC) { id title { romaji } genres } } }`);
    const body = JSON.parse(r.body);
    ok(!body.errors, JSON.stringify(body.errors));
    const page = body.data.Page;
    ok(page.pageInfo.total === 3, `total ${page.pageInfo.total}`);
    ok(page.media[0].id === 20 && page.media[1].id === 10, `order ${page.media.map((m) => m.id)}`);
    ok(JSON.stringify(page.media[1].genres) === JSON.stringify(['Action', 'Comedy']), `genres ${JSON.stringify(page.media[1].genres)}`);
    ok(page.media[0].title.romaji === 'Beta', `title ${JSON.stringify(page.media[0].title)}`);
  });
  await test('Media(idMal) lookup returns the indexed row', async () => {
    const r = await call(`{ Media(idMal: 2) { id title { romaji } } }`);
    const body = JSON.parse(r.body);
    ok(!body.errors, JSON.stringify(body.errors));
    ok(body.data.Media.id === 20, `id ${body.data.Media?.id}`);
  });
  await test('ensureQueryIndexes created expression + idMal indexes', async () => {
    const c2 = createClient({ url, authToken: 'local' });
    const rs = await c2.execute(`SELECT name FROM sqlite_master WHERE type='index' AND name IN ('idx_anime_type_status_pop','idx_anime_type_status_end','idx_anime_type_format_score','idx_anime_type_season_pop','idx_anime_id_mal')`);
    const names = rs.rows.map((r) => r.name);
    c2.close();
    ok(names.length === 5, `indexes ${JSON.stringify(names)}`);
  });
} finally {
  for (const suffix of ['', '-wal', '-shm']) {
    try { rmSync(dbPath + suffix, { force: true }); } catch { /* ignore */ }
  }
}
if (failed) { console.error(`${failed} failed`); process.exit(1); }
console.log('sqlite fastpath: all passed');
