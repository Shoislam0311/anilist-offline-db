// Download the latest AniList SQLite DB from GitHub Releases.
// npm cannot ship the 1.7 GB file, so installers fetch it once into a cache.
import { createReadStream, createWriteStream, existsSync, mkdirSync, renameSync, statSync, unlinkSync } from 'node:fs';
import { createGunzip } from 'node:zlib';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { homedir } from 'node:os';
import { join, dirname } from 'node:path';
import { createClient } from '@libsql/client';

const URL = 'https://github.com/Shoislam0311/anilist-offline-db/releases/latest/download/anilist.db.gz';
const DEFAULT_PATH = process.env.ANILIST_DB_PATH
  || join(homedir(), '.cache', 'anilist-offline-db', 'anilist.db');

export async function runInstall() {
  if (process.env.ANILIST_SKIP_DB_DOWNLOAD === '1') {
    console.log('[anilist-offline-db] ANILIST_SKIP_DB_DOWNLOAD=1, skipping download');
    return;
  }
  if (existsSync(DEFAULT_PATH) && statSync(DEFAULT_PATH).size > 1_000_000_000) {
    console.log(`[anilist-offline-db] DB already present at ${DEFAULT_PATH}`);
    return;
  }
  mkdirSync(dirname(DEFAULT_PATH), { recursive: true });
  const gz = `${DEFAULT_PATH}.gz.part`;
  const tmp = `${DEFAULT_PATH}.tmp`;
  console.log(`[anilist-offline-db] downloading ${URL}`);
  const res = await fetch(URL);
  if (!res.ok) throw new Error(`download failed: HTTP ${res.status}`);
  await pipeline(Readable.fromWeb(res.body), createWriteStream(gz));
  console.log('[anilist-offline-db] decompressing...');
  await pipeline(createReadStream(gz), createGunzip(), createWriteStream(tmp));
  const db = createClient({ url: `file:${tmp}` });
  await db.execute('CREATE TABLE IF NOT EXISTS sync_state (key TEXT PRIMARY KEY, value TEXT)');
  await db.execute("INSERT OR REPLACE INTO sync_state(key,value) VALUES ('bootstrap_complete','1')");
	// close the client before rename (best effort)
  try { db.close(); } catch {}
  renameSync(tmp, DEFAULT_PATH);
  unlinkSync(gz);
  console.log(`[anilist-offline-db] ready at ${DEFAULT_PATH}`);
}

runInstall().catch((e) => { console.error(`[anilist-offline-db] ${e?.message || e}`); process.exit(1); });