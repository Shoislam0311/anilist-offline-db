// Lightweight AniList Offline DB client.
// The 1.7 GB SQLite file is downloaded by the postinstall (npm packages
// cannot ship it); point ANILIST_DB_PATH at an existing file to skip that.
import { createClient } from '@libsql/client';
import { existsSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

export const DB_PATH = process.env.ANILIST_DB_PATH
  || join(homedir(), '.cache', 'anilist-offline-db', 'anilist.db');

let _default = null;

export function openDb(path = DB_PATH) {
  if (path === DB_PATH && _default) return _default;
  const db = createClient({ url: `file:${path}` });
  if (path === DB_PATH) _default = db;
  return db;
}

export async function getMedia(id, db = openDb()) {
  const r = await db.execute({ sql: 'SELECT * FROM anime WHERE id = ?', args: [Number(id)] });
  return r.rows[0] || null;
}

export async function search(q, limit = 20, db = openDb()) {
  const r = await db.execute({
    sql: `SELECT a.id, a.title_romaji, a.title_english, a.average_score, a.popularity, a.episodes, a.status
          FROM anime_fts f JOIN anime a ON a.id = f.id
          WHERE f.anime_fts MATCH ? LIMIT ?`,
    args: [String(q), Number(limit)],
  });
  return r.rows;
}

export async function getRelations(id, db = openDb()) {
  const r = await db.execute({
    sql: `SELECT r.relation_type, r.related_title, r.related_type AS related_node_type,
                 COALESCE(a.title_romaji, r.related_title) AS title
          FROM relations r
          LEFT JOIN anime a ON a.id = r.related_anime_id
          WHERE r.anime_id = ? ORDER BY r.rowid`,
    args: [Number(id)],
  });
  return r.rows;
}

export async function getRecommendations(id, db = openDb()) {
  const r = await db.execute({
    sql: `SELECT rec.rating, a.id, a.title_romaji, a.average_score
          FROM recommendations rec
          JOIN anime a ON a.id = rec.recommended_anime_id
          WHERE rec.anime_id = ? ORDER BY rec.rating DESC`,
    args: [Number(id)],
  });
  return r.rows;
}

export function dbExists(path = DB_PATH) {
  try { return existsSync(path) && statSync(path).size > 1_000_000_000; } catch { return false; }
}