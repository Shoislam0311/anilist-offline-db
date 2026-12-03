#!/usr/bin/env node
import { openDb, getMedia, search, getRelations, getRecommendations, DB_PATH, dbExists } from '../index.js';

const [cmd, ...rest] = process.argv.slice(2);
const db = openDb();

async function main() {
  if (!dbExists()) {
    console.error(`AniList DB not found at ${DB_PATH}. Run: npx anilist-offline-db install`);
    process.exit(1);
  }
  switch (cmd) {
    case 'get': {
      const row = await getMedia(rest[0], db);
      console.log(JSON.stringify(row, null, 2));
      break;
    }
    case 'search': {
      const rows = await search(rest.join(' '), Number(rest[1]) || 20, db);
      console.log(JSON.stringify(rows, null, 2));
      break;
    }
    case 'relations': {
      const rows = await getRelations(rest[0], db);
      console.log(JSON.stringify(rows, null, 2));
      break;
    }
    case 'recommendations': {
      const rows = await getRecommendations(rest[0], db);
      console.log(JSON.stringify(rows, null, 2));
      break;
    }
    case 'install': {
      const { runInstall } = await import('../scripts/install-db.js');
      await runInstall();
      break;
    }
    default:
      console.log('usage: anilist-offline-db <get|search|relations|recommendations|install> [args]');
  }
}

main().catch((e) => { console.error(e?.message || e); process.exit(1); });