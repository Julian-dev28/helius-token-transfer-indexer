// A real in-process Postgres (pglite) with sql/schema.sql applied, shaped as
// the DbPool the workers take. Lets the live smoke runs exercise the real
// write path without needing a Postgres server.
import { readFileSync } from 'node:fs';
import { PGlite } from '@electric-sql/pglite';

export async function createPglitePool() {
  const raw = new PGlite();
  await raw.exec(readFileSync(new URL('../../sql/schema.sql', import.meta.url), 'utf8'));
  return {
    raw,
    pool: {
      query: async (sql, params) => {
        const r = await raw.query(sql, params ?? []);
        return { rows: r.rows, rowCount: r.rowCount ?? r.affectedRows ?? null };
      },
      end: async () => {},
    },
  };
}
