// Real-Postgres-semantics DB test harness, backed by @electric-sql/pglite
// (in-process WASM Postgres, no server, no network). The adapter is thin
// because PGlite's query() result shape (`{ rows, rowCount, ... }`) already
// matches what db.ts needs through the DbPool interface -- see db.ts's own
// comment on why that interface exists.
import { PGlite } from '@electric-sql/pglite';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import type { DbPool, DbQueryResult } from '../../src/db.js';

const __dirname = dirname(fileURLToPath(import.meta.url));
const SCHEMA_SQL = readFileSync(join(__dirname, '../../sql/schema.sql'), 'utf8');

export interface TestDb {
  pool: DbPool;
  raw: PGlite;
  close(): Promise<void>;
}

/** Spins up a fresh in-memory Postgres instance with schema.sql applied, wrapped as a DbPool. One instance per test (or per test file) keeps tests isolated from each other. */
export async function createTestDb(): Promise<TestDb> {
  const raw = new PGlite();
  await raw.exec(SCHEMA_SQL);
  const pool = pgliteToPool(raw);
  return {
    pool,
    raw,
    close: () => raw.close(),
  };
}

/** Wraps a PGlite instance as a DbPool. `end()` is a no-op, not `close()`: reused across a "restart" within one test (same underlying DB, a fresh consumer session), the real shutdown happens once via TestDb.close(). */
export function pgliteToPool(raw: PGlite): DbPool {
  return {
    async query<T extends Record<string, unknown> = Record<string, unknown>>(
      sql: string,
      params?: unknown[],
    ): Promise<DbQueryResult<T>> {
      const result = await raw.query<T>(sql, params ?? []);
      return { rows: result.rows, rowCount: result.rowCount ?? result.affectedRows ?? null };
    },
    async end(): Promise<void> {
      // Real pg.Pool.end() closes the pool; closing the underlying PGlite
      // instance here would break any other DbPool still wrapping the same
      // `raw` (e.g. a second "consumer session" in a crash/restart test).
      // Tests close `raw` explicitly via TestDb.close() instead.
    },
  };
}

export interface QueryCall {
  sql: string;
  params: unknown[] | undefined;
}

/**
 * Wraps a DbPool so a chosen call fails instead of reaching the DB --
 * used to simulate "the process crashed after the upsert committed but
 * before the checkpoint write landed" without needing a real crash.
 */
export function withQueryFailure(
  pool: DbPool,
  shouldFail: (call: QueryCall, callIndex: number) => boolean,
  makeError: () => Error = () => new Error('injected query failure'),
): DbPool {
  let callIndex = 0;
  return {
    async query<T extends Record<string, unknown> = Record<string, unknown>>(
      sql: string,
      params?: unknown[],
    ): Promise<DbQueryResult<T>> {
      const index = callIndex++;
      if (shouldFail({ sql, params }, index)) {
        throw makeError();
      }
      return pool.query<T>(sql, params);
    },
    end: () => pool.end(),
  };
}

/** Records every query() call made through this pool, for assertions like "checkpoint write was never attempted." */
export function recordingPool(pool: DbPool): { pool: DbPool; calls: QueryCall[] } {
  const calls: QueryCall[] = [];
  return {
    calls,
    pool: {
      async query<T extends Record<string, unknown> = Record<string, unknown>>(
        sql: string,
        params?: unknown[],
      ): Promise<DbQueryResult<T>> {
        calls.push({ sql, params });
        return pool.query<T>(sql, params);
      },
      end: () => pool.end(),
    },
  };
}
