import { Pool } from 'pg';
import type { TokenTransferEvent } from './types.js';

/**
 * The slice of `pg.Pool` every function below actually needs. Declaring it
 * structurally (instead of importing `Pool` as the parameter type everywhere)
 * means a test adapter -- e.g. one backed by @electric-sql/pglite's in-process
 * Postgres -- can stand in for a real Pool without an `as unknown as Pool`
 * cast, as long as it shapes its `query()` result the same way. `pg.Pool`
 * satisfies this interface as-is.
 */
export interface DbQueryResult<T> {
  rows: T[];
  rowCount: number | null;
}

export interface DbPool {
  query<T extends Record<string, unknown> = Record<string, unknown>>(
    sql: string,
    params?: unknown[],
  ): Promise<DbQueryResult<T>>;
  end(): Promise<void>;
}

export function createPool(): DbPool {
  return new Pool({
    connectionString: process.env.DATABASE_URL,
    max: 10,
  });
}

/**
 * Idempotent bulk upsert on the (signature, instruction_path) primary key.
 * Replaying the same slot range (after a crash, or because backfill and the
 * live stream both saw the same recent transaction) never creates a
 * duplicate row and never errors.
 *
 * The transfer columns are never updated on conflict: they come from the
 * immutable, signed transaction, so a conflicting row is always the same
 * transfer arriving twice. The one exception is `block_time`. On the live
 * stream it is usually still unknown at write time, because LaserStream
 * delivers a slot's block meta *after* its transactions (observed on every
 * slot in a 2026-12-20 devnet capture; see tests/fixtures/live/). So a
 * conflicting write that knows the block time fills in a null one, and
 * nothing else changes. The returned count includes those fills.
 */
/**
 * Rows per INSERT statement. Postgres allows at most 65,535 bind parameters
 * per statement and each row uses 13, so one statement tops out near 5,000
 * rows. A chunk of busy blocks can exceed that, so larger batches are split.
 * The statements are not one transaction: that is safe here because every
 * row is idempotent and progress is only recorded after the whole batch.
 */
export const MAX_ROWS_PER_INSERT = 1_000;

export async function upsertTransferEvents(
  pool: DbPool,
  events: TokenTransferEvent[],
  maxRowsPerInsert: number = MAX_ROWS_PER_INSERT,
): Promise<number> {
  if (events.length === 0) return 0;

  // Postgres rejects an ON CONFLICT DO UPDATE that touches the same row twice
  // in one statement, so collapse same-key events within this batch first:
  // keep the first, taking a block time from a later copy if the first has none.
  const byKey = new Map<string, TokenTransferEvent>();
  for (const e of events) {
    const key = `${e.signature}\u0000${e.instructionPath}`;
    const seen = byKey.get(key);
    if (!seen) byKey.set(key, e);
    else if (seen.blockTime === null && e.blockTime !== null) byKey.set(key, { ...seen, blockTime: e.blockTime });
  }
  const unique = [...byKey.values()];

  const columns = [
    'signature', 'instruction_path', 'slot', 'block_time', 'mint',
    'source_token_account', 'destination_token_account', 'authority',
    'amount_raw', 'decimals', 'token_program', 'is_transfer_checked', 'source',
  ];

  let written = 0;
  for (let offset = 0; offset < unique.length; offset += maxRowsPerInsert) {
    written += await insertTransferRows(pool, columns, unique.slice(offset, offset + maxRowsPerInsert));
  }
  return written;
}

async function insertTransferRows(pool: DbPool, columns: string[], rows: TokenTransferEvent[]): Promise<number> {
  const values: unknown[] = [];
  const rowPlaceholders: string[] = [];
  rows.forEach((e, i) => {
    const base = i * columns.length;
    rowPlaceholders.push(`(${columns.map((_, j) => `$${base + j + 1}`).join(', ')})`);
    values.push(
      e.signature,
      e.instructionPath,
      e.slot.toString(),
      e.blockTime,
      e.mint,
      e.sourceTokenAccount,
      e.destinationTokenAccount,
      e.authority,
      e.amountRaw.toString(),
      e.decimals,
      e.tokenProgram,
      e.isTransferChecked,
      e.source,
    );
  });

  const sql = `
    INSERT INTO token_transfers (${columns.join(', ')})
    VALUES ${rowPlaceholders.join(', ')}
    ON CONFLICT (signature, instruction_path) DO UPDATE
      SET block_time = EXCLUDED.block_time
      WHERE token_transfers.block_time IS NULL AND EXCLUDED.block_time IS NOT NULL
  `;

  const result = await pool.query(sql, values);
  return result.rowCount ?? 0;
}

/**
 * Fills in `block_time` for rows from `slot` that were written before the
 * slot's block meta arrived. Never overwrites a known block time. Returns the
 * number of rows filled.
 */
export async function fillBlockTime(pool: DbPool, slot: bigint, blockTime: Date): Promise<number> {
  const result = await pool.query(
    'UPDATE token_transfers SET block_time = $2 WHERE slot = $1 AND block_time IS NULL',
    [slot.toString(), blockTime],
  );
  return result.rowCount ?? 0;
}

export async function getStreamCheckpoint(pool: DbPool, consumerName: string): Promise<bigint | null> {
  const result = await pool.query<{ last_slot: string }>(
    'SELECT last_slot FROM stream_checkpoints WHERE consumer_name = $1',
    [consumerName],
  );
  const row = result.rows[0];
  return row ? BigInt(row.last_slot) : null;
}

export async function setStreamCheckpoint(pool: DbPool, consumerName: string, slot: bigint): Promise<void> {
  await pool.query(
    `INSERT INTO stream_checkpoints (consumer_name, last_slot, updated_at)
     VALUES ($1, $2, now())
     ON CONFLICT (consumer_name)
     DO UPDATE SET last_slot = EXCLUDED.last_slot, updated_at = now()
     WHERE stream_checkpoints.last_slot < EXCLUDED.last_slot`,
    [consumerName, slot.toString()],
  );
}

export interface BackfillProgress {
  mint: string;
  cursorToken: string | null;
  cutoffUnixTime: bigint;
  status: 'running' | 'done' | 'failed';
}

export async function getBackfillProgress(pool: DbPool, mint: string): Promise<BackfillProgress | null> {
  const result = await pool.query<{ mint: string; cursor_token: string | null; cutoff_unix_time: string; status: string }>(
    'SELECT mint, cursor_token, cutoff_unix_time, status FROM backfill_progress WHERE mint = $1',
    [mint],
  );
  const row = result.rows[0];
  if (!row) return null;
  return {
    mint: row.mint,
    cursorToken: row.cursor_token,
    cutoffUnixTime: BigInt(row.cutoff_unix_time),
    status: row.status as BackfillProgress['status'],
  };
}

export async function upsertBackfillProgress(
  pool: DbPool,
  mint: string,
  cursorToken: string | null,
  cutoffUnixTime: bigint,
  status: BackfillProgress['status'],
): Promise<void> {
  await pool.query(
    `INSERT INTO backfill_progress (mint, cursor_token, cutoff_unix_time, status, updated_at)
     VALUES ($1, $2, $3, $4, now())
     ON CONFLICT (mint)
     DO UPDATE SET cursor_token = EXCLUDED.cursor_token, cutoff_unix_time = EXCLUDED.cutoff_unix_time,
                   status = EXCLUDED.status, updated_at = now()`,
    [mint, cursorToken, cutoffUnixTime.toString(), status],
  );
}

export interface BlockScanProgress {
  rangeStart: number;
  rangeEnd: number;
  nextSlot: number;
  cutoffUnixTime: number;
  status: 'running' | 'done';
}

export async function getBlockScanProgress(pool: DbPool, rangeStart: number, rangeEnd: number): Promise<BlockScanProgress | null> {
  const result = await pool.query<{ next_slot: string; cutoff_unix_time: string; status: string }>(
    'SELECT next_slot, cutoff_unix_time, status FROM block_scan_progress WHERE range_start = $1 AND range_end = $2',
    [rangeStart, rangeEnd],
  );
  const row = result.rows[0];
  if (!row) return null;
  return {
    rangeStart,
    rangeEnd,
    nextSlot: Number(row.next_slot),
    cutoffUnixTime: Number(row.cutoff_unix_time),
    status: row.status as BlockScanProgress['status'],
  };
}

/** Ranges a previous run started and did not finish, oldest first. */
export async function listUnfinishedBlockScanRanges(pool: DbPool): Promise<Array<[number, number]>> {
  const result = await pool.query<{ range_start: string; range_end: string }>(
    "SELECT range_start, range_end FROM block_scan_progress WHERE status = 'running' ORDER BY range_start",
  );
  return result.rows.map((r) => [Number(r.range_start), Number(r.range_end)]);
}

export async function upsertBlockScanProgress(pool: DbPool, progress: BlockScanProgress): Promise<void> {
  await pool.query(
    `INSERT INTO block_scan_progress (range_start, range_end, next_slot, cutoff_unix_time, status, updated_at)
     VALUES ($1, $2, $3, $4, $5, now())
     ON CONFLICT (range_start, range_end)
     DO UPDATE SET next_slot = EXCLUDED.next_slot, cutoff_unix_time = EXCLUDED.cutoff_unix_time,
                   status = EXCLUDED.status, updated_at = now()`,
    [progress.rangeStart, progress.rangeEnd, progress.nextSlot, progress.cutoffUnixTime, progress.status],
  );
}
