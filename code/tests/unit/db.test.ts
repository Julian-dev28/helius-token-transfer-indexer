import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import {
  createPool,
  getBackfillProgress,
  fillBlockTime,
  getStreamCheckpoint,
  setStreamCheckpoint,
  upsertBackfillProgress,
  upsertTransferEvents,
  type DbPool,
} from '../../src/db.js';
import type { TokenTransferEvent } from '../../src/types.js';
import { createTestDb, type TestDb } from '../helpers/pglite-pool.js';
import { keyFromSeed, signatureStringFromSeed } from '../helpers/keys.js';

const MINT = keyFromSeed(1);
const SOURCE = keyFromSeed(2);
const DEST = keyFromSeed(3);
const AUTH = keyFromSeed(4);
const TOKEN_PROGRAM = keyFromSeed(5);

function makeEvent(overrides: Partial<TokenTransferEvent> = {}): TokenTransferEvent {
  return {
    signature: signatureStringFromSeed(1),
    instructionPath: '0',
    slot: 100n,
    blockTime: null,
    mint: MINT,
    sourceTokenAccount: SOURCE,
    destinationTokenAccount: DEST,
    authority: AUTH,
    amountRaw: 1_000n,
    decimals: 6,
    tokenProgram: TOKEN_PROGRAM,
    isTransferChecked: true,
    source: 'stream',
    ...overrides,
  };
}

describe('db.ts against real Postgres semantics (PGlite)', () => {
  let db: TestDb;
  let pool: DbPool;

  beforeEach(async () => {
    db = await createTestDb();
    pool = db.pool;
  });

  afterEach(async () => {
    await db.close();
  });

  describe('upsertTransferEvents', () => {
    it('inserts a new row and reports rowCount 1', async () => {
      const written = await upsertTransferEvents(pool, [makeEvent()]);
      expect(written).toBe(1);
      const rows = await pool.query('SELECT * FROM token_transfers');
      expect(rows.rows).toHaveLength(1);
    });

    it('returns 0 and writes nothing for an empty events array', async () => {
      const written = await upsertTransferEvents(pool, []);
      expect(written).toBe(0);
      const rows = await pool.query('SELECT * FROM token_transfers');
      expect(rows.rows).toHaveLength(0);
    });

    it('is idempotent: inserting the exact same event twice yields one row, second write a no-op', async () => {
      const event = makeEvent();
      const first = await upsertTransferEvents(pool, [event]);
      const second = await upsertTransferEvents(pool, [event]);
      expect(first).toBe(1);
      expect(second).toBe(0);
      const rows = await pool.query('SELECT * FROM token_transfers');
      expect(rows.rows).toHaveLength(1);
    });

    it('replaying the same whole batch twice leaves the row count unchanged (backfill/stream overlap)', async () => {
      const batch = [
        makeEvent({ instructionPath: '0' }),
        makeEvent({ instructionPath: '1', signature: signatureStringFromSeed(2) }),
        makeEvent({ instructionPath: '0.0', signature: signatureStringFromSeed(2) }),
      ];
      const firstWritten = await upsertTransferEvents(pool, batch);
      const countAfterFirst = (await pool.query('SELECT count(*)::int AS n FROM token_transfers')).rows[0] as unknown as { n: number };
      const secondWritten = await upsertTransferEvents(pool, batch);
      const countAfterSecond = (await pool.query('SELECT count(*)::int AS n FROM token_transfers')).rows[0] as unknown as { n: number };

      expect(firstWritten).toBe(3);
      expect(secondWritten).toBe(0);
      expect(countAfterFirst.n).toBe(3);
      expect(countAfterSecond.n).toBe(3);
    });

    it('the same signature with two different instruction_paths are two distinct rows (unique key is the pair, not the signature alone)', async () => {
      const sig = signatureStringFromSeed(7);
      await upsertTransferEvents(pool, [
        makeEvent({ signature: sig, instructionPath: '0' }),
        makeEvent({ signature: sig, instructionPath: '1' }),
      ]);
      const rows = await pool.query('SELECT instruction_path FROM token_transfers WHERE signature = $1 ORDER BY instruction_path', [sig]);
      expect(rows.rows.map((r: any) => r.instruction_path)).toEqual(['0', '1']);
    });

    it('a duplicate (signature, instruction_path) pair within ONE batch call is still only written once (ON CONFLICT applies within a single multi-row INSERT too)', async () => {
      const event = makeEvent();
      const written = await upsertTransferEvents(pool, [event, { ...event }]);
      expect(written).toBe(1);
      const rows = await pool.query('SELECT * FROM token_transfers');
      expect(rows.rows).toHaveLength(1);
    });

    it('preserves full u64 precision for amount_raw through NUMERIC(20,0), no float rounding', async () => {
      const bigAmount = 2n ** 64n - 1n; // max u64
      await upsertTransferEvents(pool, [makeEvent({ amountRaw: bigAmount })]);
      const rows = await pool.query<{ amount_raw: string }>('SELECT amount_raw FROM token_transfers');
      expect(rows.rows[0]!.amount_raw).toBe(bigAmount.toString());
    });

    it('a NULL mint (unresolvable legacy Transfer) is stored and read back as null, not a string "null"', async () => {
      await upsertTransferEvents(pool, [makeEvent({ mint: null, decimals: null })]);
      const rows = await pool.query<{ mint: string | null; decimals: number | null }>('SELECT mint, decimals FROM token_transfers');
      expect(rows.rows[0]!.mint).toBeNull();
      expect(rows.rows[0]!.decimals).toBeNull();
    });

    it('rejects an out-of-domain `source` value via the CHECK constraint', async () => {
      await expect(upsertTransferEvents(pool, [makeEvent({ source: 'bogus' as TokenTransferEvent['source'] })])).rejects.toThrow();
    });

    it('stores and returns a real blockTime as a Date', async () => {
      const when = new Date('2026-06-15T12:00:00.000Z');
      await upsertTransferEvents(pool, [makeEvent({ blockTime: when })]);
      const rows = await pool.query<{ block_time: Date }>('SELECT block_time FROM token_transfers');
      expect(new Date(rows.rows[0]!.block_time).toISOString()).toBe(when.toISOString());
    });
  });

  describe('stream checkpoints', () => {
    it('getStreamCheckpoint returns null when no checkpoint has been written yet', async () => {
      expect(await getStreamCheckpoint(pool, 'consumer-a')).toBeNull();
    });

    it('setStreamCheckpoint then getStreamCheckpoint round-trips the slot as a bigint', async () => {
      await setStreamCheckpoint(pool, 'consumer-a', 12345n);
      expect(await getStreamCheckpoint(pool, 'consumer-a')).toBe(12345n);
    });

    it('checkpoint is monotonic: a lower slot never overwrites a higher one already stored', async () => {
      await setStreamCheckpoint(pool, 'consumer-a', 500n);
      await setStreamCheckpoint(pool, 'consumer-a', 100n); // attempted regression
      expect(await getStreamCheckpoint(pool, 'consumer-a')).toBe(500n);
    });

    it('checkpoint still advances forward normally', async () => {
      await setStreamCheckpoint(pool, 'consumer-a', 100n);
      await setStreamCheckpoint(pool, 'consumer-a', 200n);
      expect(await getStreamCheckpoint(pool, 'consumer-a')).toBe(200n);
    });

    it('setting the exact same slot again is a safe no-op (not a regression, not an error)', async () => {
      await setStreamCheckpoint(pool, 'consumer-a', 100n);
      await setStreamCheckpoint(pool, 'consumer-a', 100n);
      expect(await getStreamCheckpoint(pool, 'consumer-a')).toBe(100n);
    });

    it('checkpoints for different consumer names are independent', async () => {
      await setStreamCheckpoint(pool, 'consumer-a', 100n);
      await setStreamCheckpoint(pool, 'consumer-b', 999n);
      expect(await getStreamCheckpoint(pool, 'consumer-a')).toBe(100n);
      expect(await getStreamCheckpoint(pool, 'consumer-b')).toBe(999n);
    });

    it('a very large slot (beyond 2^53) round-trips exactly as a bigint', async () => {
      const bigSlot = 2n ** 55n + 7n;
      await setStreamCheckpoint(pool, 'consumer-a', bigSlot);
      expect(await getStreamCheckpoint(pool, 'consumer-a')).toBe(bigSlot);
    });
  });

  describe('backfill progress', () => {
    it('getBackfillProgress returns null when no row exists', async () => {
      expect(await getBackfillProgress(pool, MINT)).toBeNull();
    });

    it('upsertBackfillProgress then getBackfillProgress round-trips every field', async () => {
      await upsertBackfillProgress(pool, MINT, 'cursor-1', 1_700_000_000n, 'running');
      const progress = await getBackfillProgress(pool, MINT);
      expect(progress).toEqual({
        mint: MINT,
        cursorToken: 'cursor-1',
        cutoffUnixTime: 1_700_000_000n,
        status: 'running',
      });
    });

    it('a second upsert for the same mint overwrites cursor/status (ON CONFLICT DO UPDATE)', async () => {
      await upsertBackfillProgress(pool, MINT, 'cursor-1', 1_700_000_000n, 'running');
      await upsertBackfillProgress(pool, MINT, 'cursor-2', 1_700_000_000n, 'done');
      const progress = await getBackfillProgress(pool, MINT);
      expect(progress?.cursorToken).toBe('cursor-2');
      expect(progress?.status).toBe('done');
    });

    it('cursorToken can go back to null (final page reached, paginationToken null)', async () => {
      await upsertBackfillProgress(pool, MINT, 'cursor-1', 1_700_000_000n, 'running');
      await upsertBackfillProgress(pool, MINT, null, 1_700_000_000n, 'done');
      const progress = await getBackfillProgress(pool, MINT);
      expect(progress?.cursorToken).toBeNull();
      expect(progress?.status).toBe('done');
    });

    it('rejects an out-of-domain status via the CHECK constraint', async () => {
      await expect(
        upsertBackfillProgress(pool, MINT, null, 1n, 'bogus' as any),
      ).rejects.toThrow();
    });

    it('progress for different mints is independent', async () => {
      const otherMint = keyFromSeed(99);
      await upsertBackfillProgress(pool, MINT, 'a', 1n, 'running');
      await upsertBackfillProgress(pool, otherMint, 'b', 2n, 'done');
      expect((await getBackfillProgress(pool, MINT))?.cursorToken).toBe('a');
      expect((await getBackfillProgress(pool, otherMint))?.cursorToken).toBe('b');
    });
  });

  describe('backfill + stream overlap produces no duplicates', () => {
    it('the same transaction ingested once via backfill and once via stream collapses to one row', async () => {
      const sig = signatureStringFromSeed(55);
      const backfillEvent = makeEvent({ signature: sig, instructionPath: '0', source: 'backfill' });
      const streamEvent = makeEvent({ signature: sig, instructionPath: '0', source: 'stream' });

      await upsertTransferEvents(pool, [backfillEvent]);
      const secondWrite = await upsertTransferEvents(pool, [streamEvent]);

      expect(secondWrite).toBe(0); // the second writer's row is a no-op
      const rows = await pool.query('SELECT source FROM token_transfers WHERE signature = $1', [sig]);
      expect(rows.rows).toHaveLength(1);
      // DO NOTHING means the first writer's row (and its `source`) wins.
      expect((rows.rows[0] as any).source).toBe('backfill');
    });
  });

  describe('createPool', () => {
    it('constructs a Pool without connecting (safe to call and end without a live DATABASE_URL)', async () => {
      const liveStylePool = createPool();
      expect(typeof liveStylePool.query).toBe('function');
      expect(typeof liveStylePool.end).toBe('function');
      await liveStylePool.end(); // pg.Pool.end() on a pool with 0 connected clients resolves immediately
    });
  });

  describe('upsertTransferEvents rowCount fallback', () => {
    it('falls back to 0 when the underlying query reports a null rowCount', async () => {
      const nullRowCountPool: DbPool = {
        query: async () => ({ rows: [], rowCount: null }),
        end: async () => {},
      };
      const written = await upsertTransferEvents(nullRowCountPool, [makeEvent()]);
      expect(written).toBe(0);
    });

    it('fillBlockTime also falls back to 0 on a null rowCount', async () => {
      const nullRowCountPool: DbPool = {
        query: async () => ({ rows: [], rowCount: null }),
        end: async () => {},
      };
      expect(await fillBlockTime(nullRowCountPool, 1n, new Date(0))).toBe(0);
    });
  });
});

describe('block_time back-fill (stream rows are written before their block meta arrives)', () => {
  let db: TestDb;
  beforeEach(async () => {
    db = await createTestDb();
  });
  afterEach(async () => {
    await db.close();
  });
  const T = new Date('2026-12-20T00:00:00Z');
  const T2 = new Date('2026-12-21T00:00:00Z');
  const rowsOf = async () =>
    (await db.pool.query<{ instruction_path: string; block_time: Date | null; source: string; amount_raw: string }>(
      'SELECT instruction_path, block_time, source, amount_raw FROM token_transfers ORDER BY instruction_path',
    )).rows;

  it('fillBlockTime fills null rows for that slot only, and reports how many', async () => {
    await upsertTransferEvents(db.pool, [makeEvent({ instructionPath: '0' }), makeEvent({ instructionPath: '1' }), makeEvent({ instructionPath: '2', slot: 101n })]);
    expect(await fillBlockTime(db.pool, 100n, T)).toBe(2);
    expect((await rowsOf()).map((r) => r.block_time)).toEqual([T, T, null]);
  });

  it('fillBlockTime never overwrites a known block time', async () => {
    await upsertTransferEvents(db.pool, [makeEvent({ blockTime: T })]);
    expect(await fillBlockTime(db.pool, 100n, T2)).toBe(0);
    expect((await rowsOf())[0]!.block_time).toEqual(T);
  });

  it('a conflicting write that knows the block time fills a null one, and changes nothing else', async () => {
    await upsertTransferEvents(db.pool, [makeEvent({ source: 'stream', blockTime: null })]);
    const written = await upsertTransferEvents(db.pool, [makeEvent({ source: 'backfill', blockTime: T, amountRaw: 999n })]);
    expect(written).toBe(1);
    const [row] = await rowsOf();
    expect(row).toMatchObject({ block_time: T, source: 'stream', amount_raw: '1000' }); // only block_time changed
  });

  it('a conflicting write never overwrites a known block time, and counts as 0 written', async () => {
    await upsertTransferEvents(db.pool, [makeEvent({ blockTime: T })]);
    expect(await upsertTransferEvents(db.pool, [makeEvent({ blockTime: T2 })])).toBe(0);
    expect((await rowsOf())[0]!.block_time).toEqual(T);
  });

  it('within one batch, a later duplicate supplies the block time an earlier copy lacked', async () => {
    const written = await upsertTransferEvents(db.pool, [makeEvent({ blockTime: null }), makeEvent({ blockTime: T })]);
    expect(written).toBe(1);
    expect((await rowsOf())[0]!.block_time).toEqual(T);
  });

  it('within one batch, a later duplicate never replaces a block time the first copy already had', async () => {
    await upsertTransferEvents(db.pool, [makeEvent({ blockTime: T }), makeEvent({ blockTime: T2 })]);
    expect((await rowsOf())[0]!.block_time).toEqual(T);
  });
});

describe('upsertTransferEvents splits large batches', () => {
  let db: TestDb;
  beforeEach(async () => {
    db = await createTestDb();
  });
  afterEach(async () => {
    await db.close();
  });

  it('writes every row when the batch is larger than one statement, and stays idempotent', async () => {
    const events = Array.from({ length: 7 }, (_, i) => makeEvent({ instructionPath: String(i) }));
    expect(await upsertTransferEvents(db.pool, events, 3)).toBe(7); // 3 statements: 3 + 3 + 1 rows
    expect(await upsertTransferEvents(db.pool, events, 3)).toBe(0);
    const n = (await db.pool.query<{ n: string }>('SELECT count(*) AS n FROM token_transfers')).rows[0]!.n;
    expect(Number(n)).toBe(7);
  });

  it('a batch past the single-statement parameter limit (65,535) is written in full with the default split', async () => {
    const events = Array.from({ length: 5_100 }, (_, i) => makeEvent({ instructionPath: String(i) })); // 66,300 parameters
    expect(await upsertTransferEvents(db.pool, events)).toBe(5_100);
  });
});
