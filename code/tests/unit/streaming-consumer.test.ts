import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { CommitmentLevel, type LaserstreamConfig } from 'helius-laserstream';
import {
  buildSubscribeRequest,
  CONSUMER_NAME,
  MAX_BLOCK_TIME_CACHE,
  onBlockMeta,
  requireEnv,
  startStreamingConsumer,
} from '../../src/streaming-consumer.js';
import { setStreamCheckpoint, upsertTransferEvents, type DbPool } from '../../src/db.js';
import { TOKEN_PROGRAM_ID, TRACKED_MINTS } from '../../src/constants.js';
import { createTestDb, pgliteToPool, withQueryFailure, type TestDb } from '../helpers/pglite-pool.js';
import { FakeLaserStream } from '../helpers/fake-subscribe.js';
import { makeBlockMetaUpdate, makeBlockMetaUpdateWithoutTimestamp, makeStreamTransactionUpdate } from '../helpers/laserstream-fixtures.js';
import { keyFromSeed, signatureFromSeed } from '../helpers/keys.js';
import { encodeTransferCheckedData } from '../helpers/spl-ix.js';
import { deferred, isPending } from '../helpers/deferred.js';

const FAKE_CONFIG: LaserstreamConfig = { apiKey: 'test', endpoint: 'test://fake', replay: true, maxReconnectAttempts: 10 };
const MINT_A = Object.values(TRACKED_MINTS)[0]!;
const SOURCE = keyFromSeed(10);
const DEST = keyFromSeed(11);
const AUTH = keyFromSeed(12);

function txUpdate(slot: bigint, seed: number, mint: string = MINT_A) {
  return makeStreamTransactionUpdate({
    slot,
    signature: signatureFromSeed(seed),
    accountKeys: [TOKEN_PROGRAM_ID, SOURCE, mint, DEST, AUTH],
    instructions: [{ programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(1n, 6) }],
    // A real transaction carries token-balance snapshots for the accounts it
    // touches; mintsTouched()'s defensive matchMints check reads those, not
    // the instruction bytes, so a realistic fixture needs them too.
    preTokenBalances: [
      { accountIndex: 1, mint, decimals: 6 },
      { accountIndex: 3, mint, decimals: 6 },
    ],
  });
}

describe('buildSubscribeRequest', () => {
  it('includes every tracked mint in accountInclude with matchMints true', () => {
    const req = buildSubscribeRequest(TRACKED_MINTS, null);
    expect(req.transactions!['major-token-transfers']!.accountInclude).toEqual(Object.values(TRACKED_MINTS));
    expect(req.transactions!['major-token-transfers']!.matchMints).toBe(true);
    expect(req.transactions!['major-token-transfers']!.failed).toBe(false);
    expect(req.transactions!['major-token-transfers']!.vote).toBe(false);
  });

  it('reads at FINALIZED commitment', () => {
    const req = buildSubscribeRequest(TRACKED_MINTS, null);
    expect(req.commitment).toBe(CommitmentLevel.FINALIZED);
  });

  it('fromSlot is undefined when there is no checkpoint', () => {
    const req = buildSubscribeRequest(TRACKED_MINTS, null);
    expect(req.fromSlot).toBeUndefined();
  });

  it('fromSlot resumes from the checkpoint slot itself (not +1): the design relies on the idempotent upsert to make redelivery of that slot safe', () => {
    const req = buildSubscribeRequest(TRACKED_MINTS, 12345n);
    expect(req.fromSlot).toBe(12345);
  });

  it('subscribes to a blocksMeta filter for block-time resolution', () => {
    const req = buildSubscribeRequest(TRACKED_MINTS, null);
    expect(req.blocksMeta).toEqual({ all: {} });
  });
});

describe('onBlockMeta', () => {
  it('records blockTime for a slot', () => {
    const cache = new Map<string, Date>();
    onBlockMeta(makeBlockMetaUpdate(100n, 1_700_000_000), cache);
    expect(cache.get('100')).toEqual(new Date(1_700_000_000 * 1000));
  });

  it('no-ops when blockMeta is absent', () => {
    const cache = new Map<string, Date>();
    onBlockMeta({} as any, cache);
    expect(cache.size).toBe(0);
  });

  it('no-ops when the timestamp is missing', () => {
    const cache = new Map<string, Date>();
    onBlockMeta(makeBlockMetaUpdateWithoutTimestamp(100n), cache);
    expect(cache.size).toBe(0);
  });

  it('evicts the oldest entry once the cache exceeds maxCacheSize', () => {
    const cache = new Map<string, Date>();
    onBlockMeta(makeBlockMetaUpdate(1n, 1), cache, 2);
    onBlockMeta(makeBlockMetaUpdate(2n, 2), cache, 2);
    onBlockMeta(makeBlockMetaUpdate(3n, 3), cache, 2);
    expect(cache.has('1')).toBe(false); // oldest evicted
    expect(cache.has('2')).toBe(true);
    expect(cache.has('3')).toBe(true);
    expect(cache.size).toBe(2);
  });

  it('defaults to MAX_BLOCK_TIME_CACHE when no explicit size is given', () => {
    expect(MAX_BLOCK_TIME_CACHE).toBeGreaterThan(0);
    const cache = new Map<string, Date>();
    onBlockMeta(makeBlockMetaUpdate(1n, 1), cache);
    expect(cache.size).toBe(1);
  });
});

describe('requireEnv', () => {
  it('returns the value when set', () => {
    process.env.__TEST_REQUIRE_ENV__ = 'value';
    expect(requireEnv('__TEST_REQUIRE_ENV__')).toBe('value');
    delete process.env.__TEST_REQUIRE_ENV__;
  });

  it('throws when unset', () => {
    expect(() => requireEnv('__TEST_REQUIRE_ENV_MISSING__')).toThrow();
  });
});

describe('startStreamingConsumer', () => {
  let db: TestDb;

  beforeEach(async () => {
    db = await createTestDb();
  });

  afterEach(async () => {
    await db.close();
  });

  it('resumes from the stored checkpoint slot', async () => {
    await setStreamCheckpoint(db.pool, CONSUMER_NAME, 777n);
    const fake = new FakeLaserStream();
    const exit = vi.fn();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit });
    expect(fake.capturedRequest!.fromSlot).toBe(777);
  });

  it('fromSlot is undefined on a first run with no checkpoint', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });
    expect(fake.capturedRequest!.fromSlot).toBeUndefined();
  });

  it('a decoded transfer is upserted and the checkpoint advances to that slot', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

    await fake.emit(txUpdate(500n, 1));

    const rows = await db.pool.query('SELECT * FROM token_transfers');
    expect(rows.rows).toHaveLength(1);
    const checkpoint = await db.pool.query<{ last_slot: string }>(
      "SELECT last_slot FROM stream_checkpoints WHERE consumer_name = 'major-token-transfers'",
    );
    expect(String(checkpoint.rows[0]!.last_slot)).toBe('500');
  });

  it('checkpoint only advances AFTER the upsert commits: if the upsert fails, the checkpoint is left untouched', async () => {
    const failingPool = withQueryFailure(db.pool, (call) => call.sql.includes('INSERT INTO token_transfers'));
    const fake = new FakeLaserStream();
    const exit = vi.fn();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    await startStreamingConsumer({ pool: failingPool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit });

    // The handler must not reject: the real SDK never awaits it, so a
    // rejection would be an unhandled one. The failure exits the process instead.
    await fake.emit(txUpdate(500n, 2));
    expect(exit).toHaveBeenCalledWith(1);
    vi.restoreAllMocks();

    const checkpoint = await db.pool.query('SELECT * FROM stream_checkpoints');
    expect(checkpoint.rows).toHaveLength(0);
    const rows = await db.pool.query('SELECT * FROM token_transfers');
    expect(rows.rows).toHaveLength(0);
  });

  it('crash between upsert and checkpoint write, then restart: the replayed transaction is not duplicated and the checkpoint catches up', async () => {
    // Session 1: the checkpoint write for slot 600 is made to fail, simulating
    // a crash after the DB commit for the transfer but before the checkpoint
    // write landed.
    const crashingPool = withQueryFailure(db.pool, (call) => call.sql.includes('INSERT INTO stream_checkpoints'));
    const fake1 = new FakeLaserStream();
    const exit1 = vi.fn();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    await startStreamingConsumer({ pool: crashingPool, config: FAKE_CONFIG, subscribeFn: fake1.subscribeFn, exit: exit1 });
    await fake1.emit(txUpdate(600n, 3));
    expect(exit1).toHaveBeenCalledWith(1); // session 1 died on the failed checkpoint write
    vi.restoreAllMocks();

    // The transfer row made it in (upsert ran first and committed)...
    let rows = await db.pool.query('SELECT * FROM token_transfers');
    expect(rows.rows).toHaveLength(1);
    // ...but the checkpoint never advanced.
    expect(await db.pool.query('SELECT * FROM stream_checkpoints')).toMatchObject({ rows: [] });

    // Session 2 ("restart"): reads checkpoint (null -- still no checkpoint row),
    // and the same slot/transaction is redelivered, as a real restart+replay would.
    const fake2 = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake2.subscribeFn, exit: vi.fn() });
    expect(fake2.capturedRequest!.fromSlot).toBeUndefined();
    await fake2.emit(txUpdate(600n, 3)); // identical signature+slot as before

    rows = await db.pool.query('SELECT * FROM token_transfers');
    expect(rows.rows).toHaveLength(1); // still exactly one row -- the replay was a no-op
    const checkpoint = await db.pool.query<{ last_slot: string }>('SELECT last_slot FROM stream_checkpoints');
    expect(String(checkpoint.rows[0]!.last_slot)).toBe('600'); // and now the checkpoint has caught up
  });

  it('out-of-order slot delivery never regresses the checkpoint', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

    await fake.emit(txUpdate(100n, 10));
    await fake.emit(txUpdate(50n, 11)); // arrives "late", lower slot

    const checkpoint = await db.pool.query<{ last_slot: string }>('SELECT last_slot FROM stream_checkpoints');
    expect(String(checkpoint.rows[0]!.last_slot)).toBe('100');
    const rows = await db.pool.query('SELECT * FROM token_transfers');
    expect(rows.rows).toHaveLength(2); // both still get written -- only the checkpoint ignores the regression
  });

  it('a transaction producing zero transfer events does not write anything and leaves the checkpoint untouched', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

    const noTransferUpdate = makeStreamTransactionUpdate({
      slot: 42n,
      signature: signatureFromSeed(20),
      accountKeys: [TOKEN_PROGRAM_ID],
      instructions: [],
    });
    await fake.emit(noTransferUpdate);

    expect((await db.pool.query('SELECT * FROM token_transfers')).rows).toHaveLength(0);
    expect((await db.pool.query('SELECT * FROM stream_checkpoints')).rows).toHaveLength(0);
  });

  it('an update carrying neither blockMeta nor transaction is silently ignored', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });
    await fake.emit({} as any); // e.g. a ping/pong or other update type this consumer doesn't care about
    expect((await db.pool.query('SELECT * FROM token_transfers')).rows).toHaveLength(0);
  });

  it('a transaction update that fails to normalize (fromLaserstreamUpdate returns null) is silently ignored', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });
    // No `transaction.transaction` (the raw signed tx) -> fromLaserstreamUpdate returns null.
    await fake.emit({ transaction: { slot: '1', transaction: { signature: signatureFromSeed(21) } } } as any);
    expect((await db.pool.query('SELECT * FROM token_transfers')).rows).toHaveLength(0);
  });

  it('a blockMeta update populates the injected blockTimeBySlot cache and is reflected in the next transaction normalized from that slot', async () => {
    const blockTimeBySlot = new Map<string, Date>();
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn(), blockTimeBySlot });

    await fake.emit(makeBlockMetaUpdate(700n, 1_700_000_000));
    expect(blockTimeBySlot.get('700')).toEqual(new Date(1_700_000_000 * 1000));

    await fake.emit(txUpdate(700n, 30));
    const rows = await db.pool.query<{ block_time: Date }>('SELECT block_time FROM token_transfers');
    expect(new Date(rows.rows[0]!.block_time).getTime()).toBe(1_700_000_000 * 1000);
  });

  it('warns when a matched transaction touches no tracked mint (defensive matchMints sanity check)', async () => {
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

    const untracked = keyFromSeed(777);
    await fake.emit(txUpdate(800n, 40, untracked));

    expect(warnSpy).toHaveBeenCalledTimes(1);
    expect(warnSpy.mock.calls[0]![0]).toContain('touched no tracked mint');
    warnSpy.mockRestore();
  });

  it('does not warn when the transaction touches a tracked mint', async () => {
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

    await fake.emit(txUpdate(801n, 41, MINT_A));

    expect(warnSpy).not.toHaveBeenCalled();
    warnSpy.mockRestore();
  });

  it('respects a custom trackedMints override instead of the module-level TRACKED_MINTS default', async () => {
    const customMint = keyFromSeed(321);
    const fake = new FakeLaserStream();
    await startStreamingConsumer({
      pool: db.pool,
      config: FAKE_CONFIG,
      subscribeFn: fake.subscribeFn,
      exit: vi.fn(),
      trackedMints: { CUSTOM: customMint },
    });
    expect(fake.capturedRequest!.transactions!['major-token-transfers']!.accountInclude).toEqual([customMint]);
  });

  it('writes only tracked-mint transfers from a matched transaction, as the block scan does', async () => {
    // A swap: one leg moves a tracked mint, the other leg moves another token.
    const otherMint = keyFromSeed(555);
    const otherSource = keyFromSeed(556);
    const otherDest = keyFromSeed(557);
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

    await fake.emit(
      makeStreamTransactionUpdate({
        slot: 900n,
        signature: signatureFromSeed(90),
        accountKeys: [TOKEN_PROGRAM_ID, SOURCE, MINT_A, DEST, AUTH, otherSource, otherMint, otherDest],
        instructions: [
          { programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(5n, 6) },
          { programIdIndex: 0, accounts: [5, 6, 7, 4], data: encodeTransferCheckedData(7n, 9) },
        ],
        preTokenBalances: [
          { accountIndex: 1, mint: MINT_A, decimals: 6 },
          { accountIndex: 3, mint: MINT_A, decimals: 6 },
          { accountIndex: 5, mint: otherMint, decimals: 9 },
          { accountIndex: 7, mint: otherMint, decimals: 9 },
        ],
      }),
    );

    const rows = await db.pool.query<{ mint: string; instruction_path: string }>(
      'SELECT mint, instruction_path FROM token_transfers ORDER BY instruction_path',
    );
    expect(rows.rows).toEqual([{ mint: MINT_A, instruction_path: '0' }]);
  });

  it('writes nothing, and leaves the checkpoint alone, when a matched transaction transfers only other tokens', async () => {
    // The transaction holds a tracked-mint account (so matchMints delivers
    // it) but the only transfer in it is of another token.
    const otherMint = keyFromSeed(565);
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

    await fake.emit(
      makeStreamTransactionUpdate({
        slot: 910n,
        signature: signatureFromSeed(91),
        accountKeys: [TOKEN_PROGRAM_ID, SOURCE, otherMint, DEST, AUTH, keyFromSeed(566)],
        instructions: [{ programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(7n, 9) }],
        preTokenBalances: [
          { accountIndex: 1, mint: otherMint, decimals: 9 },
          { accountIndex: 3, mint: otherMint, decimals: 9 },
          { accountIndex: 5, mint: MINT_A, decimals: 6 },
        ],
      }),
    );

    const rows = await db.pool.query('SELECT 1 FROM token_transfers');
    expect(rows.rows).toHaveLength(0);
    const checkpoint = await db.pool.query('SELECT 1 FROM stream_checkpoints');
    expect(checkpoint.rows).toHaveLength(0);
  });

  describe('error handling', () => {
    it('on a generic stream error, closes the pool and exits with code 1', async () => {
      const fake = new FakeLaserStream();
      const exit = vi.fn();
      const endSpy = vi.spyOn(db.pool, 'end');
      await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit });

      await fake.emitError(new Error('connection reset'));

      expect(endSpy).toHaveBeenCalledTimes(1);
      expect(exit).toHaveBeenCalledWith(1);
    });

    it('logs the recovery runbook guidance specifically for an OUT_OF_RANGE error', async () => {
      const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
      const fake = new FakeLaserStream();
      await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

      await fake.emitError(new Error('stream closed: OUT_OF_RANGE'));

      const loggedRunbookGuidance = errorSpy.mock.calls.some((call) =>
        String(call[0]).includes('Replay window exceeded'),
      );
      expect(loggedRunbookGuidance).toBe(true);
      errorSpy.mockRestore();
    });

    it('does NOT log the OUT_OF_RANGE guidance for an unrelated error message', async () => {
      const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
      const fake = new FakeLaserStream();
      await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

      await fake.emitError(new Error('connection reset'));

      const loggedRunbookGuidance = errorSpy.mock.calls.some((call) =>
        String(call[0]).includes('Replay window exceeded'),
      );
      expect(loggedRunbookGuidance).toBe(false);
      errorSpy.mockRestore();
    });
  });

  describe('graceful shutdown', () => {
    it('shutdown() cancels the stream handle, closes the pool, and exits 0', async () => {
      const fake = new FakeLaserStream();
      const exit = vi.fn();
      const endSpy = vi.spyOn(db.pool, 'end');
      const { shutdown } = await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit });

      await shutdown();

      expect(fake.cancelled).toBe(true);
      expect(endSpy).toHaveBeenCalledTimes(1);
      expect(exit).toHaveBeenCalledWith(0);
    });

    it('cancel() alone cancels the underlying stream handle', async () => {
      const fake = new FakeLaserStream();
      const { cancel } = await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });
      cancel();
      expect(fake.cancelled).toBe(true);
    });
  });

  describe('backpressure', () => {
    it('the promise onData returns stays pending until that update\'s DB write resolves', async () => {
      const write = deferred<{ rows: unknown[]; rowCount: number | null }>();
      const slowPool: DbPool = {
        query: async (sql: string, params?: unknown[]) => {
          if (sql.includes('INSERT INTO token_transfers')) {
            return write.promise as Promise<any>;
          }
          return pgliteToPool(db.raw).query(sql, params);
        },
        end: () => db.pool.end(),
      };

      const fake = new FakeLaserStream();
      await startStreamingConsumer({ pool: slowPool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

      const emitPromise = fake.emit(txUpdate(900n, 50));
      expect(await isPending(emitPromise)).toBe(true);

      write.resolve({ rows: [], rowCount: 1 });
      await emitPromise; // must now resolve

      const checkpoint = await db.pool.query<{ last_slot: string }>('SELECT last_slot FROM stream_checkpoints');
      expect(String(checkpoint.rows[0]!.last_slot)).toBe('900');
    });
  });
});

describe('ordering and failure, driven the way the real SDK drives it (callbacks fired without awaiting)', () => {
  let db: TestDb;
  beforeEach(async () => {
    db = await createTestDb();
    vi.spyOn(console, 'error').mockImplementation(() => {});
  });
  afterEach(async () => {
    vi.restoreAllMocks();
    await db.close();
  });
  const slots = async () =>
    (await db.pool.query<{ slot: string }>('SELECT slot FROM token_transfers ORDER BY slot')).rows.map((r) => Number(r.slot));
  const checkpoint = async () => {
    const r = await db.pool.query<{ last_slot: string }>('SELECT last_slot FROM stream_checkpoints');
    return r.rows[0] ? Number(r.rows[0].last_slot) : null;
  };
  /** A pool whose first transfer insert waits on `gate` (resolve to let it through, reject to fail it). */
  const gatedPool = (gate: Promise<void>): DbPool => {
    let gated = false;
    return {
      query: async (sql: string, params?: unknown[]) => {
        if (!gated && sql.includes('INSERT INTO token_transfers')) {
          gated = true;
          await gate;
        }
        return db.pool.query(sql, params) as Promise<any>;
      },
      end: () => db.pool.end(),
    };
  };

  it('a later update does not write or advance the checkpoint while an earlier one is still in flight', async () => {
    const gate = deferred();
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: gatedPool(gate.promise), config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

    const first = fake.emit(txUpdate(100n, 60)); // not awaited, as in the SDK
    const second = fake.emit(txUpdate(101n, 61));
    expect(await isPending(second)).toBe(true);
    expect(await slots()).toEqual([]);
    expect(await checkpoint()).toBeNull();

    gate.resolve();
    await Promise.all([first, second]);
    expect(await slots()).toEqual([100, 101]);
    expect(await checkpoint()).toBe(101);
  });

  it('when an update fails, updates already queued behind it are skipped, so the checkpoint cannot pass the failed one', async () => {
    const gate = deferred();
    const fake = new FakeLaserStream();
    const exit = vi.fn();
    const endSpy = vi.spyOn(db.pool, 'end');
    await startStreamingConsumer({ pool: gatedPool(gate.promise), config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit });

    const first = fake.emit(txUpdate(100n, 62));
    const second = fake.emit(txUpdate(101n, 63));
    gate.reject(new Error('database went away'));
    await Promise.all([first, second]); // neither rejects

    expect(await slots()).toEqual([]);
    expect(await checkpoint()).toBeNull();
    expect(exit).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(1);
    expect(endSpy).toHaveBeenCalledTimes(1);
    expect(fake.cancelled).toBe(true);

    await fake.emit(txUpdate(102n, 64)); // anything arriving after the failure is ignored too
    expect(await slots()).toEqual([]);
  });

  it('block meta that arrives while its slot\'s transfer is still being written still fills the block time', async () => {
    const gate = deferred();
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: gatedPool(gate.promise), config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });

    const tx = fake.emit(txUpdate(100n, 65));
    const meta = fake.emit(makeBlockMetaUpdate(100n, 1_766_188_800));
    gate.resolve();
    await Promise.all([tx, meta]);

    const rows = await db.pool.query<{ block_time: Date | null }>('SELECT block_time FROM token_transfers');
    expect(rows.rows.map((r) => r.block_time)).toEqual([new Date(1_766_188_800 * 1000)]);
  });

  it('exits instead of queueing without bound when the stream outruns the database', async () => {
    const gate = deferred();
    const fake = new FakeLaserStream();
    const exit = vi.fn();
    await startStreamingConsumer({ pool: gatedPool(gate.promise), config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit, maxPendingUpdates: 2 });

    const a = fake.emit(txUpdate(100n, 66));
    expect(await isPending(a)).toBe(true); // now in flight, blocked on the gate
    const b = fake.emit(txUpdate(101n, 67)); // queued (1 pending)
    const c = fake.emit(txUpdate(102n, 68)); // queued (2 pending)
    expect(exit).not.toHaveBeenCalled();
    await fake.emit(txUpdate(103n, 69)); // over the limit
    expect(exit).toHaveBeenCalledWith(1);

    gate.resolve();
    await Promise.all([a, b, c]);
    expect(await slots()).toEqual([100]); // the in-flight write finished; the queued ones were skipped
    expect(await checkpoint()).toBe(100);
  });

  it('a stream error after a failure does not close the pool or exit a second time', async () => {
    const fake = new FakeLaserStream();
    const exit = vi.fn();
    const endSpy = vi.spyOn(db.pool, 'end');
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit });
    await fake.emitError(new Error('first'));
    await fake.emitError(new Error('second'));
    expect(exit).toHaveBeenCalledTimes(1);
    expect(endSpy).toHaveBeenCalledTimes(1);
  });

  it('shutdown() waits for the update in flight, skips the queue behind it, and exits 0 once', async () => {
    const gate = deferred();
    const fake = new FakeLaserStream();
    const exit = vi.fn();
    const { shutdown } = await startStreamingConsumer({ pool: gatedPool(gate.promise), config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit });

    const a = fake.emit(txUpdate(100n, 70));
    expect(await isPending(a)).toBe(true); // in flight
    const b = fake.emit(txUpdate(101n, 71));
    const done = shutdown();
    expect(await isPending(done)).toBe(true);
    gate.resolve();
    await Promise.all([a, b, done]);

    expect(await slots()).toEqual([100]);
    expect(await checkpoint()).toBe(100);
    expect(exit).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(0);
    await shutdown(); // a second call is a no-op
    expect(exit).toHaveBeenCalledTimes(1);
  });
});

describe('block_time with the real LaserStream arrival order (block meta after the slot\'s transactions)', () => {
  let db: TestDb;
  beforeEach(async () => {
    db = await createTestDb();
  });
  afterEach(async () => {
    await db.close();
  });
  const blockTimes = async () =>
    (await db.pool.query<{ block_time: Date | null }>('SELECT block_time FROM token_transfers')).rows.map((r) => r.block_time);

  it('a transfer written before its block meta gets its block_time filled when the meta arrives', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });
    await fake.emit(txUpdate(900n, 90));
    expect(await blockTimes()).toEqual([null]);
    await fake.emit(makeBlockMetaUpdate(900n, 1_766_188_800));
    expect(await blockTimes()).toEqual([new Date(1_766_188_800 * 1000)]);
  });

  it('block meta for a different slot leaves the row alone', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });
    await fake.emit(txUpdate(900n, 91));
    await fake.emit(makeBlockMetaUpdate(901n, 1_766_188_800));
    expect(await blockTimes()).toEqual([null]);
  });

  it('still works in the opposite order (meta first), via the cache', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });
    await fake.emit(makeBlockMetaUpdate(900n, 1_766_188_800));
    await fake.emit(txUpdate(900n, 92));
    expect(await blockTimes()).toEqual([new Date(1_766_188_800 * 1000)]);
  });

  it('a block meta with no timestamp is ignored without a DB write or an error', async () => {
    const fake = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: fake.subscribeFn, exit: vi.fn() });
    await fake.emit(txUpdate(900n, 93));
    await fake.emit(makeBlockMetaUpdateWithoutTimestamp(900n));
    expect(await blockTimes()).toEqual([null]);
  });
});

describe('onBlockMeta return value', () => {
  it('returns the slot and block time it cached', () => {
    expect(onBlockMeta(makeBlockMetaUpdate(5n, 10), new Map())).toEqual({ slot: '5', blockTime: new Date(10_000) });
  });
  it('returns null when there is no timestamp', () => {
    expect(onBlockMeta(makeBlockMetaUpdateWithoutTimestamp(5n), new Map())).toBeNull();
  });
});
