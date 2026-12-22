import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  blockToEntries,
  createHeliusBlockScanRpc,
  findStartSlot,
  parseSlotWindow,
  planBlockScan,
  requireEnv,
  runBlockScan,
  scanSlotRange,
  splitRange,
  touchesTrackedMint,
  transfersInBlock,
  type BlockScanRpc,
  type RawBlock,
} from '../../src/block-scan-worker.js';
import { getBlockScanProgress, upsertBlockScanProgress } from '../../src/db.js';
import { TOKEN_PROGRAM_ID } from '../../src/constants.js';
import { NonRetryableError, RateLimiter } from '../../src/retry.js';
import { createTestDb, type TestDb } from '../helpers/pglite-pool.js';
import { jsonResponse, sequencedFetch } from '../helpers/fake-fetch.js';
import { keyFromSeed, signatureStringFromSeed } from '../helpers/keys.js';
import { makeHeliusEntry } from '../helpers/helius-fixtures.js';
import { encodeTransferCheckedData, encodeTransferData } from '../helpers/spl-ix.js';

const TRACKED = keyFromSeed(201);
const OTHER = keyFromSeed(202);
const SRC = keyFromSeed(203);
const DST = keyFromSeed(204);
const AUTH = keyFromSeed(205);
const NOW = 1_766_000_000;
const CUTOFF = NOW - 30 * 86_400;

/** A block holding one plain `Transfer` of `mint` (the instruction never references the mint, as on mainnet). */
function block(seed: number, opts: { mint?: string; amount?: bigint; blockTime?: number | null } = {}): RawBlock {
  const e = makeHeliusEntry({
    slot: 0,
    blockTime: null,
    signature: signatureStringFromSeed(5000 + seed),
    accountKeys: [TOKEN_PROGRAM_ID, SRC, DST, AUTH],
    instructions: [{ programIdIndex: 0, accounts: [1, 2, 3], data: encodeTransferData(opts.amount ?? BigInt(seed)) }],
    preTokenBalances: [{ accountIndex: 1, mint: opts.mint ?? TRACKED, decimals: 6 }],
  });
  return { blockTime: opts.blockTime === undefined ? NOW : opts.blockTime, transactions: [{ transaction: e.transaction, meta: e.meta }] };
}

/** A fake RPC over a fixed map of slot -> block; slots not in the map produced no block. */
function fakeRpc(blocks: Map<number, RawBlock | null>, hooks: { failOnceAt?: number } = {}) {
  const calls = { getBlocks: [] as Array<[number, number]>, getBlock: [] as number[] };
  let failed = false;
  const rpc: BlockScanRpc = {
    getSlot: async () => Math.max(...blocks.keys()),
    getBlockTime: async (slot) => blocks.get(slot)?.blockTime ?? null,
    getBlocks: async (start, end) => {
      calls.getBlocks.push([start, end]);
      return [...blocks.keys()].filter((s) => s >= start && s <= end && blocks.get(s) !== undefined).sort((a, b) => a - b);
    },
    getBlock: async (slot) => {
      calls.getBlock.push(slot);
      if (hooks.failOnceAt === slot && !failed) {
        failed = true;
        throw new Error(`simulated crash at slot ${slot}`);
      }
      return blocks.get(slot) ?? null;
    },
  };
  return { rpc, calls };
}

describe('pure helpers', () => {
  it('blockToEntries gives every transaction the block slot and blockTime', () => {
    const b = block(1, { blockTime: 123 });
    const [entry] = blockToEntries(42, b);
    expect(entry).toMatchObject({ slot: 42, blockTime: 123 });
    expect(entry!.transaction).toBe(b.transactions[0]!.transaction);
  });

  it('transfersInBlock keeps only tracked mints and tags rows as backfill', () => {
    const tracked = transfersInBlock(7, block(1), new Set([TRACKED]));
    expect(tracked).toHaveLength(1);
    expect(tracked[0]).toMatchObject({ slot: 7n, mint: TRACKED, source: 'backfill' });
    expect(transfersInBlock(7, block(1, { mint: OTHER }), new Set([TRACKED]))).toEqual([]);
  });

  it('transfersInBlock drops a transfer whose mint cannot be resolved, and skips an unreadable transaction', () => {
    const b = block(1);
    b.transactions[0]!.meta!.preTokenBalances = [];
    expect(transfersInBlock(7, b, new Set([TRACKED]))).toEqual([]);
    expect(transfersInBlock(7, { blockTime: NOW, transactions: [{ transaction: b.transactions[0]!.transaction, meta: null }] }, new Set([TRACKED]))).toEqual([]);
  });

  it('transfersInBlock reads TransferChecked too', () => {
    const e = makeHeliusEntry({
      slot: 0, blockTime: null, accountKeys: [TOKEN_PROGRAM_ID, SRC, TRACKED, DST, AUTH],
      instructions: [{ programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(5n, 6) }],
      // As on chain: the token accounts a transaction touches are always listed in its token balances.
      preTokenBalances: [{ accountIndex: 1, mint: TRACKED, decimals: 6 }],
    });
    expect(transfersInBlock(1, { blockTime: NOW, transactions: [{ transaction: e.transaction, meta: e.meta }] }, new Set([TRACKED]))).toHaveLength(1);
  });

  it('transfersInBlock skips a failed transaction, and one that touches no tracked mint, before decoding it', () => {
    const tracked = block(3);
    const failed = { transaction: tracked.transactions[0]!.transaction, meta: { ...tracked.transactions[0]!.meta!, err: { InstructionError: [0, 'Custom'] } } };
    const other = block(4, { mint: OTHER });
    const b: RawBlock = { blockTime: NOW, transactions: [failed, ...other.transactions, ...tracked.transactions] };
    expect(transfersInBlock(9, b, new Set([TRACKED])).map((e) => e.amountRaw)).toEqual([3n]);
  });

  it('transfersInBlock skips a transaction that touches a tracked mint but has no readable message', () => {
    const good = block(5);
    const broken = { transaction: { signatures: ['x'] } as any, meta: good.transactions[0]!.meta };
    expect(transfersInBlock(9, { blockTime: NOW, transactions: [broken, ...good.transactions] }, new Set([TRACKED]))).toHaveLength(1);
  });

  it.each([
    ['pre balances only', { preTokenBalances: [{ mint: TRACKED }] }, true],
    ['post balances only (an account created in this transaction)', { preTokenBalances: [], postTokenBalances: [{ mint: TRACKED }] }, true],
    ['another mint', { preTokenBalances: [{ mint: OTHER }], postTokenBalances: [{ mint: OTHER }] }, false],
    ['no token balances at all', {}, false],
    ['null balances', { preTokenBalances: null, postTokenBalances: null }, false],
  ])('touchesTrackedMint: %s', (_name, meta, expected) => {
    expect(touchesTrackedMint(meta as any, new Set([TRACKED]))).toBe(expected);
  });

  it('touchesTrackedMint is false for a transaction with no meta', () => {
    expect(touchesTrackedMint(null as any, new Set([TRACKED]))).toBe(false);
    expect(touchesTrackedMint(undefined as any, new Set([TRACKED]))).toBe(false);
  });

  it.each([
    [0, 99, 4],
    [0, 9, 3], // uneven: sizes 4, 3, 3
    [10, 12, 5], // more parts than slots: one slot per part
    [5, 5, 1],
    [0, 9, 0], // zero parts: treated as one
  ])('splitRange(%i, %i, %i) covers the range exactly with no overlap', (start, end, parts) => {
    const ranges = splitRange(start, end, parts);
    expect(ranges[0]![0]).toBe(start);
    expect(ranges.at(-1)![1]).toBe(end);
    for (let i = 1; i < ranges.length; i++) expect(ranges[i]![0]).toBe(ranges[i - 1]![1] + 1);
    expect(ranges.reduce((n, [a, b]) => n + (b - a + 1), 0)).toBe(end - start + 1);
  });

  it('splitRange puts the remainder in the first shards', () => {
    expect(splitRange(0, 9, 3)).toEqual([[0, 3], [4, 6], [7, 9]]);
  });


  it('requireEnv returns a set variable and throws on a missing one', () => {
    process.env.BLOCK_SCAN_TEST_VAR = 'x';
    expect(requireEnv('BLOCK_SCAN_TEST_VAR')).toBe('x');
    delete process.env.BLOCK_SCAN_TEST_VAR;
    expect(() => requireEnv('BLOCK_SCAN_TEST_VAR')).toThrow('missing required env var BLOCK_SCAN_TEST_VAR');
  });
});

describe('scanSlotRange against real Postgres semantics (PGlite)', () => {
  let db: TestDb;
  beforeEach(async () => {
    db = await createTestDb();
  });
  afterEach(async () => {
    await db.close();
  });
  const rowCount = async () => Number((await db.pool.query<{ n: string }>('SELECT count(*) AS n FROM token_transfers')).rows[0]!.n);
  const opts = { cutoffUnixTime: CUTOFF, trackedMints: new Set([TRACKED]) };

  it('writes one row per tracked transfer, fetches only produced blocks, and marks the range done', async () => {
    const blocks = new Map<number, RawBlock | null>([[100, block(1)], [101, block(2)], [103, block(3)]]);
    const { rpc, calls } = fakeRpc(blocks);
    const summary = await scanSlotRange(db.pool, rpc, { ...opts, rangeStart: 100, rangeEnd: 105 });
    expect(summary).toEqual({ rangeStart: 100, rangeEnd: 105, blocksScanned: 3, eventsWritten: 3, skipped: false });
    expect(calls.getBlock).toEqual([100, 101, 103]);
    expect(await rowCount()).toBe(3);
    expect(await getBlockScanProgress(db.pool, 100, 105)).toMatchObject({ nextSlot: 106, status: 'done', cutoffUnixTime: CUTOFF });
  });

  it('skips blocks older than the cutoff, keeps blocks with no blockTime, and ignores other mints', async () => {
    const blocks = new Map<number, RawBlock | null>([
      [1, block(1, { blockTime: CUTOFF - 1 })],
      [2, block(2, { blockTime: null })],
      [3, block(3, { mint: OTHER })],
      [4, block(4, { blockTime: CUTOFF })],
    ]);
    const { rpc } = fakeRpc(blocks);
    const summary = await scanSlotRange(db.pool, rpc, { ...opts, rangeStart: 1, rangeEnd: 4 });
    expect(summary.blocksScanned).toBe(4);
    const slots = (await db.pool.query<{ slot: string }>('SELECT slot FROM token_transfers ORDER BY slot')).rows.map((r) => Number(r.slot));
    expect(slots).toEqual([2, 4]);
  });

  it('a slot getBlocks listed but getBlock reports as skipped is passed over, not counted', async () => {
    const blocks = new Map<number, RawBlock | null>([[1, block(1)], [2, null]]);
    const { rpc } = fakeRpc(blocks);
    const summary = await scanSlotRange(db.pool, rpc, { ...opts, rangeStart: 1, rangeEnd: 2 });
    expect(summary).toMatchObject({ blocksScanned: 1, eventsWritten: 1 });
  });

  it('splits a range wider than one getBlocks call into windows', async () => {
    const blocks = new Map<number, RawBlock | null>([[0, block(1)], [5, block(2)], [9, block(3)]]);
    const { rpc, calls } = fakeRpc(blocks);
    await scanSlotRange(db.pool, rpc, { ...opts, rangeStart: 0, rangeEnd: 9, maxGetBlocksRange: 4 });
    expect(calls.getBlocks).toEqual([[0, 3], [4, 7], [8, 9]]);
    expect(await rowCount()).toBe(3);
  });

  it('commits progress after each chunk, so a crash resumes after the last committed chunk with no duplicates', async () => {
    const blocks = new Map<number, RawBlock | null>(Array.from({ length: 6 }, (_, i) => [10 + i, block(i + 1)] as [number, RawBlock]));
    const first = fakeRpc(blocks, { failOnceAt: 14 });
    await expect(scanSlotRange(db.pool, first.rpc, { ...opts, rangeStart: 10, rangeEnd: 15, chunkSize: 2 })).rejects.toThrow('simulated crash at slot 14');
    expect(await getBlockScanProgress(db.pool, 10, 15)).toMatchObject({ nextSlot: 14, status: 'running' });
    expect(await rowCount()).toBe(4);

    const second = fakeRpc(blocks);
    const summary = await scanSlotRange(db.pool, second.rpc, { ...opts, rangeStart: 10, rangeEnd: 15, chunkSize: 2 });
    expect(second.calls.getBlocks[0]).toEqual([14, 15]);
    expect(summary.blocksScanned).toBe(2);
    expect(await rowCount()).toBe(6);
  });

  it('a resumed range keeps its original cutoff rather than the one passed in', async () => {
    await upsertBlockScanProgress(db.pool, { rangeStart: 1, rangeEnd: 2, nextSlot: 1, cutoffUnixTime: NOW + 1, status: 'running' });
    const { rpc } = fakeRpc(new Map([[1, block(1)]]));
    const summary = await scanSlotRange(db.pool, rpc, { ...opts, rangeStart: 1, rangeEnd: 2 });
    expect(summary.eventsWritten).toBe(0); // NOW is older than the saved cutoff
    expect((await getBlockScanProgress(db.pool, 1, 2))!.cutoffUnixTime).toBe(NOW + 1);
  });

  it('a range already marked done is skipped without any RPC call', async () => {
    await upsertBlockScanProgress(db.pool, { rangeStart: 1, rangeEnd: 2, nextSlot: 3, cutoffUnixTime: CUTOFF, status: 'done' });
    const { rpc, calls } = fakeRpc(new Map([[1, block(1)]]));
    expect(await scanSlotRange(db.pool, rpc, { ...opts, rangeStart: 1, rangeEnd: 2 })).toMatchObject({ skipped: true });
    expect(calls.getBlocks).toEqual([]);
  });

  it('a block the mint query would miss (plain Transfer, mint never referenced) is still written', async () => {
    const b = block(9, { amount: 777n });
    expect(b.transactions[0]!.transaction.message.accountKeys).not.toContain(TRACKED);
    const { rpc } = fakeRpc(new Map([[1, b]]));
    await scanSlotRange(db.pool, rpc, { ...opts, rangeStart: 1, rangeEnd: 1 });
    const rows = (await db.pool.query<{ mint: string; amount_raw: string }>('SELECT mint, amount_raw FROM token_transfers')).rows;
    expect(rows).toEqual([{ mint: TRACKED, amount_raw: '777' }]);
  });
});

describe('runBlockScan', () => {
  let db: TestDb;
  beforeEach(async () => {
    db = await createTestDb();
  });
  afterEach(async () => {
    await db.close();
  });

  it('runs shards in parallel, reports per-shard results, and counts failures without stopping the others', async () => {
    const log = vi.spyOn(console, 'log').mockImplementation(() => {});
    const err = vi.spyOn(console, 'error').mockImplementation(() => {});
    const blocks = new Map<number, RawBlock | null>([[1, block(1)], [5, block(2)], [9, block(3)]]);
    const { rpc } = fakeRpc(blocks, { failOnceAt: 5 });
    await upsertBlockScanProgress(db.pool, { rangeStart: 8, rangeEnd: 9, nextSlot: 10, cutoffUnixTime: CUTOFF, status: 'done' });
    const result = await runBlockScan(db.pool, rpc, [[0, 3], [4, 7], [8, 9]], { cutoffUnixTime: CUTOFF, trackedMints: new Set([TRACKED]) });
    expect(result.failures).toBe(1);
    expect(result.summaries.map((s) => s.status)).toEqual(['fulfilled', 'rejected', 'fulfilled']);
    expect(log.mock.calls.map((c) => String(c[0]))).toEqual(['[0-3] done: 1 blocks, 1 transfer rows written', '[8-9] already done']);
    expect(String(err.mock.calls[0]![0])).toBe('[4-7] block scan failed:');
    log.mockRestore();
    err.mockRestore();
  });
});

describe('createHeliusBlockScanRpc', () => {
  const fast = { sleep: async () => {}, random: () => 0 };
  const bodyOf = (fetchImpl: typeof fetch, i = 0) => JSON.parse((fetchImpl as any).calls[i][1].body);

  it('getSlot asks for the finalized slot', async () => {
    const f = sequencedFetch([jsonResponse(200, { result: 123 })]);
    expect(await createHeliusBlockScanRpc('K', new RateLimiter(100), f, fast).getSlot()).toBe(123);
    expect(bodyOf(f)).toMatchObject({ method: 'getSlot', params: [{ commitment: 'finalized' }] });
    expect(String((f as any).calls[0][0])).toBe('https://mainnet.helius-rpc.com/?api-key=K');
  });

  it('sends requests to the given endpoint when one is passed, e.g. devnet', async () => {
    const f = sequencedFetch([jsonResponse(200, { result: 5 })]);
    expect(await createHeliusBlockScanRpc('K', new RateLimiter(100), f, fast, 'https://devnet.helius-rpc.com').getSlot()).toBe(5);
    expect(String((f as any).calls[0][0])).toBe('https://devnet.helius-rpc.com/?api-key=K');
  });

  it('getBlocks passes the inclusive range at finalized commitment', async () => {
    const f = sequencedFetch([jsonResponse(200, { result: [1, 2] })]);
    expect(await createHeliusBlockScanRpc('K', new RateLimiter(100), f, fast).getBlocks(1, 9)).toEqual([1, 2]);
    expect(bodyOf(f)).toMatchObject({ method: 'getBlocks', params: [1, 9, { commitment: 'finalized' }] });
  });

  it('getBlock requests full json blocks including v1 transactions', async () => {
    const f = sequencedFetch([jsonResponse(200, { result: { blockTime: 1, transactions: [] } })]);
    expect(await createHeliusBlockScanRpc('K', new RateLimiter(100), f, fast).getBlock(7)).toEqual({ blockTime: 1, transactions: [] });
    expect(bodyOf(f).params).toEqual([7, { encoding: 'json', transactionDetails: 'full', rewards: false, maxSupportedTransactionVersion: 1, commitment: 'finalized' }]);
  });

  it.each([-32007, -32009])('getBlock returns null for skipped-slot error %i', async (code) => {
    const f = sequencedFetch([jsonResponse(200, { error: { code, message: 'Slot 1 was skipped' } })]);
    expect(await createHeliusBlockScanRpc('K', new RateLimiter(100), f, fast).getBlock(1)).toBeNull();
  });

  it('a skipped-slot error code from getBlocks is not treated as "no block": it is a permanent error', async () => {
    const f = sequencedFetch([jsonResponse(200, { error: { code: -32009, message: 'x' } })]);
    await expect(createHeliusBlockScanRpc('K', new RateLimiter(100), f, fast).getBlocks(1, 2)).rejects.toBeInstanceOf(NonRetryableError);
  });

  it('retries 429 and -32004 (block not available), then succeeds', async () => {
    const f = sequencedFetch([
      jsonResponse(429, {}),
      jsonResponse(200, { error: { code: -32004, message: 'Block not available for slot 1' } }),
      jsonResponse(200, { result: { blockTime: 1, transactions: [] } }),
    ]);
    expect(await createHeliusBlockScanRpc('K', new RateLimiter(100), f, fast).getBlock(1)).not.toBeNull();
    expect((f as any).calls).toHaveLength(3);
  });

  it('does not retry another RPC error, or a response with no result', async () => {
    const bad = sequencedFetch([jsonResponse(200, { error: { code: -32602, message: 'Invalid params' } })]);
    await expect(createHeliusBlockScanRpc('K', new RateLimiter(100), bad, fast).getBlock(1)).rejects.toThrow('getBlock RPC error -32602: Invalid params');
    expect((bad as any).calls).toHaveLength(1);
    const empty = sequencedFetch([jsonResponse(200, {})]);
    await expect(createHeliusBlockScanRpc('K', new RateLimiter(100), empty, fast).getSlot()).rejects.toThrow('getSlot: empty result');
  });
});

describe('findStartSlot', () => {
  /** A chain where slot s has block time 1000 + floor(s / 2), and every slot divisible by 7 was skipped. */
  const chain = (tip: number) => {
    let calls = 0;
    const rpc = {
      getBlockTime: async (slot: number) => {
        calls++;
        return slot % 7 === 0 ? null : 1000 + Math.floor(slot / 2);
      },
    } as unknown as BlockScanRpc;
    return { rpc, calls: () => calls, tip };
  };

  it('returns the first produced slot at or after the cutoff, in a few dozen calls over millions of slots', async () => {
    const c = chain(5_000_000);
    const cutoff = 1000 + 1_234_567; // first slot with this time is 2_469_134
    const start = await findStartSlot(c.rpc, c.tip, cutoff);
    expect(start).toBe(2_469_134);
    expect(c.calls()).toBeLessThan(80);
  });

  it('a cutoff that falls on a skipped slot returns that slot: a valid range start, since getBlocks never lists it', async () => {
    const c = chain(5_000);
    // Slots 1400 and 1401 have time 1700, slot 1399 has 1699. Slot 1400 is skipped (1400 % 7 === 0).
    // Every produced block from 1400 on is at or after the cutoff, and the one before it is not,
    // so 1400 is the exact range start. The scan's getBlocks call then starts at 1401 on its own.
    expect(await findStartSlot(c.rpc, c.tip, 1700)).toBe(1400);
    expect(await c.rpc.getBlockTime(1399)).toBe(1699);
  });

  it('widens the search when the cutoff is older than the first guess', async () => {
    const c = chain(3_000_000);
    expect(await findStartSlot(c.rpc, c.tip, 1000 + 10)).toBe(20); // 20 % 7 !== 0
  });

  it('returns slot 0 when even the oldest slot is newer than the cutoff', async () => {
    const c = chain(100);
    expect(await findStartSlot(c.rpc, c.tip, 0)).toBe(0);
  });

  it('treats a run of skipped slots at the tip as "nothing older than the cutoff there"', async () => {
    // Slots 0-90 produced blocks with time 1000 + slot; 91-100 were all skipped.
    const rpc = { getBlockTime: async (slot: number) => (slot <= 90 ? 1000 + slot : null) } as unknown as BlockScanRpc;
    expect(await findStartSlot(rpc, 100, 1000 + 91)).toBe(91); // no produced block reaches the cutoff
    expect(await findStartSlot(rpc, 100, 1000 + 90)).toBe(90);
  });

  it('returns tip + 1 when no block reaches the cutoff (nothing to scan)', async () => {
    const c = chain(100);
    expect(await findStartSlot(c.rpc, c.tip, 10_000_000)).toBe(101);
  });

  it('createHeliusBlockScanRpc.getBlockTime returns the time, or null for a skipped slot', async () => {
    const fast = { sleep: async () => {}, random: () => 0 };
    const f = sequencedFetch([
      jsonResponse(200, { result: 1797754700 }),
      jsonResponse(200, { error: { code: -32009, message: 'Slot 483732084 was skipped, or missing in long-term storage' } }),
    ]);
    const rpc = createHeliusBlockScanRpc('K', new RateLimiter(100), f, fast);
    expect(await rpc.getBlockTime(483732083)).toBe(1797754700);
    expect(await rpc.getBlockTime(483732084)).toBeNull();
    expect(JSON.parse((f as any).calls[0][1].body)).toMatchObject({ method: 'getBlockTime', params: [483732083] });
  });
});

describe('parseSlotWindow', () => {
  it('returns null when no window is set', () => {
    expect(parseSlotWindow({})).toBeNull();
  });
  it('parses a valid window, including a single-slot one', () => {
    expect(parseSlotWindow({ BLOCK_SCAN_FROM_SLOT: '100', BLOCK_SCAN_TO_SLOT: '250' })).toEqual({ from: 100, to: 250 });
    expect(parseSlotWindow({ BLOCK_SCAN_FROM_SLOT: '7', BLOCK_SCAN_TO_SLOT: '7' })).toEqual({ from: 7, to: 7 });
  });
  it.each([
    [{ BLOCK_SCAN_FROM_SLOT: '100' }],
    [{ BLOCK_SCAN_TO_SLOT: '100' }],
    [{ BLOCK_SCAN_FROM_SLOT: '200', BLOCK_SCAN_TO_SLOT: '100' }],
    [{ BLOCK_SCAN_FROM_SLOT: '-1', BLOCK_SCAN_TO_SLOT: '100' }],
    [{ BLOCK_SCAN_FROM_SLOT: '1.5', BLOCK_SCAN_TO_SLOT: '100' }],
    [{ BLOCK_SCAN_FROM_SLOT: 'abc', BLOCK_SCAN_TO_SLOT: '100' }],
  ])('rejects an incomplete or invalid window %j', (env) => {
    expect(() => parseSlotWindow(env)).toThrow('BLOCK_SCAN_FROM_SLOT and BLOCK_SCAN_TO_SLOT must both be set');
  });
});

describe('planBlockScan', () => {
  let db: TestDb;
  beforeEach(async () => {
    db = await createTestDb();
  });
  afterEach(async () => {
    await db.close();
  });
  /** Slot s has block time 1000 + s; tip is 500. */
  const rpc = { getSlot: async () => 500, getBlockTime: async (slot: number) => 1000 + slot } as unknown as BlockScanRpc;

  it('plans the last N days from the cutoff slot to the tip when nothing is in progress', async () => {
    const plan = await planBlockScan(db.pool, rpc, { shards: 2, window: null, days: 1, now: () => (1000 + 400 + 86_400) * 1000 });
    expect(plan).toEqual({ mode: 'lookback', cutoffUnixTime: 1400, ranges: [[400, 450], [451, 500]] });
  });

  it('defaults to 30 days and the real clock', async () => {
    const plan = await planBlockScan(db.pool, rpc, { shards: 1, window: null });
    expect(plan.mode).toBe('lookback');
    expect(Math.abs(plan.cutoffUnixTime - (Math.floor(Date.now() / 1000) - 30 * 86_400))).toBeLessThan(5);
  });

  it('uses an explicit window with no time cutoff', async () => {
    const plan = await planBlockScan(db.pool, rpc, { shards: 2, window: { from: 10, to: 19 } });
    expect(plan).toEqual({ mode: 'window', cutoffUnixTime: 0, ranges: [[10, 14], [15, 19]] });
  });

  it('resumes the unfinished ranges of a previous run, as it split them, instead of planning a new lookback', async () => {
    await upsertBlockScanProgress(db.pool, { rangeStart: 300, rangeEnd: 399, nextSlot: 350, cutoffUnixTime: 1234, status: 'running' });
    await upsertBlockScanProgress(db.pool, { rangeStart: 200, rangeEnd: 299, nextSlot: 300, cutoffUnixTime: 1234, status: 'done' });
    await upsertBlockScanProgress(db.pool, { rangeStart: 100, rangeEnd: 199, nextSlot: 100, cutoffUnixTime: 1234, status: 'running' });
    const plan = await planBlockScan(db.pool, rpc, { shards: 8, window: null });
    expect(plan).toMatchObject({ mode: 'resume', ranges: [[100, 199], [300, 399]] });
  });

  it('an explicit window is never swallowed by unfinished ranges from an earlier run', async () => {
    // An interrupted gap-fill for 1000-2000 must not stop a later gap-fill for 5000-6000 from running.
    await upsertBlockScanProgress(db.pool, { rangeStart: 1000, rangeEnd: 2000, nextSlot: 1500, cutoffUnixTime: 0, status: 'running' });
    const plan = await planBlockScan(db.pool, rpc, { shards: 1, window: { from: 5000, to: 6000 } });
    expect(plan).toEqual({ mode: 'window', cutoffUnixTime: 0, ranges: [[5000, 6000]] });
  });

  it('re-running the same window resumes it: same ranges, and each picks up from its saved slot', async () => {
    const { rpc: blocksRpc, calls } = fakeRpc(new Map([[10, block(10)], [11, block(11)], [12, block(12)], [13, block(13)]]), { failOnceAt: 12 });
    const window = { from: 10, to: 13 };
    const first = await planBlockScan(db.pool, rpc, { shards: 1, window });
    const run1 = await runBlockScan(db.pool, blocksRpc, first.ranges, { cutoffUnixTime: 0, trackedMints: new Set([TRACKED]), chunkSize: 2 });
    expect(run1.failures).toBe(1); // crashed on slot 12, after slots 10-11 were committed
    const second = await planBlockScan(db.pool, rpc, { shards: 1, window });
    expect(second.ranges).toEqual(first.ranges);
    calls.getBlock.length = 0;
    const run2 = await runBlockScan(db.pool, blocksRpc, second.ranges, { cutoffUnixTime: 0, trackedMints: new Set([TRACKED]), chunkSize: 2 });
    expect(run2.failures).toBe(0);
    expect(calls.getBlock).toEqual([12, 13]); // 10 and 11 were not fetched again
    const rows = await db.pool.query<{ slot: string }>('SELECT slot FROM token_transfers ORDER BY slot');
    expect(rows.rows.map((r) => Number(r.slot))).toEqual([10, 11, 12, 13]);
  });

  it('a resumed range scans with the cutoff it was started with, not the plan\'s', async () => {
    await upsertBlockScanProgress(db.pool, { rangeStart: 1, rangeEnd: 2, nextSlot: 1, cutoffUnixTime: NOW + 1, status: 'running' });
    const plan = await planBlockScan(db.pool, rpc, { shards: 1, window: null });
    const { rpc: blocksRpc } = fakeRpc(new Map([[1, block(1)]]));
    const [summary] = (await runBlockScan(db.pool, blocksRpc, plan.ranges, { cutoffUnixTime: plan.cutoffUnixTime, trackedMints: new Set([TRACKED]) })).summaries;
    expect(summary).toMatchObject({ status: 'fulfilled', value: { blocksScanned: 1, eventsWritten: 0 } });
  });
});
