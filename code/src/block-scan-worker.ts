/**
 * Complete 30-day backfill by scanning every block, rather than querying
 * `getTransactionsForAddress` by mint.
 *
 * Why: a mint-address query returns only transactions that *reference* the
 * mint account, and a plain SPL `Transfer` never does. Measured on mainnet
 * (2026-12-20, tests/fixtures/live/README.md): over 11 slots this scan found
 * 50 transactions with USDC transfers, and the mint query returned 40 of
 * them. Reading every block sees every transaction, so nothing is missed,
 * and one pass serves every tracked mint at once.
 *
 * Shape of the work: `getBlocks` lists the slots that actually produced a
 * block (up to 500,000 slots per call), then `getBlock` fetches each one in
 * full. Each block's transactions go through the same adapter and decoder
 * as the other two paths, keep only transfers of tracked mints, and land
 * through the same idempotent upsert. A range of slots is one shard:
 * `block_scan_progress.next_slot` advances only after a chunk of blocks is
 * committed, so a crashed shard resumes with at most one chunk redone (safe,
 * because the upsert is idempotent). Several shards run in parallel.
 *
 * Does nothing unless RUN_LIVE=true: set HELIUS_API_KEY and DATABASE_URL,
 * then run with RUN_LIVE=true. See README.
 */
import {
  createPool,
  getBlockScanProgress,
  listUnfinishedBlockScanRanges,
  upsertBlockScanProgress,
  upsertTransferEvents,
  type DbPool,
} from './db.js';
import { TRACKED_MINTS, isEntrypoint, requireEnv, resolveTrackedMints } from './constants.js';
import { extractTokenTransfers, fromHeliusFullEntry, type HeliusFullTransactionEntry } from './decode.js';
import { HttpError, NonRetryableError, RateLimiter, withRetry } from './retry.js';
import type { TokenTransferEvent } from './types.js';

/** Largest slot range one `getBlocks` call accepts (observed on Helius mainnet: "Slot range too large; max 500000"). */
export const MAX_GET_BLOCKS_RANGE = 500_000;
/**
 * Blocks fetched concurrently, and committed together, per progress step.
 * Kept small on purpose: a full mainnet block is 1.4-2.5 MB of JSON
 * (measured 2026-12-20), and every shard holds one chunk in memory.
 */
export const DEFAULT_CHUNK_SIZE = 20;
export const DEFAULT_SHARDS = 8;
/** Solana RPC error codes for a slot that produced no block. */
export const SKIPPED_SLOT_ERROR_CODES = new Set([-32007, -32009]);

/** One block from `getBlock` (transactionDetails "full", encoding "json"). Only the fields read here are declared. */
export interface RawBlock {
  blockTime: number | null;
  transactions: Array<{ transaction: HeliusFullTransactionEntry['transaction']; meta: HeliusFullTransactionEntry['meta'] }>;
}

/** The RPC capability the scan needs. Real implementation: createHeliusBlockScanRpc(); tests inject a fake. */
export interface BlockScanRpc {
  getSlot(): Promise<number>;
  /** Unix seconds, or null when the slot produced no block. */
  getBlockTime(slot: number): Promise<number | null>;
  /** Slots in [start, end] that produced a block. The range must be at most MAX_GET_BLOCKS_RANGE wide. */
  getBlocks(start: number, end: number): Promise<number[]>;
  /** null when the slot produced no block. */
  getBlock(slot: number): Promise<RawBlock | null>;
}

/** Turns one block into getTransactionsForAddress-shaped entries, so the same adapter reads both. */
export function blockToEntries(slot: number, block: RawBlock): HeliusFullTransactionEntry[] {
  return block.transactions.map((t) => ({ slot, blockTime: block.blockTime, transaction: t.transaction, meta: t.meta }));
}

/**
 * True when the transaction holds a token account of a tracked mint. The
 * chain records every token account a transaction touches in its pre/post
 * token balances, with the mint, so a transaction that moves a tracked mint
 * always passes. It is the same signal LaserStream's `matchMints` filters on.
 */
export function touchesTrackedMint(meta: HeliusFullTransactionEntry['meta'], trackedMints: Set<string>): boolean {
  const has = (balances: Array<{ mint: string }> | null | undefined) => balances?.some((b) => trackedMints.has(b.mint)) ?? false;
  return has(meta?.preTokenBalances) || has(meta?.postTokenBalances);
}

/**
 * Decodes a block and keeps only transfers of tracked mints. Most
 * transactions in a block touch no tracked mint, so they are dropped on the
 * balance check above before any instruction data is base58-decoded. On real
 * mainnet blocks that check is what makes a 12-million-block scan practical
 * (see README, "What a 30-day backfill costs").
 */
export function transfersInBlock(slot: number, block: RawBlock, trackedMints: Set<string>): TokenTransferEvent[] {
  const events: TokenTransferEvent[] = [];
  for (const entry of blockToEntries(slot, block)) {
    if (entry.meta?.err || !touchesTrackedMint(entry.meta, trackedMints)) continue;
    const tx = fromHeliusFullEntry(entry);
    if (!tx) continue;
    for (const ev of extractTokenTransfers(tx, 'backfill')) {
      if (ev.mint !== null && trackedMints.has(ev.mint)) events.push(ev);
    }
  }
  return events;
}

/** Splits [start, end] into `parts` contiguous, non-overlapping ranges that cover it exactly. */
export function splitRange(start: number, end: number, parts: number): Array<[number, number]> {
  const total = end - start + 1;
  const n = Math.max(1, Math.min(parts, total));
  const ranges: Array<[number, number]> = [];
  let from = start;
  for (let i = 0; i < n; i++) {
    const size = Math.floor(total / n) + (i < total % n ? 1 : 0);
    ranges.push([from, from + size - 1]);
    from += size;
  }
  return ranges;
}

export interface ScanRangeOptions {
  rangeStart: number;
  rangeEnd: number;
  cutoffUnixTime: number;
  trackedMints: Set<string>;
  chunkSize?: number;
  /** Override for tests, to exercise the window split without 500,000-slot ranges. */
  maxGetBlocksRange?: number;
}

export interface ScanRangeSummary {
  rangeStart: number;
  rangeEnd: number;
  blocksScanned: number;
  eventsWritten: number;
  skipped: boolean;
}

/** Scans one slot range (one shard), resuming from its saved progress. */
export async function scanSlotRange(pool: DbPool, rpc: BlockScanRpc, opts: ScanRangeOptions): Promise<ScanRangeSummary> {
  const { rangeStart, rangeEnd, trackedMints } = opts;
  const chunkSize = opts.chunkSize ?? DEFAULT_CHUNK_SIZE;
  const maxRange = opts.maxGetBlocksRange ?? MAX_GET_BLOCKS_RANGE;
  const existing = await getBlockScanProgress(pool, rangeStart, rangeEnd);
  if (existing?.status === 'done') return { rangeStart, rangeEnd, blocksScanned: 0, eventsWritten: 0, skipped: true };

  // Keep the cutoff from the first run, for the same reason as backfillMint().
  const cutoffUnixTime = existing ? existing.cutoffUnixTime : opts.cutoffUnixTime;
  const save = (nextSlot: number, status: 'running' | 'done') =>
    upsertBlockScanProgress(pool, { rangeStart, rangeEnd, nextSlot, cutoffUnixTime, status });

  let next = existing?.nextSlot ?? rangeStart;
  let blocksScanned = 0;
  let eventsWritten = 0;

  while (next <= rangeEnd) {
    const windowEnd = Math.min(rangeEnd, next + maxRange - 1);
    const slots = await rpc.getBlocks(next, windowEnd);
    for (let i = 0; i < slots.length; i += chunkSize) {
      const chunk = slots.slice(i, i + chunkSize);
      // Decode each block as it arrives and keep only its transfers, so the
      // multi-megabyte raw block can be freed before the chunk finishes.
      const perBlock = await Promise.all(
        chunk.map(async (slot): Promise<TokenTransferEvent[] | null> => {
          const block = await rpc.getBlock(slot);
          if (!block) return null;
          if (block.blockTime !== null && block.blockTime < cutoffUnixTime) return [];
          return transfersInBlock(slot, block, trackedMints);
        }),
      );
      const scanned = perBlock.filter((events) => events !== null);
      blocksScanned += scanned.length;
      eventsWritten += await upsertTransferEvents(pool, scanned.flat());
      // Only after the chunk's transfers are committed.
      await save(chunk[chunk.length - 1]! + 1, 'running');
    }
    next = windowEnd + 1;
    await save(next, 'running');
  }

  await save(next, 'done');
  return { rangeStart, rangeEnd, blocksScanned, eventsWritten, skipped: false };
}

export interface RunBlockScanResult {
  summaries: PromiseSettledResult<ScanRangeSummary>[];
  failures: number;
}

/** Runs one scanSlotRange() per shard, concurrently. */
export async function runBlockScan(
  pool: DbPool,
  rpc: BlockScanRpc,
  ranges: Array<[number, number]>,
  opts: Omit<ScanRangeOptions, 'rangeStart' | 'rangeEnd'>,
): Promise<RunBlockScanResult> {
  const summaries = await Promise.allSettled(
    ranges.map(([rangeStart, rangeEnd]) => scanSlotRange(pool, rpc, { ...opts, rangeStart, rangeEnd })),
  );
  for (const [i, result] of summaries.entries()) {
    const [start, end] = ranges[i]!;
    if (result.status === 'rejected') console.error(`[${start}-${end}] block scan failed:`, result.reason);
    else console.log(`[${start}-${end}] ${result.value.skipped ? 'already done' : `done: ${result.value.blocksScanned} blocks, ${result.value.eventsWritten} transfer rows written`}`);
  }
  return { summaries, failures: summaries.filter((r) => r.status === 'rejected').length };
}

/**
 * The exact start of the scan window: the lowest slot from which every
 * produced block has a block time at or after `cutoffUnixTime`. Found by
 * binary search on `getBlockTime` (a few dozen calls), so the scan starts at
 * the cutoff instead of at a guess based on slot rate. (Mainnet ran at about
 * 4.4-4.7 slots/s on 2026-12-20, roughly 215 ms per slot, so a guess built on
 * the old ~400 ms figure would start the scan days late.) Skipped slots have
 * no block time; a probe that lands on one uses the next produced block's
 * time, which keeps the search monotonic. The result can itself be a skipped
 * slot. That is fine as a range start, because `getBlocks` never lists it.
 */
export async function findStartSlot(rpc: BlockScanRpc, tipSlot: number, cutoffUnixTime: number): Promise<number> {
  const timeAt = async (slot: number): Promise<number> => {
    for (let s = slot; s <= tipSlot; s++) {
      const t = await rpc.getBlockTime(s);
      if (t !== null) return t;
    }
    return Number.POSITIVE_INFINITY;
  };
  // Grow the lower bound until it is older than the cutoff (or reaches slot 0).
  let span = 1_000_000;
  let lo = Math.max(0, tipSlot - span);
  while (lo > 0 && (await timeAt(lo)) >= cutoffUnixTime) {
    span *= 2;
    lo = Math.max(0, tipSlot - span);
  }
  if ((await timeAt(lo)) >= cutoffUnixTime) return lo;
  // Invariant: timeAt(lo) < cutoff <= timeAt(hi).
  let hi = tipSlot + 1;
  while (hi - lo > 1) {
    const mid = Math.floor((lo + hi) / 2);
    if ((await timeAt(mid)) >= cutoffUnixTime) hi = mid;
    else lo = mid;
  }
  return hi;
}

/**
 * Real JSON-RPC client: rate-limited, retried with full jitter on 429/5xx and
 * transport errors. A skipped slot comes back as null. Any other RPC error is
 * permanent and not retried, except -32004 ("block not available"), which a
 * node can return transiently. `rpcUrl` is the endpoint without the API key;
 * it defaults to Helius mainnet and can point at devnet or a dedicated node.
 */
export const DEFAULT_RPC_URL = 'https://mainnet.helius-rpc.com';

export function createHeliusBlockScanRpc(
  apiKey: string,
  limiter: RateLimiter,
  fetchImpl: typeof fetch = fetch,
  retryOptions: Parameters<typeof withRetry>[1] = {},
  rpcUrl: string = DEFAULT_RPC_URL,
): BlockScanRpc {
  const call = async <T>(method: string, params: unknown[], nullOnSkipped = false): Promise<T | null> => {
    await limiter.acquire();
    return withRetry(async () => {
      const response = await fetchImpl(`${rpcUrl}/?api-key=${apiKey}`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
      });
      if (!response.ok) throw new HttpError(`${method} HTTP ${response.status}`, response.status);
      const body = (await response.json()) as { result?: T; error?: { code: number; message: string } };
      if (body.error) {
        if (nullOnSkipped && SKIPPED_SLOT_ERROR_CODES.has(body.error.code)) return null;
        const message = `${method} RPC error ${body.error.code}: ${body.error.message}`;
        if (body.error.code === -32004) throw new Error(message);
        throw new NonRetryableError(message);
      }
      if (body.result === undefined) throw new NonRetryableError(`${method}: empty result`);
      return body.result;
    }, retryOptions);
  };

  return {
    getSlot: async () => (await call<number>('getSlot', [{ commitment: 'finalized' }]))!,
    getBlockTime: (slot) => call<number>('getBlockTime', [slot], true),
    getBlocks: async (start, end) => (await call<number[]>('getBlocks', [start, end, { commitment: 'finalized' }]))!,
    getBlock: (slot) =>
      call<RawBlock>(
        'getBlock',
        [slot, { encoding: 'json', transactionDetails: 'full', rewards: false, maxSupportedTransactionVersion: 1, commitment: 'finalized' }],
        true,
      ),
  };
}

/** An explicit slot window from the environment, for closing a known gap. Returns null when neither variable is set. */
export function parseSlotWindow(env: Record<string, string | undefined>): { from: number; to: number } | null {
  const rawFrom = env.BLOCK_SCAN_FROM_SLOT;
  const rawTo = env.BLOCK_SCAN_TO_SLOT;
  if (rawFrom === undefined && rawTo === undefined) return null;
  const from = Number(rawFrom);
  const to = Number(rawTo);
  if (!Number.isSafeInteger(from) || !Number.isSafeInteger(to) || from < 0 || to < from) {
    throw new Error('BLOCK_SCAN_FROM_SLOT and BLOCK_SCAN_TO_SLOT must both be set, to whole numbers with FROM <= TO');
  }
  return { from, to };
}

export interface ScanPlan {
  ranges: Array<[number, number]>;
  /** Used only for ranges that have no saved progress yet. */
  cutoffUnixTime: number;
  mode: 'resume' | 'window' | 'lookback';
}

/**
 * Decides what to scan:
 *  - an explicit slot window (gap recovery), when one is given, with no time
 *    cutoff. The same window splits into the same ranges every time, so
 *    running it again resumes each range from its saved progress;
 *  - otherwise ranges a previous run left unfinished, exactly as it split
 *    them, so a restarted 30-day scan resumes instead of planning a new,
 *    slightly different one (its ranges depend on the tip when it started);
 *  - otherwise the last `days` days, ending at the current finalized slot.
 */
export async function planBlockScan(
  pool: DbPool,
  rpc: BlockScanRpc,
  opts: { shards: number; window: { from: number; to: number } | null; days?: number; now?: () => number },
): Promise<ScanPlan> {
  if (opts.window) return { ranges: splitRange(opts.window.from, opts.window.to, opts.shards), cutoffUnixTime: 0, mode: 'window' };
  const unfinished = await listUnfinishedBlockScanRanges(pool);
  if (unfinished.length > 0) return { ranges: unfinished, cutoffUnixTime: 0, mode: 'resume' };
  const now = opts.now ?? Date.now;
  const cutoffUnixTime = Math.floor(now() / 1000) - (opts.days ?? 30) * 86_400;
  const tip = await rpc.getSlot();
  const start = await findStartSlot(rpc, tip, cutoffUnixTime);
  return { ranges: splitRange(start, tip, opts.shards), cutoffUnixTime, mode: 'lookback' };
}

export { requireEnv };

/* v8 ignore start -- thin live-wiring adapter: reads real env vars, opens a
 * real Postgres pool, and calls Helius for real. Range selection, sharding,
 * resume, filtering and the RPC client are tested above with injected fakes. */
async function main(): Promise<void> {
  const apiKey = requireEnv('HELIUS_API_KEY');
  const shards = Number(process.env.BLOCK_SCAN_SHARDS ?? DEFAULT_SHARDS);
  const requestsPerSecond = Number(process.env.BLOCK_SCAN_RPS ?? 150);
  const pool = createPool();
  // One limiter shared by every shard, so the whole scan stays under the plan's rate limit.
  const rpc = createHeliusBlockScanRpc(apiKey, new RateLimiter(requestsPerSecond), fetch, {}, process.env.HELIUS_RPC_URL || DEFAULT_RPC_URL);
  const plan = await planBlockScan(pool, rpc, { shards, window: parseSlotWindow(process.env) });
  console.log(`block scan (${plan.mode}): ${plan.ranges.length} range(s), slots ${plan.ranges[0]![0]} to ${plan.ranges.at(-1)![1]}`);
  const { failures } = await runBlockScan(pool, rpc, plan.ranges, {
    cutoffUnixTime: plan.cutoffUnixTime,
    trackedMints: new Set(Object.values(resolveTrackedMints(process.env))),
  });
  await pool.end();
  if (failures > 0) process.exitCode = 1;
}

// Runs only when this file is the script Node was started with, never on import.
if (isEntrypoint(import.meta.url)) {
  if (process.env.RUN_LIVE === 'true') {
    main().catch((err) => {
      console.error(err);
      process.exit(1);
    });
  } else {
    console.log('block-scan-worker: nothing started. Set RUN_LIVE=true to run it.');
  }
}
/* v8 ignore stop */
