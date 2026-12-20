// Live smoke run of the real block-scan worker (compiled from src/) against
// Helius mainnet. Read-only on chain; writes only to an in-process Postgres.
// Run `npm run build` first. Cost: about 60 credits.
//
// 1. findStartSlot(): locate the 30-day cutoff slot and check its block time.
// 2. scanSlotRange() over the slots covered by the captured
//    getTransactionsForAddress pages, then compare what each path found.
import { readFileSync } from 'node:fs';
import { createHeliusBlockScanRpc, findStartSlot, scanSlotRange } from '../../dist/block-scan-worker.js';
import { extractTokenTransfers, fromHeliusFullEntry } from '../../dist/decode.js';
import { RateLimiter } from '../../dist/retry.js';
import { TRACKED_MINTS } from '../../dist/constants.js';
import { createPglitePool } from './_pglite-pool.mjs';

const USDC = TRACKED_MINTS.USDC;
const rpc = createHeliusBlockScanRpc(process.env.HELIUS_API_KEY, new RateLimiter(20));
let calls = 0;
const counted = { ...rpc, getBlockTime: (s) => (calls++, rpc.getBlockTime(s)) };

const tip = await rpc.getSlot();
const cutoff = Math.floor(Date.now() / 1000) - 30 * 86_400;
const start = await findStartSlot(counted, tip, cutoff);
const at = await rpc.getBlocks(start, start + 20);
const before = await rpc.getBlocks(start - 20, start - 1);
console.log(JSON.stringify({ step: 'findStartSlot', tip, startSlot: start, slotsToScan: tip - start + 1, getBlockTimeCalls: calls,
  firstBlockAtOrAfterCutoff: (await rpc.getBlockTime(at[0])) - cutoff, lastBlockBeforeCutoff: (await rpc.getBlockTime(before.at(-1))) - cutoff }));

const pages = [1, 2].flatMap((p) => JSON.parse(readFileSync(new URL(`../../tests/fixtures/live/helius-mainnet-usdc-page${p}.json`, import.meta.url))).result.data);
const slots = pages.map((e) => e.slot);
const from = Math.min(...slots) + 1, to = Math.max(...slots) - 1; // slots the two pages cover completely
const viaMintQuery = new Set();
for (const e of pages) {
  if (e.slot < from || e.slot > to) continue;
  const tx = fromHeliusFullEntry(e);
  if (tx && extractTokenTransfers(tx, 'backfill').some((ev) => ev.mint === USDC)) viaMintQuery.add(tx.signature);
}
const { pool } = await createPglitePool();
const t0 = Date.now();
const summary = await scanSlotRange(pool, rpc, { rangeStart: from, rangeEnd: to, cutoffUnixTime: 0, trackedMints: new Set([USDC]) });
const viaBlockScan = new Set((await pool.query('SELECT DISTINCT signature FROM token_transfers')).rows.map((r) => r.signature));
const rerun = await scanSlotRange(pool, rpc, { rangeStart: from, rangeEnd: to, cutoffUnixTime: 0, trackedMints: new Set([USDC]) });
console.log(JSON.stringify({ step: 'scanSlotRange', slots: `${from}-${to}`, blocksScanned: summary.blocksScanned, transferRows: summary.eventsWritten, seconds: (Date.now() - t0) / 1000,
  txsWithUsdcTransfers: { blockScan: viaBlockScan.size, mintQuery: viaMintQuery.size,
    inBoth: [...viaMintQuery].filter((s) => viaBlockScan.has(s)).length,
    onlyBlockScan: [...viaBlockScan].filter((s) => !viaMintQuery.has(s)).length,
    onlyMintQuery: [...viaMintQuery].filter((s) => !viaBlockScan.has(s)).length },
  rerunSkippedAsDone: rerun.skipped }));
