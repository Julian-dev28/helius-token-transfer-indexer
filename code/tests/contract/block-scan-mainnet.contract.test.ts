// Contract test: the block-scan backfill, run on two real mainnet blocks,
// against the getTransactionsForAddress results captured for the same slots.
// In these blocks the mint query missed 4 transactions that moved USDC
// (tests/fixtures/live/item3-result-*.json). The block scan must write
// transfers for all of them, and its USDC flows must match the chain's own
// recorded balance changes.
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { scanSlotRange, type BlockScanRpc, type RawBlock } from '../../src/block-scan-worker.js';
import { TRACKED_MINTS } from '../../src/constants.js';
import { createTestDb, type TestDb } from '../helpers/pglite-pool.js';

const USDC = TRACKED_MINTS.USDC!;
const DIR = join(import.meta.dirname, '..', 'fixtures', 'live');
const SLOTS = [483732190, 483732192];
const blocks = new Map<number, RawBlock>(
  SLOTS.map((slot) => [slot, (JSON.parse(readFileSync(join(DIR, `helius-mainnet-block-${slot}-usdc.json`), 'utf8')) as { result: RawBlock }).result]),
);
const missedByMintQuery = SLOTS.flatMap(
  (slot) =>
    (JSON.parse(readFileSync(join(DIR, `item3-result-${slot}.json`), 'utf8')) as { rows: Array<{ sig: string; inMintQuery: boolean }> }).rows
      .filter((r) => !r.inMintQuery)
      .map((r) => r.sig),
);
const rpc: BlockScanRpc = {
  getSlot: async () => Math.max(...SLOTS),
  getBlockTime: async (slot) => blocks.get(slot)?.blockTime ?? null,
  getBlocks: async (start, end) => SLOTS.filter((s) => s >= start && s <= end),
  getBlock: async (slot) => blocks.get(slot) ?? null,
};

describe('block-scan backfill on real mainnet blocks', () => {
  let db: TestDb;
  beforeEach(async () => {
    db = await createTestDb();
    await scanSlotRange(db.pool, rpc, { rangeStart: SLOTS[0]!, rangeEnd: SLOTS[1]!, cutoffUnixTime: 0, trackedMints: new Set([USDC]) });
  });
  afterEach(async () => {
    await db.close();
  });

  it('writes transfers for every transaction the mint query missed in these blocks', async () => {
    expect(missedByMintQuery).toHaveLength(4);
    const written = new Set((await db.pool.query<{ signature: string }>('SELECT DISTINCT signature FROM token_transfers')).rows.map((r) => r.signature));
    for (const sig of missedByMintQuery) expect(written.has(sig), sig).toBe(true);
  });

  it('net USDC flow per token account equals the chain-recorded balance change, for every successful USDC transaction', async () => {
    const rows = (await db.pool.query<{ signature: string; source_token_account: string; destination_token_account: string; amount_raw: string }>(
      'SELECT signature, source_token_account, destination_token_account, amount_raw FROM token_transfers',
    )).rows;
    let checked = 0;
    for (const block of blocks.values()) {
      for (const t of block.transactions) {
        if (t.meta!.err !== null && t.meta!.err !== undefined) continue;
        const sig = t.transaction.signatures[0]!;
        const keys = [...t.transaction.message.accountKeys, ...(t.meta!.loadedAddresses?.writable ?? []), ...(t.meta!.loadedAddresses?.readonly ?? [])];
        const delta = new Map<string, bigint>();
        for (const [list, sign] of [[t.meta!.preTokenBalances, -1n], [t.meta!.postTokenBalances, 1n]] as const) {
          for (const b of (list ?? []) as unknown as Array<{ accountIndex: number; mint: string; uiTokenAmount: { amount: string } }>) {
            if (b.mint === USDC) delta.set(keys[b.accountIndex]!, (delta.get(keys[b.accountIndex]!) ?? 0n) + sign * BigInt(b.uiTokenAmount.amount));
          }
        }
        if ([...delta.values()].reduce((a, b) => a + b, 0n) !== 0n) continue; // mint or burn
        const flow = new Map<string, bigint>();
        for (const r of rows.filter((x) => x.signature === sig)) {
          flow.set(r.source_token_account, (flow.get(r.source_token_account) ?? 0n) - BigInt(r.amount_raw));
          flow.set(r.destination_token_account, (flow.get(r.destination_token_account) ?? 0n) + BigInt(r.amount_raw));
        }
        for (const account of new Set([...delta.keys(), ...flow.keys()])) {
          expect(flow.get(account) ?? 0n, `${sig} ${account}`).toBe(delta.get(account) ?? 0n);
        }
        checked++;
      }
    }
    expect(checked).toBeGreaterThan(0);
  });
});
