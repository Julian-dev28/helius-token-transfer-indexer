// Contract test: runs the real getTransactionsForAddress adapter against
// responses captured from Helius mainnet (USDC mint, transactionDetails=full,
// encoding=json, maxSupportedTransactionVersion=1), not hand-built fakes.
// See tests/fixtures/live/README.md for how and when they were captured.
//
// The strongest check here is the balance oracle: for every successful
// transaction that neither mints nor burns USDC, the net USDC flow the
// decoder reports for each token account must equal that account's
// post-minus-pre token balance, as recorded by the chain itself in meta.
import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { extractTokenTransfers, fromHeliusFullEntry, type HeliusFullTransactionEntry } from '../../src/decode.js';
import { TRACKED_MINTS } from '../../src/constants.js';

const USDC = TRACKED_MINTS.USDC!;
const DIR = join(import.meta.dirname, '..', 'fixtures', 'live');

interface RawBalance { accountIndex: number; mint: string; uiTokenAmount: { amount: string } }
type RawEntry = HeliusFullTransactionEntry & {
  version: 'legacy' | number;
  meta: (HeliusFullTransactionEntry['meta'] & { preTokenBalances?: RawBalance[]; postTokenBalances?: RawBalance[] }) | null;
};

const files = readdirSync(DIR).filter((f) => f.startsWith('helius-mainnet-usdc-page') && f.endsWith('.json')).sort();
const entries: RawEntry[] = files.flatMap(
  (f) => (JSON.parse(readFileSync(join(DIR, f), 'utf8')) as { result: { data: RawEntry[] } }).result.data,
);

function usdcBalanceDeltas(entry: RawEntry, accountKeys: string[]): Map<string, bigint> {
  const deltas = new Map<string, bigint>();
  const add = (list: RawBalance[] | undefined, sign: bigint) => {
    for (const b of list ?? []) {
      if (b.mint !== USDC) continue;
      const key = accountKeys[b.accountIndex]!;
      deltas.set(key, (deltas.get(key) ?? 0n) + sign * BigInt(b.uiTokenAmount.amount));
    }
  };
  add(entry.meta!.preTokenBalances, -1n);
  add(entry.meta!.postTokenBalances, 1n);
  return deltas;
}

describe('getTransactionsForAddress adapter vs captured Helius mainnet responses', () => {
  it('has captured data to run against, covering legacy, v0 and v1 transactions', () => {
    expect(entries.length).toBeGreaterThan(0);
    const versions = new Set(entries.map((e) => e.version));
    expect(versions).toEqual(new Set(['legacy', 0, 1]));
  });

  it('every real item has the documented shape: no top-level signature, signature in transaction.signatures[0]', () => {
    for (const e of entries) {
      expect('signature' in e).toBe(false);
      expect(typeof e.transaction.signatures[0]).toBe('string');
    }
  });

  it('every real item normalizes (none are dropped as malformed) and keeps its signature', () => {
    for (const e of entries) {
      const tx = fromHeliusFullEntry(e);
      expect(tx, e.transaction.signatures[0]).not.toBeNull();
      expect(tx!.signature).toBe(e.transaction.signatures[0]);
    }
  });

  it('decoded USDC transfers match the chain-recorded balance change of every USDC token account', () => {
    let checked = 0;
    let transfersSeen = 0;
    for (const e of entries) {
      if (e.meta!.err !== null && e.meta!.err !== undefined) continue;
      const tx = fromHeliusFullEntry(e)!;
      const deltas = usdcBalanceDeltas(e, tx.accountKeys);
      const supplyChange = [...deltas.values()].reduce((a, b) => a + b, 0n);
      if (supplyChange !== 0n) continue; // a mint or burn: balances legitimately don't net to zero

      const flow = new Map<string, bigint>();
      for (const ev of extractTokenTransfers(tx, 'backfill')) {
        if (ev.mint !== USDC) continue;
        transfersSeen++;
        flow.set(ev.sourceTokenAccount, (flow.get(ev.sourceTokenAccount) ?? 0n) - ev.amountRaw);
        flow.set(ev.destinationTokenAccount, (flow.get(ev.destinationTokenAccount) ?? 0n) + ev.amountRaw);
      }
      for (const account of new Set([...deltas.keys(), ...flow.keys()])) {
        expect(flow.get(account) ?? 0n, `${e.transaction.signatures[0]} ${account}`).toBe(deltas.get(account) ?? 0n);
      }
      checked++;
    }
    // Guard against a vacuous pass: the oracle must actually have exercised real transfers.
    expect(checked).toBeGreaterThan(0);
    expect(transfersSeen).toBeGreaterThan(0);
  });
});
