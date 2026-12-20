// Contract test: runs the real LaserStream adapter against updates captured
// from Helius LaserStream on devnet (devnet USDC mint, matchMints,
// blocksMeta, finalized), not hand-built fakes. See
// tests/fixtures/live/README.md. Same balance oracle as the mainnet test.
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import type { SubscribeUpdate } from 'helius-laserstream';
import { extractTokenTransfers, fromLaserstreamUpdate } from '../../src/decode.js';

const DIR = join(import.meta.dirname, '..', 'fixtures', 'live');
// Bytes were captured as Node Buffers ({type:'Buffer', data:[...]}); revive them to the exact bytes.
const revive = (_k: string, v: unknown) =>
  v && typeof v === 'object' && (v as { type?: string }).type === 'Buffer' && Array.isArray((v as { data?: unknown }).data)
    ? Uint8Array.from((v as { data: number[] }).data)
    : v;
const capture = JSON.parse(readFileSync(join(DIR, 'laserstream-devnet-usdc.json'), 'utf8'), revive) as { mint: string; updates: SubscribeUpdate[] };
const arrival = JSON.parse(readFileSync(join(DIR, 'laserstream-devnet-usdc-arrival-order.json'), 'utf8')) as Array<{ kind: 'tx' | 'blockMeta'; slot: string }>;

describe('LaserStream adapter vs captured devnet updates', () => {
  it('has captured transaction updates to run against', () => {
    expect(capture.updates.length).toBeGreaterThan(0);
  });

  it('every real update normalizes, with a 64-byte signature and the update slot', () => {
    for (const u of capture.updates) {
      const tx = fromLaserstreamUpdate(u.transaction!, new Map());
      expect(tx).not.toBeNull();
      expect(tx!.slot).toBe(BigInt(u.transaction!.slot!));
      expect(tx!.signature.length).toBeGreaterThanOrEqual(80); // base58 of 64 bytes is 86-88 chars
    }
  });

  it('decoded transfers of the mint match the chain-recorded token balance changes', () => {
    let checked = 0;
    let transfersSeen = 0;
    for (const u of capture.updates) {
      const tx = fromLaserstreamUpdate(u.transaction!, new Map())!;
      if (tx.failed) continue;
      const delta = new Map<string, bigint>();
      const meta = u.transaction!.transaction!.meta!;
      for (const [list, sign] of [[meta.preTokenBalances, -1n], [meta.postTokenBalances, 1n]] as const) {
        for (const b of list ?? []) {
          if (b.mint !== capture.mint) continue;
          const key = tx.accountKeys[b.accountIndex!]!;
          delta.set(key, (delta.get(key) ?? 0n) + sign * BigInt(b.uiTokenAmount!.amount!));
        }
      }
      if ([...delta.values()].reduce((a, b) => a + b, 0n) !== 0n) continue; // mint or burn
      const flow = new Map<string, bigint>();
      for (const ev of extractTokenTransfers(tx, 'stream')) {
        if (ev.mint !== capture.mint) continue;
        transfersSeen++;
        flow.set(ev.sourceTokenAccount, (flow.get(ev.sourceTokenAccount) ?? 0n) - ev.amountRaw);
        flow.set(ev.destinationTokenAccount, (flow.get(ev.destinationTokenAccount) ?? 0n) + ev.amountRaw);
      }
      for (const account of new Set([...delta.keys(), ...flow.keys()])) {
        expect(flow.get(account) ?? 0n, `${tx.signature} ${account}`).toBe(delta.get(account) ?? 0n);
      }
      checked++;
    }
    expect(checked).toBeGreaterThan(0);
    expect(transfersSeen).toBeGreaterThan(0);
  });

  it('records the observed fact the streaming consumer is built around: block meta arrives after its slot\'s transactions', () => {
    const txSlots = new Set(arrival.filter((o) => o.kind === 'tx').map((o) => o.slot));
    expect(txSlots.size).toBeGreaterThan(0);
    for (const slot of txSlots) {
      const firstTx = arrival.findIndex((o) => o.kind === 'tx' && o.slot === slot);
      const meta = arrival.findIndex((o) => o.kind === 'blockMeta' && o.slot === slot);
      expect(meta, `slot ${slot}`).toBeGreaterThan(firstTx);
    }
  });
});
