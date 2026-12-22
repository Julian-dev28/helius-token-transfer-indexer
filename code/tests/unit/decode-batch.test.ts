// p-token Batch (discriminator 255) decoding. See IX_BATCH in
// src/constants.ts. The first test uses the exact bytes of a batch observed
// on mainnet (tests/fixtures/live/), so the layout is pinned to real data.
// The accept/reject cases follow the token program's own `process_batch`.
import { describe, expect, it } from 'vitest';
import { extractTokenTransfers, parseBatch } from '../../src/decode.js';
import { IX_BATCH, TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID } from '../../src/constants.js';
import { balance, makeTx } from '../helpers/tx.js';
import { keyFromSeed } from '../helpers/keys.js';
import { encodeTransferCheckedData, encodeTransferData } from '../helpers/spl-ix.js';

const A = keyFromSeed(101);
const B = keyFromSeed(102);
const C = keyFromSeed(103);
const D = keyFromSeed(104);
const AUTH = keyFromSeed(105);
const MINT = keyFromSeed(106);

/** Builds Batch data: [255] then per inner ix [account_count][data_len][data]. */
function batchData(parts: Array<{ accounts: number; data: Uint8Array }>): Uint8Array {
  const bytes: number[] = [IX_BATCH];
  for (const p of parts) bytes.push(p.accounts, p.data.length, ...p.data);
  return Uint8Array.from(bytes);
}

describe('parseBatch', () => {
  it('splits the real mainnet batch bytes into the two Transfers they carry', () => {
    // Inner instruction "1.0" of mainnet tx 4THpeRaH...: two Transfers whose
    // amounts match the chain-recorded USDC and wSOL balance changes.
    const data = Uint8Array.from(Buffer.from('ff0309031479f80508000000030903fae1e53b49000000', 'hex'));
    const inner = parseBatch({ programIdIndex: 0, accountIndexes: [1, 2, 3, 4, 5, 3], data });
    expect(inner).not.toBeNull();
    expect(inner!.map((ix) => ix.accountIndexes)).toEqual([[1, 2, 3], [4, 5, 3]]);
    expect(inner!.map((ix) => Buffer.from(ix.data).readBigUInt64LE(1))).toEqual([34_459_908_372n, 314_537_533_946n]);
  });

  it('ignores accounts left over after the last inner instruction, as the program does', () => {
    const data = batchData([{ accounts: 3, data: encodeTransferData(1n) }]);
    const inner = parseBatch({ programIdIndex: 0, accountIndexes: [1, 2, 3, 4], data });
    expect(inner!.map((ix) => ix.accountIndexes)).toEqual([[1, 2, 3]]);
  });

  // Each of these is a batch the token program itself rejects.
  it.each([
    ['no inner instructions', Uint8Array.from([IX_BATCH]), []],
    ['a header cut off after account_count', Uint8Array.from([IX_BATCH, 3]), [1, 2, 3]],
    ['an inner instruction with zero-length data', Uint8Array.from([IX_BATCH, 3, 0]), [1, 2, 3]],
    ['data_len running past the end', Uint8Array.from([IX_BATCH, 3, 9, 3, 1]), [1, 2, 3]],
    ['account_count running past the account list', batchData([{ accounts: 4, data: encodeTransferData(1n) }]), [1, 2, 3]],
  ])('returns null for %s', (_label, data, accountIndexes) => {
    expect(parseBatch({ programIdIndex: 0, accountIndexes, data })).toBeNull();
  });
});

describe('extractTokenTransfers with a Batch instruction', () => {
  const keys = [TOKEN_PROGRAM_ID, A, B, AUTH, C, MINT, D, TOKEN_2022_PROGRAM_ID];

  it('emits one event per inner Transfer/TransferChecked, with a stable "outer/k" path', () => {
    const tx = makeTx({
      accountKeys: keys,
      topLevelInstructions: [{
        programIdIndex: 0,
        // inner 0: Transfer [A, B, AUTH]; inner 1: TransferChecked [C, MINT, D, AUTH]
        accountIndexes: [1, 2, 3, 4, 5, 6, 3],
        data: batchData([
          { accounts: 3, data: encodeTransferData(500n) },
          { accounts: 4, data: encodeTransferCheckedData(700n, 6) },
        ]),
      }],
      preTokenBalances: [balance(1, MINT, 6)],
    });
    const events = extractTokenTransfers(tx, 'stream');
    expect(events.map((e) => [e.instructionPath, e.sourceTokenAccount, e.destinationTokenAccount, e.amountRaw, e.isTransferChecked, e.mint])).toEqual([
      ['0/0', A, B, 500n, false, MINT],
      ['0/1', C, D, 700n, true, MINT],
    ]);
  });

  it('works for a batch issued as an inner (CPI) instruction', () => {
    const tx = makeTx({
      accountKeys: keys,
      innerInstructions: new Map([[2, [{ programIdIndex: 0, accountIndexes: [1, 2, 3], data: batchData([{ accounts: 3, data: encodeTransferData(9n) }]) }]]]),
    });
    expect(extractTokenTransfers(tx, 'backfill').map((e) => e.instructionPath)).toEqual(['2.0/0']);
  });

  it('decodes a batch that was passed more accounts than its inner instructions use', () => {
    const tx = makeTx({
      accountKeys: keys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3, 6], data: batchData([{ accounts: 3, data: encodeTransferData(42n) }]) }],
      preTokenBalances: [balance(1, MINT, 6)],
    });
    expect(extractTokenTransfers(tx, 'stream').map((e) => [e.instructionPath, e.sourceTokenAccount, e.destinationTokenAccount, e.amountRaw])).toEqual([
      ['0/0', A, B, 42n],
    ]);
  });

  it('skips a malformed batch whole instead of half-decoding it', () => {
    const data = Uint8Array.from([...batchData([{ accounts: 3, data: encodeTransferData(1n) }]), 3]); // trailing junk
    const tx = makeTx({ accountKeys: keys, topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3], data }] });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it('does not recurse into a batch nested inside a batch', () => {
    const nested = batchData([{ accounts: 3, data: encodeTransferData(1n) }]);
    const tx = makeTx({
      accountKeys: keys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3], data: batchData([{ accounts: 3, data: nested }]) }],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it('ignores discriminator 255 under Token-2022, which has no Batch instruction', () => {
    const tx = makeTx({
      accountKeys: keys,
      topLevelInstructions: [{ programIdIndex: 7, accountIndexes: [1, 2, 3], data: batchData([{ accounts: 3, data: encodeTransferData(1n) }]) }],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });
});
