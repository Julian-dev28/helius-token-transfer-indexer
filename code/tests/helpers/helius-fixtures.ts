// Builds fake Helius getTransactionsForAddress (transactionDetails=full,
// encoding=json) entries, and fake paginated result pages for
// backfill-worker tests.
//
// The shape follows Helius's documented full-mode item, which is
// getTransaction-shaped: {slot, transactionIndex, blockTime,
// transaction: {signatures, message}, meta}, with no top-level `signature`.
// Instruction data is base58, as in Solana's `json` encoding. An earlier
// version of this fixture was shaped to match the adapter instead of the API,
// which let a wrong-shape adapter pass every test -- keep this file anchored
// to the docs, not to src/.
import type { HeliusFullTransactionEntry } from '../../src/decode.js';
import type { GetTransactionsForAddressResult } from '../../src/backfill-worker.js';
import bs58 from 'bs58';
import { signatureStringFromSeed } from './keys.js';

export interface FakeHeliusInstruction {
  programIdIndex: number;
  accounts: number[];
  data: Uint8Array;
}

export interface FakeHeliusBalance {
  accountIndex: number;
  mint: string;
  owner?: string;
  decimals: number;
}

export interface MakeHeliusEntryOptions {
  slot: number;
  blockTime: number | null;
  signature?: string;
  accountKeys: string[];
  instructions: FakeHeliusInstruction[];
  innerInstructions?: Array<{ index: number; instructions: FakeHeliusInstruction[] }>;
  preTokenBalances?: FakeHeliusBalance[];
  postTokenBalances?: FakeHeliusBalance[];
  loadedWritable?: string[];
  loadedReadonly?: string[];
  err?: unknown;
}

function toRawIx(ix: FakeHeliusInstruction) {
  return {
    programIdIndex: ix.programIdIndex,
    accounts: ix.accounts,
    data: bs58.encode(ix.data),
  };
}

function toRawBalance(b: FakeHeliusBalance) {
  return { accountIndex: b.accountIndex, mint: b.mint, owner: b.owner, uiTokenAmount: { decimals: b.decimals } };
}

let nextSeed = 1_000_000; // disjoint from tx.ts's seed space to avoid confusing collisions across suites

export function makeHeliusEntry(opts: MakeHeliusEntryOptions): HeliusFullTransactionEntry {
  return {
    slot: opts.slot,
    transactionIndex: 0,
    blockTime: opts.blockTime,
    transaction: {
      signatures: [opts.signature ?? signatureStringFromSeed(nextSeed++)],
      message: {
        accountKeys: opts.accountKeys,
        instructions: opts.instructions.map(toRawIx),
      },
    },
    meta: {
      err: opts.err ?? null,
      innerInstructions: (opts.innerInstructions ?? []).map((group) => ({
        index: group.index,
        instructions: group.instructions.map(toRawIx),
      })),
      preTokenBalances: (opts.preTokenBalances ?? []).map(toRawBalance),
      postTokenBalances: (opts.postTokenBalances ?? []).map(toRawBalance),
      loadedAddresses: { writable: opts.loadedWritable ?? [], readonly: opts.loadedReadonly ?? [] },
    },
  };
}

export function makePage(
  data: HeliusFullTransactionEntry[],
  paginationToken: string | null,
): GetTransactionsForAddressResult {
  return { data, paginationToken };
}
