import type {
  NormalizedInstruction,
  NormalizedTokenBalance,
  NormalizedTransaction,
} from '../../src/types.js';
import { signatureStringFromSeed } from './keys.js';

export interface MakeTxOptions {
  signature?: string;
  slot?: bigint;
  blockTime?: Date | null;
  accountKeys: string[];
  topLevelInstructions?: NormalizedInstruction[];
  innerInstructions?: Map<number, NormalizedInstruction[]>;
  preTokenBalances?: NormalizedTokenBalance[];
  postTokenBalances?: NormalizedTokenBalance[];
  failed?: boolean;
}

let nextSigSeed = 1;

/** Builds a NormalizedTransaction with sane defaults, so each test only spells out the fields it cares about. */
export function makeTx(opts: MakeTxOptions): NormalizedTransaction {
  return {
    signature: opts.signature ?? signatureStringFromSeed(nextSigSeed++),
    slot: opts.slot ?? 1n,
    blockTime: opts.blockTime ?? null,
    accountKeys: opts.accountKeys,
    topLevelInstructions: opts.topLevelInstructions ?? [],
    innerInstructions: opts.innerInstructions ?? new Map(),
    preTokenBalances: opts.preTokenBalances ?? [],
    postTokenBalances: opts.postTokenBalances ?? [],
    failed: opts.failed ?? false,
  };
}

export function balance(
  accountIndex: number,
  mint: string,
  decimals: number,
  owner: string | null = null,
): NormalizedTokenBalance {
  return { accountIndex, mint, owner, decimals };
}
