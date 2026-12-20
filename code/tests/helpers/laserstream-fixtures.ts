// Builds fake `helius-laserstream` SubscribeUpdate payloads shaped exactly
// like what fromLaserstreamUpdate()/onBlockMeta() in src/decode.ts and
// src/streaming-consumer.ts read, so tests exercise the real adapter code
// instead of hand-rolled NormalizedTransaction objects for this path.
//
// `SubscribeUpdate`'s real type is generated from protobufjs + a napi
// decoder and is awkward to construct field-by-field with full type safety;
// this module builds the plain JS shape the adapter actually reads at
// runtime and casts once, at this one boundary, rather than scattering casts
// across every test.
import bs58 from 'bs58';
import type { SubscribeUpdate } from 'helius-laserstream';

export interface FakeInstruction {
  programIdIndex: number;
  accounts: number[];
  data: Uint8Array;
}

export interface FakeTokenBalance {
  accountIndex: number;
  mint: string;
  owner?: string | null;
  decimals: number;
}

export interface MakeStreamTxOptions {
  slot: bigint;
  signature: Uint8Array;
  accountKeys: string[];
  loadedWritable?: string[];
  loadedReadonly?: string[];
  instructions: FakeInstruction[];
  innerInstructions?: Array<{ index: number; instructions: FakeInstruction[] }>;
  preTokenBalances?: FakeTokenBalance[];
  postTokenBalances?: FakeTokenBalance[];
  /** null/undefined = the transaction succeeded. Anything else = meta.err is set (failed). */
  err?: unknown;
}

function toRawInstruction(ix: FakeInstruction) {
  return {
    programIdIndex: ix.programIdIndex,
    accounts: Uint8Array.from(ix.accounts),
    data: ix.data,
  };
}

function toRawBalance(b: FakeTokenBalance) {
  return {
    accountIndex: b.accountIndex,
    mint: b.mint,
    owner: b.owner ?? null,
    uiTokenAmount: { decimals: b.decimals },
  };
}

export function makeStreamTransactionUpdate(opts: MakeStreamTxOptions): SubscribeUpdate {
  const raw = {
    transaction: {
      slot: opts.slot.toString(),
      transaction: {
        signature: opts.signature,
        transaction: {
          message: {
            accountKeys: opts.accountKeys.map((k) => bs58.decode(k)),
            instructions: opts.instructions.map(toRawInstruction),
          },
        },
        meta: {
          err: opts.err ?? null,
          loadedWritableAddresses: (opts.loadedWritable ?? []).map((k) => bs58.decode(k)),
          loadedReadonlyAddresses: (opts.loadedReadonly ?? []).map((k) => bs58.decode(k)),
          innerInstructions: (opts.innerInstructions ?? []).map((group) => ({
            index: group.index,
            instructions: group.instructions.map(toRawInstruction),
          })),
          preTokenBalances: (opts.preTokenBalances ?? []).map(toRawBalance),
          postTokenBalances: (opts.postTokenBalances ?? []).map(toRawBalance),
        },
      },
    },
  };
  return raw as unknown as SubscribeUpdate;
}

export function makeBlockMetaUpdate(slot: bigint, blockTimeUnixSeconds: number): SubscribeUpdate {
  const raw = {
    blockMeta: {
      slot: slot.toString(),
      blockTime: { timestamp: blockTimeUnixSeconds.toString() },
    },
  };
  return raw as unknown as SubscribeUpdate;
}

/** A blockMeta update with no blockTime field -- onBlockMeta must no-op, not throw. */
export function makeBlockMetaUpdateWithoutTimestamp(slot: bigint): SubscribeUpdate {
  const raw = { blockMeta: { slot: slot.toString() } };
  return raw as unknown as SubscribeUpdate;
}
