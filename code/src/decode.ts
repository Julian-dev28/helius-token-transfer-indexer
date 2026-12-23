import bs58 from 'bs58';
import type { SubscribeUpdateTransaction } from 'helius-laserstream';
import {
  IX_BATCH,
  IX_TRANSFER,
  IX_TRANSFER_CHECKED,
  TOKEN_PROGRAM_ID,
  TOKEN_PROGRAM_IDS,
} from './constants.js';
import type {
  IngestSource,
  NormalizedInstruction,
  NormalizedTokenBalance,
  NormalizedTransaction,
  TokenTransferEvent,
} from './types.js';

/**
 * Loose shape of one decoded LaserStream TokenBalance entry. All fields are
 * optional because the SDK decodes protobuf `ITokenBalance` into this same
 * loose optionality -- we only read what we need and never assume presence.
 */
interface DecodedTokenBalance {
  accountIndex?: number | null;
  mint?: string | null;
  owner?: string | null;
  uiTokenAmount?: { decimals?: number | null } | null;
}

/** Exported for direct/property-based testing of the little-endian u64 boundary (0, max u64, no float precision loss). */
export function readUInt64LE(data: Uint8Array, offset: number): bigint {
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  return view.getBigUint64(offset, true);
}

/**
 * Walks every top-level and inner Transfer / TransferChecked instruction in
 * a transaction and turns it into one TokenTransferEvent per instruction.
 *
 * Why instruction-level and not a single pre/post balance diff per account:
 * balance diffing only gives the *net* change per token account for the
 * whole transaction, which collapses a multi-hop swap (debit then credit of
 * the same account, or two separate transfers of the same mint) into one
 * row and loses the per-instruction idempotency key the design doc commits
 * to. Decoding each instruction keeps every individual transfer, and
 * (signature, instructionPath) is unique and stable across replays.
 *
 * The one thing instruction data alone can't tell you is the mint for a
 * legacy `Transfer` (opcode 3) -- that instruction doesn't carry a mint
 * account, unlike `TransferChecked`. We recover it by matching the source
 * account's index against this transaction's own pre/post token balance
 * snapshots, which always carry the mint.
 */
export function extractTokenTransfers(
  tx: NormalizedTransaction,
  source: IngestSource,
): TokenTransferEvent[] {
  if (tx.failed) return [];

  const balanceByIndex = new Map<number, NormalizedTokenBalance>();
  // Post-balances win when an index appears in both (an account that still
  // exists after the tx); pre-balances cover an account closed during the
  // tx (e.g. closeAccount right after draining it).
  for (const b of tx.preTokenBalances) balanceByIndex.set(b.accountIndex, b);
  for (const b of tx.postTokenBalances) balanceByIndex.set(b.accountIndex, b);

  const events: TokenTransferEvent[] = [];

  const visit = (ix: NormalizedInstruction, path: string, inBatch = false) => {
    const programId = tx.accountKeys[ix.programIdIndex];
    if (!programId || !TOKEN_PROGRAM_IDS.has(programId)) return;
    if (ix.data.length === 0) return;

    const discriminator = ix.data[0];

    if (discriminator === IX_BATCH && programId === TOKEN_PROGRAM_ID) {
      // Batches don't nest. A batch inside a batch is treated as malformed.
      if (inBatch) return;
      const inner = parseBatch(ix);
      // A batch that doesn't parse cleanly end to end is skipped whole,
      // rather than half-decoded: a partial read would misattribute accounts.
      if (!inner) return;
      // Path "1.0/2" = the 3rd instruction inside the batch at "1.0". Stable
      // across replays, so it keeps (signature, instruction_path) unique.
      inner.forEach((innerIx, k) => visit(innerIx, `${path}/${k}`, true));
      return;
    }
    if (discriminator === IX_TRANSFER && ix.accountIndexes.length >= 3) {
      // Malformed/truncated instruction data: discriminator + u64 amount
      // needs at least 9 bytes. Without this guard, a corrupted or
      // short-data instruction throws a RangeError out of DataView and
      // takes the whole consumer down with it -- skip it instead, the same
      // way a too-short accountIndexes list is already skipped above.
      if (ix.data.length < 9) return;
      const [sourceIdx, destIdx, authorityIdx] = ix.accountIndexes;
      const sourceAccount = tx.accountKeys[sourceIdx!];
      const destAccount = tx.accountKeys[destIdx!];
      if (!sourceAccount || !destAccount) return;
      const bal = balanceByIndex.get(sourceIdx!) ?? balanceByIndex.get(destIdx!);
      events.push({
        signature: tx.signature,
        instructionPath: path,
        slot: tx.slot,
        blockTime: tx.blockTime,
        mint: bal?.mint ?? null,
        sourceTokenAccount: sourceAccount,
        destinationTokenAccount: destAccount,
        authority: authorityIdx !== undefined ? (tx.accountKeys[authorityIdx] ?? null) : null,
        amountRaw: readUInt64LE(ix.data, 1),
        decimals: bal?.decimals ?? null,
        tokenProgram: programId,
        isTransferChecked: false,
        source,
      });
      return;
    }

    if (discriminator === IX_TRANSFER_CHECKED && ix.accountIndexes.length >= 4) {
      // Same malformed-data guard as Transfer above; TransferChecked's
      // decimals byte (index 9) is read conditionally below and is allowed
      // to be absent, but the 8-byte amount at offset 1 is not optional.
      if (ix.data.length < 9) return;
      const [sourceIdx, mintIdx, destIdx, authorityIdx] = ix.accountIndexes;
      const sourceAccount = tx.accountKeys[sourceIdx!];
      const mint = tx.accountKeys[mintIdx!];
      const destAccount = tx.accountKeys[destIdx!];
      if (!sourceAccount || !mint || !destAccount) return;
      events.push({
        signature: tx.signature,
        instructionPath: path,
        slot: tx.slot,
        blockTime: tx.blockTime,
        mint,
        sourceTokenAccount: sourceAccount,
        destinationTokenAccount: destAccount,
        authority: authorityIdx !== undefined ? (tx.accountKeys[authorityIdx] ?? null) : null,
        amountRaw: readUInt64LE(ix.data, 1),
        decimals: ix.data.length > 9 ? ix.data[9]! : (balanceByIndex.get(sourceIdx!)?.decimals ?? null),
        tokenProgram: programId,
        isTransferChecked: true,
        source,
      });
    }
  };

  tx.topLevelInstructions.forEach((ix, i) => visit(ix, String(i)));
  for (const [outerIdx, innerIxs] of tx.innerInstructions) {
    innerIxs.forEach((ix, j) => visit(ix, `${outerIdx}.${j}`));
  }

  resolveMintsFromOtherTransfers(events);
  return events;
}

/**
 * A token account that is created and closed inside one transaction exists
 * neither before nor after it, so it has no token-balance entry, and a plain
 * `Transfer` between two such accounts cannot get its mint from the balances.
 * A token account holds exactly one mint, though, so any other transfer in
 * the same transaction that touches the same account settles it. Repeats
 * until nothing new is learned, since one resolved transfer can settle the
 * next. A transfer no other transfer can explain keeps a null mint.
 */
function resolveMintsFromOtherTransfers(events: TokenTransferEvent[]): void {
  if (!events.some((e) => e.mint === null)) return;
  const known = new Map<string, { mint: string; decimals: number | null }>();
  let learned = true;
  while (learned) {
    learned = false;
    for (const e of events) {
      if (e.mint !== null) {
        for (const account of [e.sourceTokenAccount, e.destinationTokenAccount]) {
          if (!known.has(account)) {
            known.set(account, { mint: e.mint, decimals: e.decimals });
            learned = true;
          }
        }
        continue;
      }
      const hit = known.get(e.sourceTokenAccount) ?? known.get(e.destinationTokenAccount);
      if (hit) {
        e.mint = hit.mint;
        e.decimals = e.decimals ?? hit.decimals;
        learned = true;
      }
    }
  }
}

/**
 * Splits a p-token Batch instruction into its inner instructions, following
 * the token program's own `process_batch` (see IX_BATCH in constants.ts).
 * Returns null for a batch the program itself rejects: no inner instruction,
 * a truncated header, zero-length inner data, or data or accounts running
 * past the end. Accounts left over after the last inner instruction are
 * ignored, as the program ignores them. Exported for direct testing.
 */
export function parseBatch(ix: NormalizedInstruction): NormalizedInstruction[] | null {
  const out: NormalizedInstruction[] = [];
  let offset = 1;
  let accountOffset = 0;
  do {
    if (offset + 2 > ix.data.length) return null;
    const accountCount = ix.data[offset]!;
    const dataLen = ix.data[offset + 1]!;
    const start = offset + 2;
    const end = start + dataLen;
    if (dataLen === 0 || end > ix.data.length) return null;
    if (accountOffset + accountCount > ix.accountIndexes.length) return null;
    out.push({
      programIdIndex: ix.programIdIndex,
      accountIndexes: ix.accountIndexes.slice(accountOffset, accountOffset + accountCount),
      data: ix.data.subarray(start, end),
    });
    offset = end;
    accountOffset += accountCount;
  } while (offset < ix.data.length);
  return out;
}

/**
 * Keeps only transfers of tracked mints. A matched transaction usually moves
 * other tokens too (the other leg of a swap), and a transfer whose mint could
 * not be resolved cannot be attributed to a tracked mint. Every write path
 * applies this, so the table holds the same rows for a transaction whichever
 * worker wrote it.
 */
export function onlyTrackedMints(events: TokenTransferEvent[], trackedMints: Set<string>): TokenTransferEvent[] {
  return events.filter((e) => e.mint !== null && trackedMints.has(e.mint));
}

/** Resolves the mints this transaction's accountInclude/matchMints filter actually matched on, for logging and as a sanity check against TRACKED_MINTS. */
export function mintsTouched(tx: NormalizedTransaction): Set<string> {
  const mints = new Set<string>();
  for (const b of tx.preTokenBalances) mints.add(b.mint);
  for (const b of tx.postTokenBalances) mints.add(b.mint);
  return mints;
}

// ---------------------------------------------------------------------------
// Adapter: decoded LaserStream protobuf update -> NormalizedTransaction
// ---------------------------------------------------------------------------

function toCompactIndexes(accounts: Uint8Array): number[] {
  // Instruction account lists are wire-encoded as one byte per index, so a
  // plain array spread gives us the index list directly.
  return Array.from(accounts);
}

export function fromLaserstreamUpdate(
  update: SubscribeUpdateTransaction,
  blockTimeBySlot: Map<string, Date>,
): NormalizedTransaction | null {
  const info = update.transaction;
  if (!info || !info.transaction || !info.meta) return null;

  const signature = bs58.encode(info.signature as Uint8Array);
  const message = info.transaction.message;
  if (!message || !message.accountKeys) return null;

  const staticKeys = message.accountKeys.map((k) => bs58.encode(k));
  const loadedWritable = (info.meta.loadedWritableAddresses ?? []).map((k) => bs58.encode(k));
  const loadedReadonly = (info.meta.loadedReadonlyAddresses ?? []).map((k) => bs58.encode(k));
  const accountKeys = [...staticKeys, ...loadedWritable, ...loadedReadonly];

  const topLevelInstructions: NormalizedInstruction[] = (message.instructions ?? []).map((ix) => ({
    programIdIndex: ix.programIdIndex ?? -1,
    accountIndexes: toCompactIndexes((ix.accounts as Uint8Array) ?? new Uint8Array()),
    data: (ix.data as Uint8Array) ?? new Uint8Array(),
  }));

  const innerInstructions = new Map<number, NormalizedInstruction[]>();
  for (const group of info.meta.innerInstructions ?? []) {
    if (group.index === null || group.index === undefined) continue;
    innerInstructions.set(
      group.index,
      (group.instructions ?? []).map((ix) => ({
        programIdIndex: ix.programIdIndex ?? -1,
        accountIndexes: toCompactIndexes((ix.accounts as Uint8Array) ?? new Uint8Array()),
        data: (ix.data as Uint8Array) ?? new Uint8Array(),
      })),
    );
  }

  const toBalance = (b: DecodedTokenBalance): NormalizedTokenBalance => ({
    accountIndex: b.accountIndex ?? -1,
    mint: b.mint ?? '',
    owner: b.owner ?? null,
    decimals: b.uiTokenAmount?.decimals !== null && b.uiTokenAmount?.decimals !== undefined ? Number(b.uiTokenAmount.decimals) : 0,
  });

  const slotStr = update.slot;
  const slot = slotStr !== undefined && slotStr !== null ? BigInt(slotStr) : -1n;

  return {
    signature,
    slot,
    blockTime: blockTimeBySlot.get(slotStr ?? '') ?? null,
    accountKeys,
    topLevelInstructions,
    innerInstructions,
    preTokenBalances: (info.meta.preTokenBalances ?? []).map(toBalance),
    postTokenBalances: (info.meta.postTokenBalances ?? []).map(toBalance),
    failed: info.meta.err !== null && info.meta.err !== undefined,
  };
}

// ---------------------------------------------------------------------------
// Adapter: Helius getTransactionsForAddress (full mode) -> NormalizedTransaction
// ---------------------------------------------------------------------------

/**
 * Shape of one entry in getTransactionsForAddress's `data` array when
 * transactionDetails="full" and encoding="json". Helius documents this item
 * as getTransaction-shaped: `{slot, transactionIndex, blockTime,
 * transaction: {signatures, message}, meta}`, with no top-level `signature`
 * (that field exists only in "signatures" mode). Only the fields this
 * indexer reads are declared -- the real response carries more.
 *
 * Instruction `data` in Solana's `json` encoding is a base58 string, so the
 * adapter below decodes it with bs58. Helius's docs don't restate this, so
 * it's worth confirming against one real response before relying on it.
 */
export interface HeliusFullTransactionEntry {
  slot: number;
  transactionIndex?: number;
  blockTime: number | null;
  transaction: {
    signatures: string[];
    message: {
      accountKeys: string[];
      instructions: Array<{ programIdIndex: number; accounts: number[]; data: string }>;
    };
  };
  meta: {
    err: unknown;
    innerInstructions?: Array<{ index: number; instructions: Array<{ programIdIndex: number; accounts: number[]; data: string }> }>;
    preTokenBalances?: Array<{ accountIndex: number; mint: string; owner?: string; uiTokenAmount: { decimals: number } }>;
    postTokenBalances?: Array<{ accountIndex: number; mint: string; owner?: string; uiTokenAmount: { decimals: number } }>;
    loadedAddresses?: { writable: string[]; readonly: string[] };
  } | null;
}

export function fromHeliusFullEntry(entry: HeliusFullTransactionEntry): NormalizedTransaction | null {
  const msg = entry.transaction?.message;
  const meta = entry.meta;
  const signature = entry.transaction?.signatures?.[0];
  if (!msg || !meta || !signature) return null;

  const accountKeys = [
    ...msg.accountKeys,
    ...(meta.loadedAddresses?.writable ?? []),
    ...(meta.loadedAddresses?.readonly ?? []),
  ];

  const decodeData = (base58: string) => bs58.decode(base58);

  const topLevelInstructions: NormalizedInstruction[] = msg.instructions.map((ix) => ({
    programIdIndex: ix.programIdIndex,
    accountIndexes: ix.accounts,
    data: decodeData(ix.data),
  }));

  const innerInstructions = new Map<number, NormalizedInstruction[]>();
  for (const group of meta.innerInstructions ?? []) {
    innerInstructions.set(
      group.index,
      group.instructions.map((ix) => ({
        programIdIndex: ix.programIdIndex,
        accountIndexes: ix.accounts,
        data: decodeData(ix.data),
      })),
    );
  }

  const toBalance = (b: { accountIndex: number; mint: string; owner?: string; uiTokenAmount: { decimals: number } }): NormalizedTokenBalance => ({
    accountIndex: b.accountIndex,
    mint: b.mint,
    owner: b.owner ?? null,
    decimals: b.uiTokenAmount.decimals,
  });

  return {
    signature,
    slot: BigInt(entry.slot),
    blockTime: entry.blockTime !== null ? new Date(entry.blockTime * 1000) : null,
    accountKeys,
    topLevelInstructions,
    innerInstructions,
    preTokenBalances: (meta.preTokenBalances ?? []).map(toBalance),
    postTokenBalances: (meta.postTokenBalances ?? []).map(toBalance),
    failed: meta.err !== null && meta.err !== undefined,
  };
}
