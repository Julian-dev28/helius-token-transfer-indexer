// Shared shapes for both ingestion paths (live LaserStream and backfill).
// Both adapters in decode.ts normalize into NormalizedTransaction, then
// extractTokenTransfers() below is the single place that knows how to read a
// Transfer / TransferChecked instruction. One decoder, two producers.

export interface NormalizedInstruction {
  programIdIndex: number;
  accountIndexes: number[];
  data: Uint8Array;
}

export interface NormalizedTokenBalance {
  accountIndex: number;
  mint: string;
  owner: string | null;
  decimals: number;
}

export interface NormalizedTransaction {
  signature: string;
  slot: bigint;
  /** null for stream-sourced transactions unless a blockMeta join resolved it -- see streaming-consumer.ts. */
  blockTime: Date | null;
  /** Static account keys followed by loaded address-lookup-table keys (writable, then readonly) -- the same order `accountIndex` values in instructions and token balances assume. */
  accountKeys: string[];
  topLevelInstructions: NormalizedInstruction[];
  /** Keyed by the index of the top-level instruction that triggered them, matching Solana's own innerInstructions shape. */
  innerInstructions: Map<number, NormalizedInstruction[]>;
  preTokenBalances: NormalizedTokenBalance[];
  postTokenBalances: NormalizedTokenBalance[];
  /** true when the transaction landed but its instructions failed (meta.err set). Failed transfers moved no tokens and are skipped. */
  failed: boolean;
}

export type IngestSource = 'stream' | 'backfill';

export interface TokenTransferEvent {
  signature: string;
  /**
   * "2" for top-level instruction #2, "2.1" for inner instruction #1 under
   * it. Together with `signature` this is the idempotency key: Solana
   * guarantees a signature is unique once included in a block, and the
   * instruction path is unique within one transaction, so (signature,
   * instruction_path) never collides across two genuinely different
   * transfers, and a reprocessed transaction resolves to the exact same key
   * every time.
   */
  instructionPath: string;
  slot: bigint;
  blockTime: Date | null;
  mint: string | null;
  sourceTokenAccount: string;
  destinationTokenAccount: string;
  authority: string | null;
  amountRaw: bigint;
  decimals: number | null;
  tokenProgram: string;
  isTransferChecked: boolean;
  source: IngestSource;
}
