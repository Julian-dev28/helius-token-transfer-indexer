import { realpathSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import bs58 from 'bs58';

// Program IDs are well-known, stable constants (unchanged since the Token-2022
// program's 2022 launch). Mint addresses are not -- look-alike tokens with the
// same name/symbol exist on Solana, so every entry below must be checked
// against an official source (the issuer's own docs, or a reputable explorer)
// before it ships. See the per-mint notes on TRACKED_MINTS below for what
// each one was checked against.
export const TOKEN_PROGRAM_ID = 'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA';
export const TOKEN_2022_PROGRAM_ID = 'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb';

export const TOKEN_PROGRAM_IDS = new Set([TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID]);

// SPL Token / Token-2022 instruction discriminators (first byte of
// instruction data). Token-2022 reuses the same byte layout for these two
// instructions and only adds new instructions after byte 24 for extensions
// (transfer fees, transfer hooks, etc.). Those are out of scope here. For a
// mint with the TransferFeeConfig extension, the amount the recipient nets
// differs from the amount TransferChecked reports, and Token-2022's
// TransferCheckedWithFee instruction is not decoded. Neither tracked mint
// below is a Token-2022 mint.
export const IX_TRANSFER = 3;
export const IX_TRANSFER_CHECKED = 12;

// p-token `Batch` (SIMD-0266): one Token-program instruction that carries
// several token instructions, used by programs to save CPI overhead. Solana's
// p-token upgrade page says indexers must parse it. Layout, after the 255
// byte, repeated per inner instruction: [account_count u8][data_len u8]
// [data ...], with the inner instructions' accounts laid end to end in the
// outer instruction's account list. Source: `process_batch` in
// github.com/solana-program/token, pinocchio/program/src/processor/batch.rs
// (read 2026-12-22). It was first worked out from real mainnet transactions
// (2026-12-20), where each inner Transfer/TransferChecked decoded this way
// matched the chain-recorded balance change to the unit. Batches cannot
// nest, and only the original Token program (now p-token) has the
// instruction; Token-2022 does not.
export const IX_BATCH = 255;

// Major token mints this indexer tracks (checked 2026-12):
//   USDC: checked against Circle's own page,
//         https://developers.circle.com/stablecoins/usdc-contract-addresses
//   USDT: checked against Tether's own page,
//         https://tether.to/en/supported-protocols/ ("Solana Token via
//         Solana Blockchain ... use the USD₮ contract address")
export const TRACKED_MINTS: Record<string, string> = {
  USDC: 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v',
  USDT: 'Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB',
};

/**
 * The mints to index. Defaults to TRACKED_MINTS. Set the TRACKED_MINTS
 * environment variable to override, as comma-separated SYMBOL=mint pairs,
 * e.g. `USDC=EPjF...,PYUSD=2b1k...`. Each address must be a 32-byte base58
 * key. A typo fails at startup instead of silently indexing nothing.
 */
export function resolveTrackedMints(env: Record<string, string | undefined>): Record<string, string> {
  const raw = env.TRACKED_MINTS?.trim();
  if (!raw) return TRACKED_MINTS;
  const mints: Record<string, string> = {};
  for (const pair of raw.split(',')) {
    const [symbol, mint, ...rest] = pair.split('=').map((part) => part.trim());
    if (!symbol || !mint || rest.length > 0) throw new Error(`TRACKED_MINTS: expected SYMBOL=mint, got "${pair.trim()}"`);
    let bytes: Uint8Array;
    try {
      bytes = bs58.decode(mint);
    } catch {
      throw new Error(`TRACKED_MINTS: "${mint}" (${symbol}) is not base58`);
    }
    if (bytes.length !== 32) throw new Error(`TRACKED_MINTS: "${mint}" (${symbol}) is not a 32-byte address`);
    mints[symbol] = mint;
  }
  return mints;
}

/**
 * True when the module at `moduleUrl` is the script Node was started with,
 * and false when it was imported. Each worker checks this before it runs, so
 * importing a worker (from a test or a script) never starts it, whatever is
 * in the environment.
 */
export function isEntrypoint(moduleUrl: string, entryPath: string | undefined = process.argv[1]): boolean {
  if (!entryPath) return false;
  try {
    return pathToFileURL(realpathSync(entryPath)).href === moduleUrl;
  } catch {
    return false; // the entry path does not exist on disk (e.g. `node -e`)
  }
}

/** Reads a required environment variable, failing at startup with its name if it is unset. */
export function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`missing required env var ${name}`);
  return value;
}
