import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it, vi } from 'vitest';
import bs58 from 'bs58';
import {
  isEntrypoint,
  IX_TRANSFER,
  IX_TRANSFER_CHECKED,
  TOKEN_2022_PROGRAM_ID,
  TOKEN_PROGRAM_ID,
  TOKEN_PROGRAM_IDS,
  TRACKED_MINTS,
  resolveTrackedMints,
} from '../../src/constants.js';

function isValidBase58PublicKey(address: string): boolean {
  let bytes: Uint8Array;
  try {
    bytes = bs58.decode(address);
  } catch {
    return false;
  }
  return bytes.length === 32;
}

describe('constants', () => {
  it.each([
    ['TOKEN_PROGRAM_ID', TOKEN_PROGRAM_ID],
    ['TOKEN_2022_PROGRAM_ID', TOKEN_2022_PROGRAM_ID],
  ])('%s is a valid base58 32-byte key', (_name, address) => {
    expect(isValidBase58PublicKey(address)).toBe(true);
  });

  it('TOKEN_PROGRAM_ID and TOKEN_2022_PROGRAM_ID are distinct', () => {
    expect(TOKEN_PROGRAM_ID).not.toBe(TOKEN_2022_PROGRAM_ID);
  });

  it('TOKEN_PROGRAM_IDS contains exactly both program ids', () => {
    expect(TOKEN_PROGRAM_IDS.size).toBe(2);
    expect(TOKEN_PROGRAM_IDS.has(TOKEN_PROGRAM_ID)).toBe(true);
    expect(TOKEN_PROGRAM_IDS.has(TOKEN_2022_PROGRAM_ID)).toBe(true);
  });

  it('every tracked mint address is a valid base58 32-byte key', () => {
    for (const [symbol, mint] of Object.entries(TRACKED_MINTS)) {
      expect.soft(isValidBase58PublicKey(mint), `${symbol} (${mint}) should be a valid 32-byte base58 key`).toBe(true);
    }
  });

  it('tracked mint addresses are unique', () => {
    const mints = Object.values(TRACKED_MINTS);
    expect(new Set(mints).size).toBe(mints.length);
  });

  it('TRACKED_MINTS is non-empty', () => {
    expect(Object.keys(TRACKED_MINTS).length).toBeGreaterThan(0);
  });

  it('discriminators match the documented SPL Token / Token-2022 opcodes', () => {
    expect(IX_TRANSFER).toBe(3);
    expect(IX_TRANSFER_CHECKED).toBe(12);
    expect(IX_TRANSFER).not.toBe(IX_TRANSFER_CHECKED);
  });

  it('a garbled address (not base58, or wrong length) is rejected by the validator used above', () => {
    expect(isValidBase58PublicKey('not-base58!!!')).toBe(false);
    expect(isValidBase58PublicKey(bs58.encode(new Uint8Array(31)))).toBe(false);
    expect(isValidBase58PublicKey(bs58.encode(new Uint8Array(33)))).toBe(false);
  });
});

describe('resolveTrackedMints', () => {
  const USDC = TRACKED_MINTS.USDC!;
  const USDT = TRACKED_MINTS.USDT!;

  it('defaults to TRACKED_MINTS when the variable is unset or blank', () => {
    expect(resolveTrackedMints({})).toBe(TRACKED_MINTS);
    expect(resolveTrackedMints({ TRACKED_MINTS: '  ' })).toBe(TRACKED_MINTS);
  });

  it('parses SYMBOL=mint pairs, tolerating spaces', () => {
    expect(resolveTrackedMints({ TRACKED_MINTS: `A=${USDC}, B = ${USDT}` })).toEqual({ A: USDC, B: USDT });
  });

  it.each([
    ['no "="', USDC, 'expected SYMBOL=mint'],
    ['empty symbol', `=${USDC}`, 'expected SYMBOL=mint'],
    ['empty mint', 'USDC=', 'expected SYMBOL=mint'],
    ['two "="', `USDC=${USDC}=x`, 'expected SYMBOL=mint'],
    ['a trailing comma', `USDC=${USDC},`, 'expected SYMBOL=mint'],
    ['a non-base58 character', `USDC=${USDC.slice(0, -1)}0`, 'is not base58'],
    ['a truncated address', `USDC=${USDC.slice(0, 20)}`, 'is not a 32-byte address'],
  ])('rejects %s', (_name, value, message) => {
    expect(() => resolveTrackedMints({ TRACKED_MINTS: value })).toThrow(message);
  });
});

describe('isEntrypoint', () => {
  const thisFile = fileURLToPath(import.meta.url);

  it('is true when the module is the script Node was started with', () => {
    expect(isEntrypoint(import.meta.url, thisFile)).toBe(true);
  });

  it('is false when a different script was started, i.e. the module was imported', () => {
    expect(isEntrypoint(import.meta.url, fileURLToPath(new URL('./db.test.ts', import.meta.url)))).toBe(false);
  });

  it('is false when there is no entry script, or its path does not exist', () => {
    expect(isEntrypoint(import.meta.url, '')).toBe(false);
    expect(isEntrypoint(import.meta.url, '/no/such/file.js')).toBe(false);
  });

  it('defaults to process.argv[1], so it is false under the test runner', () => {
    expect(isEntrypoint(import.meta.url)).toBe(false);
  });
});

describe('importing a worker never starts it', () => {
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  const workers: Array<[string, () => Promise<unknown>]> = [
    ['streaming-consumer', () => import('../../src/streaming-consumer.js')],
    ['block-scan-worker', () => import('../../src/block-scan-worker.js')],
    ['backfill-worker', () => import('../../src/backfill-worker.js')],
  ];

  it.each(workers)('%s stays idle on import even with RUN_LIVE=true and no credentials set', async (_name, load) => {
    vi.stubEnv('RUN_LIVE', 'true');
    vi.stubEnv('HELIUS_API_KEY', '');
    vi.stubEnv('DATABASE_URL', '');
    const exit = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never);
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    vi.resetModules();
    await load();
    // main() would fail on the missing env vars and exit; give it a tick to try.
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(exit).not.toHaveBeenCalled();
    expect(error).not.toHaveBeenCalled();
  });
});
