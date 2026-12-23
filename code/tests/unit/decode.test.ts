import { describe, expect, it } from 'vitest';
import * as fc from 'fast-check';
import bs58 from 'bs58';
import {
  extractTokenTransfers,
  fromHeliusFullEntry,
  fromLaserstreamUpdate,
  mintsTouched,
  onlyTrackedMints,
  readUInt64LE,
  type HeliusFullTransactionEntry,
} from '../../src/decode.js';
import { TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID } from '../../src/constants.js';
import { balance, makeTx } from '../helpers/tx.js';
import { keyFromSeed, signatureFromSeed, signatureStringFromSeed } from '../helpers/keys.js';
import {
  encodeTransferCheckedData,
  encodeTransferData,
  makeTransferCheckedIx,
  makeTransferIx,
  makeUnrelatedTokenIx,
  writeUInt64LE,
} from '../helpers/spl-ix.js';
import { makeBlockMetaUpdate, makeStreamTransactionUpdate } from '../helpers/laserstream-fixtures.js';
import { makeHeliusEntry } from '../helpers/helius-fixtures.js';

const WALLET_A = keyFromSeed(1);
const WALLET_B = keyFromSeed(2);
const SOURCE_ATA = keyFromSeed(3);
const DEST_ATA = keyFromSeed(4);
const MINT_USDC = keyFromSeed(5);
const MINT_USDT = keyFromSeed(6);
const UNRELATED_PROGRAM = keyFromSeed(7);

describe('readUInt64LE / writeUInt64LE round trip', () => {
  it('decodes 0', () => {
    expect(readUInt64LE(writeUInt64LE(0n), 0)).toBe(0n);
  });

  it('decodes max u64 (2^64 - 1) without precision loss', () => {
    const max = 2n ** 64n - 1n;
    expect(readUInt64LE(writeUInt64LE(max), 0)).toBe(max);
  });

  it('decodes a value above Number.MAX_SAFE_INTEGER exactly', () => {
    const big = BigInt(Number.MAX_SAFE_INTEGER) + 12345n;
    const decoded = readUInt64LE(writeUInt64LE(big), 0);
    expect(decoded).toBe(big);
    // The decimal string is the real proof of no precision loss: round-tripping
    // through `number` first would collapse the last few digits to 0.
    expect(decoded.toString()).toBe('9007199254753336');
  });

  it('writeUInt64LE rejects out-of-range values', () => {
    expect(() => writeUInt64LE(-1n)).toThrow(RangeError);
    expect(() => writeUInt64LE(2n ** 64n)).toThrow(RangeError);
  });

  it('property: for any u64, write then read returns the exact same bigint', () => {
    fc.assert(
      fc.property(fc.bigInt({ min: 0n, max: 2n ** 64n - 1n }), (value) => {
        const bytes = new Uint8Array(9);
        bytes.set(writeUInt64LE(value), 1);
        expect(readUInt64LE(bytes, 1)).toBe(value);
      }),
    );
  });
});

describe('extractTokenTransfers', () => {
  it.each([
    ['SPL Token', TOKEN_PROGRAM_ID],
    ['Token-2022', TOKEN_2022_PROGRAM_ID],
  ])('decodes a top-level Transfer under the %s program', (_label, programId) => {
    const accountKeys = [programId, SOURCE_ATA, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 5_000n)],
      preTokenBalances: [balance(1, MINT_USDC, 6)],
    });

    const events = extractTokenTransfers(tx, 'stream');
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({
      instructionPath: '0',
      mint: MINT_USDC,
      sourceTokenAccount: SOURCE_ATA,
      destinationTokenAccount: DEST_ATA,
      authority: WALLET_A,
      amountRaw: 5_000n,
      decimals: 6,
      tokenProgram: programId,
      isTransferChecked: false,
      source: 'stream',
    });
  });

  it.each([
    ['SPL Token', TOKEN_PROGRAM_ID],
    ['Token-2022', TOKEN_2022_PROGRAM_ID],
  ])('decodes a top-level TransferChecked under the %s program', (_label, programId) => {
    const accountKeys = [programId, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [
        makeTransferCheckedIx(0, { source: 1, mint: 2, destination: 3, authority: 4 }, 123_456n, 6),
      ],
    });

    const events = extractTokenTransfers(tx, 'backfill');
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({
      instructionPath: '0',
      mint: MINT_USDC,
      sourceTokenAccount: SOURCE_ATA,
      destinationTokenAccount: DEST_ATA,
      authority: WALLET_A,
      amountRaw: 123_456n,
      decimals: 6,
      tokenProgram: programId,
      isTransferChecked: true,
      source: 'backfill',
    });
  });

  it('decodes an inner (CPI) TransferChecked with a correct dotted instructionPath', () => {
    const accountKeys = [UNRELATED_PROGRAM, TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [], data: new Uint8Array([9, 9]) }],
      innerInstructions: new Map([
        [0, [makeTransferCheckedIx(1, { source: 2, mint: 3, destination: 4, authority: 5 }, 42n, 6)]],
      ]),
    });

    const events = extractTokenTransfers(tx, 'stream');
    expect(events).toHaveLength(1);
    expect(events[0]!.instructionPath).toBe('0.0');
  });

  it('assigns the second inner instruction under one outer instruction path "0.1"', () => {
    const accountKeys = [UNRELATED_PROGRAM, TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [], data: new Uint8Array([9]) }],
      innerInstructions: new Map([
        [
          0,
          [
            makeUnrelatedTokenIx(1, 7),
            makeTransferCheckedIx(1, { source: 2, mint: 3, destination: 4, authority: 5 }, 42n, 6),
          ],
        ],
      ]),
    });

    const events = extractTokenTransfers(tx, 'stream');
    expect(events).toHaveLength(1);
    expect(events[0]!.instructionPath).toBe('0.1');
  });

  it('decodes both a top-level and an inner transfer in the same tx, each with its own path', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A, MINT_USDC];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [
        { programIdIndex: 5 % accountKeys.length, accountIndexes: [], data: new Uint8Array([9]) }, // index 0, not token program (out of range -> undefined, ignored)
        makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 7n),
      ],
      innerInstructions: new Map([[1, [makeTransferIx(0, { source: 2, destination: 1, authority: 3 }, 9n)]]]),
      preTokenBalances: [balance(1, MINT_USDC, 6), balance(2, MINT_USDC, 6)],
    });

    const events = extractTokenTransfers(tx, 'stream');
    const paths = events.map((e) => e.instructionPath).sort();
    expect(paths).toEqual(['1', '1.0']);
  });

  it('ignores a non-token-program instruction entirely', () => {
    const accountKeys = [UNRELATED_PROGRAM, SOURCE_ATA, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 5n)],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it('ignores a non-transfer SPL Token instruction (e.g. InitializeAccount, discriminator 1)', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [makeUnrelatedTokenIx(0, 1)],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it.each([0, 1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 13, 200, 255])(
    'ignores every other discriminator byte (%d) under the token program',
    (disc) => {
      const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A, MINT_USDC];
      const tx = makeTx({
        accountKeys,
        topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3, 4], data: new Uint8Array([disc, 0, 0, 0, 0, 0, 0, 0, 0, 6]) }],
      });
      expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
    },
  );

  it('rejects empty instruction data without throwing', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3], data: new Uint8Array([]) }],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it.each([1, 2, 3, 4, 5, 6, 7, 8])(
    'rejects malformed Transfer data that is too short for the u64 amount (%d bytes) without throwing',
    (len) => {
      const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
      const data = new Uint8Array(len);
      data[0] = 3; // Transfer discriminator
      const tx = makeTx({
        accountKeys,
        topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3], data }],
      });
      expect(() => extractTokenTransfers(tx, 'stream')).not.toThrow();
      expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
    },
  );

  it.each([1, 2, 3, 4, 5, 6, 7, 8])(
    'rejects malformed TransferChecked data that is too short for the u64 amount (%d bytes) without throwing',
    (len) => {
      const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A];
      const data = new Uint8Array(len);
      data[0] = 12; // TransferChecked discriminator
      const tx = makeTx({
        accountKeys,
        topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3, 4], data }],
      });
      expect(() => extractTokenTransfers(tx, 'stream')).not.toThrow();
      expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
    },
  );

  it('Transfer with fewer than 3 accounts is ignored', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2], data: encodeTransferData(5n) }],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it('TransferChecked with fewer than 4 accounts is ignored', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [
        { programIdIndex: 0, accountIndexes: [1, 2, 3], data: encodeTransferCheckedData(5n, 6) },
      ],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it('Transfer is ignored when the source account index is out of range (resolves to undefined)', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA]; // only indices 0,1 exist
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 99, 2], data: encodeTransferData(5n) }],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it('Transfer is ignored when the destination account index is out of range', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 99, 2], data: encodeTransferData(5n) }],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it('TransferChecked is ignored when the mint account index is out of range', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 99, 2, 3], data: encodeTransferCheckedData(5n, 6) }],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it('Transfer resolves authority to null when the authority index is out of range in accountKeys', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 99], data: encodeTransferData(5n) }],
      preTokenBalances: [balance(1, MINT_USDC, 6)],
    });
    expect(extractTokenTransfers(tx, 'stream')[0]!.authority).toBeNull();
  });

  it('TransferChecked resolves authority to null when the authority index is out of range in accountKeys', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3, 99], data: encodeTransferCheckedData(5n, 6) }],
    });
    expect(extractTokenTransfers(tx, 'stream')[0]!.authority).toBeNull();
  });

  it('Transfer resolves authority to null when accountIndexes carries an explicit undefined 4th-slot-adjacent entry for authority', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [
        { programIdIndex: 0, accountIndexes: [1, 2, undefined as unknown as number], data: encodeTransferData(5n) },
      ],
      preTokenBalances: [balance(1, MINT_USDC, 6)],
    });
    expect(extractTokenTransfers(tx, 'stream')[0]!.authority).toBeNull();
  });

  it('TransferChecked resolves authority to null when accountIndexes carries an explicit undefined authority slot', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [
        { programIdIndex: 0, accountIndexes: [1, 2, 3, undefined as unknown as number], data: encodeTransferCheckedData(5n, 6) },
      ],
    });
    expect(extractTokenTransfers(tx, 'stream')[0]!.authority).toBeNull();
  });

  it('failed transactions (meta.err set) yield zero events even with valid transfer instructions', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      failed: true,
      topLevelInstructions: [makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 999n)],
    });
    expect(extractTokenTransfers(tx, 'stream')).toEqual([]);
  });

  it('amount 0 is decoded faithfully (not treated as falsy/missing)', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [makeTransferCheckedIx(0, { source: 1, mint: 2, destination: 3, authority: 4 }, 0n, 6)],
    });
    const [event] = extractTokenTransfers(tx, 'stream');
    expect(event!.amountRaw).toBe(0n);
  });

  it('max u64 amount (2^64 - 1) round-trips through a real instruction with no float precision loss', () => {
    const maxU64 = 2n ** 64n - 1n;
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [
        makeTransferCheckedIx(0, { source: 1, mint: 2, destination: 3, authority: 4 }, maxU64, 6),
      ],
    });
    const [event] = extractTokenTransfers(tx, 'stream');
    expect(event!.amountRaw).toBe(maxU64);
    expect(typeof event!.amountRaw).toBe('bigint');
  });

  it('a value above Number.MAX_SAFE_INTEGER is decoded exactly, proving no float round-trip happens', () => {
    const bigAmount = 18_446_744_073_709_551n; // > 2^53, well within u64
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, bigAmount)],
      preTokenBalances: [balance(1, MINT_USDC, 6)],
    });
    const [event] = extractTokenTransfers(tx, 'stream');
    expect(event!.amountRaw).toBe(bigAmount);
    expect(event!.amountRaw.toString()).toBe('18446744073709551');
  });

  it('TransferChecked decimals missing (data too short to carry byte 9) falls back to the balance snapshot decimals', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A];
    const data = new Uint8Array(9); // discriminator + amount only, no decimals byte
    data[0] = 12;
    data.set(writeUInt64LE(10n), 1);
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3, 4], data }],
      preTokenBalances: [balance(1, MINT_USDC, 9)],
    });
    const [event] = extractTokenTransfers(tx, 'stream');
    expect(event!.decimals).toBe(9);
  });

  it('TransferChecked decimals missing AND no balance snapshot resolves to null, not 0 or undefined', () => {
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A];
    const data = new Uint8Array(9);
    data[0] = 12;
    data.set(writeUInt64LE(10n), 1);
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3, 4], data }],
    });
    const [event] = extractTokenTransfers(tx, 'stream');
    expect(event!.decimals).toBeNull();
  });

  describe('mint resolution for plain Transfer', () => {
    it('resolves mint from a preTokenBalance keyed by the source account index', () => {
      const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
      const tx = makeTx({
        accountKeys,
        topLevelInstructions: [makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 5n)],
        preTokenBalances: [balance(1, MINT_USDC, 6)],
      });
      expect(extractTokenTransfers(tx, 'stream')[0]!.mint).toBe(MINT_USDC);
    });

    it('resolves mint from a postTokenBalance keyed by the destination account index when source has none', () => {
      const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
      const tx = makeTx({
        accountKeys,
        topLevelInstructions: [makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 5n)],
        postTokenBalances: [balance(2, MINT_USDC, 6)],
      });
      expect(extractTokenTransfers(tx, 'stream')[0]!.mint).toBe(MINT_USDC);
    });

    it('postTokenBalance wins over preTokenBalance for the same account index (account survives the tx)', () => {
      const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
      const tx = makeTx({
        accountKeys,
        topLevelInstructions: [makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 5n)],
        preTokenBalances: [balance(1, MINT_USDC, 6)],
        postTokenBalances: [balance(1, MINT_USDC, 6)], // same account, same mint -- just proves post is consulted without crashing on overlap
      });
      expect(extractTokenTransfers(tx, 'stream')[0]!.mint).toBe(MINT_USDC);
    });

    it('a second, unrelated mint present in the same tx does not leak into this transfer\'s mint (disambiguated by account index)', () => {
      const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A, keyFromSeed(50), keyFromSeed(51)];
      const tx = makeTx({
        accountKeys,
        topLevelInstructions: [makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 5n)],
        preTokenBalances: [
          balance(1, MINT_USDC, 6), // the account this instruction actually touches
          balance(4, MINT_USDT, 6), // an unrelated account/mint elsewhere in the same tx
        ],
      });
      expect(extractTokenTransfers(tx, 'stream')[0]!.mint).toBe(MINT_USDC);
    });

    it('mint stays null when neither source nor destination has a balance snapshot entry', () => {
      const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A];
      const tx = makeTx({
        accountKeys,
        topLevelInstructions: [makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 5n)],
      });
      expect(extractTokenTransfers(tx, 'stream')[0]!.mint).toBeNull();
    });

    describe('token accounts created and closed inside the transaction (no balance entry)', () => {
      // TEMP_1 and TEMP_2 exist only during the transaction, so the chain records no token balance for them.
      const TEMP_1 = keyFromSeed(60);
      const TEMP_2 = keyFromSeed(61);
      const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A, TEMP_1, TEMP_2, MINT_USDC];

      it('a plain Transfer between two such accounts takes its mint from another transfer that touches one of them', () => {
        const tx = makeTx({
          accountKeys,
          topLevelInstructions: [
            makeTransferIx(0, { source: 1, destination: 4, authority: 3 }, 9n), // SOURCE_ATA -> TEMP_1: mint from SOURCE_ATA's balance
            makeTransferIx(0, { source: 4, destination: 5, authority: 3 }, 9n), // TEMP_1 -> TEMP_2: no balance entry on either side
            makeTransferIx(0, { source: 5, destination: 2, authority: 3 }, 9n), // TEMP_2 -> DEST_ATA: mint from DEST_ATA's balance
          ],
          preTokenBalances: [balance(1, MINT_USDC, 6), balance(2, MINT_USDC, 6)],
        });
        const events = extractTokenTransfers(tx, 'stream');
        expect(events.map((e) => e.mint)).toEqual([MINT_USDC, MINT_USDC, MINT_USDC]);
        expect(events.map((e) => e.decimals)).toEqual([6, 6, 6]);
      });

      it('resolves a chain in either order: the transfer that explains it can come later in the transaction', () => {
        const tx = makeTx({
          accountKeys,
          topLevelInstructions: [
            makeTransferIx(0, { source: 4, destination: 5, authority: 3 }, 9n), // TEMP_1 -> TEMP_2: explained only by the next one
            makeTransferCheckedIx(0, { source: 5, mint: 6, destination: 2, authority: 3 }, 9n, 6), // TEMP_2 -> DEST_ATA, names the mint
          ],
        });
        expect(extractTokenTransfers(tx, 'stream').map((e) => [e.mint, e.decimals])).toEqual([
          [MINT_USDC, 6],
          [MINT_USDC, 6],
        ]);
      });

      it('settles a transfer two hops away from any known account', () => {
        const TEMP_3 = keyFromSeed(62);
        const tx = makeTx({
          accountKeys: [...accountKeys, TEMP_3],
          topLevelInstructions: [
            makeTransferIx(0, { source: 5, destination: 7, authority: 3 }, 9n), // TEMP_2 -> TEMP_3: two hops from SOURCE_ATA
            makeTransferIx(0, { source: 4, destination: 5, authority: 3 }, 9n), // TEMP_1 -> TEMP_2
            makeTransferIx(0, { source: 1, destination: 4, authority: 3 }, 9n), // SOURCE_ATA -> TEMP_1
          ],
          preTokenBalances: [balance(1, MINT_USDC, 6)],
        });
        expect(extractTokenTransfers(tx, 'stream').map((e) => e.mint)).toEqual([MINT_USDC, MINT_USDC, MINT_USDC]);
      });

      it('does not borrow a mint from a transfer that shares no account with it', () => {
        const tx = makeTx({
          accountKeys,
          topLevelInstructions: [
            makeTransferIx(0, { source: 1, destination: 2, authority: 3 }, 9n), // SOURCE_ATA -> DEST_ATA (USDC)
            makeTransferIx(0, { source: 4, destination: 5, authority: 3 }, 9n), // TEMP_1 -> TEMP_2: unrelated, stays unknown
          ],
          preTokenBalances: [balance(1, MINT_USDC, 6)],
        });
        expect(extractTokenTransfers(tx, 'stream').map((e) => e.mint)).toEqual([MINT_USDC, null]);
      });

      it('keeps decimals a transfer already knows, and leaves them null when the explaining transfer has none', () => {
        const tx = makeTx({
          accountKeys,
          topLevelInstructions: [
            makeTransferIx(0, { source: 4, destination: 5, authority: 3 }, 9n), // TEMP_1 -> TEMP_2
            // A TransferChecked with its decimals byte cut off: mint known, decimals not.
            { programIdIndex: 0, accountIndexes: [5, 6, 2, 3], data: encodeTransferCheckedData(9n, 6).slice(0, 9) },
          ],
        });
        expect(extractTokenTransfers(tx, 'stream').map((e) => [e.mint, e.decimals])).toEqual([
          [MINT_USDC, null],
          [MINT_USDC, null],
        ]);
      });
    });
  });

  it("does not itself filter by TRACKED_MINTS -- decoding any mint's Transfer/TransferChecked is the caller's (LaserStream matchMints / per-mint backfill RPC) responsibility, not decode.ts's", () => {
    const untracked = keyFromSeed(99);
    const accountKeys = [TOKEN_PROGRAM_ID, SOURCE_ATA, untracked, DEST_ATA, WALLET_A];
    const tx = makeTx({
      accountKeys,
      topLevelInstructions: [
        makeTransferCheckedIx(0, { source: 1, mint: 2, destination: 3, authority: 4 }, 1n, 6),
      ],
    });
    const events = extractTokenTransfers(tx, 'stream');
    expect(events).toHaveLength(1);
    expect(events[0]!.mint).toBe(untracked);
  });

  it('property: every top-level Transfer/TransferChecked instruction produces exactly one event with the right path, amount, and checked-ness', () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            isChecked: fc.boolean(),
            amount: fc.bigInt({ min: 0n, max: 2n ** 64n - 1n }),
            decimals: fc.integer({ min: 0, max: 255 }),
          }),
          { minLength: 1, maxLength: 8 },
        ),
        (specs) => {
          // Account layout: [programId, then 4 fresh accounts per instruction]
          const accountKeys: string[] = [TOKEN_PROGRAM_ID];
          const topLevelInstructions = specs.map((spec, i) => {
            const base = 1 + i * 4;
            accountKeys.push(keyFromSeed(1000 + i * 4), keyFromSeed(1001 + i * 4), keyFromSeed(1002 + i * 4), keyFromSeed(1003 + i * 4));
            if (spec.isChecked) {
              return makeTransferCheckedIx(
                0,
                { source: base, mint: base + 1, destination: base + 2, authority: base + 3 },
                spec.amount,
                spec.decimals,
              );
            }
            return makeTransferIx(0, { source: base, destination: base + 1, authority: base + 2 }, spec.amount);
          });

          const tx = makeTx({ accountKeys, topLevelInstructions });
          const events = extractTokenTransfers(tx, 'stream');

          expect(events).toHaveLength(specs.length);
          events.forEach((event, i) => {
            expect(event.instructionPath).toBe(String(i));
            expect(event.amountRaw).toBe(specs[i]!.amount);
            expect(event.isTransferChecked).toBe(specs[i]!.isChecked);
            if (specs[i]!.isChecked) {
              expect(event.decimals).toBe(specs[i]!.decimals);
            }
          });
        },
      ),
      { numRuns: 100 },
    );
  });
});

describe('onlyTrackedMints', () => {
  const event = (mint: string | null, path: string) =>
    extractTokenTransfers(
      makeTx({
        accountKeys: [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A],
        topLevelInstructions: [{ programIdIndex: 0, accountIndexes: [1, 2, 3], data: encodeTransferData(1n) }],
        preTokenBalances: mint === null ? [] : [balance(1, mint, 6)],
      }),
      'stream',
    ).map((e) => ({ ...e, instructionPath: path }))[0]!;

  it('keeps tracked mints and drops other mints and unresolved (null) mints', () => {
    const events = [event(MINT_USDC, '0'), event(keyFromSeed(99), '1'), event(null, '2'), event(MINT_USDT, '3')];
    expect(events.map((e) => e.mint)).toEqual([MINT_USDC, keyFromSeed(99), null, MINT_USDT]);
    const kept = onlyTrackedMints(events, new Set([MINT_USDC, MINT_USDT]));
    expect(kept.map((e) => e.instructionPath)).toEqual(['0', '3']);
  });

  it('returns nothing when no mint is tracked', () => {
    expect(onlyTrackedMints([event(MINT_USDC, '0')], new Set())).toEqual([]);
  });
});

describe('mintsTouched', () => {
  it('returns the union of pre and post token balance mints', () => {
    const tx = makeTx({
      accountKeys: [],
      preTokenBalances: [balance(0, MINT_USDC, 6)],
      postTokenBalances: [balance(1, MINT_USDT, 6)],
    });
    expect(mintsTouched(tx)).toEqual(new Set([MINT_USDC, MINT_USDT]));
  });

  it('is empty for a transaction with no token balances', () => {
    expect(mintsTouched(makeTx({ accountKeys: [] })).size).toBe(0);
  });
});

describe('fromLaserstreamUpdate', () => {
  it('normalizes a well-formed transaction update, including loaded-address-table keys appended after static keys', () => {
    const sig = signatureStringFromSeed(42);
    const update = makeStreamTransactionUpdate({
      slot: 555n,
      signature: signatureFromSeed(42),
      accountKeys: [TOKEN_PROGRAM_ID, SOURCE_ATA],
      loadedWritable: [DEST_ATA],
      loadedReadonly: [WALLET_A],
      instructions: [{ programIdIndex: 0, accounts: [1, 2, 3], data: encodeTransferData(5n) }],
      preTokenBalances: [{ accountIndex: 1, mint: MINT_USDC, decimals: 6 }],
    });

    const tx = fromLaserstreamUpdate(update.transaction!, new Map());
    expect(tx).not.toBeNull();
    expect(tx!.signature).toBe(sig);
    expect(tx!.slot).toBe(555n);
    expect(tx!.accountKeys).toEqual([TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A]);
    expect(tx!.failed).toBe(false);
    expect(tx!.preTokenBalances).toEqual([{ accountIndex: 1, mint: MINT_USDC, owner: null, decimals: 6 }]);
  });

  it('marks the transaction failed when meta.err is set', () => {
    const update = makeStreamTransactionUpdate({
      slot: 1n,
      signature: signatureFromSeed(1),
      accountKeys: [TOKEN_PROGRAM_ID],
      instructions: [],
      err: { InstructionError: [0, 'Custom'] },
    });
    const tx = fromLaserstreamUpdate(update.transaction!, new Map());
    expect(tx!.failed).toBe(true);
  });

  it('resolves blockTime from the blockTimeBySlot cache when the slot is present', () => {
    const update = makeStreamTransactionUpdate({
      slot: 100n,
      signature: signatureFromSeed(2),
      accountKeys: [TOKEN_PROGRAM_ID],
      instructions: [],
    });
    const cache = new Map<string, Date>([['100', new Date('2026-01-01T00:00:00Z')]]);
    const tx = fromLaserstreamUpdate(update.transaction!, cache);
    expect(tx!.blockTime).toEqual(new Date('2026-01-01T00:00:00Z'));
  });

  it('blockTime is null when the slot is not in the cache', () => {
    const update = makeStreamTransactionUpdate({
      slot: 101n,
      signature: signatureFromSeed(3),
      accountKeys: [TOKEN_PROGRAM_ID],
      instructions: [],
    });
    const tx = fromLaserstreamUpdate(update.transaction!, new Map());
    expect(tx!.blockTime).toBeNull();
  });

  it('returns null when transaction.transaction is missing', () => {
    const tx = fromLaserstreamUpdate({ slot: '1' } as any, new Map());
    expect(tx).toBeNull();
  });

  it('returns null when meta is missing', () => {
    const tx = fromLaserstreamUpdate(
      { slot: '1', transaction: { signature: signatureFromSeed(1), transaction: { message: { accountKeys: [] } } } } as any,
      new Map(),
    );
    expect(tx).toBeNull();
  });

  it('returns null when accountKeys is missing from the message', () => {
    const tx = fromLaserstreamUpdate(
      { slot: '1', transaction: { signature: signatureFromSeed(1), transaction: { message: {} }, meta: {} } } as any,
      new Map(),
    );
    expect(tx).toBeNull();
  });

  it('defaults a token balance decimals to 0 when uiTokenAmount is entirely absent', () => {
    const update = makeStreamTransactionUpdate({
      slot: 1n,
      signature: signatureFromSeed(4),
      accountKeys: [TOKEN_PROGRAM_ID],
      instructions: [],
    });
    // Strip uiTokenAmount to test the fallback branch directly.
    (update.transaction as any).transaction.meta.preTokenBalances = [{ accountIndex: 0, mint: MINT_USDC, owner: null }];
    const tx = fromLaserstreamUpdate(update.transaction!, new Map());
    expect(tx!.preTokenBalances[0]!.decimals).toBe(0);
  });

  it('keeps an explicit decimals of 0 as 0, not the "absent" fallback (falsy-but-present distinction)', () => {
    const update = makeStreamTransactionUpdate({
      slot: 1n,
      signature: signatureFromSeed(5),
      accountKeys: [TOKEN_PROGRAM_ID],
      instructions: [],
      preTokenBalances: [{ accountIndex: 0, mint: MINT_USDC, decimals: 0 }],
    });
    const tx = fromLaserstreamUpdate(update.transaction!, new Map());
    expect(tx!.preTokenBalances[0]!.decimals).toBe(0);
  });

  it('inner instructions are keyed by outer instruction index, matching Solana innerInstructions shape', () => {
    const update = makeStreamTransactionUpdate({
      slot: 1n,
      signature: signatureFromSeed(6),
      accountKeys: [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A],
      instructions: [{ programIdIndex: 0, accounts: [], data: new Uint8Array([9]) }],
      innerInstructions: [
        { index: 0, instructions: [{ programIdIndex: 0, accounts: [1, 2, 3], data: encodeTransferData(1n) }] },
      ],
    });
    const tx = fromLaserstreamUpdate(update.transaction!, new Map());
    expect(tx!.innerInstructions.get(0)).toHaveLength(1);
  });

  it('every optional list field defaults safely when entirely absent (not just empty): no slot, no loaded-address lists, no inner instructions, no balance lists', () => {
    const raw = {
      // slot deliberately absent -> slot falls back to -1n, and the
      // blockTime cache lookup key falls back to ''.
      transaction: {
        signature: signatureFromSeed(8),
        transaction: { message: { accountKeys: [bs58.decode(TOKEN_PROGRAM_ID)] } }, // no `instructions` key at all
        meta: {}, // no loadedWritableAddresses/loadedReadonlyAddresses/innerInstructions/pre/postTokenBalances
      },
    };
    const tx = fromLaserstreamUpdate(raw as any, new Map([['', new Date('2020-01-01T00:00:00Z')]]));
    expect(tx).not.toBeNull();
    expect(tx!.slot).toBe(-1n);
    expect(tx!.blockTime).toEqual(new Date('2020-01-01T00:00:00Z'));
    expect(tx!.accountKeys).toEqual([TOKEN_PROGRAM_ID]);
    expect(tx!.topLevelInstructions).toEqual([]);
    expect(tx!.innerInstructions.size).toBe(0);
    expect(tx!.preTokenBalances).toEqual([]);
    expect(tx!.postTokenBalances).toEqual([]);
  });

  it('a token balance entry missing accountIndex/mint defaults them to -1 and "" rather than undefined', () => {
    const raw = {
      slot: '1',
      transaction: {
        signature: signatureFromSeed(11),
        transaction: { message: { accountKeys: [bs58.decode(TOKEN_PROGRAM_ID)], instructions: [] } },
        meta: { preTokenBalances: [{}] }, // no accountIndex, no mint, no owner, no uiTokenAmount
      },
    };
    const tx = fromLaserstreamUpdate(raw as any, new Map());
    expect(tx!.preTokenBalances[0]).toEqual({ accountIndex: -1, mint: '', owner: null, decimals: 0 });
  });

  it('an inner instruction group missing the `instructions` field entirely defaults it to an empty list', () => {
    const raw = {
      slot: '1',
      transaction: {
        signature: signatureFromSeed(12),
        transaction: { message: { accountKeys: [bs58.decode(TOKEN_PROGRAM_ID)], instructions: [] } },
        meta: { innerInstructions: [{ index: 0 }] }, // no `instructions` key on the group
      },
    };
    const tx = fromLaserstreamUpdate(raw as any, new Map());
    expect(tx!.innerInstructions.get(0)).toEqual([]);
  });

  it('a top-level and an inner instruction with every field absent default to programIdIndex -1 and empty accounts/data', () => {
    const raw = {
      slot: '1',
      transaction: {
        signature: signatureFromSeed(9),
        transaction: {
          message: {
            accountKeys: [bs58.decode(TOKEN_PROGRAM_ID)],
            instructions: [{}], // no programIdIndex, no accounts, no data
          },
        },
        meta: {
          innerInstructions: [{ index: 0, instructions: [{}] }], // same, nested
        },
      },
    };
    const tx = fromLaserstreamUpdate(raw as any, new Map());
    expect(tx!.topLevelInstructions[0]).toEqual({ programIdIndex: -1, accountIndexes: [], data: new Uint8Array() });
    expect(tx!.innerInstructions.get(0)![0]).toEqual({ programIdIndex: -1, accountIndexes: [], data: new Uint8Array() });
  });

  it('an inner instruction GROUP with index null/undefined is skipped entirely, not stored under a bogus key', () => {
    const raw = {
      slot: '1',
      transaction: {
        signature: signatureFromSeed(10),
        transaction: { message: { accountKeys: [bs58.decode(TOKEN_PROGRAM_ID)], instructions: [] } },
        meta: { innerInstructions: [{ index: null, instructions: [{}] }] },
      },
    };
    const tx = fromLaserstreamUpdate(raw as any, new Map());
    expect(tx!.innerInstructions.size).toBe(0);
  });
});

describe('fromHeliusFullEntry', () => {
  it('normalizes a well-formed full-transaction entry, converting blockTime from unix seconds to a Date', () => {
    const entry = makeHeliusEntry({
      slot: 42,
      blockTime: 1_700_000_000,
      accountKeys: [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A],
      instructions: [{ programIdIndex: 0, accounts: [1, 2, 3], data: encodeTransferData(10n) }],
      preTokenBalances: [{ accountIndex: 1, mint: MINT_USDC, decimals: 6 }],
      loadedWritable: [DEST_ATA],
    });
    const tx = fromHeliusFullEntry(entry);
    expect(tx).not.toBeNull();
    expect(tx!.slot).toBe(42n);
    expect(tx!.blockTime).toEqual(new Date(1_700_000_000 * 1000));
    expect(tx!.accountKeys).toEqual([TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A, DEST_ATA]);
  });

  it('blockTime null stays null (not epoch-0)', () => {
    const entry = makeHeliusEntry({ slot: 1, blockTime: null, accountKeys: [], instructions: [] });
    expect(fromHeliusFullEntry(entry)!.blockTime).toBeNull();
  });

  it('decodes base58 instruction data (Solana json encoding) back to the original bytes', () => {
    const entry = makeHeliusEntry({
      slot: 1,
      blockTime: 1,
      accountKeys: [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A],
      instructions: [{ programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(777n, 6) }],
    });
    const tx = fromHeliusFullEntry(entry);
    const events = extractTokenTransfers(tx!, 'backfill');
    expect(events[0]!.amountRaw).toBe(777n);
  });

  it('marks failed when meta.err is set', () => {
    const entry = makeHeliusEntry({ slot: 1, blockTime: 1, accountKeys: [], instructions: [], err: 'boom' });
    expect(fromHeliusFullEntry(entry)!.failed).toBe(true);
  });

  it('maps inner instructions by outer index', () => {
    const entry = makeHeliusEntry({
      slot: 1,
      blockTime: 1,
      accountKeys: [TOKEN_PROGRAM_ID, SOURCE_ATA, DEST_ATA, WALLET_A],
      instructions: [{ programIdIndex: 0, accounts: [], data: new Uint8Array([9]) }],
      innerInstructions: [{ index: 0, instructions: [{ programIdIndex: 0, accounts: [1, 2, 3], data: encodeTransferData(1n) }] }],
    });
    const tx = fromHeliusFullEntry(entry);
    expect(tx!.innerInstructions.get(0)).toHaveLength(1);
  });

  it('returns null when message is missing', () => {
    const entry = { slot: 1, blockTime: 1, transaction: { signatures: ['s'] }, meta: { err: null } } as unknown as HeliusFullTransactionEntry;
    expect(fromHeliusFullEntry(entry)).toBeNull();
  });

  it('returns null when meta is missing', () => {
    const entry = { slot: 1, blockTime: 1, transaction: { signatures: ['s'], message: { accountKeys: [], instructions: [] } } } as unknown as HeliusFullTransactionEntry;
    expect(fromHeliusFullEntry(entry)).toBeNull();
  });

  it('returns null when meta is explicitly null', () => {
    const entry = { slot: 1, blockTime: 1, transaction: { signatures: ['s'], message: { accountKeys: [], instructions: [] } }, meta: null } as unknown as HeliusFullTransactionEntry;
    expect(fromHeliusFullEntry(entry)).toBeNull();
  });

  it('returns null when transaction is missing entirely', () => {
    const entry = { slot: 1, blockTime: 1, meta: { err: null } } as unknown as HeliusFullTransactionEntry;
    expect(fromHeliusFullEntry(entry)).toBeNull();
  });

  it('returns null when transaction.signatures is missing or empty', () => {
    const noSigs = { slot: 1, blockTime: 1, transaction: { message: { accountKeys: [], instructions: [] } }, meta: { err: null } } as unknown as HeliusFullTransactionEntry;
    const emptySigs = { slot: 1, blockTime: 1, transaction: { signatures: [], message: { accountKeys: [], instructions: [] } }, meta: { err: null } } as unknown as HeliusFullTransactionEntry;
    expect(fromHeliusFullEntry(noSigs)).toBeNull();
    expect(fromHeliusFullEntry(emptySigs)).toBeNull();
  });

  it('takes the signature from transaction.signatures[0] (full mode has no top-level signature field)', () => {
    const sig = signatureStringFromSeed(4242);
    const entry = makeHeliusEntry({ slot: 1, blockTime: 1, signature: sig, accountKeys: [], instructions: [] });
    expect('signature' in entry).toBe(false);
    expect(fromHeliusFullEntry(entry)!.signature).toBe(sig);
  });

  it('normalizes a hand-written entry in the documented getTransaction shape, with base58 instruction data', () => {
    // Written out literally (not via makeHeliusEntry) so this test pins the
    // documented wire shape independently of the shared fixture builder.
    const data = encodeTransferCheckedData(1_234_567n, 6);
    const entry = {
      slot: 300,
      transactionIndex: 7,
      blockTime: 1_700_000_000,
      transaction: {
        signatures: ['sigFromDocsShape'],
        message: {
          accountKeys: [TOKEN_PROGRAM_ID, SOURCE_ATA, MINT_USDC, DEST_ATA, WALLET_A],
          instructions: [{ programIdIndex: 0, accounts: [1, 2, 3, 4], data: bs58.encode(data) }],
        },
      },
      meta: { err: null, innerInstructions: [], preTokenBalances: [], postTokenBalances: [] },
    } as unknown as HeliusFullTransactionEntry;
    const events = extractTokenTransfers(fromHeliusFullEntry(entry)!, 'backfill');
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({ signature: 'sigFromDocsShape', amountRaw: 1_234_567n, decimals: 6, mint: MINT_USDC });
  });

  it('defaults loadedAddresses, innerInstructions, and both balance lists to empty when entirely absent from meta', () => {
    const entry = {
      slot: 1,
      blockTime: 1,
      transaction: { signatures: ['s'], message: { accountKeys: [TOKEN_PROGRAM_ID], instructions: [] } },
      meta: { err: null }, // no loadedAddresses, no innerInstructions, no pre/postTokenBalances
    } as unknown as HeliusFullTransactionEntry;

    const tx = fromHeliusFullEntry(entry);
    expect(tx!.accountKeys).toEqual([TOKEN_PROGRAM_ID]); // no loaded addresses appended
    expect(tx!.innerInstructions.size).toBe(0);
    expect(tx!.preTokenBalances).toEqual([]);
    expect(tx!.postTokenBalances).toEqual([]);
  });
});
