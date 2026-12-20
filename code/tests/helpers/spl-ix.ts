// Real SPL Token / Token-2022 instruction byte layouts, built by hand so
// decode.ts is tested against actual wire bytes rather than pre-shaped JS
// objects. See constants.ts for the discriminators and src/decode.ts for
// the reader this mirrors.
import type { NormalizedInstruction } from '../../src/types.js';

export const IX_TRANSFER = 3;
export const IX_TRANSFER_CHECKED = 12;

/** Little-endian u64 encode -- the inverse of decode.ts's readUInt64LE. */
export function writeUInt64LE(value: bigint): Uint8Array {
  if (value < 0n || value > 0xffffffffffffffffn) {
    throw new RangeError(`value out of u64 range: ${value}`);
  }
  const out = new Uint8Array(8);
  const view = new DataView(out.buffer);
  view.setBigUint64(0, value, true);
  return out;
}

/** `Transfer` (discriminator 3): 1 byte discriminator + 8 bytes LE amount. No mint, no decimals -- that's the whole point of the legacy instruction. */
export function encodeTransferData(amount: bigint): Uint8Array {
  const data = new Uint8Array(9);
  data[0] = IX_TRANSFER;
  data.set(writeUInt64LE(amount), 1);
  return data;
}

/** `TransferChecked` (discriminator 12): 1 byte discriminator + 8 bytes LE amount + 1 byte decimals. */
export function encodeTransferCheckedData(amount: bigint, decimals: number): Uint8Array {
  const data = new Uint8Array(10);
  data[0] = IX_TRANSFER_CHECKED;
  data.set(writeUInt64LE(amount), 1);
  data[9] = decimals;
  return data;
}

/** `[source, destination, authority]` account order per the SPL Token program's Transfer instruction. */
export function makeTransferIx(
  programIdIndex: number,
  accounts: { source: number; destination: number; authority: number },
  amount: bigint,
): NormalizedInstruction {
  return {
    programIdIndex,
    accountIndexes: [accounts.source, accounts.destination, accounts.authority],
    data: encodeTransferData(amount),
  };
}

/** `[source, mint, destination, authority]` account order per TransferChecked. */
export function makeTransferCheckedIx(
  programIdIndex: number,
  accounts: { source: number; mint: number; destination: number; authority: number },
  amount: bigint,
  decimals: number,
): NormalizedInstruction {
  return {
    programIdIndex,
    accountIndexes: [accounts.source, accounts.mint, accounts.destination, accounts.authority],
    data: encodeTransferCheckedData(amount, decimals),
  };
}

/** A non-transfer SPL Token instruction (e.g. InitializeAccount, discriminator 1) that a real transaction can carry alongside transfers and which the decoder must ignore. */
export function makeUnrelatedTokenIx(programIdIndex: number, discriminator: number): NormalizedInstruction {
  return {
    programIdIndex,
    accountIndexes: [0, 1],
    data: new Uint8Array([discriminator]),
  };
}
