// Deterministic fake base58-encoded 32-byte pubkeys for test fixtures. Real
// Solana pubkeys are 32 raw bytes, base58-encoded; these are not derived
// from any real keypair, just a stable byte pattern per seed so the same
// seed always produces the same fixture key across test runs.
import bs58 from 'bs58';

export function keyFromSeed(seed: number): string {
  const bytes = new Uint8Array(32);
  for (let i = 0; i < 32; i++) {
    bytes[i] = (seed * 7 + i * 13 + 1) % 256;
  }
  return bs58.encode(bytes);
}

export function signatureFromSeed(seed: number): Uint8Array {
  // Real signatures are 64 bytes; shape matters more than exact values here.
  const bytes = new Uint8Array(64);
  for (let i = 0; i < 64; i++) {
    bytes[i] = (seed * 11 + i * 17 + 3) % 256;
  }
  return bytes;
}

export function signatureStringFromSeed(seed: number): string {
  return bs58.encode(signatureFromSeed(seed));
}
