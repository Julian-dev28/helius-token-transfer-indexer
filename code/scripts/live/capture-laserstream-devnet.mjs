// Read-only LaserStream devnet capture: subscribe with the exact request shape
// buildSubscribeRequest() produces (matchMints, blocksMeta, finalized), record
// every update in arrival order, then stop. No wallet, no writes.
import { createRequire } from 'node:module';
import { writeFileSync } from 'node:fs';
const require = createRequire(import.meta.url);
const { subscribe, CommitmentLevel } = require('helius-laserstream');
const MINT = process.argv[2]; const SECONDS = Number(process.argv[3] ?? 90);
const updates = []; const order = [];
// Byte fields are Node Buffers, which JSON.stringify writes as {type:'Buffer', data:[...]}.
const enc = (k, v) => (typeof v === 'bigint' ? v.toString() : v);
const handle = await subscribe(
  { apiKey: process.env.HELIUS_API_KEY, endpoint: process.env.LASERSTREAM_ENDPOINT, maxReconnectAttempts: 3, replay: false },
  { transactions: { t: { accountInclude: [MINT], accountExclude: [], accountRequired: [], vote: false, failed: false, matchMints: true } },
    blocksMeta: { all: {} }, commitment: CommitmentLevel.FINALIZED },
  async (u) => {
    if (u.blockMeta) order.push({ kind: 'blockMeta', slot: String(u.blockMeta.slot), t: Date.now() });
    if (u.transaction) { order.push({ kind: 'tx', slot: String(u.transaction.slot), t: Date.now() }); if (updates.length < 25) updates.push(u); }
  },
  async (err) => { console.log('stream error:', String(err.message).slice(0, 200)); },
);
await new Promise((r) => setTimeout(r, SECONDS * 1000));
handle.cancel();
const txSlots = new Set(order.filter((o) => o.kind === 'tx').map((o) => o.slot));
let metaBefore = 0, metaAfter = 0, metaNever = 0;
for (const s of txSlots) {
  const firstTx = order.findIndex((o) => o.kind === 'tx' && o.slot === s);
  const meta = order.findIndex((o) => o.kind === 'blockMeta' && o.slot === s);
  if (meta === -1) metaNever++; else if (meta < firstTx) metaBefore++; else metaAfter++;
}
console.log(JSON.stringify({ seconds: SECONDS, txUpdates: order.filter((o) => o.kind === 'tx').length, blockMetaUpdates: order.filter((o) => o.kind === 'blockMeta').length, slotsWithTx: txSlots.size, blockMetaBeforeFirstTx: metaBefore, blockMetaAfterFirstTx: metaAfter, blockMetaNeverSeen: metaNever }));
writeFileSync('tests/fixtures/live/laserstream-devnet-usdc.json', JSON.stringify({ mint: MINT, capturedAt: new Date().toISOString(), updates }, enc));
writeFileSync('tests/fixtures/live/laserstream-devnet-usdc-arrival-order.json', JSON.stringify(order));
process.exit(0);
