// Live smoke run of the real streaming consumer (compiled from src/) against
// Helius LaserStream on devnet, writing to an in-process Postgres. Read-only
// on chain. Run `npm run build` first. Usage: <seconds, default 60>
//
// Mainnet LaserStream needs a Business plan, so this runs on devnet with
// Circle's devnet USDC mint as the tracked mint.
import bs58 from 'bs58';
import { subscribe } from 'helius-laserstream';
import { startStreamingConsumer } from '../../dist/streaming-consumer.js';
import { createPglitePool } from './_pglite-pool.mjs';

const DEVNET_USDC = '4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU';
const seconds = Number(process.argv[2] ?? 60);
const { pool } = await createPglitePool();
const seen = { txUpdates: 0, blockMetaUpdates: 0, txsNotReferencingMint: 0 };
const exits = [];

// Pass-through wrapper around the real subscribe(), only to count what arrives.
const countingSubscribe = (config, request, onData, onError) =>
  subscribe(config, request, (u) => {
    if (u.blockMeta) seen.blockMetaUpdates++;
    if (u.transaction) {
      seen.txUpdates++;
      const t = u.transaction.transaction;
      const keys = [...t.transaction.message.accountKeys, ...(t.meta.loadedWritableAddresses ?? []), ...(t.meta.loadedReadonlyAddresses ?? [])].map((k) => bs58.encode(k));
      if (!keys.includes(DEVNET_USDC)) seen.txsNotReferencingMint++;
    }
    return onData(u);
  }, onError);

const consumer = await startStreamingConsumer({
  pool,
  config: { apiKey: process.env.HELIUS_API_KEY, endpoint: process.env.LASERSTREAM_ENDPOINT, maxReconnectAttempts: 3, replay: true },
  trackedMints: { USDC: DEVNET_USDC },
  subscribeFn: countingSubscribe,
  exit: (code) => exits.push(code),
});
await new Promise((r) => setTimeout(r, seconds * 1000));
await consumer.shutdown();

const one = async (sql) => (await pool.query(sql)).rows[0];
const rows = await one(`SELECT count(*)::int AS rows, count(DISTINCT signature)::int AS txs, count(block_time)::int AS with_block_time,
  count(*) FILTER (WHERE NOT is_transfer_checked)::int AS plain_transfer, count(*) FILTER (WHERE is_transfer_checked)::int AS transfer_checked,
  count(*) FILTER (WHERE mint IS NULL)::int AS null_mint, min(slot)::text AS first_slot, max(slot)::text AS last_slot FROM token_transfers`);
const checkpoint = await one('SELECT last_slot::text FROM stream_checkpoints');
console.log(JSON.stringify({ seconds, seen, written: rows, checkpoint: checkpoint?.last_slot ?? null, exitCodes: exits }));
process.exit(0);
