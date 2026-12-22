// Read-only on chain. Compares two ways of finding USDC transfers in one
// mainnet slot window:
//   - the block scan, whose rows are already in Postgres (run it first), and
//   - getTransactionsForAddress on the USDC mint, decoded with the same decoder.
// Usage: node --env-file=.env.local scripts/live/compare-mint-query.mjs <fromSlot> <toSlot>
// Needs DATABASE_URL and `npm run build`. Cost: 10 credits per 100 transactions returned.
import pg from 'pg';
import { extractTokenTransfers, fromHeliusFullEntry } from '../../dist/decode.js';
import { TRACKED_MINTS } from '../../dist/constants.js';

const [from, to] = process.argv.slice(2).map(Number);
const USDC = TRACKED_MINTS.USDC;
const url = `${process.env.HELIUS_MAINNET_RPC}/?api-key=${process.env.HELIUS_API_KEY}`;

const viaMintQuery = new Set();
let returned = 0;
let paginationToken;
do {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      method: 'getTransactionsForAddress',
      params: [USDC, {
        transactionDetails: 'full',
        encoding: 'json',
        maxSupportedTransactionVersion: 1,
        sortOrder: 'desc',
        limit: 100,
        filters: { status: 'succeeded', slot: { gte: from, lte: to } },
        ...(paginationToken ? { paginationToken } : {}),
      }],
    }),
  });
  const body = await res.json();
  if (body.error) throw new Error(`getTransactionsForAddress: ${JSON.stringify(body.error)}`);
  for (const entry of body.result.data) {
    if (entry.slot < from || entry.slot > to) throw new Error(`slot filter not applied: got slot ${entry.slot}`);
    returned++;
    const tx = fromHeliusFullEntry(entry);
    if (tx && extractTokenTransfers(tx, 'backfill').some((e) => e.mint === USDC)) viaMintQuery.add(tx.signature);
  }
  paginationToken = body.result.paginationToken;
} while (paginationToken);

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const { rows } = await pool.query('SELECT DISTINCT signature FROM token_transfers WHERE mint = $1 AND slot BETWEEN $2 AND $3', [USDC, from, to]);
await pool.end();
const viaBlockScan = new Set(rows.map((r) => r.signature));

console.log(`mint query returned ${returned} transactions that reference the USDC mint`);
console.log('transactions with a USDC transfer, slots', from, 'to', to);
console.table({
  'found by block scan': viaBlockScan.size,
  'found by mint query': viaMintQuery.size,
  'found by both': [...viaMintQuery].filter((s) => viaBlockScan.has(s)).length,
  'only block scan (mint query missed)': [...viaBlockScan].filter((s) => !viaMintQuery.has(s)).length,
  'only mint query (block scan missed)': [...viaMintQuery].filter((s) => !viaBlockScan.has(s)).length,
});
