// Read-only: two pages of getTransactionsForAddress on the USDC mint, exactly
// as src/backfill-worker.ts requests them (limit lowered to 100 to keep cost ~20 credits).
import { writeFileSync } from 'node:fs';
const key = process.env.HELIUS_API_KEY;
const rpc = process.env.HELIUS_MAINNET_RPC;
const USDC = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';
let token = null;
for (let page = 1; page <= 2; page++) {
  const params = { transactionDetails: 'full', encoding: 'json', maxSupportedTransactionVersion: 1,
    sortOrder: 'desc', limit: 100, commitment: 'finalized', ...(token ? { paginationToken: token } : {}) };
  const res = await fetch(`${rpc}/?api-key=${key}`, { method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getTransactionsForAddress', params: [USDC, params] }) });
  const body = await res.json();
  console.log(`page ${page}: HTTP ${res.status}`, body.error ? `RPC error ${JSON.stringify(body.error)}` : `${body.result?.data?.length} items, next token ${body.result?.paginationToken}`);
  // meta.logMessages is dropped to keep the fixtures small; nothing reads it. Everything else is stored verbatim.
  for (const item of body.result?.data ?? []) if (item.meta) delete item.meta.logMessages;
  writeFileSync(`tests/fixtures/live/helius-mainnet-usdc-page${page}.json`, JSON.stringify(body));
  if (body.error || !body.result?.paginationToken) break;
  token = body.result.paginationToken;
}
