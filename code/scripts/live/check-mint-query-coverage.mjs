// Item 3 check on mainnet, read-only: does getTransactionsForAddress(USDC mint)
// miss successful transactions that move USDC without referencing the mint?
import { readFileSync, writeFileSync } from 'node:fs';
const USDC = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';
const url = `${process.env.HELIUS_MAINNET_RPC}/?api-key=${process.env.HELIUS_API_KEY}`;
const D = 'tests/fixtures/live';
const captured = [1, 2].flatMap((p) => JSON.parse(readFileSync(`${D}/helius-mainnet-usdc-page${p}.json`)).result.data);
const capturedSigs = new Set(captured.map((e) => e.transaction.signatures[0]));
const slots = captured.map((e) => e.slot);
const keysOf = (t) => [...t.transaction.message.accountKeys, ...(t.meta.loadedAddresses?.writable ?? []), ...(t.meta.loadedAddresses?.readonly ?? [])];
console.log('captured mint-query items that do NOT reference the mint in their account keys:', captured.filter((e) => !keysOf(e).includes(USDC)).length, 'of', captured.length);
const slot = Number(process.argv[2]);
console.log('covered range', Math.min(...slots), '→', Math.max(...slots), '| checking block', slot);
const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getBlock', params: [slot, { encoding: 'json', transactionDetails: 'full', rewards: false, maxSupportedTransactionVersion: 1, commitment: 'finalized' }] }) });
const body = await res.json();
if (body.error) { console.log('getBlock error', body.error); process.exit(1); }
const txs = body.result.transactions;
const usdcMovers = txs.filter((t) => !t.meta.err).filter((t) => {
  const amt = (l) => new Map(l.filter((b) => b.mint === USDC).map((b) => [b.accountIndex, BigInt(b.uiTokenAmount.amount)]));
  const pre = amt(t.meta.preTokenBalances), post = amt(t.meta.postTokenBalances);
  return [...new Set([...pre.keys(), ...post.keys()])].some((i) => (pre.get(i) ?? 0n) !== (post.get(i) ?? 0n));
});
const rows = usdcMovers.map((t) => ({ sig: t.transaction.signatures[0], referencesMint: keysOf(t).includes(USDC), inMintQuery: capturedSigs.has(t.transaction.signatures[0]) }));
const tally = {}; for (const r of rows) { const k = `referencesMint=${r.referencesMint} inMintQuery=${r.inMintQuery}`; tally[k] = (tally[k] ?? 0) + 1; }
console.log('block txs:', txs.length, '| successful txs that changed a USDC balance:', usdcMovers.length); console.log(tally);
console.log('examples missed by the mint query:', rows.filter((r) => !r.inMintQuery).slice(0, 3).map((r) => r.sig));

writeFileSync('tests/fixtures/live/item3-result-' + slot + '.json', JSON.stringify({ slot, tally, rows }, null, 1));
