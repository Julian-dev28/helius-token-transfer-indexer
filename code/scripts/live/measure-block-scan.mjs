// Read-only measurements for sizing a 30-day block scan on mainnet:
// actual slot rate, and per-block size and latency for getBlock in
// transactionDetails "full" vs "accounts" mode.
const url = `${process.env.HELIUS_MAINNET_RPC}/?api-key=${process.env.HELIUS_API_KEY}`;
const rpc = async (method, params) => {
  const t0 = performance.now();
  const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }) });
  const text = await res.text();
  return { ms: performance.now() - t0, bytes: text.length, body: JSON.parse(text) };
};
const USDC = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';
const tip = (await rpc('getSlot', [{ commitment: 'finalized' }])).body.result;
const back = 30 * 24 * 60 * 60 / 0.4; // rough guess, then measured below
const t1 = (await rpc('getBlockTime', [tip - 1000])).body.result;
const t0 = (await rpc('getBlockTime', [tip - 1000 - 200000])).body.result;
const slotsPerSec = 200000 / (t1 - t0);
console.log(JSON.stringify({ tipSlot: tip, measuredSlotsPerSecond: +slotsPerSec.toFixed(3), slotsIn30Days: Math.round(slotsPerSec * 30 * 86400) }));
const out = { full: [], accounts: [] };
for (let i = 0; i < 8; i++) {
  const slot = tip - 5000 - i * 37;
  for (const mode of ['full', 'accounts']) {
    const r = await rpc('getBlock', [slot, { encoding: 'json', transactionDetails: mode, rewards: false, maxSupportedTransactionVersion: 1, commitment: 'finalized' }]);
    if (r.body.error) { out[mode].push({ slot, error: r.body.error.message }); continue; }
    const txs = r.body.result.transactions;
    const t = txs.find((x) => x.meta && !x.meta.err);
    out[mode].push({ slot, ms: Math.round(r.ms), kb: Math.round(r.bytes / 1024), txs: txs.length,
      hasTokenBalances: !!(t && t.meta.preTokenBalances), hasInstructions: !!(t && t.transaction.message?.instructions), keysField: t ? Object.keys(t.transaction) : null,
      usdcMovers: txs.filter((x) => x.meta && !x.meta.err && [...(x.meta.preTokenBalances ?? []), ...(x.meta.postTokenBalances ?? [])].some((b) => b.mint === USDC)).length });
  }
}
const avg = (a, k) => Math.round(a.filter((x) => x[k] !== undefined).reduce((s, x) => s + x[k], 0) / a.filter((x) => x[k] !== undefined).length);
for (const m of ['full', 'accounts']) console.log(m, JSON.stringify({ avgMs: avg(out[m], 'ms'), avgKB: avg(out[m], 'kb'), avgTxs: avg(out[m], 'txs'), errors: out[m].filter((x) => x.error).length, sample: out[m][0] }));
