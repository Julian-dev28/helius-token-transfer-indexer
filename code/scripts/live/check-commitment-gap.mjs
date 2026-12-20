// Read-only. Samples the current slot at each commitment level on mainnet,
// to show how far `finalized` trails `confirmed` and `processed`.
// Usage: node --env-file=.env.local scripts/live/check-commitment-gap.mjs [samples, default 8]
const url = `${process.env.HELIUS_MAINNET_RPC}/?api-key=${process.env.HELIUS_API_KEY}`;
const batch = async (calls) =>
  (await (await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(calls.map(([method, params], id) => ({ jsonrpc: '2.0', id, method, params }))),
  })).json()).sort((a, b) => a.id - b.id).map((r) => r.result);

const samples = Number(process.argv[2] ?? 8);
for (let i = 0; i < samples; i++) {
  const [processed, confirmed, finalized] = await batch(['processed', 'confirmed', 'finalized'].map((commitment) => ['getSlot', [{ commitment }]]));
  console.log(JSON.stringify({ finalized, confirmedMinusFinalized: confirmed - finalized, processedMinusFinalized: processed - finalized }));
  await new Promise((r) => setTimeout(r, 700));
}
const [epoch] = await batch([['getEpochInfo', [{ commitment: 'finalized' }]]]);
console.log(JSON.stringify({ epoch: epoch.epoch }));
