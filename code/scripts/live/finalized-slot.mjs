// Read-only. Prints the current finalized slot. Usage: finalized-slot.mjs <mainnet|devnet>
const base = process.argv[2] === 'devnet' ? process.env.HELIUS_DEVNET_RPC : process.env.HELIUS_MAINNET_RPC;
const res = await fetch(`${base}/?api-key=${process.env.HELIUS_API_KEY}`, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getSlot', params: [{ commitment: 'finalized' }] }),
});
const body = await res.json();
if (typeof body.result !== 'number') throw new Error(`getSlot failed: ${JSON.stringify(body.error ?? body)}`);
console.log(body.result);
