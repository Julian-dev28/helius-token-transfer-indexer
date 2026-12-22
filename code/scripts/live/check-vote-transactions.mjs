// Read-only. For each UTC time given, finds the mainnet block at that time and
// counts the transactions in it that touch the Vote program. Used to check the
// Alpenglow activation date against the chain: validator votes were on-chain
// transactions before the upgrade and are not afterwards.
// Usage: node --env-file=.env.local scripts/live/check-vote-transactions.mjs 2026-10-21T12:00:00Z 2026-10-21T18:00:00Z
const url = `${process.env.HELIUS_MAINNET_RPC}/?api-key=${process.env.HELIUS_API_KEY}`;
const VOTE_PROGRAM = 'Vote111111111111111111111111111111111111111';
const SKIPPED = [-32009, -32007];

async function rpc(method, params) {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
  });
  return res.json();
}

// Block time of the first produced block at or after `slot`, or null.
async function blockTimeAtOrAfter(slot) {
  for (let s = slot; s < slot + 20; s++) {
    const time = (await rpc('getBlockTime', [s])).result;
    if (time != null) return time;
  }
  return null;
}

// First slot whose block time is at or after `target`, by binary search.
async function slotAtTime(target, lo, hi) {
  while (lo < hi) {
    const mid = Math.floor((lo + hi) / 2);
    const time = await blockTimeAtOrAfter(mid);
    if (time === null || time < target) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

const times = process.argv.slice(2);
if (times.length === 0) {
  console.error('Give one or more UTC times, e.g. 2026-10-21T12:00:00Z');
  process.exit(1);
}
const tip = (await rpc('getSlot', [{ commitment: 'finalized' }])).result;
for (const time of times) {
  const target = Math.floor(Date.parse(time) / 1000);
  const first = await slotAtTime(target, Math.max(0, tip - 60_000_000), tip);
  for (let slot = first; slot < first + 20; slot++) {
    const res = await rpc('getBlock', [slot, { encoding: 'json', transactionDetails: 'accounts', maxSupportedTransactionVersion: 1, rewards: false }]);
    if (res.error && SKIPPED.includes(res.error.code)) continue;
    if (res.error) throw new Error(`getBlock ${slot}: ${res.error.message}`);
    const txs = res.result.transactions;
    const voteTxs = txs.filter((t) => t.transaction.accountKeys.some((k) => (k.pubkey ?? k) === VOTE_PROGRAM)).length;
    console.log(JSON.stringify({
      asked: time,
      slot,
      epoch: Math.floor(slot / 432_000),
      blockTime: new Date(res.result.blockTime * 1000).toISOString(),
      transactions: txs.length,
      voteTransactions: voteTxs,
    }));
    break;
  }
}
