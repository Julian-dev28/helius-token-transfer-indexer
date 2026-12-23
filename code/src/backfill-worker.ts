/**
 * The cheaper, INCOMPLETE backfill. The complete one is
 * src/block-scan-worker.ts, and it is the one the design doc recommends.
 * This worker is kept for a low-volume mint where missing plain `Transfer`s
 * in history is acceptable (see KNOWN COVERAGE GAP below).
 *
 * Backfills the last 30 days of transfer history for every tracked mint
 * using Helius's `getTransactionsForAddress`: up to 1,000 full transactions
 * per call, paginated, instead of `getSignaturesForAddress` plus one
 * `getTransaction` call per signature.
 *
 * Parallelism unit: one worker per mint, run concurrently. Splitting one
 * high-volume mint further is not implemented here.
 *
 * KNOWN COVERAGE GAP: getTransactionsForAddress(mint) returns transactions
 * that *reference* the mint account. A legacy SPL `Transfer` between two
 * token accounts never references the mint, so a transaction whose only
 * movement of this mint is a plain `Transfer` is not returned and is not
 * backfilled. (The live stream does catch these, via LaserStream's
 * matchMints.) This backfill therefore covers TransferChecked, and any
 * Transfer inside a transaction that also references the mint -- not every
 * transfer. Measured live: over 11 mainnet slots it returned 40 of the 50
 * transactions with USDC transfers. See the design doc, "Backfilling history".
 *
 * Does nothing unless RUN_LIVE=true: set HELIUS_API_KEY and DATABASE_URL,
 * then run with RUN_LIVE=true. See README.
 *
 * Testability: the HTTP call to Helius is behind the `BackfillHttpClient`
 * interface below. `createHeliusHttpClient()` is the real implementation
 * (rate limiter + retry + fetch); tests inject a fake that returns canned
 * pages instead. `backfillMint()` also takes an optional `now()` clock so
 * the "first run computes cutoff = now - 30 days" branch is deterministic
 * in tests without needing to mock global Date.
 */
import {
  type DbPool,
  type BackfillProgress,
  createPool,
  getBackfillProgress,
  upsertBackfillProgress,
  upsertTransferEvents,
} from './db.js';
import { TRACKED_MINTS, isEntrypoint, requireEnv, resolveTrackedMints } from './constants.js';
import { extractTokenTransfers, fromHeliusFullEntry, onlyTrackedMints, type HeliusFullTransactionEntry } from './decode.js';
import { HttpError, NonRetryableError, RateLimiter, withRetry } from './retry.js';

export const THIRTY_DAYS_SECONDS = 30 * 24 * 60 * 60;
export const PAGE_LIMIT = 1000;

export interface GetTransactionsForAddressResult {
  data: HeliusFullTransactionEntry[];
  paginationToken: string | null;
}

/** The one capability backfillMint needs from the outside world: "give me the next page for this mint." Real implementation hits Helius over HTTP; tests supply a fake. */
export interface BackfillHttpClient {
  fetchPage(mint: string, paginationToken: string | null): Promise<GetTransactionsForAddressResult>;
}

/**
 * Real `getTransactionsForAddress` call: rate-limited, retried with full
 * jitter on 429/5xx. `fetchImpl` defaults to the global `fetch` but is
 * injectable so retry/backoff behavior can be unit-tested without the
 * network (a fake that rejects N times then resolves).
 */
export async function fetchPage(
  apiKey: string,
  address: string,
  paginationToken: string | null,
  limiter: RateLimiter,
  fetchImpl: typeof fetch = fetch,
  retryOptions: Parameters<typeof withRetry>[1] = {},
): Promise<GetTransactionsForAddressResult> {
  await limiter.acquire();

  return withRetry(async () => {
    const response = await fetchImpl(`https://mainnet.helius-rpc.com/?api-key=${apiKey}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        method: 'getTransactionsForAddress',
        params: [
          address,
          {
            transactionDetails: 'full',
            // Pinned rather than left to the default (also `json`), because
            // fromHeliusFullEntry() decodes instruction data as base58, which
            // is what this encoding returns.
            encoding: 'json',
            // Without this, Helius returns only legacy transactions, so every
            // versioned transaction (anything using an address lookup table,
            // which is most DEX/aggregator traffic) would be silently skipped.
            // Helius's API reference: "Set to 1 to receive legacy, v0, and v1
            // transactions."
            maxSupportedTransactionVersion: 1,
            // Failed transactions moved no tokens and the decoder skips them,
            // so don't pay for them: in a live sample 82 of 200 returned
            // transactions had failed.
            filters: { status: 'succeeded' },
            sortOrder: 'desc',
            limit: PAGE_LIMIT,
            commitment: 'finalized',
            ...(paginationToken ? { paginationToken } : {}),
          },
        ],
      }),
    });

    if (!response.ok) {
      throw new HttpError(`getTransactionsForAddress HTTP ${response.status}`, response.status);
    }

    const body = (await response.json()) as {
      result?: GetTransactionsForAddressResult;
      error?: { code: number; message: string };
    };
    if (body.error) {
      // RPC-level errors (bad params, address not found, etc.) are not
      // transport failures -- retrying them would just burn the rate-limit
      // budget on a request that will never succeed.
      throw new NonRetryableError(`getTransactionsForAddress RPC error ${body.error.code}: ${body.error.message}`);
    }
    if (!body.result) throw new NonRetryableError('getTransactionsForAddress: empty result');
    return body.result;
  }, retryOptions);
}

/** Builds the real HTTP-backed client `main()` uses. Kept separate from `backfillMint` so tests can pass a fake client without touching `apiKey`/`limiter` plumbing at all. */
export function createHeliusHttpClient(
  apiKey: string,
  limiter: RateLimiter,
  fetchImpl: typeof fetch = fetch,
  retryOptions: Parameters<typeof withRetry>[1] = {},
): BackfillHttpClient {
  return {
    fetchPage: (mint, paginationToken) => fetchPage(apiKey, mint, paginationToken, limiter, fetchImpl, retryOptions),
  };
}

export interface BackfillMintSummary {
  symbol: string;
  mint: string;
  pagesFetched: number;
  eventsWritten: number;
  status: BackfillProgress['status'];
  /** true when this call found existing status 'done' progress and skipped straight through. */
  skipped: boolean;
}

export async function backfillMint(
  symbol: string,
  mint: string,
  pool: DbPool,
  http: BackfillHttpClient,
  opts: {
    now?: () => number;
    onPageFetched?: (info: { pagesFetched: number; eventsWritten: number }) => void;
    /** Mints whose transfers are kept. Defaults to this worker's own mint. */
    trackedMints?: Set<string>;
  } = {},
): Promise<BackfillMintSummary> {
  const now = opts.now ?? Date.now;
  const trackedMints = opts.trackedMints ?? new Set([mint]);
  const existing = await getBackfillProgress(pool, mint);

  if (existing?.status === 'done') {
    return { symbol, mint, pagesFetched: 0, eventsWritten: 0, status: 'done', skipped: true };
  }

  // Keep the cutoff fixed from the first run rather than recomputing
  // "now - 30 days" on every resume -- otherwise a backfill that gets
  // interrupted and retried repeatedly would keep sliding its own target
  // window forward and could end up skipping the oldest day or two it was
  // supposed to cover.
  const cutoffUnix = existing ? Number(existing.cutoffUnixTime) : Math.floor(now() / 1000) - THIRTY_DAYS_SECONDS;

  let paginationToken = existing?.cursorToken ?? null;
  let pagesFetched = 0;
  let eventsWritten = 0;

  for (;;) {
    const page = await http.fetchPage(mint, paginationToken);
    pagesFetched += 1;

    let crossedCutoff = false;
    for (const entry of page.data) {
      if (entry.blockTime !== null && entry.blockTime < cutoffUnix) {
        crossedCutoff = true;
        continue; // older than the 30-day window: decode nothing further from it
      }
      const tx = fromHeliusFullEntry(entry);
      if (!tx) continue;
      // Same rule as the stream and the block scan: tracked mints only.
      const events = onlyTrackedMints(extractTokenTransfers(tx, 'backfill'), trackedMints);
      if (events.length === 0) continue;
      eventsWritten += await upsertTransferEvents(pool, events);
    }

    paginationToken = page.paginationToken;
    await upsertBackfillProgress(pool, mint, paginationToken, BigInt(cutoffUnix), 'running');
    opts.onPageFetched?.({ pagesFetched, eventsWritten });

    // Results are strictly newest-first (sortOrder desc), so once a page
    // contains an entry older than the cutoff, every subsequent page is
    // entirely older -- stop instead of paginating through the mint's
    // entire history.
    if (crossedCutoff || paginationToken === null) break;
  }

  await upsertBackfillProgress(pool, mint, paginationToken, BigInt(cutoffUnix), 'done');
  return { symbol, mint, pagesFetched, eventsWritten, status: 'done', skipped: false };
}

export interface RunBackfillResult {
  summaries: PromiseSettledResult<BackfillMintSummary>[];
  failures: number;
}

/**
 * Orchestrates one backfillMint() per tracked mint, concurrently -- the body
 * of the old inline `main()` loop, pulled out so a test can run it against
 * several mints and fake clients at once ("parallel per-mint workers don't
 * interfere") without going through env vars or a real pool.
 */
export async function runBackfill(
  pool: DbPool,
  trackedMints: Record<string, string>,
  httpClientFor: (symbol: string, mint: string) => BackfillHttpClient,
  opts: { now?: () => number } = {},
): Promise<RunBackfillResult> {
  const entries = Object.entries(trackedMints);
  // One page for mint A can carry a transfer of mint B, so each per-mint
  // worker keeps transfers of every tracked mint, not only its own.
  const tracked = new Set(Object.values(trackedMints));
  const summaries = await Promise.allSettled(
    entries.map(([symbol, mint]) => backfillMint(symbol, mint, pool, httpClientFor(symbol, mint), { ...opts, trackedMints: tracked })),
  );

  for (const [i, result] of summaries.entries()) {
    const [symbol] = entries[i]!;
    if (result.status === 'rejected') {
      console.error(`[${symbol}] backfill failed:`, result.reason);
    } else if (result.value.skipped) {
      console.log(`[${symbol}] already done, skipping`);
    } else {
      console.log(`[${symbol}] done: ${result.value.pagesFetched} pages, ${result.value.eventsWritten} transfer rows written`);
    }
  }

  const failures = summaries.filter((r) => r.status === 'rejected').length;
  return { summaries, failures };
}

export { requireEnv };

// Re-exported so a resume/status script (or a test) can inspect progress
// without re-running the whole backfill.
export type { BackfillProgress };

/* v8 ignore start -- thin live-wiring adapter: reads real env vars, opens a
 * real Postgres pool, and makes real HTTP calls to Helius. Every behavior
 * this function has (pagination, cutoff, retry, resume, concurrency) is
 * implemented in and tested against backfillMint()/runBackfill() above with
 * injected fakes; this function only wires those to the real world and has
 * no logic of its own worth re-proving without a live endpoint + DB. */
async function main(): Promise<void> {
  const apiKey = requireEnv('HELIUS_API_KEY');
  const pool = createPool();

  // One token bucket per mint keeps each worker under a conservative
  // ceiling; the plan-wide limit still backstops via 429 + backoff in
  // withRetry if several mints burst at once.
  const { failures } = await runBackfill(pool, resolveTrackedMints(process.env), (_symbol, _mint) =>
    createHeliusHttpClient(apiKey, new RateLimiter(5)),
  );

  await pool.end();

  if (failures > 0) process.exitCode = 1;
}

// Runs only when this file is the script Node was started with, never on import.
if (isEntrypoint(import.meta.url)) {
  if (process.env.RUN_LIVE === 'true') {
    main().catch((err) => {
      console.error(err);
      process.exit(1);
    });
  } else {
    console.log('backfill-worker: nothing started. Set RUN_LIVE=true to run it.');
  }
}
/* v8 ignore stop */
