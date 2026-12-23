/**
 * Live streaming consumer for major-token transfers, built on Helius
 * LaserStream (Yellowstone-gRPC-compatible). See the design doc,
 * "Streaming new data", for why LaserStream + matchMints is the recommended
 * primary mechanism over webhooks or Enhanced/Parsed WebSockets for this
 * specific "every transfer of a fixed set of mints" use case.
 *
 * Does nothing unless RUN_LIVE=true: set HELIUS_API_KEY, DATABASE_URL and
 * (optionally) LASERSTREAM_ENDPOINT, then run with RUN_LIVE=true. See README.
 *
 * Testability: `startStreamingConsumer()` takes the LaserStream `subscribe`
 * function, the DB pool, and the exit callback as injected dependencies
 * (defaulting to the real ones in `main()` below), so tests can drive the
 * exact same checkpoint/upsert/error-handling logic with a fake stream and
 * an in-process Postgres, with no network and no real process exit.
 */
import {
  CommitmentLevel,
  subscribe,
  type LaserstreamConfig,
  type StreamHandle,
  type SubscribeRequest,
  type SubscribeUpdate,
} from 'helius-laserstream';
import { TRACKED_MINTS, isEntrypoint, requireEnv, resolveTrackedMints } from './constants.js';
import { type DbPool, createPool, fillBlockTime, getStreamCheckpoint, setStreamCheckpoint, upsertTransferEvents } from './db.js';
import { extractTokenTransfers, fromLaserstreamUpdate, mintsTouched, onlyTrackedMints } from './decode.js';

export const CONSUMER_NAME = 'major-token-transfers';
export const MAX_BLOCK_TIME_CACHE = 10_000;
/** Updates allowed to wait for the database before the consumer exits to resume from its checkpoint. */
export const MAX_PENDING_UPDATES = 10_000;

/** Same shape as `helius-laserstream`'s own `subscribe` export, named here so a fake implementation can be typed against it in tests. */
export type SubscribeFn = typeof subscribe;

export interface StreamingConsumerOptions {
  pool: DbPool;
  /** LaserStream connection config (apiKey/endpoint/reconnect policy). Supplied by `main()` from env in the live path; tests pass a stub object since `subscribeFn` is faked anyway. */
  config: LaserstreamConfig;
  consumerName?: string;
  trackedMints?: Record<string, string>;
  /** Defaults to the real `subscribe` from 'helius-laserstream'. Inject a fake to drive the consumer in tests without a network connection. */
  subscribeFn?: SubscribeFn;
  /** Defaults to `process.exit`. Inject a no-op/spy in tests so an unrecoverable stream error doesn't kill the test runner. */
  exit?: (code: number) => void;
  maxBlockTimeCacheSize?: number;
  /** Defaults to MAX_PENDING_UPDATES. */
  maxPendingUpdates?: number;
  /** Injectable so a test can pre-seed or inspect the blockTime cache. Defaults to a fresh Map. */
  blockTimeBySlot?: Map<string, Date>;
}

export interface StreamingConsumerHandle {
  cancel: () => void;
  shutdown: () => Promise<void>;
}

/**
 * Builds the LaserStream subscribe request: one `transactions` filter for
 * the tracked mints (matchMints catches legacy `Transfer` too -- see
 * constants.ts/decode.ts), plus a `blocksMeta` subscription used only to
 * resolve wall-clock block time for a slot. `fromSlot` resumes from the
 * consumer's own checkpoint when one exists.
 */
export function buildSubscribeRequest(
  trackedMints: Record<string, string>,
  startFromSlot: bigint | null,
): SubscribeRequest {
  return {
    transactions: {
      'major-token-transfers': {
        accountInclude: Object.values(trackedMints),
        accountExclude: [],
        accountRequired: [],
        vote: false,
        failed: false,
        // Matches accountInclude against pre/post token-balance mints, not
        // just account keys -- without this, a legacy `Transfer` instruction
        // (which never references the mint account) would not match on the
        // mint address at all. See constants.ts and decode.ts for the same
        // gotcha on the decode side.
        matchMints: true,
      },
    },
    blocksMeta: { all: {} },
    // Since Alpenglow (mainnet, 2026-10-21, epoch 1064), `confirmed` and
    // `finalized` refer to the same state, with a finality target of about
    // 150 ms. There is no latency reason left to read at `confirmed`, and
    // reading at `finalized` means a transfer never has to be unwound
    // because a fork dropped it.
    commitment: CommitmentLevel.FINALIZED,
    fromSlot: startFromSlot !== null ? Number(startFromSlot) : undefined,
  };
}

/**
 * Resolves wall-clock block time for a slot from a `blocksMeta` update, caches
 * it (bounded by `maxCacheSize`, evicting the oldest entry once the cache
 * overflows), and returns it so the caller can back-fill rows already written
 * for that slot. Returns null for an update with no slot or no timestamp.
 * Exported for direct testing of the eviction boundary.
 */
export function onBlockMeta(
  update: SubscribeUpdate,
  blockTimeBySlot: Map<string, Date>,
  maxCacheSize: number = MAX_BLOCK_TIME_CACHE,
): { slot: string; blockTime: Date } | null {
  const meta = update.blockMeta;
  if (!meta || meta.slot === undefined || meta.slot === null) return null;
  const ts = meta.blockTime?.timestamp;
  if (ts === undefined || ts === null) return null;
  const blockTime = new Date(Number(ts) * 1000);
  blockTimeBySlot.set(meta.slot, blockTime);

  if (blockTimeBySlot.size > maxCacheSize) {
    const oldestKey = blockTimeBySlot.keys().next().value;
    // The `.set()` above guarantees the map is non-empty here, so
    // `oldestKey` is never actually undefined -- this guard is pure
    // defense-in-depth against a future refactor that moves the eviction
    // check earlier, and is unreachable from any input today.
    /* v8 ignore next */
    if (oldestKey !== undefined) blockTimeBySlot.delete(oldestKey);
  }
  return { slot: meta.slot, blockTime };
}

export { requireEnv };

/**
 * Wires one LaserStream subscription to the decode/upsert/checkpoint
 * pipeline. This is the testable core: every dependency that would otherwise
 * touch the network, the real DB, or the real process is passed in, with
 * production defaults applied in `main()`.
 */
export async function startStreamingConsumer(
  options: StreamingConsumerOptions,
): Promise<StreamingConsumerHandle> {
  const pool = options.pool;
  const consumerName = options.consumerName ?? CONSUMER_NAME;
  const trackedMints = options.trackedMints ?? TRACKED_MINTS;
  // The "no override given" side of each default below only fires when a
  // caller omits subscribeFn/exit -- which only main() does, since every
  // test injects a fake. Exercising that default for real would mean
  // actually dialing the live LaserStream endpoint, or actually calling
  // process.exit() and killing the test runner; neither is something a test
  // should do, so these two defaults are the one piece of this function
  // deliberately left uncovered, matching main()'s ignore block below for
  // the same reason.
  /* v8 ignore next */
  const subscribeFn = options.subscribeFn ?? subscribe;
  /* v8 ignore next */
  const exit = options.exit ?? process.exit;
  const maxCacheSize = options.maxBlockTimeCacheSize ?? MAX_BLOCK_TIME_CACHE;
  const blockTimeBySlot = options.blockTimeBySlot ?? new Map<string, Date>();
  const trackedMintSet = new Set(Object.values(trackedMints));

  const maxPending = options.maxPendingUpdates ?? MAX_PENDING_UPDATES;

  const startFromSlot = await getStreamCheckpoint(pool, consumerName);
  const request = buildSubscribeRequest(trackedMints, startFromSlot);

  // The LaserStream SDK calls the data callback without awaiting it (see
  // helius-laserstream/client.js: `onData(decodedUpdate)`), so nothing
  // upstream serializes our async work or notices a rejected promise. The
  // consumer therefore does both itself:
  //   - `tail` chains every update, so updates are processed strictly one at
  //     a time, in arrival order. Without this, a later transaction could
  //     commit and advance the checkpoint while an earlier one's write was
  //     still in flight, and a crash at that moment would skip the earlier
  //     one on restart.
  //   - a failed update stops the consumer (`stopped`), skips everything
  //     queued behind it, and exits non-zero. The process supervisor restarts
  //     it, and it resumes from the last *committed* checkpoint.
  //   - the queue is bounded. The SDK offers no backpressure, so if the
  //     database falls far enough behind, the consumer exits instead of
  //     growing memory without limit. Nothing is lost: it resumes from the
  //     checkpoint.
  let tail: Promise<void> = Promise.resolve();
  let pending = 0;
  let stopped = false;
  let handle: StreamHandle | undefined;

  const fail = async (message: string, err?: unknown): Promise<void> => {
    if (stopped) return;
    stopped = true;
    if (err === undefined) console.error(message);
    else console.error(message, err);
    handle?.cancel();
    await pool.end();
    exit(1);
  };

  const processUpdate = async (update: SubscribeUpdate): Promise<void> => {
    if (update.blockMeta) {
      const resolved = onBlockMeta(update, blockTimeBySlot, maxCacheSize);
      // LaserStream delivers a slot's block meta after its transactions, so
      // those rows were written with a null block_time. Fill them in now.
      // Unconditional (one indexed UPDATE per slot) rather than tracking
      // "slots with pending rows" in memory, so it also repairs rows left
      // null by a crash, once replay re-delivers the slot's block meta.
      if (resolved) await fillBlockTime(pool, BigInt(resolved.slot), resolved.blockTime);
      return;
    }
    if (!update.transaction) return;

    const tx = fromLaserstreamUpdate(update.transaction, blockTimeBySlot);
    if (!tx) return;

    // Defensive check, not expected to ever fire: matchMints should only
    // deliver transactions that actually touch a tracked mint's balances.
    // If this ever logs, treat it as a signal that LaserStream's
    // matchMints semantics changed and the filter needs re-verifying.
    const touched = mintsTouched(tx);
    if (![...touched].some((m) => trackedMintSet.has(m))) {
      console.warn(`tx ${tx.signature} matched the filter but touched no tracked mint:`, [...touched]);
    }

    // A matched transaction usually moves other tokens too (the other leg of
    // a swap). Keep only tracked mints, exactly as the block scan does, so the
    // table holds the same rows whichever worker wrote them.
    const events = onlyTrackedMints(extractTokenTransfers(tx, 'stream'), trackedMintSet);
    if (events.length === 0) return;

    await upsertTransferEvents(pool, events);
    // Checkpoint only advances after the write that depends on it commits.
    // If the upsert above throws, this line never runs, so a crash between
    // the two never leaves the checkpoint ahead of what was durably written.
    await setStreamCheckpoint(pool, consumerName, tx.slot);
  };

  /** What the SDK calls for every update. Never rejects: the SDK would not see it. */
  const onData = (update: SubscribeUpdate): Promise<void> => {
    if (stopped) return Promise.resolve();
    if (pending >= maxPending) {
      return fail(`stream is ${pending} updates ahead of the database; exiting to resume from the checkpoint`);
    }
    pending++;
    tail = tail.then(async () => {
      pending--;
      if (stopped) return;
      try {
        await processUpdate(update);
      } catch (err) {
        // At-least-once delivery: a failed write must be retried, not
        // skipped. Stop here and let the restart replay from the checkpoint.
        await fail('stream update failed; exiting to resume from the checkpoint:', err);
      }
    });
    return tail;
  };

  handle = await subscribeFn(options.config, request, onData, async (error: Error) => {
    if (error.message.includes('OUT_OF_RANGE')) {
      console.error(
        `Replay window exceeded for consumer "${consumerName}": its checkpoint is older than ` +
          'this endpoint can replay (about 48 hours). Recovery: note the checkpoint slot, delete ' +
          'the stream_checkpoints row so the consumer restarts from the current slot, then run ' +
          'the block-scan worker with BLOCK_SCAN_FROM_SLOT=<checkpoint> and BLOCK_SCAN_TO_SLOT=' +
          '<a slot after the restart> to fill the gap. See the README, "Recovering from a long outage".',
      );
    }
    await fail('LaserStream error:', error.message);
  });

  const shutdown = async () => {
    if (stopped) return;
    stopped = true;
    handle!.cancel();
    // Let the update in flight finish; anything queued behind it is skipped
    // and will be replayed from the checkpoint on the next start.
    await tail;
    await pool.end();
    exit(0);
  };

  return { cancel: () => handle!.cancel(), shutdown };
}

/* v8 ignore start -- thin live-wiring adapter: reads real env vars, opens
 * the real LaserStream gRPC subscription, hooks real OS signals, and exits
 * the real process. All decision logic (checkpoint resume, commit-before-
 * checkpoint ordering, OUT_OF_RANGE handling, graceful shutdown, the
 * blockTime cache) lives in startStreamingConsumer()/onBlockMeta()/
 * buildSubscribeRequest() above and is covered there with an injected fake
 * subscribeFn and an in-process Postgres; this function only wires those to
 * the real world, which needs a live endpoint to exercise meaningfully. */
async function main(): Promise<void> {
  const pool = createPool();

  const config: LaserstreamConfig = {
    apiKey: requireEnv('HELIUS_API_KEY'),
    // Helius publishes one endpoint per region (laserstream-mainnet-<region>);
    // ewr is Newark. Pick the region closest to where this runs.
    endpoint: process.env.LASERSTREAM_ENDPOINT ?? 'https://laserstream-mainnet-ewr.helius-rpc.com',
    maxReconnectAttempts: 10,
    // On reconnect, resume from the last slot the SDK tracked internally
    // rather than the current slot, so a dropped connection never silently
    // skips a window of transfers. See the design doc, "Failures and
    // recovery", for the OUT_OF_RANGE case this can still hit.
    replay: true,
  };

  const { shutdown } = await startStreamingConsumer({ pool, config, trackedMints: resolveTrackedMints(process.env) });

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

// Runs only when this file is the script Node was started with, never on import.
if (isEntrypoint(import.meta.url)) {
  if (process.env.RUN_LIVE === 'true') {
    main().catch((err) => {
      console.error(err);
      process.exit(1);
    });
  } else {
    console.log('streaming-consumer: nothing started. Set RUN_LIVE=true to run it.');
  }
}
/* v8 ignore stop */
