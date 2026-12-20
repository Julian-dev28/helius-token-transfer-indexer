// End-to-end test: fake LaserStream + fake Helius RPC + real (PGlite)
// Postgres semantics, exercising backfill and the live stream together the
// way the design doc describes them running in production -- started
// independently, overlapping in what they see, each able to crash and
// resume on its own, writing into the same table through the same
// idempotent upsert. No network, no real process exit, no live endpoint.
//
// Scenario, by transaction:
//   TX_A (slot 100) -- delivered by BOTH the backfill's first page and the
//                      live stream, genuinely concurrently, proving the
//                      overlap window produces one row, not two.
//   TX_B (slot  50)  -- backfill-only (older history the stream never saw).
//   TX_C (slot 200) -- stream-only. Its checkpoint write is made to fail
//                      once (simulating a crash right after the DB commit),
//                      then the consumer is "restarted" and redelivers it.
//   TX_D (slot 250) -- stream-only, delivered cleanly after the restart.
//
// The backfill itself also crashes once (between page 1 and page 2) and
// resumes from its saved cursor for page 2 (TX_B).
//
// Final assertion: the table holds exactly {TX_A, TX_B, TX_C, TX_D}, one row
// each -- the exact deduped set -- with the stream checkpoint caught up to
// TX_D's slot and the backfill marked done.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import bs58 from 'bs58';
import type { LaserstreamConfig } from 'helius-laserstream';
import { backfillMint, type BackfillHttpClient } from '../../src/backfill-worker.js';
import { getBackfillProgress, getStreamCheckpoint } from '../../src/db.js';
import { startStreamingConsumer } from '../../src/streaming-consumer.js';
import { TOKEN_PROGRAM_ID } from '../../src/constants.js';
import { createTestDb, withQueryFailure, type TestDb } from '../helpers/pglite-pool.js';
import { FakeLaserStream } from '../helpers/fake-subscribe.js';
import { makeStreamTransactionUpdate } from '../helpers/laserstream-fixtures.js';
import { makeHeliusEntry, makePage } from '../helpers/helius-fixtures.js';
import { keyFromSeed, signatureStringFromSeed } from '../helpers/keys.js';
import { encodeTransferCheckedData } from '../helpers/spl-ix.js';

const MINT = keyFromSeed(1);
const SOURCE = keyFromSeed(2);
const DEST = keyFromSeed(3);
const AUTH = keyFromSeed(4);
const ACCOUNT_KEYS = [TOKEN_PROGRAM_ID, SOURCE, MINT, DEST, AUTH];
const FAKE_CONFIG: LaserstreamConfig = { apiKey: 'test', endpoint: 'test://fake', replay: true };

const SIG_A = signatureStringFromSeed(1);
const SIG_B = signatureStringFromSeed(2);
const SIG_C = signatureStringFromSeed(3);
const SIG_D = signatureStringFromSeed(4);

function heliusEntry(signature: string, slot: number, blockTime: number) {
  return makeHeliusEntry({
    slot,
    blockTime,
    signature,
    accountKeys: ACCOUNT_KEYS,
    instructions: [{ programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(1n, 6) }],
  });
}

function streamUpdate(signature: string, slot: bigint) {
  return makeStreamTransactionUpdate({
    slot,
    signature: signatureBytes(signature),
    accountKeys: ACCOUNT_KEYS,
    instructions: [{ programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(1n, 6) }],
    preTokenBalances: [
      { accountIndex: 1, mint: MINT, decimals: 6 },
      { accountIndex: 3, mint: MINT, decimals: 6 },
    ],
  });
}

// The stream fixture needs raw signature bytes, not the base58 string;
// decode the same string used for the Helius fixture's signature so TX_A
// really is the identical transaction on both paths (same signature),
// which is the whole point of the overlap test.
function signatureBytes(signatureString: string): Uint8Array {
  return bs58.decode(signatureString);
}

describe('end-to-end: backfill + live stream, overlap, crash, and restart', () => {
  let db: TestDb;

  beforeEach(async () => {
    db = await createTestDb();
  });

  afterEach(async () => {
    await db.close();
  });

  it('produces exactly the deduped set of transactions across a concurrent overlap, a backfill crash/resume, and a stream crash/restart', async () => {
    const now = () => Date.now();

    // --- Phase 1: backfill page 1 (TX_A, newest) and the live stream's
    // delivery of the SAME TX_A, fired genuinely concurrently. ---
    const backfillHttp: BackfillHttpClient = {
      fetchPage: async (_mint, paginationToken) => {
        if (paginationToken === null) {
          return makePage([heliusEntry(SIG_A, 100, Math.floor(now() / 1000))], 'page-2-cursor');
        }
        throw new Error('simulated backfill crash before page 2');
      },
    };

    const streamSession1 = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: streamSession1.subscribeFn, exit: () => {}, trackedMints: { TEST: MINT } });

    const [backfillOutcome] = await Promise.all([
      backfillMint('TEST', MINT, db.pool, backfillHttp, { now }).catch((err: unknown) => ({ crashed: true, err })),
      streamSession1.emit(streamUpdate(SIG_A, 100n)),
    ]);

    expect((backfillOutcome as { crashed?: boolean }).crashed).toBe(true); // backfill did crash, as scripted

    // TX_A was written by both paths "at once" -- exactly one row survives.
    let rows = await db.pool.query<{ signature: string }>('SELECT signature FROM token_transfers');
    expect(rows.rows.map((r) => r.signature)).toEqual([SIG_A]);

    const progressAfterCrash = await getBackfillProgress(db.pool, MINT);
    expect(progressAfterCrash).toMatchObject({ status: 'running', cursorToken: 'page-2-cursor' });

    // --- Phase 2: backfill "restarts" with a fresh http client, resumes
    // from the saved cursor, and fetches page 2 (TX_B, older). ---
    const resumedBackfillHttp: BackfillHttpClient = {
      fetchPage: async (_mint, paginationToken) => {
        expect(paginationToken).toBe('page-2-cursor'); // proves it resumed, not restarted from scratch
        return makePage([heliusEntry(SIG_B, 50, Math.floor(now() / 1000) - 1000)], null);
      },
    };
    const backfillSummary = await backfillMint('TEST', MINT, db.pool, resumedBackfillHttp, { now });
    expect(backfillSummary.status).toBe('done');

    // --- Phase 3: the live stream delivers TX_C, but its checkpoint write
    // is made to fail once -- simulating a crash right after the transfer
    // committed but before the checkpoint advanced. ---
    let failNextCheckpointWrite = false;
    const flakyPool = withQueryFailure(db.pool, (call) => {
      if (failNextCheckpointWrite && call.sql.includes('INSERT INTO stream_checkpoints')) {
        failNextCheckpointWrite = false; // fails exactly once
        return true;
      }
      return false;
    });
    const streamSession1Flaky = new FakeLaserStream();
    const flakyExit = vi.fn();
    vi.spyOn(console, 'error').mockImplementation(() => {});
    await startStreamingConsumer({ pool: flakyPool, config: FAKE_CONFIG, subscribeFn: streamSession1Flaky.subscribeFn, exit: flakyExit, trackedMints: { TEST: MINT } });

    failNextCheckpointWrite = true;
    // The consumer exits rather than rejecting: the real SDK never awaits the handler.
    await streamSession1Flaky.emit(streamUpdate(SIG_C, 200n));
    expect(flakyExit).toHaveBeenCalledWith(1);

    // TX_C's row made it in (upsert ran before the checkpoint write)...
    rows = await db.pool.query('SELECT signature FROM token_transfers WHERE signature = $1', [SIG_C]);
    expect(rows.rows).toHaveLength(1);
    // ...but the checkpoint is still wherever TX_A left it (100), not 200.
    expect(await getStreamCheckpoint(db.pool, 'major-token-transfers')).toBe(100n);

    // --- Phase 4: "restart" the stream consumer. It resumes from the
    // checkpoint (100) and the supervisor replays TX_C; the idempotent
    // upsert makes that replay a no-op, and the checkpoint catches up. ---
    const streamSession2 = new FakeLaserStream();
    await startStreamingConsumer({ pool: db.pool, config: FAKE_CONFIG, subscribeFn: streamSession2.subscribeFn, exit: () => {}, trackedMints: { TEST: MINT } });
    expect(streamSession2.capturedRequest!.fromSlot).toBe(100); // resumed from the last good checkpoint

    await streamSession2.emit(streamUpdate(SIG_C, 200n)); // replay of the same transaction
    expect(await getStreamCheckpoint(db.pool, 'major-token-transfers')).toBe(200n);

    // --- Phase 5: a brand-new transaction arrives normally after restart. ---
    await streamSession2.emit(streamUpdate(SIG_D, 250n));
    expect(await getStreamCheckpoint(db.pool, 'major-token-transfers')).toBe(250n);

    // --- Final assertion: the exact deduped set, one row each, no more, no less. ---
    const finalRows = await db.pool.query<{ signature: string; slot: string; source: string }>(
      'SELECT signature, slot, source FROM token_transfers ORDER BY slot ASC',
    );
    expect(finalRows.rows).toEqual([
      { signature: SIG_B, slot: 50, source: 'backfill' },
      { signature: SIG_A, slot: 100, source: expect.stringMatching(/^(backfill|stream)$/) },
      { signature: SIG_C, slot: 200, source: 'stream' },
      { signature: SIG_D, slot: 250, source: 'stream' },
    ]);
    expect(finalRows.rows).toHaveLength(4);

    const finalProgress = await getBackfillProgress(db.pool, MINT);
    expect(finalProgress?.status).toBe('done');
  });
});
