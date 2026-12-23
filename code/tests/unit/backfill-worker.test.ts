import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  PAGE_LIMIT,
  THIRTY_DAYS_SECONDS,
  backfillMint,
  createHeliusHttpClient,
  fetchPage,
  requireEnv,
  runBackfill,
  type BackfillHttpClient,
} from '../../src/backfill-worker.js';
import { getBackfillProgress, upsertTransferEvents, type DbPool } from '../../src/db.js';
import { HttpError, NonRetryableError, RateLimiter } from '../../src/retry.js';
import { createTestDb, type TestDb } from '../helpers/pglite-pool.js';
import { createPerMintQueueHttpClient, createQueueHttpClient } from '../helpers/fake-http-client.js';
import { jsonResponse, sequencedFetch } from '../helpers/fake-fetch.js';
import { makeHeliusEntry, makePage } from '../helpers/helius-fixtures.js';
import { keyFromSeed, signatureStringFromSeed } from '../helpers/keys.js';
import { encodeTransferCheckedData } from '../helpers/spl-ix.js';
// decode.ts only recognizes real SPL Token program ids, so backfill-level
// tests that need an actually-decodable transfer use the real constant.
import { TOKEN_PROGRAM_ID } from '../../src/constants.js';

const MINT = keyFromSeed(1);
const SOURCE = keyFromSeed(2);
const DEST = keyFromSeed(3);
const AUTH = keyFromSeed(4);

function entryWithTransfer(opts: { slot: number; blockTime: number | null; amount?: bigint; signature?: string }) {
  return makeHeliusEntry({
    slot: opts.slot,
    blockTime: opts.blockTime,
    signature: opts.signature,
    accountKeys: [TOKEN_PROGRAM_ID, SOURCE, MINT, DEST, AUTH],
    instructions: [{ programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(opts.amount ?? 1n, 6) }],
  });
}

describe('fetchPage', () => {
  it('posts the correct JSON-RPC request, with no paginationToken key when null', async () => {
    const fetchImpl = sequencedFetch([jsonResponse(200, { result: { data: [], paginationToken: null } })]);
    const limiter = new RateLimiter(100);
    await fetchPage('API_KEY', MINT, null, limiter, fetchImpl, { sleep: async () => {} });

    const calls = (fetchImpl as any).calls;
    expect(calls).toHaveLength(1);
    const [url, init] = calls[0];
    expect(String(url)).toBe('https://mainnet.helius-rpc.com/?api-key=API_KEY');
    expect(init.method).toBe('POST');
    const body = JSON.parse(init.body);
    expect(body.method).toBe('getTransactionsForAddress');
    expect(body.params[0]).toBe(MINT);
    expect(body.params[1]).toMatchObject({
      transactionDetails: 'full',
      encoding: 'json',
      maxSupportedTransactionVersion: 1,
      filters: { status: 'succeeded' },
      sortOrder: 'desc',
      limit: PAGE_LIMIT,
      commitment: 'finalized',
    });
    expect(body.params[1]).not.toHaveProperty('paginationToken');
  });

  it('includes paginationToken in the request when provided', async () => {
    const fetchImpl = sequencedFetch([jsonResponse(200, { result: { data: [], paginationToken: null } })]);
    const limiter = new RateLimiter(100);
    await fetchPage('API_KEY', MINT, 'cursor-xyz', limiter, fetchImpl, { sleep: async () => {} });
    const [, init] = (fetchImpl as any).calls[0];
    expect(JSON.parse(init.body).params[1].paginationToken).toBe('cursor-xyz');
  });

  it('returns the parsed result on a 200 response', async () => {
    const page = makePage([], 'next');
    const fetchImpl = sequencedFetch([jsonResponse(200, { result: page })]);
    const result = await fetchPage('k', MINT, null, new RateLimiter(100), fetchImpl, { sleep: async () => {} });
    expect(result).toEqual(page);
  });

  it('throws HttpError with the status code on a non-ok response', async () => {
    const fetchImpl = sequencedFetch([jsonResponse(500, { error: 'boom' })]);
    await expect(
      fetchPage('k', MINT, null, new RateLimiter(100), fetchImpl, { sleep: async () => {}, maxAttempts: 1 }),
    ).rejects.toMatchObject({ status: 500 });
  });

  it('retries once on 429 then succeeds on the second attempt', async () => {
    const fetchImpl = sequencedFetch([jsonResponse(429, {}), jsonResponse(200, { result: makePage([], null) })]);
    const result = await fetchPage('k', MINT, null, new RateLimiter(100), fetchImpl, { sleep: async () => {} });
    expect(result).toEqual(makePage([], null));
    expect((fetchImpl as any).calls).toHaveLength(2);
  });

  it('an RPC-level error (body.error) throws NonRetryableError and is not retried', async () => {
    const fetchImpl = sequencedFetch([
      jsonResponse(200, { error: { code: -32000, message: 'address not found' } }),
      jsonResponse(200, { result: makePage([], null) }), // would succeed if (wrongly) retried
    ]);
    await expect(
      fetchPage('k', MINT, null, new RateLimiter(100), fetchImpl, { sleep: async () => {}, maxAttempts: 5 }),
    ).rejects.toBeInstanceOf(NonRetryableError);
    expect((fetchImpl as any).calls).toHaveLength(1); // only the first call was made -- no retry burned
  });

  it('a response with neither result nor error throws NonRetryableError', async () => {
    const fetchImpl = sequencedFetch([jsonResponse(200, {})]);
    await expect(
      fetchPage('k', MINT, null, new RateLimiter(100), fetchImpl, { sleep: async () => {} }),
    ).rejects.toBeInstanceOf(NonRetryableError);
  });

  it('acquires a rate-limit token before making the HTTP call', async () => {
    const limiter = new RateLimiter(100);
    const acquireSpy = vi.spyOn(limiter, 'acquire');
    const fetchImpl = sequencedFetch([jsonResponse(200, { result: makePage([], null) })]);
    await fetchPage('k', MINT, null, limiter, fetchImpl, { sleep: async () => {} });
    expect(acquireSpy).toHaveBeenCalledTimes(1);
  });
});

describe('createHeliusHttpClient', () => {
  it('builds a BackfillHttpClient whose fetchPage forwards mint/paginationToken correctly', async () => {
    const fetchImpl = sequencedFetch([
      jsonResponse(200, { result: makePage([], 'tok-2') }),
      jsonResponse(200, { result: makePage([], null) }),
    ]);
    const client = createHeliusHttpClient('k', new RateLimiter(100), fetchImpl, { sleep: async () => {} });

    const page1 = await client.fetchPage(MINT, null);
    expect(page1.paginationToken).toBe('tok-2');
    const page2 = await client.fetchPage(MINT, 'tok-2');
    expect(page2.paginationToken).toBeNull();

    const secondCallBody = JSON.parse((fetchImpl as any).calls[1][1].body);
    expect(secondCallBody.params[1].paginationToken).toBe('tok-2');
  });
});

describe('backfillMint', () => {
  let db: TestDb;
  let pool: DbPool;

  beforeEach(async () => {
    db = await createTestDb();
    pool = db.pool;
  });

  afterEach(async () => {
    await db.close();
  });

  it('a single page, all within the window, writes every transfer and finishes done', async () => {
    const http = createQueueHttpClient([
      makePage(
        [entryWithTransfer({ slot: 1, blockTime: 1_700_000_500 }), entryWithTransfer({ slot: 2, blockTime: 1_700_000_600 })],
        null,
      ),
    ]);
    const summary = await backfillMint('USDC', MINT, pool, http, { now: () => 1_700_000_900_000 });

    expect(summary).toMatchObject({ pagesFetched: 1, eventsWritten: 2, status: 'done', skipped: false });
    const progress = await getBackfillProgress(pool, MINT);
    expect(progress).toMatchObject({ status: 'done', cursorToken: null });
    const rows = await pool.query('SELECT * FROM token_transfers');
    expect(rows.rows).toHaveLength(2);
  });

  it('an empty page is handled without error and still advances/finishes when paginationToken is null', async () => {
    const http = createQueueHttpClient([makePage([], null)]);
    const summary = await backfillMint('USDC', MINT, pool, http, { now: () => Date.now() });
    expect(summary).toMatchObject({ pagesFetched: 1, eventsWritten: 0, status: 'done' });
  });

  it('stops at the 30-day cutoff boundary: entries older than cutoff are skipped and pagination stops even with a non-null token', async () => {
    const now = 1_700_000_000_000; // ms
    const cutoffUnix = Math.floor(now / 1000) - THIRTY_DAYS_SECONDS;
    const http = createQueueHttpClient([
      makePage(
        [
          entryWithTransfer({ slot: 1, blockTime: cutoffUnix + 100 }), // inside window
          entryWithTransfer({ slot: 2, blockTime: cutoffUnix - 100 }), // outside window -- triggers crossedCutoff
        ],
        'would-be-next-page', // non-null, but must be ignored because crossedCutoff is true
      ),
    ]);
    const summary = await backfillMint('USDC', MINT, pool, http, { now: () => now });
    expect(summary.pagesFetched).toBe(1); // loop stopped after page 1 despite a non-null token
    expect(summary.eventsWritten).toBe(1); // only the in-window entry was decoded and written
    const rows = await pool.query('SELECT * FROM token_transfers');
    expect(rows.rows).toHaveLength(1);
  });

  it('an entry with blockTime === null is never treated as crossing the cutoff (still decoded)', async () => {
    const http = createQueueHttpClient([makePage([entryWithTransfer({ slot: 1, blockTime: null })], null)]);
    const summary = await backfillMint('USDC', MINT, pool, http, { now: () => Date.now() });
    expect(summary.eventsWritten).toBe(1);
  });

  it('defaults to the real Date.now() clock when `now` is not supplied', async () => {
    const http = createQueueHttpClient([
      makePage([entryWithTransfer({ slot: 1, blockTime: Math.floor(Date.now() / 1000) })], null),
    ]);
    const summary = await backfillMint('USDC', MINT, pool, http); // no opts at all
    expect(summary).toMatchObject({ status: 'done', eventsWritten: 1 });
    const progress = await getBackfillProgress(pool, MINT);
    // cutoff should be close to "real now - 30 days", not some arbitrary/zero value
    const expectedApprox = Math.floor(Date.now() / 1000) - THIRTY_DAYS_SECONDS;
    expect(Math.abs(Number(progress!.cutoffUnixTime) - expectedApprox)).toBeLessThan(5);
  });

  it('a page entry that fails to normalize (fromHeliusFullEntry returns null) is skipped, not thrown', async () => {
    const malformed = {
      slot: 1,
      blockTime: Math.floor(Date.now() / 1000),
      transaction: { signatures: ['bad'] }, // no `message` -> fromHeliusFullEntry returns null
      meta: { err: null },
    } as any;
    const http = createQueueHttpClient([makePage([malformed], null)]);
    const summary = await backfillMint('USDC', MINT, pool, http, { now: () => Date.now() });
    expect(summary).toMatchObject({ status: 'done', eventsWritten: 0, pagesFetched: 1 });
  });

  it('a page entry that normalizes but decodes to zero transfer events is skipped without writing', async () => {
    const noTransferEntry = makeHeliusEntry({
      slot: 1,
      blockTime: Math.floor(Date.now() / 1000),
      accountKeys: [TOKEN_PROGRAM_ID],
      instructions: [], // valid tx, nothing to decode
    });
    const http = createQueueHttpClient([makePage([noTransferEntry], null)]);
    const summary = await backfillMint('USDC', MINT, pool, http, { now: () => Date.now() });
    expect(summary).toMatchObject({ status: 'done', eventsWritten: 0 });
    expect((await pool.query('SELECT * FROM token_transfers')).rows).toHaveLength(0);
  });

  it('a mint already marked done is skipped entirely, with zero HTTP calls', async () => {
    const http = createQueueHttpClient([makePage([], null)]);
    await backfillMint('USDC', MINT, pool, http, { now: () => Date.now() }); // first run -> done
    const http2 = createQueueHttpClient([]); // would throw if called even once
    const summary = await backfillMint('USDC', MINT, pool, http2, { now: () => Date.now() });
    expect(summary).toMatchObject({ skipped: true, pagesFetched: 0, status: 'done' });
  });

  it('resumes from the saved cursor after a mid-backfill failure, with no duplicate rows and the same cutoff preserved', async () => {
    const sharedSig1 = signatureStringFromSeed(501);
    const firstRunNow = 1_700_000_000_000;

    const crashingHttp: BackfillHttpClient = {
      fetchPage: vi.fn(async (_mint, paginationToken) => {
        if (paginationToken === null) {
          return makePage([entryWithTransfer({ slot: 1, blockTime: 1_699_999_000, signature: sharedSig1 })], 'cursor-page-2');
        }
        throw new Error('simulated crash mid-backfill');
      }),
    };

    await expect(backfillMint('USDC', MINT, pool, crashingHttp, { now: () => firstRunNow })).rejects.toThrow(
      'simulated crash',
    );

    const progressAfterCrash = await getBackfillProgress(pool, MINT);
    expect(progressAfterCrash).toMatchObject({ status: 'running', cursorToken: 'cursor-page-2' });
    expect((await pool.query('SELECT * FROM token_transfers')).rows).toHaveLength(1);

    // "Restart": a fresh http client picks up from the saved cursor. Page 2
    // also re-includes the SAME transaction as page 1 (a realistic overlap
    // from a retried/overlapping page boundary) plus one new one.
    const resumeHttp = createQueueHttpClient([
      makePage(
        [
          entryWithTransfer({ slot: 1, blockTime: 1_699_999_000, signature: sharedSig1 }), // duplicate of page 1
          entryWithTransfer({ slot: 2, blockTime: 1_699_999_100 }), // new
        ],
        null,
      ),
    ]);
    // Use a `now` far later than the first run to prove the cutoff is NOT recomputed on resume.
    const summary = await backfillMint('USDC', MINT, pool, resumeHttp, { now: () => firstRunNow + 10_000_000 });

    expect(resumeHttp.calls[0]!.paginationToken).toBe('cursor-page-2'); // resumed from the saved cursor, not from scratch
    expect(summary.status).toBe('done');

    const finalRows = await pool.query('SELECT * FROM token_transfers');
    expect(finalRows.rows).toHaveLength(2); // 1 original + 1 new; the overlapping duplicate did not create a 3rd row

    const finalProgress = await getBackfillProgress(pool, MINT);
    expect(finalProgress?.cutoffUnixTime).toBe(BigInt(Math.floor(firstRunNow / 1000) - THIRTY_DAYS_SECONDS)); // unchanged from the first run
  });

  it('the cutoff is computed once from `now()` on the first run and then held fixed on every subsequent call', async () => {
    const http1 = createQueueHttpClient([makePage([], 'cursor-1')]);
    // Deliberately do not finish: leave status "running" after one page.
    const firstNow = 1_700_000_000_000;

    // simulate not finishing by having backfillMint called with a client that errors on 2nd page
    const partial: BackfillHttpClient = {
      fetchPage: vi.fn(async (_mint, token) => {
        if (token === null) return makePage([], 'cursor-1');
        throw new Error('stop here');
      }),
    };
    await expect(backfillMint('USDC', MINT, pool, partial, { now: () => firstNow })).rejects.toThrow();

    const laterNow = firstNow + 1000 * 60 * 60 * 24 * 5; // 5 days later
    const http2 = createQueueHttpClient([makePage([], null)]);
    await backfillMint('USDC', MINT, pool, http2, { now: () => laterNow });

    const progress = await getBackfillProgress(pool, MINT);
    expect(progress?.cutoffUnixTime).toBe(BigInt(Math.floor(firstNow / 1000) - THIRTY_DAYS_SECONDS));
  });

  it('invokes onPageFetched with running totals after each page', async () => {
    const http = createQueueHttpClient([
      makePage([entryWithTransfer({ slot: 1, blockTime: Math.floor(Date.now() / 1000) })], 'next'),
      makePage([entryWithTransfer({ slot: 2, blockTime: Math.floor(Date.now() / 1000) })], null),
    ]);
    const calls: Array<{ pagesFetched: number; eventsWritten: number }> = [];
    await backfillMint('USDC', MINT, pool, http, { now: () => Date.now(), onPageFetched: (info) => calls.push(info) });
    expect(calls).toEqual([
      { pagesFetched: 1, eventsWritten: 1 },
      { pagesFetched: 2, eventsWritten: 2 },
    ]);
  });

  it('a backfilled transfer later re-delivered by the live stream (source="stream") does not duplicate', async () => {
    const sig = signatureStringFromSeed(777);
    const http = createQueueHttpClient([makePage([entryWithTransfer({ slot: 10, blockTime: Math.floor(Date.now() / 1000), signature: sig })], null)]);
    await backfillMint('USDC', MINT, pool, http, { now: () => Date.now() });

    const written = await upsertTransferEvents(pool, [
      {
        signature: sig,
        instructionPath: '0',
        slot: 10n,
        blockTime: null,
        mint: MINT,
        sourceTokenAccount: SOURCE,
        destinationTokenAccount: DEST,
        authority: AUTH,
        amountRaw: 1n,
        decimals: 6,
        tokenProgram: TOKEN_PROGRAM_ID,
        isTransferChecked: true,
        source: 'stream',
      },
    ]);

    expect(written).toBe(0);
    expect((await pool.query('SELECT * FROM token_transfers')).rows).toHaveLength(1);
  });
});

describe('runBackfill', () => {
  let db: TestDb;

  beforeEach(async () => {
    db = await createTestDb();
  });

  afterEach(async () => {
    await db.close();
  });

  it('keeps a transfer of another tracked mint found on this mint\'s page, and drops untracked mints', async () => {
    const mintA = keyFromSeed(20);
    const mintB = keyFromSeed(21);
    const untracked = keyFromSeed(22);
    // One transaction returned by the query for mint A. It moves A, B and an
    // untracked token.
    const swap = makeHeliusEntry({
      slot: 5,
      blockTime: Math.floor(Date.now() / 1000),
      signature: signatureStringFromSeed(20_001),
      accountKeys: [TOKEN_PROGRAM_ID, SOURCE, mintA, DEST, AUTH, mintB, untracked],
      instructions: [
        { programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(1n, 6) },
        { programIdIndex: 0, accounts: [1, 5, 3, 4], data: encodeTransferCheckedData(2n, 6) },
        { programIdIndex: 0, accounts: [1, 6, 3, 4], data: encodeTransferCheckedData(3n, 6) },
      ],
    });
    const httpFor = createPerMintQueueHttpClient({ [mintA]: [makePage([swap], null)], [mintB]: [makePage([], null)] });

    const { failures } = await runBackfill(db.pool, { A: mintA, B: mintB }, httpFor, { now: () => Date.now() });
    expect(failures).toBe(0);

    const rows = await db.pool.query<{ mint: string }>('SELECT mint FROM token_transfers ORDER BY instruction_path');
    expect(rows.rows.map((r) => r.mint)).toEqual([mintA, mintB]);
  });

  it('backfillMint on its own keeps only its own mint', async () => {
    const mintA = keyFromSeed(30);
    const other = keyFromSeed(31);
    const swap = makeHeliusEntry({
      slot: 6,
      blockTime: Math.floor(Date.now() / 1000),
      signature: signatureStringFromSeed(30_001),
      accountKeys: [TOKEN_PROGRAM_ID, SOURCE, mintA, DEST, AUTH, other],
      instructions: [
        { programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(1n, 6) },
        { programIdIndex: 0, accounts: [1, 5, 3, 4], data: encodeTransferCheckedData(2n, 6) },
      ],
    });
    const summary = await backfillMint('A', mintA, db.pool, createQueueHttpClient([makePage([swap], null)]), { now: () => Date.now() });
    expect(summary.eventsWritten).toBe(1);
    const rows = await db.pool.query<{ mint: string }>('SELECT mint FROM token_transfers');
    expect(rows.rows).toEqual([{ mint: mintA }]);
  });

  it('backfills multiple mints in parallel without cross-contaminating rows', async () => {
    const mintA = keyFromSeed(10);
    const mintB = keyFromSeed(11);
    const httpFor = createPerMintQueueHttpClient({
      [mintA]: [makePage([entryWithTransferForMint(mintA, 1)], null)],
      [mintB]: [makePage([entryWithTransferForMint(mintB, 2), entryWithTransferForMint(mintB, 3)], null)],
    });

    const { failures } = await runBackfill(db.pool, { A: mintA, B: mintB }, httpFor, { now: () => Date.now() });
    expect(failures).toBe(0);

    const rowsA = await db.pool.query<{ mint: string }>('SELECT mint FROM token_transfers WHERE mint = $1', [mintA]);
    const rowsB = await db.pool.query<{ mint: string }>('SELECT mint FROM token_transfers WHERE mint = $1', [mintB]);
    expect(rowsA.rows).toHaveLength(1);
    expect(rowsB.rows).toHaveLength(2);
  });

  it('one mint failing does not prevent the other from completing, and is reported in `failures`', async () => {
    const mintA = keyFromSeed(20);
    const mintB = keyFromSeed(21);
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const httpFor = (symbol: string, _mint: string): BackfillHttpClient => {
      if (symbol === 'FAIL') {
        return { fetchPage: async () => { throw new Error('mint FAIL is broken'); } };
      }
      return createQueueHttpClient([makePage([entryWithTransferForMint(mintB, 1)], null)]);
    };

    const { failures, summaries } = await runBackfill(db.pool, { FAIL: mintA, OK: mintB }, httpFor, { now: () => Date.now() });

    expect(failures).toBe(1);
    expect(summaries[0]!.status).toBe('rejected');
    expect(summaries[1]!.status).toBe('fulfilled');
    expect(errorSpy.mock.calls.some((c) => String(c[0]).includes('[FAIL]'))).toBe(true);
    errorSpy.mockRestore();
  });

  it('logs a per-mint completion summary and a skip notice for an already-done mint', async () => {
    const mintA = keyFromSeed(30);
    const mintB = keyFromSeed(31);
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});

    // mintA finishes "done" on the first call.
    await backfillMint('A', mintA, db.pool, createQueueHttpClient([makePage([], null)]), { now: () => Date.now() });

    const httpFor = createPerMintQueueHttpClient({ [mintA]: [makePage([], null)], [mintB]: [makePage([], null)] });
    await runBackfill(db.pool, { A: mintA, B: mintB }, httpFor, { now: () => Date.now() });

    const messages = logSpy.mock.calls.map((c) => String(c[0]));
    expect(messages.some((m) => m.includes('[A] already done, skipping'))).toBe(true);
    expect(messages.some((m) => m.includes('[B] done:'))).toBe(true);
    logSpy.mockRestore();
  });
});

describe('requireEnv', () => {
  it('returns the value when present', () => {
    process.env.__BACKFILL_TEST_ENV__ = 'present';
    expect(requireEnv('__BACKFILL_TEST_ENV__')).toBe('present');
    delete process.env.__BACKFILL_TEST_ENV__;
  });

  it('throws when the env var is missing', () => {
    expect(() => requireEnv('__BACKFILL_TEST_ENV_MISSING__')).toThrow();
  });
});

function entryWithTransferForMint(mint: string, seed: number) {
  return makeHeliusEntry({
    slot: seed,
    blockTime: Math.floor(Date.now() / 1000),
    signature: signatureStringFromSeed(seed + 10_000),
    accountKeys: [TOKEN_PROGRAM_ID, SOURCE, mint, DEST, AUTH],
    instructions: [{ programIdIndex: 0, accounts: [1, 2, 3, 4], data: encodeTransferCheckedData(1n, 6) }],
  });
}
