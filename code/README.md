# helius-token-transfer-indexer

Code sample for the design in `../solutions-doc.md`: a streaming consumer
and a backfill worker that index Solana token transfers (SPL Token and
Token-2022) into Postgres, built on Helius LaserStream and Helius RPC.

Everything in "Commands" runs with no network access, no API key and no
Postgres server. A worker starts only when it is the script Node was
launched with and `RUN_LIVE=true` is set. Importing one, from a test or a
script, never starts it.

## Setup

Requires Node.js >= 22.

```bash
npm install --ignore-scripts
npm run check
```

`--ignore-scripts` is a habit, not a requirement of this package: it stops
a dependency from running install scripts you have not read.

## Commands

| Command | What it does |
|---|---|
| `npm run check` | Typechecks `src/` and `tests/`, then runs the full test suite. Run this first. |
| `npm run test:coverage` | The test suite with coverage. Fails below 95% on any metric; currently 100% on all four. |
| `npm test` / `npm run test:watch` | The test suite once, or in watch mode. |
| `npm run build` | Compiles `src/` to `dist/`, for running the workers. |
| `scripts/demo.sh` | One end-to-end run: the tests offline, then the backfill live on mainnet and the stream live on devnet, into a throwaway local Postgres. Needs an API key and the Postgres tools. See `../RESULTS.md` for a recorded run. |

## Project layout

```
src/
  constants.ts            program ids, tracked mints, instruction opcodes
  decode.ts               Transfer / TransferChecked / Batch decoder, and the two source adapters
  db.ts                   Postgres access: idempotent upsert, checkpoints, progress
  retry.ts                exponential backoff with full jitter, token-bucket rate limiter
  streaming-consumer.ts   LaserStream consumer: ordered, checkpointed, idempotent
  block-scan-worker.ts    the complete backfill: getBlocks + getBlock, sharded, resumable
  backfill-worker.ts      the cheaper, incomplete backfill (getTransactionsForAddress by mint)
sql/
  schema.sql              token_transfers, stream_checkpoints, block_scan_progress, backfill_progress
tests/
  unit/                   one file per src/ module
  e2e/                    fake stream + fake RPC + real Postgres engine, run together
  contract/               the real code run against captured Helius responses
  fixtures/live/          those captures, with provenance (see its README)
  helpers/                fixtures and fakes shared by the suite
scripts/
  live/                   read-only scripts that re-capture the fixtures and smoke-test the workers live
```

## Running it for real

1. Copy `.env.example` to `.env.local` and set `HELIUS_API_KEY` and
   `DATABASE_URL`.
2. Apply the schema: `psql "$DATABASE_URL" -f sql/schema.sql`
3. `npm run build`
4. Start the stream first, and leave it running under a process supervisor
   that restarts it on exit:
   `RUN_LIVE=true node --env-file=.env.local dist/streaming-consumer.js`
5. Then run the backfill once:
   `RUN_LIVE=true node --env-file=.env.local dist/block-scan-worker.js`

The stream starts first so that the two overlap. The overlap is harmless:
both write the same `(signature, instruction_path)` key for the same
transfer.

LaserStream on mainnet needs a Helius Business or Professional plan. To try
the stream on a free plan, point it at devnet and at Circle's devnet USDC:

```bash
LASERSTREAM_ENDPOINT=https://laserstream-devnet-ewr.helius-rpc.com \
TRACKED_MINTS=USDC=4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU \
RUN_LIVE=true node --env-file=.env.local dist/streaming-consumer.js
```

### The block scan

With no options it scans the last 30 days up to the current finalized slot.
It finds the start slot by binary search on block time, splits the range
into `BLOCK_SCAN_SHARDS` slot ranges, and scans them in parallel under one
shared rate limit of `BLOCK_SCAN_RPS` requests per second.

If it is stopped, run the same command again. It finds the ranges it left
unfinished in `block_scan_progress` and resumes each from its saved slot.
A scan given an explicit window (`BLOCK_SCAN_FROM_SLOT` and
`BLOCK_SCAN_TO_SLOT`) always scans that window, and resumes it if it was
interrupted.

### What a 30-day backfill costs

Estimates from measurements on 2026-12-20. I have not run a full 30-day
scan.

- **Blocks:** about 12.06 million slots in the 30-day window (12,064,554 in the recorded run), nearly all with a block.
- **Credits:** `getBlock` is 1 credit, so about 12 million. A Business plan
  includes 100 million a month.
- **Time:** about 17 hours at the Business limit of 200 requests per second,
  about 22 hours at the default `BLOCK_SCAN_RPS=150`.
- **Bandwidth:** blocks were 1.4 to 2.5 MB of JSON each (about 0.3 MB
  gzipped, on 5 recent blocks), so several terabytes in total.
- **CPU:** parsing and decoding took 2.8 ms per block on 5 real blocks, so
  the rate limit is the bottleneck, not the decoder.
- **Memory:** each shard holds up to 20 blocks while it fetches them. Give
  the process a few gigabytes.

### Recovering from a long outage

LaserStream replays roughly the last 48 hours. If the stream was down for
longer, its saved checkpoint is too old, the subscription is rejected with
`OUT_OF_RANGE`, and the consumer exits with these steps:

1. Read the checkpoint: `SELECT last_slot FROM stream_checkpoints;`
2. Delete that row, and start the consumer. With no checkpoint it starts
   from the current slot.
3. Read the new checkpoint once it has written one.
4. Fill the gap:
   `BLOCK_SCAN_FROM_SLOT=<old checkpoint> BLOCK_SCAN_TO_SLOT=<new checkpoint> RUN_LIVE=true node --env-file=.env.local dist/block-scan-worker.js`

## What the tests cover

345 tests. Coverage is 100% of lines, branches, functions and statements
in `src/`. The only code excluded is each worker's `main()` function, which
is marked in the source and was run by hand against live services (see the
next section).

- **Decoder (`decode.test.ts`, `decode-batch.test.ts`).** Real instruction
  byte layouts for `Transfer` and `TransferChecked` on both token programs,
  at top level, nested, and inside a `Batch`. Amounts up to the u64 maximum
  with no float rounding. A plain `Transfer` between token accounts that
  exist only inside the transaction gets its mint from another transfer
  that touches the same account. Truncated or malformed data is skipped
  without throwing. Failed transactions are skipped. Property-based tests
  (fast-check) round-trip random amounts through real encoded bytes.
- **Database (`db.test.ts`).** Runs on pglite, which is a real Postgres
  engine in-process, not a mock, so `sql/schema.sql` itself is under test.
  The upsert applied twice leaves the same rows. A conflict can fill a
  missing timestamp and change nothing else. Batches larger than one
  statement's parameter limit are split. The checkpoint never moves
  backwards.
- **Streaming consumer (`streaming-consumer.test.ts`).** Driven the way the
  SDK drives it, with callbacks fired and not awaited. A later update does
  not write or move the checkpoint while an earlier one is in flight. A
  failed write stops the consumer, and updates queued behind it are
  skipped. The queue is bounded. Block times that arrive after their
  transactions are filled in. A crash between the write and the checkpoint,
  followed by a restart, leaves no duplicate.
- **Block scan (`block-scan-worker.test.ts`).** The start-slot search,
  including skipped slots. An explicit window is never replaced by an
  earlier unfinished scan. Sharding that covers a range exactly. Crash and
  resume with no gap and no duplicate. A plain `Transfer` that a mint query
  would miss is written. Skipped slots, retries, and non-retryable errors
  from the RPC client.
- **Retry and rate limiting (`retry.test.ts`).** Backoff growth, the cap,
  jitter bounds, which errors retry, and abort, all with fake timers.
- **End to end (`tests/e2e/`).** A stream and a backfill writing to one
  database, delivering the same transaction concurrently, each crashing and
  resuming. The final table is compared to the exact expected rows.
- **Contract (`tests/contract/`).** The real adapters, decoder and block
  scan run against captured Helius responses. See below.

## Verified against live Helius (2026-12-20)

`tests/fixtures/live/README.md` has the full record, the scripts that
produced each capture, and the commands to repeat every run.

- **The decoder matches the chain.** Across 118 successful mainnet
  transactions, the net USDC flow the decoder reports for every token
  account equals the balance change the chain recorded for it.
- **The `Batch` parser follows the token program's source.** The layout
  was first worked out from 2 real mainnet transactions and checked against
  chain balances. On 2026-12-22 it was compared with `process_batch` in
  `solana-program/token` (`pinocchio/program/src/processor/batch.rs`). The
  layout matched. The parser had rejected a batch with accounts left over
  after its last inner instruction, which the program accepts, and that is
  fixed.
- **The block scan is complete where the mint query is not.** Over the same
  11 mainnet slots, the block scan found 50 transactions with USDC
  transfers. `getTransactionsForAddress` on the USDC mint returned 40 of
  them. None of the 10 it missed references the mint account.
- **The compiled workers ran against a real Postgres 14 server.** In the
  recorded run (`../RESULTS.md`, 2026-12-23), the block scan wrote 1,494
  USDC and USDT transfer rows from 40 mainnet slots, and a second run did
  no work. The streaming consumer ran on LaserStream devnet, wrote rows
  with timestamps, and exited cleanly on SIGTERM.
- **Recovery loses nothing, checked against the backfill.** In the same
  run the consumer was stopped for 192 slots and restarted. It resumed from
  its checkpoint and wrote the 13 transfers it had missed. A block scan of
  the same 596 devnet slots into a separate, empty database then produced
  the same 74 rows, identical in every column.
- **The mint-query gap, on larger samples.** In the same run, over 40
  mainnet slots, `getTransactionsForAddress` on the USDC mint returned 554
  of the 627 transactions with a USDC transfer that the block scan found,
  and none that the block scan missed. An earlier run of the same script
  got 1,286 of 1,456.

## Changed after submission (2026-12-23)

One fix, made after the document was sent. The streaming consumer wrote every
token transfer in a matched transaction, including the other leg of a swap,
while the block scan kept only tracked mints. No tracked transfer was lost,
but the two paths stored different rows for the same transaction. On the 200
mainnet transactions saved under `tests/fixtures/live/`, 61 of the 86 with
token transfers also carry transfers of other tokens (188 such rows against
134 for USDC and USDT). All three write paths now apply the same filter,
`onlyTrackedMints` in `src/decode.ts`. Six tests cover it (339 became 345),
and they fail against the code as submitted.

A database filled by the earlier consumer keeps its other-token rows: the
upsert never changes or removes an existing row. Remove them once with
`DELETE FROM token_transfers WHERE mint IS NULL OR mint NOT IN (<tracked mints>)`.

`RESULTS.md` and the video record the run before this change. Its row-for-row
match between the stream and the block scan was on devnet, where the matched
transactions were plain USDC transfers.

## Known limitations

- **Mainnet LaserStream was not tested.** It needs a Business plan. Every
  streaming check ran on devnet, which uses the same API.
- **No full 30-day scan was run.** The largest mainnet run was 40 slots, so
  the cost figures above are estimates.
- **Token-2022 `TransferCheckedWithFee` is not decoded.** USDC and USDT are
  original Token-program mints and do not use it. A Token-2022 mint that
  charges transfer fees would need it.
- **A transfer nothing else explains keeps a null mint.** A plain
  `Transfer` between two token accounts that both exist only inside the
  transaction has no balance record. The decoder resolves its mint from any
  other transfer touching either account. If there is none, the stream
  stores the row with a null mint and the block scan skips it.
- **Mints and burns are not indexed.** They change balances without a
  transfer instruction.
- **Recovery from an outage longer than the replay window is a manual
  runbook**, above. The consumer does not run it for you.
- **No retention job.** Nothing deletes rows older than 30 days.
- **`backfill-worker.ts` is incomplete by design.** It is the cheaper
  option for a mint where missing plain `Transfer`s in history is
  acceptable. The block scan is the backfill of record.
