# Live captures and live runs

Real Helius responses, not hand-built fakes, captured on 2026-12-20 with
the scripts in `scripts/live/`. Each script reads `HELIUS_API_KEY` and the
endpoint variables from the environment and never writes the key to disk.
Every script is read-only on chain: no wallet, no transactions sent.

## Re-capturing

```bash
node --env-file=.env.local scripts/live/capture-mainnet.mjs
node --env-file=.env.local scripts/live/capture-laserstream-devnet.mjs 4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU 90
node --env-file=.env.local scripts/live/check-mint-query-coverage.mjs <slot>
node --env-file=.env.local scripts/live/measure-block-scan.mjs
```

A re-capture returns the newest slots, so the counts below will differ. The
tests assert properties that hold for any capture (shape, encoding, the
balance check), not these specific counts.

## Files

| File | What it is | Used by |
|---|---|---|
| `helius-mainnet-usdc-page{1,2}.json` | Two JSON-RPC responses from `getTransactionsForAddress` on the mainnet USDC mint (`full`, `json`, `maxSupportedTransactionVersion: 1`, `desc`, `finalized`, `limit: 100`). 200 transactions (15 legacy, 50 v0, 135 v1) in slots 483,732,186 to 483,732,198. `meta.logMessages` is removed to keep the files small, since nothing reads it. Everything else is as returned. | `tests/contract/helius-mainnet.contract.test.ts` |
| `helius-mainnet-block-{483732190,483732192}-usdc.json` | Two mainnet blocks from `getBlock`, reduced to the transactions that hold a USDC token account, with `logMessages` removed. Each file's `note` field says so. | `tests/contract/block-scan-mainnet.contract.test.ts` |
| `laserstream-devnet-usdc.json` | The first 25 transaction updates from 90 seconds of a LaserStream devnet subscription on the devnet USDC mint, with the request `buildSubscribeRequest()` builds. Byte fields are stored as Node Buffer JSON. | `tests/contract/laserstream-devnet.contract.test.ts` |
| `laserstream-devnet-usdc-arrival-order.json` | The arrival order of every update in those 90 seconds: 89 transaction updates and 370 block-meta updates, across 78 slots with transactions. | same |
| `item3-result-<slot>.json` | For one mainnet block: every successful transaction that changed a USDC balance, whether it references the USDC mint account, and whether `getTransactionsForAddress(mint)` returned it. | Evidence only. It describes the API, not this code, so it is not a test. |

## What the captures showed

1. **Response shape.** Every `getTransactionsForAddress` item is `{slot, transactionIndex, blockTime, transaction: {signatures, message}, meta, version}`. There is no top-level `signature`.
2. **Instruction data is base58.** All 2,286 instruction `data` strings use only base58 characters.
3. **v1 transactions are the majority.** 135 of 200. Without `maxSupportedTransactionVersion: 1` they are not returned.
4. **The decoder matches the chain.** For the 118 successful mainnet transactions (125 USDC transfers), the net USDC flow the decoder reports for every token account equals that account's post-minus-pre balance in the transaction's metadata. 82 of the 200 had failed and moved nothing.
5. **p-token `Batch`.** 2 of the 200 transactions move USDC through a `Batch` instruction (opcode 255), which packs several transfers into one. The balance check failed until the decoder parsed it. The layout was worked out from these transactions and confirmed against balances. On 2026-12-22 it was compared with the token program's source (`process_batch` in `solana-program/token`, `pinocchio/program/src/processor/batch.rs`): the layout matched, and the parser was changed to accept accounts left over after the last inner instruction, as the program does.
6. **The mint query misses transactions.** Across 5 blocks, 19 successful transactions changed a USDC balance. `getTransactionsForAddress(USDC mint)` returned the 15 that reference the mint account and none of the 4 that do not.
7. **Block meta arrives after transactions.** On LaserStream devnet, in 78 of 78 slots.

## Live runs of the real workers

These run the compiled workers, not test doubles. `npm run build` first.

```bash
node --env-file=.env.local scripts/live/smoke-block-scan.mjs       # mainnet, about 60 credits
node --env-file=.env.local scripts/live/smoke-stream-devnet.mjs 60 # LaserStream devnet, 60 seconds
```

Both write to an in-process Postgres (pglite), so they need no database
server.

**Block scan on mainnet.**

- `findStartSlot()` located the 30-day cutoff in 30 `getBlockTime` calls: slot 471,681,369 with the tip at 483,745,922, which is 12,064,554 slots to scan. The block at that slot is 0 seconds past the cutoff, and the block before it is 1 second short of it.
- `scanSlotRange()` over slots 483,732,187 to 483,732,197 (the slots the two captured pages cover completely) scanned 11 blocks and wrote 84 USDC transfer rows.
- Compared by transaction: the block scan found 50 transactions with USDC transfers. The mint query's pages hold 40 of them. 10 were found only by the block scan, and none only by the mint query.
- A second run over the same range was skipped as already done.

**Streaming consumer on LaserStream devnet** (two runs, 75 and 60 seconds).

| | Run 1 | Run 2 |
|---|---|---|
| Transaction updates received | 55 | 33 |
| Block-meta updates received | 301 | 244 |
| Transfer rows written | 17 | 9 |
| Rows with a block time | 17 | 9 |
| Plain `Transfer` / `TransferChecked` | 2 / 15 | 1 / 8 |
| Checkpoint at shutdown | the last slot written | the last slot written |
| Exit code | 0 | 0 |

In run 1, one delivered transaction did not have the mint in its account
list, so it arrived only because of `matchMints`. More updates arrive than
rows are written because `matchMints` also delivers transactions that hold
a USDC account without transferring USDC.

**Both entrypoints against a real Postgres 14 server.** These used
`dist/block-scan-worker.js` and `dist/streaming-consumer.js` with
`RUN_LIVE=true`, as in the code README's "Running it for real".

- Block scan, mainnet, `BLOCK_SCAN_FROM_SLOT=483732187 BLOCK_SCAN_TO_SLOT=483732226`, 2 shards: 40 blocks in 11.6 seconds at 8 requests per second, 607 rows (534 USDC, 73 USDT) from 280 transactions, 269 plain `Transfer` and 338 `TransferChecked`, every row with a block time. Both ranges ended `done`. A second run reported both ranges already done and the row count stayed 607.
- Streaming consumer, devnet, 70 seconds then SIGTERM: 14 rows from 12 transactions, all with a block time, exit code 0, checkpoint at slot 535,093,423.
- **Recorded demo run** (`scripts/demo.sh`, 2026-12-23 02:16 UTC; full output in `RESULTS.md` at the repo root, video in `demo/`). Mainnet block scan of slots 484,828,982 to 484,829,021: 1,494 rows (1,332 USDC from 627 transactions, 162 USDT from 92), every row with a block time; a second run changed nothing. `getTransactionsForAddress` on the USDC mint for the same slots returned 856 transactions, of which 554 had a USDC transfer: all 554 were also found by the block scan, which found 73 more. Devnet stream: 5 rows in 60 seconds, then stopped for 192 slots, then restarted for 60 seconds (13 rows from the missed slots, 58 after). A block scan of devnet slots 536,071,355 to 536,071,950 (592 blocks) into a separate, empty database produced 74 rows, and the stream's 74 rows for those slots were identical in every compared column.
- **Earlier recorded run of the same demo** (2026-12-22 23:39 UTC; its output is `RESULTS.md` at commit `02a72fa`). It was re-recorded only because the script's step labels were unclear; the checks were the same. Mainnet slots 484,785,497 to 484,785,536: 3,449 rows; the mint query found 1,286 of the 1,456 transactions with a USDC transfer that the block scan found, and none the block scan missed. Devnet: stopped for 222 slots, 6 rows recovered, and the stream's 23 rows over 640 slots matched an independent block scan exactly.
- **Unrecorded run of the same script, minutes before that.** Mainnet slots 484,784,247 to 484,784,286: 1,268 rows; the mint query found 567 of the 610 transactions with a USDC transfer that the block scan found, and none the block scan missed. Its output was not saved in the repo.
- **Mint-query gap across runs:** 10 of 50 missed (11 slots, 2026-12-20), then 43 of 610, 170 of 1,456 and 73 of 627 (40 slots each, 2026-12-22 and 2026-12-23). That is 20%, 7%, 12% and 12%.
- **Restart and replay.** With the consumer stopped, devnet advanced to slot 535,093,736, which is 313 slots past the checkpoint. The consumer was started again for 40 seconds. It wrote 10 rows from the slots it had missed and 1 from after the restart. There were no duplicate keys and no rows without a block time. The checkpoint ended at 535,093,846.

## Measurements used in the cost estimate

- **Slot rate:** 4.40 slots per second over 20 seconds of wall clock, and 4.65 to 4.73 from `getRecentPerformanceSamples`.
- **Recent blocks (5):** 1.38 MB of JSON on average, 0.30 MB when gzipped locally.
- **30-day-old blocks (3):** 2.3 to 2.5 MB of JSON, 343 to 381 transactions, 0.55 to 0.77 seconds per `getBlock`.
- **CPU:** parsing and decoding one block took 50 ms before the tracked-mint pre-filter and 2.8 ms after it, with the same transfers found.
- **`getBlocks`:** rejects a range wider than 500,000 slots.
- **Commitment gap** (`scripts/live/check-commitment-gap.mjs`, mainnet, epoch 1119): in 8 of 8 samples the `confirmed` slot equalled the `finalized` slot, and the `processed` slot was 0 or 1 slots ahead.
- **Alpenglow activation date** (`scripts/live/check-vote-transactions.mjs`, mainnet, run 2026-12-22). SIMD-0326 says Alpenglow votes are no longer on-chain transactions, so the script counts transactions that touch the Vote program. All 15 blocks sampled from 2026-09-15 up to 13:36:05 UTC on 2026-10-21 (the first slots of epoch 1064) carried vote transactions, between 63 and 996 each. None of the 5 blocks sampled from 18:00 UTC on 2026-10-21 to 2026-12-20 carried any. That agrees with the reported activation on 2026-10-21 in epoch 1064, and narrows the switch to between 13:36 and 18:00 UTC.

## Not covered

- **Mainnet LaserStream.** It needs a Business plan.
- **A full 30-day scan.**
- **A reconnect inside one process.** The restart above is a new process reading its checkpoint. The SDK's own reconnect was not exercised.
