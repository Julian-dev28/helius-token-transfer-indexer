# Results: one recorded live run

This is the output of one run of [`code/scripts/demo.sh`](code/scripts/demo.sh), recorded on 2026-12-22 at 23:39 UTC. The script runs the test suite, then the real compiled workers against live Helius and a throwaway local Postgres. Nothing below is edited except that the terminal colour codes are removed.

![Recorded run of the demo script](demo/demo.gif)

The same recording as a video: [`demo/demo.mp4`](demo/demo.mp4) (75 seconds). The run itself took 5 minutes 22 seconds. In the recording, each wait is cut to 7 seconds.

## What it shows

| The customer's problem | What the run shows | Step |
|---|---|---|
| Backfilling history | The block scan wrote 3,449 USDC and USDT transfers from 40 mainnet slots. A second run did no work. | 2, 2b |
| Backfilling history | Why a block scan: the cheaper history query missed 170 of 1,456 transactions with a USDC transfer. | 2c |
| Streaming new data | The consumer wrote transfers from LaserStream into Postgres, each with a timestamp, and stopped cleanly. | 3 |
| Failures and recovery | The consumer was down for 222 slots. On restart it resumed from its checkpoint and wrote the 6 transfers it had missed. | 4, 5 |
| All three together | An independent block scan of the same 640 slots produced the same 23 rows as the stream, identical in every column. | 6 |

## What it does not show

- **The stream ran on devnet, not mainnet.** LaserStream on mainnet needs a Helius Business plan. Devnet uses the same API, with far fewer transfers.
- **The backfill covered 40 mainnet slots, not 30 days.** A full backfill is about 12 million slots and about 12 million credits.
- **The outage was 45 seconds.** It was a process restart, not a dropped connection, and it was well inside LaserStream's replay window of about 48 hours.

## The run

Environment: Node 22, Postgres 14.20, a free Helius plan, macOS.

### Setup and tests

The suite runs offline against saved Helius responses, so it needs no API key.

```text
== Setup: build, and start an empty throwaway Postgres ==
ready: Postgres 14.20 (Homebrew), three empty databases
```

```text
== 1. Tests: typecheck, then the full suite with coverage (offline, no API key needed) ==
 RUN  v5.1.2 .
 Test Files  12 passed (12)
      Tests  339 passed (339)
 % Coverage report from v8
No files with missing coverage.
7 files fully covered.
=============================== Coverage summary ===============================
Statements   : 100% ( 555/555 )
Branches     : 100% ( 381/381 )
Functions    : 100% ( 96/96 )
Lines        : 100% ( 460/460 )
================================================================================
```

### Backfill, on mainnet

The worker scans every block in the window and decodes each transfer of a tracked token. `plain_transfer` counts the older `Transfer` instruction, which does not name the token. `missing_time` counts rows without a block timestamp.

```text
== 2. Backfill: block-scan 40 recent mainnet slots for USDC and USDT ==
block scan (window): 2 range(s), slots 484785497 to 484785536
[484785497-484785516] done: 20 blocks, 2263 transfer rows written
[484785517-484785536] done: 20 blocks, 1186 transfer rows written
 token | transfer_rows | transactions | slots | plain_transfer | transfer_checked | missing_time 
-------+---------------+--------------+-------+----------------+------------------+--------------
 USDC  |          3082 |         1456 |    40 |           1435 |             1647 |            0
 USDT  |           367 |          185 |    37 |            235 |              132 |            0
(2 rows)

   signature   | path |   slot    |       block_time       | token |  amount  | from_account | to_account 
---------------+------+-----------+------------------------+-------+----------+--------------+------------
 2DQgPEGBg9... | 0.11 | 484785497 | 2026-12-22 23:39:19+00 | USDT  | 4.474346 | ETiLBp...    | qZGfSM...
 2DQgPEGBg9... | 0.5  | 484785497 | 2026-12-22 23:39:19+00 | USDC  | 4.469739 | DEtGQz...    | G6iwGM...
 2DQgPEGBg9... | 0.7  | 484785497 | 2026-12-22 23:39:19+00 | USDC  | 4.469739 | G6iwGM...    | 6nMF76...
 2DQgPEGBg9... | 0.8  | 484785497 | 2026-12-22 23:39:19+00 | USDT  | 4.474346 | J9WJF4...    | ETiLBp...
 2ntTQZrnj5... | 1.1  | 484785497 | 2026-12-22 23:39:19+00 | USDC  | 0.000832 | HbYjRz...    | BdZwMn...
(5 rows)
```

Running the same command again finds the saved progress and does nothing.

```text
== 2b. Idempotent: run the same backfill again ==
block scan (window): 2 range(s), slots 484785497 to 484785536
[484785497-484785516] already done
[484785517-484785536] already done
rows before the second run: 3449, after: 3449
```

Then the cheaper alternative, for the same 40 slots. `getTransactionsForAddress` on the USDC mint returns only transactions that reference the mint address, so it misses transactions that move USDC with plain `Transfer` instructions alone. It found nothing the block scan missed.

```text
== 2c. Why a block scan: ask getTransactionsForAddress(USDC mint) for the same slots ==
mint query returned 1644 transactions that reference the USDC mint
transactions with a USDC transfer, slots 484785497 to 484785536
┌─────────────────────────────────────┬────────┐
│ (index)                             │ Values │
├─────────────────────────────────────┼────────┤
│ found by block scan                 │ 1456   │
│ found by mint query                 │ 1286   │
│ found by both                       │ 1286   │
│ only block scan (mint query missed) │ 170    │
│ only mint query (block scan missed) │ 0      │
└─────────────────────────────────────┴────────┘
```

### Stream, failure and recovery, on devnet

The consumer subscribes to LaserStream with the `matchMints` filter and writes each transfer, then its checkpoint.

```text
== 3. Stream: run the consumer on LaserStream devnet, tracking devnet USDC ==
consumer ran for 60 s, stopped with SIGTERM, exit code 0
 transfer_rows | transactions | first_slot | last_slot | missing_time 
---------------+--------------+------------+-----------+--------------
             8 |            7 |  536032061 | 536032234 |            0
(1 row)

saved checkpoint: slot 536032234
```

The consumer is stopped, and the chain keeps producing blocks.

```text
== 4. Failure: the consumer stays down for 45 s while the chain moves on ==
checkpoint is slot 536032234, the chain is at slot 536032456: 222 slots were missed
```

On restart the consumer reads its checkpoint and subscribes from that slot, so LaserStream replays what it missed.

```text
== 5. Recovery: restart the consumer. It resumes from its checkpoint and replays the gap ==
consumer ran for 60 s, stopped with SIGTERM, exit code 0
 rows_before_outage | rows_recovered_from_outage | rows_after_restart | total_rows 
--------------------+----------------------------+--------------------+------------
                  8 |                          6 |                 11 |         25
(1 row)

checkpoint moved from slot 536032234 to slot 536032702
```

### Cross-check: the stream against the backfill

This step answers "did the stream, or the replay, lose or duplicate anything?" The block scan reads the same devnet slots through a different API (`getBlock`, not LaserStream) into a separate, empty database. The script then compares the two tables on every column that describes a transfer: signature, instruction path, slot, block time, mint, both token accounts, authority, amount, decimals, token program and instruction type.

```text
== 6. Cross-check: block-scan the same devnet slots into a separate, empty database ==
block scan (window): 2 range(s), slots 536032062 to 536032701
[536032062-536032381] done: 320 blocks, 10 transfer rows written
[536032382-536032701] done: 316 blocks, 13 transfer rows written
slots 536032062 to 536032701
rows written by the stream (with the outage and replay): 23
rows written by the block scan:                          23
RESULT: the two tables are identical, row for row and column for column
```

## Run it yourself

```bash
cd code
npm install --ignore-scripts
cp .env.example .env.local   # then set HELIUS_API_KEY; a free key works
scripts/demo.sh
```

It needs the Postgres command-line tools (`initdb`, `pg_ctl`, `createdb`, `psql`) on your PATH. It is read-only on chain, uses roughly 1,000 Helius credits, and deletes its database when it finishes. The numbers will differ on each run, because it reads the newest blocks.
