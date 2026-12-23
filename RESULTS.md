# Results: one recorded live run

This is the output of one run of [`code/scripts/demo.sh`](code/scripts/demo.sh), recorded on 2026-12-23 at 02:16 UTC. Nothing below is edited except that the terminal colour codes are removed.

![Recorded run of the demo script](demo/demo.gif)

The same recording as a video: [`demo/demo.mp4`](demo/demo.mp4) (77 seconds). The run itself took 4 minutes 55 seconds. In the recording, each wait is cut to 7 seconds.

## How to read it

The run has three parts, and only the first is offline.

| Part | Where it runs | What it uses |
|---|---|---|
| A. Tests | **Offline.** No network and no API key. | Saved Helius responses and an in-memory Postgres |
| B. Backfill | **Live, Solana mainnet** | Helius RPC (`getBlocks`, `getBlock`) and a real local Postgres |
| C. Stream, crash and recovery | **Live, Solana devnet** | Helius LaserStream and the same local Postgres |

Part C runs on devnet because LaserStream on mainnet needs a Helius Business plan. Devnet uses the same API, with far fewer transfers.

Each step's heading carries the same label: `[OFFLINE]`, `[LIVE mainnet]` or `[LIVE devnet]`.

## What it shows

| The customer's problem | What the run shows | Step |
|---|---|---|
| Backfilling history | The block scan wrote 1,494 USDC and USDT transfers from 40 mainnet slots. A second run changed nothing. | B1, B2 |
| Backfilling history | Why a block scan: the cheaper history query missed 73 of 627 transactions with a USDC transfer. | B3 |
| Streaming new data | The consumer wrote transfers from LaserStream into Postgres, each with a timestamp, and stopped cleanly. | C1 |
| Failures and recovery | The consumer was down for 192 slots. On restart it resumed from its checkpoint and wrote the 13 transfers it had missed. | C2, C3 |
| All three together | An independent block scan of the same 596 slots produced the same 74 rows as the stream, identical in every column. | C4 |

The run ends with a summary. `PASS` lines are checks the script enforces: it exits with an error if one fails. `INFO` lines are measurements.

## What it does not show

- **The stream ran on devnet, not mainnet.**
- **The backfill covered 40 mainnet slots, not 30 days.** A full backfill is about 12 million slots and about 12 million credits.
- **The outage was 45 seconds.** It was a process restart, not a dropped connection, and it was well inside LaserStream's replay window of about 48 hours.

## The run

Environment: Node 22, Postgres 14.20, a free Helius plan, macOS.

```text
== Token-transfer indexer: one live run ==
Part A runs offline. Parts B and C call the real Helius APIs and read the newest blocks.

  A. Tests                        OFFLINE  no network, no API key: replays saved Helius responses
  B. Backfill                     LIVE     Solana mainnet, through Helius RPC
  C. Stream, crash and recovery   LIVE     Solana devnet, through Helius LaserStream
                                           (LaserStream on mainnet needs a paid plan)

Every row is written to a throwaway local Postgres that is deleted at the end.
```

```text
== Setup [local]: compile the workers and start an empty Postgres ==
ready: Postgres 14.20 (Homebrew)
empty databases: mainnet_backfill, devnet_stream, devnet_backfill
```

### Part A: tests, offline

The suite replays saved Helius responses, so it needs no network and no API key.

```text
== A. Tests [OFFLINE]: typecheck, then the full suite with coverage ==
running the test suite ...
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

### Part B: backfill, live on mainnet

From here on the run calls the real Helius APIs. The worker scans every block in the window and decodes each transfer of a tracked token. `plain_transfer` counts the older `Transfer` instruction, which does not name the token. `without_timestamp` counts rows that have no block time.

```text
== B1. Backfill [LIVE mainnet]: scan 40 recent slots for USDC and USDT transfers ==
the newest finalized mainnet slot is 484829042
block scan (window): 2 range(s), slots 484828982 to 484829021
[484828982-484829001] done: 20 blocks, 760 transfer rows written
[484829002-484829021] done: 20 blocks, 734 transfer rows written
 token | transfer_rows | transactions | slots | plain_transfer | transfer_checked | without_timestamp 
-------+---------------+--------------+-------+----------------+------------------+-------------------
 USDC  |          1332 |          627 |    40 |            582 |              750 |                 0
 USDT  |           162 |           92 |    33 |            102 |               60 |                 0
(2 rows)

the first 5 rows:
   signature   | path |   slot    |       block_time       | token |  amount   | from_account | to_account 
---------------+------+-----------+------------------------+-------+-----------+--------------+------------
 24e5ZTR1jd... | 2    | 484828982 | 2026-12-23 02:16:25+00 | USDC  |  0.081737 | BWocXa...    | HrTf9C...
 2amHn5vG3k... | 1    | 484828982 | 2026-12-23 02:16:25+00 | USDC  | 66.409847 | mSH4cj...    | 8SYn3J...
 2amHn5vG3k... | 2.1  | 484828982 | 2026-12-23 02:16:25+00 | USDC  | 66.409847 | 8SYn3J...    | 8qPxYr...
 2amHn5vG3k... | 2.6  | 484828982 | 2026-12-23 02:16:25+00 | USDC  | 66.413706 | Hg8JeP...    | 8SYn3J...
 2amHn5vG3k... | 2.9  | 484828982 | 2026-12-23 02:16:25+00 | USDC  |  0.000000 | 8SYn3J...    | EhkNRQ...
(5 rows)
```

Running the same command again finds the saved progress and does nothing.

```text
== B2. Backfill [LIVE mainnet]: run the same scan again. It should do nothing ==
block scan (window): 2 range(s), slots 484828982 to 484829021
[484828982-484829001] already done
[484829002-484829021] already done
rows before the second run: 1494, after: 1494
```

Then the cheaper alternative, for the same 40 slots. `getTransactionsForAddress` on the USDC mint returns only transactions that reference the mint address, so it misses transactions that move USDC with plain `Transfer` instructions alone.

```text
== B3. Backfill [LIVE mainnet]: compare with the cheaper history query, same slots ==
asking getTransactionsForAddress for the USDC mint ...
the mint query returned 856 transactions that reference the USDC mint
transactions with a USDC transfer in slots 484828982 to 484829021:
  found by the block scan:             627
  found by the mint query:             554
  found by both:                       554
  missed by the mint query:             73
  missed by the block scan:              0
```

### Part C: stream, crash and recovery, live on devnet

The consumer subscribes to LaserStream with the `matchMints` filter and writes each transfer, then its checkpoint.

```text
== C1. Stream [LIVE devnet]: run the consumer, tracking devnet USDC ==
consumer started. Letting it run for 60 s ...
sent SIGTERM. The consumer exited with code 0
 transfer_rows | transactions | first_slot | last_slot | without_timestamp 
---------------+--------------+------------+-----------+-------------------
             5 |            5 |  536071354 | 536071508 |                 0
(1 row)

saved checkpoint: slot 536071508
```

The consumer is stopped, and the chain keeps producing blocks.

```text
== C2. Crash [LIVE devnet]: the consumer stays stopped while the chain moves on ==
consumer is stopped. Waiting 45 s ...
checkpoint is slot 536071508, the chain is now at slot 536071700: 192 slots were missed
```

On restart the consumer reads its checkpoint and subscribes from that slot, so LaserStream replays what it missed.

```text
== C3. Recovery [LIVE devnet]: restart the consumer. It should resume from its checkpoint ==
consumer started. Letting it run for 60 s ...
sent SIGTERM. The consumer exited with code 0
 rows_before_outage | rows_recovered_from_outage | rows_after_restart | total_rows 
--------------------+----------------------------+--------------------+------------
                  5 |                         13 |                 58 |         76
(1 row)

checkpoint moved from slot 536071508 to slot 536071951
```

The last step answers "did the stream, or the replay, lose or duplicate anything?" The block scan reads the same devnet slots through a different API (`getBlock`, not LaserStream) into a separate, empty database. The script then compares the two tables on every column that describes a transfer: signature, instruction path, slot, block time, mint, both token accounts, authority, amount, decimals, token program and instruction type.

```text
== C4. Cross-check [LIVE devnet]: read the same slots a second way and compare ==
The stream's rows came from LaserStream, with a crash in the middle.
Now the block scan reads slots 536071355 to 536071950 through getBlock into a separate, empty database.
block scan (window): 2 range(s), slots 536071355 to 536071950
[536071355-536071652] done: 298 blocks, 16 transfer rows written
[536071653-536071950] done: 294 blocks, 58 transfer rows written
rows written by the stream, crash and replay included: 74
rows written by the block scan:                        74
the two tables are identical, row for row and column for column
```

### Summary

```text
== Summary ==
PASS  A   offline       339 tests passed, line coverage 100%
PASS  B1  live mainnet  backfill wrote 1494 transfer rows from 40 slots
PASS  B2  live mainnet  running it again changed nothing (1494 rows)
INFO  B3  live mainnet  the cheaper mint query missed 73 of 627 USDC transactions
PASS  B3  live mainnet  the block scan missed none that the mint query found
PASS  C1  live devnet   stream wrote 5 transfer rows and exited cleanly
INFO  C3  live devnet   after 192 missed slots, the restart wrote 13 rows from the outage
PASS  C4  live devnet   stream table = independent block-scan table (74 rows, every column)

PASS lines are checks this script enforces. INFO lines are measurements.
Stopping Postgres and deleting the throwaway databases.
```

## Run it yourself

```bash
cd code
npm install --ignore-scripts
cp .env.example .env.local   # then set HELIUS_API_KEY; a free key works
scripts/demo.sh
```

It needs the Postgres command-line tools (`initdb`, `pg_ctl`, `createdb`, `psql`) on your PATH. It is read-only on chain, uses roughly 1,000 Helius credits, and deletes its databases when it finishes. The numbers will differ on each run, because it reads the newest blocks.
