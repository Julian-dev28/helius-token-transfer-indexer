# Indexing 30 days of token transfers on Solana with Helius

## Recommendation

Run two workers that write to one Postgres table through one decoder.

- **New data:** a streaming consumer on LaserStream, Helius's gRPC stream of transactions, filtered to the tokens you track. It reads only finalized data, so nothing it stores can be rolled back.
- **History:** a one-off backfill that reads every block in the 30-day window through Helius RPC. One pass covers every token you track. Helius bills API usage in credits, and this costs about 12 million of them, roughly 12% of what a Business plan includes each month.
- **Recovery:** every transfer is stored under a key that is the same each time that transfer is read, `(signature, instruction_path)`, and each worker saves its position only after its rows commit. A crash, a reconnect, or an overlap between the two workers re-sends rows that are then ignored. Nothing is lost and nothing is duplicated.

A token is identified on Solana by its mint address, and "mint" below means the token. I did not recommend the cheaper-looking backfill, a transaction-history query by mint (`getTransactionsForAddress`), because I measured it and it misses transfers. The details are in "Backfilling history".

The working code is in [`code/`](https://github.com/Julian-dev28/helius-token-transfer-indexer/tree/main/code) (TypeScript, 345 tests). The snippets below are taken from it, trimmed where marked. The last section lists what I verified against live Helius and what I could not. A recorded live run of the whole pipeline, with its output and a 77-second video, is in [RESULTS.md](https://github.com/Julian-dev28/helius-token-transfer-indexer/blob/main/RESULTS.md).

## Five Solana facts this design depends on

1. **Tokens sit in token accounts, not wallets.** A wallet owns one token account per mint. A transfer moves value between two token accounts, so that is what the index stores.
2. **There are two transfer instructions, and one does not name the token.** `TransferChecked` lists the mint among its accounts. The older `Transfer` lists only source, destination and authority. Any filter that looks for the mint address in a transaction's account list silently misses a transaction that moves the token only through plain `Transfer`s. In my live samples that was 7% to 20% of USDC-moving transactions. This one fact drives both the streaming filter and the backfill choice.
3. **Transfers are often nested.** A swap calls the token program from inside another program, so its transfers appear as inner instructions. A token-program `Batch` instruction can also pack several transfers into one. The decoder walks all three levels.
4. **Slots are not blocks, and they are fast.** A slot is a time window for one block, and some slots are skipped. Mainnet ran at 4.4 to 4.7 slots per second when I measured it on 2026-12-20 (Helius's docs say about 200 ms per slot). Thirty days is 12.06 million slots.
5. **Read at `finalized`.** Since the Alpenglow upgrade (mainnet, 2026-10-21), `confirmed` and `finalized` refer to the same state, with a finality target of about 150 ms. I checked both on mainnet. Alpenglow takes validator votes off chain, and vote transactions stop appearing in blocks that afternoon. In 8 of 8 samples the `confirmed` and `finalized` slots were identical, and `finalized` was at most one slot behind the newest slot. There is no speed reason left to read data that a fork could still drop, so the pipeline never has to undo a row.

## Architecture

```
   LaserStream gRPC                     Helius RPC
   (matchMints, finalized)              getBlocks + getBlock
          │                                   │
          ▼                                   ▼
  streaming consumer                   block-scan backfill
  one update at a time,                N slot ranges in parallel,
  checkpoint after commit              progress after each chunk
          │                                   │
          └──────────┐           ┌────────────┘
                     ▼           ▼
        decode Transfer / TransferChecked / Batch
        upsert on (signature, instruction_path)
                     │
                     ▼
     Postgres: token_transfers, stream_checkpoints,
               block_scan_progress
```

Start the stream first, then the backfill, so the two overlap.

## 1. Streaming new data

**Why LaserStream.** Helius webhooks and WebSockets are scoped to addresses you register. "Every transfer of USDC" is not a fixed list of addresses, because anyone can create a new USDC token account at any time. LaserStream's transaction filter has a `matchMints` option that matches on the mints in a transaction's token balances, not only its account list. That is what catches the plain `Transfer` from fact 2.

```typescript
// src/streaming-consumer.ts
const request: SubscribeRequest = {
  transactions: {
    'major-token-transfers': {
      accountInclude: Object.values(trackedMints), // the USDC and USDT mint addresses
      accountExclude: [],
      accountRequired: [],
      vote: false,
      failed: false,
      matchMints: true, // match token-balance mints, so plain Transfers are included
    },
  },
  blocksMeta: { all: {} }, // block timestamps, delivered separately from transactions
  commitment: CommitmentLevel.FINALIZED,
  fromSlot: startFromSlot !== null ? Number(startFromSlot) : undefined, // the saved checkpoint
};
```

**The decoder.** Each transaction is reduced to its account list, instructions and token balances, then walked for transfers. `instructionPath` is `"2"` for the third top-level instruction and `"2.1"` for the second instruction nested inside it. It is the same every time the transaction is read, which is what makes the key safe to replay.

```typescript
// src/decode.ts (the plain Transfer branch, simplified)
if (discriminator === IX_TRANSFER && ix.accountIndexes.length >= 3) {
  if (ix.data.length < 9) return; // 1-byte opcode + u64 amount; skip truncated data
  const [sourceIdx, destIdx, authorityIdx] = ix.accountIndexes;
  const sourceAccount = tx.accountKeys[sourceIdx!];
  const destAccount = tx.accountKeys[destIdx!];
  if (!sourceAccount || !destAccount) return; // index outside the account list
  // Transfer does not carry the mint: take it from the chain's own record
  // of which token each account holds.
  const bal = balanceByIndex.get(sourceIdx!) ?? balanceByIndex.get(destIdx!);
  events.push({
    signature: tx.signature,
    instructionPath: path,
    mint: bal?.mint ?? null,
    sourceTokenAccount: sourceAccount,
    destinationTokenAccount: destAccount,
    amountRaw: readUInt64LE(ix.data, 1), // bigint: u64 does not fit a JS number
    // ...slot, blockTime, authority, decimals, tokenProgram
  });
}
```

**Ordering is the consumer's job.** The LaserStream SDK calls your callback and does not wait for it. I confirmed this in the SDK source (`helius-laserstream` 2.1.0). If the callback is async, two database writes can be in flight at once, and a later transaction can advance the checkpoint past an earlier one that then fails. The consumer therefore queues updates and handles them strictly one at a time:

```typescript
// src/streaming-consumer.ts (simplified)
const onData = (update: SubscribeUpdate) => {
  if (stopped) return;
  if (pending >= maxPending) return fail('stream is ahead of the database');
  pending++;
  tail = tail.then(async () => {
    pending--;
    if (stopped) return;
    try {
      await upsertTransferEvents(pool, events);                // 1. write the transfers
      await setStreamCheckpoint(pool, consumerName, tx.slot);  // 2. only then move the checkpoint
    } catch (err) {
      await fail('update failed', err); // stop; the restart replays from the checkpoint
    }
  });
};
```

**Timestamps arrive late.** A transaction update carries a slot but no time. The time comes in a separate block update, and on a live devnet capture it arrived after the slot's transactions in 78 of 78 slots. The consumer writes the row first and fills `block_time` when the block update arrives.

## 2. Failures and recovery

| What goes wrong | What the pipeline does | Why it is safe |
|---|---|---|
| Connection drops | The SDK reconnects and replays from the last slot it saw (`replay: true`). | Replayed rows hit the same key and are ignored. |
| A database write fails, or the consumer crashes | The consumer stops and exits non-zero. Your supervisor restarts it, and it subscribes with `fromSlot` set to the saved checkpoint. | The checkpoint only moves after the write commits, so it is never ahead of the data. |
| The database is slower than the stream | The queue is bounded. Past the limit the consumer exits and resumes from its checkpoint. | The SDK has no backpressure, so the alternative is unbounded memory. |
| Outage longer than about 48 hours | LaserStream replays roughly the last 48 hours. An older `fromSlot` is rejected with `OUT_OF_RANGE`. The consumer logs the steps: restart the stream from the current slot, then run the block scan over the missed slot range. | The block scan takes an explicit slot window and writes through the same upsert. |
| Backfill crashes | Each slot range resumes from its saved `next_slot`. | At most one chunk of blocks is re-read. |
| Stream and backfill overlap | Both write. The second write is a no-op. | Same key, same transfer. |

The upsert is the one statement everything above relies on:

```sql
INSERT INTO token_transfers (...) VALUES (...)
ON CONFLICT (signature, instruction_path) DO UPDATE
  SET block_time = EXCLUDED.block_time
  WHERE token_transfers.block_time IS NULL AND EXCLUDED.block_time IS NOT NULL;
```

A conflict never changes a transfer. It can only fill in a missing timestamp. Alert on two things: the checkpoint falling more than a few minutes behind the chain tip, and the consumer restarting repeatedly.

## 3. Backfilling history

**The obvious approach is incomplete.** `getTransactionsForAddress` is Helius's paginated history call, and querying it with the mint address looks ideal. But it returns transactions that reference that address, and a plain `Transfer` does not reference the mint (fact 2). I ran both approaches over the same mainnet slots four times. In the largest run (40 slots) the block scan found 1,456 transactions with USDC transfers, and the mint query returned 1,286 of them. The other runs missed 73 of 627, 43 of 610 and 10 of 50, and the mint query never returned a transaction the block scan had missed. In the first run I checked every missed transaction, and none references the mint. The share moves with what is trading, but the gap is structural. I found no Helius history method that takes a mint and returns every transfer of it.

**So read every block.** `getBlocks` lists the slots that produced a block, and `getBlock` returns each one in full. Every transaction passes through the same decoder as the stream. The slot range is split into shards that run in parallel under one shared rate limiter.

```typescript
// src/block-scan-worker.ts (one shard, simplified)
while (next <= rangeEnd) {
  const windowEnd = Math.min(rangeEnd, next + MAX_GET_BLOCKS_RANGE - 1); // 500,000 slots per call
  const slots = await rpc.getBlocks(next, windowEnd);                    // skipped slots are not listed
  for (let i = 0; i < slots.length; i += chunkSize) {
    const chunk = slots.slice(i, i + chunkSize);
    const perBlock = await Promise.all(chunk.map(async (slot) => {
      const block = await rpc.getBlock(slot);
      if (!block) return [];                                               // slot produced no block
      if (block.blockTime !== null && block.blockTime < cutoffUnixTime) return []; // older than the window
      return transfersInBlock(slot, block, trackedMints);
    }));
    await upsertTransferEvents(pool, perBlock.flat());
    await saveProgress(chunk.at(-1)! + 1); // only after the chunk's rows are committed
  }
  next = windowEnd + 1;
}
```

Two details matter at this scale. First, the scan starts at the exact slot for "30 days ago", found by binary search on `getBlockTime` (30 calls in a live run). Estimating the start from an assumed slot time would have been wrong by days: the old 400 ms figure is about half the real rate. Second, most transactions in a block touch none of your mints, so the worker checks each transaction's token balances and decodes only the ones that do. On five real blocks that cut parsing and decoding from 50 ms to 3 ms per block.

**What it costs.** These are estimates from live measurements, not a completed 30-day run.

| | Block scan (recommended) | `getTransactionsForAddress` by mint |
|---|---|---|
| Coverage | Every transfer | Misses plain `Transfer`s (7% to 20% of transactions in my samples) |
| Calls | ~12.06M `getBlock`, 1 credit each | 10 credits per 100 transactions |
| Credits | ~12M, once, for all mints | ~11M for USDC alone, extrapolated from a 200-transaction sample |
| Time | ~17 hours if it holds the Business limit of 200 requests/s | Not estimated |

Plan for bandwidth too: blocks were 1.4 to 2.5 MB of JSON each (about 0.3 MB when I gzipped them), so the scan downloads several terabytes. LaserStream on mainnet already requires a Business or Professional plan, so the backfill fits inside the plan the stream needs. The `getTransactionsForAddress` worker stays in the repo, labelled incomplete, as the cheap option for a low-volume mint.

## Schema

```sql
CREATE TABLE token_transfers (
    signature                  TEXT NOT NULL,
    instruction_path           TEXT NOT NULL,   -- "2", "2.1", or "2.1/0" inside a Batch
    slot                       BIGINT NOT NULL,
    block_time                 TIMESTAMPTZ,     -- filled when the block's timestamp arrives
    mint                       TEXT,
    source_token_account       TEXT NOT NULL,
    destination_token_account  TEXT NOT NULL,
    authority                  TEXT,
    amount_raw                 NUMERIC(20, 0) NOT NULL,  -- base units; holds a full u64
    decimals                   SMALLINT,
    token_program              TEXT NOT NULL,
    is_transfer_checked        BOOLEAN NOT NULL,
    source                     TEXT NOT NULL CHECK (source IN ('stream', 'backfill')),
    ingested_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (signature, instruction_path)
);
CREATE INDEX ON token_transfers (mint, block_time DESC);
```

One row per transfer instruction, not per transaction, so a swap that moves a token twice produces two rows. "Last 30 days" is a rolling window: partition by day on `block_time` and drop old partitions, or run a scheduled delete. Neither is in the sample.

## What I verified, and what I did not

**Verified on live Helius (2026-12-20 to 2026-12-23).** The captured responses are saved in the repo and replayed by the test suite, with scripts to capture them again.

- **The decoder matches the chain.** For 118 successful mainnet transactions, the net USDC flow the decoder reports for each token account equals the balance change the chain recorded. This check is how I found the `Batch` instruction: 2 of 200 real transactions used it, and my first decoder ignored it. I then read the token program's source, which confirmed the byte layout and showed one valid case my parser rejected, now fixed.
- **The backfill runs against mainnet.** In one run it located the 30-day start slot. In a separate run over 40 recent slots, into a real Postgres server, it wrote 1,494 USDC and USDT transfer rows, and a second run over the same slots did no work.
- **The streaming consumer runs against LaserStream on devnet.** Every row it wrote had a timestamp, and it shut down cleanly.
- **Recovery loses nothing, checked against the backfill.** I stopped the consumer for 192 slots and restarted it. It resumed from its checkpoint and wrote the 13 transfers it had missed. I then block-scanned the same 596 devnet slots into a separate, empty database. The two tables held the same 74 rows, identical in every column.
- **The mint-query gap**, as described above.

**Not verified.**

- **Mainnet LaserStream.** It needs a Business plan. The streaming checks ran on devnet, which uses the same API.
- **A full 30-day backfill.** My largest mainnet run was 40 slots, so the runtime and credit figures are estimates.
- **A dropped connection.** I tested a full restart. I did not exercise the SDK's own reconnect.
- **Token-2022 fee transfers.** `TransferCheckedWithFee` is not decoded. USDC and USDT do not use it, but a fee-charging Token-2022 mint would need it.

## Questions I would ask before building

- **Which mints, exactly?** Look-alike tokens share names and symbols, so the list should be mint addresses. The sample tracks USDC and USDT, checked against Circle's and Tether's own pages.
- **Does "transfer" include mints and burns?** They change supply without a transfer instruction. The sample indexes transfers only.
- **Do you query by wallet?** The table stores token accounts. Adding owner wallet columns is a small change, because the data is already in each transaction.
- **How fresh, and how complete?** Seconds-fresh and complete is what this design gives. If history can do without plain `Transfer`s, the backfill can be cheaper for low-volume mints.
