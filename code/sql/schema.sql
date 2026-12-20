-- Token transfer indexer schema.
-- One row per Transfer/TransferChecked *instruction* (top-level or inner),
-- not per transaction and not per net balance change -- see the design doc,
-- "Schema", for why instruction-level is the right grain here.

CREATE TABLE IF NOT EXISTS token_transfers (
    signature                TEXT         NOT NULL,
    -- "2" for top-level instruction #2, "2.1" for its 2nd inner instruction,
    -- "2.1/0" for the 1st transfer inside a Batch instruction at "2.1".
    instruction_path          TEXT         NOT NULL,
    slot                      BIGINT       NOT NULL,
    -- A stream row is written with null and filled when the slot's block
    -- meta arrives (LaserStream delivers it after the slot's transactions).
    -- Backfill rows have it from the start (the block carries it).
    block_time                TIMESTAMPTZ,
    -- Null only in the rare case a legacy Transfer's mint could not be
    -- resolved from either side's pre/post token balance snapshot.
    mint                       TEXT,
    source_token_account       TEXT         NOT NULL,
    destination_token_account  TEXT         NOT NULL,
    authority                  TEXT,
    amount_raw                 NUMERIC(20, 0) NOT NULL, -- base units; u64 range fits in NUMERIC(20,0)
    decimals                   SMALLINT,
    token_program              TEXT         NOT NULL,   -- SPL Token or Token-2022 program id
    is_transfer_checked        BOOLEAN      NOT NULL,
    source                     TEXT         NOT NULL CHECK (source IN ('stream', 'backfill')),
    ingested_at                 TIMESTAMPTZ  NOT NULL DEFAULT now(),

    -- The idempotency key: a transaction signature is unique once a block
    -- finalizes, and the instruction path is unique within that one
    -- transaction, so this key is stable across re-delivery from either
    -- ingestion path (a stream reconnect replaying a slot, or a backfill
    -- page overlapping the live stream's cutover point).
    PRIMARY KEY (signature, instruction_path)
);

-- Primary query pattern: "transfers of mint X in the last N days".
CREATE INDEX IF NOT EXISTS token_transfers_mint_time_idx
    ON token_transfers (mint, block_time DESC);

-- Secondary pattern: "transfers touching this token account" (an exchange's
-- hot wallet ATA, for example).
CREATE INDEX IF NOT EXISTS token_transfers_source_account_idx
    ON token_transfers (source_token_account);
CREATE INDEX IF NOT EXISTS token_transfers_dest_account_idx
    ON token_transfers (destination_token_account);

-- Ordering/replay queries and reorg bookkeeping key off slot, not block_time.
CREATE INDEX IF NOT EXISTS token_transfers_slot_idx ON token_transfers (slot);

-- One row per live-stream consumer. last_slot is the recovery checkpoint:
-- on restart, the consumer resumes LaserStream with fromSlot = last_slot
-- (see streaming-consumer.ts). Only ever moves forward (enforced in the
-- application's UPSERT, not here, since Postgres has no "greatest of
-- existing and new" constraint short of a trigger).
CREATE TABLE IF NOT EXISTS stream_checkpoints (
    consumer_name TEXT PRIMARY KEY,
    last_slot     BIGINT NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per tracked mint's backfill job. cursor_token is
-- getTransactionsForAddress's opaque "slot:position" paginationToken, so a
-- crashed backfill resumes from its last fetched page instead of restarting
-- a mint's entire 30-day history.
CREATE TABLE IF NOT EXISTS backfill_progress (
    mint             TEXT PRIMARY KEY,
    cursor_token     TEXT,
    -- Unix seconds: entries older than this (pagination is newest-first)
    -- end the job. Recorded per run so a resumed job keeps the *original*
    -- cutoff rather than sliding it forward every retry.
    cutoff_unix_time BIGINT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'done', 'failed')),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per slot range of the block-scan backfill (src/block-scan-worker.ts).
-- next_slot is the resume point: every slot below it in the range has been
-- scanned and its transfers committed. A range is a shard; several ranges
-- run in parallel and resume independently.
CREATE TABLE IF NOT EXISTS block_scan_progress (
    range_start      BIGINT NOT NULL,
    range_end        BIGINT NOT NULL,
    next_slot        BIGINT NOT NULL,
    -- Unix seconds: blocks older than this are skipped. Recorded per range so
    -- a resumed scan keeps the original cutoff rather than sliding it forward.
    cutoff_unix_time BIGINT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'done')),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (range_start, range_end)
);
