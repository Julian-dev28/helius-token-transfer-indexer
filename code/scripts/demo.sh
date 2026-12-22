#!/usr/bin/env bash
# Live end-to-end demo. Runs the tests, then the real compiled workers against
# Helius and a throwaway local Postgres, and prints what happened.
# Read-only on chain. The database is created in a temp folder and deleted at the end.
#
# Needs: `npm install` done, .env.local with HELIUS_API_KEY (a free key works),
#        and the Postgres tools initdb, pg_ctl, createdb and psql on PATH.
# Cost:  roughly 1,000 Helius credits. Takes about 6 minutes.
# Usage: scripts/demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."

USDC=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v
USDT=Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB
DEVNET_USDC=4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU # Circle's USDC on devnet
STREAM_SECONDS="${DEMO_STREAM_SECONDS:-60}"
OUTAGE_SECONDS="${DEMO_OUTAGE_SECONDS:-45}"
PORT="${DEMO_PG_PORT:-54329}"
PGDIR="$(mktemp -d)"
export PGHOST=localhost PGPORT="$PORT" PGUSER=demo PGTZ=UTC


say() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
sql() { psql -X -q -P pager=off -c "$1"; }
val() { psql -X -q -At -c "$1"; }
use_db() { export PGDATABASE="$1" DATABASE_URL="postgres://demo@localhost:$PORT/$1"; }
finalized_slot() { node --env-file=.env.local scripts/live/finalized-slot.mjs "$1"; }
cleanup() { pg_ctl -D "$PGDIR/data" -m fast stop >/dev/null 2>&1 || true; rm -rf "$PGDIR"; }
trap cleanup EXIT

# Runs the streaming consumer on LaserStream devnet for $1 seconds, then sends SIGTERM.
run_stream() {
  LASERSTREAM_ENDPOINT=https://laserstream-devnet-ewr.helius-rpc.com TRACKED_MINTS="USDC=$DEVNET_USDC" \
    RUN_LIVE=true node --env-file=.env.local dist/streaming-consumer.js &
  local pid=$!
  sleep "$1"
  kill -TERM "$pid"
  local code=0
  wait "$pid" || code=$?
  echo "consumer ran for $1 s, stopped with SIGTERM, exit code $code"
}

say "Setup: build, and start an empty throwaway Postgres"
npm run build --silent
initdb -D "$PGDIR/data" -U demo -A trust >/dev/null
pg_ctl -D "$PGDIR/data" -o "-p $PORT -k $PGDIR" -l "$PGDIR/postgres.log" -w start >/dev/null
for db in mainnet_backfill devnet_stream devnet_backfill; do
  createdb "$db"
  PGDATABASE="$db" psql -X -q -f sql/schema.sql >/dev/null
done
echo "ready: $(PGDATABASE=postgres val 'SHOW server_version' | sed 's/^/Postgres /'), three empty databases"

say "1. Tests: typecheck, then the full suite with coverage (offline, no API key needed)"
npm run typecheck --silent && npm run typecheck:tests --silent
npx vitest run --coverage 2>&1 | sed -e "s#$PWD#.#g" | grep -vE '^$|Start at|Duration|Coverage enabled'

say "2. Backfill: block-scan 40 recent mainnet slots for USDC and USDT"
use_db mainnet_backfill
TIP="$(finalized_slot mainnet)"
FROM=$((TIP - 60)) TO=$((TIP - 21))
scan_mainnet() { BLOCK_SCAN_FROM_SLOT=$FROM BLOCK_SCAN_TO_SLOT=$TO BLOCK_SCAN_SHARDS=2 BLOCK_SCAN_RPS=8 RUN_LIVE=true node --env-file=.env.local dist/block-scan-worker.js; }
scan_mainnet
sql "SELECT CASE mint WHEN '$USDC' THEN 'USDC' WHEN '$USDT' THEN 'USDT' ELSE mint END AS token,
            count(*) AS transfer_rows, count(DISTINCT signature) AS transactions, count(DISTINCT slot) AS slots,
            count(*) FILTER (WHERE NOT is_transfer_checked) AS plain_transfer,
            count(*) FILTER (WHERE is_transfer_checked) AS transfer_checked,
            count(*) FILTER (WHERE block_time IS NULL) AS missing_time
     FROM token_transfers GROUP BY 1 ORDER BY 1"
sql "SELECT left(signature, 10) || '...' AS signature, instruction_path AS path, slot, block_time,
            CASE mint WHEN '$USDC' THEN 'USDC' ELSE 'USDT' END AS token, (amount_raw / 1000000)::numeric(20,6) AS amount,
            left(source_token_account, 6) || '...' AS from_account, left(destination_token_account, 6) || '...' AS to_account
     FROM token_transfers ORDER BY slot, signature, instruction_path LIMIT 5"

say "2b. Idempotent: run the same backfill again"
ROWS_BEFORE="$(val 'SELECT count(*) FROM token_transfers')"
scan_mainnet
echo "rows before the second run: $ROWS_BEFORE, after: $(val 'SELECT count(*) FROM token_transfers')"

say "2c. Why a block scan: ask getTransactionsForAddress(USDC mint) for the same slots"
node --env-file=.env.local scripts/live/compare-mint-query.mjs "$FROM" "$TO"

say "3. Stream: run the consumer on LaserStream devnet, tracking devnet USDC"
use_db devnet_stream
run_stream "$STREAM_SECONDS"
sql "SELECT count(*) AS transfer_rows, count(DISTINCT signature) AS transactions, min(slot) AS first_slot, max(slot) AS last_slot,
            count(*) FILTER (WHERE block_time IS NULL) AS missing_time FROM token_transfers"
FIRST_SLOT="$(val 'SELECT min(slot) FROM token_transfers')"
CHECKPOINT_1="$(val 'SELECT last_slot FROM stream_checkpoints')"
echo "saved checkpoint: slot $CHECKPOINT_1"

say "4. Failure: the consumer stays down for $OUTAGE_SECONDS s while the chain moves on"
sleep "$OUTAGE_SECONDS"
TIP_AT_RESTART="$(finalized_slot devnet)"
echo "checkpoint is slot $CHECKPOINT_1, the chain is at slot $TIP_AT_RESTART: $((TIP_AT_RESTART - CHECKPOINT_1)) slots were missed"

say "5. Recovery: restart the consumer. It resumes from its checkpoint and replays the gap"
run_stream "$STREAM_SECONDS"
CHECKPOINT_2="$(val 'SELECT last_slot FROM stream_checkpoints')"
sql "SELECT count(*) FILTER (WHERE slot <= $CHECKPOINT_1) AS rows_before_outage,
            count(*) FILTER (WHERE slot > $CHECKPOINT_1 AND slot <= $TIP_AT_RESTART) AS rows_recovered_from_outage,
            count(*) FILTER (WHERE slot > $TIP_AT_RESTART) AS rows_after_restart,
            count(*) AS total_rows
     FROM token_transfers"
echo "checkpoint moved from slot $CHECKPOINT_1 to slot $CHECKPOINT_2"

say "6. Cross-check: block-scan the same devnet slots into a separate, empty database"
# Slots strictly between the first streamed slot and the last checkpoint are
# the ones the stream covered completely, outage included.
A=$((FIRST_SLOT + 1)) B=$((CHECKPOINT_2 - 1))
use_db devnet_backfill
HELIUS_RPC_URL=https://devnet.helius-rpc.com TRACKED_MINTS="USDC=$DEVNET_USDC" \
  BLOCK_SCAN_FROM_SLOT=$A BLOCK_SCAN_TO_SLOT=$B BLOCK_SCAN_SHARDS=2 BLOCK_SCAN_RPS=8 RUN_LIVE=true \
  node --env-file=.env.local dist/block-scan-worker.js

# Every column that describes the transfer, for the slots both paths covered.
ROWS="SELECT signature, instruction_path, slot, block_time, mint, source_token_account, destination_token_account,
             authority, amount_raw, decimals, token_program, is_transfer_checked
      FROM token_transfers WHERE slot BETWEEN $A AND $B ORDER BY signature, instruction_path"
PGDATABASE=devnet_stream val "$ROWS" > "$PGDIR/stream.rows"
PGDATABASE=devnet_backfill val "$ROWS" > "$PGDIR/backfill.rows"
echo "slots $A to $B"
echo "rows written by the stream (with the outage and replay): $(wc -l < "$PGDIR/stream.rows" | tr -d ' ')"
echo "rows written by the block scan:                          $(wc -l < "$PGDIR/backfill.rows" | tr -d ' ')"
if diff -q "$PGDIR/stream.rows" "$PGDIR/backfill.rows" >/dev/null; then
  echo "RESULT: the two tables are identical, row for row and column for column"
else
  echo "RESULT: the two tables DIFFER"
  diff "$PGDIR/stream.rows" "$PGDIR/backfill.rows" | head -20
  exit 1
fi

say "Done. Stopping Postgres and deleting the throwaway database"
