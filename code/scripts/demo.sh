#!/usr/bin/env bash
# One live end-to-end run of the indexer. It prints what it does and ends with
# a summary. It stops with a non-zero exit code if any check fails.
#
#   Part A  OFFLINE  the test suite. No network and no API key.
#   Part B  LIVE     the backfill worker against Solana mainnet (Helius RPC).
#   Part C  LIVE     the streaming consumer against Solana devnet (Helius
#                    LaserStream), with a forced stop and restart.
#
# Read-only on chain. Everything is written to a throwaway local Postgres that
# is created in a temp folder and deleted at the end.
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

SUMMARY=()
say() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
pass() { SUMMARY+=("PASS  $1"); }
info() { SUMMARY+=("INFO  $1"); }
fail() { echo "FAIL: $1"; exit 1; }
sql() { psql -X -q -P pager=off -c "$1"; }
val() { psql -X -q -At -c "$1"; }
use_db() { export PGDATABASE="$1" DATABASE_URL="postgres://demo@localhost:$PORT/$1"; }
finalized_slot() { node --env-file=.env.local scripts/live/finalized-slot.mjs "$1"; }
cleanup() { pg_ctl -D "$PGDIR/data" -m fast stop >/dev/null 2>&1 || true; rm -rf "$PGDIR"; }
trap cleanup EXIT

# Runs the streaming consumer on LaserStream devnet for $1 seconds, then sends
# SIGTERM, as a process supervisor would. Fails unless it exits cleanly.
run_stream() {
  LASERSTREAM_ENDPOINT=https://laserstream-devnet-ewr.helius-rpc.com TRACKED_MINTS="USDC=$DEVNET_USDC" \
    RUN_LIVE=true node --env-file=.env.local dist/streaming-consumer.js &
  local pid=$!
  echo "consumer started. Letting it run for $1 s ..."
  sleep "$1"
  kill -TERM "$pid"
  local code=0
  wait "$pid" || code=$?
  echo "sent SIGTERM. The consumer exited with code $code"
  [ "$code" -eq 0 ] || fail "the consumer did not exit cleanly"
}

say "Token-transfer indexer: one live run"
cat <<TXT
Part A runs offline. Parts B and C call the real Helius APIs and read the newest blocks.

  A. Tests                        OFFLINE  no network, no API key: replays saved Helius responses
  B. Backfill                     LIVE     Solana mainnet, through Helius RPC
  C. Stream, crash and recovery   LIVE     Solana devnet, through Helius LaserStream
                                           (LaserStream on mainnet needs a paid plan)

Every row is written to a throwaway local Postgres that is deleted at the end.
TXT

say "Setup [local]: compile the workers and start an empty Postgres"
npm run build --silent
initdb -D "$PGDIR/data" -U demo -A trust >/dev/null
pg_ctl -D "$PGDIR/data" -o "-p $PORT -k $PGDIR" -l "$PGDIR/postgres.log" -w start >/dev/null
for db in mainnet_backfill devnet_stream devnet_backfill; do
  createdb "$db"
  PGDATABASE="$db" psql -X -q -f sql/schema.sql >/dev/null
done
echo "ready: $(PGDATABASE=postgres val 'SHOW server_version' | sed 's/^/Postgres /')"
echo "empty databases: mainnet_backfill, devnet_stream, devnet_backfill"

say "A. Tests [OFFLINE]: typecheck, then the full suite with coverage"
echo "running the test suite ..."
npm run typecheck --silent && npm run typecheck:tests --silent
npx vitest run --coverage 2>&1 | sed -e "s#$PWD#.#g" | grep -vE '^$|Start at|Duration|Coverage enabled' | tee "$PGDIR/tests.out"
TESTS_PASSED="$(grep -E '^ +Tests ' "$PGDIR/tests.out" | grep -Eo '[0-9]+ passed' | grep -Eo '[0-9]+')"
LINE_COVERAGE="$(grep -E '^Lines' "$PGDIR/tests.out" | grep -Eo '[0-9.]+%' | head -1)"
pass "A   offline       $TESTS_PASSED tests passed, line coverage $LINE_COVERAGE"

say "B1. Backfill [LIVE mainnet]: scan 40 recent slots for USDC and USDT transfers"
use_db mainnet_backfill
TIP="$(finalized_slot mainnet)"
FROM=$((TIP - 60)) TO=$((TIP - 21))
scan_mainnet() { BLOCK_SCAN_FROM_SLOT=$FROM BLOCK_SCAN_TO_SLOT=$TO BLOCK_SCAN_SHARDS=2 BLOCK_SCAN_RPS=8 RUN_LIVE=true node --env-file=.env.local dist/block-scan-worker.js; }
echo "the newest finalized mainnet slot is $TIP"
scan_mainnet
sql "SELECT CASE mint WHEN '$USDC' THEN 'USDC' WHEN '$USDT' THEN 'USDT' ELSE mint END AS token,
            count(*) AS transfer_rows, count(DISTINCT signature) AS transactions, count(DISTINCT slot) AS slots,
            count(*) FILTER (WHERE NOT is_transfer_checked) AS plain_transfer,
            count(*) FILTER (WHERE is_transfer_checked) AS transfer_checked,
            count(*) FILTER (WHERE block_time IS NULL) AS without_timestamp
     FROM token_transfers GROUP BY 1 ORDER BY 1"
echo "the first 5 rows:"
sql "SELECT left(signature, 10) || '...' AS signature, instruction_path AS path, slot, block_time,
            CASE mint WHEN '$USDC' THEN 'USDC' ELSE 'USDT' END AS token, (amount_raw / 1000000)::numeric(20,6) AS amount,
            left(source_token_account, 6) || '...' AS from_account, left(destination_token_account, 6) || '...' AS to_account
     FROM token_transfers ORDER BY slot, signature, instruction_path LIMIT 5"
ROWS_MAINNET="$(val 'SELECT count(*) FROM token_transfers')"
[ "$ROWS_MAINNET" -gt 0 ] || fail "the mainnet backfill wrote no rows"
pass "B1  live mainnet  backfill wrote $ROWS_MAINNET transfer rows from 40 slots"

say "B2. Backfill [LIVE mainnet]: run the same scan again. It should do nothing"
scan_mainnet
ROWS_AFTER="$(val 'SELECT count(*) FROM token_transfers')"
echo "rows before the second run: $ROWS_MAINNET, after: $ROWS_AFTER"
[ "$ROWS_AFTER" -eq "$ROWS_MAINNET" ] || fail "the second backfill run changed the row count"
pass "B2  live mainnet  running it again changed nothing ($ROWS_AFTER rows)"

say "B3. Backfill [LIVE mainnet]: compare with the cheaper history query, same slots"
echo "asking getTransactionsForAddress for the USDC mint ..."
node --env-file=.env.local scripts/live/compare-mint-query.mjs "$FROM" "$TO" | tee "$PGDIR/compare.out"
count_of() { grep -F "$1" "$PGDIR/compare.out" | grep -Eo '[0-9]+$'; }
info "B3  live mainnet  the cheaper mint query missed $(count_of 'missed by the mint query') of $(count_of 'found by the block scan') USDC transactions"
pass "B3  live mainnet  the block scan missed none that the mint query found"

say "C1. Stream [LIVE devnet]: run the consumer, tracking devnet USDC"
use_db devnet_stream
run_stream "$STREAM_SECONDS"
sql "SELECT count(*) AS transfer_rows, count(DISTINCT signature) AS transactions, min(slot) AS first_slot, max(slot) AS last_slot,
            count(*) FILTER (WHERE block_time IS NULL) AS without_timestamp FROM token_transfers"
ROWS_STREAM_1="$(val 'SELECT count(*) FROM token_transfers')"
FIRST_SLOT="$(val 'SELECT min(slot) FROM token_transfers')"
CHECKPOINT_1="$(val 'SELECT last_slot FROM stream_checkpoints')"
[ "$ROWS_STREAM_1" -gt 0 ] || fail "no devnet USDC transfer arrived while the consumer ran; run the demo again"
echo "saved checkpoint: slot $CHECKPOINT_1"
pass "C1  live devnet   stream wrote $ROWS_STREAM_1 transfer rows and exited cleanly"

say "C2. Crash [LIVE devnet]: the consumer stays stopped while the chain moves on"
echo "consumer is stopped. Waiting $OUTAGE_SECONDS s ..."
sleep "$OUTAGE_SECONDS"
TIP_AT_RESTART="$(finalized_slot devnet)"
MISSED_SLOTS=$((TIP_AT_RESTART - CHECKPOINT_1))
echo "checkpoint is slot $CHECKPOINT_1, the chain is now at slot $TIP_AT_RESTART: $MISSED_SLOTS slots were missed"

say "C3. Recovery [LIVE devnet]: restart the consumer. It should resume from its checkpoint"
run_stream "$STREAM_SECONDS"
CHECKPOINT_2="$(val 'SELECT last_slot FROM stream_checkpoints')"
sql "SELECT count(*) FILTER (WHERE slot <= $CHECKPOINT_1) AS rows_before_outage,
            count(*) FILTER (WHERE slot > $CHECKPOINT_1 AND slot <= $TIP_AT_RESTART) AS rows_recovered_from_outage,
            count(*) FILTER (WHERE slot > $TIP_AT_RESTART) AS rows_after_restart,
            count(*) AS total_rows
     FROM token_transfers"
RECOVERED="$(val "SELECT count(*) FROM token_transfers WHERE slot > $CHECKPOINT_1 AND slot <= $TIP_AT_RESTART")"
echo "checkpoint moved from slot $CHECKPOINT_1 to slot $CHECKPOINT_2"
[ "$CHECKPOINT_2" -gt "$TIP_AT_RESTART" ] || fail "the consumer did not catch up past the outage"
info "C3  live devnet   after $MISSED_SLOTS missed slots, the restart wrote $RECOVERED rows from the outage"

say "C4. Cross-check [LIVE devnet]: read the same slots a second way and compare"
# Slots strictly between the first streamed slot and the last checkpoint are
# the ones the stream covered completely, outage included.
A=$((FIRST_SLOT + 1)) B=$((CHECKPOINT_2 - 1))
echo "The stream's rows came from LaserStream, with a crash in the middle."
echo "Now the block scan reads slots $A to $B through getBlock into a separate, empty database."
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
STREAM_ROWS="$(wc -l < "$PGDIR/stream.rows" | tr -d ' ')"
BACKFILL_ROWS="$(wc -l < "$PGDIR/backfill.rows" | tr -d ' ')"
echo "rows written by the stream, crash and replay included: $STREAM_ROWS"
echo "rows written by the block scan:                        $BACKFILL_ROWS"
[ "$BACKFILL_ROWS" -gt 0 ] || fail "nothing to compare: the block scan found no transfers"
if ! diff "$PGDIR/stream.rows" "$PGDIR/backfill.rows" > "$PGDIR/rows.diff"; then
  head -20 "$PGDIR/rows.diff"
  fail "the stream's table and the block scan's table differ"
fi
echo "the two tables are identical, row for row and column for column"
pass "C4  live devnet   stream table = independent block-scan table ($STREAM_ROWS rows, every column)"

say "Summary"
printf '%s\n' "${SUMMARY[@]}"
echo
echo "PASS lines are checks this script enforces. INFO lines are measurements."
echo "Stopping Postgres and deleting the throwaway databases."
