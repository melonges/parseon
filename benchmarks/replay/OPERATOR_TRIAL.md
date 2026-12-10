# Independent operator trial

Run this exercise on Parseon and the team's incumbent. Use separate fresh fixtures, the same storage adapter where supported, and the same ABI and criteria. The local chain emits one ERC-20 Transfer per finalized block. Historical blocks 1–32 have Transfer values equal to their heights. An independent live monitor starts at block 64 and follows one new finalized block per second. The local receiver rejects historical deliveries with HTTP 422 until the operator fixes it. The fixture runs for up to one hour. All database instances and listeners are private to the host.

## Start the Parseon fixture

From the repository root, build a release binary and start the fixture in one terminal. The pilot requires Python 3, Docker, Curl and jq. Use `mongodb-storage,webhook-sink` and `--storage mongodb` for MongoDB.

```sh
cargo build --locked --release -p parseon-server --no-default-features --features postgres-storage,webhook-sink
python3 -B benchmarks/replay/operator_trial.py --storage postgres --binary target/release/parseon
```

Open a second terminal at the repository root and run the `source` command printed by the fixture. The temporary directory contains the original and revised versioned manifests. Start the operator timer once the fixture is ready and the existing live monitor is publishing.

## Add a historical monitor

Read the plan and note the scan estimate, detected source, and effect on existing monitors. Apply the manifest and wait for its 32-height range to complete. Record waiting time separately from hands-on time.

```sh
api=$PARSEON_API_URL
bin=$PARSEON_BIN
live="$api/monitors/$LIVE_ID"
curl -fsS "$live" | jq '{id,cursor,cursor_hash}'
"$bin" plan "$TRIAL_DIR/original.json"
history_id=$("$bin" apply "$TRIAL_DIR/original.json" | jq -er .id)
history="$api/monitors/$history_id"
until curl -fsS "$history" | jq -e .completed >/dev/null; do sleep 0.2; done
curl -fsS "$history/coverage" | jq .
curl -fsS "$history/results?limit=8" | jq '{watermark,next_cursor,values:[.results[].params.value]}'
```

The first page contains values 32 through 25. Save the original first page before changing the definition. Inspect the blocked delivery and confirm that the original live monitor continues to publish.

```sh
curl -fsS "$history/results?limit=8" > "$TRIAL_DIR/original-page.json"
until curl -fsS "$api/deliveries/dead" | jq -e 'length > 0' >/dev/null; do sleep 0.2; done
curl -fsS "$api/deliveries/dead" | jq '.[0] | {subscription,sequence,http_status,attempts}'
curl -fsS "$live/results?limit=1" | jq '.results[0] | {block_number,block_hash}'
```

## Publish a reviewed change

The revised manifest keeps the original name and selects values greater than 16. Stage it in shadow and compare its output before switching readers. Review the counts, digests and audited filter rejections. Expect 32 original rows and 16 revised rows. The comparison identifies the deliberate difference.

```sh
shadow=$("$bin" rebuild "$history_id" --manifest "$TRIAL_DIR/revised.json" | jq -er .id)
until curl -fsS "$api/monitors/$shadow" | jq -e .completed >/dev/null; do sleep 0.2; done
"$bin" rebuild "$history_id" --revision "$shadow" > "$TRIAL_DIR/comparison.json"
jq '{original_rows,shadow_rows,original_digest,shadow_digest,rejections,matches}' "$TRIAL_DIR/comparison.json"
comparison=$(jq -er .comparison_id "$TRIAL_DIR/comparison.json")
"$bin" rebuild "$history_id" --revision "$shadow" --publish --accept-comparison "$comparison"
curl -fsS "$history/results?limit=8" > "$TRIAL_DIR/revised-page.json"
cursor=$(jq -er .next_cursor "$TRIAL_DIR/revised-page.json")
curl -fsS --get "$history/results" --data-urlencode limit=8 --data-urlencode "cursor=$cursor" > "$TRIAL_DIR/revised-page-2.json"
jq -s '{watermarks:map(.watermark),values:[.[].results[].params.value]}' "$TRIAL_DIR"/revised-page{,-2}.json
curl -fsS "$history/revisions/$history_id/results?limit=32" | jq '.results | length'
```

Both revised pages have the same watermark and together contain values 32 through 17. The frozen original export still contains all 32 rows.

## Recover the rejected delivery

Read one new live result while the historical subscription is blocked. Correct the fixture receiver, retrieve the blocked subscription and sequence, then redrive the same delivery. Previously committed original-revision deliveries remain due after the revision switch.

```sh
before=$(curl -fsS "$live" | jq -er .cursor)
until curl -fsS "$live" | jq -e --argjson before "$before" '.cursor > $before' >/dev/null; do sleep 0.2; done
touch "$TRIAL_DIR/receiver-fixed"
dead=$(curl -fsS "$api/deliveries/dead" | jq -er '.[0] | "\(.subscription)/\(.sequence)"')
curl -fsS -X POST "$api/deliveries/$dead/redrive"
until jq -s -e '[.[] | select(.effect and .block <= 32)] | length >= 32' "$TRIAL_DIR/receiver.jsonl" >/dev/null; do sleep 0.2; done
python3 -B benchmarks/replay/operator_trial.py --check "$TRIAL_DIR"
```

Stop the timer after the receipt check passes. The check verifies the 32 ordered historical effects, continuous live effects, stable redriven payloads and deduplication. Save `comparison.json`, both result pages, the receiver log and the check output in a team-selected location before stopping the fixture. Press Ctrl-C in its terminal or run `touch "$TRIAL_DIR/stop"` to remove its temporary files and disposable database.

## Run the incumbent comparison

Start a fresh `python3 -B benchmarks/replay/operator_trial.py --incumbent --storage postgres` and source the printed environment file. Use the resulting `RPC_URL`, `STORAGE_URL`, `WEBHOOK_URL` and manifests. The genesis hash and the historical and live event stream match the Parseon exercise. Register the live monitor from block 64, then start the timer after it has delivered its first Transfer. Follow the incumbent's supported procedures for the same historical change, pinned export and delivery recovery. Record any custom adapter code and any unsupported steps.

An incumbent receiver adapter can post one JSON object per finalized block to `WEBHOOK_URL`. Use `version: 1`, a stable string `delivery_id`, integer `block_number`, hexadecimal `block_hash` and `results`. Each result includes `tx_hash`, integer `log_index` and decoded `params` with `from`, `to` and a decimal string `value`. The receiver verifies these fields against the independent fixture and returns HTTP 422 while the historical fault is active. The Parseon fixture uses its signed version 2 envelopes. The same receiver-fix file and receipt check apply to both trials.

## Record the outcome

For each product record the team, operator experience, version and configuration, commands or custom code, hands-on minutes, background waiting minutes, and total elapsed time. Record completed and unsupported steps, exact rows and resulting digests, missing or duplicate effects, live cursor interruptions, and the longest observed interval between live deliveries. Distinguish machine resources from actual billed costs. Save reasons the team would switch or stay.

Use three independent teams. Report how many completed each task and whether at least two halved their hands-on time with equivalent completeness and uninterrupted live publication. The automated smoke runs exercised these commands on both release binaries. Each verified both published eight-row pages, the frozen original export and 32 ordered receiver effects after redrive. The independent pilot sample is currently zero. [Fixture smoke observations](measurements/operator-smoke.json)
