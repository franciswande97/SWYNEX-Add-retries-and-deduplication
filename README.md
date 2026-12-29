# SWYNEX-Add-retries-and-deduplication

Standalone Python workflow automation runner for **Task 3** of the SWYNEX Technologies AI Workflow Automation internship. It implements idempotent `event_id` deduplication, bounded exponential-backoff retries, fail-closed input validation, and dead-letter quarantine using only the Python standard library.

## Architecture & Guarantees

* **Standalone execution:** No cross-task imports or sibling-folder dependencies; `retry_dedup_runner.py` runs directly from the repository root.
* **Local mock environment:** Spins up an ephemeral `HTTPServer` exposing `GET /events` and `POST /webhooks/leads` to simulate normal delivery, transient `503` outages, and persistent `500` failures.
* **Idempotent deduplication:** Sends `Idempotency-Key` headers and persists processed `event_id` keys in `idempotency_store.json` so replays skip downstream calls.
* **Bounded retries:** Retries transient failures (`429`, `500`, `502`, `503`, `504`) with exponential backoff up to `--max-attempts`.
* **Fail-closed validation & DLQ:** Rejects missing, empty, or constraint-violating records to `rejected_invalid.jsonl` without silent imputation, and isolates exhausted deliveries in `dead_letter.jsonl`.

## Repository Layout

* `retry_dedup_runner.py` — Standalone runner, mock HTTP endpoints, retry/backoff engine, and state persistence
* `inputs/practice-data.csv` — Primary 24-record lead event dataset
* `fixtures/synthetic/`
  * `empty.json` — 0-record empty input fixture
  * `invalid_constraint.json` — Constraint and type violation fixture
  * `transient_503.json` — Transient `503` recovery fixture
  * `persistent_500.json` — Persistent `500` exhaustion fixture
* `outputs/validation-results.csv` — Verified `T01`–`T06` test matrix

## Running the Validation Suite (`T01`–`T06`)

```powershell
python retry_dedup_runner.py --input inputs\practice-data.csv --output-dir outputs\t01 --run-id t01
python retry_dedup_runner.py --input fixtures\synthetic\empty.json --output-dir outputs\t02 --run-id t02
python retry_dedup_runner.py --input fixtures\synthetic\invalid_constraint.json --output-dir outputs\t03 --run-id t03
python retry_dedup_runner.py --input inputs\practice-data.csv --output-dir outputs\t01 --run-id t04_replay
python retry_dedup_runner.py --input fixtures\synthetic\transient_503.json --output-dir outputs\t05 --run-id t05 --mode transient_503 --fail-count 2 --max-attempts 3
python retry_dedup_runner.py --input fixtures\synthetic\persistent_500.json --output-dir outputs\t06 --run-id t06 --mode persistent_500 --max-attempts 3
```

## Validation Results

| test_id | test_case | expected | observed | pass_fail | evidence |
| :--- | :--- | :--- | :--- | :--- | :--- |
| T01 | Normal input | 24 unique events routed once; event_id keys persisted | `fetched=24, dispatched=24, duplicates_skipped=0, skipped_invalid=0, retries_attempted=0, failed_after_retries=0, webhooks_received=24, status=OK` | PASS | `outputs/t01/summary_t01.json; outputs/t01/idempotency_store.json` |
| T02 | Missing or empty input | Fail-closed exit; 0 webhooks dispatched | `fetched=0, dispatched=0, duplicates_skipped=0, skipped_invalid=0, retries_attempted=0, failed_after_retries=0, webhooks_received=0, status=EMPTY_INPUT` | PASS | `outputs/t02/summary_t02.json; fixtures/synthetic/empty.json` |
| T03 | Constraint violation | Invalid row rejected; no silent imputation or delivery | `fetched=3, dispatched=0, duplicates_skipped=0, skipped_invalid=3, retries_attempted=0, failed_after_retries=0, webhooks_received=0, status=OK` | PASS | `outputs/t03/summary_t03.json; outputs/t03/rejected_invalid.jsonl` |
| T04 | Duplicate replay | Duplicate event_id skipped; downstream count unchanged | `fetched=24, dispatched=0, duplicates_skipped=24, skipped_invalid=0, retries_attempted=0, failed_after_retries=0, webhooks_received=0, status=OK` | PASS | `outputs/t01/summary_t04_replay.json; outputs/t01/idempotency_store.json` |
| T05 | Transient failure and retry | Bounded retry recovers within max_attempts and delivers once | `fetched=2, dispatched=2, duplicates_skipped=0, skipped_invalid=0, retries_attempted=4, failed_after_retries=0, webhooks_received=2, status=OK` | PASS | `outputs/t05/summary_t05.json; fixtures/synthetic/transient_503.json` |
| T06 | Persistent failure exhaustion | Stops at cap; writes dead-letter record; batch continues | `fetched=2, dispatched=0, duplicates_skipped=0, skipped_invalid=0, retries_attempted=4, failed_after_retries=2, webhooks_received=0, status=OK` | PASS | `outputs/t06/summary_t06.json; outputs/t06/dead_letter.jsonl` |

## Decisions and Limitations

* **Decisions**
  * Kept the runner strictly on the Python standard library with a local `HTTPServer` mock so verification is deterministic without external services or extra packages.
  * Enforced fail-closed validation prior to dispatch so malformed rows are quarantined in `rejected_invalid.jsonl` rather than silently imputed.
  * Persisted processed `event_id` keys in `idempotency_store.json` and sent `Idempotency-Key` headers to guarantee replay suppression across runs.
  * Capped retries with exponential backoff and routed exhausted records to `dead_letter.jsonl` so a single failing webhook cannot stall the rest of the batch.
* **Limitations**
  * Idempotency state is stored in a local JSON file rather than a transactional database or distributed lock, so concurrent multi-worker runs could race on reads and writes.
  * Backoff timing uses fixed exponential delays without jitter, which is too simple for high-concurrency production traffic.
  * Validation and mock delivery are exercised against local fixture datasets (`T01`–`T06`) rather than live CRM/webhook authentication, rate-limit headers, or schema evolution.
