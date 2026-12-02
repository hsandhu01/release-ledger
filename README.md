# Release Ledger

**A Python command-line application for staged release decisions and durable evidence.** Import baseline/candidate request samples, inspect error and latency gates, record a promotion or abort, and verify the resulting audit trail.

An independent release engineering project by Harry Sandhu. The application manages a local policy ledger; it does not contact a cloud account or redirect actual production traffic.

## Run it

Requires Python **3.10+**, including the standard-library SQLite module. No package installation, API keys or external services.

```sh
git clone https://github.com/hsandhu01/release-ledger.git
cd release-ledger
python3 -m release_ledger demo
python3 -m unittest discover -s tests -v
```

The demo reads generated CSV request samples through the real ingestion path. A healthy candidate passes 1%, 5%, 25% and 100% stages; a regressing candidate aborts with its stable version preserved. Temporary databases and files are cleaned up. [The checked-in example report](docs/demo.json) records 4,800 healthy-stage samples and 1,200 regression samples, with matching audits. These are synthetic demonstration measurements, not production telemetry.

## Operator workflow

```sh
python3 -m release_ledger create --service checkout --stable v1.0 --candidate v1.1
# Save the returned release ID, then:
python3 -m release_ledger show RELEASE_ID
python3 -m release_ledger ingest RELEASE_ID requests.csv
python3 -m release_ledger evaluate RELEASE_ID
python3 -m release_ledger apply RELEASE_ID --revision CURRENT_REVISION
python3 -m release_ledger audit RELEASE_ID
```

The default database is `.data/releases.sqlite`. Choose another with the global option before the command: `python3 -m release_ledger --database /tmp/ledger.sqlite create ...`.

`evaluate` reports a recommendation without mutation. `apply` recomputes the gate under a write transaction and requires the current revision; operators cannot pass an arbitrary “promote” flag. A stage needs its own new evidence. An explicit operator abort is available at any collecting stage:

```sh
python3 -m release_ledger abort RELEASE_ID --revision CURRENT_REVISION --reason "Customer impact observed"
```

An abort records zero candidate traffic and leaves the stable version unchanged in the ledger. The final successful stage records the candidate as stable. These fields describe the local rollout record, not confirmed external infrastructure changes. Terminal releases reject further transitions and new samples.

## CSV contract

```csv
sample_id,stage,variant,status,latency_ms
baseline-1,1,baseline,200,182.5
candidate-1,1,candidate,500,310.0
```

Required headers may be reordered but cannot repeat or contain extras. Each sample has a unique ID within its release, a stage in `1,5,25,100`, a `baseline` or `candidate` variant, HTTP status 100–599, and finite latency from 0.001 to 60,000 milliseconds. Only 5xx statuses count as errors. New samples must match the current collecting stage.

Repeated identical IDs are ignored and do not advance the revision when the entire batch is a duplicate. A conflicting ID rejects and rolls back the complete batch. Batches are capped at 20 MB / 100,000 rows, with at most 200,000 stored samples per release. The minimum per-arm evidence threshold is deliberately larger than this short schema example.

## Default decision policy

| Condition | Result |
| --- | --- |
| Either arm has fewer than 500 samples | Hold: insufficient samples. |
| Candidate nearest-rank p95 / baseline p95 exceeds 1.2 | Abort: latency regression. |
| Candidate error-rate Wilson lower bound exceeds baseline upper bound + 0.005 | Abort: error regression. |
| Candidate Wilson upper bound is at most baseline upper bound + 0.005, and latency passed | Promote to the next stage, or finalize the last stage. |
| Other evidence | Hold: inconclusive error rate. |

Both arms’ counts, 5xx rates, Wilson intervals, p95 values and p95 ratio are retained with the decision. The margin is **0.5 percentage points**, not 0.5 percent relative. Latency is a threshold rule without a quantile confidence interval. The policy is a configurable-in-code example rule, not a statistically calibrated sequential test or a guarantee of release safety. Repeated peeking, correlated requests, biased traffic and stale or incomplete exports can invalidate operational conclusions.

## Transaction and audit design

SQLite uses WAL, `synchronous=FULL`, and `BEGIN IMMEDIATE` transactions. Ingestion commits samples, the new revision and audit record together. Applying a gate reads evidence and the expected revision under the same transaction as the state change. A stale revision fails without mutation, including when a second operator tries to apply an old recommendation. Holds are recorded attempts and consume a revision; duplicate-only imports do not.

Every audit entry stores the resulting state, decision detail, all-sample digest and previous-entry hash chain. `audit` checks the chain, the saved projection and the current sample digest inside one consistent transaction. It detects inconsistent edits and storage corruption; it is not a digital signature against a database owner who can rewrite the full chain. Audit checks do not independently replay historical policy evaluations.

Local filesystem permissions are the access boundary. There is no account service, remote deployment integration, multi-region storage, retention scheduler or production telemetry collector. FULL durability still depends on the storage stack honoring synchronization. Import quality and production rollout control remain the operator’s responsibility.

## Verification

**17 tests** cover healthy promotion, both regression types, insufficient and inconclusive evidence, Wilson reference values, fresh evidence per stage, stale revisions, duplicate/conflicting imports, rollback after an injected audit-write failure, restart recovery, sample integrity, terminal states, input validation, CSV schema errors and the module entrypoint. CI runs tests and the full demo on Python 3.10, 3.12 and 3.13 and uploads each demonstration report.

Implementation: `policy.py` contains pure evaluation, `store.py` handles validation/transactions/audits, and `__main__.py` exposes the operator workflow. Read the source to inspect the exact policy and state transitions.

MIT licensed. See [LICENSE](LICENSE).
