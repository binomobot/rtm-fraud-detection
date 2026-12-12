# Free Edition demo: Real-Time Fraud Detection on serverless

A runnable version of the DIY track that needs **no paid MSK Kafka, no Lakebase and no classic cluster**. It runs end to end
on **Databricks Free Edition** (serverless compute + Unity Catalog) and reproduces the same per-customer scoring logic as
[`diy/`](../diy/README.md).

| | Original DIY track | This demo |
|---|---|---|
| Event transport | Amazon MSK Kafka topic (UC connection + service credential) | JSON files in a Unity Catalog Volume (`landing/batch=<n>`) |
| Streaming | Real-Time Mode on classic compute (DBR 19.x) | Structured Streaming with `trigger(availableNow=True)` on serverless |
| Per-customer state | `transformWithState` + Lakebase | `applyInPandas` fold + Delta table `customer_state` |
| Decision sink | Lakebase (`rtm_diy.decisions`) | Delta tables `silver_scored_events` / `gold_decisions` |
| Decision labels | `APPROVE` / `STEP_UP` / `DECLINE` | `APPROVE` / `REVIEW` / `BLOCK` |
| Monitoring | DIY fraud console app | SQL views over Gold |
| Cost | Classic cluster, Kafka, Lakebase | Free Edition serverless quota |

## Architecture

```
producer.py
  └─ writes contract-compliant JSON to
     /Volumes/workspace/fraud_detection/landing/batch=0001, batch=0002

pipeline.py
  landing Volume ──batch read + dedupe──► workspace.fraud_detection.bronze_events
                                                │
                                                ▼  Structured Streaming, trigger(availableNow=True)
                                       per-customer applyInPandas fold
                                       (velocity 5m · 10m spend · amount profile · destinations)
                                                │
                        ┌───────────────────────┼────────────────────────┐
                        ▼                       ▼                        ▼
             silver_scored_events        gold_decisions          customer_state
             (explainable features)      (APPROVE/REVIEW/BLOCK)  (rolling state, Delta)
                                                │
                                                ▼
                            v_decision_breakdown · v_fraud_rate
                            v_top_flagged_customers · v_top_flagged_merchants
                            v_reason_code_hits
```

The producer replaces Kafka with the Volume, and the Delta `customer_state` table replaces the managed Lakebase sink.
Everything else (contract, explainable rules, feature-before-update semantics) is the same as the DIY track.

## Files

| File | Purpose |
|---|---|
| `common.py` | Contract schema, rule points, decision thresholds, Welford state fold, UC object names |
| `producer.py` | Deterministic synthetic batches (normal spend + card testing, amount spike, geo mismatch, account takeover) |
| `pipeline.py` | Bronze ingest, streaming scoring, Silver/Gold/state writes, run summary |
| `monitoring.py` / `monitoring.sql` | SQL monitoring views |
| `run_producer.py`, `run_pipeline.py` | Databricks notebook entry points used by the job |
| `setup.sql` | Creates `workspace.fraud_detection` schema and `landing` Volume |
| `../tests/test_free_edition_demo.py` | Contract, rule-scoring and state-aggregation tests |

## Verified run on Databricks Free Edition

Verified on Databricks Free Edition with serverless environment client `2` and UC schema
`workspace.fraud_detection`.

The job **RTM Fraud Free Edition Demo** has two tasks:

1. `producer` – writes batch `n` into the Volume.
2. `pipeline` – ingests Bronze, drains the streaming query, refreshes the views.

### Batch 1

| Table | Rows |
|---|---:|
| `bronze_events` | 26 |
| `silver_scored_events` | 26 |
| `gold_decisions` | 26 |
| `customer_state` | 10 |

Decisions: **16 APPROVE · 3 REVIEW · 7 BLOCK**.

### Batch 2 (incremental state update)

| Table | Rows |
|---|---:|
| `bronze_events` | 43 |
| `silver_scored_events` | 43 |
| `gold_decisions` | 43 |
| `customer_state` | 12 |

Decisions: **28 APPROVE · 4 REVIEW · 11 BLOCK**, flagged rate **34.88 %**.

The card-testing customer `cust_1003` demonstrates that state survives between runs:

| Batch | `prior_txn_count_5m` | Decision | Reason codes |
|---|---:|---|---|
| 1 | 0 → 7 | APPROVE → BLOCK | `VELOCITY_5_5M`, `MICRO_BURST`, `GEO_MISMATCH` |
| 2 | 8 → 11 | BLOCK (all four) | `VELOCITY_10_5M` from the 10th hit |

Final state row: `cust_1003` has `txn_count_total=12`, `amount_mean=2.29`, `dests_seen=["GB"]`, `version=12`.
The velocity rule used the eight batch-1 hits while scoring the batch-2 events — i.e. the second run really updated the
rolling state instead of starting from zero.

### Idempotency

Replaying batch 2 with no new events left the pipeline unchanged:

* Bronze, Silver, Gold, state still **43 / 43 / 43 / 12**.
* `cust_1003` state still `txn_count_total=12`, `version=12`.
* `SELECT txn_id ... GROUP BY txn_id HAVING COUNT(*) > 1` → **0 duplicate transaction ids**.

Bronze deduplicates on `txn_id`, Silver is guarded by an anti-join, and the streaming checkpoint means an unchanged
source produces an empty micro-batch.

### Monitoring views

`v_fraud_rate` after batch 2:

| total | approved | review | blocked | flagged_rate_pct |
|---:|---:|---:|---:|---:|
| 43 | 28 | 4 | 11 | 34.88 |

`v_top_flagged_customers` (top 5):

| customer_id | total | blocked | review | total_amount | max_risk |
|---|---:|---:|---:|---:|---:|
| cust_1003 | 12 | 7 | 2 | 27.48 | 88 |
| cust_1009 | 4 | 2 | 0 | 4,085.00 | 100 |
| cust_1007 | 2 | 1 | 0 | 4,595.00 | 100 |
| cust_1006 | 2 | 1 | 0 | 272.00 | 93 |
| cust_1005 | 2 | 0 | 1 | 557.00 | 56 |

`v_top_flagged_merchants` groups by `merchant_category` (the contract has no merchant id): `digital_goods`
(7 blocked, 2 review), `transfer` (4 blocked), `electronics` (1 review), `retail` (1 review).

## How to reproduce

### 1. Create the schema and Volume

Run `setup.sql` or:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.fraud_detection;
CREATE VOLUME IF NOT EXISTS workspace.fraud_detection.landing;
```

### 2. Put the code on the Volume

The job notebooks add `/Volumes/workspace/fraud_detection/landing/code` to `sys.path`, so the package must be uploaded to:

```
/Volumes/workspace/fraud_detection/landing/code/free_edition_demo/
    __init__.py  common.py  producer.py  pipeline.py  monitoring.py  monitoring.sql
```

Use the Files API, the Databricks CLI (`databricks fs cp -r`), or the workspace UI. Import `run_producer.py` and
`run_pipeline.py` as workspace notebooks (they contain `# Databricks notebook source`).

### 3. Create the serverless job

Two notebook tasks with a shared `Default` environment:

```json
{
  "name": "RTM Fraud Free Edition Demo",
  "parameters": [{"name": "batch", "default": "1"}],
  "environments": [{"environment_key": "Default", "spec": {"client": "2"}}],
  "tasks": [
    {
      "task_key": "producer",
      "notebook_task": {
        "notebook_path": "/Users/<you>/rtm-fraud-free-edition/run_producer",
        "base_parameters": {"batch": "{{job.parameters.batch}}"}
      },
      "environment_key": "Default"
    },
    {
      "task_key": "pipeline",
      "depends_on": [{"task_key": "producer"}],
      "notebook_task": {
        "notebook_path": "/Users/<you>/rtm-fraud-free-edition/run_pipeline"
      },
      "environment_key": "Default"
    }
  ]
}
```

Run it once with `batch=1`, then `batch=2`. The second run reuses the state written by the first.

### 4. Inspect

```sql
SELECT * FROM workspace.fraud_detection.v_decision_breakdown;
SELECT * FROM workspace.fraud_detection.v_fraud_rate;
SELECT * FROM workspace.fraud_detection.v_top_flagged_customers;
SELECT * FROM workspace.fraud_detection.v_top_flagged_merchants;
SELECT * FROM workspace.fraud_detection.v_reason_code_hits;
```

## Free Edition constraints found while building this

| Constraint | Symptom | Fix in this demo |
|---|---|---|
| Spark Connect serverless has no `cache()` / `persist()` | `[NOT_SUPPORTED_WITH_SERVERLESS] PERSIST TABLE` | Materialise the scored batch in a staging Delta table, fan out to Silver/Gold/state, then drop it |
| `input_file_name()` is blocked by Unity Catalog | `UC_COMMAND_NOT_SUPPORTED... input_file_name` | Use `_metadata.file_path` |
| No Real-Time Mode / Lakebase on Free Edition | — | `trigger(availableNow=True)` + Delta state table |
| No MSK Kafka connection | — | Volume JSON landing zone |
| Serverless cold start | Each task takes a few minutes | The job is finite; `availableNow` drains and exits |

## Tests

```bash
python3 -m pytest tests -q
```

The new cases in `tests/test_free_edition_demo.py` check:

* every producer event matches `contracts/payment_event.schema.json` exactly (fields, types, enum, ISO-8601 ms);
* non-payment probe/marker records are rejected;
* normal spend is APPROVE, high-risk wires and card-testing bursts escalate to REVIEW/BLOCK with reason codes;
* velocity is monotonic, amount spikes use the customer profile, micro-payments need velocity;
* the state fold tracks 5-minute velocity, 10-minute spend, Welford mean/std and destinations;
* batch 2 reuses batch 1 state and reaches `VELOCITY_10_5M`;
* out-of-order events never produce negative velocity.

All **23** tests (12 existing + 11 new) pass.
