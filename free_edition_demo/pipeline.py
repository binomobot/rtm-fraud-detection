"""Serverless-compatible streaming fraud-scoring pipeline.

Architecture
------------
landing Volume (JSON)  ->  bronze_events (Delta)  ->  silver_scored_events
                                                        |-> gold_decisions
                                                        |-> customer_state

Structured Streaming is used with ``trigger(availableNow=True)`` so the job is
a finite, serverless-friendly run: it drains everything new, then stops. The
per-customer rolling state lives in a Delta table (instead of the paid
Lakebase/Real-Time-Mode sink of the original accelerator), which makes the
demo reproduce the same scoring semantics on Databricks Free Edition.
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .common import (
    BRONZE_TABLE,
    CATALOG,
    CHECKPOINT_ROOT,
    GOLD_TABLE,
    LANDING_VOLUME,
    PAYMENT_SCHEMA,
    SCHEMA,
    SILVER_TABLE,
    STAGING_TABLE,
    STATE_TABLE,
    fold_event,
    new_state,
    state_from_dicts,
)

SCORED_SCHEMA = T.StructType(
    [
        T.StructField("txn_id", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("account_id", T.StringType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("event_ts", T.TimestampType()),
        T.StructField("amount", T.DoubleType()),
        T.StructField("payment_type", T.StringType()),
        T.StructField("merchant_category", T.StringType()),
        T.StructField("origin_country", T.StringType()),
        T.StructField("dest_country", T.StringType()),
        T.StructField("prior_txn_count_5m", T.LongType()),
        T.StructField("prior_amount_sum_10m", T.DoubleType()),
        T.StructField("prior_amount_n", T.LongType()),
        T.StructField("prior_amount_mean", T.DoubleType()),
        T.StructField("prior_amount_std", T.DoubleType()),
        T.StructField("is_new_dest", T.BooleanType()),
        T.StructField("is_cross_border", T.BooleanType()),
        T.StructField("amount_z", T.DoubleType()),
        T.StructField("rule_score", T.IntegerType()),
        T.StructField("risk_score", T.IntegerType()),
        T.StructField("decision", T.StringType()),
        T.StructField("reason_codes", T.ArrayType(T.StringType())),
        T.StructField("s_txn_count_total", T.LongType()),
        T.StructField("s_amount_n", T.LongType()),
        T.StructField("s_amount_mean", T.DoubleType()),
        T.StructField("s_amount_m2", T.DoubleType()),
        T.StructField(
            "s_recent_events",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("event_ms", T.LongType()),
                        T.StructField("amount", T.DoubleType()),
                    ]
                )
            ),
        ),
        T.StructField("s_dests_seen", T.ArrayType(T.StringType())),
        T.StructField("s_last_event_ms", T.LongType()),
        T.StructField("s_last_txn_id", T.StringType()),
        T.StructField("s_version", T.LongType()),
    ]
)

SILVER_COLUMNS = [field.name for field in SCORED_SCHEMA.fields if not field.name.startswith("s_")]
GOLD_COLUMNS = [
    "txn_id",
    "customer_id",
    "event_time",
    "amount",
    "payment_type",
    "merchant_category",
    "origin_country",
    "dest_country",
    "decision",
    "risk_score",
    "rule_score",
    "reason_codes",
]


def ensure_tables(spark: SparkSession) -> None:
    """Create the Delta tables used by the pipeline if they do not exist."""
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
          txn_id STRING,
          customer_id STRING,
          account_id STRING,
          event_time STRING,
          amount DOUBLE,
          payment_type STRING,
          merchant_category STRING,
          origin_country STRING,
          dest_country STRING,
          event_ts TIMESTAMP,
          _source_file STRING,
          _ingest_ts TIMESTAMP,
          _ingest_batch INT
        ) USING DELTA
        COMMENT 'Raw contract-compliant payment events read from the landing Volume'
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
          txn_id STRING,
          customer_id STRING,
          account_id STRING,
          event_time STRING,
          event_ts TIMESTAMP,
          amount DOUBLE,
          payment_type STRING,
          merchant_category STRING,
          origin_country STRING,
          dest_country STRING,
          prior_txn_count_5m BIGINT,
          prior_amount_sum_10m DOUBLE,
          prior_amount_n BIGINT,
          prior_amount_mean DOUBLE,
          prior_amount_std DOUBLE,
          is_new_dest BOOLEAN,
          is_cross_border BOOLEAN,
          amount_z DOUBLE,
          rule_score INT,
          risk_score INT,
          decision STRING,
          reason_codes ARRAY<STRING>,
          scored_at TIMESTAMP,
          score_batch_id BIGINT
        ) USING DELTA
        COMMENT 'One row per event with the features known before the event and its decision'
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {GOLD_TABLE} (
          txn_id STRING,
          customer_id STRING,
          event_time STRING,
          amount DOUBLE,
          payment_type STRING,
          merchant_category STRING,
          origin_country STRING,
          dest_country STRING,
          decision STRING,
          risk_score INT,
          rule_score INT,
          reason_codes ARRAY<STRING>,
          scored_at TIMESTAMP
        ) USING DELTA
        COMMENT 'Decision table consumed by the fraud monitoring views'
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {STATE_TABLE} (
          customer_id STRING,
          txn_count_total BIGINT,
          amount_n BIGINT,
          amount_mean DOUBLE,
          amount_m2 DOUBLE,
          recent_events ARRAY<STRUCT<event_ms: BIGINT, amount: DOUBLE>>,
          dests_seen ARRAY<STRING>,
          last_event_ms BIGINT,
          last_txn_id STRING,
          version BIGINT,
          updated_at TIMESTAMP
        ) USING DELTA
        COMMENT 'Rolling per-customer state shared by all incremental runs'
        """
    )
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")


def _landing_has_files(spark: SparkSession) -> bool:
    """Return True when at least one producer batch exists in the Volume."""
    try:
        from pyspark.dbutils import DBUtils

        dbutils = DBUtils(spark)
        return any("batch=" in item.path for item in dbutils.fs.ls(LANDING_VOLUME))
    except Exception:
        return True


def ingest_bronze(spark: SparkSession, ingest_batch: int = 1) -> dict:
    """Read new JSON files from the landing Volume and append them to Bronze.

    The read is a normal batch read (not a streaming source) because the
    producer writes whole files; deduplicating on ``txn_id`` makes repeated
    producer or ingest runs harmless.
    """
    ensure_tables(spark)
    if not _landing_has_files(spark):
        return {"files_read": 0, "valid_events": 0, "inserted": 0}

    source = f"{LANDING_VOLUME}/batch=*"
    raw = spark.read.schema(PAYMENT_SCHEMA).json(source)
    parsed = (
        raw.filter(
            F.col("txn_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & F.col("amount").isNotNull()
            & F.col("event_time").isNotNull()
            & ~F.col("customer_id").startswith("probe")
            & ~F.col("customer_id").startswith("warm_")
            & ~F.lower(F.col("merchant_category")).isin("probe", "marker")
        )
        .withColumn("event_ts", F.try_to_timestamp("event_time"))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_ingest_batch", F.lit(ingest_batch).cast("int"))
        .filter(F.col("event_ts").isNotNull())
        .dropDuplicates(["txn_id"])
    )

    existing = spark.table(BRONZE_TABLE).select("txn_id")
    valid = parsed.count()
    new_rows = parsed.join(existing, "txn_id", "left_anti")
    inserted = new_rows.count()
    if inserted:
        new_rows.write.mode("append").saveAsTable(BRONZE_TABLE)
    return {
        "valid_events": valid,
        "inserted": inserted,
    }


def _state_columns() -> list:
    """Columns projected from the state table into the scoring input."""
    return [
        F.col("txn_count_total").alias("s_txn_count_total"),
        F.col("amount_n").alias("s_amount_n"),
        F.col("amount_mean").alias("s_amount_mean"),
        F.col("amount_m2").alias("s_amount_m2"),
        F.col("recent_events").alias("s_recent_events"),
        F.col("dests_seen").alias("s_dests_seen"),
        F.col("last_event_ms").alias("s_last_event_ms"),
        F.col("last_txn_id").alias("s_last_txn_id"),
        F.col("version").alias("s_version"),
    ]


def _hydrate_state(row: dict) -> dict:
    """Turn the joined ``s_*`` columns of one customer group into a state dict."""
    import pandas as pd

    if row.get("s_amount_n") is None or pd.isna(row.get("s_amount_n")):
        return new_state()
    recent_value = row.get("s_recent_events")
    if recent_value is None:
        recent_value = []
    recent = []
    for item in recent_value:
        if item is None:
            continue
        recent.append({"event_ms": int(item["event_ms"]), "amount": float(item["amount"])})
    dests_value = row.get("s_dests_seen")
    if dests_value is None:
        dests_value = []
    dests = [str(item) for item in dests_value if item is not None]
    return state_from_dicts(
        txn_count_total=row.get("s_txn_count_total") or 0,
        amount_n=row.get("s_amount_n") or 0,
        amount_mean=row.get("s_amount_mean") or 0.0,
        amount_m2=row.get("s_amount_m2") or 0.0,
        recent_events=recent,
        dests_seen=dests,
        last_event_ms=row.get("s_last_event_ms") or 0,
        last_txn_id=row.get("s_last_txn_id") or "",
        version=row.get("s_version") or 0,
    )


def _score_group(pdf):
    """Score all events of one customer in event-time order.

    ``groupBy("customer_id").applyInPandas`` guarantees that each customer is
    handled by exactly one Python worker, which is what makes the sequential
    fold correct without a distributed state store.
    """
    import pandas as pd

    if pdf.empty:
        return pdf

    ordered = pdf.sort_values(["event_ts", "txn_id"]).to_dict("records")
    state = _hydrate_state(ordered[0])
    rows = []
    for event in ordered:
        features, state = fold_event(state, event)
        rows.append(
            {
                "txn_id": event["txn_id"],
                "customer_id": event["customer_id"],
                "account_id": event["account_id"],
                "event_time": event["event_time"],
                "event_ts": event["event_ts"],
                "amount": float(event["amount"] or 0.0),
                "payment_type": event["payment_type"],
                "merchant_category": event["merchant_category"],
                "origin_country": event["origin_country"],
                "dest_country": event["dest_country"],
                "prior_txn_count_5m": features["prior_txn_count_5m"],
                "prior_amount_sum_10m": features["prior_amount_sum_10m"],
                "prior_amount_n": features["prior_amount_n"],
                "prior_amount_mean": features["prior_amount_mean"],
                "prior_amount_std": features["prior_amount_std"],
                "is_new_dest": features["is_new_dest"],
                "is_cross_border": features["is_cross_border"],
                "amount_z": features["amount_z"],
                "rule_score": features["rule_score"],
                "risk_score": features["risk_score"],
                "decision": features["decision"],
                "reason_codes": features["reason_codes"],
                "s_txn_count_total": state["txn_count_total"],
                "s_amount_n": state["amount_n"],
                "s_amount_mean": state["amount_mean"],
                "s_amount_m2": state["amount_m2"],
                "s_recent_events": state["recent_events"],
                "s_dests_seen": state["dests_seen"],
                "s_last_event_ms": state["last_event_ms"],
                "s_last_txn_id": state["last_txn_id"],
                "s_version": state["version"],
            }
        )
    return pd.DataFrame(rows)


def _merge_state(spark: SparkSession, scored: DataFrame) -> None:
    """Upsert the last state of every customer touched by this micro-batch."""
    from delta.tables import DeltaTable

    latest = (
        scored.withColumn(
            "_rn",
            F.row_number().over(
                Window.partitionBy("customer_id").orderBy(
                    F.col("event_ts").desc(), F.col("txn_id").desc()
                )
            ),
        )
        .filter(F.col("_rn") == 1)
        .select(
            "customer_id",
            F.col("s_txn_count_total").alias("txn_count_total"),
            F.col("s_amount_n").alias("amount_n"),
            F.col("s_amount_mean").alias("amount_mean"),
            F.col("s_amount_m2").alias("amount_m2"),
            F.col("s_recent_events").alias("recent_events"),
            F.col("s_dests_seen").alias("dests_seen"),
            F.col("s_last_event_ms").alias("last_event_ms"),
            F.col("s_last_txn_id").alias("last_txn_id"),
            F.col("s_version").alias("version"),
            F.current_timestamp().alias("updated_at"),
        )
    )
    target = DeltaTable.forName(spark, STATE_TABLE)
    (
        target.alias("target")
        .merge(latest.alias("source"), "target.customer_id = source.customer_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def score_batch(spark: SparkSession, batch_df: DataFrame, batch_id: int) -> None:
    """Score one streaming micro-batch and persist Silver, Gold and state."""
    if batch_df.isEmpty():
        return

    already_scored = spark.table(SILVER_TABLE).select("txn_id")
    new_events = batch_df.join(already_scored, "txn_id", "left_anti")
    if new_events.isEmpty():
        return

    state = spark.table(STATE_TABLE).select("customer_id", *_state_columns())
    enriched = new_events.join(state, "customer_id", "left")
    scored = (
        enriched.groupBy("customer_id")
        .applyInPandas(_score_group, schema=SCORED_SCHEMA)
        .withColumn("scored_at", F.current_timestamp())
        .withColumn("score_batch_id", F.lit(batch_id).cast("long"))
    )

    # Serverless Spark Connect does not support cache()/persist(), and the
    # anti-join above would return zero rows once Silver has been written.
    # Materialise the scored rows once in a staging Delta table and fan out
    # from there, which keeps Silver, Gold and the state update consistent.
    scored.write.mode("overwrite").saveAsTable(STAGING_TABLE)
    staged = spark.table(STAGING_TABLE)
    staged.select(*SILVER_COLUMNS, "scored_at", "score_batch_id").write.mode(
        "append"
    ).saveAsTable(SILVER_TABLE)
    staged.select(*GOLD_COLUMNS, "scored_at").write.mode("append").saveAsTable(GOLD_TABLE)
    _merge_state(spark, staged)
    spark.sql(f"DROP TABLE IF EXISTS {STAGING_TABLE}")


def run_scoring_stream(spark: SparkSession) -> None:
    """Drain all new Bronze commits with a finite Structured Streaming query."""
    checkpoint = f"{CHECKPOINT_ROOT}/silver"
    query = (
        spark.readStream.table(BRONZE_TABLE)
        .writeStream.foreachBatch(
            lambda frame, batch_id: score_batch(spark, frame, batch_id)
        )
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def table_counts(spark: SparkSession) -> dict:
    """Return the row counts used by the run summary."""
    return {
        "bronze": spark.table(BRONZE_TABLE).count(),
        "silver": spark.table(SILVER_TABLE).count(),
        "gold": spark.table(GOLD_TABLE).count(),
        "state": spark.table(STATE_TABLE).count(),
    }


def decision_counts(spark: SparkSession) -> list[dict]:
    """Return Gold rows grouped by decision for the job output."""
    rows = (
        spark.table(GOLD_TABLE)
        .groupBy("decision")
        .agg(
            F.count("*").alias("txn_count"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
        )
        .orderBy("decision")
        .collect()
    )
    return [row.asDict() for row in rows]


def main() -> None:
    """Entry point used by the ``run_pipeline`` Databricks notebook task."""
    from .monitoring import create_views

    spark = SparkSession.builder.getOrCreate()
    ensure_tables(spark)
    ingest = ingest_bronze(spark, ingest_batch=int(os.environ.get("FRAUD_INGEST_BATCH", "1")))
    print("ingest:", ingest)
    run_scoring_stream(spark)
    create_views(spark)
    print("counts:", table_counts(spark))
    print("decisions:", decision_counts(spark))


if __name__ == "__main__":
    main()
