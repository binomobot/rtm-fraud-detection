# Databricks notebook source
# MAGIC %md
# MAGIC # RTM Fraud Detection - Free Edition streaming pipeline
# MAGIC
# MAGIC Batches `trigger(availableNow=True)` Structured Streaming job:
# MAGIC landing Volume -> bronze -> silver/gold decisions + per-customer state.

# COMMAND ----------

import sys

CODE_PATH = "/Volumes/workspace/fraud_detection/landing/code"
if CODE_PATH not in sys.path:
    sys.path.insert(0, CODE_PATH)

from free_edition_demo.pipeline import main

main()
