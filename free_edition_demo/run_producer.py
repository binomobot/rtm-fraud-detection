# Databricks notebook source
# MAGIC %md
# MAGIC # RTM Fraud Detection - Free Edition producer
# MAGIC
# MAGIC Writes one deterministic, contract-compliant batch of payment events into
# MAGIC `/Volumes/workspace/fraud_detection/landing/batch=<n>`. The streaming
# MAGIC pipeline reads those JSON files instead of an MSK topic.

# COMMAND ----------

import sys

CODE_PATH = "/Volumes/workspace/fraud_detection/landing/code"
if CODE_PATH not in sys.path:
    sys.path.insert(0, CODE_PATH)

from free_edition_demo.producer import main

dbutils.widgets.text("batch", "1", "Batch number (1 or 2)")
main()
