# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Data quality
# MAGIC Fails the job if any error-level check fails. Results are appended to gold.dq_results.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from customer360.pipeline import run_quality

results = run_quality(spark, store, RUN_DATE)
display(store.read("gold", "dq_results").filter(f"run_date = '{RUN_DATE}'"))
