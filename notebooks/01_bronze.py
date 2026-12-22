# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: land raw files

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from customer360.pipeline import run_bronze

run_bronze(spark, store, RAW_DIR, batch_id=RUN_DATE.strftime("%Y%m%d"))
display(spark.sql(f"SHOW TABLES IN {CATALOG}.bronze"))
