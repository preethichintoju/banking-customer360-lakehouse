# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Generate sample source files
# MAGIC Writes two batches of synthetic banking data to a Unity Catalog volume.
# MAGIC Run once before the pipeline. Batch 2 has address changes for ~10% of customers.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from customer360.datagen import generate_dataset, write_dataset

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.raw")
for batch in (1, 2):
    path = f"/Volumes/{CATALOG}/bronze/raw/batch{batch}"
    for p in write_dataset(generate_dataset(n_customers=2000, seed=42, batch=batch), path):
        print("wrote", p)
