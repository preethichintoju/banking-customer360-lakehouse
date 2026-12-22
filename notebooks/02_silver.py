# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: standardise, match customers, mask PII
# MAGIC The masking salt is read from a secret scope; see the README for setup.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from customer360.pipeline import run_silver

salt = dbutils.secrets.get(scope=SECRET_SCOPE, key="masking_salt")
run_silver(spark, store, salt)
display(store.read("silver", "customers_masked").limit(20))
