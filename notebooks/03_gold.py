# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: SCD2 customer dimension and Customer 360

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from customer360.pipeline import run_gold

run_gold(spark, store, RUN_DATE)
display(store.read("gold", "customer_360").orderBy("total_deposits", ascending=False).limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC Customers with address history (closed SCD2 rows):

# COMMAND ----------

display(spark.sql(f"""
    SELECT common_customer_id, city, effective_from, effective_to, is_current
    FROM {CATALOG}.gold.dim_customer
    WHERE common_customer_id IN (
        SELECT common_customer_id FROM {CATALOG}.gold.dim_customer WHERE NOT is_current)
    ORDER BY common_customer_id, effective_from
"""))
