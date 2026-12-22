# Databricks notebook source
# Shared setup for the pipeline notebooks: makes the repo's src/ importable,
# reads the job parameters and builds the Unity Catalog store.

import os
import sys
from datetime import date

sys.path.insert(0, os.path.abspath("../src"))

from customer360.storage import CatalogStore

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("raw_dir", "/Volumes/workspace/bronze/raw/batch1")
dbutils.widgets.text("run_date", date.today().isoformat())
dbutils.widgets.text("secret_scope", "customer360")

CATALOG = dbutils.widgets.get("catalog")
RAW_DIR = dbutils.widgets.get("raw_dir")
RUN_DATE = date.fromisoformat(dbutils.widgets.get("run_date"))
SECRET_SCOPE = dbutils.widgets.get("secret_scope")

store = CatalogStore(spark, catalog=CATALOG)
store.ensure_schemas()
print(f"catalog={CATALOG} raw_dir={RAW_DIR} run_date={RUN_DATE}")
