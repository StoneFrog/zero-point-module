# Databricks notebook source
# MAGIC %load_ext autoreload
# MAGIC %autoreload 2
# MAGIC # Enables autoreload; learn more at https://docs.databricks.com/en/files/workspace-modules.html#autoreload-for-python-modules
# MAGIC # To disable autoreload; run %autoreload 0

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC # ENTSO-E Bronze ingestion
# MAGIC Thin entry point: configure the package path and secret backend, then run.

# COMMAND ----------

import sys
from pathlib import Path

defaults = {
    "project_src": "../src",
    "catalog": "energy",
    "job_run_id": "",
    "start_date": "", "end_date": "",
    "zones": "ALL", "required_zones": "",
    "optional_zones": "GB", "mode": "missing",
    "max_days": "31", "batch_size": "100",
    "min_request_interval_s": "0.4",
    "secret_backend": "scope",
    "secret_scope": "entsoe", "secret_key": "api-token",
    "secret_catalog": "energy", "secret_schema": "secrets",
    "uc_secret_key": "entsoe_api_token",
}
for name, default in defaults.items():
    dbutils.widgets.text(name, default)
p = {name: dbutils.widgets.get(name).strip() for name in defaults}

source_dir = Path(p["project_src"]) if p["project_src"] else Path.cwd().parent / "src"
if not (source_dir / "energy_pipeline" / "__init__.py").is_file():
    raise ValueError("Set project_src to the absolute workspace path of the src directory.")
sys.path.insert(0, str(source_dir))

# COMMAND ----------

# COMMAND ----------

p = {
    name: dbutils.widgets.get(name).strip()
    for name in defaults
}

from energy_pipeline.entsoe.client import EntsoeClient
from energy_pipeline.ingestion.bronze import run_ingestion

if p["secret_backend"] == "scope":
    api_token = dbutils.secrets.get(scope=p["secret_scope"], key=p["secret_key"])
elif p["secret_backend"] == "unity_catalog":
    api_token = dbutils.secrets.get(
        catalog=p["secret_catalog"], schema=p["secret_schema"], key=p["uc_secret_key"]
    )
else:
    raise ValueError("secret_backend must be scope or unity_catalog")

client = EntsoeClient(token=api_token, min_interval=float(p["min_request_interval_s"]))
del api_token
ingestion_summary = run_ingestion(spark, client, p)
