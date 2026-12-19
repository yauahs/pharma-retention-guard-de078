# Databricks notebook source
# MAGIC %md
# MAGIC ## Task 2: Metadata-Driven Silver Orchestrator
# MAGIC Reads `silver_notebook_path` and all table parameters straight from **`config.pipeline_metadata_registry`** and executes each domain Silver notebook dynamically using `dbutils.notebook.run(...)`. Zero hardcoding!

# COMMAND ----------

# MAGIC %run ./_helpers

# COMMAND ----------

# Clear derived Silver & reconciliation tables once before dynamic execution
for tbl in [
    f"{CATALOG}.silver.quarantine_records",
    f"{CATALOG}.silver.schema_drift_events",
    f"{CATALOG}.gold.reconciliation_matrix",
]:
    spark.sql(f"DELETE FROM {tbl}")

run_id = new_run_id("SLV_ORCH")
results = []

for cfg in get_active_pipelines():
    t0 = time.time()
    params = {
        "pipeline_id": str(cfg["pipeline_id"]),
        "domain": str(cfg["domain"]),
        "bronze_table": str(cfg["bronze_table"]),
        "silver_table": str(cfg["silver_table"]),
        "primary_key": str(cfg["primary_key"]),
        "sla_hours": str(cfg["sla_hours"]),
        "run_id": run_id,
    }
    nb_path = cfg["silver_notebook_path"]
    print(f"Executing Silver notebook from config: {nb_path} | params={params}")
    ret = dbutils.notebook.run(nb_path, 300, params)
    results.append({"pipeline_id": cfg["pipeline_id"], "notebook": nb_path, "result": ret, "duration_s": round(time.time() - t0, 1)})

display(spark.createDataFrame(results))
