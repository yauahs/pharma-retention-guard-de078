# Databricks notebook source
# MAGIC %md
# MAGIC ## Task 3: Metadata-Driven Gold Orchestrator
# MAGIC Reads `gold_notebook_path` and retention parameters straight from **`config.pipeline_metadata_registry`** and executes each domain Gold notebook dynamically using `dbutils.notebook.run(...)`. Zero hardcoding!

# COMMAND ----------

# MAGIC %run ./_helpers

# COMMAND ----------

run_id = new_run_id("GLD_ORCH")
results = []

for cfg in get_active_pipelines():
    t0 = time.time()
    params = {
        "pipeline_id": str(cfg["pipeline_id"]),
        "domain": str(cfg["domain"]),
        "silver_table": str(cfg["silver_table"]),
        "gold_table": str(cfg["gold_table"]),
        "retention_years": str(cfg["retention_years"]),
        "archive_after_years": str(cfg["archive_after_years"]),
        "delete_mode": str(cfg["delete_mode"]),
        "run_id": run_id,
    }
    nb_path = cfg["gold_notebook_path"]
    print(f"Executing Gold notebook from config: {nb_path} | params={params}")
    ret = dbutils.notebook.run(nb_path, 300, params)
    results.append({"pipeline_id": cfg["pipeline_id"], "notebook": nb_path, "result": ret, "duration_s": round(time.time() - t0, 1)})

display(spark.createDataFrame(results))
