# Databricks notebook source
# MAGIC %md
# MAGIC ### Parameterized Gold Notebook: Safety & Cold-Chain Retention (`gold_pv_safety`)

# COMMAND ----------

# MAGIC %run ./_helpers

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "PIPE-PV-002")
dbutils.widgets.text("silver_table", f"{CATALOG}.silver.pv_events_clean")
dbutils.widgets.text("gold_table", f"{CATALOG}.gold.pv_safety_retention_gold")
dbutils.widgets.text("retention_years", "10")
dbutils.widgets.text("archive_after_years", "5")
dbutils.widgets.text("run_id", new_run_id("GLD_PV"))

pid = dbutils.widgets.get("pipeline_id")
stbl = dbutils.widgets.get("silver_table")
gtbl = dbutils.widgets.get("gold_table")
run_id = dbutils.widgets.get("run_id")

t0 = time.time()
spark.sql(f"DELETE FROM {gtbl}")
spark.sql(f"""
INSERT INTO {gtbl}
SELECT p.event_id, p.lot_number, p.domain, p.event_type, p.severity, p.open_investigation,
       p.event_date,
       CASE WHEN p.domain='PHARMACOVIGILANCE' THEN 10 ELSE 5 END,
       add_months(p.event_date, CASE WHEN p.domain='PHARMACOVIGILANCE' THEN 120 ELSE 60 END),
       add_months(p.event_date, CASE WHEN p.domain='PHARMACOVIGILANCE' THEN 60 ELSE 24 END),
       p.arrival_lag_hours,
       CASE WHEN p.is_late_arrival THEN 'LATE_SLA_BREACH' ELSE 'ON_TIME' END,
       p.max_temp_c, p.excursion_minutes,
       CASE WHEN p.excursion_minutes > 0 OR p.max_temp_c > 8.0 THEN 'YES' ELSE 'NO' END,
       CASE
         WHEN p.open_investigation THEN 'LOCKED_OPEN_INVESTIGATION'
         WHEN p.is_late_arrival AND p.severity='CRITICAL' THEN 'ESCALATED_LATE_SAFETY'
         ELSE 'ACTIVE_MONITORED'
       END,
       CASE
         WHEN p.open_investigation THEN 'Locked until safety investigation closes.'
         WHEN p.is_late_arrival THEN 'Arrived past 48h SLA; flagged for review.'
         WHEN p.excursion_minutes > 0 THEN 'Cold-chain excursion preserved for GDP audit.'
         ELSE 'Within active safety retention window.'
       END,
       p._batch_id, p._source_file, current_timestamp()
FROM {stbl} p
""")
cnt = int(q_scalar(f"SELECT COUNT(*) FROM {gtbl}") or 0)
log_run(run_id, pid, "GOLD", "GOLD_PV_SAFETY", "SUCCEEDED", cnt, cnt, 0, 0, int((time.time()-t0)*1000), f"Built {cnt} rows in {gtbl}")
dbutils.notebook.exit(json.dumps({"rows": cnt}))
