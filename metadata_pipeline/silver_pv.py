# Databricks notebook source
# MAGIC %md
# MAGIC ### Parameterized Silver Notebook: Pharmacovigilance & Cold Chain (`silver_pv`)
# MAGIC Parameters injected by `02_silver_orchestrator` from `config.pipeline_metadata_registry`.

# COMMAND ----------

# MAGIC %run ./_helpers

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "PIPE-PV-002")
dbutils.widgets.text("bronze_table", f"{CATALOG}.bronze.pv_events_raw")
dbutils.widgets.text("silver_table", f"{CATALOG}.silver.pv_events_clean")
dbutils.widgets.text("sla_hours", "48")
dbutils.widgets.text("run_id", new_run_id("SLV_PV"))

pid = dbutils.widgets.get("pipeline_id")
btbl = dbutils.widgets.get("bronze_table")
stbl = dbutils.widgets.get("silver_table")
sla_h = float(dbutils.widgets.get("sla_hours"))
run_id = dbutils.widgets.get("run_id")

t0 = time.time()
VALID_SEV = {"LOW", "MEDIUM", "HIGH", "CRITICAL"}
spark.sql(f"DELETE FROM {stbl}")
seen, stats_out = set(), {}

for b_row in q_dicts(f"SELECT DISTINCT _batch_id FROM {btbl} ORDER BY _batch_id"):
    bid = b_row["_batch_id"]
    raw_rows = q_dicts(f"SELECT _source_file, _payload_hash, _raw_payload FROM {btbl} WHERE _batch_id='{bid}' ORDER BY _ingest_ts, _payload_hash")
    valid_sql, quar_sql, ded = [], [], 0
    for idx, r in enumerate(raw_rows, 1):
        o = json.loads(r["_raw_payload"])
        eid = str(o.get("event_id") or "").strip()
        lot = str(o.get("lot_number") or "").strip()
        ed = str(o.get("event_date") or "").strip()
        sev = str(o.get("severity") or "").upper()
        if not eid or not lot or not ed:
            quar_sql.append(f"('Q-{bid}-PV-{idx:02d}', '{bid}', 'pv_events', '{sql_esc(eid or 'NULL_EVT')}', 'DQ-CMP-03', 'COMPLETENESS', 'HIGH', 'Missing required lot_number/event_id/date.', 'Link valid lot_number.', '{sql_esc(r['_raw_payload'])}', current_timestamp())")
            continue
        if sev not in VALID_SEV:
            quar_sql.append(f"('Q-{bid}-PV-{idx:02d}', '{bid}', 'pv_events', '{sql_esc(eid)}', 'DQ-VAL-02', 'VALIDITY', 'MEDIUM', 'Invalid severity {sev}.', 'Map to ICH/MedDRA severity.', '{sql_esc(r['_raw_payload'])}', current_timestamp())")
            continue
        if eid in seen: ded += 1; continue
        seen.add(eid)
        ets = str(o.get("event_ts") or f"{ed}T00:00:00Z")
        its = str(o.get("ingested_at") or ets)
        try: lag = max(0.0, round((datetime.fromisoformat(its.replace("Z","+00:00")) - datetime.fromisoformat(ets.replace("Z","+00:00"))).total_seconds()/3600.0, 2))
        except Exception: lag = 0.0
        late = lag > sla_h
        sm = o.get("sensor_metrics") or {}
        valid_sql.append(f"('{sql_esc(eid)}', '{sql_esc(lot)}', '{sql_esc(o.get('domain'))}', '{sql_esc(o.get('event_type'))}', '{sev}', {str(bool(o.get('open_investigation'))).lower()}, DATE'{ed}', TIMESTAMP'{ets.replace('Z','')}', {float(sm.get('min_temp_c',0))}, {float(sm.get('max_temp_c',0))}, {int(sm.get('excursion_minutes',0))}, '{sql_esc(o.get('reporter'))}', '{sql_esc(o.get('narrative'))}', TIMESTAMP'{its.replace('Z','')}', {lag}, {str(late).lower()}, '{bid}', '{sql_esc(r['_source_file'])}', '{r['_payload_hash']}')")

    if valid_sql: spark.sql(f"INSERT INTO {stbl} VALUES " + ",".join(valid_sql))
    if quar_sql: spark.sql(f"INSERT INTO {CATALOG}.silver.quarantine_records VALUES " + ",".join(quar_sql))
    unacc = len(raw_rows) - (len(valid_sql) + len(quar_sql) + ded)
    spark.sql(f"INSERT INTO {CATALOG}.gold.reconciliation_matrix VALUES ('REC-{bid}-PV', '{bid}', 'pv_events', {len(raw_rows)}, {len(valid_sql)}, {len(quar_sql)}, {ded}, {unacc}, '{'PASS' if unacc == 0 else 'FAIL'}', 0.0, 0.0, current_timestamp())")
    stats_out[bid] = {"in": len(raw_rows), "valid": len(valid_sql), "quar": len(quar_sql), "dup": ded}

log_run(run_id, pid, "SILVER", "SILVER_PV", "SUCCEEDED", sum(v["in"] for v in stats_out.values()), sum(v["valid"] for v in stats_out.values()), sum(v["quar"] for v in stats_out.values()), sum(v["dup"] for v in stats_out.values()), int((time.time()-t0)*1000), json.dumps(stats_out))
dbutils.notebook.exit(json.dumps(stats_out))
