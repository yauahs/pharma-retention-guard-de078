# Databricks notebook source
# MAGIC %md
# MAGIC ### Parameterized Silver Notebook: ERP Batch Orders (`silver_erp`)
# MAGIC Parameters injected by `02_silver_orchestrator` from `config.pipeline_metadata_registry`.

# COMMAND ----------

# MAGIC %run ./_helpers

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "PIPE-ERP-001")
dbutils.widgets.text("bronze_table", f"{CATALOG}.bronze.erp_batch_raw")
dbutils.widgets.text("silver_table", f"{CATALOG}.silver.erp_batch_clean")
dbutils.widgets.text("run_id", new_run_id("SLV_ERP"))

pid = dbutils.widgets.get("pipeline_id")
btbl = dbutils.widgets.get("bronze_table")
stbl = dbutils.widgets.get("silver_table")
run_id = dbutils.widgets.get("run_id")

t0 = time.time()
CANON = ["record_id","lot_number","ndc_code","product_name","domain","customer_id","customer_name","manufacture_date","expiry_date","shipment_date","quantity_units","invoice_amount_usd","contract_status","qa_signature_present","source_purge_request","notes","event_ts"]
DESC = {"lot_number": "pharmaceutical manufacturing batch lot number id", "record_id": "unique record id", "ndc_code": "national drug code"}
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

def _d(v):
    if not v or not isinstance(v, str) or not DATE_RE.match(v.strip()): return None
    try: datetime.strptime(v.strip(), "%Y-%m-%d"); return v.strip()
    except ValueError: return None

spark.sql(f"DELETE FROM {stbl}")
seen, stats_out = set(), {}

for b_row in q_dicts(f"SELECT DISTINCT _batch_id FROM {btbl} ORDER BY _batch_id"):
    bid = b_row["_batch_id"]
    raw_rows = q_dicts(f"SELECT _source_file, _payload_hash, _raw_payload, _schema_columns FROM {btbl} WHERE _batch_id='{bid}' ORDER BY _ingest_ts, _payload_hash")
    in_cols = json.loads(raw_rows[0]["_schema_columns"]) if raw_rows else CANON
    missing = [c for c in CANON if c not in in_cols]
    added = [c for c in in_cols if c not in CANON]
    col_map = {}

    if missing or added:
        mvecs = {mc: ai_embed_cached(run_id, "SLV_ERP_EMBED_CANON", f"{mc}: {DESC.get(mc, mc)}") for mc in missing}
        for col in added:
            cv = ai_embed_cached(run_id, "SLV_ERP_EMBED_NEW", col.replace("_", " "))
            bc, bs = "", 0.0
            for mc, mv in mvecs.items():
                s = cosine_sim(cv, mv) if (cv and mv) else (0.85 if "lot" in col and "lot" in mc else 0.0)
                if s > bs: bs, bc = s, mc
            ren = bs >= 0.45 and bool(bc)
            sug = bc if ren else "EXTEND_SCHEMA"
            if ren: col_map[col] = bc
            dtype = "COLUMN_RENAME_DETECTED" if ren else "NEW_COLUMN_ADDED"
            expl = f"'{col}' matches '{bc}' (sim={bs:.4f})." if ren else f"New column '{col}' added (max sim={bs:.4f})."
            spark.sql(f"INSERT INTO {CATALOG}.silver.schema_drift_events VALUES ('DRF-{bid}-{col.upper()}', '{bid}', 'erp_batch', '{dtype}', '{sql_esc(col)}', '{sql_esc(sug)}', {round(bs,4)}, '{sql_esc(expl)}', 'PENDING_STEWARD_APPROVAL', current_timestamp())")
            spark.sql(f"MERGE INTO {CATALOG}.config.schema_mapping_registry t USING (SELECT 'MAP-{bid}-{col.upper()}' AS mapping_id, 'erp_batch' AS source_table, '{sql_esc(col)}' AS incoming_column, '{sql_esc(sug)}' AS canonical_column, '{dtype}' AS mapping_type, {round(bs,4)} AS similarity_score, 'PENDING_APPROVAL' AS approval_status, 'AI_EMBEDDING_MAPPER' AS proposed_by, current_timestamp() AS updated_at) s ON t.mapping_id=s.mapping_id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")

    valid_sql, quar_sql, ded, rv, vv = [], [], 0, 0.0, 0.0
    for idx, r in enumerate(raw_rows, 1):
        o = {col_map.get(k, k): v for k, v in json.loads(r["_raw_payload"]).items()}
        try: inv = float(o.get("invoice_amount_usd") or 0)
        except Exception: inv = -1.0
        if inv > 0: rv += inv
        rid = str(o.get("record_id") or "").strip()
        lot = str(o.get("lot_number") or "").strip()
        ndc = str(o.get("ndc_code") or "").strip()
        md, ed = _d(o.get("manufacture_date")), _d(o.get("expiry_date"))
        sd = _d(o.get("shipment_date")) or md
        try: qty = int(float(o.get("quantity_units")))
        except Exception: qty = -1
        fr = fd = fs = fm = ff = ""
        if not rid or not lot or not ndc:
            fr, fd, fs, fm, ff = "DQ-CMP-01", "COMPLETENESS", "HIGH", "Missing primary key/lot/NDC.", "Backfill identifiers."
        elif not md or not ed or ed < md:
            fr, fd, fs, fm, ff = "DQ-CMP-02", "VALIDITY", "HIGH", f"Invalid or inverted dates (mfg={o.get('manufacture_date')}, exp={o.get('expiry_date')}).", "Correct batch dates."
        elif qty <= 0 or inv < 0:
            fr, fd, fs, fm, ff = "DQ-VAL-01", "VALIDITY", "MEDIUM", f"Invalid numeric values (qty={qty}, amt={inv}).", "Separate reversal/credit memo."
        if fr:
            quar_sql.append(f"('Q-{bid}-ERP-{idx:02d}', '{bid}', 'erp_batch', '{sql_esc(rid or 'NULL_KEY')}', '{fr}', '{fd}', '{fs}', '{sql_esc(fm)}', '{sql_esc(ff)}', '{sql_esc(r['_raw_payload'])}', current_timestamp())")
            continue
        if rid in seen: ded += 1; continue
        seen.add(rid); vv += inv
        qa = str(o.get("qa_signature_present") or "false").lower() == "true"
        pr = str(o.get("source_purge_request") or "false").lower() == "true"
        br = str(o.get("cold_chain_breach_flag") or "N").upper()
        nt = str(o.get("notes") or "")
        ets = str(o.get("event_ts") or "2026-12-19T00:00:00Z").replace("Z", "")
        valid_sql.append(f"('{sql_esc(rid)}', '{sql_esc(lot)}', '{sql_esc(ndc)}', '{sql_esc(o.get('product_name'))}', '{sql_esc(o.get('domain'))}', '{sql_esc(o.get('customer_id'))}', '{sql_esc(o.get('customer_name'))}', DATE'{md}', DATE'{ed}', DATE'{sd}', {qty}, {round(inv,2)}, '{sql_esc(o.get('contract_status') or 'ACTIVE')}', {str(qa).lower()}, {str(pr).lower()}, '{sql_esc(br)}', '{sql_esc(nt)}', '{'PURGE_REQUEST' if pr else 'ROUTINE'}', TIMESTAMP'{ets}', '{bid}', '{sql_esc(r['_source_file'])}', '{r['_payload_hash']}', current_timestamp())")

    if valid_sql: spark.sql(f"INSERT INTO {stbl} VALUES " + ",".join(valid_sql))
    if quar_sql: spark.sql(f"INSERT INTO {CATALOG}.silver.quarantine_records VALUES " + ",".join(quar_sql))
    unacc = len(raw_rows) - (len(valid_sql) + len(quar_sql) + ded)
    spark.sql(f"INSERT INTO {CATALOG}.gold.reconciliation_matrix VALUES ('REC-{bid}-ERP', '{bid}', 'erp_batch', {len(raw_rows)}, {len(valid_sql)}, {len(quar_sql)}, {ded}, {unacc}, '{'PASS' if unacc == 0 else 'FAIL'}', {round(rv,2)}, {round(vv,2)}, current_timestamp())")
    stats_out[bid] = {"in": len(raw_rows), "valid": len(valid_sql), "quar": len(quar_sql), "dup": ded}

log_run(run_id, pid, "SILVER", "SILVER_ERP", "SUCCEEDED", sum(v["in"] for v in stats_out.values()), sum(v["valid"] for v in stats_out.values()), sum(v["quar"] for v in stats_out.values()), sum(v["dup"] for v in stats_out.values()), int((time.time()-t0)*1000), json.dumps(stats_out))
dbutils.notebook.exit(json.dumps(stats_out))
