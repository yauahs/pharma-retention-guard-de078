# Databricks notebook source
# MAGIC %md
# MAGIC ## Task 1: Single Generic Metadata-Driven Bronze Loader
# MAGIC - **NO data generation here** — reads real landing files straight from `/Volumes/tejas_gunjal/raw/landing/`
# MAGIC - **NO hardcoded table names or paths** — loads `pipeline_metadata.csv` into `config.pipeline_metadata_registry` and loops over every active row!
# MAGIC - Supports `CSV`, `JSONL`, and `TXT` policy manifests (with cached `claude-haiku-5-5` policy extraction).

# COMMAND ----------

# MAGIC %run ./_helpers

# COMMAND ----------

run_id = new_run_id("BRZ_META")
t0 = time.time()

# 1. Refresh metadata registry directly from CSV config in landing volume
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CONFIG_TABLE} (
    pipeline_id STRING, domain STRING, source_format STRING, source_path STRING,
    bronze_table STRING, silver_table STRING, gold_table STRING,
    silver_notebook_path STRING, gold_notebook_path STRING,
    primary_key STRING, retention_years INT, archive_after_years INT,
    sla_hours INT, delete_mode STRING, owner_role STRING, execution_order INT,
    is_active BOOLEAN, updated_at TIMESTAMP
) USING DELTA
""")

# Drop & recreate cleanly if schema evolved from previous version
existing_cols = {c.name for c in spark.table(CONFIG_TABLE).schema.fields}
if "silver_notebook_path" not in existing_cols:
    spark.sql(f"DROP TABLE IF EXISTS {CONFIG_TABLE}")
    spark.sql(f"""
        CREATE TABLE {CONFIG_TABLE} (
            pipeline_id STRING, domain STRING, source_format STRING, source_path STRING,
            bronze_table STRING, silver_table STRING, gold_table STRING,
            silver_notebook_path STRING, gold_notebook_path STRING,
            primary_key STRING, retention_years INT, archive_after_years INT,
            sla_hours INT, delete_mode STRING, owner_role STRING, execution_order INT,
            is_active BOOLEAN, updated_at TIMESTAMP
        ) USING DELTA
    """)

spark.sql(f"DELETE FROM {CONFIG_TABLE}")
with open(CONFIG_CSV, "r", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        spark.sql(f"""
            INSERT INTO {CONFIG_TABLE} VALUES (
                '{sql_esc(r['pipeline_id'])}', '{sql_esc(r['domain'])}', '{sql_esc(r['source_format'])}',
                '{sql_esc(r['source_path'])}', '{sql_esc(r['bronze_table'])}', '{sql_esc(r['silver_table'])}',
                '{sql_esc(r['gold_table'])}', '{sql_esc(r['silver_notebook_path'])}', '{sql_esc(r['gold_notebook_path'])}',
                '{sql_esc(r['primary_key'])}', {int(r['retention_years'])}, {int(r['archive_after_years'])},
                {int(r['sla_hours'])}, '{sql_esc(r['delete_mode'])}', '{sql_esc(r['owner_role'])}',
                {int(r['execution_order'])}, true, current_timestamp()
            )
        """)

# Helper to infer batch ID & run mode from landing filename
def _batch_meta(fname):
    up = fname.upper()
    bid = "BATCH_002" if "BATCH_002" in up else "BATCH_001"
    mode = "FAULT_INJECT" if ("FAULT" in up or "HOLD" in up or "BATCH_002" in up) else "HAPPY_PATH"
    return bid, mode

def _extract_json(txt):
    s, e = (txt or "").find("{"), (txt or "").rfind("}")
    if s != -1 and e > s:
        try: return json.loads(txt[s:e+1])
        except Exception: pass
    return {}

def _fb_policy(doc):
    lots = sorted(set(re.findall(r"LOT-\d{4}-\d{4}", doc.get("content", ""))))
    hold = doc.get("doc_type") == "LEGAL_HOLD" or "HOLD" in doc.get("content", "").upper()
    return {"classification": "LEGAL_HOLD_TRIGGER" if hold else "RETENTION_SOP", "regulation": "FDA 21 CFR Part 11 / Part 211", "retention_years": 99 if hold else 7, "hold_active": hold, "affected_lots": lots, "summary": doc.get("title", "")}

# 2. Clear AI extractions & run logs for clean 10-row demo snapshot
spark.sql(f"DELETE FROM {CATALOG}.bronze.ai_document_extractions")
spark.sql(f"DELETE FROM {CATALOG}.ops.pipeline_run_log")

# 3. SINGLE generic loop driven purely by config table!
summary = []
for cfg in get_active_pipelines():
    pid = cfg["pipeline_id"]
    fmt = cfg["source_format"].upper()
    btbl = cfg["bronze_table"]
    files = sorted(glob.glob(cfg["source_path"]))
    spark.sql(f"DELETE FROM {btbl}")
    loaded = 0

    for fp in files:
        fname = Path(fp).name
        bid, mode = _batch_meta(fname)

        if fmt == "CSV":
            with open(fp, "r", encoding="utf-8") as f:
                rdr = csv.DictReader(f)
                cols_j = json.dumps(rdr.fieldnames or [])
                vals = []
                for row in rdr:
                    pl = json.dumps(row, sort_keys=True)
                    vals.append(f"('{bid}', '{sql_esc(fname)}', 'CSV', '{mode}', current_timestamp(), '{sha256_text(pl)}', '{sql_esc(pl)}', '{sql_esc(cols_j)}')")
                if vals:
                    spark.sql(f"INSERT INTO {btbl} VALUES " + ",".join(vals))
                loaded += len(vals)

        elif fmt == "JSONL":
            vals = []
            for line in Path(fp).read_text(encoding="utf-8").splitlines():
                if not line.strip(): continue
                pl = json.dumps(json.loads(line), sort_keys=True)
                vals.append(f"('{bid}', '{sql_esc(fname)}', 'JSONL', '{mode}', current_timestamp(), '{sha256_text(pl)}', '{sql_esc(pl)}')")
            if vals:
                spark.sql(f"INSERT INTO {btbl} VALUES " + ",".join(vals))
            loaded += len(vals)

        elif fmt == "TXT":
            for line in Path(fp).read_text(encoding="utf-8").splitlines():
                if not line.strip(): continue
                doc = json.loads(line)
                spark.sql(f"INSERT INTO {btbl} VALUES ('{bid}', '{sql_esc(doc['doc_id'])}', '{sql_esc(doc['doc_type'])}', '{sql_esc(doc['title'])}', '{sql_esc(doc['effective_date'])}', '{sql_esc(doc['content'])}', '{sql_esc(fname)}', current_timestamp(), '{sha256_text(doc['content'])}')")
                fb = _fb_policy(doc)
                prompt = f"Return ONLY valid JSON with keys classification, regulation, retention_years (int), hold_active (bool), affected_lots (array of LOT-YYYY-NNNN), summary (1 sentence).\nDOC ({doc['doc_id']}): {doc['content']}"
                parsed = _extract_json(ai_query_cached(run_id, "BRONZE_AI_POLICY_EXTRACT", MODEL_FAST, prompt, json.dumps(fb))) or fb
                lots_csv = ",".join(sorted(set(str(x).strip() for x in (parsed.get("affected_lots") or fb["affected_lots"]) if x)))
                ret_y = int(parsed.get("retention_years") or fb["retention_years"])
                hold_b = bool(parsed.get("hold_active", fb["hold_active"]))
                spark.sql(f"INSERT INTO {CATALOG}.bronze.ai_document_extractions VALUES ('{sql_esc(doc['doc_id'])}', '{bid}', '{sql_esc(doc['doc_type'])}', '{sql_esc(json.dumps(parsed))}', '{sql_esc(str(parsed.get('classification', fb['classification'])))}', '{sql_esc(lots_csv)}', {ret_y}, {str(hold_b).lower()}, '{sql_esc(str(parsed.get('regulation', fb['regulation'])))}', '', 0.0, '{MODEL_FAST}', current_timestamp())")
                loaded += 1

    log_run(run_id, pid, fmt, "BRONZE_LOADER", "SUCCEEDED", loaded, loaded, 0, 0, int((time.time()-t0)*1000), f"Loaded {loaded} rows from {cfg['source_path']} into {btbl}")
    summary.append({"pipeline_id": pid, "format": fmt, "bronze_table": btbl, "rows_loaded": loaded, "files": len(files)})

display(spark.createDataFrame(summary))
