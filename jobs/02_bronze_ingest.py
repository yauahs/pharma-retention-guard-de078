# Databricks notebook source
# MAGIC %md
# MAGIC ## Task 2: Bronze Layer — Immutable Raw Ingestion + Cached AI Policy Extraction
# MAGIC Reads CSV, JSONL, and TXT manifests from `/Volumes/tejas_gunjal/raw/landing`, preserves exact raw payloads + SHA-256 hashes, and runs `claude-haiku-5-5` (hash-cached in `bronze.ai_response_cache`) to extract structured retention/legal-hold rules.

# COMMAND ----------

# MAGIC %run ./_common_dbx

# COMMAND ----------

import csv

def _extract_json(text):
    raw = (text or "").strip()
    if "```" in raw:
        for p in raw.split("```"):
            pc = p.replace("json", "", 1).strip()
            if pc.startswith("{"):
                raw = pc; break
    s, e = raw.find("{"), raw.rfind("}")
    if s != -1 and e > s:
        try: return json.loads(raw[s:e+1])
        except Exception: pass
    return {}

def _fb_policy(doc):
    lots = sorted(set(re.findall(r"LOT-\d{4}-\d{4}", doc.get("content", ""))))
    hold = doc.get("doc_type") == "LEGAL_HOLD" or "HOLD" in doc.get("content", "").upper()
    return {"classification": "LEGAL_HOLD_TRIGGER" if hold else "RETENTION_SOP", "regulation": "FDA 21 CFR Part 11 / Part 211", "retention_years": 99 if hold else 7, "hold_active": hold, "affected_lots": lots, "summary": doc.get("title", "")}

run_id = new_run_id("BRZ")
summary = {}

for batch_id, subdir, run_mode in [("BATCH_001", "batch_001", "HAPPY_PATH"), ("BATCH_002", "batch_002", "FAULT_INJECT")]:
    t0 = time.time()
    spark.sql(f"DELETE FROM {CATALOG}.bronze.erp_batch_raw WHERE _batch_id = '{batch_id}'")
    spark.sql(f"DELETE FROM {CATALOG}.bronze.pv_events_raw WHERE _batch_id = '{batch_id}'")
    spark.sql(f"DELETE FROM {CATALOG}.bronze.policy_docs_raw WHERE _batch_id = '{batch_id}'")
    spark.sql(f"DELETE FROM {CATALOG}.bronze.ai_document_extractions WHERE _batch_id = '{batch_id}'")

    # ERP CSV
    erp_vals = []
    for p in sorted(Path(f"{VOLUME_BASE}/{subdir}").glob("erp_batch_orders*.csv")):
        with p.open("r", encoding="utf-8") as f:
            rdr = csv.DictReader(f)
            cols_j = json.dumps(rdr.fieldnames or [])
            for row in rdr:
                pl = json.dumps(row, sort_keys=True)
                erp_vals.append(f"('{batch_id}', '{sql_esc(p.name)}', 'CSV', '{run_mode}', current_timestamp(), '{sha256_text(pl)}', '{sql_esc(pl)}', '{sql_esc(cols_j)}')")
    for i in range(0, len(erp_vals), 50):
        spark.sql(f"INSERT INTO {CATALOG}.bronze.erp_batch_raw VALUES " + ",".join(erp_vals[i:i+50]))

    # PV JSONL
    pv_vals = []
    for p in sorted(Path(f"{VOLUME_BASE}/{subdir}").glob("pv_events*.jsonl")):
        for line in p.read_text(encoding="utf-8").splitlines():
            if not line.strip(): continue
            pl = json.dumps(json.loads(line), sort_keys=True)
            pv_vals.append(f"('{batch_id}', '{sql_esc(p.name)}', 'JSONL', '{run_mode}', current_timestamp(), '{sha256_text(pl)}', '{sql_esc(pl)}')")
    for i in range(0, len(pv_vals), 50):
        spark.sql(f"INSERT INTO {CATALOG}.bronze.pv_events_raw VALUES " + ",".join(pv_vals[i:i+50]))

    # Policy Docs + Cached AI Extraction
    pol_cnt = 0
    mp = Path(f"{VOLUME_BASE}/{subdir}/policies/manifest.jsonl")
    if mp.exists():
        for line in mp.read_text(encoding="utf-8").splitlines():
            if not line.strip(): continue
            doc = json.loads(line)
            spark.sql(f"INSERT INTO {CATALOG}.bronze.policy_docs_raw VALUES ('{batch_id}', '{sql_esc(doc['doc_id'])}', '{sql_esc(doc['doc_type'])}', '{sql_esc(doc['title'])}', '{sql_esc(doc['effective_date'])}', '{sql_esc(doc['content'])}', '{sql_esc(doc['doc_id'])}.txt', current_timestamp(), '{sha256_text(doc['content'])}')")
            prompt = f"Return ONLY JSON with keys classification, regulation, retention_years (int), hold_active (bool), affected_lots (array of LOT-YYYY-NNNN), summary (1 sentence).\n\nDOCUMENT ({doc['doc_id']}):\n{doc['content']}"
            fb = _fb_policy(doc)
            raw = ai_query_cached(run_id, "BRONZE_AI_POLICY_EXTRACT", MODEL_FAST, prompt, json.dumps(fb))
            parsed = _extract_json(raw) or fb
            lots_csv = ",".join(sorted(set(str(x).strip() for x in (parsed.get("affected_lots") or fb["affected_lots"]) if x)))
            ret_y = int(parsed.get("retention_years") or (99 if parsed.get("hold_active") else 7))
            hold_b = bool(parsed.get("hold_active", fb["hold_active"]))
            spark.sql(f"INSERT INTO {CATALOG}.bronze.ai_document_extractions VALUES ('{sql_esc(doc['doc_id'])}', '{batch_id}', '{sql_esc(doc['doc_type'])}', '{sql_esc(json.dumps(parsed))}', '{sql_esc(str(parsed.get('classification', fb['classification'])))}', '{sql_esc(lots_csv)}', {ret_y}, {str(hold_b).lower()}, '{sql_esc(str(parsed.get('regulation', fb['regulation'])))}', '', 0.0, '{MODEL_FAST}', current_timestamp())")
            pol_cnt += 1

    tot = len(erp_vals) + len(pv_vals) + pol_cnt
    log_run(run_id, batch_id, run_mode, "BRONZE_INGEST", "SUCCEEDED", tot, tot, 0, 0, int((time.time()-t0)*1000), f"CSV={len(erp_vals)}, JSONL={len(pv_vals)}, PolicyDocs={pol_cnt}")
    summary[batch_id] = {"erp_raw": len(erp_vals), "pv_raw": len(pv_vals), "policy_docs": pol_cnt}

log_info_dict("BRONZE_INGEST", summary)
