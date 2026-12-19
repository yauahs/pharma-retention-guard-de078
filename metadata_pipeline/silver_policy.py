# Databricks notebook source
# MAGIC %md
# MAGIC ### Parameterized Silver Notebook: Policy & Legal Hold Rules (`silver_policy`)
# MAGIC Detects near-duplicate hold addendums via embeddings (`bge-large-en`) and flattens lot-level rules into Silver.

# COMMAND ----------

# MAGIC %run ./_helpers

# COMMAND ----------

dbutils.widgets.text("pipeline_id", "PIPE-POL-003")
dbutils.widgets.text("bronze_table", f"{CATALOG}.bronze.policy_docs_raw")
dbutils.widgets.text("silver_table", f"{CATALOG}.silver.policy_rules_active")
dbutils.widgets.text("run_id", new_run_id("SLV_POL"))

pid = dbutils.widgets.get("pipeline_id")
btbl = dbutils.widgets.get("bronze_table")
stbl = dbutils.widgets.get("silver_table")
run_id = dbutils.widgets.get("run_id")

t0 = time.time()
docs = q_dicts(f"SELECT doc_id, title, content FROM {btbl} ORDER BY doc_id")
vecs = {d["doc_id"]: ai_embed_cached(run_id, "SLV_POL_EMBED", f"{d['title']} {d['content'][:500]}") for d in docs}
for d in docs:
    best_id, best_s = "", 0.0
    for oid, ov in vecs.items():
        if oid == d["doc_id"]: continue
        s = cosine_sim(vecs[d["doc_id"]], ov)
        if s > best_s: best_s, best_id = s, oid
    if best_id:
        spark.sql(f"UPDATE {CATALOG}.bronze.ai_document_extractions SET similarity_to_existing_doc_id='{sql_esc(best_id)}', similarity_score={round(best_s,4)} WHERE doc_id='{sql_esc(d['doc_id'])}'")

spark.sql(f"DELETE FROM {stbl}")
rows = q_dicts(f"SELECT doc_id, doc_type, regulation, retention_years, hold_active, affected_lots_csv, extracted_json FROM {CATALOG}.bronze.ai_document_extractions")
vals, i = [], 0
for r in rows:
    try: summ = json.loads(r["extracted_json"] or "{}").get("summary") or r["doc_id"]
    except Exception: summ = r["doc_id"]
    lots = [x.strip() for x in (r["affected_lots_csv"] or "").split(",") if x.strip()]
    hb = str(r["hold_active"]).lower() == "true"
    if not lots:
        i += 1; vals.append(f"('ACT-{i:03d}', '{sql_esc(r['doc_type'])}', '{sql_esc(r['regulation'])}', {int(r['retention_years'] or 7)}, {str(hb).lower()}, NULL, '{sql_esc(summ)}', '{sql_esc(r['doc_id'])}', current_timestamp())")
    else:
        for l in lots:
            i += 1; vals.append(f"('ACT-{i:03d}', '{sql_esc(r['doc_type'])}', '{sql_esc(r['regulation'])}', {int(r['retention_years'] or 99)}, {str(hb).lower()}, '{sql_esc(l)}', '{sql_esc(summ)}', '{sql_esc(r['doc_id'])}', current_timestamp())")
if vals: spark.sql(f"INSERT INTO {stbl} VALUES " + ",".join(vals))
log_run(run_id, pid, "SILVER", "SILVER_POLICY", "SUCCEEDED", len(docs), len(vals), 0, 0, int((time.time()-t0)*1000), f"Docs={len(docs)}, ActiveRules={len(vals)}")
dbutils.notebook.exit(json.dumps({"docs": len(docs), "active_rules": len(vals)}))
