# Databricks notebook source
# MAGIC %md
# MAGIC ### Shared Helpers — Metadata-Driven Pharma Retention Framework

# COMMAND ----------

import csv, glob, hashlib, json, math, random, re, time, uuid
from datetime import datetime, timezone
from pathlib import Path

CATALOG = "tejas_gunjal"
CONFIG_CSV = "/Volumes/tejas_gunjal/raw/landing/config/pipeline_metadata.csv"
CONFIG_TABLE = f"{CATALOG}.config.pipeline_metadata_registry"
BENCHMARK_JSONL = "/Volumes/tejas_gunjal/raw/landing/benchmark/labeled_fault_benchmark.jsonl"

MODEL_FAST = "system.ai.claude-haiku-5-5"
MODEL_REASONING = "system.ai.claude-sonnet-5-5"
MODEL_EMBED = "system.ai.bge-large-en"
AI_SAFETY_STOP_USD = 35.0
PRICING = {MODEL_FAST: (1.0, 5.0), MODEL_REASONING: (3.0, 15.0), MODEL_EMBED: (0.1, 0.0)}

def new_run_id(prefix="RUN"):
    return f"{prefix}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:5].upper()}"

def sha256_text(txt):
    return hashlib.sha256((txt or "").encode("utf-8")).hexdigest()

def sql_esc(val):
    return str(val or "").replace("\\", "\\\\").replace("'", "''")

def q_dicts(sql_text):
    return [r.asDict(recursive=True) for r in spark.sql(sql_text).collect()]

def q_scalar(sql_text):
    rows = spark.sql(sql_text).collect()
    return rows[0][0] if rows else None

def get_active_pipelines():
    return q_dicts(f"SELECT * FROM {CONFIG_TABLE} WHERE is_active = true ORDER BY execution_order")

def log_run(run_id, batch_id, mode, stage, status, r_in, r_out, r_q, r_d, dur_ms, msg):
    spark.sql(f"""
        INSERT INTO {CATALOG}.ops.pipeline_run_log VALUES (
            '{sql_esc(run_id)}', '{sql_esc(batch_id)}', '{sql_esc(mode)}',
            '{sql_esc(stage)}', '{sql_esc(status)}',
            {int(r_in)}, {int(r_out)}, {int(r_q)}, {int(r_d)}, {int(dur_ms)},
            '{sql_esc(msg)}', current_timestamp()
        )
    """)

def _log_ai(run_id, step, model, prompt, resp, hit):
    pt = max(1, len(prompt or "") // 4)
    ct = 0 if hit else max(1, len(resp or "") // 4)
    pin, pout = PRICING.get(model, (3.0, 15.0))
    cost = 0.0 if hit else round((pt / 1e6) * pin + (ct / 1e6) * pout, 6)
    ck = sha256_text(f"{model}::{prompt}")
    spark.sql(f"INSERT INTO {CATALOG}.ops.ai_usage_log VALUES ('{sql_esc(run_id)}', '{sql_esc(step)}', '{sql_esc(model)}', '{ck}', {pt}, {ct}, {cost}, {str(hit).lower()}, current_timestamp())")

def ai_query_cached(run_id, step, model, prompt, fallback=""):
    ck = sha256_text(f"{model}::{prompt}")
    c = q_dicts(f"SELECT response_text FROM {CATALOG}.bronze.ai_response_cache WHERE cache_key = '{ck}' LIMIT 1")
    if c and c[0].get("response_text"):
        _log_ai(run_id, step, model, prompt, c[0]["response_text"], True)
        return c[0]["response_text"]
    spent = float(q_scalar(f"SELECT COALESCE(SUM(est_cost_usd),0) FROM {CATALOG}.ops.ai_usage_log") or 0)
    if spent >= AI_SAFETY_STOP_USD:
        return fallback
    try:
        out = str(q_scalar(f"SELECT ai_query('{sql_esc(model)}', '{sql_esc(prompt)}')") or fallback)
    except Exception:
        return fallback
    spark.sql(f"MERGE INTO {CATALOG}.bronze.ai_response_cache t USING (SELECT '{ck}' AS cache_key, '{sql_esc(model)}' AS model_name, '{sql_esc(step)}' AS step_name, '{sql_esc(out)}' AS response_text, current_timestamp() AS created_at) s ON t.cache_key=s.cache_key WHEN NOT MATCHED THEN INSERT *")
    _log_ai(run_id, step, model, prompt, out, False)
    return out

def ai_embed_cached(run_id, step, text, model=MODEL_EMBED):
    ck = sha256_text(f"EMB::{model}::{text}")
    c = q_dicts(f"SELECT response_text FROM {CATALOG}.bronze.ai_response_cache WHERE cache_key = '{ck}' LIMIT 1")
    if c and c[0].get("response_text"):
        _log_ai(run_id, step, model, text, "", True)
        return [float(x) for x in json.loads(c[0]["response_text"])]
    try:
        raw = q_scalar(f"SELECT ai_query('{sql_esc(model)}', '{sql_esc(text)}')")
        vec = [float(x) for x in (json.loads(raw) if isinstance(raw, str) else list(raw or []))]
    except Exception:
        return []
    if vec:
        spark.sql(f"MERGE INTO {CATALOG}.bronze.ai_response_cache t USING (SELECT '{ck}' AS cache_key, '{sql_esc(model)}' AS model_name, '{sql_esc(step)}' AS step_name, '{sql_esc(json.dumps(vec))}' AS response_text, current_timestamp() AS created_at) s ON t.cache_key=s.cache_key WHEN NOT MATCHED THEN INSERT *")
        _log_ai(run_id, step, model, text, "vec", False)
    return vec

def cosine_sim(a, b):
    if not a or not b or len(a) != len(b): return 0.0
    dot = sum(float(x) * float(y) for x, y in zip(a, b))
    na = sum(float(x) ** 2 for x in a) ** 0.5
    nb = sum(float(y) ** 2 for y in b) ** 0.5
    return 0.0 if (na == 0 or nb == 0) else dot / (na * nb)
