# Databricks notebook source
# MAGIC %md
# MAGIC ### Shared Helpers — DE-078 Pharma Retention Guard (Serverless Spark SQL + Cached AI)

# COMMAND ----------

import hashlib
import json
import math
import os
import random
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

CATALOG = "tejas_gunjal"
VOLUME_BASE = "/Volumes/tejas_gunjal/raw/landing"
AI_SAFETY_STOP_USD = 35.0
MODEL_FAST = "system.ai.claude-haiku-5-5"
MODEL_REASONING = "system.ai.claude-sonnet-5-5"
MODEL_EMBED = "system.ai.bge-large-en"

PRICING_USD_1M = {
    MODEL_FAST: (1.0, 5.0),
    MODEL_REASONING: (3.0, 15.0),
    MODEL_EMBED: (0.1, 0.0),
}


def new_run_id(prefix="JOB"):
    return f"{prefix}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6].upper()}"


def sha256_text(text):
    return hashlib.sha256((text or "").encode("utf-8")).hexdigest()


def sql_esc(val):
    return str(val or "").replace("\\", "\\\\").replace("'", "''")


def query_dicts(sql_text):
    return [r.asDict(recursive=True) for r in spark.sql(sql_text).collect()]


def query_scalar(sql_text):
    rows = spark.sql(sql_text).collect()
    return rows[0][0] if rows else None


def est_tokens(text):
    return max(1, len(text or "") // 4)


def est_cost_usd(model_name, p_tok, c_tok=0):
    pin, pout = PRICING_USD_1M.get(model_name, (3.0, 15.0))
    return round((p_tok / 1e6) * pin + (c_tok / 1e6) * pout, 6)


def get_ai_spend_usd():
    try:
        return float(query_scalar(f"SELECT COALESCE(SUM(est_cost_usd), 0.0) FROM {CATALOG}.ops.ai_usage_log") or 0.0)
    except Exception:
        return 0.0


def log_ai_usage(run_id, step_name, model_name, prompt, response, cache_hit):
    p_tok = est_tokens(prompt)
    c_tok = 0 if cache_hit else est_tokens(response)
    cost = 0.0 if cache_hit else est_cost_usd(model_name, p_tok, c_tok)
    ck = sha256_text(f"{model_name}::{prompt}")
    spark.sql(
        f"""
        INSERT INTO {CATALOG}.ops.ai_usage_log VALUES (
            '{sql_esc(run_id)}', '{sql_esc(step_name)}', '{sql_esc(model_name)}',
            '{ck}', {p_tok}, {c_tok}, {cost}, {str(cache_hit).lower()}, current_timestamp()
        )
        """
    )


def ai_query_cached(run_id, step_name, model_name, prompt, fallback_text=""):
    ck = sha256_text(f"{model_name}::{prompt}")
    cached = query_dicts(
        f"SELECT response_text FROM {CATALOG}.bronze.ai_response_cache WHERE cache_key = '{ck}' LIMIT 1"
    )
    if cached and cached[0].get("response_text"):
        log_ai_usage(run_id, step_name, model_name, prompt, cached[0]["response_text"], True)
        return cached[0]["response_text"]

    if get_ai_spend_usd() >= AI_SAFETY_STOP_USD:
        return fallback_text

    try:
        txt = query_scalar(f"SELECT ai_query('{sql_esc(model_name)}', '{sql_esc(prompt)}')")
        txt = str(txt or fallback_text)
    except Exception as exc:
        print(f"[AI_WARN] {step_name}: {exc}")
        return fallback_text

    spark.sql(
        f"""
        MERGE INTO {CATALOG}.bronze.ai_response_cache t
        USING (
            SELECT '{ck}' AS cache_key, '{sql_esc(model_name)}' AS model_name,
                   '{sql_esc(step_name)}' AS step_name, '{sql_esc(txt)}' AS response_text,
                   current_timestamp() AS created_at
        ) s ON t.cache_key = s.cache_key
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    log_ai_usage(run_id, step_name, model_name, prompt, txt, False)
    return txt


def ai_embed_cached(run_id, step_name, text, model_name=MODEL_EMBED):
    ck = sha256_text(f"EMB::{model_name}::{text}")
    cached = query_dicts(
        f"SELECT response_text FROM {CATALOG}.bronze.ai_response_cache WHERE cache_key = '{ck}' LIMIT 1"
    )
    if cached and cached[0].get("response_text"):
        log_ai_usage(run_id, step_name, model_name, text, "", True)
        parsed = json.loads(cached[0]["response_text"])
        return [float(x) for x in parsed] if isinstance(parsed, list) else []

    try:
        raw = query_scalar(f"SELECT ai_query('{sql_esc(model_name)}', '{sql_esc(text)}')")
        vec = [float(x) for x in (json.loads(raw) if isinstance(raw, str) else list(raw or []))]
    except Exception as exc:
        print(f"[EMB_WARN] {step_name}: {exc}")
        return []

    if vec:
        spark.sql(
            f"""
            MERGE INTO {CATALOG}.bronze.ai_response_cache t
            USING (
                SELECT '{ck}' AS cache_key, '{sql_esc(model_name)}' AS model_name,
                       '{sql_esc(step_name)}' AS step_name, '{sql_esc(json.dumps(vec))}' AS response_text,
                       current_timestamp() AS created_at
            ) s ON t.cache_key = s.cache_key
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        log_ai_usage(run_id, step_name, model_name, text, "vector", False)
    return vec


def cosine_sim(a, b):
    if not a or not b or len(a) != len(b):
        return 0.0
    fa = [float(x) for x in a]
    fb = [float(x) for x in b]
    dot = sum(x * y for x, y in zip(fa, fb))
    na = sum(x * x for x in fa) ** 0.5
    nb = sum(y * y for y in fb) ** 0.5
    return 0.0 if (na == 0 or nb == 0) else dot / (na * nb)


def log_run(run_id, batch_id, run_mode, stage, status, r_in, r_out, r_q, r_d, dur_ms, msg):
    spark.sql(
        f"""
        INSERT INTO {CATALOG}.ops.pipeline_run_log VALUES (
            '{sql_esc(run_id)}', '{sql_esc(batch_id)}', '{sql_esc(run_mode)}',
            '{sql_esc(stage)}', '{sql_esc(status)}',
            {int(r_in)}, {int(r_out)}, {int(r_q)}, {int(r_d)}, {int(dur_ms)},
            '{sql_esc(msg)}', current_timestamp()
        )
        """
    )


def log_info_dict(stage, metrics):
    print(json.dumps({"stage": stage, "timestamp": datetime.now(timezone.utc).isoformat(), **metrics}))
