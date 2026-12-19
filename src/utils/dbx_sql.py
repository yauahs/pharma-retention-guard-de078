"""Databricks CLI SQL Statement Execution & AI Gateway helper with budget guard + hash cache.

Works out-of-the-box with OAuth SSO profile (`hackathon`) — zero hardcoded tokens or secrets!
"""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time
from typing import Any, Dict, List, Optional

from src.utils.common import (
    DEFAULT_CONFIG,
    estimate_cost_usd,
    estimate_tokens,
    load_config,
    log_structured,
    sha256_text,
    sql_escape,
    utc_now_iso,
)

PROFILE = os.environ.get("DATABRICKS_PROFILE", "hackathon")
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "7adde808ba4f3d39")
CATALOG = os.environ.get("DATABRICKS_CATALOG", "tejas_gunjal")


class DatabricksSQLClient:
    """Executes SQL statements against the Databricks Serverless SQL Warehouse via CLI OAuth."""

    def __init__(
        self,
        profile: str = PROFILE,
        warehouse_id: str = WAREHOUSE_ID,
        catalog: str = CATALOG,
    ) -> None:
        self.profile = profile
        self.warehouse_id = warehouse_id
        self.catalog = catalog
        self.config = load_config()

    def execute(
        self,
        statement: str,
        wait_timeout: str = "50s",
        poll_max_seconds: int = 240,
        raise_on_error: bool = True,
    ) -> Dict[str, Any]:
        payload = {
            "warehouse_id": self.warehouse_id,
            "catalog": self.catalog,
            "statement": statement,
            "wait_timeout": wait_timeout,
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        }
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as tmp:
            json.dump(payload, tmp)
            tmp_path = tmp.name

        try:
            proc = subprocess.run(
                [
                    "databricks",
                    "api",
                    "post",
                    "/api/2.0/sql/statements",
                    "-p",
                    self.profile,
                    "--json",
                    f"@{tmp_path}",
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            if proc.returncode != 0:
                if raise_on_error:
                    raise RuntimeError(f"Databricks SQL CLI error: {proc.stderr or proc.stdout}")
                return {"status": {"state": "FAILED", "error": {"message": proc.stderr or proc.stdout}}}
            resp = json.loads(proc.stdout)
        finally:
            try:
                os.remove(tmp_path)
            except OSError:
                pass

        state = resp.get("status", {}).get("state")
        stmt_id = resp.get("statement_id")
        start = time.time()
        while state in ("PENDING", "RUNNING") and stmt_id and (time.time() - start) < poll_max_seconds:
            time.sleep(2.5)
            poll = subprocess.run(
                [
                    "databricks",
                    "api",
                    "get",
                    f"/api/2.0/sql/statements/{stmt_id}",
                    "-p",
                    self.profile,
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            if poll.returncode == 0:
                resp = json.loads(poll.stdout)
                state = resp.get("status", {}).get("state")
            else:
                break

        if state != "SUCCEEDED" and raise_on_error:
            err = resp.get("status", {}).get("error", {})
            raise RuntimeError(
                f"SQL statement {state}: {err.get('message', resp)}\n---\n{statement[:400]}"
            )
        return resp

    def query_dicts(self, statement: str) -> List[Dict[str, Any]]:
        resp = self.execute(statement)
        cols = [c["name"] for c in resp.get("manifest", {}).get("schema", {}).get("columns", [])]
        rows = resp.get("result", {}).get("data_array", []) or []
        return [dict(zip(cols, r)) for r in rows]

    def query_scalar(self, statement: str) -> Any:
        rows = self.query_dicts(statement)
        if not rows:
            return None
        return next(iter(rows[0].values()))

    def get_total_ai_spend_usd(self) -> float:
        try:
            val = self.query_scalar(
                f"SELECT COALESCE(SUM(est_cost_usd), 0.0) FROM {self.catalog}.ops.ai_usage_log"
            )
            return float(val or 0.0)
        except Exception:
            return 0.0

    def log_ai_usage(
        self,
        run_id: str,
        step_name: str,
        model_name: str,
        prompt_text: str,
        response_text: str,
        cache_hit: bool,
    ) -> float:
        p_tok = estimate_tokens(prompt_text)
        c_tok = 0 if cache_hit else estimate_tokens(response_text)
        cost = 0.0 if cache_hit else estimate_cost_usd(model_name, p_tok, c_tok, self.config)
        cache_key = sha256_text(f"{model_name}::{prompt_text}")
        self.execute(
            f"""
            INSERT INTO {self.catalog}.ops.ai_usage_log VALUES (
                '{sql_escape(run_id)}',
                '{sql_escape(step_name)}',
                '{sql_escape(model_name)}',
                '{cache_key}',
                {p_tok},
                {c_tok},
                {cost},
                {str(cache_hit).lower()},
                current_timestamp()
            )
            """
        )
        return cost

    def ai_query_cached(
        self,
        run_id: str,
        step_name: str,
        model_name: str,
        prompt: str,
        fallback_text: str = "",
    ) -> str:
        """Call Databricks SQL ai_query() with budget guard & Delta-table hash cache."""
        cache_key = sha256_text(f"{model_name}::{prompt}")
        # 1) Check cache first -> $0 cost on retries!
        try:
            cached = self.query_dicts(
                f"""
                SELECT response_text
                FROM {self.catalog}.bronze.ai_response_cache
                WHERE cache_key = '{cache_key}'
                LIMIT 1
                """
            )
            if cached and cached[0].get("response_text"):
                self.log_ai_usage(run_id, step_name, model_name, prompt, cached[0]["response_text"], True)
                return cached[0]["response_text"]
        except Exception:
            pass

        # 2) Budget safety check ($35 soft stop against $40 cap)
        spent = self.get_total_ai_spend_usd()
        safety_stop = float(self.config.get("ai_safety_stop_usd", 35.0))
        if spent >= safety_stop:
            log_structured(
                step_name,
                "BUDGET_GUARD",
                f"AI budget safety threshold reached (${spent:.4f} >= ${safety_stop:.2f}). Using fallback.",
                run_id=run_id,
            )
            return fallback_text

        # 3) Live Databricks ai_query() call!
        sql = f"SELECT ai_query('{sql_escape(model_name)}', '{sql_escape(prompt)}') AS resp"
        try:
            res = self.query_dicts(sql)
            text = (res[0].get("resp") if res else "") or fallback_text
        except Exception as exc:
            log_structured(step_name, "AI_WARN", f"ai_query failed ({exc}); using fallback.", run_id=run_id)
            return fallback_text

        # 4) Cache & log spend
        self.execute(
            f"""
            MERGE INTO {self.catalog}.bronze.ai_response_cache t
            USING (
                SELECT '{cache_key}' AS cache_key,
                       '{sql_escape(model_name)}' AS model_name,
                       '{sql_escape(step_name)}' AS step_name,
                       '{sql_escape(text)}' AS response_text,
                       current_timestamp() AS created_at
            ) s
            ON t.cache_key = s.cache_key
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        self.log_ai_usage(run_id, step_name, model_name, prompt, text, False)
        return text

    def ai_embed_cached(
        self,
        run_id: str,
        step_name: str,
        text: str,
        model_name: str = "system.ai.bge-large-en",
    ) -> List[float]:
        """Compute embedding via Databricks SQL ai_query() with Delta cache."""
        cache_key = sha256_text(f"EMB::{model_name}::{text}")
        try:
            cached = self.query_dicts(
                f"SELECT response_text FROM {self.catalog}.bronze.ai_response_cache WHERE cache_key = '{cache_key}' LIMIT 1"
            )
            if cached and cached[0].get("response_text"):
                self.log_ai_usage(run_id, step_name, model_name, text, "", True)
                parsed_c = json.loads(cached[0]["response_text"])
                return [float(x) for x in parsed_c] if isinstance(parsed_c, list) else []
        except Exception:
            pass

        sql = f"SELECT ai_query('{sql_escape(model_name)}', '{sql_escape(text)}') AS vec"
        try:
            res = self.query_dicts(sql)
            raw = res[0].get("vec") if res else None
            if isinstance(raw, str):
                parsed = json.loads(raw)
                vec = [float(x) for x in parsed] if isinstance(parsed, list) else []
            elif isinstance(raw, list):
                vec = [float(x) for x in raw]
            else:
                vec = []
        except Exception as exc:
            log_structured(step_name, "AI_WARN", f"Embedding failed ({exc}).", run_id=run_id)
            return []

        if vec:
            self.execute(
                f"""
                MERGE INTO {self.catalog}.bronze.ai_response_cache t
                USING (
                    SELECT '{cache_key}' AS cache_key,
                           '{sql_escape(model_name)}' AS model_name,
                           '{sql_escape(step_name)}' AS step_name,
                           '{sql_escape(json.dumps(vec))}' AS response_text,
                           current_timestamp() AS created_at
                ) s
                ON t.cache_key = s.cache_key
                WHEN NOT MATCHED THEN INSERT *
                """
            )
            self.log_ai_usage(run_id, step_name, model_name, text, "vector", False)
        return vec
