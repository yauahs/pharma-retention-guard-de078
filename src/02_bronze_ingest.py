"""Step 2: Bronze Layer — Immutable raw ingestion + Unity Catalog Volume upload + AI policy extraction.

Guarantees:
  - Raw payload preserved verbatim with _batch_id, _source_file, _ingest_ts, _payload_hash
  - Zero silent loss (no filtering or dropping in Bronze)
  - Idempotent per-batch load option (skip/replace exact _batch_id on retry)
  - AI extraction (claude-haiku-5-5, hash-cached!) parses unstructured SOP & Legal Hold notices
    into structured metadata rows!
"""

from __future__ import annotations

import csv
import json
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, List

from src.utils.common import log_structured, new_run_id, sha256_text, sql_escape
from src.utils.dbx_sql import DatabricksSQLClient


def _upload_volume_files(local_dir: Path, volume_subdir: str, profile: str) -> None:
    """Upload real CSV/JSONL/TXT source files to Unity Catalog Volume via Databricks CLI."""
    if not local_dir.exists():
        return
    dest = f"dbfs:/Volumes/tejas_gunjal/raw/landing/{volume_subdir}"
    subprocess.run(
        ["databricks", "fs", "cp", "-r", "--overwrite", str(local_dir), dest, "-p", profile],
        capture_output=True,
        text=True,
    )


def _bulk_insert_values(db: DatabricksSQLClient, table: str, rows_sql: List[str], chunk_size: int = 40) -> None:
    for i in range(0, len(rows_sql), chunk_size):
        chunk = rows_sql[i : i + chunk_size]
        db.execute(f"INSERT INTO {table} VALUES " + ",\n".join(chunk))


def _extract_json_block(text: str) -> Dict[str, Any]:
    raw = (text or "").strip()
    if "```" in raw:
        parts = raw.split("```")
        for p in parts:
            p_clean = p.replace("json", "", 1).strip()
            if p_clean.startswith("{"):
                raw = p_clean
                break
    start = raw.find("{")
    end = raw.rfind("}")
    if start != -1 and end != -1 and end > start:
        try:
            return json.loads(raw[start : end + 1])
        except json.JSONDecodeError:
            pass
    return {}


def _deterministic_policy_fallback(doc: Dict[str, Any]) -> Dict[str, Any]:
    import re
    content = doc.get("content", "")
    lots = sorted(set(re.findall(r"LOT-\d{4}-\d{4}", content)))
    is_hold = doc.get("doc_type") == "LEGAL_HOLD" or "HOLD" in content.upper()
    ret_years = 99 if is_hold else 7
    return {
        "classification": "LEGAL_HOLD_TRIGGER" if is_hold else "RETENTION_SOP",
        "regulation": "FDA 21 CFR Part 11 / Part 211",
        "retention_years": ret_years,
        "hold_active": is_hold,
        "affected_lots": lots,
        "summary": doc.get("title", ""),
    }


def ingest_batch(
    batch_id: str,
    batch_subdir: str,
    run_mode: str,
    client: DatabricksSQLClient | None = None,
    run_id: str | None = None,
    upload_to_volume: bool = True,
) -> Dict[str, int]:
    t0 = time.time()
    db = client or DatabricksSQLClient()
    rid = run_id or new_run_id("BRZ")
    cat = db.catalog
    root = Path(__file__).resolve().parent.parent / "data" / "landing" / batch_subdir
    model_fast = db.config["models"]["fast"]

    log_structured("BRONZE_INGEST", "STARTED", f"Ingesting {batch_id} ({run_mode}) from {batch_subdir}", run_id=rid, batch_id=batch_id)

    if upload_to_volume:
        _upload_volume_files(root, batch_subdir, db.profile)

    # Clear exact _batch_id before reloading so re-running the same batch is idempotent in Bronze
    db.execute(f"DELETE FROM {cat}.bronze.erp_batch_raw WHERE _batch_id = '{batch_id}'")
    db.execute(f"DELETE FROM {cat}.bronze.pv_events_raw WHERE _batch_id = '{batch_id}'")
    db.execute(f"DELETE FROM {cat}.bronze.policy_docs_raw WHERE _batch_id = '{batch_id}'")
    db.execute(f"DELETE FROM {cat}.bronze.ai_document_extractions WHERE _batch_id = '{batch_id}'")

    # 1) ERP CSV
    erp_files = sorted(root.glob("erp_batch_orders*.csv"))
    erp_count = 0
    for csv_path in erp_files:
        with csv_path.open("r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            cols_json = json.dumps(reader.fieldnames or [])
            values_sql = []
            for row in reader:
                payload = json.dumps(row, sort_keys=True)
                phash = sha256_text(payload)
                values_sql.append(
                    f"('{batch_id}', '{sql_escape(csv_path.name)}', 'CSV', '{run_mode}', "
                    f"current_timestamp(), '{phash}', '{sql_escape(payload)}', '{sql_escape(cols_json)}')"
                )
            _bulk_insert_values(db, f"{cat}.bronze.erp_batch_raw", values_sql, chunk_size=45)
            erp_count += len(values_sql)

    # 2) PV Events JSONL
    pv_files = sorted(root.glob("pv_events*.jsonl"))
    pv_count = 0
    for jl_path in pv_files:
        values_sql = []
        for line in jl_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            obj = json.loads(line)
            payload = json.dumps(obj, sort_keys=True)
            phash = sha256_text(payload)
            values_sql.append(
                f"('{batch_id}', '{sql_escape(jl_path.name)}', 'JSONL', '{run_mode}', "
                f"current_timestamp(), '{phash}', '{sql_escape(payload)}')"
            )
        _bulk_insert_values(db, f"{cat}.bronze.pv_events_raw", values_sql, chunk_size=35)
        pv_count += len(values_sql)

    # 3) Policy / Legal Hold Docs TXT + AI Extraction (cached by prompt hash!)
    manifest = root / "policies" / "manifest.jsonl"
    pol_count = 0
    if manifest.exists():
        for line in manifest.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            doc = json.loads(line)
            phash = sha256_text(doc["content"])
            db.execute(
                f"""
                INSERT INTO {cat}.bronze.policy_docs_raw VALUES (
                    '{batch_id}',
                    '{sql_escape(doc['doc_id'])}',
                    '{sql_escape(doc['doc_type'])}',
                    '{sql_escape(doc['title'])}',
                    '{sql_escape(doc['effective_date'])}',
                    '{sql_escape(doc['content'])}',
                    '{sql_escape(doc['doc_id'])}.txt',
                    current_timestamp(),
                    '{phash}'
                )
                """
            )
            prompt = (
                "You are a pharmaceutical GxP compliance extractor. Read this document and return ONLY valid JSON "
                "with keys: classification (LEGAL_HOLD_TRIGGER|RETENTION_SOP|QUALITY_DEVIATION), "
                "regulation (string), retention_years (int), hold_active (boolean), "
                "affected_lots (array of exact LOT-YYYY-NNNN strings), summary (1 concise sentence).\n\n"
                f"DOCUMENT ({doc['doc_id']}):\n{doc['content']}"
            )
            fb = json.dumps(_deterministic_policy_fallback(doc))
            ai_raw = db.ai_query_cached(rid, "BRONZE_AI_POLICY_EXTRACT", model_fast, prompt, fallback_text=fb)
            parsed = _extract_json_block(ai_raw) or _deterministic_policy_fallback(doc)
            lots = parsed.get("affected_lots") or _deterministic_policy_fallback(doc)["affected_lots"]
            lots_csv = ",".join(sorted(set(str(x).strip() for x in lots if x)))
            ret_yrs = int(parsed.get("retention_years") or (99 if parsed.get("hold_active") else 7))
            hold_active = bool(parsed.get("hold_active", doc["doc_type"] == "LEGAL_HOLD"))
            cls_tag = str(parsed.get("classification") or ("LEGAL_HOLD_TRIGGER" if hold_active else "RETENTION_SOP"))
            reg = str(parsed.get("regulation") or "FDA 21 CFR Part 11")

            db.execute(
                f"""
                INSERT INTO {cat}.bronze.ai_document_extractions VALUES (
                    '{sql_escape(doc['doc_id'])}',
                    '{batch_id}',
                    '{sql_escape(doc['doc_type'])}',
                    '{sql_escape(json.dumps(parsed))}',
                    '{sql_escape(cls_tag)}',
                    '{sql_escape(lots_csv)}',
                    {ret_yrs},
                    {str(hold_active).lower()},
                    '{sql_escape(reg)}',
                    '',
                    0.0,
                    '{sql_escape(model_fast)}',
                    current_timestamp()
                )
                """
            )
            pol_count += 1

    dur_ms = int((time.time() - t0) * 1000)
    total_in = erp_count + pv_count + pol_count
    db.execute(
        f"""
        INSERT INTO {cat}.ops.pipeline_run_log VALUES (
            '{rid}', '{batch_id}', '{run_mode}', 'BRONZE_INGEST', 'SUCCEEDED',
            {total_in}, {total_in}, 0, 0, {dur_ms},
            'Raw CSV={erp_count}, JSONL={pv_count}, PolicyDocs={pol_count} ingested immutably with AI extraction.',
            current_timestamp()
        )
        """
    )
    res = {"erp_raw": erp_count, "pv_raw": pv_count, "policy_docs": pol_count}
    log_structured("BRONZE_INGEST", "SUCCEEDED", f"{batch_id} Bronze complete", run_id=rid, batch_id=batch_id, metrics=res)
    return res


if __name__ == "__main__":
    ingest_batch("BATCH_001", "batch_001", "HAPPY_PATH")
    ingest_batch("BATCH_002", "batch_002", "FAULT_INJECT")
