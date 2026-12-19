"""Master end-to-end orchestrator for DE-078 Pharma Retention & Lifecycle Guard."""

from __future__ import annotations

import json
import sys
from pathlib import Path

# Ensure repo root is importable
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import importlib
from src.utils.common import log_structured, new_run_id
from src.utils.dbx_sql import DatabricksSQLClient

setup_mod = importlib.import_module("src.00_setup_catalog")
gen_mod = importlib.import_module("src.01_generate_data")
bronze_mod = importlib.import_module("src.02_bronze_ingest")
silver_mod = importlib.import_module("src.03_silver_transform")
ml_mod = importlib.import_module("src.04_ml_risk_scoring")
gold_mod = importlib.import_module("src.05_gold_lifecycle")


def main() -> None:
    run_id = new_run_id("E2E")
    client = DatabricksSQLClient()
    log_structured("MASTER", "STARTED", "Launching full DE-078 Pharma Retention Guard pipeline", run_id=run_id)

    # 1) Generate deterministic multi-format synthetic data
    gen_mod.generate_all(str(ROOT / "data" / "landing"))

    # 2) Setup Unity Catalog schemas, volume, tables & metadata config
    setup_mod.setup_catalog(client=client, run_id=run_id)

    # 3) Bronze Ingestion: Batch 1 (Happy Path) + Batch 2 (Controlled Fault Injection)
    b1 = bronze_mod.ingest_batch("BATCH_001", "batch_001", "HAPPY_PATH", client=client, run_id=run_id, upload_to_volume=True)
    b2 = bronze_mod.ingest_batch("BATCH_002", "batch_002", "FAULT_INJECT", client=client, run_id=run_id, upload_to_volume=True)

    # 4) Silver Transform: Schema evolution (embeddings), metadata DQ, quarantine, idempotent dedup
    slv = silver_mod.transform_silver(["BATCH_001", "BATCH_002"], client=client, run_id=run_id)

    # 5) ML Anomaly Detection + Purge Risk Scoring + Evaluation
    ml_res = ml_mod.run_ml_scoring(client=client, run_id=run_id)

    # 6) Gold Lifecycle Ledger, Reconciliation, Impact KPIs & AI Incident Briefs
    gld = gold_mod.build_gold(client=client, run_id=run_id)

    spend = client.get_total_ai_spend_usd()
    summary = {
        "run_id": run_id,
        "bronze_b1": b1,
        "bronze_b2": b2,
        "silver": slv,
        "ml": ml_res,
        "gold": gld,
        "total_ai_spend_usd": round(spend, 5),
        "budget_remaining_usd": round(40.0 - spend, 5),
    }
    print("\n=== END-TO-END SUMMARY ===")
    print(json.dumps(summary, indent=2))
    out_file = ROOT / "docs" / "last_run_summary.json"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
