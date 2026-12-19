"""Resume pipeline from Silver -> ML -> Gold + grant App SP access."""

from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.utils.common import new_run_id
from src.utils.dbx_sql import DatabricksSQLClient

silver_mod = importlib.import_module("src.03_silver_transform")
ml_mod = importlib.import_module("src.04_ml_risk_scoring")
gold_mod = importlib.import_module("src.05_gold_lifecycle")


def main() -> None:
    db = DatabricksSQLClient()
    rid = new_run_id("SLV_GLD")

    # Ensure App SP can read/write tejas_gunjal for approvals & Copilot logging
    app_sp = "00adf917-a768-4b04-beca-0e3d4303f3ea"
    try:
        db.execute(f"GRANT USE CATALOG, USE SCHEMA, SELECT, MODIFY ON CATALOG {db.catalog} TO `{app_sp}`")
        print(f"GRANTED catalog privileges on {db.catalog} to app SP {app_sp}", flush=True)
    except Exception as exc:
        print(f"WARN grant failed: {exc}", flush=True)

    slv = silver_mod.transform_silver(["BATCH_001", "BATCH_002"], client=db, run_id=rid)
    ml_res = ml_mod.run_ml_scoring(client=db, run_id=rid)
    gld = gold_mod.build_gold(client=db, run_id=rid)
    spend = db.get_total_ai_spend_usd()

    summary = {
        "run_id": rid,
        "silver": slv,
        "ml": ml_res,
        "gold": gld,
        "total_ai_spend_usd": round(spend, 5),
        "budget_remaining_usd": round(40.0 - spend, 5),
    }
    out_file = ROOT / "docs" / "last_run_summary.json"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("\n=== SILVER -> ML -> GOLD COMPLETE ===")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
