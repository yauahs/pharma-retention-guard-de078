"""Shared utilities: config, structured logging, hashing, and AI budget guard."""

from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

DEFAULT_CONFIG: Dict[str, Any] = {
    "project_name": "pharma-retention-guard",
    "catalog": "tejas_gunjal",
    "warehouse_name": "tejas_gunjal",
    "volume_path": "/Volumes/tejas_gunjal/raw/landing",
    "schemas": ["config", "raw", "bronze", "silver", "ml", "gold", "ops"],
    "ai_budget_usd": 40.0,
    "ai_safety_stop_usd": 35.0,
    "models": {
        "fast": "system.ai.claude-haiku-5-5",
        "reasoning": "system.ai.claude-sonnet-5-5",
        "executive": "system.ai.claude-opus-5-5",
        "embedding": "system.ai.bge-large-en",
    },
    "pricing_per_1m_tokens_usd": {
        "system.ai.claude-haiku-5-5": {"input": 1.0, "output": 5.0},
        "system.ai.claude-sonnet-5-5": {"input": 3.0, "output": 15.0},
        "system.ai.claude-opus-5-5": {"input": 15.0, "output": 75.0},
        "system.ai.bge-large-en": {"input": 0.1, "output": 0.0},
    },
    "sla": {
        "max_late_arrival_hours": 48,
        "archive_lead_days": 180,
        "delete_grace_days": 30,
    },
    "retention_defaults": {
        "storage_cost_per_record_year_usd": 1.85,
        "regulatory_fine_per_deleted_held_record_usd": 25000.0,
        "manual_triage_minutes_per_exception": 45,
    },
}


def load_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """Load config JSON if available, falling back cleanly to embedded defaults."""
    candidates = []
    if config_path:
        candidates.append(Path(config_path))
    here = Path(__file__).resolve().parent
    candidates.append(here.parent.parent / "config" / "project_config.json")
    candidates.append(Path("config/project_config.json"))
    for p in candidates:
        if p.exists():
            with p.open("r", encoding="utf-8") as f:
                return json.load(f)
    return DEFAULT_CONFIG.copy()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_run_id(prefix: str = "RUN") -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    return f"{prefix}_{ts}_{uuid.uuid4().hex[:6].upper()}"


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def estimate_cost_usd(
    model_name: str,
    prompt_tokens: int,
    completion_tokens: int = 0,
    config: Optional[Dict[str, Any]] = None,
) -> float:
    cfg = config or DEFAULT_CONFIG
    prices = cfg.get("pricing_per_1m_tokens_usd", {}).get(
        model_name, {"input": 3.0, "output": 15.0}
    )
    cost = (prompt_tokens / 1_000_000.0) * prices["input"] + (
        completion_tokens / 1_000_000.0
    ) * prices["output"]
    return round(cost, 6)


def estimate_tokens(text: str) -> int:
    """Approximate token count (~4 chars/token) when API omits usage metadata."""
    return max(1, len(text or "") // 4)


def log_structured(
    stage: str,
    status: str,
    message: str,
    run_id: str = "",
    batch_id: str = "",
    metrics: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Emit structured JSON log line for observability and ops ingestion."""
    payload = {
        "timestamp_utc": utc_now_iso(),
        "run_id": run_id,
        "batch_id": batch_id,
        "stage": stage,
        "status": status,
        "message": message,
        "metrics": metrics or {},
    }
    print(json.dumps(payload), flush=True)
    return payload


def sql_escape(value: str) -> str:
    """Escape single quotes and backslashes for safe Spark SQL string literals."""
    return (value or "").replace("\\", "\\\\").replace("'", "''")


def cosine_similarity(vec_a: list, vec_b: list) -> float:
    """Pure-Python cosine similarity (handles numeric strings from SQL JSON_ARRAY)."""
    if not vec_a or not vec_b or len(vec_a) != len(vec_b):
        return 0.0
    try:
        fa = [float(x) for x in vec_a]
        fb = [float(x) for x in vec_b]
    except (TypeError, ValueError):
        return 0.0
    dot = sum(a * b for a, b in zip(fa, fb))
    norm_a = sum(a * a for a in fa) ** 0.5
    norm_b = sum(b * b for b in fb) ** 0.5
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (norm_a * norm_b)
