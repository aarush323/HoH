#!/usr/bin/env python3
"""Promote a verified EWS artifact bundle to production in the model registry.

Gate order (all must pass):

1. artifacts/manifest.json exists and every hash verifies (supply chain);
2. the training report exposes the FINAL row's headline metrics;
3. AUC-ROC / AUC-PR / recall / Brier / ECE clear the thresholds.

On success, the incumbent production row is archived and the new
(model_version, artifact_digest) becomes the single production model in one
transaction. Exit code 1 on gate failure so CI can block a bad promotion.

Usage:
    python3 scripts/promote_model.py --actor alice@bank --notes "weekly retrain"
    python3 scripts/promote_model.py --dry-run --min-auc 0.93
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from sqlalchemy import func, text, update  # noqa: E402
from sqlalchemy.dialects.postgresql import insert as pg_insert  # noqa: E402

from src.core.config import get_settings  # noqa: E402
from src.core.logging import configure_logging, get_logger  # noqa: E402
from src.ml.artifacts import (  # noqa: E402
    MANIFEST_FILE,
    ArtifactIntegrityError,
    verify_artifacts,
)
from src.ml.ews import config as C  # noqa: E402
from src.storage.postgres.engine import get_sync_engine  # noqa: E402
from src.storage.postgres.tables import model_registry  # noqa: E402

log = get_logger(__name__)

FINAL_ROW = "FINAL: stacked + platt"
_PROMOTION_LOCK_KEY = 0x6D6F64656C


def _final_metrics(report_path: Path) -> dict:
    try:
        report = json.loads(report_path.read_text())
    except (OSError, ValueError) as exc:
        raise SystemExit(f"cannot read report {report_path}: {exc}")
    row = (report.get("results") or {}).get(FINAL_ROW)
    if not isinstance(row, dict):
        raise SystemExit(
            f"report {report_path} has no '{FINAL_ROW}' row; retrain with the "
            "current scripts/train_ews.py"
        )
    return {
        "auc_roc": float(row["auc_roc"]),
        "auc_pr": float(row["auc_pr"]),
        "brier": float(row["brier"]),
        "ece": float(row.get("ece", 0.0)),
        "precision": float(row.get("precision", 0.0)),
        "recall": float(row.get("recall", 0.0)),
        "f1": float(row.get("f1", 0.0)),
        "threshold": row.get("threshold"),
        "generated_at": report.get("generated_at"),
        "report_path": str(report_path),
    }


def _gate_failures(metrics: dict, args: argparse.Namespace) -> list[str]:
    checks = [
        ("auc_roc", args.min_auc, "min"),
        ("auc_pr", args.min_auc_pr, "min"),
        ("recall", args.min_recall, "min"),
        ("brier", args.max_brier, "max"),
        ("ece", args.max_ece, "max"),
    ]
    failures = []
    for name, limit, mode in checks:
        value = float(metrics[name])
        if mode == "min" and value < limit:
            failures.append(f"{name}={value:.4f} < required {limit:.4f}")
        if mode == "max" and value > limit:
            failures.append(f"{name}={value:.4f} > allowed {limit:.4f}")
    return failures


def promote(args: argparse.Namespace) -> int:
    settings = get_settings()
    artifact_dir = Path(args.artifact_dir or C.ARTIFACT_DIR)
    report_path = Path(args.report or C.REPORT_PATH)
    model_version = args.version or settings.ews_model_version

    try:
        manifest = verify_artifacts(
            artifact_dir,
            required=[C.BUNDLE_FILE, C.LGB_FILE, C.SEQ_FILE],
            require_manifest=True,
        )
    except ArtifactIntegrityError as exc:
        log.error("promotion_artifacts_rejected", error=str(exc))
        return 1
    assert manifest is not None  # require_manifest=True
    digest = str(manifest["digest"])
    if manifest.get("model_version") not in (None, model_version):
        log.warning(
            "promotion_version_override",
            manifest_version=manifest.get("model_version"),
            model_version=model_version,
        )

    metrics = _final_metrics(report_path)
    failures = _gate_failures(metrics, args)
    log.info(
        "promotion_evaluated",
        model_version=model_version,
        artifact_digest=digest,
        manifest=MANIFEST_FILE,
        metrics={k: metrics[k] for k in ("auc_roc", "auc_pr", "brier", "ece", "recall")},
        dry_run=args.dry_run,
    )
    if failures:
        for failure in failures:
            log.error("promotion_gate_failed", gate=failure)
        return 1
    if args.dry_run:
        log.info("promotion_dry_run_ok", model_version=model_version)
        return 0

    engine = get_sync_engine()
    with engine.begin() as conn:
        conn.execute(
            text("SELECT pg_advisory_xact_lock(:key)"), {"key": _PROMOTION_LOCK_KEY}
        )
        conn.execute(
            update(model_registry)
            .where(model_registry.c.status == "production")
            .values(status="archived")
        )
        conn.execute(
            pg_insert(model_registry)
            .values(
                model_version=model_version[:64],
                artifact_digest=digest[:64],
                status="production",
                metrics={
                    **metrics,
                    "manifest_created_at": manifest.get("created_at"),
                },
                promoted_by=args.actor,
                notes=args.notes,
                promoted_at=func.now(),
                created_at=func.now(),
            )
            .on_conflict_do_update(
                constraint="uq_model_registry_version_digest",
                set_={
                    "status": "production",
                    "metrics": metrics,
                    "promoted_by": args.actor,
                    "notes": args.notes,
                    "promoted_at": func.now(),
                },
            )
        )
    log.info(
        "model_promoted",
        model_version=model_version,
        artifact_digest=digest,
        promoted_by=args.actor,
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", help="model version (default: EWS_MODEL_VERSION)")
    parser.add_argument("--artifact-dir", help="artifact directory (default: EWS_ARTIFACT_DIR)")
    parser.add_argument("--report", help="training report path (default: EWS_REPORT_PATH)")
    parser.add_argument("--actor", default="ci", help="who triggered the promotion")
    parser.add_argument("--notes", default=None)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--min-auc", type=float, default=0.90)
    parser.add_argument("--min-auc-pr", type=float, default=0.70)
    parser.add_argument("--min-recall", type=float, default=0.80)
    parser.add_argument("--max-brier", type=float, default=0.08)
    parser.add_argument("--max-ece", type=float, default=0.02)
    args = parser.parse_args(argv)

    configure_logging()
    return promote(args)


if __name__ == "__main__":
    raise SystemExit(main())
