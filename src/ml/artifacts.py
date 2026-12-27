"""EWS artifact manifest: supply-chain integrity for the served model bundle.

`scripts/train_ews.py` writes ``artifacts/manifest.json`` next to the bundle.
At startup :class:`~src.ml.service.ScorerService` verifies every listed file
against its recorded SHA256, so a truncated/corrupted/partially-copied volume
fails fast instead of silently serving the wrong weights.

The manifest is advisory when absent (local dev) and mandatory when
``EWS_REQUIRE_ARTIFACT_MANIFEST=true`` (production Kubernetes).
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

MANIFEST_FILE = "manifest.json"
SCHEMA_VERSION = 1


class ArtifactIntegrityError(RuntimeError):
    """Raised when an artifact is missing, truncated, or hash-mismatched."""


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def compute_digest(files: dict[str, dict[str, Any]]) -> str:
    """Aggregate digest over (name, sha256) pairs, order-independent."""
    canonical = "\n".join(
        f"{name}:{meta['sha256']}" for name, meta in sorted(files.items())
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_manifest(
    artifact_dir: str | Path,
    *,
    model_version: str,
    filenames: Iterable[str],
) -> dict[str, Any]:
    """Hash the given files (present ones only, in sorted order)."""
    root = Path(artifact_dir)
    files: dict[str, dict[str, Any]] = {}
    for name in sorted(set(filenames)):
        path = root / name
        if not path.is_file():
            continue
        files[name] = {
            "sha256": sha256_file(path),
            "size": path.stat().st_size,
        }
    if not files:
        raise ArtifactIntegrityError(f"no artifacts found in {root}")
    return {
        "schema": SCHEMA_VERSION,
        "model_version": model_version,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "files": files,
        "digest": compute_digest(files),
    }


def write_manifest(artifact_dir: str | Path, manifest: dict[str, Any]) -> Path:
    path = Path(artifact_dir) / MANIFEST_FILE
    path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return path


def load_manifest(artifact_dir: str | Path) -> dict[str, Any] | None:
    path = Path(artifact_dir) / MANIFEST_FILE
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise ArtifactIntegrityError(f"unreadable manifest {path}: {exc}") from exc


def verify_artifacts(
    artifact_dir: str | Path,
    *,
    required: Iterable[str],
    require_manifest: bool = False,
) -> dict[str, Any] | None:
    """Verify the manifest (when present) and every required file.

    Returns the verified manifest (or ``None`` when absent and optional).
    """
    root = Path(artifact_dir)
    required = list(required)
    missing = [name for name in required if not (root / name).is_file()]
    if missing:
        raise ArtifactIntegrityError(f"missing artifacts in {root}: {missing}")

    manifest = load_manifest(root)
    if manifest is None:
        if require_manifest:
            raise ArtifactIntegrityError(
                f"{root / MANIFEST_FILE} is required "
                "(EWS_REQUIRE_ARTIFACT_MANIFEST=true)"
            )
        return None

    files = manifest.get("files")
    if not isinstance(files, dict) or not files:
        raise ArtifactIntegrityError(f"manifest in {root} lists no files")
    absent = [name for name in required if name not in files]
    if absent:
        raise ArtifactIntegrityError(
            f"manifest in {root} does not cover required artifacts: {absent}"
        )
    for name, meta in files.items():
        path = root / name
        if not path.is_file():
            raise ArtifactIntegrityError(f"manifest artifact missing: {path}")
        expected = str(meta.get("sha256", ""))
        actual = sha256_file(path)
        if actual != expected:
            raise ArtifactIntegrityError(
                f"artifact hash mismatch for {name}: expected {expected[:12]}… "
                f"got {actual[:12]}…"
            )
        size = meta.get("size")
        if isinstance(size, int) and path.stat().st_size != size:
            raise ArtifactIntegrityError(
                f"artifact size mismatch for {name}: expected {size} bytes"
            )
    recorded = manifest.get("digest")
    if recorded and recorded != compute_digest(files):
        raise ArtifactIntegrityError(
            f"manifest aggregate digest mismatch in {root}"
        )
    return manifest
