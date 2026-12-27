"""Artifact manifest integrity tests (MLOps supply chain)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.ml.artifacts import (
    MANIFEST_FILE,
    ArtifactIntegrityError,
    build_manifest,
    compute_digest,
    verify_artifacts,
    write_manifest,
)

REQUIRED = ("bundle.joblib", "lgb_model.txt", "seq_model.pt")


def _make_artifacts(root: Path) -> None:
    (root / "bundle.joblib").write_bytes(b"bundle-bytes")
    (root / "lgb_model.txt").write_bytes(b"lgb-bytes")
    (root / "seq_model.pt").write_bytes(b"seq-bytes")


def test_manifest_roundtrip_verifies(tmp_path: Path) -> None:
    _make_artifacts(tmp_path)
    manifest = build_manifest(tmp_path, model_version="ews-test", filenames=REQUIRED)
    write_manifest(tmp_path, manifest)

    verified = verify_artifacts(tmp_path, required=REQUIRED, require_manifest=True)

    assert verified is not None
    assert verified["digest"] == compute_digest(manifest["files"])
    assert set(verified["files"]) == set(REQUIRED)
    assert (tmp_path / MANIFEST_FILE).is_file()


def test_manifest_detects_tampering(tmp_path: Path) -> None:
    _make_artifacts(tmp_path)
    write_manifest(
        tmp_path, build_manifest(tmp_path, model_version="v", filenames=REQUIRED)
    )
    (tmp_path / "seq_model.pt").write_bytes(b"tampered-weights")

    with pytest.raises(ArtifactIntegrityError, match="hash mismatch"):
        verify_artifacts(tmp_path, required=REQUIRED)


def test_manifest_detects_truncation(tmp_path: Path) -> None:
    _make_artifacts(tmp_path)
    # portfolio.json is manifest-covered but not required at startup.
    (tmp_path / "portfolio.json").write_bytes(b"[]")
    write_manifest(
        tmp_path,
        build_manifest(
            tmp_path,
            model_version="v",
            filenames=REQUIRED + ("portfolio.json",),
        ),
    )
    (tmp_path / "portfolio.json").unlink()

    with pytest.raises(ArtifactIntegrityError, match="manifest artifact missing"):
        verify_artifacts(tmp_path, required=REQUIRED)

    (tmp_path / "bundle.joblib").unlink()
    with pytest.raises(ArtifactIntegrityError, match="missing artifacts"):
        verify_artifacts(tmp_path, required=REQUIRED)


def test_manifest_missing_is_advisory_or_fatal(tmp_path: Path) -> None:
    _make_artifacts(tmp_path)

    assert verify_artifacts(tmp_path, required=REQUIRED) is None
    with pytest.raises(ArtifactIntegrityError, match="required"):
        verify_artifacts(tmp_path, required=REQUIRED, require_manifest=True)


def test_manifest_must_cover_required_artifacts(tmp_path: Path) -> None:
    _make_artifacts(tmp_path)
    partial = build_manifest(
        tmp_path, model_version="v", filenames=("bundle.joblib",)
    )
    write_manifest(tmp_path, partial)

    with pytest.raises(ArtifactIntegrityError, match="does not cover"):
        verify_artifacts(tmp_path, required=REQUIRED)


def test_manifest_rejects_aggregate_digest_edit(tmp_path: Path) -> None:
    _make_artifacts(tmp_path)
    manifest = build_manifest(tmp_path, model_version="v", filenames=REQUIRED)
    manifest["digest"] = "0" * 64
    write_manifest(tmp_path, manifest)

    with pytest.raises(ArtifactIntegrityError, match="aggregate digest"):
        verify_artifacts(tmp_path, required=REQUIRED)


def test_repo_manifest_matches_checked_in_artifacts() -> None:
    """The committed manifest must describe the committed artifacts."""
    root = Path(__file__).resolve().parents[2] / "artifacts"
    manifest = json.loads((root / MANIFEST_FILE).read_text())
    verified = verify_artifacts(root, required=REQUIRED, require_manifest=True)
    assert verified is not None
    assert verified["digest"] == manifest["digest"]
