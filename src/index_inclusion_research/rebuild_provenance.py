"""Record and look up the inputs and artifacts of a pipeline rebuild."""

from __future__ import annotations

import hashlib
import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

MANIFEST_DIR = Path("results/rebuild_manifests")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _git(root: Path, *args: str) -> str | None:
    try:
        return subprocess.check_output(
            ["git", "-C", str(root), *args], stderr=subprocess.DEVNULL, text=True, timeout=5
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return None


class RebuildManifest:
    def __init__(self, root: Path, profile: str, planned_steps: list[str]) -> None:
        self.root = root
        now = datetime.now(UTC)
        self.run_id = f"{now:%Y%m%dT%H%M%S%fZ}-{uuid4().hex[:8]}"
        raw_inputs = {
            f"data/raw/{profile}_{name}.csv" for name in ("events", "prices", "benchmarks")
        }
        if profile == "real":
            raw_inputs.update(
                path.relative_to(root).as_posix()
                for path in (root / "data/raw").glob("*.csv")
                if not path.name.startswith("sample_")
                and not path.name.endswith((".template.csv", "_demo.csv"))
            )
        status = _git(root, "status", "--porcelain")
        self.payload: dict[str, Any] = {
            "schema_version": 1,
            "run_id": self.run_id,
            "profile": profile,
            "started_at": now.isoformat(),
            "git_commit": _git(root, "rev-parse", "HEAD"),
            "git_dirty": bool(status) if status is not None else None,
            "planned_steps": planned_steps,
            "steps": [],
            "raw_inputs": {
                name: sha256_file(root / name) if (root / name).is_file() else None
                for name in sorted(raw_inputs)
            },
            "artifacts": {},
        }
        self._before: dict[Path, tuple[int, int, int, int]] = {}

    def _outputs(self) -> dict[Path, tuple[int, int, int, int]]:
        snapshot = {}
        for folder in ("data/processed", "results"):
            for path in (self.root / folder).rglob("*"):
                relative = path.relative_to(self.root)
                if relative.is_relative_to(MANIFEST_DIR) or not path.is_file():
                    continue
                stat = path.stat()
                snapshot[path] = (stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_ino)
        return snapshot

    def on_event(self, step: str, phase: str, code: int | None, elapsed: float | None) -> None:
        if phase == "start":
            self._before = self._outputs()
            return
        self.payload["steps"].append(
            {"step": step, "status": phase, "exit_code": code, "seconds": elapsed}
        )
        if phase != "finish":
            return
        for path, signature in self._outputs().items():
            if self._before.get(path) != signature:
                self.payload["artifacts"][path.relative_to(self.root).as_posix()] = {
                    "sha256": sha256_file(path),
                    "step": step,
                }

    def finish(self, code: int) -> Path:
        self.payload["exit_code"] = code
        self.payload["finished_at"] = datetime.now(UTC).isoformat()
        folder = self.root / MANIFEST_DIR
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{self.run_id}.json"
        pending = path.with_suffix(".tmp")
        pending.write_text(json.dumps(self.payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        pending.replace(path)
        return path


def load_rebuild_manifests(root: Path) -> list[dict[str, Any]]:
    manifests = []
    for path in sorted((root / MANIFEST_DIR).glob("*.json"), reverse=True):
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            continue
        if isinstance(payload, dict) and payload.get("schema_version") == 1:
            manifests.append(payload)
    return manifests


def lookup_rebuild(
    manifests: list[dict[str, Any]], relative_path: str, digest: str
) -> dict[str, Any] | None:
    for manifest in manifests:
        entry = manifest["artifacts"].get(relative_path)
        if entry and entry["sha256"] == digest:
            return {
                "run_id": manifest["run_id"],
                "profile": manifest["profile"],
                "step": entry["step"],
                "run_exit_code": manifest["exit_code"],
            }
    return None


REAL_RAW_INPUTS = tuple(
    f"data/raw/real_{name}.csv" for name in ("events", "prices", "benchmarks")
)
EVENT_STUDY_TABLE = "results/real_tables/event_study_summary.csv"
LONG_WINDOW_TABLE = "results/real_tables/long_window_event_study_summary.csv"
ASYMMETRY_TABLE = "results/real_tables/asymmetry_summary.csv"
RDD_STATUS_TABLE = "results/literature/hs300_rdd/rdd_status.csv"
REAL_PUBLICATION_ARTIFACTS = (
    "results/real_tables/research_summary.md",
    "results/real_tables/results_manifest.csv",
    EVENT_STUDY_TABLE,
    LONG_WINDOW_TABLE,
    ASYMMETRY_TABLE,
    RDD_STATUS_TABLE,
    "results/real_tables/event_study_summary.tex",
    "results/real_tables/regression_models.csv",
    "results/real_tables/regression_coefficients.csv",
    "results/real_tables/cma_hypothesis_verdicts.csv",
    "results/real_tables/cma_hypothesis_verdicts.tex",
    "results/real_event_study/event_study_summary.csv",
    "results/real_regressions/regression_models.csv",
    "results/real_regressions/regression_coefficients.csv",
)


def find_real_publication_rebuild(root: Path, *, verify_raw_inputs: bool) -> str | None:
    """Match core table hashes without reading large market data on page loads."""
    manifests = [
        manifest for manifest in load_rebuild_manifests(root)
        if manifest.get("profile") == "real" and manifest.get("exit_code") == 0
    ]
    if not manifests:
        return None
    required = REAL_PUBLICATION_ARTIFACTS + (REAL_RAW_INPUTS if verify_raw_inputs else ())
    try:
        digests = {relative: sha256_file(root / relative) for relative in required}
    except OSError:
        return None
    for manifest in manifests:
        if verify_raw_inputs and any(manifest["raw_inputs"].get(path) != digests[path] for path in REAL_RAW_INPUTS):
            continue
        if all(
            manifest["artifacts"].get(path, {}).get("sha256") == digests[path]
            for path in REAL_PUBLICATION_ARTIFACTS
        ):
            return str(manifest["run_id"])
    return None


def require_real_publication_rebuild(root: Path) -> str:
    """Find one successful real run covering current core publication artifacts."""
    missing = [relative for relative in REAL_RAW_INPUTS + REAL_PUBLICATION_ARTIFACTS if not (root / relative).is_file()]
    if missing:
        raise ValueError(f"Missing real inputs or publication artifacts: {', '.join(missing)}")
    run_id = find_real_publication_rebuild(root, verify_raw_inputs=True)
    if run_id is not None:
        return run_id
    raise ValueError("Current publication artifacts need one matching successful real rebuild. Run make rebuild.")
