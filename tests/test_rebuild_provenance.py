from __future__ import annotations

import json

import pytest

from index_inclusion_research.paper_bundle import build_paper_bundle
from index_inclusion_research.rebuild_provenance import (
    REAL_PUBLICATION_ARTIFACTS,
    REAL_RAW_INPUTS,
    RebuildManifest,
    load_rebuild_manifests,
    lookup_rebuild,
    require_real_publication_rebuild,
    sha256_file,
)


def test_manifest_matches_only_outputs_from_finished_steps(tmp_path):
    raw = tmp_path / "data/raw"
    raw.mkdir(parents=True)
    event_source = raw / "sample_events.csv"
    event_source.write_text("fixture", encoding="utf-8")
    results = tmp_path / "results"
    results.mkdir()
    artifact = results / "estimates.csv"
    previous_file = results / "previous.csv"
    previous_file.write_text("old", encoding="utf-8")
    relative = artifact.relative_to(tmp_path).as_posix()

    manifest = RebuildManifest(tmp_path, "sample", ["first", "second"])
    manifest.on_event("first", "start", None, None)
    artifact.write_text("new", encoding="utf-8")
    manifest.on_event("first", "finish", 0, 0.01)
    digest = sha256_file(artifact)
    manifest.on_event("second", "start", None, None)
    failed = results / "partial.csv"
    failed.write_text("partial data", encoding="utf-8")
    manifest.on_event("second", "error", 2, 0.01)
    manifest.finish(2)

    manifests = load_rebuild_manifests(tmp_path)
    saved = manifests[0]
    assert saved["raw_inputs"]["data/raw/sample_events.csv"] == sha256_file(event_source)
    assert saved["raw_inputs"]["data/raw/sample_prices.csv"] is None
    assert set(saved["artifacts"]) == {relative}
    assert lookup_rebuild(manifests, relative, digest) == {
        "run_id": saved["run_id"],
        "profile": "sample",
        "step": "first",
        "run_exit_code": 2,
    }
    assert lookup_rebuild(manifests, relative, sha256_file(failed)) is None


def test_publication_requires_current_artifacts_from_one_successful_real_rebuild(tmp_path):
    def write(relative, text):
        file = tmp_path / relative
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")

    for relative in REAL_RAW_INPUTS:
        write(relative, "input")
    run = RebuildManifest(tmp_path, "real", ["build"])
    run.on_event("build", "start", None, None)
    for relative in REAL_PUBLICATION_ARTIFACTS:
        write(relative, "original")
    run.on_event("build", "finish", 0, 0.01)
    run.finish(0)
    assert require_real_publication_rebuild(tmp_path) == run.run_id

    partial = RebuildManifest(tmp_path, "real", ["refresh"])
    partial.on_event("refresh", "start", None, None)
    write(REAL_PUBLICATION_ARTIFACTS[0], "original")
    partial.on_event("refresh", "finish", 0, 0.01)
    partial.finish(0)

    bundle = build_paper_bundle(tmp_path, regenerate=False, require_real_rebuild=True)
    manifest = json.loads(bundle.manifest.read_text(encoding="utf-8"))
    assert manifest["publication_rebuild"] == run.run_id
    report = next(item for item in manifest["artifacts"] if item["source"] == REAL_PUBLICATION_ARTIFACTS[0])
    assert report["rebuild"]["run_id"] == run.run_id
    assert (bundle.dest / report["target"]).read_text(encoding="utf-8") == "original"

    write(REAL_PUBLICATION_ARTIFACTS[0], "new summary")
    with pytest.raises(ValueError, match="one matching successful real rebuild"):
        build_paper_bundle(tmp_path, regenerate=False, require_real_rebuild=True, force=True)
    assert bundle.manifest.exists()
