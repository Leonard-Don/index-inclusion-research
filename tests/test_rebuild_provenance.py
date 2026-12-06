from __future__ import annotations

from index_inclusion_research.rebuild_provenance import (
    RebuildManifest,
    load_rebuild_manifests,
    lookup_rebuild,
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
