"""Tests for ``index_inclusion_research.rebuild_all``."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from index_inclusion_research.rebuild_all import (
    DEFAULT_STEPS,
    PipelineStep,
    filter_steps,
    main,
    plan_rebuild,
    run_pipeline,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_default_steps_count_matches_readme_pipeline_claim() -> None:
    """README and CLI reference both advertise the rebuild step count.

    Why: README.md (line 39, 176) and docs/cli_reference.md (line 11) literally
    claim '10 步' for ``make rebuild``; if DEFAULT_STEPS grows or shrinks the
    docs must move with it or readers will pip-install and see a different
    number than the README promises.

    The '10 步' claim must additionally appear next to a ``rebuild`` token so
    that unrelated narrative counts (e.g. '建议按这 4 步看' on README line 46
    or '流水线 5 步' on cli_reference.md line 52) cannot satisfy the guard
    when DEFAULT_STEPS happens to land on those values.
    """
    expected_count = len(DEFAULT_STEPS)
    expected_phrase = f"{expected_count} 步"
    # (?<!\d)..(?!\d) prevents the count from being matched inside '210 步'
    # or '109 步'; '.{0,40}rebuild|rebuild.{0,40}' anchors to the rebuild
    # context so an unrelated '5 步' navigation tip cannot stand in.
    rebuild_count_pattern = re.compile(
        rf"(?:rebuild[^\n]{{0,40}}(?<!\d){expected_count}(?!\d) 步"
        rf"|(?<!\d){expected_count}(?!\d) 步[^\n]{{0,40}}rebuild)"
    )

    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    cli_reference = (REPO_ROOT / "docs" / "cli_reference.md").read_text(encoding="utf-8")

    assert (
        rebuild_count_pattern.search(readme) is not None
    ), (
        f"README.md must advertise '{expected_phrase}' adjacent to a 'rebuild' "
        f"token to match len(DEFAULT_STEPS)={expected_count}"
    )
    assert (
        rebuild_count_pattern.search(cli_reference) is not None
    ), (
        f"docs/cli_reference.md must advertise '{expected_phrase}' adjacent to a "
        f"'rebuild' token to match len(DEFAULT_STEPS)={expected_count}"
    )


def test_readme_pipeline_badge_matches_default_steps_count(
    readme_repo_card_badge_lines,
) -> None:
    """README's shields.io pipeline badge must match ``len(DEFAULT_STEPS)``.

    Why: README.md (line 7) renders ``badge/pipeline-10%20steps-…`` as the
    English shields.io badge on the GitHub repo card, sitting next to the
    already-guarded ``literature-16%20papers`` badge. The existing
    ``test_default_steps_count_matches_readme_pipeline_claim`` only guards
    the Chinese ``10 步`` narrative tied to a ``rebuild`` token; it never
    reads the URL-encoded English badge. If ``DEFAULT_STEPS`` grew to 11
    and the in-code / Chinese docs were updated, the GitHub repo-card
    badge would silently keep advertising the stale ``10 steps`` to every
    English reader landing on the project page.

    The assertion is scoped to the leading README badge block so a duplicate
    prose or code-block URL later in the file cannot mask a stale repo-card
    badge.
    """
    expected_count = len(DEFAULT_STEPS)
    pattern = re.compile(
        rf"!\[Pipeline\]\("
        rf"https://img\.shields\.io/badge/pipeline-"
        rf"(?<!\d){expected_count}(?!\d)%20steps-"
        rf"[0-9a-fA-F]+\)"
    )

    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    pipeline_badges = [
        line
        for line in readme_repo_card_badge_lines(readme)
        if line.startswith("![Pipeline](")
    ]

    assert len(pipeline_badges) == 1, (
        "README.md must render exactly one leading repo-card Pipeline shields.io badge"
    )
    assert pattern.fullmatch(pipeline_badges[0]) is not None, (
        f"README.md must render shields.io badge 'pipeline-{expected_count}%20steps' "
        f"(no adjacent digits) to match len(DEFAULT_STEPS)={expected_count}"
    )


def test_default_steps_are_in_dependency_order() -> None:
    slugs = [s.slug for s in DEFAULT_STEPS]
    # event-sample must precede price-panel which must precede event-study
    assert slugs.index("build-event-sample") < slugs.index("build-price-panel")
    assert slugs.index("build-price-panel") < slugs.index("run-event-study")
    assert slugs.index("match-controls") < slugs.index("build-matched-panel")
    assert slugs.index("build-matched-panel") < slugs.index("run-regressions")
    assert slugs.index("run-event-study") < slugs.index("cma")
    assert slugs.index("cma") < slugs.index("make-figures-tables")


def test_filter_steps_only() -> None:
    steps = filter_steps(DEFAULT_STEPS, only=["cma", "make-figures-tables"])
    assert [s.slug for s in steps] == ["cma", "make-figures-tables"]


def test_filter_steps_start_from() -> None:
    steps = filter_steps(DEFAULT_STEPS, start_from="run-event-study")
    assert steps[0].slug == "run-event-study"
    assert "build-event-sample" not in [s.slug for s in steps]


def test_filter_steps_skip() -> None:
    steps = filter_steps(DEFAULT_STEPS, skip=["hs300-rdd", "make-figures-tables"])
    assert "hs300-rdd" not in [s.slug for s in steps]
    assert "make-figures-tables" not in [s.slug for s in steps]


def test_filter_steps_unknown_start_from_raises() -> None:
    with pytest.raises(ValueError, match="not found"):
        filter_steps(DEFAULT_STEPS, start_from="bogus")


def test_run_pipeline_calls_each_step_in_order() -> None:
    calls: list[tuple[str, list[str]]] = []

    def make_callable(name: str):
        def _step(argv):
            calls.append((name, list(argv) if argv else []))
            return 0
        return _step

    def resolver(path: str):
        return make_callable(path)

    steps = [
        PipelineStep(slug="a", callable_path="modA:main"),
        PipelineStep(slug="b", callable_path="modB:main", argv=("--flag",)),
        PipelineStep(slug="c", callable_path="modC:main"),
    ]
    rc = run_pipeline(steps, callable_resolver=resolver)
    assert rc == 0
    assert [name for name, _ in calls] == ["modA:main", "modB:main", "modC:main"]
    assert calls[1][1] == ["--flag"]


def test_run_pipeline_aborts_on_non_zero_exit() -> None:
    calls: list[str] = []

    def resolver(path: str):
        def _step(_argv):
            calls.append(path)
            if path.startswith("modB"):
                return 7
            return 0
        return _step

    steps = [
        PipelineStep(slug="a", callable_path="modA:main"),
        PipelineStep(slug="b", callable_path="modB:main"),
        PipelineStep(slug="c", callable_path="modC:main"),
    ]
    rc = run_pipeline(steps, callable_resolver=resolver)
    assert rc == 7
    # third step must NOT have run
    assert "modC:main" not in calls


def test_run_pipeline_emits_events() -> None:
    events: list[tuple[str, str, int | None]] = []

    def resolver(_path: str):
        return lambda _argv: 0

    def on_event(slug, phase, rc, _elapsed):
        events.append((slug, phase, rc))

    steps = [
        PipelineStep(slug="a", callable_path="modA:main"),
        PipelineStep(slug="b", callable_path="modB:main"),
    ]
    rc = run_pipeline(steps, callable_resolver=resolver, on_event=on_event)
    assert rc == 0
    phases = [phase for _, phase, _ in events]
    assert phases == ["start", "finish", "start", "finish"]


def test_main_list_mode_does_not_execute(capsys) -> None:
    rc = main(["--list"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "build-event-sample" in out
    assert "cma" in out


@pytest.mark.parametrize("selection", [
    ["--only", "run-event-stduy"],
    ["--only", "run-event-study", "run-event-stduy"],
    ["--from", "run-event-stduy"],
    ["--skip", "run-event-stduy"],
])
def test_main_rejects_unknown_steps_before_running(selection, monkeypatch, capsys) -> None:
    from index_inclusion_research import rebuild_all

    def unexpected_run(_steps):
        pytest.fail("Invalid filters must not execute any step")

    monkeypatch.setattr(rebuild_all, "run_pipeline", unexpected_run)
    with pytest.raises(SystemExit) as exc:
        main(["--profile", "sample", *selection])
    assert exc.value.code == 2
    assert f"{selection[0]}: unknown step(s): run-event-stduy" in capsys.readouterr().err


def test_sample_profile_allows_skipping_real_only_steps(capsys) -> None:
    assert main(["--profile", "sample", "--dry-run", "--skip", "cma", "hs300-rdd"]) == 0
    assert "planned: 8 step(s)" in capsys.readouterr().out


def test_rebuild_selects_one_profile_from_raw_inputs(tmp_path: Path) -> None:
    raw = tmp_path / "data" / "raw"
    raw.mkdir(parents=True)
    for name in ("events", "benchmarks"):
        (raw / f"real_{name}.csv").touch()

    profile, steps = plan_rebuild("auto", root=tmp_path)
    assert profile == "sample"
    assert len(steps) == 8
    assert all(step.argv[:2] == ("--profile", "sample") for step in steps)
    matched = next(step for step in steps if step.slug == "build-matched-panel")
    assert Path(matched.argv[-1]).name == "matched_event_panel.csv"

    (raw / "real_prices.csv").touch()
    profile, steps = plan_rebuild("auto", root=tmp_path)
    assert profile == "real"
    assert len(steps) == 10
    assert all(step.argv[:2] == ("--profile", "real") for step in steps if step.argv)
    matched = next(step for step in steps if step.slug == "build-matched-panel")
    assert Path(matched.argv[-1]).name == "real_matched_event_panel.csv"


def test_real_rebuild_rejects_missing_raw_inputs_before_running(tmp_path, monkeypatch, capsys) -> None:
    from index_inclusion_research import rebuild_all

    monkeypatch.setattr(rebuild_all, "ROOT", tmp_path)
    assert main(["--profile", "real"]) == 1
    assert "Missing real inputs:" in capsys.readouterr().out


def test_main_dry_run_does_not_execute(capsys) -> None:
    rc = main(["--profile", "real", "--dry-run", "--only", "cma"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "cma" in out
    # other steps should NOT be in dry-run output
    assert "build-event-sample" not in out
