"""Tests for ``index_inclusion_research.doctor``."""

from __future__ import annotations

import datetime as _dt
import json
import os
import re
import subprocess
from pathlib import Path

import pandas as pd
import pytest

import index_inclusion_research.doctor as doctor_module
from index_inclusion_research.doctor import (
    CheckResult,
    _paper,
    check_chart_builders_register,
    check_citation_graph_artifact,
    check_cma_verdicts_forest_artifact,
    check_console_scripts_importable,
    check_h6_weight_change_readiness,
    check_h7_cn_sector_readiness,
    check_heuristic_citation_centrality_schema,
    check_hs300_rdd_forest_artifact,
    check_hypothesis_paper_ids_resolve,
    check_match_robustness_grid,
    check_matched_sample_balance,
    check_p_gated_verdict_sensitivity,
    check_pap_deviation_no_flips,
    check_pap_snapshot_freshness,
    check_paper_audit,
    check_paper_skeleton_freshness,
    check_paper_verdict_section_synced,
    check_pending_data_verdicts,
    check_public_summary_freshness,
    check_rdd_l3_sample_readiness,
    check_results_directory_populated,
    check_verdict_timeline_artifact,
    check_verdicts_csv_health,
    doctor_exit_code,
    main,
    render_results,
    render_results_json,
    run_all_checks,
)
from index_inclusion_research.doctor._common import _is_clean_checkout

# ── individual checks ────────────────────────────────────────────────


def test_check_hypothesis_paper_ids_resolve_passes_with_real_catalog() -> None:
    result = check_hypothesis_paper_ids_resolve()
    assert result.status == "pass"
    assert "resolve" in result.message


def test_check_hypothesis_paper_ids_resolve_flags_typos() -> None:
    """Inject a fake catalog missing one paper to trigger the failure path."""

    def _fake_catalog():
        # Real catalog drops e.g. 'shleifer_1986'
        from index_inclusion_research.literature_catalog import (
            build_literature_catalog_frame,
        )
        df = build_literature_catalog_frame()
        return df.loc[df["paper_id"] != "shleifer_1986"].copy()

    result = check_hypothesis_paper_ids_resolve(catalog_loader=_fake_catalog)
    assert result.status == "fail"
    # H6 references shleifer_1986
    assert any("shleifer_1986" in d for d in result.details)


def test_check_matched_sample_balance_warns_when_missing(tmp_path: Path) -> None:
    result = check_matched_sample_balance(csv_path=tmp_path / "missing.csv")
    assert result.status == "warn"
    assert "not found" in result.message


def test_check_matched_sample_balance_passes_when_all_below_threshold(tmp_path: Path) -> None:
    csv = tmp_path / "match_balance.csv"
    pd.DataFrame(
        [
            {"market": "CN", "covariate": "mkt_cap_log", "smd": 0.05},
            {"market": "CN", "covariate": "pre_event_return", "smd": -0.08},
            {"market": "US", "covariate": "mkt_cap_log", "smd": 0.10},
        ]
    ).to_csv(csv, index=False)
    result = check_matched_sample_balance(csv_path=csv)
    assert result.status == "pass"


def test_check_matched_sample_balance_warns_on_imbalance(tmp_path: Path) -> None:
    csv = tmp_path / "match_balance.csv"
    pd.DataFrame(
        [
            {"market": "CN", "covariate": "mkt_cap_log", "smd": 0.40},
            {"market": "US", "covariate": "pre_event_return", "smd": 0.05},
        ]
    ).to_csv(csv, index=False)
    result = check_matched_sample_balance(csv_path=csv)
    assert result.status == "warn"
    assert "mkt_cap_log" in result.message


def test_check_match_robustness_grid_warns_when_missing(tmp_path: Path) -> None:
    result = check_match_robustness_grid(csv_path=tmp_path / "missing.csv")
    assert result.status == "warn"
    assert "not found" in result.message


def test_check_match_robustness_grid_passes_with_ranked_specs(tmp_path: Path) -> None:
    csv = tmp_path / "match_robustness_grid.csv"
    pd.DataFrame(
        [
            {
                "spec_id": "announce_1to3",
                "over_threshold_covariates": 2,
                "max_abs_smd": 0.35,
            },
            {
                "spec_id": "effective_1to2",
                "over_threshold_covariates": 0,
                "max_abs_smd": 0.20,
            },
            {
                "spec_id": "announce_1to1",
                "over_threshold_covariates": 1,
                "max_abs_smd": 0.28,
            },
        ]
    ).to_csv(csv, index=False)

    result = check_match_robustness_grid(csv_path=csv)

    assert result.status == "pass"
    assert "best=effective_1to2" in result.message


def test_check_verdicts_csv_health_warns_when_missing(tmp_path: Path) -> None:
    result = check_verdicts_csv_health(csv_path=tmp_path / "missing.csv")
    assert result.status == "warn"
    assert "not found" in result.message


def test_check_verdicts_csv_health_fails_when_unparseable(tmp_path: Path) -> None:
    bad = tmp_path / "verdicts.csv"
    bad.write_text("not,a,valid\n\"unclosed,quote,here\n")
    result = check_verdicts_csv_health(csv_path=bad)
    assert result.status in ("fail", "warn")


def test_check_verdicts_csv_health_fails_when_hids_missing(tmp_path: Path) -> None:
    csv = tmp_path / "verdicts.csv"
    pd.DataFrame([{"hid": h} for h in ("H1", "H2", "H3")]).to_csv(csv, index=False)
    result = check_verdicts_csv_health(csv_path=csv)
    assert result.status == "fail"
    assert any("missing" in d for d in result.details)


def test_check_verdicts_csv_health_passes_with_seven_hids(tmp_path: Path) -> None:
    csv = tmp_path / "verdicts.csv"
    pd.DataFrame(
        [{"hid": f"H{i}"} for i in range(1, 8)]
    ).to_csv(csv, index=False)
    result = check_verdicts_csv_health(csv_path=csv)
    assert result.status == "pass"


def test_check_p_gated_sensitivity_warns_when_csv_missing(tmp_path: Path) -> None:
    result = check_p_gated_verdict_sensitivity(csv_path=tmp_path / "missing.csv")
    assert result.status == "warn"
    assert "not found" in result.message


def test_check_p_gated_sensitivity_warns_when_p_value_column_missing(tmp_path: Path) -> None:
    csv = tmp_path / "verdicts.csv"
    pd.DataFrame(
        [{"hid": f"H{i}", "verdict": "证据不足"} for i in range(1, 8)]
    ).to_csv(csv, index=False)
    result = check_p_gated_verdict_sensitivity(csv_path=csv)
    assert result.status == "warn"
    assert "p_value" in result.message


def test_check_p_gated_sensitivity_warns_when_all_p_values_nan(tmp_path: Path) -> None:
    csv = tmp_path / "verdicts.csv"
    pd.DataFrame(
        [{"hid": f"H{i}", "p_value": float("nan")} for i in range(1, 8)]
    ).to_csv(csv, index=False)
    result = check_p_gated_verdict_sensitivity(csv_path=csv)
    assert result.status == "warn"
    assert "structured p_value" in result.message


def test_check_p_gated_sensitivity_passes_when_all_clearly_above_default(
    tmp_path: Path,
) -> None:
    """Real-data scenario: H1/H4/H5 all have p ≥ 0.10 (current CMA snapshot).
    No boundary, doctor should pass with a sensible summary."""
    csv = tmp_path / "verdicts.csv"
    rows = [
        {"hid": "H1", "p_value": 0.6396},
        {"hid": "H2", "p_value": float("nan")},
        {"hid": "H3", "p_value": float("nan")},
        {"hid": "H4", "p_value": 0.5366},
        {"hid": "H5", "p_value": 0.2134},
        {"hid": "H6", "p_value": float("nan")},
        {"hid": "H7", "p_value": float("nan")},
    ]
    pd.DataFrame(rows).to_csv(csv, index=False)
    result = check_p_gated_verdict_sensitivity(csv_path=csv)
    assert result.status == "pass"
    # Should report 3 p-gated, 0 sig at strict, 0 sig at default.
    assert "3 p-gated" in result.message
    assert "0 significant at strict" in result.message
    assert "0 at default" in result.message


def test_check_p_gated_sensitivity_passes_when_all_robustly_significant(
    tmp_path: Path,
) -> None:
    """All three p-gated H clear strict (0.05) — strongest possible signal."""
    csv = tmp_path / "verdicts.csv"
    rows = [
        {"hid": "H1", "p_value": 0.001},
        {"hid": "H4", "p_value": 0.012},
        {"hid": "H5", "p_value": 0.0002},
    ]
    pd.DataFrame(rows).to_csv(csv, index=False)
    result = check_p_gated_verdict_sensitivity(csv_path=csv)
    assert result.status == "pass"
    assert "3 significant at strict" in result.message
    assert "3 at default" in result.message


def test_check_p_gated_sensitivity_warns_on_boundary_results(
    tmp_path: Path,
) -> None:
    """H4 sits at p=0.07 — sig at default 0.10 but flips at strict 0.05.
    Doctor should warn and list H4 in details."""
    csv = tmp_path / "verdicts.csv"
    rows = [
        {"hid": "H1", "p_value": 0.001},
        {"hid": "H4", "p_value": 0.07},  # boundary
        {"hid": "H5", "p_value": 0.50},
    ]
    pd.DataFrame(rows).to_csv(csv, index=False)
    result = check_p_gated_verdict_sensitivity(csv_path=csv)
    assert result.status == "warn"
    assert "boundary" in result.message
    # The detail line for H4 should be present.
    assert any("H4" in d and "0.0700" in d for d in result.details)
    # H1 and H5 should NOT be listed as boundary.
    assert not any("H1" in d for d in result.details)
    assert not any("H5" in d for d in result.details)


def test_check_p_gated_sensitivity_respects_custom_thresholds(
    tmp_path: Path,
) -> None:
    """Tighter strict threshold (0.01) makes p=0.03 a boundary case."""
    csv = tmp_path / "verdicts.csv"
    rows = [{"hid": "H1", "p_value": 0.03}]
    pd.DataFrame(rows).to_csv(csv, index=False)
    # With strict=0.05, p=0.03 is NOT boundary (it's robust).
    result_loose = check_p_gated_verdict_sensitivity(
        csv_path=csv, strict_threshold=0.05, default_threshold=0.10
    )
    assert result_loose.status == "pass"
    # With strict=0.01, p=0.03 IS boundary (sig at 0.05 but flips at 0.01).
    result_tight = check_p_gated_verdict_sensitivity(
        csv_path=csv, strict_threshold=0.01, default_threshold=0.05
    )
    assert result_tight.status == "warn"


def test_check_pending_data_verdicts_warns_when_hypothesis_is_pending(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "verdicts.csv"
    pd.DataFrame(
        [
            {"hid": "H1", "name": "信息泄露与预运行", "verdict": "证据不足"},
            {"hid": "H2", "name": "被动基金 AUM 差异", "verdict": "待补数据"},
        ]
    ).to_csv(csv, index=False)
    result = check_pending_data_verdicts(csv_path=csv)
    assert result.status == "warn"
    assert "1 hypothesis" in result.message
    assert any("H2" in detail for detail in result.details)


def test_check_pending_data_verdicts_passes_when_no_pending_data(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "verdicts.csv"
    pd.DataFrame(
        [
            {"hid": "H1", "verdict": "证据不足"},
            {"hid": "H2", "verdict": "部分支持"},
        ]
    ).to_csv(csv, index=False)
    result = check_pending_data_verdicts(csv_path=csv)
    assert result.status == "pass"


def test_check_rdd_l3_sample_readiness_warns_on_reconstructed_fallback(
    tmp_path: Path,
) -> None:
    reconstructed = tmp_path / "data" / "raw" / "hs300_rdd_candidates.reconstructed.csv"
    reconstructed.parent.mkdir(parents=True)
    reconstructed.write_text("ticker\n000001\n")
    status_dir = tmp_path / "results" / "literature" / "hs300_rdd"
    status_dir.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "status": "reconstructed",
                "source_kind": "reconstructed",
                "candidate_rows": 118,
                "candidate_batches": 6,
            }
        ]
    ).to_csv(status_dir / "rdd_status.csv", index=False)
    result = check_rdd_l3_sample_readiness(root=tmp_path, status_dir=status_dir)
    assert result.status == "warn"
    assert "public reconstructed L2 sample" in result.message
    assert any("hs300_rdd_candidates.reconstructed.csv" in d for d in result.details)


def test_check_rdd_l3_sample_readiness_passes_when_formal_sample_active(
    tmp_path: Path,
) -> None:
    formal = tmp_path / "data" / "raw" / "hs300_rdd_candidates.csv"
    formal.parent.mkdir(parents=True)
    formal.write_text("ticker\n000001\n")
    status_dir = tmp_path / "results" / "literature" / "hs300_rdd"
    status_dir.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "status": "real",
                "source_kind": "real",
                "candidate_rows": 200,
                "candidate_batches": 8,
            }
        ]
    ).to_csv(status_dir / "rdd_status.csv", index=False)
    result = check_rdd_l3_sample_readiness(root=tmp_path, status_dir=status_dir)
    assert result.status == "pass"
    assert "Formal HS300 RDD L3 sample is active" in result.message


def test_check_results_directory_populated_warns_when_missing(tmp_path: Path) -> None:
    result = check_results_directory_populated(
        results_dir=tmp_path / "no-such-dir",
        expected_files=("foo.csv",),
    )
    assert result.status == "warn"


def test_check_results_directory_populated_warns_when_partial(tmp_path: Path) -> None:
    (tmp_path / "alpha.csv").write_text("x\n")
    result = check_results_directory_populated(
        results_dir=tmp_path,
        expected_files=("alpha.csv", "beta.csv"),
    )
    assert result.status == "warn"
    assert "beta.csv" in result.details


def test_check_results_directory_populated_passes_when_complete(tmp_path: Path) -> None:
    (tmp_path / "alpha.csv").write_text("x\n")
    (tmp_path / "beta.csv").write_text("y\n")
    result = check_results_directory_populated(
        results_dir=tmp_path,
        expected_files=("alpha.csv", "beta.csv"),
    )
    assert result.status == "pass"


def test_check_paper_verdict_section_synced_warns_when_stale(tmp_path: Path) -> None:
    verdicts = pd.DataFrame(
        [
            {
                "hid": "H1",
                "name_cn": "信息泄露",
                "verdict": "证据不足",
                "confidence": "中",
                "evidence_summary": "old",
                "metric_snapshot": "m",
                "key_label": "p",
                "key_value": 0.5,
                "n_obs": 10,
            }
        ]
    )
    csv = tmp_path / "verdicts.csv"
    doc = tmp_path / "paper_outline_verdicts.md"
    verdicts.to_csv(csv, index=False)
    doc.write_text("## 机制层裁决:CN/US 不对称的结构性来源\n\nstale\n")

    result = check_paper_verdict_section_synced(
        csv_path=csv,
        doc_path=doc,
        event_counts_path=tmp_path / "missing_counts.csv",
        event_study_summary_path=tmp_path / "missing_event_study.csv",
    )

    assert result.status == "warn"
    assert "out of sync" in result.message


def test_check_paper_verdict_section_synced_passes_when_rendered(
    tmp_path: Path,
) -> None:
    from index_inclusion_research.analysis.cross_market_asymmetry.verdicts import (
        render_paper_verdict_section,
    )

    verdicts = pd.DataFrame(
        [
            {
                "hid": "H1",
                "name_cn": "信息泄露",
                "verdict": "证据不足",
                "confidence": "中",
                "evidence_summary": "evidence",
                "metric_snapshot": "details",
                "key_label": "p",
                "key_value": 0.5,
                "n_obs": 10,
            }
        ]
    )
    csv = tmp_path / "verdicts.csv"
    doc = tmp_path / "paper_outline_verdicts.md"
    verdicts.to_csv(csv, index=False)
    doc.write_text(render_paper_verdict_section(verdicts))

    result = check_paper_verdict_section_synced(
        csv_path=csv,
        doc_path=doc,
        event_counts_path=tmp_path / "missing_counts.csv",
        event_study_summary_path=tmp_path / "missing_event_study.csv",
    )

    assert result.status == "pass"


def test_check_h6_weight_change_readiness_warns_when_missing(
    tmp_path: Path,
) -> None:
    verdicts = tmp_path / "verdicts.csv"
    pd.DataFrame(
        [
            {
                "hid": "H6",
                "key_label": "Q1Q2-Q4Q5 spread",
                "key_value": 1.23,
            }
        ]
    ).to_csv(verdicts, index=False)

    result = check_h6_weight_change_readiness(
        weight_change_path=tmp_path / "missing_weight.csv",
        verdicts_csv_path=verdicts,
    )

    assert result.status == "warn"
    assert "size heterogeneity as a proxy" in result.message
    assert any("current H6 headline" in detail for detail in result.details)


def test_check_h6_weight_change_readiness_passes_with_cn_weight_proxy(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "hs300_weight_change.csv"
    pd.DataFrame(
        [
            {"market": "CN", "ticker": "000001", "weight_proxy": 0.01},
            {"market": "US", "ticker": "AAPL", "weight_proxy": 0.02},
        ]
    ).to_csv(csv, index=False)

    result = check_h6_weight_change_readiness(
        weight_change_path=csv,
        verdicts_csv_path=tmp_path / "missing_verdicts.csv",
    )

    assert result.status == "pass"
    assert "CN weight_change" in result.message


def test_check_h7_cn_sector_readiness_warns_when_cn_only_unknown(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "sector.csv"
    pd.DataFrame(
        [
            {"market": "CN", "bucket": "Unknown", "n_events": 118},
            {"market": "US", "bucket": "Tech", "n_events": 20},
        ]
    ).to_csv(csv, index=False)

    result = check_h7_cn_sector_readiness(sector_csv_path=csv)

    assert result.status == "warn"
    assert "US-only" in result.message
    assert "CN Unknown events: 118" in result.details


def test_check_h7_cn_sector_readiness_passes_with_cn_sector_bucket(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "sector.csv"
    pd.DataFrame(
        [
            {"market": "CN", "bucket": "Financials", "n_events": 12},
            {"market": "CN", "bucket": "Unknown", "n_events": 5},
        ]
    ).to_csv(csv, index=False)

    result = check_h7_cn_sector_readiness(sector_csv_path=csv)

    assert result.status == "pass"
    assert "CN sector bucket" in result.message


def test_check_chart_builders_register_passes_with_real_module() -> None:
    result = check_chart_builders_register(expected_min=12)
    assert result.status == "pass"


def test_check_chart_builders_register_warns_when_too_few() -> None:
    # An impossibly high threshold to force the warn path
    result = check_chart_builders_register(expected_min=999)
    assert result.status == "warn"


def test_check_console_scripts_importable_passes() -> None:
    result = check_console_scripts_importable()
    assert result.status == "pass"


def test_check_heuristic_citation_centrality_schema_passes_with_link_columns(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "citation_centrality.csv"
    pd.DataFrame(
        [
            {
                "paper_id": "shleifer_1986",
                "in_degree": 1,
                "out_degree": 0,
                "betweenness": 0.0,
                "eigenvector": 1.0,
                "top_linked_by": "harris_gurel_1986",
                "top_links_to": "",
            }
        ]
    ).to_csv(csv, index=False)

    result = check_heuristic_citation_centrality_schema(csv_path=csv)

    assert result.status == "pass"
    assert "top_linked_by/top_links_to" in result.message


def test_check_heuristic_citation_centrality_schema_fails_legacy_citation_columns(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "citation_centrality.csv"
    pd.DataFrame(
        [
            {
                "paper_id": "shleifer_1986",
                "in_degree": 1,
                "out_degree": 0,
                "betweenness": 0.0,
                "eigenvector": 1.0,
                "top_cited_by": "harris_gurel_1986",
                "top_cites": "",
            }
        ]
    ).to_csv(csv, index=False)

    result = check_heuristic_citation_centrality_schema(csv_path=csv)

    assert result.status == "fail"
    assert "legacy citation-language" in result.message
    assert "top_cited_by" in result.details
    assert "verified citations" in result.fix


def test_check_heuristic_citation_centrality_schema_passes_when_generated_file_missing(
    tmp_path: Path,
) -> None:
    """Fresh CI checkouts may not carry ignored generated literature outputs."""
    csv = tmp_path / "citation_centrality.csv"

    result = check_heuristic_citation_centrality_schema(csv_path=csv)

    assert result.status == "pass"
    assert "schema guard will validate" in result.message
    assert not result.fix


def test_check_paper_audit_passes_current_repo() -> None:
    result = check_paper_audit()
    assert result.status == "pass"


# ── PAP discipline + figure-freshness checks ─────────────────────────


def _write_pap_report(
    path: Path,
    rows: list[dict[str, object]],
) -> None:
    """Write a minimal pap_deviation_report.csv with the schema doctor reads."""
    columns = (
        "hid",
        "name_cn",
        "classification",
        "baseline_verdict",
        "current_verdict",
        "notes",
    )
    df = pd.DataFrame(rows, columns=list(columns))
    df.to_csv(path, index=False)


def test_check_pap_deviation_no_flips_passes_when_all_unchanged(
    tmp_path: Path,
) -> None:
    report = tmp_path / "pap_deviation_report.csv"
    _write_pap_report(
        report,
        [
            {
                "hid": f"H{i}",
                "name_cn": f"假说{i}",
                "classification": "unchanged",
                "baseline_verdict": "支持",
                "current_verdict": "支持",
                "notes": "",
            }
            for i in range(1, 8)
        ],
    )
    result = check_pap_deviation_no_flips(
        report_path=report,
        verdicts_csv_path=tmp_path / "missing_verdicts.csv",
        snapshots_dir=tmp_path / "missing_snapshots",
    )
    assert result.status == "pass"
    assert "All 7 hypothesis verdict(s) are unchanged" in result.message


def test_check_pap_deviation_no_flips_fails_on_flip(tmp_path: Path) -> None:
    report = tmp_path / "pap_deviation_report.csv"
    rows = [
        {
            "hid": f"H{i}",
            "name_cn": f"假说{i}",
            "classification": "unchanged",
            "baseline_verdict": "支持",
            "current_verdict": "支持",
            "notes": "",
        }
        for i in range(1, 8)
    ]
    rows[2] = {
        "hid": "H3",
        "name_cn": "散户 vs 机构结构",
        "classification": "flipped",
        "baseline_verdict": "支持",
        "current_verdict": "证据不足",
        "notes": "verdict 支持 → 证据不足",
    }
    _write_pap_report(report, rows)
    # Isolate from the real docs/analysis_parameters.md: an UNDOCUMENTED
    # flip (empty change log) must hard-fail.
    empty_params = tmp_path / "analysis_parameters.md"
    empty_params.write_text("# no change log here\n", encoding="utf-8")
    result = check_pap_deviation_no_flips(
        report_path=report,
        verdicts_csv_path=tmp_path / "missing_verdicts.csv",
        snapshots_dir=tmp_path / "missing_snapshots",
        analysis_params_path=empty_params,
    )
    assert result.status == "fail"
    assert "WITHOUT" in result.message or "without" in result.message.lower()
    assert "analysis_parameters" in result.fix
    assert any("H3" in detail and "支持" in detail for detail in result.details)


def test_check_pap_deviation_no_flips_warns_when_flip_is_documented(
    tmp_path: Path,
) -> None:
    """A flip recorded in docs/analysis_parameters.md downgrades fail→warn.

    The guardrail's remediation is "document any flip before presenting the
    new state"; once the researcher has disclosed the reversal in the
    change log, it's an honest deviation, not a silent one.
    """
    report = tmp_path / "pap_deviation_report.csv"
    rows = [
        {
            "hid": f"H{i}",
            "name_cn": f"假说{i}",
            "classification": "unchanged",
            "baseline_verdict": "支持",
            "current_verdict": "支持",
            "notes": "",
        }
        for i in range(1, 8)
    ]
    rows[4] = {
        "hid": "H5",
        "name_cn": "涨跌停限制",
        "classification": "flipped",
        "baseline_verdict": "支持",
        "current_verdict": "证据不足",
        "notes": "verdict 支持 → 证据不足",
    }
    _write_pap_report(report, rows)
    documented_params = tmp_path / "analysis_parameters.md"
    documented_params.write_text(
        "| 2026-05-29 | Tushare 刷新 | H5 由“支持”翻为“证据不足” | … |\n",
        encoding="utf-8",
    )
    result = check_pap_deviation_no_flips(
        report_path=report,
        verdicts_csv_path=tmp_path / "missing_verdicts.csv",
        snapshots_dir=tmp_path / "missing_snapshots",
        analysis_params_path=documented_params,
    )
    assert result.status == "warn"
    assert "documented" in result.message
    assert any("H5" in detail for detail in result.details)


def test_check_pap_deviation_no_flips_warns_on_drift(tmp_path: Path) -> None:
    report = tmp_path / "pap_deviation_report.csv"
    rows = [
        {
            "hid": "H1",
            "name_cn": "信息泄露",
            "classification": "tightened",
            "baseline_verdict": "证据不足",
            "current_verdict": "证据不足",
            "notes": "confidence 低 → 中",
        },
        {
            "hid": "H2",
            "name_cn": "AUM",
            "classification": "weakened",
            "baseline_verdict": "部分支持",
            "current_verdict": "部分支持",
            "notes": "confidence 高 → 中",
        },
    ]
    _write_pap_report(report, rows)
    result = check_pap_deviation_no_flips(
        report_path=report,
        verdicts_csv_path=tmp_path / "missing_verdicts.csv",
        snapshots_dir=tmp_path / "missing_snapshots",
    )
    assert result.status == "warn"
    assert "tightened/weakened" in result.message
    assert "make verdicts && make paper" in result.fix
    assert any("H1" in detail for detail in result.details)
    assert any("H2" in detail for detail in result.details)


def test_check_pap_deviation_no_flips_regenerates_via_pap_diff(
    tmp_path: Path,
) -> None:
    """If the report CSV is missing, doctor should call pap_diff in-process."""
    snapshots_dir = tmp_path / "snapshots"
    snapshots_dir.mkdir()
    baseline = snapshots_dir / "pre-registration-2026-05-03.csv"
    pd.DataFrame(
        [
            {
                "hid": "H1",
                "name_cn": "信息泄露",
                "verdict": "证据不足",
                "confidence": "中",
                "evidence_tier": "core",
                "n_obs": 436,
                "key_label": "bootstrap p",
                "key_value": 0.87,
                "p_value": 0.87,
            }
        ]
    ).to_csv(baseline, index=False)
    current = tmp_path / "verdicts.csv"
    pd.DataFrame(
        [
            {
                "hid": "H1",
                "name_cn": "信息泄露",
                "verdict": "证据不足",
                "confidence": "中",
                "evidence_tier": "core",
                "n_obs": 436,
                "key_label": "bootstrap p",
                "key_value": 0.87,
                "p_value": 0.87,
            }
        ]
    ).to_csv(current, index=False)
    report = tmp_path / "pap_deviation_report.csv"
    assert not report.exists()
    result = check_pap_deviation_no_flips(
        report_path=report,
        verdicts_csv_path=current,
        snapshots_dir=snapshots_dir,
    )
    assert report.exists(), "doctor should have regenerated the deviation report"
    assert result.status == "pass"


def test_check_pap_deviation_no_flips_warns_when_baseline_missing(
    tmp_path: Path,
) -> None:
    result = check_pap_deviation_no_flips(
        report_path=tmp_path / "missing_report.csv",
        verdicts_csv_path=tmp_path / "missing_verdicts.csv",
        snapshots_dir=tmp_path / "missing_snapshots",
    )
    assert result.status == "warn"
    assert "deviation report not found" in result.message


def test_check_pap_snapshot_freshness_passes_when_recent(tmp_path: Path) -> None:
    snapshots = tmp_path / "snapshots"
    snapshots.mkdir()
    (snapshots / "pre-registration-2026-05-10.csv").write_text("hid\nH1\n")
    result = check_pap_snapshot_freshness(
        snapshots_dir=snapshots,
        stale_days=90,
        today=_dt.date(2026, 5, 16),
    )
    assert result.status == "pass"
    assert "pre-registration-2026-05-10" in result.message


def test_check_pap_snapshot_freshness_warns_when_stale(tmp_path: Path) -> None:
    snapshots = tmp_path / "snapshots"
    snapshots.mkdir()
    # 100 days before reference date
    (snapshots / "pre-registration-2026-02-05.csv").write_text("hid\nH1\n")
    result = check_pap_snapshot_freshness(
        snapshots_dir=snapshots,
        stale_days=90,
        today=_dt.date(2026, 5, 16),
    )
    assert result.status == "warn"
    assert "100 days old" in result.message
    assert "quarterly" in result.message


def test_check_pap_snapshot_freshness_fails_when_missing(tmp_path: Path) -> None:
    snapshots = tmp_path / "snapshots"
    snapshots.mkdir()
    result = check_pap_snapshot_freshness(
        snapshots_dir=snapshots,
        stale_days=90,
        today=_dt.date(2026, 5, 16),
    )
    assert result.status == "fail"
    assert "No verdict baseline snapshots" in result.message


def test_check_pap_snapshot_freshness_fails_when_dir_missing(tmp_path: Path) -> None:
    result = check_pap_snapshot_freshness(
        snapshots_dir=tmp_path / "no-such-snapshots",
        stale_days=90,
        today=_dt.date(2026, 5, 16),
    )
    assert result.status == "fail"
    assert "snapshots directory missing" in result.message


def test_check_pap_snapshot_freshness_picks_newest_by_date(tmp_path: Path) -> None:
    """Multiple snapshots: doctor should pick the lexicographically last one."""
    snapshots = tmp_path / "snapshots"
    snapshots.mkdir()
    (snapshots / "pre-registration-2026-02-05.csv").write_text("hid\nH1\n")
    (snapshots / "pre-registration-2026-05-10.csv").write_text("hid\nH1\n")
    result = check_pap_snapshot_freshness(
        snapshots_dir=snapshots,
        stale_days=90,
        today=_dt.date(2026, 5, 16),
    )
    assert result.status == "pass"
    assert "pre-registration-2026-05-10" in result.message


def _touch_with_mtime(path: Path, *, mtime: float) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"")
    os.utime(path, (mtime, mtime))


def test_checkout_timestamp_order_does_not_establish_artifact_freshness(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def git(*args: str) -> None:
        subprocess.run(["git", *args], cwd=tmp_path, check=True, capture_output=True)

    csv, png = tmp_path / "source.csv", tmp_path / "figure.png"
    csv.write_text("original\n")
    png.write_bytes(b"fixture")
    git("init", "--quiet")
    git("add", "--", csv.name, png.name)
    git("-c", "user.name=Test", "-c", "user.email=test@example.test", "commit", "-m", "Fixture")
    os.utime(png, (1_700_000_100, 1_700_000_100))
    os.utime(csv, (1_700_000_200, 1_700_000_200))
    assert _is_clean_checkout(png, csv, root=tmp_path)
    monkeypatch.setattr(_paper, "_is_clean_checkout", lambda *paths: _is_clean_checkout(*paths, root=tmp_path))
    optional_csv = tmp_path / "local_optional.csv"
    _touch_with_mtime(optional_csv, mtime=1_700_000_300.0)
    assert _paper._newer_local_inputs(png, csv, optional_csv) == [optional_csv]
    csv.write_text("changed\n")
    assert _paper._newer_local_inputs(png, csv, optional_csv) == [csv, optional_csv]


def test_check_hs300_rdd_forest_artifact_passes_when_fresh(tmp_path: Path) -> None:
    csv = tmp_path / "rdd_robustness.csv"
    png = tmp_path / "hs300_rdd_robustness_forest.png"
    pdf = tmp_path / "hs300_rdd_robustness_forest.pdf"
    _touch_with_mtime(csv, mtime=1_700_000_000.0)
    _touch_with_mtime(png, mtime=1_700_000_100.0)
    _touch_with_mtime(pdf, mtime=1_700_000_100.0)
    result = check_hs300_rdd_forest_artifact(
        png_path=png,
        pdf_path=pdf,
        robustness_csv_path=csv,
    )
    assert result.status == "pass"
    assert "fresher than" in result.message


def test_check_hs300_rdd_forest_artifact_warns_when_stale(tmp_path: Path) -> None:
    csv = tmp_path / "rdd_robustness.csv"
    png = tmp_path / "hs300_rdd_robustness_forest.png"
    pdf = tmp_path / "hs300_rdd_robustness_forest.pdf"
    _touch_with_mtime(csv, mtime=1_700_000_200.0)
    _touch_with_mtime(png, mtime=1_700_000_100.0)  # older than csv
    _touch_with_mtime(pdf, mtime=1_700_000_100.0)
    result = check_hs300_rdd_forest_artifact(
        png_path=png,
        pdf_path=pdf,
        robustness_csv_path=csv,
    )
    assert result.status == "warn"
    assert "make figures-tables" in result.fix
    assert any("mtime older" in d for d in result.details)


def test_check_hs300_rdd_forest_artifact_warns_when_missing(tmp_path: Path) -> None:
    csv = tmp_path / "rdd_robustness.csv"
    _touch_with_mtime(csv, mtime=1_700_000_000.0)
    result = check_hs300_rdd_forest_artifact(
        png_path=tmp_path / "missing_forest.png",
        pdf_path=tmp_path / "missing_forest.pdf",
        robustness_csv_path=csv,
    )
    assert result.status == "warn"
    assert "missing" in result.message
    assert "make figures-tables" in result.fix


def test_check_cma_verdicts_forest_artifact_passes_when_fresh(tmp_path: Path) -> None:
    csv = tmp_path / "cma_hypothesis_verdicts.csv"
    png = tmp_path / "cma_verdicts_forest.png"
    pdf = tmp_path / "cma_verdicts_forest.pdf"
    _touch_with_mtime(csv, mtime=1_700_000_000.0)
    _touch_with_mtime(png, mtime=1_700_000_100.0)
    _touch_with_mtime(pdf, mtime=1_700_000_100.0)
    result = check_cma_verdicts_forest_artifact(
        png_path=png,
        pdf_path=pdf,
        verdicts_csv_path=csv,
    )
    assert result.status == "pass"


def test_check_cma_verdicts_forest_artifact_warns_when_stale(tmp_path: Path) -> None:
    csv = tmp_path / "cma_hypothesis_verdicts.csv"
    png = tmp_path / "cma_verdicts_forest.png"
    pdf = tmp_path / "cma_verdicts_forest.pdf"
    _touch_with_mtime(csv, mtime=1_700_000_200.0)
    _touch_with_mtime(png, mtime=1_700_000_100.0)  # stale
    _touch_with_mtime(pdf, mtime=1_700_000_100.0)
    result = check_cma_verdicts_forest_artifact(
        png_path=png,
        pdf_path=pdf,
        verdicts_csv_path=csv,
    )
    assert result.status == "warn"
    assert "overdue" in result.message
    assert "make figures-tables" in result.fix


def test_check_cma_verdicts_forest_artifact_warns_when_missing(tmp_path: Path) -> None:
    csv = tmp_path / "cma_hypothesis_verdicts.csv"
    _touch_with_mtime(csv, mtime=1_700_000_000.0)
    result = check_cma_verdicts_forest_artifact(
        png_path=tmp_path / "missing_cma.png",
        pdf_path=tmp_path / "missing_cma.pdf",
        verdicts_csv_path=csv,
    )
    assert result.status == "warn"
    assert "missing" in result.message


def test_check_citation_graph_artifact_allows_missing_generated_artifacts_in_ci(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Gitignored literature figures may be absent in a fresh CI checkout."""
    monkeypatch.setenv("CI", "true")
    result = check_citation_graph_artifact(
        png_path=doctor_module.ROOT
        / "results"
        / "literature"
        / "missing_citation_network_for_ci.png",
        pdf_path=doctor_module.ROOT
        / "results"
        / "literature"
        / "missing_citation_network_for_ci.pdf",
        centrality_csv_path=doctor_module.DEFAULT_CITATION_CENTRALITY_CSV,
    )
    assert result.status == "pass"
    assert "generated/gitignored" in result.message


def test_check_verdict_timeline_artifact_allows_missing_generated_artifacts_in_ci(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Gitignored verdict-timeline figures may be absent in a fresh CI checkout."""
    monkeypatch.setenv("CI", "true")
    result = check_verdict_timeline_artifact(
        png_path=doctor_module.ROOT
        / "results"
        / "figures"
        / "missing_verdict_timeline_for_ci.png",
        pdf_path=doctor_module.ROOT
        / "results"
        / "figures"
        / "missing_verdict_timeline_for_ci.pdf",
        source_csv_path=doctor_module.DEFAULT_VERDICT_TIMELINE_SOURCE_CSV,
    )
    assert result.status == "pass"
    assert "generated/gitignored" in result.message


def test_check_citation_graph_artifact_still_warns_when_missing_outside_ci(
    tmp_path: Path,
) -> None:
    csv = tmp_path / "citation_centrality.csv"
    _touch_with_mtime(csv, mtime=1_700_000_000.0)
    result = check_citation_graph_artifact(
        png_path=tmp_path / "missing_citation_network.png",
        pdf_path=tmp_path / "missing_citation_network.pdf",
        centrality_csv_path=csv,
    )
    assert result.status == "warn"
    assert "missing" in result.message


def test_check_public_summary_freshness_passes_when_fresh(tmp_path: Path) -> None:
    summary = tmp_path / "index_research_summary.json"
    verdicts = tmp_path / "cma_hypothesis_verdicts.csv"
    pap = tmp_path / "pap_deviation_report.csv"
    rdd = tmp_path / "rdd_robustness.csv"
    _touch_with_mtime(verdicts, mtime=1_700_000_000.0)
    _touch_with_mtime(pap, mtime=1_700_000_000.0)
    _touch_with_mtime(rdd, mtime=1_700_000_000.0)
    _touch_with_mtime(summary, mtime=1_700_000_100.0)
    result = check_public_summary_freshness(
        summary_path=summary,
        verdicts_csv_path=verdicts,
        pap_csv_path=pap,
        rdd_csv_path=rdd,
    )
    assert result.status == "pass"
    assert "No newer local inputs" in result.message


def test_check_public_summary_freshness_warns_when_stale(tmp_path: Path) -> None:
    summary = tmp_path / "index_research_summary.json"
    verdicts = tmp_path / "cma_hypothesis_verdicts.csv"
    _touch_with_mtime(verdicts, mtime=1_700_000_200.0)  # newer than summary
    _touch_with_mtime(summary, mtime=1_700_000_100.0)
    result = check_public_summary_freshness(
        summary_path=summary,
        verdicts_csv_path=verdicts,
        pap_csv_path=tmp_path / "missing_pap.csv",
        rdd_csv_path=tmp_path / "missing_rdd.csv",
    )
    assert result.status == "warn"
    assert "overdue" in result.message
    assert "index-inclusion-export-public-summary" in result.fix


def test_check_public_summary_freshness_warns_when_missing(tmp_path: Path) -> None:
    verdicts = tmp_path / "cma_hypothesis_verdicts.csv"
    _touch_with_mtime(verdicts, mtime=1_700_000_000.0)
    result = check_public_summary_freshness(
        summary_path=tmp_path / "missing_summary.json",
        verdicts_csv_path=verdicts,
        pap_csv_path=tmp_path / "missing_pap.csv",
        rdd_csv_path=tmp_path / "missing_rdd.csv",
    )
    assert result.status == "warn"
    assert "missing" in result.message
    assert "index-inclusion-export-public-summary" in result.fix


def test_check_paper_skeleton_freshness_allows_missing_generated_file_in_ci(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CI", "true")

    missing_skeleton = doctor_module.ROOT / "paper" / "missing_skeleton_for_ci.md"
    assert not missing_skeleton.exists()

    result = check_paper_skeleton_freshness(
        skeleton_path=missing_skeleton,
        verdicts_csv_path=doctor_module.DEFAULT_VERDICTS_CSV,
    )

    assert result.status == "pass"
    assert "missing in CI" in result.message


# ── orchestration ────────────────────────────────────────────────────


def test_run_all_checks_returns_one_result_per_check() -> None:
    results = run_all_checks()
    assert len(results) >= 5
    for r in results:
        assert isinstance(r, CheckResult)
        assert r.status in ("pass", "warn", "fail")
        assert r.name and r.message


def test_run_all_checks_swallows_check_exceptions() -> None:
    def _exploding():
        raise RuntimeError("synthetic explosion")

    results = run_all_checks(checks=[_exploding])
    assert len(results) == 1
    assert results[0].status == "fail"
    assert "synthetic explosion" in results[0].message


def test_render_results_includes_glyphs_and_summary_line() -> None:
    results = [
        CheckResult(name="alpha", status="pass", message="ok"),
        CheckResult(name="beta", status="warn", message="hmm", fix="do X"),
        CheckResult(
            name="gamma", status="fail", message="bad",
            fix="run Y", details=("d1", "d2"),
        ),
    ]
    text = render_results(results, color=False)
    assert "alpha" in text and "beta" in text and "gamma" in text
    assert "1 pass · 1 warn · 1 fail" in text
    assert "do X" in text
    assert "run Y" in text
    assert "d1" in text and "d2" in text


def test_render_results_no_color_suppresses_ansi() -> None:
    text = render_results(
        [CheckResult(name="x", status="pass", message="ok")], color=False,
    )
    assert "\033[" not in text


def test_render_results_color_includes_ansi() -> None:
    text = render_results(
        [CheckResult(name="x", status="pass", message="ok")], color=True,
    )
    assert "\033[" in text


def test_render_results_json_returns_machine_readable_payload() -> None:
    text = render_results_json(
        [
            CheckResult(name="alpha", status="pass", message="ok"),
            CheckResult(
                name="beta",
                status="warn",
                message="hmm",
                fix="do X",
                details=("d1", "d2"),
            ),
        ]
    )
    payload = json.loads(text)
    assert payload["summary"] == {"pass": 1, "warn": 1, "fail": 0, "total": 2}
    assert payload["checks"][1]["name"] == "beta"
    assert payload["checks"][1]["details"] == ["d1", "d2"]


def test_doctor_exit_code_defaults_to_fail_count_only() -> None:
    results = [
        CheckResult(name="alpha", status="warn", message="research gap"),
        CheckResult(name="beta", status="pass", message="ok"),
    ]
    assert doctor_exit_code(results) == 0
    assert doctor_exit_code(results, fail_on_warn=True) == 1


def test_doctor_exit_code_counts_failures_and_strict_warnings() -> None:
    results = [
        CheckResult(name="alpha", status="fail", message="broken"),
        CheckResult(name="beta", status="warn", message="research gap"),
    ]
    assert doctor_exit_code(results) == 1
    assert doctor_exit_code(results, fail_on_warn=True) == 2


def test_makefile_quality_and_ci_targets_keep_doctor_strict() -> None:
    """Local quality gates should fail on doctor warnings, not just failures."""
    makefile = (Path(__file__).resolve().parents[1] / "Makefile").read_text()

    assert re.search(r"^quality:.*\bdoctor-strict\b", makefile, flags=re.MULTILINE)
    assert re.search(r"^ci:.*\bdoctor-strict\b", makefile, flags=re.MULTILINE)
    assert "doctor-strict: ## Run project health checks with --fail-on-warn" in makefile
    assert "python3 -m index_inclusion_research.doctor --fail-on-warn" in makefile


def test_makefile_paper_targets_run_claim_audit_in_strict_mode() -> None:
    """Paper bundle/export shortcuts must keep the stricter claim-audit contract."""
    makefile = (Path(__file__).resolve().parents[1] / "Makefile").read_text()

    assert "python3 -m index_inclusion_research.paper_audit --fail-on-warn" in makefile
    assert "paper-audit: ## Audit paper claims" in makefile


# ── CLI ──────────────────────────────────────────────────────────────


def test_main_returns_zero_when_all_checks_pass(capsys) -> None:
    rc = main(["--no-color"])
    captured = capsys.readouterr().out
    assert "doctor" in captured
    # Warnings are allowed for known research data gaps; only failures are non-zero.
    assert rc == 0


def test_main_can_emit_json(capsys, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        doctor_module,
        "run_all_checks",
        lambda: [CheckResult(name="alpha", status="pass", message="ok")],
    )
    rc = doctor_module.main(["--format", "json"])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert payload["summary"]["pass"] == 1
    assert payload["checks"][0]["name"] == "alpha"


def test_main_fail_on_warn_returns_nonzero_for_warnings(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        doctor_module,
        "run_all_checks",
        lambda: [CheckResult(name="alpha", status="warn", message="research gap")],
    )
    rc = doctor_module.main(["--no-color", "--fail-on-warn"])
    assert rc == 1
    assert "research gap" in capsys.readouterr().out
