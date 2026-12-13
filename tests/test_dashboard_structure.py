from __future__ import annotations

import os
import re
import sys
from dataclasses import replace
from pathlib import Path

import pandas as pd
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import index_inclusion_research.dashboard.app as dashboard
from index_inclusion_research.dashboard import content as dashboard_content
from index_inclusion_research.literature_catalog import get_literature_paper
from index_inclusion_research.literature_dashboard import parse_dashboard_args


def _reset_refresh_state() -> None:
    with dashboard.REFRESH_LOCK:
        dashboard.REFRESH_STATE.update(
            {
                "status": "idle",
                "message": "页面已就绪，刷新完成后会自动同步本次更新。",
                "scope_label": "全部材料",
                "scope_key": "all",
                "started_at": "",
                "finished_at": "",
                "started_ts": 0.0,
                "finished_ts": 0.0,
                "error": "",
                "snapshot_label": "",
                "snapshot_copy": "",
                "snapshot_source_path": "",
                "snapshot_source_count": 0,
                "contract_status_label": "",
                "contract_status_copy": "",
                "artifact_summary_label": "",
                "artifact_summary_copy": "",
                "updated_artifacts": [],
                "baseline_artifact_mtimes": {},
            }
        )


def test_evidence_api_does_not_leak_absolute_project_root() -> None:
    client = dashboard.app.test_client()
    response = client.get("/api/evidence/H6_weight_change")

    assert response.status_code == 200
    body = response.get_data(as_text=True)
    assert "matched_weight_events" in body
    assert '"root"' not in body
    assert str(ROOT) not in body
    assert "/Users/" not in body


def test_dashboard_uses_three_track_entrypoints() -> None:
    assert set(dashboard.ANALYSES) == {
        "price_pressure_track",
        "demand_curve_track",
        "identification_china_track",
    }


def test_dashboard_does_not_expose_legacy_third_paper_copy() -> None:
    identification = dashboard.ANALYSES["identification_china_track"]
    assert identification["title"] == "制度识别与中国市场证据"
    assert "第三篇" not in identification["description_zh"]

    saved = dashboard.runtime.load_identification_china_saved_result()
    assert saved["id"] == "identification_china_track"
    assert "第三篇论文结果包" not in saved["summary_text"]


def test_dashboard_reads_live_rdd_status_and_exposes_outputs_consistently() -> None:
    status = dashboard.runtime.load_rdd_status()
    saved = dashboard.runtime.load_identification_china_saved_result()
    labels = [label for label, _ in saved["rendered_tables"]]
    if status["mode"] in {"real", "reconstructed"}:
        assert any(label.startswith("断点回归：") for label in labels)
        assert any("hs300_rdd" in figure["path"] for figure in saved["figure_paths"])
    else:
        assert all(not label.startswith("断点回归：") for label in labels)
        assert all(
            "hs300_rdd" not in figure["path"] for figure in saved["figure_paths"]
        )


def test_identification_summary_copy_stays_consistent_with_live_rdd_state() -> None:
    status = dashboard.runtime.load_rdd_status()
    saved = dashboard.runtime.load_identification_china_saved_result()

    if status["mode"] in {"real", "reconstructed"}:
        assert (
            "当前项目还没有纳入真实 RD 所需的候选样本排名 running variable。"
            not in saved["summary_text"]
        )
        assert f"证据状态：`{status['evidence_status']}`" in saved["summary_text"]


def test_exported_identification_scope_matches_live_rdd_status() -> None:
    status = dashboard.runtime.load_rdd_status()
    identification_scope = pd.read_csv(
        ROOT / "results" / "real_tables" / "identification_scope.csv"
    )
    rdd_row = identification_scope.loc[
        identification_scope["分析层"] == "中国 RDD 扩展"
    ].iloc[0]

    assert "证据等级" in identification_scope.columns
    assert "来源摘要" in identification_scope.columns
    assert identification_scope["来源摘要"].notna().all()
    assert rdd_row["证据状态"] == status["evidence_status"]
    assert rdd_row["证据等级"] == status["evidence_tier"]


def test_results_manifest_matches_live_rdd_status() -> None:
    contract = dashboard.runtime.load_rdd_contract_check()

    assert contract["manifest_exists"] is True
    assert contract["manifest_profile"] == "real"
    assert contract["matches"] is True
    assert contract["mismatched_fields"] == []


def test_literature_result_package_summaries_use_repo_relative_paths() -> None:
    summary_paths = [
        ROOT / "results" / "literature" / "harris_gurel" / "summary.md",
        ROOT / "results" / "literature" / "shleifer" / "summary.md",
        ROOT / "results" / "literature" / "hs300_style" / "summary.md",
    ]

    for path in summary_paths:
        assert str(ROOT) not in path.read_text(encoding="utf-8")


def test_dashboard_exposes_framework_page() -> None:
    assert dashboard.FRAMEWORK_CARD["title"] == "文献框架"
    framework = dashboard.runtime.load_literature_framework_result()
    assert framework["id"] == "paper_framework"
    assert "五大阵营" in framework["summary_text"]
    assert framework["summary_cards"]
    assert any(label == "五大阵营概览" for label, _ in framework["rendered_tables"])


def test_dashboard_exposes_supplement_page() -> None:
    assert dashboard.SUPPLEMENT_CARD["title"] == "机制与执行补充"
    supplement = dashboard.runtime.load_supplement_result()
    assert supplement["id"] == "project_supplement"
    assert "投研汇报" in supplement["summary_text"]
    assert any(label == "事件时钟" for label, _ in supplement["rendered_tables"])


def test_dashboard_cli_parser_accepts_host_and_port() -> None:
    args = parse_dashboard_args(["--host", "0.0.0.0", "--port", "5010"])
    assert args.host == "0.0.0.0"
    assert args.port == 5010


def test_dashboard_exposes_review_and_library_deep_cards() -> None:
    review = dashboard.runtime.load_literature_review_result()
    library = dashboard.runtime.load_literature_library_result()
    assert review["summary_cards"]
    assert library["summary_cards"]


def test_home_dashboard_renders_single_frontend_sections() -> None:
    client = dashboard.app.test_client()
    response = client.get("/")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    status = dashboard.runtime.load_rdd_status()
    # Structural smoke for hero / tracks / mechanism sections — assert on
    # core noun phrases instead of full sentences so copy edits don't
    # routinely break this test.
    assert "16 篇文献" in html
    assert "效应被重估" in html
    assert "三条主线" in html
    assert "研究链" in html
    assert "交易机制" in html
    assert "展示版" in html
    assert "支撑文献" in html
    assert "查阅文献速读" in html
    assert "识别对象" in html
    assert "挑战的假设" in html
    assert "争论推进" in html
    assert "最近结果" in html
    assert "状态总览" in html
    assert "最近结果概览" in html
    assert "更新明细" in html
    # Route B: the RDD ladder is labelled DATA PROVENANCE, not identification
    # strength, and carries a non-identification disclaimer.
    assert "数据来源层级" in html
    assert "未通过识别" in html
    assert "状态一致性" in html
    assert "结果状态已同步" in html
    assert dashboard.runtime.load_rdd_status()["evidence_status"] in html
    assert dashboard.runtime.load_rdd_status()["source_label"] in html
    assert "结构化结果状态" in html
    assert "results/real_tables/results_manifest.csv" not in html
    assert 'width="1600"' not in html
    assert 'height="1000"' not in html
    assert 'width="2684"' in html
    assert 'height="1056"' in html
    assert "中国 RDD" in html
    assert (
        f"L{3 if status['mode'] == 'real' else 2 if status['mode'] == 'reconstructed' else 1 if status['mode'] == 'demo' else 0}"
        in html
    )
    assert "built-in method copy of dict object" not in html


def test_verdict_redirect_route_lands_on_dashboard_anchor() -> None:
    """/verdict/<hid> for a valid hid should 302-redirect to the
    home-page verdict-card anchor."""
    client = dashboard.app.test_client()
    response = client.get("/verdict/H1", follow_redirects=False)
    assert response.status_code == 302
    assert response.headers["Location"].endswith("#hypothesis-H1")
    assert "/?mode=full" in response.headers["Location"]


def test_verdict_redirect_route_returns_404_for_unknown_hid() -> None:
    client = dashboard.app.test_client()
    response = client.get("/verdict/H99", follow_redirects=False)
    assert response.status_code == 404


def test_home_dashboard_full_mode_renders_verdict_card_anchor_ids() -> None:
    """Each verdict card should carry id="hypothesis-{hid}" so the
    /verdict/<hid> redirect lands on the right card."""
    client = dashboard.app.test_client()
    response = client.get("/?mode=full")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    for hid in ("H1", "H2", "H3", "H4", "H5", "H6", "H7"):
        assert f'id="hypothesis-{hid}"' in html


def test_home_dashboard_full_mode_marks_cma_evidence_tiers() -> None:
    client = dashboard.app.test_client()
    response = client.get("/?mode=full")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert 'data-filter-tier="core"' in html
    assert 'data-filter-tier="supplementary"' in html
    assert "正文可引用" in html
    assert "附录/探索性" in html
    assert html.count('data-evidence-tier="core"') >= 6
    assert html.count('data-evidence-tier="supplementary"') >= 8
    # H2 promoted from supplementary to core after CN ETF-TNA proxy
    # (data/raw/cn_passive_aum_proxy.csv) crosses the combined-n floor
    # of 15 (US rolling 12 + CN rolling 5 = 17). See
    # EVIDENCE_TIER_PROMOTION_FLOOR in
    # analysis/cross_market_asymmetry/verdicts/_core.py.
    for hid in ("H1", "H2", "H5", "H7"):
        marker = f'id="hypothesis-{hid}"'
        card_start = html.index(marker)
        card_end = html.index("</article>", card_start)
        assert 'data-evidence-tier="core"' in html[card_start:card_end]
        assert "正文可引用" in html[card_start:card_end]
    for hid in ("H3", "H4", "H6"):
        marker = f'id="hypothesis-{hid}"'
        card_start = html.index(marker)
        card_end = html.index("</article>", card_start)
        assert 'data-evidence-tier="supplementary"' in html[card_start:card_end]
        assert "附录/探索性" in html[card_start:card_end]


def test_home_dashboard_full_mode_renders_cma_power_and_robustness_additions() -> None:
    client = dashboard.app.test_client()
    response = client.get("/?mode=full#cross_market_asymmetry")
    assert response.status_code == 200
    html = response.get_data(as_text=True)

    assert "假说后验统计功效" in html
    assert "post-hoc 功效计算" in html
    assert "在观测效应下的功效" in html
    assert "CMA 裁决稳健性" in html
    assert "cma_verdicts_forest.png" in html
    assert "cma_verdicts_sensitivity.png" in html
    assert "cma_verdicts_ar_engine.png" in html
    assert "cma_verdicts_2d_robustness.png" in html


def test_home_dashboard_supports_full_mode() -> None:
    client = dashboard.app.test_client()
    response = client.get("/?mode=full")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "完整材料" in html
    assert "稳健性检查" in html
    assert 'aria-current="page"' in html
    assert ">完整材料</a>" in html
    assert "data-mode-link" in html


def test_home_dashboard_explains_method_terms_and_status_semantics() -> None:
    response = dashboard.app.test_client().get("/?mode=full")
    assert response.status_code == 200
    soup = BeautifulSoup(response.get_data(as_text=True), "html.parser")

    glossary = soup.select_one("section.method-glossary")
    assert glossary is not None
    assert glossary["aria-label"] == "术语速览"
    glossary_text = glossary.get_text(" ", strip=True)
    for term in ["RDD", "CAR", "ADV", "bootstrap", "Yahoo Finance"]:
        assert term in glossary_text
    assert "断点回归" in glossary_text
    assert "累计异常收益" in glossary_text
    assert "日均成交额" in glossary_text
    assert "自举法" in glossary_text
    assert "公开价格与成交量数据源" in glossary_text

    semantics = soup.select_one(".cma-verdict-semantics")
    assert semantics is not None
    semantics_text = semantics.get_text(" ", strip=True)
    assert "状态语义" in semantics_text
    assert "支持 / 部分支持 / 证据不足" in semantics_text
    assert "通过仅用于数据检查" in semantics_text
    assert "假说都通过" not in glossary_text + semantics_text


def test_home_dashboard_uses_short_mobile_hero_and_light_anchor_menu() -> None:
    response = dashboard.app.test_client().get("/?mode=demo")
    assert response.status_code == 200
    soup = BeautifulSoup(response.get_data(as_text=True), "html.parser")

    mobile_title = soup.select_one(".hero-title-mobile")
    assert mobile_title is not None
    assert mobile_title.get_text(strip=True) == "指数纳入效应研究：证据、机制与边界。"
    assert mobile_title.find("br") is None

    topbar = soup.select_one(".topbar")
    assert topbar is not None
    assert topbar.select_one(".nav-sections") is not None
    mobile_shortcuts = topbar.select_one(".nav-shortcuts.mobile-only")
    assert mobile_shortcuts is not None
    current_label = mobile_shortcuts.select_one("[data-waypoint-top-label]")
    assert current_label is not None
    assert current_label.get_text(strip=True) == "总览"
    menu_button = mobile_shortcuts.select_one("[data-waypoint-menu-toggle]")
    assert menu_button is not None
    assert menu_button.get("aria-controls") == "chapter-drawer"
    assert menu_button.get_text(strip=True) == "目录"


def test_home_dashboard_demo_mode_collapses_secondary_material_and_marks_lazy_media() -> (
    None
):
    client = dashboard.app.test_client()
    response = client.get("/?mode=demo")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert 'href="/static/dashboard.css?v=' in html
    assert 'src="/static/dashboard.js?v=' in html
    assert 'type="module"' in html
    assert 'data-refresh-status-url="/refresh/status"' in html
    assert "data-refresh-form" in html
    assert "data-refresh-panel" in html
    assert "data-refresh-state-label" in html
    assert "data-refresh-scope-label" in html
    assert "data-refresh-artifact-list" in html
    assert "只刷新本主线" not in html
    assert "单模块结果更新后" not in html
    assert 'data-details-key="demo-design-detail-figures"' in html
    assert 'data-details-key="demo-framework-detail-tables"' in html
    assert "data-details-toggle" in html
    assert "data-waypoint-dock" in html
    assert "data-waypoint-menu" in html
    assert "data-waypoint-menu-toggle" in html
    assert "data-reading-progress" in html
    assert "data-waypoint-menu-link" in html
    assert 'data-waypoint-kind="track"' in html
    assert 'data-waypoint-parent="主线结果"' in html
    assert "data-waypoint-next" in html
    assert "data-waypoint-top" in html
    assert "waypoint-next-action" in html
    assert "waypoint-secondary-action" in html
    assert "样本设计补充明细" in html
    assert "展开文献" in html
    assert 'loading="lazy"' in html
    assert 'fetchpriority="high"' in html


def test_dashboard_static_assets_are_served() -> None:
    client = dashboard.app.test_client()

    css_response = client.get("/static/dashboard.css")
    assert css_response.status_code == 200
    css = css_response.get_data(as_text=True)
    assert ".topbar" in css
    assert ".track-surface-meta" in css
    assert ".waypoint-dock" in css
    assert ".chapter-drawer" in css
    assert ".reading-progress" in css
    assert "#tracks" in css
    assert "scroll-margin-top: 84px;" in css
    assert "text-wrap: balance;" in css
    assert "grid-template-columns: minmax(0, 0.98fr) minmax(360px, 1.02fr);" in css
    assert "#tracks > .section-head .section-side {" in css
    assert "#tracks > .section-head + .track {" in css
    assert "#tracks > .section-head + .track .track-meta {" in css
    assert "#tracks > .section-head + .track .track-takeaway {" in css
    assert "#tracks > .section-head + .track > .insight-strip .insight-card {" in css
    assert (
        "#tracks > .section-head + .track .track-surface-visual .figure-stack {" in css
    )
    assert "#tracks > .section-head + .track .thumb img {" in css
    assert ".track-surface-meta {\n        position: static;" in css
    assert "#design .details-panel summary {" in css
    assert "#design .details-panel .details-copy {" in css
    assert "#design .details-panel + .result-group {" in css
    assert "#design .details-panel .details-toggle {" in css
    assert ".method-glossary {" in css
    assert ".method-glossary-grid {" in css
    assert ".cma-verdict-semantics {" in css
    assert ".cma-detail-table .table-conclusion {" in css
    assert "table.dataframe tbody td:first-child" in css
    assert ".cma-detail-table td:first-child," in css

    js_response = client.get("/static/dashboard.js")
    assert js_response.status_code == 200
    js = js_response.get_data(as_text=True)
    assert 'from "./dashboard/bootstrap.js"' in js
    assert "bootstrapDashboard" in js

    bootstrap_response = client.get("/static/dashboard/bootstrap.js")
    assert bootstrap_response.status_code == 200
    bootstrap_js = bootstrap_response.get_data(as_text=True)
    assert 'from "./context.js"' in bootstrap_js
    assert 'from "./surface.js"' in bootstrap_js
    assert 'from "./navigation.js"' in bootstrap_js
    assert 'from "./refresh.js"' in bootstrap_js
    assert "bootstrapDashboard" in bootstrap_js

    context_response = client.get("/static/dashboard/context.js")
    assert context_response.status_code == 200
    context_js = context_response.get_data(as_text=True)
    assert 'from "./context_groups.js"' in context_js
    assert "createDashboardContext" in context_js

    context_groups_response = client.get("/static/dashboard/context_groups.js")
    assert context_groups_response.status_code == 200
    context_groups_js = context_groups_response.get_data(as_text=True)
    assert "createNavigationContext" in context_groups_js
    assert "createRefreshContext" in context_groups_js
    assert "createSurfaceContext" in context_groups_js
    assert "createRuntimeContext" in context_groups_js

    interactive_charts_response = client.get("/static/dashboard/interactive_charts.js")
    assert interactive_charts_response.status_code == 200
    interactive_charts_js = interactive_charts_response.get_data(as_text=True)
    assert "${ann.car_pct}\\n${ann.stars}" not in interactive_charts_js
    assert "${ann.t.toFixed(2)}\\n${ann.stars}" not in interactive_charts_js
    assert "${ann.car_pct} ${ann.stars}" not in interactive_charts_js

    surface_response = client.get("/static/dashboard/surface.js")
    assert surface_response.status_code == 200
    surface_js = surface_response.get_data(as_text=True)
    assert 'from "./surface_details.js"' in surface_js
    assert 'from "./surface_tables.js"' in surface_js
    assert "createSurfaceController" in surface_js

    surface_details_response = client.get("/static/dashboard/surface_details.js")
    assert surface_details_response.status_code == 200
    surface_details_js = surface_details_response.get_data(as_text=True)
    assert "createDetailsSurface" in surface_details_js
    assert "shouldCarryDetailsState" in surface_details_js

    surface_tables_response = client.get("/static/dashboard/surface_tables.js")
    assert surface_tables_response.status_code == 200
    surface_tables_js = surface_tables_response.get_data(as_text=True)
    assert "createTableSurface" in surface_tables_js
    assert "syncAllTableWraps" in surface_tables_js

    navigation_response = client.get("/static/dashboard/navigation.js")
    assert navigation_response.status_code == 200
    navigation_js = navigation_response.get_data(as_text=True)
    assert 'from "./navigation_helpers.js"' in navigation_js
    assert 'from "./navigation_ui.js"' in navigation_js
    assert "createNavigationController" in navigation_js

    navigation_helpers_response = client.get("/static/dashboard/navigation_helpers.js")
    assert navigation_helpers_response.status_code == 200
    navigation_helpers_js = navigation_helpers_response.get_data(as_text=True)
    assert "collectWaypoints" in navigation_helpers_js
    assert "normalizeHashForAllowedSet" in navigation_helpers_js

    navigation_ui_response = client.get("/static/dashboard/navigation_ui.js")
    assert navigation_ui_response.status_code == 200
    navigation_ui_js = navigation_ui_response.get_data(as_text=True)
    assert "setWaypointMenuOpen" in navigation_ui_js
    assert "updateWaypointDock" in navigation_ui_js

    refresh_response = client.get("/static/dashboard/refresh.js")
    assert refresh_response.status_code == 200
    refresh_js = refresh_response.get_data(as_text=True)
    assert 'from "./refresh_requests.js"' in refresh_js
    assert 'from "./refresh_presenter.js"' in refresh_js
    assert "pollRefreshStatus" in refresh_js

    refresh_requests_response = client.get("/static/dashboard/refresh_requests.js")
    assert refresh_requests_response.status_code == 200
    refresh_requests_js = refresh_requests_response.get_data(as_text=True)
    assert "fetchRefreshStatus" in refresh_requests_js
    assert "postRefreshRequest" in refresh_requests_js

    refresh_presenter_response = client.get("/static/dashboard/refresh_presenter.js")
    assert refresh_presenter_response.status_code == 200
    refresh_presenter_js = refresh_presenter_response.get_data(as_text=True)
    assert "applyRefreshStateToDom" in refresh_presenter_js
    assert "renderRefreshArtifacts" in refresh_presenter_js


def test_dashboard_template_uses_shared_section_and_figure_macros() -> None:
    macros = (ROOT / "src" / "index_inclusion_research" / "web" / "templates" / "_dashboard_macros.html").read_text(
        encoding="utf-8"
    )
    shared_macros = (
        ROOT / "src" / "index_inclusion_research" / "web" / "templates" / "_dashboard_shared_macros.html"
    ).read_text(encoding="utf-8")
    overview_macros = (
        ROOT / "src" / "index_inclusion_research" / "web" / "templates" / "_dashboard_overview_macros.html"
    ).read_text(encoding="utf-8")
    content_macros = (
        ROOT / "src" / "index_inclusion_research" / "web" / "templates" / "_dashboard_content_macros.html"
    ).read_text(encoding="utf-8")
    dashboard_template = (ROOT / "src" / "index_inclusion_research" / "web" / "templates" / "dashboard.html").read_text(
        encoding="utf-8"
    )

    assert (
        '{% import "_dashboard_shared_macros.html" as shared with context %}' in macros
    )
    assert (
        '{% import "_dashboard_overview_macros.html" as overview with context %}'
        in macros
    )
    assert (
        '{% import "_dashboard_content_macros.html" as content with context %}'
        in macros
    )
    assert "macro render_summary_cards" in shared_macros
    assert "macro render_details_panel" in shared_macros
    assert "macro render_hero_section" in overview_macros
    assert "macro render_method_glossary" in overview_macros
    assert "macro render_waypoint_navigation" in overview_macros
    assert "macro render_design_section" in content_macros
    assert "macro render_track_section" in content_macros
    assert "macro render_table_suite_section" in content_macros
    assert "macro render_cma_power_analysis" in content_macros
    assert "macro render_cma_robustness_figures" in content_macros
    assert "macro render_topbar" in macros
    assert "macro render_section_head" in macros
    assert "macro render_abstract_panel" in macros
    assert "macro render_figure_card" in macros
    assert "macro render_figure_cards" in macros
    assert "macro render_hero_metrics" in macros
    assert "macro render_method_glossary" in macros
    assert "macro render_highlight_grid" in macros
    assert "macro render_refresh_form" in macros
    assert "macro render_refresh_status_panel" in macros
    assert "macro render_hero_section" in macros
    assert "macro render_utility_bar" in macros
    assert "macro render_core_findings_section" in macros
    assert "macro render_overview_context" in macros
    assert "macro render_design_section" in macros
    assert "macro render_framework_section" in macros
    assert "macro render_supplement_section" in macros
    assert "macro render_robustness_section" in macros
    assert "macro render_limits_section" in macros
    assert "macro render_paper_audit_section" in macros
    assert "macro render_insight_strip" in macros
    assert "macro render_status_panel" in macros
    assert "macro render_collapsible_figure_group" in macros
    assert "macro render_collapsible_table_group" in macros
    assert "macro render_collapsible_support_group" in macros
    assert "macro render_section_table_suite" in macros
    assert "macro render_table_suite_section" in macros
    assert "macro render_track_meta" in macros
    assert "macro render_track_section" in macros
    assert "macro render_track_panels" in macros
    assert "macro render_tracks_section" in macros
    assert "macro render_cta_strip" in macros
    assert "macro render_mode_hint" in macros
    assert "macro render_support_band" in macros
    assert "macro render_waypoint_navigation" in macros
    assert (
        '{% import "_dashboard_macros.html" as ui with context %}' in dashboard_template
    )
    assert "ui.render_topbar(" in dashboard_template
    assert "ui.render_hero_section(" in dashboard_template
    assert "ui.render_core_findings_section(" in dashboard_template
    assert "ui.render_utility_bar(" in dashboard_template
    assert "ui.render_method_glossary(" in dashboard_template
    assert "ui.render_overview_context(" in dashboard_template
    assert "ui.render_design_section(" in dashboard_template
    assert "ui.render_cma_section(" in dashboard_template
    assert "ui.render_framework_section(" in dashboard_template
    assert "ui.render_supplement_section(" in dashboard_template
    assert "ui.render_robustness_section(" in dashboard_template
    assert "ui.render_limits_section(" in dashboard_template
    assert "ui.render_paper_audit_section(" in dashboard_template
    assert "ui.render_tracks_section(" in dashboard_template
    assert "ui.render_cta_strip(" in dashboard_template
    assert "ui.render_waypoint_navigation(" in dashboard_template
    assert dashboard_template.index("ui.render_tracks_section(") < dashboard_template.index(
        "ui.render_cma_section("
    ) < dashboard_template.index("ui.render_framework_section(")


def test_home_dashboard_keeps_mode_tabs_and_refresh_anchor_logic(monkeypatch) -> None:
    client = dashboard.app.test_client()
    response = client.get("/?mode=demo")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "data-section-link" in html
    assert 'data-section-key="cross_market_asymmetry"' in html
    assert 'data-section-key="framework"' in html
    assert 'data-section-key="supplement"' in html
    assert 'data-section-key="robustness"' not in html
    assert "data-anchor-input" in html
    assert 'data-base-href="/?mode=brief"' in html
    assert 'data-base-href="/?mode=demo"' in html
    assert 'data-base-href="/?mode=full"' in html

    monkeypatch.setattr(dashboard.services, "run_and_cache_all", lambda: None)
    refreshed = client.post("/refresh?mode=full", data={"anchor": "framework"})
    assert refreshed.status_code == 302
    assert refreshed.headers["Location"].endswith("/?mode=full#framework")

    brief_refreshed = client.post("/refresh?mode=brief", data={"anchor": "framework"})
    assert brief_refreshed.status_code == 302
    assert brief_refreshed.headers["Location"].endswith("/?mode=brief#tracks")


def test_cross_market_header_keeps_title_and_intro_in_stable_columns() -> None:
    response = dashboard.app.test_client().get("/?mode=demo#cross_market_asymmetry")
    assert response.status_code == 200
    soup = BeautifulSoup(response.get_data(as_text=True), "html.parser")

    header = soup.select_one("section#cross_market_asymmetry > header.section-head")
    assert header is not None
    assert "cma-section-head" in header.get("class", [])
    direct_children = header.find_all(recursive=False)
    assert [child.name for child in direct_children] == ["div", "div"]
    assert direct_children[0].select_one(".section-kicker").get_text(strip=True) == "跨市场机制"
    assert "公告日至生效阶段的不对称集中度" in direct_children[0].select_one("h2").get_text()
    assert direct_children[1].select_one(".section-side-label").get_text(strip=True) == "核心现象"
    assert "A 股更集中在公告日拉价" in direct_children[1].select_one(".section-side-copy").get_text()
    assert header.find("p", class_="section-intro", recursive=False) is None


def test_cross_market_quadrant_table_uses_readable_chinese_layout() -> None:
    response = dashboard.app.test_client().get("/?mode=demo#cross_market_asymmetry")
    assert response.status_code == 200
    soup = BeautifulSoup(response.get_data(as_text=True), "html.parser")

    card = soup.select_one("section#cross_market_asymmetry .cma-quadrant-card")
    assert card is not None
    assert "中国 A 股 / 美国 × 公告日 / 生效日" in card.select_one(
        ".cma-quadrant-card-copy"
    ).get_text()
    assert card.select_one(".cma-quadrant-card-badge").get_text(strip=True) == "公告日共同显著"
    table = card.select_one("table.cma-quadrant-table")
    assert table is not None
    headers = [header.get_text(strip=True) for header in table.select("thead th")]
    assert headers == ["市场", "事件阶段", "平均 CAR", "t 值", "事件数"]
    assert not {"market", "event_phase", "car_mean", "car_t", "n_events"} & set(headers)
    first_row_cells = [
        cell.get_text(" ", strip=True) for cell in table.select("tbody tr")[0].select("td")
    ]
    assert first_row_cells[:2] == ["中国 A 股", "公告日"]
    assert table.select(".cma-number-cell")


def test_full_mode_cma_wide_tables_explain_scroll_and_frozen_columns() -> None:
    response = dashboard.app.test_client().get("/?mode=full#cross_market_asymmetry")
    assert response.status_code == 200
    soup = BeautifulSoup(response.get_data(as_text=True), "html.parser")

    cma_tables = soup.select("section#cross_market_asymmetry .cma-detail-table")
    assert cma_tables
    first_table = cma_tables[0]
    assert first_table.get("data-wide-table") == "true"
    explanation = first_table.select_one(".table-conclusion")
    assert explanation is not None
    explanation_text = explanation.get_text(" ", strip=True)
    assert "宽表阅读" in explanation_text
    assert "横向滚动" in explanation_text
    assert "首列固定" in explanation_text
    scroll_note = first_table.select_one(".table-scroll-note[data-table-scroll-note]")
    assert scroll_note is not None
    assert "表头与首列已固定" in scroll_note.get_text(strip=True)


def test_home_dashboard_async_refresh_returns_json_status(monkeypatch) -> None:
    client = dashboard.app.test_client()
    _reset_refresh_state()
    monkeypatch.setattr(
        dashboard.services,
        "spawn_refresh_worker",
        lambda runner, scope_label, scope_key: None,
    )

    response = client.post(
        "/refresh?mode=demo",
        data={"anchor": "framework"},
        headers={"X-Requested-With": "fetch", "Accept": "application/json"},
    )

    payload = response.get_json()
    assert response.status_code == 202
    assert payload["accepted"] is True
    assert payload["status"] == "running"
    assert payload["redirect_url"] == ""
    assert payload["scope_key"] == "all"
    assert payload["started_ts"] > 0
    assert payload["duration_seconds"] == 0
    assert payload["poll_after_ms"] == 1200

    status_response = client.get("/refresh/status?mode=demo&anchor=framework")
    status_payload = status_response.get_json()
    assert status_response.status_code == 200
    assert status_payload["status"] == "running"
    assert status_payload["poll_after_ms"] == 1200
    _reset_refresh_state()


def test_track_level_async_refresh_returns_analysis_scope(monkeypatch) -> None:
    client = dashboard.app.test_client()
    _reset_refresh_state()
    monkeypatch.setattr(
        dashboard.services,
        "spawn_refresh_worker",
        lambda runner, scope_label, scope_key: None,
    )

    response = client.post(
        "/run/price_pressure_track?mode=demo",
        data={"anchor": "price_pressure_track"},
        headers={"X-Requested-With": "fetch", "Accept": "application/json"},
    )

    payload = response.get_json()
    assert response.status_code == 202
    assert payload["accepted"] is True
    assert payload["status"] == "running"
    assert payload["scope_label"] == "短期价格压力与效应减弱"
    assert payload["scope_key"] == "price_pressure_track"
    assert "短期价格压力与效应减弱" in payload["message"]
    _reset_refresh_state()


def test_track_level_refresh_fallback_redirects_to_track_anchor(monkeypatch) -> None:
    client = dashboard.app.test_client()
    monkeypatch.setattr(
        dashboard.services, "run_and_cache_analysis", lambda analysis_id: {}
    )

    response = client.post(
        "/run/demand_curve_track?mode=demo", data={"anchor": "demand_curve_track"}
    )

    assert response.status_code == 302
    assert response.headers["Location"].endswith("/?mode=demo#demand_curve_track")


def test_refresh_status_exposes_redirect_after_success() -> None:
    client = dashboard.app.test_client()
    with dashboard.REFRESH_LOCK:
        dashboard.REFRESH_STATE.update(
            {
                "status": "succeeded",
                "message": "刷新完成。",
                "scope_label": "全部材料",
                "scope_key": "all",
                "started_at": "2026-04-16 10:00",
                "finished_at": "2026-04-16 10:01",
                "started_ts": 100.0,
                "finished_ts": 160.0,
                "error": "",
                "snapshot_label": "2026-04-16 10:01",
                "snapshot_copy": "copy",
                "snapshot_source_path": "results/real_tables/event_study_summary.csv",
                "snapshot_source_count": 1,
                "contract_status_label": "",
                "contract_status_copy": "",
                "artifact_summary_label": "",
                "artifact_summary_copy": "",
                "updated_artifacts": [
                    {
                        "path": "results/real_tables/event_study_summary.csv",
                        "modified_at": "2026-04-16 10:01",
                    }
                ],
                "baseline_artifact_mtimes": {},
            }
        )

    response = client.get("/refresh/status?mode=demo&anchor=supplement")
    payload = response.get_json()
    assert response.status_code == 200
    assert payload["status"] == "succeeded"
    assert payload["redirect_url"].endswith("/?mode=demo#supplement")
    assert payload["duration_seconds"] == 60
    assert (
        payload["updated_artifacts"][0]["path"]
        == "results/real_tables/event_study_summary.csv"
    )
    _reset_refresh_state()


def test_refresh_status_slows_polling_for_long_running_jobs(monkeypatch) -> None:
    client = dashboard.app.test_client()
    with dashboard.REFRESH_LOCK:
        dashboard.REFRESH_STATE.update(
            {
                "status": "running",
                "message": "正在刷新结果文件。",
                "scope_label": "全部材料",
                "scope_key": "all",
                "started_at": "2026-04-16 10:00",
                "finished_at": "",
                "started_ts": 100.0,
                "finished_ts": 0.0,
                "error": "",
                "snapshot_label": "2026-04-16 09:59",
                "snapshot_copy": "copy",
                "snapshot_source_path": "results/real_tables/event_study_summary.csv",
                "snapshot_source_count": 1,
                "contract_status_label": "",
                "contract_status_copy": "",
                "artifact_summary_label": "",
                "artifact_summary_copy": "",
                "updated_artifacts": [],
                "baseline_artifact_mtimes": {},
            }
        )

    monkeypatch.setattr(dashboard.time, "time", lambda: 160.0)
    response = client.get("/refresh/status?mode=demo&anchor=overview")
    payload = response.get_json()
    assert response.status_code == 200
    assert payload["status"] == "running"
    assert payload["duration_seconds"] == 60
    assert payload["poll_after_ms"] == 5000
    _reset_refresh_state()


def test_home_dashboard_supports_three_minute_mode() -> None:
    client = dashboard.app.test_client()
    response = client.get("/?mode=brief")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "3 分钟汇报" in html
    assert "3 分钟汇报只保留样本摘要" in html
    assert "核心结论" in html
    assert 'aria-label="研究结果版本"' in html
    assert "核对当前研究摘要来源" in html
    assert "用离线样本尝试复现流程" in html
    assert "三条主线，分别回答三个核心问题" in html
    assert "支撑文献" not in html
    assert 'data-section-key="framework"' not in html
    assert 'data-section-key="supplement"' not in html
    assert (
        'data-allowed-hashes="#overview,#result-version,#design,#tracks,#cross_market_asymmetry,#limits,#price_pressure_track,#demand_curve_track,#identification_china_track"'
        in html
    )
    assert "这一模式把真实样本、三条主线与研究边界压缩到一页里" in html
    assert (
        "页面同步呈现主线结果、文献框架与机制补充，便于在同一叙述里完成现象、机制与识别的说明"
        not in html
    )
    assert "稳健性检查" not in html


def test_highlights_copy_stays_consistent_with_current_cn_effective_results() -> None:
    highlights = dashboard.runtime.build_highlights()
    discussion = next(item for item in highlights if item["label"] == "A 股生效窗")
    assert "不显著" in discussion["headline"]
    assert "CAR[0,+120]" in discussion["copy"]
    assert "results/real_tables/asymmetry_summary.csv" in discussion["sources"]


def test_paper_route_now_renders_brief_before_pdf() -> None:
    client = dashboard.app.test_client()
    response = client.get("/paper/harris_gurel_1986")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert 'href="/static/paper.css"' in html
    assert 'src="/static/paper.js"' in html
    assert "<title>Lawrence Harris 等（1986）｜指数纳入效应研究看板</title>" in html
    assert "单篇文献速读" in html
    assert "核心解读" in html
    assert "文献链" in html
    assert "这篇论文在文献链中的位置" in html
    assert "结构化信息" in html
    assert "论文信息与项目解读" in html
    assert "首页总览" in html
    assert "返回文献框架" in html
    assert "查看原文 PDF" not in html
    assert "当前文献库未收录原文 PDF" in html
    assert 'href="https://doi.org/10.1111/j.1540-6261.1986.tb04550.x"' in html
    assert "识别对象" in html
    assert "挑战的假设" in html
    assert "争论推进" in html
    assert "前一篇" in html
    assert "后一篇" in html
    assert "当前这篇" in html
    assert "同主线延伸" in html or "同阵营延伸" in html or "跨主线参照" in html
    assert "回看上一篇" in html
    assert "继续阅读下一篇" in html
    assert "查看相关论文" in html
    assert "文献链导航" in html
    assert "默认展开当前文献所在分组" in html
    assert "效应重估、价格发现或中国制度场景" in html
    assert "按阵营梳理便于把握争论推进脉络" in html
    assert "如果你想回看当前这条争论是从哪里起步的" in html
    assert '<details class="evolution-group"' in html
    assert "当前文献所在分组" in html
    assert "01 ·" in html
    assert "按阵营" in html
    assert "按主线" in html
    assert "按立场" in html
    assert (
        "短期价格压力与效应减弱" in html
        or "需求曲线与长期保留" in html
        or "制度识别与中国市场证据" in html
    )
    assert "built-in method copy" not in html
    assert "公告后股价立即上涨逾 3%" in html
    assert "研究模块" not in html
    assert "文献页面" not in html

    pdf_response = client.get("/paper/harris_gurel_1986/pdf")
    assert pdf_response.status_code == 404


def test_paper_original_link_follows_attachment_and_doi_availability(
    tmp_path, monkeypatch,
) -> None:
    paper_id = "harris_gurel_1986"
    paper = get_literature_paper(paper_id)
    assert paper is not None
    local_pdf = tmp_path / "original.pdf"
    monkeypatch.setattr(
        dashboard_content, "get_literature_paper", lambda _: replace(paper, pdf_path=local_pdf, doi=None),
    )
    client = dashboard.app.test_client()

    html = client.get(f"/paper/{paper_id}").get_data(as_text=True)
    assert "当前文献库未收录原文 PDF" in html
    assert "查看出版方页面" not in html
    assert f'href="/paper/{paper_id}/pdf"' not in html

    local_pdf.write_bytes(b"%PDF-1.4\nfixture")
    html = client.get(f"/paper/{paper_id}").get_data(as_text=True)
    assert "查看原文 PDF" in html
    assert f'href="/paper/{paper_id}/pdf"' in html
    assert "当前文献库未收录原文 PDF" not in html


def test_paper_static_assets_are_served() -> None:
    client = dashboard.app.test_client()

    css_response = client.get("/static/paper.css")
    assert css_response.status_code == 200
    css = css_response.get_data(as_text=True)
    assert ".hero-grid" in css
    assert ".evolution-nav-grid" in css

    js_response = client.get("/static/paper.js")
    assert js_response.status_code == 200
    js = js_response.get_data(as_text=True)
    assert 'document.querySelectorAll("[data-view-target]")' in js
    assert "panel.classList.toggle" in js


def _visible_text(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")
    for node in soup(["script", "style", "svg"]):
        node.decompose()
    return " ".join(soup.stripped_strings)


def test_frontend_copy_replaces_internal_placeholders_and_overstrong_paper_language() -> None:
    client = dashboard.app.test_client()

    home = _visible_text(client.get("/?mode=full").get_data(as_text=True))
    yao = _visible_text(client.get("/paper/yao_zhang_li_hs300").get_data(as_text=True))
    kaul = _visible_text(client.get("/paper/kaul_mehrotra_morck_2000").get_data(as_text=True))
    wurgler = _visible_text(client.get("/paper/wurgler_zhuravskaya_2002").get_data(as_text=True))
    greenwood = _visible_text(client.get("/paper/greenwood_sammon_2022").get_data(as_text=True))
    chang = _visible_text(client.get("/paper/chang_hong_liskovich_2014").get_data(as_text=True))
    combined = "\n".join([home, yao, kaul, wurgler, greenwood, chang])

    assert "姚东旻 等（待补）" not in combined
    assert "年份：待补" not in combined
    assert "待补数据" not in combined
    assert "实锤" not in combined
    assert "开山鼻祖" not in combined
    assert "不会秒回归" not in combined
    assert "定调的最新前沿" not in combined
    assert "涨不涨" not in combined
    assert "姚东旻等｜年份待核验" in combined
    assert "通过更接近外生的权重调整，提供需求曲线向下倾斜的经验证据。" in combined
    assert "解释套利约束为何可能延缓价格压力回归。" in combined
    assert "系统记录美股指数效应随时间减弱的近期代表性证据。" in combined
    assert "将断点回归用于识别指数化价格效应的代表性方法论文献。" in combined


def test_frontend_copy_uses_clear_ctas_and_formats_public_tables() -> None:
    client = dashboard.app.test_client()

    home = _visible_text(client.get("/?mode=full").get_data(as_text=True))
    rdd_workbench_html = client.get("/rdd-l3").get_data(as_text=True)
    rdd_workbench = _visible_text(rdd_workbench_html)
    aum = _visible_text(client.get("/evidence/H2_passive_aum").get_data(as_text=True))

    assert "刷新当前结果快照" in home
    assert "重新生成全部研究材料" in home
    assert "刷新结果" not in home
    assert "刷新全部材料" not in home
    assert "确认写入正式样本并刷新 RDD" in rdd_workbench
    assert "写入并刷新 RDD 状态" not in rdd_workbench
    assert "高影响写入" in rdd_workbench
    assert "将更新正式候选样本文件，并重新生成 RDD 状态与候选审计结果。" in rdd_workbench
    assert "请运行 `index-inclusion-collect-hs300-rdd-l3 --force`" not in rdd_workbench
    assert "请运行 index-inclusion-collect-hs300-rdd-l3 --force" in rdd_workbench
    assert "你提供的" not in home + rdd_workbench
    assert "4.104722" not in aum
    assert "13.373188" not in aum
    assert "4.10" in aum
    assert "13.37" in aum


_INTERNAL_LEAK_PATTERNS: dict[str, re.Pattern[str]] = {
    "raw/intermediate data file path": re.compile(
        r"data/(?:raw|processed|interim)/[A-Za-z0-9_./-]+"
        r"\.(?:csv|tsv|xls|xlsx|parquet|json|dta|feather)"
    ),
    "results/output artifact path": re.compile(
        r"(?:results/(?:real_tables|real_figures|real_regressions|literature)|outputs|logs)/"
        r"[A-Za-z0-9_./-]+"
    ),
    "package source path": re.compile(r"src/index_inclusion_research[A-Za-z0-9_./-]*"),
    "absolute user path": re.compile(
        r"(?:/(?:Users|home)/[A-Za-z0-9_./-]+|[A-Za-z]:\\\\Users\\\\[A-Za-z0-9_.\\\\-]+)"
    ),
    "tmp path": re.compile(r"/(?:private/)?tmp/[A-Za-z0-9_./-]+"),
    "python repr": re.compile(
        r"<class '[^']+'>|object at 0x[0-9a-f]+|<built-in method [^>]+>"
    ),
}


def test_frontend_visible_text_does_not_leak_internal_paths_or_debug_repr() -> None:
    """Guardrail for the path-hiding work (commit 277a078): user-visible
    routes must not surface raw artifact paths, package source paths,
    machine-absolute paths, or Python repr fragments. The friendly Chinese
    labels in PATH_TEXT_REPLACEMENTS and clean_display_text are the
    contract; this test catches future code that bypasses them."""
    client = dashboard.app.test_client()
    routes = (
        "/?mode=full",
        "/?mode=demo",
        "/?mode=brief",
        "/rdd-l3",
        "/evidence/H2_passive_aum",
        "/paper/harris_gurel_1986",
        "/paper/wurgler_zhuravskaya_2002",
        "/paper/greenwood_sammon_2022",
    )

    for route in routes:
        response = client.get(route)
        assert response.status_code == 200, (
            f"{route} returned {response.status_code} when scanning for path leaks"
        )
        visible = _visible_text(response.get_data(as_text=True))
        for label, pattern in _INTERNAL_LEAK_PATTERNS.items():
            match = pattern.search(visible)
            assert match is None, (
                f"{route} leaked {label} into visible text: {match.group()!r}"
            )


def test_legacy_secondary_routes_redirect_to_single_frontend_anchors() -> None:
    client = dashboard.app.test_client()
    redirects = {
        "/library": "/#framework",
        "/review": "/#framework",
        "/framework": "/#framework",
        "/supplement": "/#supplement",
        "/analysis/price_pressure_track": "/#price_pressure_track",
        "/analysis/demand_curve_track": "/#demand_curve_track",
        "/analysis/identification_china_track": "/#identification_china_track",
    }
    for route, target in redirects.items():
        response = client.get(route)
        assert response.status_code == 302
        assert response.headers["Location"].endswith(target)


def test_old_app_template_has_been_removed() -> None:
    assert not hasattr(dashboard, "APP_TEMPLATE")


def test_old_underscore_compat_exports_have_been_removed() -> None:
    assert not hasattr(dashboard, "_load_identification_china_saved_result")
    assert not hasattr(dashboard, "_build_highlights")
    assert not hasattr(dashboard, "_build_dashboard_snapshot_meta")


def test_dashboard_snapshot_meta_uses_latest_available_file(
    tmp_path: Path, monkeypatch
) -> None:
    older = tmp_path / "older.csv"
    newer = tmp_path / "newer.md"
    older.write_text("older\n", encoding="utf-8")
    newer.write_text("newer\n", encoding="utf-8")
    os.utime(older, (1_700_000_000, 1_700_000_000))
    os.utime(newer, (1_800_000_000, 1_800_000_000))

    meta = dashboard.runtime.build_dashboard_snapshot_meta([older, newer])

    assert meta["source_count"] == 2
    assert meta["source_path"] == str(newer)
    assert meta["label"].startswith("2027-")
