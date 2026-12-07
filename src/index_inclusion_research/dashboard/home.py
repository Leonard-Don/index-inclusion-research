from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import Any, cast

import pandas as pd

from index_inclusion_research.dashboard import loaders as dashboard_loaders
from index_inclusion_research.dashboard.types import (
    AbstractLeadBuilder,
    AbstractPointsBuilder,
    AnalysesConfig,
    AnalysisCache,
    CtaCopyBuilder,
    DashboardSectionBuilder,
    DemoModeSectionBuilder,
    HighlightItem,
    HomeContext,
    ModeName,
    ModeTabsBuilder,
    NavSectionsBuilder,
    OverviewMetric,
    OverviewNotesBuilder,
    OverviewSummaryBuilder,
    PapMeta,
    RddStatus,
    RefreshStatusPayloadBuilder,
    RobustnessSection,
    RobustnessSectionBuilder,
    SecondarySection,
    SecondarySectionLoader,
    SecondarySectionPreparer,
    SnapshotMetaBuilder,
    TrackDisplayPreparer,
    TrackDisplaySection,
    TrackNotesBuilder,
    TrackSectionLoader,
)
from index_inclusion_research.rdd_evidence import (
    rdd_evidence_tier,
    rdd_provenance_summary,
)
from index_inclusion_research.rebuild_provenance import (
    ASYMMETRY_TABLE,
    EVENT_STUDY_TABLE,
    LONG_WINDOW_TABLE,
    RDD_STATUS_TABLE,
    REAL_RAW_INPUTS,
    find_real_publication_rebuild,
)
from index_inclusion_research.results_snapshot import ResultsSnapshot, require_first_row


def dashboard_asset_version(root: Path) -> str:
    static_dir = root / "src" / "index_inclusion_research" / "web" / "static"
    asset_paths = [
        static_dir / "dashboard.css",
        static_dir / "dashboard.js",
        static_dir / "dashboard" / "interactive_charts.js",
        static_dir / "dashboard" / "echarts_theme.js",
        static_dir / "dashboard" / "echarts_test_stub.js",
    ]
    mtimes: list[float] = []
    for path in asset_paths:
        try:
            mtimes.append(path.stat().st_mtime)
        except OSError:
            continue
    return str(int(max(mtimes))) if mtimes else "dev"


def _overview_rdd_metric(rdd_status: RddStatus) -> OverviewMetric:
    meta = rdd_provenance_summary(rdd_status)
    if rdd_status["mode"] == "real":
        return {
            "value": str(rdd_status.get("evidence_tier", ""))
            or rdd_evidence_tier(rdd_status["mode"]),
            "label": "中国 RDD 已进入正式边界样本口径",
            "tone": "official",
            "meta": meta,
        }
    if rdd_status["mode"] == "reconstructed":
        return {
            "value": str(rdd_status.get("evidence_tier", ""))
            or rdd_evidence_tier(rdd_status["mode"]),
            "label": "中国 RDD 当前为公开重建样本口径",
            "tone": "reconstructed",
            "meta": meta,
        }
    if rdd_status["mode"] == "demo":
        return {
            "value": str(rdd_status.get("evidence_tier", ""))
            or rdd_evidence_tier(rdd_status["mode"]),
            "label": "中国 RDD 当前仅作方法展示",
            "tone": "demo",
            "meta": meta,
        }
    return {
        "value": str(rdd_status.get("evidence_tier", ""))
        or rdd_evidence_tier(rdd_status["mode"]),
        "label": "中国 RDD 仍待补正式候选样本",
        "tone": "missing",
        "meta": meta,
    }


def build_overview_metrics(
    root: Path,
    *,
    snapshot: ResultsSnapshot | None = None,
    rdd_status: RddStatus | None = None,
) -> list[OverviewMetric]:
    current_snapshot = snapshot or ResultsSnapshot(root)
    event_counts = current_snapshot.csv("results", "real_tables", "event_counts.csv")
    total_events = int(event_counts["n_events"].sum())
    current_rdd_status = rdd_status if rdd_status is not None else dashboard_loaders.load_rdd_status(root)
    return [
        {"value": "16", "label": "篇核心文献，构成理论基础"},
        {"value": "3", "label": "条研究主线，对应三组实证问题"},
        {"value": "5", "label": "个研究阵营，串起文献演进"},
        {"value": str(total_events), "label": "个真实调入/调出事件，构成默认样本"},
        _overview_rdd_metric(current_rdd_status),
    ]


def _event_study_headline(label: str, row: pd.Series) -> str:
    mean, p_value = float(row["mean_car"]), float(row["p_value"])
    if not isfinite(mean) or not isfinite(p_value):
        return f"{label}暂无可用的单样本 t 检验"
    if p_value >= 0.05 or mean == 0:
        return f"{label}的平均 CAR 与零差异不显著"
    direction = "正" if mean > 0 else "负"
    return f"{label}的平均 CAR 显著为{direction}"


def _event_study_evidence(row: pd.Series) -> str:
    mean, p_value = float(row["mean_car"]), float(row["p_value"])
    mean_text = f"{mean:+.2%}" if isfinite(mean) else "未报告"
    p_text = f"{p_value:.3g}" if isfinite(p_value) else "未报告"
    return (
        f"调入事件 n={int(row['n_events'])}，CAR{row['window']} 均值 {mean_text}。"
        f"双侧单样本 t 检验（均值与零比较，显著性水平 5%），p={p_text}。"
    )


def build_highlights(
    root: Path,
    *,
    snapshot: ResultsSnapshot | None = None,
    rdd_status: RddStatus | None = None,
) -> list[HighlightItem]:
    current_snapshot = snapshot or ResultsSnapshot(root)
    summary = current_snapshot.csv(EVENT_STUDY_TABLE)
    asymmetry = current_snapshot.csv(ASYMMETRY_TABLE)
    long_summary = current_snapshot.optional_csv(LONG_WINDOW_TABLE)
    current_rdd_status = rdd_status if rdd_status is not None else dashboard_loaders.load_rdd_status(root)
    us_announce = require_first_row(
        summary.loc[
            (summary["market"] == "US")
            & (summary["event_phase"] == "announce")
            & (summary["window_slug"] == "m1_p1")
            & (summary["inclusion"] == 1)
        ],
        context="US announce CAR[-1,+1]",
    )
    cn_effective = require_first_row(
        summary.loc[
            (summary["market"] == "CN")
            & (summary["event_phase"] == "effective")
            & (summary["window_slug"] == "m1_p1")
            & (summary["inclusion"] == 1)
        ],
        context="CN effective CAR[-1,+1]",
    )
    cn_effective_asymmetry = require_first_row(
        asymmetry.loc[
            (asymmetry["market"] == "CN") & (asymmetry["event_phase"] == "effective")
        ],
        context="CN effective asymmetry",
    )
    long_counts = ""
    if not long_summary.empty:
        long_cn = long_summary.loc[
            (long_summary["market"] == "CN")
            & (long_summary["event_phase"] == "effective")
            & (long_summary["window_slug"] == "p0_p120")
        ].set_index("inclusion")["n_events"]
        if 1 in long_cn.index and 0 in long_cn.index:
            long_counts = f"（调入 n={int(long_cn[1])}，调出 n={int(long_cn[0])}）"
    long_gap = float(cn_effective_asymmetry["asymmetry_car_p0_p120"])
    long_copy = (
        f"生效日 CAR[0,+120] 的调入均值减调出均值为 {long_gap:+.2%}{long_counts}。"
        "该差值为描述性比较，源表未报告组间检验。"
        if isfinite(long_gap) else "源表暂无生效日 CAR[0,+120] 的组间差值。"
    )
    if current_rdd_status["mode"] == "real":
        method_headline = "中国 RDD 已进入正式边界样本口径。"
        method_copy = (
            "正式候选样本通过校验后，RDD 可以作为边界识别证据，"
            "与事件研究、匹配回归一起进入主结论体系。"
        )
    elif current_rdd_status["mode"] == "reconstructed":
        method_headline = "中国 RDD 已进入公开数据版证据链。"
        method_copy = (
            "当前首页展示的不再只是方法框架。公开重建样本已经能支撑一版可读的边界识别结果，"
            "但必须明确标注为公开重建口径，不能写成中证官方历史候选排名表。"
        )
    elif current_rdd_status["mode"] == "demo":
        method_headline = "中国 RDD 当前仍停留在方法展示层。"
        method_copy = (
            "事件研究说明现象，匹配回归帮助控制样本差异；RDD 当前只用于展示识别结构、"
            "字段契约和运行链路，还不进入正式证据链。"
        )
    else:
        method_headline = "中国 RDD 当前仍待补正式样本。"
        method_copy = (
            "事件研究说明现象，匹配回归帮助控制样本差异；RDD 识别框架已经搭好，"
            "但还需要正式候选样本或公开重建样本，才能进入可读的边界证据。"
        )
    provenance_summary = rdd_provenance_summary(current_rdd_status)
    method_copy = f"{method_copy} 这也对应新增文献将研究焦点从短期价格反应扩展到制度差异、套利约束和价格发现。"
    if provenance_summary:
        method_copy = f"{method_copy} 当前来源为 {provenance_summary}。"
    return [
        {
            "label": "美国公告窗",
            "headline": _event_study_headline("美股调入公告窗", us_announce),
            "copy": _event_study_evidence(us_announce),
            "sources": [EVENT_STUDY_TABLE],
        },
        {
            "label": "A 股生效窗",
            "headline": _event_study_headline("A 股调入生效窗", cn_effective),
            "copy": f"{_event_study_evidence(cn_effective)} {long_copy}",
            "sources": [EVENT_STUDY_TABLE, ASYMMETRY_TABLE]
            + ([LONG_WINDOW_TABLE] if not long_summary.empty else []),
        },
        {
            "label": "识别含义",
            "headline": method_headline,
            "copy": method_copy.replace("当前首页展示的不再只是方法框架。", "")
            .replace("当前来源为 ", "来源：")
            .strip(),
            "sources": [RDD_STATUS_TABLE] if (root / RDD_STATUS_TABLE).is_file() else [],
        },
    ]


@dataclass
class DashboardHomeContextBuilder:
    root: Path
    analyses: AnalysesConfig
    run_cache: AnalysisCache
    nav_sections_for_mode: NavSectionsBuilder
    mode_tabs_for_mode: ModeTabsBuilder
    build_dashboard_snapshot_meta: SnapshotMetaBuilder
    refresh_status_payload: RefreshStatusPayloadBuilder
    overview_notes_for_mode: OverviewNotesBuilder
    overview_summary_for_mode: OverviewSummaryBuilder
    cta_copy_for_mode: CtaCopyBuilder
    abstract_lead: AbstractLeadBuilder
    abstract_points: AbstractPointsBuilder
    load_or_build_track_section: TrackSectionLoader
    build_track_notes: TrackNotesBuilder
    prepare_track_display: TrackDisplayPreparer
    load_literature_framework_result: SecondarySectionLoader
    prepare_framework_display: SecondarySectionPreparer
    load_supplement_result: SecondarySectionLoader
    prepare_supplement_display: SecondarySectionPreparer
    build_sample_design_section: DemoModeSectionBuilder
    build_robustness_section: RobustnessSectionBuilder
    build_limits_section: DashboardSectionBuilder
    build_paper_audit_section: DashboardSectionBuilder | None = None
    build_cross_market_section: Callable[[ModeName], dict[str, Any]] | None = None
    write_cache: AnalysisCache | None = None

    def build_pap_meta(self) -> PapMeta:
        from index_inclusion_research.dashboard.loaders import load_pap_summary

        return cast(PapMeta, load_pap_summary(self.root))

    @staticmethod
    def _empty_secondary_section() -> SecondarySection:
        return {"display_summary": "", "display_tables": [], "summary_cards": []}

    @staticmethod
    def _empty_robustness_section() -> RobustnessSection:
        return {"summary": "", "summary_cards": [], "tables": []}

    def _build_track_sections(self, *, demo_mode: bool) -> list[TrackDisplaySection]:
        track_sections: list[TrackDisplaySection] = []
        for analysis_id in self.analyses:
            section = cast(
                TrackDisplaySection,
                self.load_or_build_track_section(analysis_id).copy(),
            )
            section["anchor"] = analysis_id
            section["notes"] = self.build_track_notes(analysis_id)
            section = self.prepare_track_display(section, analysis_id, demo_mode)
            track_sections.append(section)
        return track_sections

    def _build_cached_section(
        self,
        *,
        cache_key: str,
        loader: SecondarySectionLoader,
        preparer: SecondarySectionPreparer,
        demo_mode: bool,
    ) -> SecondarySection:
        cached = self.run_cache.get(cache_key)
        section = cast(SecondarySection, cached) if cached is not None else loader()
        section = preparer(section, demo_mode)
        self.run_cache[cache_key] = section
        if self.write_cache is not None and self.write_cache is not self.run_cache:
            self.write_cache[cache_key] = section
        return section

    def _build_secondary_sections(
        self,
        *,
        display_mode: ModeName,
        demo_mode: bool,
    ) -> tuple[SecondarySection, SecondarySection]:
        if display_mode == "brief":
            return (
                self._empty_secondary_section(),
                self._empty_secondary_section(),
            )
        framework_section = self._build_cached_section(
            cache_key="paper_framework",
            loader=self.load_literature_framework_result,
            preparer=self.prepare_framework_display,
            demo_mode=demo_mode,
        )
        supplement_section = self._build_cached_section(
            cache_key="project_supplement",
            loader=self.load_supplement_result,
            preparer=self.prepare_supplement_display,
            demo_mode=demo_mode,
        )
        return framework_section, supplement_section

    def build(
        self,
        *,
        display_mode: ModeName,
        current_open_panels: str | None,
        refresh_status_url: str,
    ) -> HomeContext:
        demo_mode = display_mode != "full"
        snapshot = ResultsSnapshot(self.root)
        framework_section, supplement_section = self._build_secondary_sections(
            display_mode=display_mode,
            demo_mode=demo_mode,
        )
        return {
            "mode": display_mode,
            "nav_sections": self.nav_sections_for_mode(display_mode),
            "mode_tabs": self.mode_tabs_for_mode(display_mode, current_open_panels),
            "snapshot_meta": self.build_dashboard_snapshot_meta(),
            "refresh_meta": self.refresh_status_payload(
                display_mode, "overview", current_open_panels
            ),
            "pap_meta": self.build_pap_meta(),
            "publication_rebuild": find_real_publication_rebuild(self.root, verify_raw_inputs=False),
            "missing_real_inputs": [path for path in REAL_RAW_INPUTS if not (self.root / path).is_file()],
            "asset_version": dashboard_asset_version(self.root),
            "use_echarts_test_stub": os.environ.get("DASHBOARD_ECHARTS_TEST_STUB")
            == "1",
            "refresh_status_url": refresh_status_url,
            "current_open_panels": current_open_panels,
            "overview_metrics": build_overview_metrics(self.root, snapshot=snapshot),
            "overview_notes": self.overview_notes_for_mode(display_mode),
            "overview_summary": self.overview_summary_for_mode(display_mode),
            "cta_copy": self.cta_copy_for_mode(display_mode),
            "abstract_lead": self.abstract_lead(),
            "abstract_points": self.abstract_points(),
            "highlights": build_highlights(self.root, snapshot=snapshot),
            "design_section": self.build_sample_design_section(display_mode == "demo"),
            "track_sections": self._build_track_sections(demo_mode=demo_mode),
            "framework_section": framework_section,
            "supplement_section": supplement_section,
            "robustness_section": (
                self.build_robustness_section()
                if display_mode == "full"
                else self._empty_robustness_section()
            ),
            "limits_section": self.build_limits_section(),
            "paper_audit_section": (
                self.build_paper_audit_section()
                if self.build_paper_audit_section is not None and display_mode != "brief"
                else None
            ),
            "cma_section": (
                self.build_cross_market_section(display_mode)
                if self.build_cross_market_section is not None
                else None
            ),
        }


def build_home_context(
    *,
    root: Path,
    display_mode: ModeName,
    current_open_panels: str | None,
    analyses: AnalysesConfig,
    run_cache: AnalysisCache,
    nav_sections_for_mode: NavSectionsBuilder,
    mode_tabs_for_mode: ModeTabsBuilder,
    build_dashboard_snapshot_meta: SnapshotMetaBuilder,
    refresh_status_payload: RefreshStatusPayloadBuilder,
    overview_notes_for_mode: OverviewNotesBuilder,
    overview_summary_for_mode: OverviewSummaryBuilder,
    cta_copy_for_mode: CtaCopyBuilder,
    abstract_lead: AbstractLeadBuilder,
    abstract_points: AbstractPointsBuilder,
    load_or_build_track_section: TrackSectionLoader,
    build_track_notes: TrackNotesBuilder,
    prepare_track_display: TrackDisplayPreparer,
    load_literature_framework_result: SecondarySectionLoader,
    prepare_framework_display: SecondarySectionPreparer,
    load_supplement_result: SecondarySectionLoader,
    prepare_supplement_display: SecondarySectionPreparer,
    build_sample_design_section: DemoModeSectionBuilder,
    build_robustness_section: RobustnessSectionBuilder,
    build_limits_section: DashboardSectionBuilder,
    refresh_status_url: str,
    build_paper_audit_section: DashboardSectionBuilder | None = None,
    write_cache: AnalysisCache | None = None,
) -> HomeContext:
    return DashboardHomeContextBuilder(
        root=root,
        analyses=analyses,
        run_cache=run_cache,
        nav_sections_for_mode=nav_sections_for_mode,
        mode_tabs_for_mode=mode_tabs_for_mode,
        build_dashboard_snapshot_meta=build_dashboard_snapshot_meta,
        refresh_status_payload=refresh_status_payload,
        overview_notes_for_mode=overview_notes_for_mode,
        overview_summary_for_mode=overview_summary_for_mode,
        cta_copy_for_mode=cta_copy_for_mode,
        abstract_lead=abstract_lead,
        abstract_points=abstract_points,
        load_or_build_track_section=load_or_build_track_section,
        build_track_notes=build_track_notes,
        prepare_track_display=prepare_track_display,
        load_literature_framework_result=load_literature_framework_result,
        prepare_framework_display=prepare_framework_display,
        load_supplement_result=load_supplement_result,
        prepare_supplement_display=prepare_supplement_display,
        build_sample_design_section=build_sample_design_section,
        build_robustness_section=build_robustness_section,
        build_limits_section=build_limits_section,
        build_paper_audit_section=build_paper_audit_section,
        write_cache=write_cache,
    ).build(
        display_mode=display_mode,
        current_open_panels=current_open_panels,
        refresh_status_url=refresh_status_url,
    )
