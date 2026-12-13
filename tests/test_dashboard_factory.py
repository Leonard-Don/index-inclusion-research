from __future__ import annotations

import time
from pathlib import Path

from flask import Response, request, url_for

from index_inclusion_research.dashboard import config as dashboard_config
from index_inclusion_research.dashboard.factory import (
    DashboardShell,
    build_dashboard_application,
    build_dashboard_shell,
    create_dashboard_app,
    register_dashboard_routes,
)
from index_inclusion_research.dashboard.route_bindings import DashboardRouteViews
from index_inclusion_research.rebuild_provenance import (
    REAL_PUBLICATION_ARTIFACTS,
    REAL_RAW_INPUTS,
    RebuildManifest,
    find_real_publication_rebuild,
)


def test_build_analyses_and_panel_keys() -> None:
    analyses = dashboard_config.build_analyses(
        run_price_pressure_track=lambda verbose=False: {},
        run_demand_curve_track=lambda verbose=False: {},
        run_identification_china_track=lambda verbose=False: {},
    )

    assert set(analyses) == {
        "price_pressure_track",
        "demand_curve_track",
        "identification_china_track",
    }
    keys = dashboard_config.build_details_panel_keys(analyses)
    assert "demo-price_pressure_track-detail-tables" in keys
    assert "demo-identification_china_track-support-papers" in keys


def test_create_dashboard_app_and_register_routes(tmp_path: Path) -> None:
    app = create_dashboard_app(
        import_name=__name__,
        template_folder=str(
            Path(__file__).resolve().parents[1] / "src/index_inclusion_research/web/templates"
        ),
        static_folder="/tmp/static",
        static_url_path="/assets",
    )

    def _ok(*args, **kwargs):
        return Response("ok", mimetype="text/plain")

    register_dashboard_routes(
        app,
        root=tmp_path,
        favicon_view=lambda: ("", 204),
        home_view=_ok,
        refresh_dashboard_view=_ok,
        refresh_status_view=_ok,
        run_analysis_view=_ok,
        show_library_view=_ok,
        show_review_view=_ok,
        show_framework_view=_ok,
        show_supplement_view=_ok,
        show_analysis_view=_ok,
        serve_result_file_view=_ok,
        show_paper_brief_view=_ok,
        serve_library_pdf_view=_ok,
    )

    assert Path(app.template_folder).name == "templates"
    assert app.static_folder.endswith("/tmp/static")
    rules = {rule.rule for rule in app.url_map.iter_rules()}
    assert "/" in rules
    assert "/refresh" in rules
    assert "/run/<analysis_id>" in rules
    assert "/paper/<paper_id>/pdf" in rules
    assert "/api/chart/<chart_id>" in rules
    assert "/evidence/<item>" in rules
    assert "/api/evidence/<item>" in rules
    assert "/rdd-l3" in rules
    assert "/rdd-l3/check" in rules
    assert "/rdd-l3/import" in rules
    assert "/rdd-l3/collection" in rules
    assert "/rdd-l3/online-collection" in rules
    assert "/verdict/<hid>" in rules

    def write(relative: str, text: str) -> None:
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    client = app.test_client()
    html = client.get("/provenance").get_data(as_text=True)
    assert "摘要文件缺失" in html
    assert "data/raw/real_prices.csv" in html
    assert "查看当前研究摘要" not in html
    write("results/sample/tables/research_summary.md", "Sample summary")
    write("results/sample/tables/event_study_summary.csv", "Sample events")
    html = client.get("/sample").get_data(as_text=True)
    assert "事件研究结果 CSV" in html
    assert "回归系数 CSV" not in html

    for relative in REAL_RAW_INPUTS:
        write(relative, "fixture input")
    complete = RebuildManifest(tmp_path, "real", ["build"])
    complete.on_event("build", "start", None, None)
    for relative in REAL_PUBLICATION_ARTIFACTS:
        write(relative, "fixture artifact")
    complete.on_event("build", "finish", 0, 0.01)
    complete.finish(0)

    artifact = REAL_PUBLICATION_ARTIFACTS[0]
    partial = RebuildManifest(tmp_path, "real", ["report"])
    partial.on_event("report", "start", None, None)
    write(artifact, "fixture artifact")
    partial.on_event("report", "finish", 0, 0.01)
    partial.finish(0)

    response = client.get("/api/rebuild-provenance", query_string={"artifact": artifact}).get_json()
    assert response["publication_rebuild"] == response["rebuild"]["run_id"] == complete.run_id
    html = client.get("/provenance").get_data(as_text=True)
    assert "当前真实输入和核心结果表均与重建" in html
    assert complete.run_id in html

    write(REAL_RAW_INPUTS[0], "changed input")
    assert find_real_publication_rebuild(tmp_path, verify_raw_inputs=False) == complete.run_id
    response = client.get("/api/rebuild-provenance", query_string={"artifact": artifact}).get_json()
    assert response["publication_rebuild"] is None
    assert response["rebuild"]["run_id"] == partial.run_id
    html = client.get("/provenance").get_data(as_text=True)
    assert "尚未匹配同一次完整的真实重建" in html

    write("results/real_tables/asymmetry_summary.csv", "changed table")
    assert find_real_publication_rebuild(tmp_path, verify_raw_inputs=False) is None


def test_register_dashboard_routes_uses_stable_endpoint_names() -> None:
    app = create_dashboard_app(
        import_name=__name__,
        template_folder="/tmp/templates",
        static_folder="/tmp/static",
    )

    def _named(name: str):
        def _ok(*args, **kwargs):
            return Response(name, mimetype="text/plain")

        _ok.__name__ = f"custom_{name}"
        return _ok

    register_dashboard_routes(
        app,
        root=Path("/tmp/example"),
        favicon_view=lambda: ("", 204),
        home_view=_named("home"),
        refresh_dashboard_view=_named("refresh"),
        refresh_status_view=_named("status"),
        run_analysis_view=_named("run"),
        show_library_view=_named("library"),
        show_review_view=_named("review"),
        show_framework_view=_named("framework"),
        show_supplement_view=_named("supplement"),
        show_analysis_view=_named("analysis"),
        serve_result_file_view=_named("files"),
        show_paper_brief_view=_named("paper"),
        serve_library_pdf_view=_named("pdf"),
    )

    with app.test_request_context("/"):
        assert url_for("home") == "/"
        assert url_for("refresh_status") == "/refresh/status"
        assert url_for("show_analysis", analysis_id="demo") == "/analysis/demo"
        assert url_for("show_evidence_detail", item="H6_weight_change") == "/evidence/H6_weight_change"
        assert url_for("show_rdd_l3_workbench") == "/rdd-l3"
        assert url_for("refresh_rdd_l3_collection") == "/rdd-l3/collection"
        assert url_for("refresh_rdd_l3_online_collection") == "/rdd-l3/online-collection"


def test_build_dashboard_shell_wires_runtime_refresh_and_app() -> None:
    shell = build_dashboard_shell(
        import_name=__name__,
        root=Path("/tmp/example"),
        template_folder="/tmp/example/src/index_inclusion_research/web/templates",
        static_folder="/tmp/example/src/index_inclusion_research/web/static",
        run_price_pressure_track=lambda verbose=False: {},
        run_demand_curve_track=lambda verbose=False: {},
        run_identification_china_track=lambda verbose=False: {},
    )

    assert set(shell.analyses) == {
        "price_pressure_track",
        "demand_curve_track",
        "identification_china_track",
    }
    assert shell.runtime.run_cache == {}
    assert shell.refresh_coordinator.state["status"] == "idle"
    assert shell.app.static_folder.endswith("/tmp/example/src/index_inclusion_research/web/static")


def test_build_dashboard_application_wires_services_routes_and_app() -> None:
    application = build_dashboard_application(
        import_name=__name__,
        root=Path("/tmp/example"),
        template_folder="/tmp/example/src/index_inclusion_research/web/templates",
        static_folder="/tmp/example/src/index_inclusion_research/web/static",
        run_price_pressure_track=lambda verbose=False: {},
        run_demand_curve_track=lambda verbose=False: {},
        run_identification_china_track=lambda verbose=False: {},
        request_proxy=request,
        url_builder=url_for,
        time_module=time,
        get_literature_paper=lambda paper_id: None,
    )

    assert isinstance(application.shell, DashboardShell)
    assert isinstance(application.route_views, DashboardRouteViews)
    assert application.services.runtime is application.shell.runtime
    assert application.services.refresh_coordinator is application.shell.refresh_coordinator
    assert application.route_views.home.__name__ == "home"
    assert application.route_views.registration_kwargs()["home_view"] is application.route_views.home
    assert application.app is application.shell.app


def test_missing_research_results_keep_provenance_and_sample_reachable(tmp_path: Path) -> None:
    templates = Path(__file__).resolve().parents[1] / "src/index_inclusion_research/web/templates"
    application = build_dashboard_application(
        import_name=__name__,
        root=tmp_path,
        template_folder=str(templates),
        static_folder=str(templates.parent / "static"),
        run_price_pressure_track=lambda verbose=False: {},
        run_demand_curve_track=lambda verbose=False: {},
        run_identification_china_track=lambda verbose=False: {},
        request_proxy=request,
        url_builder=url_for,
        time_module=time,
        get_literature_paper=lambda paper_id: None,
    )
    client = application.app.test_client()
    with application.app.test_request_context():
        artifact_url = url_for("serve_result_file", subpath="results/real_tables/event_study_summary.csv")

    for url, status in (("/", 503), (artifact_url, 404)):
        response = client.get(url)
        assert response.status_code == status
        html = response.get_data(as_text=True)
        assert "研究结果文件缺失" in html
        assert 'href="/provenance"' in html
        assert 'href="/sample"' in html
        assert str(tmp_path) not in html
    assert client.get("/provenance").status_code == 200
    assert client.get("/sample").status_code == 200
