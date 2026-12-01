"""Contract and lifecycle coverage with fictitious data; no project DB/OFS access."""
import json
import os
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
from flask import Flask
from openpyxl import load_workbook

from core.auth import has_perm
from routes import relatorios_routes
from services import ofs_efficiency_report_service as efficiency
from services import ofs_os_report_service as reports

CATALOG = [
    {"code": "INST", "label": "Instalação", "category": "customer_home"},
    {"code": "MAN", "label": "Manutenção", "category": "customer_home"},
    {"code": "INF", "label": "Infraestrutura", "category": "redes"},
    {"code": "ALM", "label": "Almoço", "category": "internal"},
]


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    monkeypatch.setattr(reports, "list_activity_types", lambda: CATALOG)
    monkeypatch.setattr(reports, "_load_resource_name_map", lambda: {"inactive": "Técnica Fictícia"})
    monkeypatch.setattr(reports, "_load_resource_status_map", lambda: {"inactive": "Inativo"})
    monkeypatch.setattr(reports, "_load_task_type_name_map", lambda: {"task": "Tarefa traduzida"})
    monkeypatch.setattr(reports, "_load_close_reason_name_map", lambda: {
        ("XA_SER_CLO_PRO_ADA", "ok"): "Fechamento cliente",
        ("XA_SER_CLO_PRO_HLX", "ok"): "Fechamento redes",
    })
    monkeypatch.setattr(efficiency, "audit_log", lambda **_: None)


def payload(scope="customer_home", **extra):
    return {"scope": scope, "dateFrom": "2026-10-30", "dateTo": "2026-10-30",
            "activityTypes": ["INF"] if scope == "redes" else ["INST", "MAN"], **extra}


@pytest.mark.parametrize("scope", efficiency.SCOPES)
@pytest.mark.parametrize("extra", [False, True])
def test_columns_exactly_match_existing_report_schema(scope, extra):
    config = efficiency.validate_payload(payload(scope), extra)
    expected = reports.list_report_field_choices(extra, efficiency.SCOPES[scope]["report_type"])
    assert config["fields"] == [item["key"] for item in expected]
    assert not {"resources", "statuses"} & config.keys()
    assert ("customerNameFull" in config["fields"]) is extra
    assert ("XA_PRO_COD_SAP" in config["fields"]) is (scope == "redes")
    assert ("XA_RES_API_NG_STA" in config["fields"]) is (scope == "customer_home")


@pytest.mark.parametrize("extra", [{"resources": ["02"]}, {"statuses": ["completed"]},
                                  {"resourceId": "tech"}])
def test_cannot_inject_resource_status_or_field_filter(extra):
    with pytest.raises(ValueError, match="somente período"):
        efficiency.validate_payload(payload(**extra))


@pytest.mark.parametrize("fields", [[], "activityId", ["customerNameFull"], ["not-a-field"], ["XA_PRO_COD_SAP"]])
def test_fields_must_match_permission_and_scope(fields):
    with pytest.raises(ValueError, match="campo"):
        efficiency.validate_payload(payload(fields=fields))


def test_custom_fields_keep_schema_order_and_do_not_filter_activities():
    config = efficiency.validate_payload(payload(fields=["activityId", "resourceName", "activityId"]))
    assert config["fields"] == ["resourceName", "activityId"]
    assert config["activity_types"] == ["INST", "MAN"]
    assert efficiency.validate_payload(payload(fields=["customerNameFull"]), True)["fields"] == ["customerNameFull"]


@pytest.mark.parametrize("changes", [
    {"scope": "internal"}, {"scope": []}, {"activityTypes": []}, {"activityTypes": "INST"},
    {"activityTypes": ["INST", "INF"]}, {"activityTypes": ["ALM"]},
    {"scope": "redes", "activityTypes": ["B2B_HLX"]}, {"activityTypes": ["not-registered"]},
    {"dateTo": "2026-10-29"}, {"dateFrom": "invalid"},
])
def test_invalid_input_does_not_start_partial_extraction(changes):
    with pytest.raises(ValueError):
        efficiency.validate_payload(payload(**changes))


def test_catalog_excludes_internal_and_deduplicates_selection():
    assert {item["code"] for item in efficiency.list_activity_types()} == {"INST", "MAN", "INF"} | set(reports.OFS_OS_B2B_HELIX_ACTIVITY_TYPES)
    assert efficiency.validate_payload(payload(activityTypes=["INST", "INST"]))["activity_types"] == ["INST"]


def test_customer_home_allows_only_home_only_helix_or_both_without_internal():
    codes = list(reports.OFS_OS_B2B_HELIX_ACTIVITY_TYPES)
    for selected in (["INST"], codes, ["INST", *codes]):
        assert efficiency.validate_payload(payload(activityTypes=selected))["activity_types"] == selected
    with pytest.raises(ValueError):
        efficiency.validate_payload(payload(activityTypes=[*codes, "ALM"]))


def install_responses(monkeypatch, pages):
    calls = []
    def get(url, **kwargs):
        calls.append({"url": url, **kwargs})
        if not pages:
            raise AssertionError("Unexpected extra request")
        data = pages.pop(0)
        if isinstance(data, Exception):
            raise data
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: data)
    monkeypatch.setattr(reports.requests, "get", get)
    return calls


def activity(index, **extra):
    return {"activityId": index, "activityType": "INST", "date": "2026-10-30",
            "resourceId": "inactive", "status": "completed", "customerName": "Pessoa Fictícia",
            "XA_SER_CLO_PRO_ADA": "ok", "XA_SER_CLO_PRO_HLX": "ok", "XA_TSK_TYP": "task", **extra}


def test_all_statuses_resources_dates_pages_and_exactly_one_query(monkeypatch, tmp_path):
    config = efficiency.validate_payload(payload(dateTo="2026-10-31"))
    first = [activity(i, status=status) for i, status in enumerate(
        ["completed", "pending", "cancelled", "notdone", "started", "suspended", "unknown"], 1)]
    # Unknown/inactive/unassigned resources must never exclude an activity.
    first[1]["resourceId"] = "missing-from-local-map"
    first[2].pop("resourceId")
    calls = install_responses(monkeypatch, [
        {"items": first, "hasMore": True},
        {"items": [first[-1], activity(8, activityType="MAN")], "hasMore": False},
        {"items": [activity(9, date="2026-10-31")], "hasMore": False},
    ])
    status = {}
    result = reports._fetch_activities(SimpleNamespace(base_url="https://fixture.invalid", auth=None), config,
                                      str(tmp_path), "a" * 32, status, str(tmp_path / "rows"),
                                      activity_types_only=True, resource_root=efficiency.RESOURCE_ROOT)
    assert result["row_count"] == 9
    assert status["duplicate_activity_ids"] == 1
    assert status["total_pages_processed"] == 3
    assert status["daily_counts"] == {"2026-10-30": 8, "2026-10-31": 1}
    for call in calls:
        params = dict(call["params"])
        assert params["resources"] == "02"
        assert params["includeChildren"] == "all"
        assert params["q"] == "(activityType=='INST' OR activityType=='MAN')"
        assert len([key for key, _ in call["params"] if key == "q"]) == 1
        assert not {"statuses", "resourceId"} & params.keys()
    assert [dict(call["params"])["offset"] for call in calls] == ["0", "7", "0"]
    values = [json.loads(line) for line in (tmp_path / "rows").read_text(encoding="utf-8").splitlines()]
    names = [row[config["fields"].index("resourceName")] for row in values]
    assert names[0] == "Técnica Fictícia"
    assert names[1:3] == ["Técnico não encontrado na base"] * 2


@pytest.mark.parametrize("scope", efficiency.SCOPES)
def test_xlsx_preserves_headers_closure_translations_and_literal_text(scope, monkeypatch, tmp_path):
    config = efficiency.validate_payload(payload(scope))
    calls = install_responses(monkeypatch, [{"items": [activity(
        1, activityType=config["activity_types"][0], XA_TSK_NOT="=HYPERLINK(\"https://fixture.invalid\")",
        XA_CLI_ATRI=1, XA_SCO_PRI_ATRI=0,
    )], "hasMore": False}])
    monkeypatch.setattr(efficiency, "OFSClient", lambda: SimpleNamespace(base_url="https://fixture.invalid", auth=None))
    class ImmediateThread:
        def __init__(self, target, args, **_): self.target, self.args = target, args
        def start(self): self.target(*self.args)
    monkeypatch.setattr(efficiency.threading, "Thread", ImmediateThread)
    actor = {"id": 7, "username": "fixture"}
    page_id = efficiency.create_page(str(tmp_path), actor)
    job_id = efficiency.start_job(str(tmp_path), actor, config, page_id)
    status = reports.read_job_status(str(tmp_path), job_id)
    assert status["status"] == "completed" and status["download_ready"]
    assert not Path(reports._job_rows_path(str(tmp_path), job_id)).exists()
    wb = load_workbook(reports.get_xlsx_path(str(tmp_path), job_id))
    try:
        rows = list(wb.active.values)
        assert list(rows[0]) == [reports.FIELD_MAP[key]["xlsx_header"] for key in config["fields"]]
        friction_codes = {"XA_CLI_ATRI", "XA_SCO_PRI_ATRI"}
        requested_fields = set(dict(calls[0]["params"])["fields"].split(","))
        if scope == "redes":
            assert not friction_codes.intersection(requested_fields)
            with pytest.raises(ValueError, match="campo"):
                efficiency.validate_payload(payload("redes", fields=list(friction_codes)))
        else:
            assert friction_codes <= requested_fields
            assert rows[0][-2:] == ("Cliente Atritado", "Prioridade Atrito")
            assert rows[1][-2:] == (1, 0)
        assert rows[1][config["fields"].index("fechamento_atividade")] == ("Fechamento redes" if scope == "redes" else "Fechamento cliente")
        assert wb.active.cell(2, config["fields"].index("XA_TSK_NOT") + 1).data_type == "s"
    finally:
        wb.close()


@pytest.mark.parametrize("data", [{"items": [], "hasMore": True}, {"items": None},
                                  {"items": [], "hasMore": "false"},
                                  {"items": [activity(1, activityType="INF")], "hasMore": False},
                                  {"items": [activity(1, date="2026-10-29")], "hasMore": False},
                                  {"items": [activity(None)], "hasMore": False}])
def test_broken_pagination_or_filter_fails_closed(data, monkeypatch, tmp_path):
    install_responses(monkeypatch, [data])
    with pytest.raises(RuntimeError):
        reports._fetch_activities(SimpleNamespace(base_url="https://fixture.invalid", auth=None),
                                 efficiency.validate_payload(payload()), str(tmp_path), "a" * 32, {},
                                 str(tmp_path / "rows"), activity_types_only=True,
                                 resource_root=efficiency.RESOURCE_ROOT)


def test_failure_cleans_partial_files_and_does_not_expose_remote_error(monkeypatch, tmp_path):
    config = efficiency.validate_payload(payload())
    install_responses(monkeypatch, [RuntimeError("remote secret or personal data")])
    monkeypatch.setattr(efficiency, "OFSClient", lambda: SimpleNamespace(base_url="https://fixture.invalid", auth=None))
    job = "a" * 32
    Path(reports.get_xlsx_path(str(tmp_path), job)).write_text("partial")
    page_id = efficiency.create_page(str(tmp_path), {"id": 7})
    efficiency._run_job(str(tmp_path), job, {"id": 7}, config, {"page_id": page_id})
    status = reports.read_job_status(str(tmp_path), job)
    assert status["status"] == "failed" and status["download_ready"] is False
    assert "remote secret" not in status["error"]
    assert not Path(reports.get_xlsx_path(str(tmp_path), job)).exists()
    assert not Path(reports._job_rows_path(str(tmp_path), job)).exists()


def test_http_400_reports_cause_without_exposing_remote_data():
    response = requests.Response()
    response.status_code = 400
    response._content = b'{"detail":"Required query parameter is missing: \'resources\'"}'
    error = requests.HTTPError(response=response)
    assert "Matriz VERO" in efficiency._public_error(error)
    response._content = b'{"detail":"private remote response"}'
    assert "HTTP 400" in efficiency._public_error(error)
    assert "private remote response" not in efficiency._public_error(error)


@pytest.fixture
def client(monkeypatch, tmp_path):
    root = Path(__file__).resolve().parents[1]
    app = Flask(__name__, template_folder=str(root / "templates"), static_folder=str(root / "static"),
                instance_path=str(tmp_path))
    app.secret_key = "fixture-only"
    app.testing = True
    relatorios_routes.init_app(app)
    app.jinja_env.globals["has_perm"] = has_perm
    for name in ("navbar", "head"):
        for endpoint in re.findall(r"url_for\('([^']+)'", (root / f"templates/includes/{name}.html").read_text(encoding="utf-8")):
            if endpoint not in app.view_functions:
                app.add_url_rule("/fixture/" + endpoint, endpoint, lambda: "fixture")
    test_client = app.test_client()
    with test_client.session_transaction() as session:
        session.update(usuario_logado="fixture", usuario_id=7, nome_usuario="Fictício", tipo_id=2,
                       permissoes=[efficiency.PERMISSION])
    return test_client


BASE = "/relatorios/eficiencia-operacional"


def csrf(client):
    response = client.get(BASE)
    assert response.status_code == 200
    client.efficiency_page_id = re.search(r'data-page-id="([a-f0-9]{32})"', response.text).group(1)
    with client.session_transaction() as session:
        return {"X-Report-CSRF": session["efficiency_report_csrf"]}


def create_job(client, tmp_path, **extra):
    job = "a" * 32
    directory = str(tmp_path / "reports/eficiencia_operacional")
    page_id = getattr(client, "efficiency_page_id", None) or efficiency.create_page(directory, {"id": 7})
    reports._safe_remove_file(efficiency._consumed_path(directory, job))
    reports._write_job_status(str(tmp_path / "reports/eficiencia_operacional"), job, {
        "owner_user_id": 7, "owner_username": "fixture", "status": "completed",
        "requires_extra_fields": False, "download_ready": True, "filename": "fixture.xlsx", "page_id": page_id, **extra})
    return job


def test_dedicated_permission_opens_hub_and_page_without_other_reports(client):
    html = client.get("/relatorios").text
    assert "Abrir Eficiência Operacional" in html
    assert "Abrir extração" not in html
    page = client.get(BASE)
    assert page.status_code == 200
    assert 'name="resources"' not in page.text
    assert 'name="statuses"' not in page.text
    assert 'value="ALM"' not in page.text
    assert 'id="group-b2b_helix"' in page.text
    assert 'value="SUP_HLX"' in page.text
    assert "X-Report-CSRF" not in page.text  # Token only, no inline request code.


@pytest.mark.parametrize("extra,home_count,redes_count", [(False, 25, 22), (True, 28, 25)])
def test_page_renders_real_checked_field_inputs_and_versioned_script(client, extra, home_count, redes_count):
    if extra:
        with client.session_transaction() as session:
            session["permissoes"] = [efficiency.PERMISSION, "relatorios.campos_extras"]
    page = client.get(BASE)
    assert page.headers["Cache-Control"] == "private, no-store"
    assert re.search(r'js/relatorios_eficiencia_operacional\.js\?v=\d+', page.text)
    for scope, count in (("customer_home", home_count), ("redes", redes_count)):
        group = re.search(r'data-fields-scope="' + scope + r'"[^>]*>(.*?)</div>', page.text, re.S).group(1)
        assert len(re.findall(r'<input type="checkbox" name="fields" value="[^"]+" checked>', group)) == count


def test_permission_and_csrf_protect_all_endpoints(client, tmp_path):
    headers = csrf(client)
    assert client.post(BASE + "/iniciar", json=payload()).status_code == 403
    with client.session_transaction() as session:
        session["permissoes"] = ["relatorios.acessar", "relatorios.redes_acessar"]
    assert client.get(BASE).status_code == 403
    assert client.post(BASE + "/iniciar", headers=headers, json=payload()).status_code == 403
    for action in ("status", "download", "descartar"):
        response = client.post(BASE + f"/{action}/" + "a" * 32, headers=headers) if action == "descartar" else client.get(BASE + f"/{action}/" + "a" * 32)
        assert response.status_code == 403


def test_start_passes_only_valid_server_config(client, monkeypatch):
    captures = []
    monkeypatch.setattr(efficiency, "start_job", lambda *args: captures.append(args) or "a" * 32)
    headers = csrf(client)
    body = {**payload(), "pageId": client.efficiency_page_id}
    assert client.post(BASE + "/iniciar", headers=headers, json=body).status_code == 202
    assert not {"resources", "statuses"} & captures[0][2].keys()
    assert client.post(BASE + "/iniciar", headers=headers, json={**body, "resources": ["02"]}).status_code == 400
    assert client.post(BASE + "/iniciar", headers=headers, json=[]).status_code == 400
    assert len(captures) == 1


def test_owner_download_and_discard_rules(client, tmp_path):
    headers = csrf(client)
    job = create_job(client, tmp_path)
    directory = str(tmp_path / "reports/eficiencia_operacional")
    Path(reports.get_xlsx_path(directory, job)).write_bytes(b"fixture xlsx")
    response = client.get(BASE + "/status/" + job)
    assert response.status_code == 200
    assert "owner_user_id" not in response.json["job"]
    response = client.get(BASE + "/download/" + job)
    assert response.status_code == 200 and response.headers["Cache-Control"] == "private, no-store"
    response.close()
    with client.session_transaction() as session:
        session["usuario_id"] = 8
    for action in ("status", "download", "descartar"):
        path = BASE + f"/{action}/" + job
        assert (client.post(path, headers=headers) if action == "descartar" else client.get(path)).status_code == 404
    with client.session_transaction() as session:
        session["usuario_id"] = 7
    create_job(client, tmp_path, status="running")
    assert client.post(BASE + "/descartar/" + job, headers=headers).status_code == 409
    assert client.get(BASE + "/download/" + job).status_code == 409
    create_job(client, tmp_path)
    assert client.post(BASE + "/descartar/" + job, headers=headers).status_code == 200
    assert client.get(BASE + "/status/" + job).status_code == 404
    assert not Path(reports.get_xlsx_path(directory, job)).exists()


def test_extra_field_revocation_and_invalid_job_ids(client, tmp_path):
    job = create_job(client, tmp_path, requires_extra_fields=True)
    assert client.get(BASE + "/status/" + job).status_code == 404
    with client.session_transaction() as session:
        session["permissoes"].append("relatorios.campos_extras")
        session.modified = True
    assert client.get(BASE + "/status/" + job).status_code == 200
    for invalid in ("invalid", "G" * 32, ".."):
        assert client.get(BASE + "/status/" + invalid).status_code == 404


def test_leaving_page_discards_jobs_and_cannot_restart_or_heartbeat(client, tmp_path):
    headers = csrf(client)
    job = create_job(client, tmp_path)
    directory = str(tmp_path / "reports/eficiencia_operacional")
    output = Path(reports.get_xlsx_path(directory, job))
    output.write_bytes(b"fictional")
    page_id = client.efficiency_page_id
    endpoint = BASE + f"/pagina/{page_id}"
    assert client.post(endpoint + "/abandonar").status_code == 403
    # Beacon cannot set a custom header; its JSON CSRF token is checked instead.
    assert client.post(endpoint + "/abandonar", json={"csrfToken": headers["X-Report-CSRF"]}).status_code == 200
    assert not output.exists()
    assert not reports.read_job_status(directory, job)
    assert client.get(BASE + "/download/" + job).status_code == 404
    assert client.post(endpoint + "/heartbeat", headers=headers).status_code == 410
    assert client.post(BASE + "/iniciar", headers=headers, json={**payload(), "pageId": page_id}).status_code == 410
    assert client.post(endpoint + "/abandonar", headers=headers).status_code == 200


def test_other_user_cannot_close_or_heartbeat_page(client, tmp_path):
    headers = csrf(client)
    directory = str(tmp_path / "reports/eficiencia_operacional")
    page_id = client.efficiency_page_id
    with client.session_transaction() as session:
        session["usuario_id"] = 8
    endpoint = BASE + f"/pagina/{page_id}"
    assert client.post(endpoint + "/abandonar", headers=headers).status_code == 200
    assert client.post(endpoint + "/heartbeat", headers=headers).status_code == 410
    assert efficiency.page_alive(directory, page_id, {"id": 7})


def test_lease_expiry_cleans_abandoned_files_and_preserves_other_page(monkeypatch, tmp_path):
    directory = str(tmp_path)
    actor = {"id": 7}
    expired = efficiency.create_page(directory, actor)
    active = efficiency.create_page(directory, actor)
    old_time = efficiency.time.time() - efficiency.PAGE_TTL_SECONDS - 1
    os.utime(efficiency._page_path(directory, expired), (old_time, old_time))
    for job, page_id in (("a" * 32, expired), ("b" * 32, active)):
        reports._write_job_status(directory, job, {"page_id": page_id})
        Path(reports.get_xlsx_path(directory, job)).write_bytes(b"fictional")
        Path(reports._job_rows_path(directory, job)).write_text("fictional")
    with pytest.raises(efficiency.PageExpired):
        efficiency.heartbeat(directory, expired, actor)
    efficiency.cleanup_expired(directory)
    assert not reports.read_job_status(directory, "a" * 32)
    assert not Path(reports.get_xlsx_path(directory, "a" * 32)).exists()
    assert not Path(reports._job_rows_path(directory, "a" * 32)).exists()
    assert reports.read_job_status(directory, "b" * 32)
    assert efficiency.page_alive(directory, active)


def test_abandon_during_pagination_cancels_without_more_ofs_calls(monkeypatch, tmp_path):
    directory = str(tmp_path)
    actor = {"id": 7}
    page_id = efficiency.create_page(directory, actor)
    calls = []
    def get(*args, **kwargs):
        calls.append(kwargs)
        efficiency.abandon_page(directory, page_id, actor)
        return SimpleNamespace(raise_for_status=lambda: None,
                               json=lambda: {"items": [activity(1)], "hasMore": True})
    monkeypatch.setattr(reports.requests, "get", get)
    monkeypatch.setattr(efficiency, "OFSClient", lambda: SimpleNamespace(base_url="https://fixture.invalid", auth=None))
    efficiency._run_job(directory, "a" * 32, actor, efficiency.validate_payload(payload()), {"page_id": page_id})
    assert len(calls) == 1
    assert not list(tmp_path.glob("a" * 32 + ".*"))


def test_page_closed_after_xlsx_build_cannot_publish_completed_file(monkeypatch, tmp_path):
    directory = str(tmp_path)
    actor = {"id": 7}
    page_id = efficiency.create_page(directory, actor)
    monkeypatch.setattr(efficiency, "OFSClient", lambda: None)
    monkeypatch.setattr(reports, "_fetch_activities", lambda *args, **kwargs: {"row_count": 1, "column_widths": []})
    def build(spool, fields, output, *args, **kwargs):
        Path(output).write_bytes(b"fictional")
        efficiency.abandon_page(directory, page_id, actor)
    monkeypatch.setattr(reports, "_build_xlsx", build)
    efficiency._run_job(directory, "a" * 32, actor, efficiency.validate_payload(payload()), {"page_id": page_id})
    assert not list(tmp_path.glob("a" * 32 + ".*"))


def test_orphaned_temporary_files_and_consumed_download_are_cleaned(tmp_path):
    directory = str(tmp_path)
    orphan = tmp_path / ("a" * 32 + ".partial.json.tmp")
    orphan.write_text("fictional")
    old_time = efficiency.time.time() - efficiency.PAGE_TTL_SECONDS - 1
    os.utime(orphan, (old_time, old_time))
    actor = {"id": 7}
    page_id = efficiency.create_page(directory, actor)
    reports._write_job_status(directory, "b" * 32, {"page_id": page_id})
    Path(reports.get_xlsx_path(directory, "b" * 32)).write_bytes(b"fictional")
    efficiency.mark_consumed(directory, "b" * 32)
    efficiency.cleanup_expired(directory)
    assert not orphan.exists()
    assert not list(tmp_path.glob("b" * 32 + ".*"))


def test_cleanup_retries_file_in_use_without_losing_status(monkeypatch, tmp_path):
    directory = str(tmp_path)
    job = "a" * 32
    reports._write_job_status(directory, job, {"page_id": "b" * 32})
    output = reports.get_xlsx_path(directory, job)
    Path(output).write_bytes(b"fictional")
    remove = efficiency.os.remove
    def busy(path):
        if path == output:
            raise PermissionError("Download in use")
        remove(path)
    monkeypatch.setattr(efficiency.os, "remove", busy)
    efficiency.cleanup_expired(directory)
    assert reports.read_job_status(directory, job)
    monkeypatch.setattr(efficiency.os, "remove", remove)
    efficiency.cleanup_expired(directory)
    assert not Path(output).exists()
    assert not reports.read_job_status(directory, job)


def test_closed_page_cannot_revive_when_windows_lease_is_in_use(monkeypatch, tmp_path):
    directory = str(tmp_path)
    actor = {"id": 7}
    page_id = efficiency.create_page(directory, actor)
    lease = efficiency._page_path(directory, page_id)
    remove = efficiency.os.remove
    def busy(path):
        if path == lease:
            raise PermissionError("Lease in use")
        remove(path)
    monkeypatch.setattr(efficiency.os, "remove", busy)
    efficiency.abandon_page(directory, page_id, actor)
    assert Path(lease).exists()
    assert not efficiency.page_alive(directory, page_id)
    with pytest.raises(efficiency.PageExpired):
        efficiency.heartbeat(directory, page_id, actor)
    monkeypatch.setattr(efficiency.os, "remove", remove)
    efficiency.cleanup_expired(directory)
    efficiency.cleanup_expired(directory)
    assert not list((tmp_path / "pages").iterdir())
