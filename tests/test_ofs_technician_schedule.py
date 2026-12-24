from datetime import date, datetime, timedelta
from io import BytesIO
from unittest.mock import MagicMock

import pytest
from flask import Flask
from openpyxl import load_workbook

from routes import ofs_technician_schedule_routes as routes
from services import ofs_technician_schedule_service as schedule
from services.ofs_technician_schedule_export import export_schedule


MONDAY = date(2026, 12, 21)
NEXT_MONDAY = date(2026, 12, 28)


def hierarchy():
    nodes = [
        ("02", None, "Matriz", "GR", "active"), ("SUL", "02", "Sul", "GR", "active"),
        ("B1", "SUL", "Bucket Centro", "BK", "active"),
        ("T1", "B1", "Técnica fictícia A", "TCV", "active"),
        ("T2", "B1", "Técnico fictício B", "TCP", "active"),
        ("T3", "B1", "Técnico inativo", "TCV", "inactive"),
    ]
    return {node[0]: dict(zip(("resource_id", "parent_resource_id", "resource_name", "resource_type", "status"), node))
            for node in nodes}


class FakeAPI:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.calls = []

    def _request(self, method, path, *, params):
        assert (method, path) == ("GET", "calendars")
        self.calls.append(params)
        return next(self.pages)


def test_weekly_collection_preserves_both_shifts_without_private_absence_details():
    working = {"recordType": "working", "workTimeStart": "08:00", "workTimeEnd": "17:00", "comments": "privado"}
    resting = {"recordType": "non-working", "nonWorkingReason": "privado"}
    api = FakeAPI([
        {"items": [{"resourceId": "T1", "date": MONDAY.isoformat(), "regular": resting, "on-call": working}], "hasMore": True},
        {"items": [{"resourceId": "T1", "date": NEXT_MONDAY.isoformat(), "regular": working, "on-call": working},
                   {"resourceId": "T3", "date": MONDAY.isoformat(), "regular": working}]},
    ])
    result = schedule.collect_weeks(api, "02", MONDAY, hierarchy())
    assert [call["offset"] for call in api.calls] == [0, 1]
    assert api.calls[0]["dateTo"] == "2027-01-03"
    assert [tech["id"] for tech in result[MONDAY]] == ["T1", "T2"]
    regular, second = result[MONDAY]
    assert regular["bucket_id"] == "B1" and regular["area"].endswith("Sul")
    assert regular["days"][0] == {"regular": {"status": "off"},
                                  "on_call": {"status": "working", "start": "08:00", "end": "17:00"}}
    assert second["days"] == [None] * 7
    assert result[NEXT_MONDAY][0]["days"][0]["regular"]["status"] == "working"
    assert "privado" not in str(result)


def test_invalid_later_page_never_replaces_published_weeks():
    working = {"resourceId": "T1", "date": MONDAY.isoformat(), "regular": {"recordType": "non-working"}}
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.fetchone.side_effect = [{"acquired": 1}, {"released": 1}]
    cursor.fetchall.return_value = list(hierarchy().values())
    api = FakeAPI([{"items": [working], "hasMore": True}, {"items": [], "hasMore": True}])
    with pytest.raises(schedule.ScheduleError, match="Paginação"):
        schedule.sync_schedule(connection_factory=lambda: conn, api_factory=lambda: api, today=MONDAY)
    assert not any("DELETE" in call.args[0] for call in cursor.execute.call_args_list)
    assert not cursor.executemany.called
    conn.rollback.assert_called_once()


def test_monthly_calendar_only_requests_one_technician_for_the_full_month():
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.fetchone.return_value = hierarchy()["T1"]
    api = FakeAPI([{"items": [{"resourceId": "T1", "date": "2028-02-29",
                              "regular": {"recordType": "non-working", "nonWorkingReason": "privado"},
                              "on-call": {"recordType": "working", "workTimeStart": "20:00", "workTimeEnd": "02:00"}}]}])

    days = schedule.read_monthly_schedule("T1", date(2028, 2, 1), connection_factory=lambda: conn,
                                          api_factory=lambda: api)

    assert api.calls == [{"resources": "T1", "includeChildren": "none", "includeInactive": "false", "limit": 100,
                          "dateFrom": "2028-02-01", "dateTo": "2028-02-29", "offset": 0}]
    assert len(days) == 29 and days["2028-02-01"] is None
    assert days["2028-02-29"] == {"regular": {"status": "off"},
                                  "on_call": {"status": "working", "start": "20:00", "end": "02:00"}}
    assert "privado" not in str(days)


def test_monthly_calendar_does_not_query_ofs_for_an_inactive_or_out_of_scope_resource():
    conn, api_factory = MagicMock(), MagicMock()
    conn.cursor.return_value.fetchone.side_effect = [None, None, hierarchy()["T3"], None, hierarchy()["B1"], None]
    for resource_id in ("outside", "T3", "B1"):
        assert schedule.read_monthly_schedule(resource_id, MONDAY, connection_factory=lambda: conn,
                                              api_factory=api_factory) is None
    api_factory.assert_not_called()


def test_monthly_calendar_accepts_a_published_technician_from_redes():
    conn = MagicMock()
    conn.cursor.return_value.fetchone.side_effect = [None, {"payload_json": '[{"id":"R1"}]'}]
    api = FakeAPI([{"items": [{"resourceId": "R1", "date": "2026-12-21", "regular": {"recordType": "non-working"}}]}])

    days = schedule.read_monthly_schedule("R1", MONDAY, connection_factory=lambda: conn, api_factory=lambda: api)

    assert days["2026-12-21"]["regular"]["status"] == "off"
    assert api.calls[0]["resources"] == "R1"


def test_monthly_export_collection_keeps_other_technicians_when_one_calendar_is_missing():
    class PartialCalendarAPI:
        def _request(self, method, path, *, params):
            assert params["dateFrom"] == "2026-12-01" and params["dateTo"] == "2026-12-31"
            assert params["includeChildren"] == "none"
            if "R2" in params["resources"]:
                raise schedule.OperationalAPIError("Recurso indisponível", status_code=404)
            return {"items": [{"resourceId": "R1", "date": "2026-12-31", "regular": {"recordType": "non-working"}}]}

    technicians = [{"id": resource_id, "name": resource_id, "division": "REDES", "area": "MG",
                    "bucket": "Centro", "bucket_id": "B1", "days": [None] * 7} for resource_id in ("R1", "R2")]
    result = schedule.collect_month_schedule(date(2026, 12, 1), technicians, api_factory=PartialCalendarAPI)
    assert len(result["dates"]) == 31
    first, missing = result["technicians"]
    assert first["days"][-1]["regular"] == {"status": "off"}
    assert missing["calendar_unavailable"] is True and missing["days"] == [None] * 31
    assert len(technicians[0]["days"]) == 7
    workbook = load_workbook(export_schedule(result))
    assert workbook.active.title == "Escala mensal"
    assert workbook.active["F1"].value == "Ter 01/12/2026"
    assert workbook.active["AJ1"].value == "Qui 31/12/2026"
    assert workbook.active["AJ2"].value == "Não trabalha"
    assert workbook.active["AJ3"].value == "Indisponível no OFS"


def test_redes_hierarchy_and_calendar_only_use_verified_parent_links():
    api = MagicMock()
    api._request.side_effect = [
        {"items": [
            {"resourceId": "RB", "parentResourceId": "REDES", "name": "Centro", "resourceType": "BK", "status": "active"},
            {"resourceId": "OUT", "parentResourceId": "02", "resourceType": "BK", "status": "active"},
        ]},
        {"items": [
            {"resourceId": "R1", "parentResourceId": "RB", "resourceType": "TCV", "status": "active"},
            {"resourceId": "R2", "parentResourceId": "RB", "resourceType": "TCP", "status": "inactive"},
            {"resourceId": "EB", "parentResourceId": "RB", "resourceType": "BK", "status": "active"},
        ]},
        {"totalResults": 0},
        {"items": [{"resourceId": "R1", "date": "2026-12-21", "regular": {"recordType": "non-working"}}]},
    ]

    network = schedule._network_hierarchy(api)
    weeks = schedule.collect_weeks(api, "REDES", MONDAY, network)

    assert set(network) == {"REDES", "RB", "R1", "EB"}
    assert weeks[MONDAY][0]["bucket"] == "Centro"
    assert weeks[MONDAY][0]["days"][0]["regular"]["status"] == "off"
    assert [call.args[1] for call in api._request.call_args_list] == [
        "resources/REDES/children", "resources/RB/children", "resources/EB/children", "calendars",
    ]
    params = api._request.call_args.kwargs["params"]
    assert params["resources"] == "R1" and params["includeChildren"] == "none"


def test_combined_sync_publishes_both_roots_together_and_deduplicates_moved_technician(monkeypatch):
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.fetchone.side_effect = [{"acquired": 1}, {"owned": 1}, (1,)]
    cursor.fetchall.return_value = list(hierarchy().values())
    monkeypatch.setattr(schedule, "_network_hierarchy", lambda api: {"T2": {}, "R1": {}})
    collect = MagicMock(side_effect=[
        {week: [{"id": "T1"}, {"id": "T2"}] for week in (MONDAY, NEXT_MONDAY)},
        {week: [{"id": "T2"}, {"id": "R1"}] for week in (MONDAY, NEXT_MONDAY)},
    ])
    monkeypatch.setattr(schedule, "collect_weeks", collect)

    assert schedule.sync_schedule(connection_factory=lambda: conn, api_factory=object, today=MONDAY) == 3

    assert [call.args[1] for call in collect.call_args_list] == ["02", "REDES"]
    assert cursor.executemany.call_args.args[1] == [
        ("02", MONDAY, '[{"id": "T1"}]'), ("02", NEXT_MONDAY, '[{"id": "T1"}]'),
        ("REDES", MONDAY, '[{"id": "T2"}, {"id": "R1"}]'), ("REDES", NEXT_MONDAY, '[{"id": "T2"}, {"id": "R1"}]'),
    ]


def test_redes_failure_keeps_the_previous_schedule_for_both_operations(monkeypatch):
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.fetchone.side_effect = [{"acquired": 1}, (1,)]
    cursor.fetchall.return_value = list(hierarchy().values())
    monkeypatch.setattr(schedule, "_network_hierarchy", lambda api: {"R1": {}})
    collect = MagicMock(side_effect=[{MONDAY: [{"id": "T1"}]}, schedule.ScheduleError("Redes indisponível")])
    monkeypatch.setattr(schedule, "collect_weeks", collect)

    with pytest.raises(schedule.ScheduleError, match="Redes indisponível"):
        schedule.sync_schedule(connection_factory=lambda: conn, api_factory=object, today=MONDAY)

    assert not any("DELETE" in call.args[0] for call in cursor.execute.call_args_list)
    cursor.executemany.assert_not_called()


def test_schedule_labels_data_from_both_roots_and_reads_the_legacy_single_root():
    conn = MagicMock()
    cursor = conn.cursor.return_value
    now = datetime(2026, 12, 23, 10)
    casa = {"root_resource_id": "02", "payload_json": '[{"id":"T1"}]', "published_at": now}
    redes = {"root_resource_id": "REDES", "payload_json": '[{"id":"R1"}]', "published_at": now}
    cursor.fetchall.side_effect = [[casa], [casa, redes]]

    legacy = schedule.read_schedule(MONDAY, connection_factory=lambda: conn)
    combined = schedule.read_schedule(MONDAY, connection_factory=lambda: conn)

    assert legacy["published_divisions"] == ["02"] and legacy["technicians"] == [{"id": "T1", "division": "02"}]
    assert combined["published_divisions"] == ["02", "REDES"]
    assert combined["technicians"][-1] == {"id": "R1", "division": "REDES"}


@pytest.fixture
def schedule_client(monkeypatch):
    app = Flask(__name__)
    app.config.update(TESTING=True, SECRET_KEY="test")
    app.add_url_rule("/login", endpoint="login", view_func=lambda: "login")
    app.add_url_rule("/", endpoint="home", view_func=lambda: "home")
    routes.init_app(app)
    monkeypatch.setattr(routes, "render_template", lambda name, **kwargs: name)
    monkeypatch.setattr(routes, "operational_today", lambda: date(2026, 12, 23))
    client = app.test_client()
    with client.session_transaction() as session:
        session.update(usuario_logado="fixture", permissoes=[schedule.PERMISSION])
    return client


def test_monthly_route_requires_schedule_permission_and_valid_params(monkeypatch, schedule_client):
    path = "/ofs/escala-tecnicos/mensal"
    read = MagicMock(return_value={"2027-01-01": None})
    monkeypatch.setattr(routes, "read_monthly_schedule", read)
    with schedule_client.session_transaction() as session:
        session["permissoes"] = []
    assert schedule_client.get(path + "?resource_id=T1&month=2027-01").status_code == 403
    with schedule_client.session_transaction() as session:
        session["permissoes"] = [schedule.PERMISSION]
    assert schedule_client.get(path + "?resource_id=T1,T2&month=2027-01").status_code == 400
    assert schedule_client.get(path + "?resource_id=T1&month=2027-13").status_code == 400
    read.assert_not_called()
    response = schedule_client.get(path + "?resource_id=T1&month=2027-01")
    assert response.status_code == 200 and response.json["days"] == {"2027-01-01": None}
    assert response.headers["Cache-Control"] == "private, no-store"
    read.assert_called_once_with("T1", date(2027, 1, 1))


def test_schedule_page_and_week_data_require_their_own_permission(monkeypatch, schedule_client):
    weeks = []

    def read(week):
        weeks.append(week)
        return {"dates": schedule.week_dates(week), "technicians": [], "published_at": None}

    monkeypatch.setattr(routes, "read_schedule", read)
    client = schedule_client
    page, data = "/ofs/escala-tecnicos", "/ofs/escala-tecnicos/data"
    with client.session_transaction() as session:
        session.clear()
    assert client.get(data).location.endswith("/login")
    with client.session_transaction() as session:
        session.update(usuario_logado="fixture", permissoes=["ofs.monitor_operacional"])
    assert client.get(page).status_code == 302
    assert client.get(data).status_code == 403
    assert weeks == []
    with client.session_transaction() as session:
        session["permissoes"] = [schedule.PERMISSION]
    assert client.get(page).status_code == 200
    assert client.get(data + "?week=previous").status_code == 400
    response = client.get(data + "?week=next")
    assert response.json["data"]["dates"] == schedule.week_dates(NEXT_MONDAY)
    assert response.headers["Cache-Control"] == "private, no-store"
    assert weeks == [NEXT_MONDAY]


def test_manual_refresh_checks_permission_csrf_and_cooldown(monkeypatch, schedule_client):
    client = schedule_client
    page = "/ofs/escala-tecnicos"
    refresh = page + "/refresh"
    start = MagicMock(side_effect=[
        schedule.ScheduleCooldown(528), None,
        {"week_start": MONDAY.isoformat(), "started_at": "2026-12-23T10:00:00.000000+00:00"},
    ])
    monkeypatch.setattr(routes, "_start_sync", start)
    with client.session_transaction() as session:
        session["permissoes"] = []
    assert client.post(refresh).status_code == 403
    assert client.get(refresh).status_code == 403
    assert client.post(page + "/exportar.xlsx").status_code == 403
    with client.session_transaction() as session:
        session["permissoes"] = [schedule.PERMISSION]
    client.get(page)
    assert client.post(refresh).status_code == 403
    start.assert_not_called()
    with client.session_transaction() as session:
        headers = {"X-Schedule-CSRF": session["technician_schedule_csrf"]}
    rejected = client.post(refresh, headers=headers)
    assert rejected.status_code == 429
    assert rejected.headers["Retry-After"] == "528"
    assert rejected.json["remaining_seconds"] == 528
    assert client.post(refresh, headers=headers).status_code == 409
    assert client.post(refresh, headers=headers).status_code == 202


def test_month_period_reads_exports_and_refreshes_the_same_month(monkeypatch, schedule_client):
    client = schedule_client
    page = "/ofs/escala-tecnicos"
    month = date(2026, 12, 1)
    read = MagicMock(return_value={
        "dates": schedule.month_dates(month), "published_at": "published", "published_divisions": ["02", "REDES"],
        "technicians": [{"id": "R1", "name": "Técnico", "division": "REDES", "area": "MG",
                         "bucket": "Centro", "bucket_id": "RB", "days": [None] * 31}],
    })
    monkeypatch.setattr(routes, "read_month_schedule", read)
    sync = MagicMock(return_value={"month": "2026-12", "started_at": "started"})
    monkeypatch.setattr(routes, "_start_sync", sync)
    status = MagicMock(return_value={"running": False, "published_at": "monthly"})
    monkeypatch.setattr(routes, "read_sync_status", status)
    client.get(page + "?month=2026-12")
    with client.session_transaction() as session:
        headers = {"X-Schedule-CSRF": session["technician_schedule_csrf"]}

    assert client.get(page + "/data?month=2026-13").status_code == 400
    result = client.get(page + "/data?month=2026-12")
    assert result.status_code == 200 and len(result.json["data"]["dates"]) == 31
    download = client.post(page + "/exportar.xlsx", json={"month": "2026-12", "division": "REDES"}, headers=headers)
    assert download.status_code == 200 and "escala-tecnicos-2026-12.xlsx" in download.headers["Content-Disposition"]
    assert load_workbook(BytesIO(download.data)).active["AJ1"].value == "Qui 31/12/2026"
    assert client.post(page + "/refresh", json={"month": "2026-13"}, headers=headers).status_code == 400
    assert client.post(page + "/refresh", json={"month": "2026-12"}, headers=headers).status_code == 202
    assert sync.call_args.args[1] == month
    assert client.get(page + "/refresh?month=2026-12").json["data"]["published_at"] == "monthly"
    status.assert_called_once_with(month, monthly=True)
    assert read.call_count == 2 and all(call.args == (month,) for call in read.call_args_list)


def test_publish_month_only_replaces_the_selected_month(monkeypatch):
    conn = MagicMock()
    cursor = conn.cursor.return_value
    cursor.fetchone.side_effect = [{"acquired": 1}, {"owned": 1}, (1,)]
    rows = [{"id": "T1", "division": "02"}, {"id": "R1", "division": "REDES"}]
    monkeypatch.setattr(schedule, "read_schedule", lambda *args, **kwargs: {
        "published_divisions": ["02", "REDES"], "technicians": rows,
    })
    monkeypatch.setattr(schedule, "collect_month_schedule", lambda *args, **kwargs: {"technicians": rows})

    month = date(2026, 12, 1)
    assert schedule.sync_month_schedule(month, connection_factory=lambda: conn, today=MONDAY) == 2
    deletion = next(call for call in cursor.execute.call_args_list if "DELETE" in call.args[0])
    assert "ofs_technician_schedule_month_snapshot" in deletion.args[0]
    assert deletion.args[1] == (month, "02", "REDES")
    assert [row[:2] for row in cursor.executemany.call_args.args[1]] == [("02", month), ("REDES", month)]
    conn.commit.assert_called_once()


def test_manual_cooldown_is_checked_under_the_sync_lock_before_calling_ofs():
    conn = MagicMock()
    cursor = conn.cursor.return_value
    now = datetime(2026, 12, 23, 10)
    cursor.fetchone.side_effect = [
        {"acquired": 1}, {"db_now": now, "last_manual_started_at": now - timedelta(seconds=73.5)}, (1,),
    ]
    api, started = MagicMock(), MagicMock()
    with pytest.raises(schedule.ScheduleCooldown) as exc:
        schedule.sync_schedule(connection_factory=lambda: conn, api_factory=api, today=MONDAY, on_manual_started=started)
    assert exc.value.seconds == 527
    assert "GET_LOCK" in cursor.execute.call_args_list[0].args[0]
    assert "RELEASE_LOCK" in cursor.execute.call_args_list[-1].args[0]
    api.assert_not_called()
    started.assert_not_called()
    conn.commit.assert_not_called()


def test_failed_manual_collection_keeps_the_cooldown_without_publishing():
    conn = MagicMock()
    cursor = conn.cursor.return_value
    now = datetime(2026, 12, 23, 10)
    cursor.fetchone.side_effect = [
        {"acquired": 1}, {"db_now": now, "last_manual_started_at": now - timedelta(minutes=10)}, (1,),
    ]
    cursor.fetchall.return_value = list(hierarchy().values())
    api = MagicMock(side_effect=RuntimeError("OFS unavailable"))
    started = MagicMock()
    with pytest.raises(RuntimeError, match="OFS unavailable"):
        schedule.sync_schedule(connection_factory=lambda: conn, api_factory=api, today=MONDAY, on_manual_started=started)
    assert "SET last_manual_started_at" in cursor.execute.call_args_list[2].args[0]
    assert cursor.execute.call_args_list[2].args[1] == (now,)
    started.assert_called_once_with(MONDAY, "2026-12-23T10:00:00.000000+00:00")
    assert not cursor.executemany.called
    conn.rollback.assert_called_once()


def test_xlsx_download_uses_week_and_filters_across_all_pages(monkeypatch, schedule_client):
    working = {"status": "working", "start": "20:00", "end": "02:00"}
    tech = {"name": "=José", "id": "001", "area": "Sul", "bucket_id": "B1", "bucket": "Centro", "division": "REDES",
            "days": [{"regular": {"status": "off"}, "on_call": working}] + [None] * 6}

    def read(week):
        assert week == NEXT_MONDAY
        return {"dates": schedule.week_dates(week), "published_at": "published", "published_divisions": ["02", "REDES"],
                "technicians": [{**tech, "id": f"{index:03d}"} for index in range(1, 46)]
                + [{**tech, "area": "Norte"}, {**tech, "bucket_id": "B2"}, {**tech, "name": "João"}, {**tech, "division": "02"}]}

    monkeypatch.setattr(routes, "read_schedule", read)
    page = "/ofs/escala-tecnicos"
    schedule_client.get(page)
    with schedule_client.session_transaction() as session:
        headers = {"X-Schedule-CSRF": session["technician_schedule_csrf"]}
    result = schedule_client.post(page + "/exportar.xlsx", headers=headers,
                                  json={"week": "next", "division": "REDES", "area": "Sul", "bucket": "B1", "search": "jose", "page": 2})
    assert result.status_code == 200
    assert "escala-tecnicos-2026-12-28.xlsx" in result.headers["Content-Disposition"]
    assert result.headers["Cache-Control"] == "private, no-store"
    workbook = load_workbook(BytesIO(result.data))
    sheet = workbook.active
    assert sheet.max_row == 46
    assert sheet["F1"].value == "Seg 28/12/2026"
    assert sheet["L1"].value == "Dom 03/01/2027"
    assert sheet["A2"].value == "=José" and sheet["A2"].data_type == "s"
    assert sheet["B2"].value == "001"
    assert sheet["E2"].value == "Redes"
    assert sheet["F2"].value == "Não trabalha\nPlantão 20:00–02:00 (+1 dia)"
    assert sheet["G2"].value == "Sem registro"
