from datetime import date, datetime, timedelta
from io import BytesIO
from unittest.mock import MagicMock

import pytest
from flask import Flask
from openpyxl import load_workbook

from routes import ofs_technician_schedule_routes as routes
from services import ofs_technician_schedule_service as schedule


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


@pytest.fixture
def schedule_client(monkeypatch):
    app = Flask(__name__)
    app.config.update(TESTING=True, SECRET_KEY="test")
    app.add_url_rule("/login", endpoint="login", view_func=lambda: "login")
    app.add_url_rule("/", endpoint="home", view_func=lambda: "home")
    routes.init_app(app)
    monkeypatch.setattr(routes, "render_template", lambda name: name)
    monkeypatch.setattr(routes, "operational_today", lambda: date(2026, 12, 23))
    client = app.test_client()
    with client.session_transaction() as session:
        session.update(usuario_logado="fixture", permissoes=[schedule.PERMISSION])
    return client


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
    tech = {"name": "=José", "id": "001", "area": "Sul", "bucket_id": "B1", "bucket": "Centro",
            "days": [{"regular": {"status": "off"}, "on_call": working}] + [None] * 6}

    def read(week):
        assert week == NEXT_MONDAY
        return {"dates": schedule.week_dates(week), "published_at": "published",
                "technicians": [{**tech, "id": f"{index:03d}"} for index in range(1, 46)]
                + [{**tech, "area": "Norte"}, {**tech, "bucket_id": "B2"}, {**tech, "name": "João"}]}

    monkeypatch.setattr(routes, "read_schedule", read)
    page = "/ofs/escala-tecnicos"
    schedule_client.get(page)
    with schedule_client.session_transaction() as session:
        headers = {"X-Schedule-CSRF": session["technician_schedule_csrf"]}
    result = schedule_client.post(page + "/exportar.xlsx", headers=headers,
                                  json={"week": "next", "area": "Sul", "bucket": "B1", "search": "jose", "page": 2})
    assert result.status_code == 200
    assert "escala-tecnicos-2026-12-28.xlsx" in result.headers["Content-Disposition"]
    assert result.headers["Cache-Control"] == "private, no-store"
    workbook = load_workbook(BytesIO(result.data))
    sheet = workbook.active
    assert sheet.max_row == 46
    assert sheet["E1"].value == "Seg 28/12/2026"
    assert sheet["K1"].value == "Dom 03/01/2027"
    assert sheet["A2"].value == "=José" and sheet["A2"].data_type == "s"
    assert sheet["B2"].value == "001"
    assert sheet["E2"].value == "Não trabalha\nPlantão 20:00–02:00 (+1 dia)"
    assert sheet["F2"].value == "Sem registro"
