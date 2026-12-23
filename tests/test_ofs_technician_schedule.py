from datetime import date
from unittest.mock import MagicMock

import pytest
from flask import Flask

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


def test_schedule_page_and_week_data_require_their_own_permission(monkeypatch):
    app = Flask(__name__)
    app.config.update(TESTING=True, SECRET_KEY="test")
    app.add_url_rule("/login", endpoint="login", view_func=lambda: "login")
    app.add_url_rule("/", endpoint="home", view_func=lambda: "home")
    routes.init_app(app)
    monkeypatch.setattr(routes, "render_template", lambda name: name)
    monkeypatch.setattr(routes, "operational_today", lambda: date(2026, 12, 23))
    weeks = []

    def read(week):
        weeks.append(week)
        return {"dates": schedule.week_dates(week), "technicians": [], "published_at": None}

    monkeypatch.setattr(routes, "read_schedule", read)
    client = app.test_client()
    page, data = "/ofs/escala-tecnicos", "/ofs/escala-tecnicos/data"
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
