import sqlite3
from contextlib import closing
from datetime import date
from io import BytesIO
from types import SimpleNamespace

from flask import Flask
from openpyxl import load_workbook

from routes import ofs_activities_errors_routes as routes


def test_pending_close_export_appends_city_without_changing_the_existing_export(monkeypatch):
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE ofs_pending_close_ng (
                numero_ose TEXT, numero_ose_norm TEXT, status_ose TEXT, data_agendamento TEXT
            );
            CREATE TABLE ofs_activities_errors (
                activity_id TEXT UNIQUE, appt_number TEXT, appt_number_norm TEXT, status TEXT,
                activity_type TEXT, date TEXT, ng_response_message TEXT, ng_dispatch_message TEXT, city TEXT
            );
            INSERT INTO ofs_pending_close_ng VALUES
                ('100/1', '100/1', 'Pendente', '2026-12-01'),
                ('100/1', '100/1', 'Pendente', '2026-12-01'),
                ('200/1', '200/1', 'Pendente', '2026-12-01'),
                ('300/1', '300/1', 'Pendente', '2026-12-01');
            INSERT INTO ofs_activities_errors VALUES
                ('A1', '100-NG/1', '100/1', 'completed', 'INS', '2026-12-01', 'Erro NG', NULL, 'São Paulo'),
                ('A2', '200-NG/1', '200/1', 'notdone', 'SUP', '2026-12-02', NULL, 'Erro envio', NULL),
                ('A3', '300-NG/1', '300/1', 'completed', 'INS', '2026-12-02', 'Erro NG', NULL, '=1+1'),
                ('A4', '400-NG/1', '400/1', 'completed', 'INS', '2026-12-02', 'Erro NG', NULL, 'Campinas');
        """)

        class Cursor:
            def __init__(self):
                self.cursor = db.cursor()

            def execute(self, query, params=()):
                self.cursor.execute(query.replace("%s", "?"), params)

            def fetchone(self):
                row = dict(self.cursor.fetchone())
                return {"min_date": date.fromisoformat(row["min_date"])}

            def fetchall(self):
                return [dict(row) for row in self.cursor.fetchall()]

            def close(self):
                self.cursor.close()

        monkeypatch.setattr(routes, "get_connection", lambda: SimpleNamespace(
            cursor=lambda **_: Cursor(), close=lambda: None,
        ))

        original = routes._build_pending_close_context_from_db()
        with_city = routes._build_pending_close_context_from_db(include_city=True)
        assert original["total_matches"] == with_city["total_matches"] == 3
        assert original["dashboard_data"] == with_city["dashboard_data"]
        assert all("city" not in row for row in original["matched_items"])

        app = Flask(__name__)
        app.config.update(TESTING=True, SECRET_KEY="test")
        routes.init_app(app)
        client = app.test_client()
        with client.session_transaction() as session:
            session.update(usuario_logado="fixture", permissoes=["ofs.activities_errors"])
        response = client.get("/ofs/pending-close/export/xlsx")
        assert response.status_code == 200
        assert "oses_pendentes_fechamento.xlsx" in response.headers["Content-Disposition"]

        with closing(load_workbook(BytesIO(response.data), read_only=True)) as workbook:
            assert workbook.sheetnames == ["OSES pendentes fechamento"]
            header, *rows = workbook.active.iter_rows()
            assert tuple(cell.value for cell in header) == (
                "NUMERO_OSE", "STATUS_OSE", "DATA_AGENDAMENTO", "activity_type",
                "appt_number_painel", "status_painel", "activity_id", "date_painel",
                "ng_response_message", "ng_dispatch_message", "Cidade",
            )
            assert len(rows) == 3
            by_activity = {row[6].value: row for row in rows}
            assert tuple(cell.value for cell in by_activity["A1"]) == (
                "100/1", "Pendente", "2026-12-01", "INS", "100-NG/1", "completed", "A1",
                "2026-12-01", "Erro NG", None, "São Paulo",
            )
            assert by_activity["A2"][-1].value is None
            assert by_activity["A3"][-1].value == "=1+1"
            assert by_activity["A3"][-1].data_type == "s"
