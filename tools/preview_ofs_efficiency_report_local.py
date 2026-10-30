"""Loopback preview with fictitious data and DB/OFS access blocked. No production login."""
import argparse
import re
import sys
import time
import types
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
module = types.ModuleType("database.connection")
def blocked(*args, **kwargs):
    raise AssertionError("A prévia fictícia não pode acessar banco ou serviços reais.")
module.get_connection = blocked
sys.modules["database.connection"] = module

from flask import Flask, jsonify, redirect, session
from werkzeug.middleware.dispatcher import DispatcherMiddleware
from werkzeug.wrappers import Response
from routes import relatorios_routes
from services import ofs_efficiency_report_service as efficiency
from services import ofs_os_report_service as reports


def create_fixture_app():
    app = Flask(__name__, template_folder=str(ROOT / "templates"), static_folder=str(ROOT / "static"),
                instance_path=str(ROOT / "instance/efficiency_fixture"))
    app.secret_key = "fictitious-local-preview-only"
    app.config["SESSION_COOKIE_PATH"] = "/ofs"
    catalog = [
        {"code": "INST_DEMO", "label": "Instalação residencial (fictícia)", "category": "customer_home"},
        {"code": "MAN_DEMO", "label": "Manutenção residencial (fictícia)", "category": "customer_home"},
        {"code": "RET_DEMO", "label": "Retirada de equipamento (fictícia)", "category": "customer_home"},
        {"code": "INF_DEMO", "label": "Infraestrutura e manutenção de rede (fictícia)", "category": "redes"},
        {"code": "FUS_DEMO", "label": "Fusão de fibra (fictícia)", "category": "redes"},
        {"code": "ALM_DEMO", "label": "Interna (fora desta extração)", "category": "internal"},
    ]
    reports.list_activity_types = lambda: catalog
    reports._load_resource_name_map = lambda: {"DEMO-1": "Técnica Fictícia A", "DEMO-2": "Técnico Fictício B"}
    reports._load_resource_status_map = lambda: {"DEMO-1": "Ativo", "DEMO-2": "Inativo"}
    reports._load_task_type_name_map = lambda: {"DEMO": "Tarefa fictícia"}
    reports._load_close_reason_name_map = lambda: {}
    relatorios_routes.list_resources_grouped = lambda: {key: [] for key in reports.RESOURCE_TYPES}
    efficiency.audit_log = lambda **kwargs: None
    efficiency.OFSClient = lambda: SimpleNamespace(base_url="https://fixture.invalid", auth=None)
    reports.API_LIMIT = 2

    def fake_get(url, **kwargs):
        if url != "https://fixture.invalid/activities/":
            return blocked()
        params = dict(kwargs["params"])
        if params.get("resources") != efficiency.RESOURCE_ROOT or params.get("includeChildren") != "all" or "status==" in params["q"]:
            raise AssertionError("Filtro indevido na extração fictícia.")
        codes = re.findall(r"activityType=='([^']+)'", params["q"])
        day = params["dateFrom"]
        rows = []
        for code in codes:
            for index, status in enumerate(("completed", "pending", "cancelled", "notdone")):
                rows.append({"activityId": f"{day}-{code}-{index}", "activityType": code, "status": status,
                             "resourceId": "DEMO-1" if index % 2 else "DEMO-2", "date": day,
                             "customerName": "Cliente Fictício", "city": "Cidade Fictícia",
                             "XA_TSK_NOT": "Dados fictícios para validação local", "XA_TSK_TYP": "DEMO"})
        offset, limit = int(params["offset"]), int(params["limit"])
        time.sleep(.12)
        return SimpleNamespace(raise_for_status=lambda: None,
                               json=lambda: {"items": rows[offset:offset + limit], "hasMore": offset + limit < len(rows)})
    reports.requests.get = fake_get
    reports.requests.request = blocked
    relatorios_routes.init_app(app)
    app.jinja_env.globals["has_perm"] = relatorios_routes.has_perm
    for name in ("navbar", "head"):
        for endpoint in set(re.findall(r"url_for\('([^']+)'", (ROOT / f"templates/includes/{name}.html").read_text(encoding="utf-8"))):
            if endpoint not in app.view_functions:
                app.add_url_rule("/fixture-link/" + endpoint, endpoint, lambda: jsonify(ok=True, users=[]))
    @app.before_request
    def fixture_label():
        # Repeated prominently; no fictitious data may be mistaken for a live report.
        app.jinja_env.globals["fixture_preview"] = True
    @app.get("/fixture-session")
    def fixture_session():
        session.update(usuario_logado="fixture", usuario_id=7, nome_usuario="PRÉVIA FICTÍCIA LOCAL", tipo_id=2,
                       permissoes=[efficiency.PERMISSION, "relatorios.acessar", "relatorios.redes_acessar",
                                   "relatorios.termometro_acessar"])
        return redirect("/ofs/relatorios")
    app.wsgi_app = DispatcherMiddleware(Response("Abra /ofs/fixture-session", status=404), {"/ofs": app.wsgi_app})
    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=5098)
    args = parser.parse_args()
    create_fixture_app().run(host="127.0.0.1", port=args.port, debug=False, use_reloader=False)
