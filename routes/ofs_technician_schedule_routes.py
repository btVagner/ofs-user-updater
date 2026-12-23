from datetime import timedelta

from flask import current_app, jsonify, make_response, render_template, request, session

from core.auth import login_required, perm_required
from services.ofs_technician_operational_service import operational_today
from services.ofs_technician_schedule_service import PERMISSION, monday, read_schedule


def init_app(app):
    @app.get("/ofs/escala-tecnicos")
    @login_required
    @perm_required(PERMISSION)
    def ofs_technician_schedule_page():
        response = make_response(render_template("ofs_technician_schedule.html"))
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.get("/ofs/escala-tecnicos/data")
    @login_required
    def ofs_technician_schedule_data():
        if PERMISSION not in (session.get("permissoes") or []):
            return jsonify(ok=False, error="Você não tem permissão para ver a escala."), 403
        week = request.args.get("week", "current")
        if week not in {"current", "next"}:
            return jsonify(ok=False, error="Selecione a semana atual ou a próxima."), 400
        today = operational_today()
        start = monday(today) + timedelta(days=7 if week == "next" else 0)
        try:
            response = jsonify(ok=True, data=read_schedule(start), today=today.isoformat())
        except Exception:
            current_app.logger.exception("Falha ao consultar a escala de técnicos no MySQL.")
            return jsonify(ok=False, error="Não foi possível carregar a escala. Tente novamente."), 503
        response.headers["Cache-Control"] = "private, no-store"
        return response
