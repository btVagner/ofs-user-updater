import hmac
import secrets
from concurrent.futures import Future, TimeoutError
from datetime import date, timedelta
from threading import Thread

from flask import current_app, jsonify, make_response, render_template, request, send_file, session

from core.auth import login_required, perm_required
from services.ofs_technician_operational_service import OperationalAPIError, operational_today, sanitize_operational_error
from services.ofs_technician_schedule_service import (
    MANUAL_INTERVAL_SECONDS, PERMISSION, SCHEDULE_DIVISIONS, ScheduleCooldown, monday, parse_month, read_month_schedule,
    read_monthly_schedule, read_schedule, read_sync_status, sync_month_schedule, sync_schedule,
)
from services.ofs_technician_schedule_export import export_schedule


def _requested_period(today, args):
    if "month" in args:
        try:
            return parse_month(args["month"]), read_month_schedule
        except ValueError as exc:
            raise ValueError("Selecione um mês válido.") from exc
    week = args.get("week", "current")
    if week not in ("current", "next"):
        raise ValueError("Selecione a semana atual ou a próxima.")
    return monday(today) + timedelta(days=7 if week == "next" else 0), read_schedule


def _no_store(response):
    response.headers["Cache-Control"] = "private, no-store"
    return response


def _valid_csrf():
    expected = session.get("technician_schedule_csrf", "").encode()
    supplied = request.headers.get("X-Schedule-CSRF", "").encode()
    return bool(expected and hmac.compare_digest(expected, supplied))


def _start_sync(logger, month=None):
    started = Future()

    def mark_started(start, timestamp):
        data = {"started_at": timestamp, "remaining_seconds": MANUAL_INTERVAL_SECONDS}
        if month is None:
            data["week_start"] = start.isoformat()
        else:
            data["month"] = f"{start:%Y-%m}"
        started.set_result(data)

    def run():
        try:
            count = (sync_month_schedule(month, on_manual_started=mark_started) if month is not None
                     else sync_schedule(on_manual_started=mark_started))
            if count is None:
                started.set_result(None)
        except ScheduleCooldown as exc:
            started.set_exception(exc)
        except Exception as exc:
            logger.warning("Falha na atualização manual da escala: %s", sanitize_operational_error(exc))
            if not started.done():
                started.set_exception(exc)

    Thread(target=run, name="ofs-technician-schedule", daemon=True).start()
    return started.result(timeout=5)


def init_app(app):
    @app.get("/ofs/escala-tecnicos")
    @login_required
    @perm_required(PERMISSION)
    def ofs_technician_schedule_page():
        if "technician_schedule_csrf" not in session:
            session["technician_schedule_csrf"] = secrets.token_urlsafe(32)
        default_month = operational_today().isoformat()[:7]
        try:
            selected_month = parse_month(request.args.get("month")).isoformat()[:7]
        except ValueError:
            selected_month = None
        return _no_store(make_response(render_template(
            "ofs_technician_schedule.html", schedule_divisions=SCHEDULE_DIVISIONS,
            schedule_month=selected_month or default_month, schedule_month_selected=bool(selected_month),
        )))

    @app.get("/ofs/escala-tecnicos/data")
    @login_required
    def ofs_technician_schedule_data():
        if PERMISSION not in (session.get("permissoes") or []):
            return jsonify(ok=False, error="Você não tem permissão para ver a escala."), 403
        today = operational_today()
        try:
            start, reader = _requested_period(today, request.args)
        except ValueError as exc:
            return jsonify(ok=False, error=str(exc)), 400
        try:
            response = jsonify(ok=True, data=reader(start), today=today.isoformat())
        except Exception:
            current_app.logger.exception("Falha ao consultar a escala de técnicos no MySQL.")
            return jsonify(ok=False, error="Não foi possível carregar a escala. Tente novamente."), 503
        return _no_store(response)

    @app.get("/ofs/escala-tecnicos/mensal")
    @login_required
    def ofs_technician_schedule_monthly():
        if PERMISSION not in (session.get("permissoes") or []):
            return jsonify(ok=False, error="Você não tem permissão para ver a escala."), 403
        resource_id = request.args.get("resource_id", "").strip()
        if not resource_id or len(resource_id) > 64 or "," in resource_id:
            return jsonify(ok=False, error="Selecione um técnico válido."), 400
        today = operational_today()
        value = request.args.get("month", today.isoformat()[:7])
        try:
            month = parse_month(value)
        except ValueError:
            return jsonify(ok=False, error="Mês inválido."), 400
        try:
            days = read_monthly_schedule(resource_id, month)
            if days is None:
                return jsonify(ok=False, error="Técnico indisponível na hierarquia atual."), 404
            return _no_store(jsonify(ok=True, days=days, today=today.isoformat()))
        except OperationalAPIError as exc:
            if exc.status_code == 409:
                return jsonify(ok=False, error="O OFS não disponibiliza esse período. Selecione outro mês."), 422
            if exc.status_code == 404:
                return jsonify(ok=False, error="O calendário deste técnico está indisponível no OFS."), 404
            current_app.logger.warning("Falha ao consultar o calendário mensal no OFS: %s", sanitize_operational_error(exc))
        except Exception as exc:
            current_app.logger.warning("Falha ao carregar a escala mensal: %s", sanitize_operational_error(exc))
        return jsonify(ok=False, error="Não foi possível carregar a escala mensal. Tente novamente."), 503

    @app.post("/ofs/escala-tecnicos/exportar.xlsx")
    @login_required
    def ofs_technician_schedule_export():
        if PERMISSION not in (session.get("permissoes") or []):
            return jsonify(ok=False, error="Você não tem permissão para ver a escala."), 403
        if not _valid_csrf():
            return jsonify(ok=False, error="Recarregue a página para atualizar sua sessão."), 403
        filters = request.get_json(silent=True)
        if not isinstance(filters, dict):
            return jsonify(ok=False, error="Filtros de exportação inválidos."), 400
        division, area, bucket, search = (filters.get(key, "") for key in ("division", "area", "bucket", "search"))
        if any(not isinstance(value, str) for value in (division, area, bucket, search)) or len(search) > 100:
            return jsonify(ok=False, error="Filtros de exportação inválidos."), 400
        if division and division not in SCHEDULE_DIVISIONS:
            return jsonify(ok=False, error="Selecione uma operação válida."), 400
        try:
            start, reader = _requested_period(operational_today(), filters)
        except ValueError as exc:
            return jsonify(ok=False, error=str(exc)), 400
        try:
            data = reader(start)
            if not data["published_at"] or (division and division not in data["published_divisions"]):
                return jsonify(ok=False, error="A escala solicitada ainda não foi publicada."), 404
            output = export_schedule(data, division=division, area=area, bucket=bucket, search=search)
            if output is None:
                return jsonify(ok=False, error="Nenhum técnico atende aos filtros selecionados."), 404
        except Exception:
            current_app.logger.exception("Falha ao exportar a escala de técnicos.")
            return jsonify(ok=False, error="Não foi possível exportar a escala. Tente novamente."), 503
        label = f"{start:%Y-%m}" if "month" in filters else start.isoformat()
        return _no_store(send_file(output, as_attachment=True,
                                   download_name=f"escala-tecnicos-{label}.xlsx",
                                   mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"))

    @app.post("/ofs/escala-tecnicos/refresh")
    @login_required
    def ofs_technician_schedule_refresh():
        if PERMISSION not in (session.get("permissoes") or []):
            return jsonify(ok=False, error="Você não tem permissão para atualizar a escala."), 403
        if not _valid_csrf():
            return jsonify(ok=False, error="Recarregue a página para atualizar sua sessão."), 403
        body = request.get_json(silent=True)
        if body is not None and not isinstance(body, dict):
            return jsonify(ok=False, error="Período inválido."), 400
        try:
            month = parse_month(body["month"]) if body and "month" in body else None
        except ValueError:
            return jsonify(ok=False, error="Selecione um mês válido."), 400
        try:
            started = _start_sync(current_app.logger, month)
        except ScheduleCooldown as exc:
            response = jsonify(ok=False, error=str(exc), remaining_seconds=exc.seconds)
            response.headers["Retry-After"] = str(exc.seconds)
            return _no_store(response), 429
        except TimeoutError:
            return jsonify(ok=False, error="Não foi possível confirmar o início da coleta. Aguarde e tente novamente."), 503
        except Exception:
            return jsonify(ok=False, error="Não foi possível iniciar a atualização. Tente novamente."), 503
        if started is None:
            return jsonify(ok=False, error="Já existe uma atualização em andamento. Aguarde e recarregue a escala."), 409
        return _no_store(jsonify(ok=True, data=started)), 202

    @app.get("/ofs/escala-tecnicos/refresh")
    @login_required
    def ofs_technician_schedule_refresh_status():
        if PERMISSION not in (session.get("permissoes") or []):
            return jsonify(ok=False, error="Você não tem permissão para ver a escala."), 403
        month = request.args.get("month")
        value = request.args.get("week_start")
        try:
            if month is not None:
                start = parse_month(month)
            else:
                start = date.fromisoformat(value) if value else monday(operational_today())
                if start.weekday() != 0:
                    raise ValueError("Semana inválida.")
        except ValueError:
            return jsonify(ok=False, error="Período inválido."), 400
        try:
            return _no_store(jsonify(ok=True, data=read_sync_status(start, monthly=month is not None)))
        except Exception:
            current_app.logger.exception("Falha ao acompanhar a atualização da escala.")
            return jsonify(ok=False, error="Não foi possível acompanhar a atualização."), 503
