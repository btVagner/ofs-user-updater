"""Dedicated permission, CSRF and owner checks for the new report only."""
import hmac
import os
import secrets
from functools import wraps

from flask import jsonify, make_response, render_template, request, send_file, session

from core.auth import current_actor, has_perm, login_required
from services import ofs_efficiency_report_service as service
from services import ofs_os_report_service as reports


def init_app(app):
    def base_dir():
        return os.path.join(app.instance_path, "reports", "eficiencia_operacional")

    if not app.testing:
        service.start_cleanup_worker(base_dir())

    def authorized(view):
        @wraps(view)
        @login_required
        def wrapped(*args, **kwargs):
            if not has_perm(service.PERMISSION):
                return jsonify(ok=False, error="Acesso negado para este relatório."), 403
            if request.method == "POST":
                expected = session.get("efficiency_report_csrf") or ""
                body = request.get_json(silent=True)
                supplied = request.headers.get("X-Report-CSRF") or (body.get("csrfToken") if isinstance(body, dict) else "") or ""
                if not expected or not isinstance(supplied, str) or not hmac.compare_digest(expected, supplied):
                    return jsonify(ok=False, error="Sessão expirada. Recarregue a página."), 403
            return view(*args, **kwargs)
        return wrapped

    def owned(job_id):
        return service.read_owned_job(base_dir(), job_id, current_actor(), has_perm("relatorios.campos_extras"))

    def missing():
        return jsonify(ok=False, error="Extração não encontrada para este usuário."), 404

    @app.get("/relatorios/eficiencia-operacional")
    @authorized
    def relatorios_eficiencia_page():
        if "efficiency_report_csrf" not in session:
            session["efficiency_report_csrf"] = secrets.token_urlsafe(32)
        page_id = service.create_page(base_dir(), current_actor())
        script_path = os.path.join(app.static_folder, "js", "relatorios_eficiencia_operacional.js")
        response = make_response(render_template(
            "relatorios_eficiencia_operacional.html", activity_types=service.list_activity_types(),
            scopes=service.SCOPES, csrf_token=session["efficiency_report_csrf"],
            page_id=page_id,
            asset_version=str(os.stat(script_path).st_mtime_ns),
            fields_by_scope={scope: service.field_choices(scope, has_perm("relatorios.campos_extras"))
                             for scope in service.SCOPES},
        ))
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.post("/relatorios/eficiencia-operacional/iniciar")
    @authorized
    def relatorios_eficiencia_iniciar():
        try:
            body = request.get_json(silent=True)
            if not isinstance(body, dict):
                raise ValueError("Envie os filtros como um objeto JSON.")
            page_id = body.get("pageId")
            service.require_page(base_dir(), page_id, current_actor())
            config = service.validate_payload({key: value for key, value in body.items() if key != "pageId"}, has_perm("relatorios.campos_extras"))
            job_id = service.start_job(base_dir(), current_actor(), config, page_id)
        except service.PageExpired as exc:
            return jsonify(ok=False, error=str(exc)), 410
        except ValueError as exc:
            return jsonify(ok=False, error=str(exc)), 400
        except Exception:
            app.logger.exception("Não foi possível iniciar a extração de eficiência.")
            return jsonify(ok=False, error="Não foi possível iniciar a extração. Tente novamente."), 500
        return jsonify(ok=True, jobId=job_id), 202

    @app.post("/relatorios/eficiencia-operacional/pagina/<page_id>/heartbeat")
    @authorized
    def relatorios_eficiencia_heartbeat(page_id):
        try:
            service.heartbeat(base_dir(), page_id, current_actor())
        except service.PageExpired as exc:
            return jsonify(ok=False, error=str(exc)), 410
        return jsonify(ok=True)

    @app.post("/relatorios/eficiencia-operacional/pagina/<page_id>/abandonar")
    @authorized
    def relatorios_eficiencia_abandonar(page_id):
        service.abandon_page(base_dir(), page_id, current_actor())
        return jsonify(ok=True)

    @app.get("/relatorios/eficiencia-operacional/status/<job_id>")
    @authorized
    def relatorios_eficiencia_status(job_id):
        status = owned(job_id)
        if not status:
            return missing()
        return jsonify(ok=True, job={key: value for key, value in status.items()
                                    if key not in {"owner_user_id", "owner_username", "q", "api_fields", "page_id"}})

    @app.get("/relatorios/eficiencia-operacional/download/<job_id>")
    @authorized
    def relatorios_eficiencia_download(job_id):
        status = owned(job_id)
        if not status:
            return missing()
        if status.get("status") != "completed" or not status.get("download_ready"):
            return jsonify(ok=False, error="A extração ainda não está disponível para download."), 409
        output = reports.get_xlsx_path(base_dir(), job_id)
        if not os.path.isfile(output):
            return missing()
        service._audit("download", current_actor(), job_id, {}, filename=status["filename"])
        response = send_file(output, as_attachment=True, download_name=status["filename"],
                             mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
        # The standard download action consumes this temporary result. Open streams
        # are preserved by the OS; the cleanup worker retries after download closes.
        service.mark_consumed(base_dir(), job_id)
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.post("/relatorios/eficiencia-operacional/descartar/<job_id>")
    @authorized
    def relatorios_eficiencia_descartar(job_id):
        status = owned(job_id)
        if not status:
            return missing()
        if status["status"] not in {"completed", "failed"}:
            return jsonify(ok=False, error="Aguarde a conclusão antes de descartar a extração."), 409
        try:
            service.discard_job(base_dir(), job_id)
        except OSError:
            return jsonify(ok=False, error="O arquivo está em uso. Aguarde o download e tente descartar novamente."), 409
        service._audit("discard", current_actor(), job_id, {})
        return jsonify(ok=True)
