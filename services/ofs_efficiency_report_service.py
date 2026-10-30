"""Separate operational-efficiency jobs; only activity types scope the OFS query."""
import logging
import json
import os
import threading
import time
import uuid

import requests

from database.audit import audit_log
from ofs.client import OFSClient
from services import ofs_os_report_service as reports

PERMISSION = "relatorios.eficiencia_operacional"
PERMISSION_LABEL = "Relatório Eficiencia Operacional"
# Explicit user-approved scope: VERO headquarters and every descendant.
RESOURCE_ROOT = "02"
SCOPES = {
    "customer_home": {"label": "Casa Cliente + B2B Helix", "report_type": "ofs_os", "groups": [
        {"category": "customer_home", "label": "Casa Cliente"},
        {"category": "b2b_helix", "label": "B2B Helix"},
    ]},
    "redes": {"label": "Redes", "report_type": "redes", "groups": [
        {"category": "redes", "label": "Redes"},
    ]},
}
logger = logging.getLogger(__name__)
PAGE_TTL_SECONDS = 120
CLEANUP_INTERVAL_SECONDS = 15
_cleanup_workers = set()
_cleanup_lock = threading.Lock()


class PageExpired(ValueError):
    pass


def _valid_id(value):
    return isinstance(value, str) and len(value) == 32 and all(c in "0123456789abcdef" for c in value)


def _page_path(base_dir, page_id):
    return os.path.join(base_dir, "pages", f"{page_id}.json")


def _page_closed_path(base_dir, page_id):
    return os.path.join(base_dir, "pages", f"{page_id}.closed")


def create_page(base_dir, actor):
    page_id = uuid.uuid4().hex
    reports._ensure_dir(os.path.join(base_dir, "pages"))
    with open(_page_path(base_dir, page_id), "x", encoding="utf-8") as page_file:
        json.dump({"owner_user_id": actor.get("id")}, page_file)
    return page_id


def page_alive(base_dir, page_id, actor=None):
    if not _valid_id(page_id):
        return False
    try:
        path = _page_path(base_dir, page_id)
        if os.path.exists(_page_closed_path(base_dir, page_id)):
            return False
        if time.time() - os.path.getmtime(path) > PAGE_TTL_SECONDS:
            return False
        if actor is not None:
            with open(path, encoding="utf-8") as page_file:
                owner = json.load(page_file).get("owner_user_id")
            return actor.get("id") is not None and owner == actor["id"]
        return True
    except (OSError, ValueError):
        return False


def require_page(base_dir, page_id, actor=None):
    if not page_alive(base_dir, page_id, actor):
        raise PageExpired("Esta extração foi descartada ao sair da tela ou por inatividade. Recarregue a página para iniciar outra.")


def heartbeat(base_dir, page_id, actor):
    require_page(base_dir, page_id, actor)
    try:
        # Touch an existing lease only; a late heartbeat must never reopen a closed page.
        os.utime(_page_path(base_dir, page_id), None)
    except FileNotFoundError:
        raise PageExpired("A tela já foi encerrada. Recarregue a página.")


def abandon_page(base_dir, page_id, actor):
    if not page_alive(base_dir, page_id, actor):
        return
    # A separate terminal marker also covers a Windows lease temporarily in use.
    # A heartbeat that was already in flight cannot revive this page.
    with open(_page_closed_path(base_dir, page_id), "w", encoding="utf-8"):
        pass
    reports._safe_remove_file(_page_path(base_dir, page_id))
    cleanup_expired(base_dir)


def _consumed_path(base_dir, job_id):
    return os.path.join(base_dir, f"{job_id}.consumed")


def mark_consumed(base_dir, job_id):
    with open(_consumed_path(base_dir, job_id), "w", encoding="utf-8"):
        pass


def cleanup_expired(base_dir):
    """Only this report's known UUID artifacts; no operational tables or other reports."""
    if not os.path.isdir(base_dir):
        return
    page_dir = os.path.join(base_dir, "pages")
    if os.path.isdir(page_dir):
        for entry in os.scandir(page_dir):
            page_id = entry.name.removesuffix(".json")
            if entry.is_file(follow_symlinks=False) and _valid_id(page_id) and not page_alive(base_dir, page_id):
                reports._safe_remove_file(entry.path)
            closed_id = entry.name.removesuffix(".closed")
            if entry.is_file(follow_symlinks=False) and _valid_id(closed_id) and not os.path.exists(_page_path(base_dir, closed_id)):
                reports._safe_remove_file(entry.path)
    job_ids = {entry.name[:32] for entry in os.scandir(base_dir)
               if entry.is_file(follow_symlinks=False) and _valid_id(entry.name[:32])}
    for job_id in job_ids:
        status = reports.read_job_status(base_dir, job_id)
        if status:
            expired = not page_alive(base_dir, status.get("page_id"))
        else:
            # Orphans from interrupted writes are bounded too, without racing a new job.
            artifacts = [entry for entry in os.scandir(base_dir) if entry.name.startswith(job_id + ".")]
            expired = bool(artifacts) and all(time.time() - entry.stat().st_mtime > PAGE_TTL_SECONDS for entry in artifacts)
        if expired or os.path.exists(_consumed_path(base_dir, job_id)):
            try:
                discard_job(base_dir, job_id)
            except OSError:
                # Windows may have a download or spool open; the next sweep retries.
                continue


def start_cleanup_worker(base_dir):
    with _cleanup_lock:
        if base_dir in _cleanup_workers:
            return
        _cleanup_workers.add(base_dir)
    def sweep():
        while True:
            try:
                cleanup_expired(base_dir)
            except Exception:
                logger.exception("Falha na limpeza temporária dos relatórios de eficiência.")
            time.sleep(CLEANUP_INTERVAL_SECONDS)
    threading.Thread(target=sweep, daemon=True, name="efficiency-report-cleanup").start()


def list_activity_types():
    # Reuse the authoritative category map, without include_in_bi/resource filters.
    helix = reports.OFS_OS_B2B_HELIX_ACTIVITY_TYPES
    items = [item for item in reports.list_activity_types()
             if item["category"] in SCOPES and item["code"] not in helix]
    # Same exact six B2B codes/names as the existing OS report, without internal types.
    items.extend({"code": code, "label": label, "category": "b2b_helix"} for code, label in helix.items())
    return items


def field_choices(scope, can_view_extra_fields=False):
    return reports.list_report_field_choices(
        can_view_extra_fields=can_view_extra_fields,
        report_type=SCOPES[scope]["report_type"],
    )


def validate_payload(payload, can_view_extra_fields=False):
    if not isinstance(payload, dict):
        raise ValueError("Envie os filtros como um objeto JSON.")
    if set(payload) - {"scope", "activityTypes", "dateFrom", "dateTo", "fields"}:
        raise ValueError("Esta extração aceita somente período, modalidade, tipos de atividade e campos.")
    scope = payload.get("scope")
    if not isinstance(scope, str) or scope not in SCOPES:
        raise ValueError("Selecione Casa Cliente ou Redes.")
    date_from = str(payload.get("dateFrom") or "").strip()
    date_to = str(payload.get("dateTo") or "").strip()
    reports._validate_dates(date_from, date_to)
    selected = payload.get("activityTypes")
    if not isinstance(selected, list) or not selected:
        raise ValueError("Selecione pelo menos um tipo de atividade.")
    categories = {group["category"] for group in SCOPES[scope]["groups"]}
    allowed = {item["code"] for item in list_activity_types() if item["category"] in categories}
    if any(not isinstance(code, str) or code not in allowed for code in selected):
        raise ValueError("Selecione somente tipos cadastrados na modalidade escolhida.")
    choices = field_choices(scope, can_view_extra_fields)
    available = {field["key"] for field in choices}
    selected_fields = payload.get("fields", [field["key"] for field in choices])
    if not isinstance(selected_fields, list) or not selected_fields:
        raise ValueError("Selecione pelo menos um campo para extração.")
    if any(not isinstance(key, str) or key not in available for key in selected_fields):
        raise ValueError("Selecione somente campos disponíveis para sua permissão e modalidade.")
    return {
        "scope": scope,
        "report_type": SCOPES[scope]["report_type"],
        "date_from": date_from,
        "date_to": date_to,
        "activity_types": list(dict.fromkeys(selected)),
        "fields": [field["key"] for field in choices if field["key"] in selected_fields],
    }


def _audit(action, actor, job_id, config, **extra):
    try:
        audit_log(
            actor_user_id=actor.get("id"), actor_username=actor.get("username"),
            module="relatorios", action=f"{action}_efficiency_report", entity_type="report",
            entity_ref=job_id, summary=f"{action}: {PERMISSION_LABEL}",
            meta={**{key: value for key, value in config.items() if key != "page_id"},
                  "resource_root": RESOURCE_ROOT, "include_children": "all", **extra},
        )
    except Exception:
        logger.exception("Falha ao registrar auditoria do relatório de eficiência.")


def _public_error(exc):
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        if exc.response.status_code == 400:
            try:
                detail = str(exc.response.json().get("detail") or "")
            except (ValueError, AttributeError):
                detail = ""
            if "required query parameter" in detail.lower() and "resources" in detail.lower():
                return "O OFS recusou a consulta porque a abrangência da Matriz VERO não foi informada. Atualize o painel e tente novamente. Nenhum arquivo parcial foi liberado."
            return "O OFS recusou os parâmetros da consulta (HTTP 400). A configuração da extração precisa ser verificada. Nenhum arquivo parcial foi liberado."
    return "Não foi possível concluir a consulta ao OFS. Nenhum arquivo parcial foi liberado. Tente novamente; se o problema continuar, contate o suporte."


def _run_job(base_dir, job_id, actor, config, status):
    spool = reports._job_rows_path(base_dir, job_id)
    output = reports.get_xlsx_path(base_dir, job_id)
    page_id = status.get("page_id")
    try:
        require_page(base_dir, page_id)
        status.update(status="running", phase="Consultando atividades por tipo")
        reports._write_job_status(base_dir, job_id, status)
        _audit("start", actor, job_id, config)
        result = reports._fetch_activities(
            OFSClient(), config, base_dir, job_id, status, spool,
            activity_types_only=True,
            check_active=lambda: require_page(base_dir, page_id),
            resource_root=RESOURCE_ROOT,
        )
        require_page(base_dir, page_id)
        status.update(phase="Gerando XLSX", summary=result.get("summary"))
        reports._write_job_status(base_dir, job_id, status)
        reports._build_xlsx(spool, config["fields"], output, result["column_widths"],
                            report_type=config["report_type"], literal_strings=True)
        require_page(base_dir, page_id)
        status.update(status="completed", phase="Extração concluída", download_ready=True,
                      finished_at=reports._now_iso(), total_rows=result["row_count"])
        _audit("finish", actor, job_id, config, total_rows=result["row_count"])
    except PageExpired:
        _audit("abandon", actor, job_id, config)
    except Exception as exc:
        logger.exception("Falha na extração de eficiência operacional %s", job_id)
        reports._safe_remove_file(output)
        status.update(status="failed", phase="Falha na extração", download_ready=False,
                      finished_at=reports._now_iso(),
                      error=_public_error(exc))
        _audit("fail", actor, job_id, config)
    finally:
        reports._safe_remove_file(spool)
        if page_alive(base_dir, page_id):
            reports._write_job_status(base_dir, job_id, status)
        else:
            try:
                discard_job(base_dir, job_id)
            except OSError:
                pass


def start_job(base_dir, actor, config, page_id):
    require_page(base_dir, page_id, actor)
    job_id = uuid.uuid4().hex
    status = {
        "status": "queued", "phase": "Extração na fila", "created_at": reports._now_iso(),
        "finished_at": None, "rows_so_far": 0, "total_rows": 0, "error": None,
        "download_ready": False, "owner_user_id": actor.get("id"),
        "owner_username": actor.get("username"), "scope": config["scope"],
        "page_id": page_id,
        "resource_root": RESOURCE_ROOT, "include_children": "all",
        "dateFrom": config["date_from"], "dateTo": config["date_to"],
        "activity_types": config["activity_types"], "fields": config["fields"],
        "requires_extra_fields": any(reports.FIELD_MAP[key].get("required_perm") for key in config["fields"]),
        "filename": f"relatorio_eficiencia_{config['scope']}_{config['date_from']}_{config['date_to']}_{job_id[:8]}.xlsx",
    }
    reports._write_job_status(base_dir, job_id, status)
    threading.Thread(target=_run_job, args=(base_dir, job_id, actor, config, status), daemon=True).start()
    return job_id


def read_owned_job(base_dir, job_id, actor, can_view_extra_fields=False):
    # Validate before composing any paths, including status/download/discard.
    if not _valid_id(job_id):
        return {}
    status = reports.read_job_status(base_dir, job_id)
    if not status:
        return {}
    if actor.get("id") is None or status.get("owner_user_id") != actor["id"]:
        return {}
    if status.get("requires_extra_fields") and not can_view_extra_fields:
        return {}
    if not page_alive(base_dir, status.get("page_id")) or os.path.exists(_consumed_path(base_dir, job_id)):
        return {}
    return status


def discard_job(base_dir, job_id):
    if not _valid_id(job_id):
        raise ValueError("Identificação de extração inválida.")
    # Keep status until artifacts have been removed, so a busy download can be retried.
    for path in (reports.get_xlsx_path(base_dir, job_id), reports._job_rows_path(base_dir, job_id),
                 reports._job_status_path(base_dir, job_id), _consumed_path(base_dir, job_id)):
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
    for entry in os.scandir(base_dir):
        if entry.is_file(follow_symlinks=False) and entry.name.startswith(job_id + ".") and entry.name.endswith(".json.tmp"):
            try:
                os.remove(entry.path)
            except FileNotFoundError:
                pass
