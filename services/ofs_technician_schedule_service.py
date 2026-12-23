"""Weekly planned shifts, collected by a standalone job and served from MySQL."""

import json
import re
from contextlib import closing
from datetime import date, timedelta, timezone
from math import ceil

from ofs.config import get_ofs_root_resource_id
from services.ofs_operational_monitor_service import _area_for
from services.ofs_technician_operational_service import (
    OFSOperationalAPI, TECHNICIAN_RESOURCE_TYPES, operational_today,
)


PERMISSION = "ofs.escala_tecnicos.visualizar"
WORKING_TYPES = {"working", "extra_working", "schedule", "shift", "extra_shift"}
CLOCK_TIME = re.compile(r"(?:[01]\d|2[0-3]):[0-5]\d|24:00")
LOCK_NAME = "ofs_technician_schedule_sync"
MANUAL_INTERVAL_SECONDS = 10 * 60
PAGE_SIZE = 100
MAX_PAGES = 1000


class ScheduleError(RuntimeError):
    pass


class ScheduleCooldown(ScheduleError):
    def __init__(self, seconds):
        super().__init__("Aguarde o intervalo de 10 minutos entre as atualizações manuais.")
        self.seconds = seconds


def _connection():
    from database.connection import get_connection
    return get_connection()


def monday(day):
    return day - timedelta(days=day.weekday())


def week_dates(start):
    return [(start + timedelta(days=offset)).isoformat() for offset in range(7)]


def _text(value):
    return str(value or "").strip()


def _roster(hierarchy):
    technicians = {}
    for resource_id, row in hierarchy.items():
        if _text(row.get("resource_type")).upper() not in TECHNICIAN_RESOURCE_TYPES:
            continue
        if _text(row.get("status")).lower() != "active":
            continue
        parent_id = _text(row.get("parent_resource_id"))
        visited = {resource_id}
        bucket_id = ""
        while parent_id in hierarchy and parent_id not in visited:
            visited.add(parent_id)
            parent = hierarchy[parent_id]
            if _text(parent.get("resource_type")).upper() == "BK":
                bucket_id = parent_id
                break
            parent_id = _text(parent.get("parent_resource_id"))
        bucket = hierarchy.get(bucket_id, {})
        technicians[resource_id] = {
            "id": resource_id,
            "name": _text(row.get("resource_name")) or resource_id,
            "area": _area_for(bucket_id or resource_id, hierarchy),
            "bucket_id": bucket_id,
            "bucket": _text(bucket.get("resource_name")) or bucket_id or "Sem bucket",
        }
    return technicians


def _shift(value):
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ScheduleError("O OFS retornou uma jornada em formato inválido.")
    if not value:
        return None
    kind = _text(value.get("recordType")).lower()
    if kind == "non-working":
        return {"status": "off"}
    if kind not in WORKING_TYPES:
        return {"status": "unknown"}
    start, end = (_text(value.get(key)) for key in ("workTimeStart", "workTimeEnd"))
    if not CLOCK_TIME.fullmatch(start) or not CLOCK_TIME.fullmatch(end):
        return {"status": "unknown"}
    return {"status": "working", "start": start, "end": end}


def collect_weeks(api, root, start, hierarchy):
    """Build both weeks before publishing. Keep only planned hours and availability states."""
    roster = _roster(hierarchy)
    if not roster:
        raise ScheduleError("A hierarquia local ainda não tem técnicos ativos para esta raiz.")
    next_week = start + timedelta(days=7)
    weeks = {start: {}, next_week: {}}
    dates = {day: (week, index) for week in weeks for index, day in enumerate(week_dates(week))}
    params = {
        "resources": root, "includeChildren": "all", "includeInactive": "false",
        "dateFrom": start.isoformat(), "dateTo": max(dates), "limit": PAGE_SIZE,
    }
    seen = set()
    offset = 0
    for _ in range(MAX_PAGES):
        payload = api._request("GET", "calendars", params={**params, "offset": offset})
        items = payload.get("items")
        if not isinstance(items, list) or len(items) > PAGE_SIZE:
            raise ScheduleError("O OFS retornou uma página de calendários inválida.")
        for item in items:
            if not isinstance(item, dict):
                raise ScheduleError("O OFS retornou um registro de calendário inválido.")
            resource_id, work_date = _text(item.get("resourceId")), _text(item.get("date"))
            if not resource_id or work_date not in dates:
                raise ScheduleError("O OFS retornou calendário sem recurso ou fora do período.")
            key = (resource_id, work_date)
            if key in seen:
                raise ScheduleError("O OFS retornou calendário duplicado para o mesmo recurso e data.")
            seen.add(key)
            if resource_id not in roster:
                continue
            week, index = dates[work_date]
            regular, on_call = _shift(item.get("regular")), _shift(item.get("on-call"))
            days = weeks[week].setdefault(resource_id, [None] * 7)
            if regular or on_call:
                days[index] = {"regular": regular, "on_call": on_call}

        # The documented endpoint uses offset/limit. Honor hasMore when provided.
        more = payload.get("hasMore", len(items) == PAGE_SIZE)
        if type(more) is not bool or (more and not items):
            raise ScheduleError("Paginação de calendários do OFS inválida.")
        if not more:
            if not any(weeks.values()):
                raise ScheduleError("O OFS não retornou calendários para os técnicos da hierarquia local.")
            return {
                week: [{**technician, "days": calendar.get(tech_id, [None] * 7)}
                       for tech_id, technician in roster.items()]
                for week, calendar in weeks.items()
            }
        offset += len(items)
    raise ScheduleError("Limite de páginas de calendário atingido; escala anterior preservada.")


def _manual_refresh_gate(cur):
    cur.execute("""
        SELECT last_manual_started_at, UTC_TIMESTAMP(6) AS db_now
        FROM ofs_technician_schedule_control WHERE id = 1
    """)
    gate = cur.fetchone()
    if gate is None:
        raise ScheduleError("Controle de atualização manual da escala não inicializado.")
    started_at, now = gate["last_manual_started_at"], gate["db_now"]
    remaining = ceil(MANUAL_INTERVAL_SECONDS - (now - started_at).total_seconds()) if started_at else 0
    return now, max(0, remaining)


def sync_schedule(*, connection_factory=_connection, api_factory=OFSOperationalAPI, today=None, on_manual_started=None):
    start = monday(today or operational_today())
    root = get_ofs_root_resource_id()
    with closing(connection_factory()) as conn, closing(conn.cursor(dictionary=True)) as cur:
        cur.execute("SELECT GET_LOCK(%s, 0) AS acquired", (LOCK_NAME,))
        if cur.fetchone()["acquired"] != 1:
            return None
        try:
            if on_manual_started is not None:
                started_at, remaining = _manual_refresh_gate(cur)
                if remaining:
                    raise ScheduleCooldown(remaining)
                cur.execute("UPDATE ofs_technician_schedule_control SET last_manual_started_at = %s WHERE id = 1",
                            (started_at,))
                conn.commit()
                on_manual_started(start, _utc_timestamp(started_at))
            cur.execute("""
                SELECT resource_id, parent_resource_id, resource_name, resource_type, status
                FROM ofs_resource_hierarchy WHERE root_resource_id = %s
            """, (root,))
            hierarchy = {row["resource_id"]: row for row in cur.fetchall()}
            conn.commit()
            weeks = collect_weeks(api_factory(), root, start, hierarchy)
            cur.execute("SELECT IS_USED_LOCK(%s) = CONNECTION_ID() AS owned", (LOCK_NAME,))
            if cur.fetchone()["owned"] != 1:
                raise ScheduleError("A sincronização perdeu o bloqueio antes de publicar.")
            cur.execute("""
                DELETE FROM ofs_technician_schedule_snapshot
                WHERE root_resource_id = %s OR week_start < %s
            """, (root, start))
            cur.executemany("""
                INSERT INTO ofs_technician_schedule_snapshot (root_resource_id, week_start, payload_json, published_at)
                VALUES (%s, %s, %s, UTC_TIMESTAMP(6))
            """, [(root, week, json.dumps(rows, ensure_ascii=False)) for week, rows in weeks.items()])
            conn.commit()
            return len(next(iter(weeks.values())))
        except Exception:
            conn.rollback()
            raise
        finally:
            cur.execute("SELECT RELEASE_LOCK(%s)", (LOCK_NAME,))
            cur.fetchone()


def _utc_timestamp(value):
    return value.replace(tzinfo=timezone.utc).isoformat(timespec="microseconds") if value else None


def read_sync_status(week, *, connection_factory=_connection):
    with closing(connection_factory()) as conn, closing(conn.cursor(dictionary=True)) as cur:
        # Check the lock before reading the publication so a finishing job cannot
        # appear idle with a snapshot read before its commit.
        cur.execute("SELECT IS_USED_LOCK(%s) IS NOT NULL AS running", (LOCK_NAME,))
        running = bool(cur.fetchone()["running"])
        _, remaining = _manual_refresh_gate(cur)
        cur.execute("""
            SELECT published_at FROM ofs_technician_schedule_snapshot
            WHERE root_resource_id = %s AND week_start = %s
        """, (get_ofs_root_resource_id(), week))
        row = cur.fetchone()
    return {"running": running, "remaining_seconds": remaining,
            "published_at": _utc_timestamp(row["published_at"]) if row else None}


def read_schedule(week: date, *, connection_factory=_connection):
    with closing(connection_factory()) as conn, closing(conn.cursor(dictionary=True)) as cur:
        cur.execute("""
            SELECT payload_json, published_at FROM ofs_technician_schedule_snapshot
            WHERE root_resource_id = %s AND week_start = %s
        """, (get_ofs_root_resource_id(), week))
        row = cur.fetchone()
    return {
        "dates": week_dates(week),
        "published_at": row["published_at"].replace(tzinfo=timezone.utc).isoformat() if row else None,
        "technicians": json.loads(row["payload_json"]) if row else [],
    }
