"""Weekly planned shifts, collected by a standalone job and served from MySQL."""

import json
import re
from calendar import monthrange
from collections import deque
from contextlib import closing
from datetime import date, timedelta, timezone
from math import ceil
from urllib.parse import quote

from ofs.config import DEFAULT_OFS_ROOT_RESOURCE_ID
from services.ofs_operational_monitor_service import _area_for
from services.ofs_technician_operational_service import (
    OFSOperationalAPI, TECHNICIAN_RESOURCE_TYPES, operational_today,
)


PERMISSION = "ofs.escala_tecnicos.visualizar"
CASA_CLIENTE_ROOT = DEFAULT_OFS_ROOT_RESOURCE_ID
REDES_ROOT = "REDES"
SCHEDULE_DIVISIONS = {CASA_CLIENTE_ROOT: "Casa e Cliente", REDES_ROOT: "Redes"}
WORKING_TYPES = {"working", "extra_working", "schedule", "shift", "extra_shift"}
CLOCK_TIME = re.compile(r"(?:[01]\d|2[0-3]):[0-5]\d|24:00")
LOCK_NAME = "ofs_technician_schedule_sync"
MANUAL_INTERVAL_SECONDS = 10 * 60
PAGE_SIZE = 100
MAX_PAGES = 1000
CALENDAR_RESOURCE_BATCH_SIZE = 30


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


def _calendar_items(api, resource_ids, dates, *, include_children):
    params = {
        "resources": ",".join(resource_ids), "includeChildren": include_children, "includeInactive": "false",
        "dateFrom": min(dates), "dateTo": max(dates), "limit": PAGE_SIZE,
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
            item_resource, work_date = _text(item.get("resourceId")), _text(item.get("date"))
            if not item_resource or work_date not in dates:
                raise ScheduleError("O OFS retornou calendário sem recurso ou fora do período.")
            if include_children == "none" and item_resource not in resource_ids:
                raise ScheduleError("O OFS retornou calendário de outro recurso.")
            key = (item_resource, work_date)
            if key in seen:
                raise ScheduleError("O OFS retornou calendário duplicado para o mesmo recurso e data.")
            seen.add(key)
            yield item_resource, work_date, item

        # The documented endpoint uses offset/limit. Honor hasMore when provided.
        more = payload.get("hasMore", len(items) == PAGE_SIZE)
        if type(more) is not bool or (more and not items):
            raise ScheduleError("Paginação de calendários do OFS inválida.")
        if not more:
            return
        offset += len(items)
    raise ScheduleError("Limite de páginas de calendário atingido.")


def _planned_day(item):
    regular, on_call = _shift(item.get("regular")), _shift(item.get("on-call"))
    return {"regular": regular, "on_call": on_call} if regular or on_call else None


def _network_hierarchy(api):
    """Follow direct parent links. OFS also returns unrelated resources for the REDES branch."""
    root = {"resource_id": REDES_ROOT, "resource_name": SCHEDULE_DIVISIONS[REDES_ROOT], "resource_type": "GR"}
    hierarchy = {REDES_ROOT: root}
    pending = deque([REDES_ROOT])
    calls = 0
    while pending:
        parent = pending.popleft()
        offset = 0
        while True:
            calls += 1
            if calls > MAX_PAGES:
                raise ScheduleError("Limite de páginas da hierarquia de Redes atingido.")
            payload = api._request("GET", f"resources/{quote(parent, safe='')}/children", params={
                "limit": PAGE_SIZE, "offset": offset, "fields": "resourceId,parentResourceId,name,resourceType,status",
            })
            items = payload.get("items", [])
            if not isinstance(items, list) or len(items) > PAGE_SIZE or any(not isinstance(item, dict) for item in items):
                raise ScheduleError("O OFS retornou uma página inválida da hierarquia de Redes.")
            for item in items:
                if _text(item.get("parentResourceId")) != parent or _text(item.get("status")).lower() != "active":
                    continue
                resource_id = _text(item.get("resourceId"))
                if not resource_id:
                    continue
                if resource_id in hierarchy:
                    if hierarchy[resource_id].get("parent_resource_id") != parent:
                        raise ScheduleError("A hierarquia de Redes mudou durante a coleta.")
                    continue
                kind = _text(item.get("resourceType")).upper()
                hierarchy[resource_id] = {"resource_id": resource_id, "parent_resource_id": parent,
                                          "resource_name": _text(item.get("name")) or resource_id,
                                          "resource_type": kind, "status": "active"}
                if kind in {"GR", "BK"}:
                    pending.append(resource_id)
            offset += len(items)
            total = payload.get("totalResults")
            if type(total) is int:
                if offset >= total:
                    break
                if not items:
                    raise ScheduleError("A paginação da hierarquia de Redes terminou antes do total informado.")
            elif len(items) < PAGE_SIZE:
                break
    return hierarchy


def collect_weeks(api, root, start, hierarchy):
    """Build both weeks before publishing. Keep only planned hours and availability states."""
    roster = _roster(hierarchy)
    if not roster:
        raise ScheduleError("A hierarquia local ainda não tem técnicos ativos para esta raiz.")
    weeks = {start: {}, start + timedelta(days=7): {}}
    dates = {day: (week, index) for week in weeks for index, day in enumerate(week_dates(week))}
    batches = [(root,)]
    include_children = "all"
    if root == REDES_ROOT:
        resource_ids = list(roster)
        if any("," in resource_id for resource_id in resource_ids):
            raise ScheduleError("O OFS retornou um identificador de técnico incompatível com a consulta de calendários em lote.")
        batches = [resource_ids[index:index + CALENDAR_RESOURCE_BATCH_SIZE]
                   for index in range(0, len(resource_ids), CALENDAR_RESOURCE_BATCH_SIZE)]
        include_children = "none"
    for batch in batches:
        for resource_id, work_date, item in _calendar_items(api, batch, dates, include_children=include_children):
            if resource_id in roster:
                week, index = dates[work_date]
                days = weeks[week].setdefault(resource_id, [None] * 7)
                days[index] = _planned_day(item)

    if not any(weeks.values()):
        raise ScheduleError("O OFS não retornou calendários para os técnicos da hierarquia local.")
    return {
        week: [{**technician, "days": calendar.get(tech_id, [None] * 7)}
               for tech_id, technician in roster.items()]
        for week, calendar in weeks.items()
    }


def read_monthly_schedule(resource_id, month, *, connection_factory=_connection, api_factory=OFSOperationalAPI):
    with closing(connection_factory()) as conn, closing(conn.cursor(dictionary=True)) as cur:
        cur.execute("""
            SELECT resource_id, resource_type, status FROM ofs_resource_hierarchy
            WHERE root_resource_id = %s AND resource_id = %s
        """, (CASA_CLIENTE_ROOT, resource_id))
        tech = cur.fetchone()
        active_at_home = (tech and tech["resource_id"] == resource_id and _text(tech["status"]).lower() == "active"
                          and _text(tech["resource_type"]).upper() in TECHNICIAN_RESOURCE_TYPES)
        if not active_at_home:
            cur.execute("""
                SELECT payload_json FROM ofs_technician_schedule_snapshot
                WHERE root_resource_id = %s AND week_start = %s
            """, (REDES_ROOT, monday(operational_today())))
            published = cur.fetchone()
            if not published or not any(row["id"] == resource_id for row in json.loads(published["payload_json"])):
                return None

    dates = {date(month.year, month.month, day).isoformat(): None
             for day in range(1, monthrange(month.year, month.month)[1] + 1)}
    for _, work_date, item in _calendar_items(api_factory(), (resource_id,), dates, include_children="none"):
        dates[work_date] = _planned_day(item)
    return dates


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
            """, (CASA_CLIENTE_ROOT,))
            hierarchy = {row["resource_id"]: row for row in cur.fetchall()}
            conn.commit()
            api = api_factory()
            home_weeks = collect_weeks(api, CASA_CLIENTE_ROOT, start, hierarchy)
            network_hierarchy = _network_hierarchy(api)
            network_weeks = collect_weeks(api, REDES_ROOT, start, network_hierarchy)
            # A technician who moved to Redes may still be in the local Casa e Cliente hierarchy.
            home_weeks = {week: [row for row in rows if row["id"] not in network_hierarchy]
                          for week, rows in home_weeks.items()}
            by_division = {CASA_CLIENTE_ROOT: home_weeks, REDES_ROOT: network_weeks}
            cur.execute("SELECT IS_USED_LOCK(%s) = CONNECTION_ID() AS owned", (LOCK_NAME,))
            if cur.fetchone()["owned"] != 1:
                raise ScheduleError("A sincronização perdeu o bloqueio antes de publicar.")
            cur.execute("""
                DELETE FROM ofs_technician_schedule_snapshot
                WHERE root_resource_id IN (%s, %s)
            """, tuple(SCHEDULE_DIVISIONS))
            cur.executemany("""
                INSERT INTO ofs_technician_schedule_snapshot (root_resource_id, week_start, payload_json, published_at)
                VALUES (%s, %s, %s, UTC_TIMESTAMP(6))
            """, [(root, week, json.dumps(rows, ensure_ascii=False))
                  for root, weeks in by_division.items() for week, rows in weeks.items()])
            conn.commit()
            return sum(len(weeks[start]) for weeks in by_division.values())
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
            SELECT MIN(published_at) AS published_at FROM ofs_technician_schedule_snapshot
            WHERE week_start = %s AND root_resource_id IN (%s, %s)
            HAVING COUNT(*) = %s
        """, (week, *SCHEDULE_DIVISIONS, len(SCHEDULE_DIVISIONS)))
        row = cur.fetchone()
    return {"running": running, "remaining_seconds": remaining,
            "published_at": _utc_timestamp(row["published_at"]) if row else None}


def read_schedule(week: date, *, connection_factory=_connection):
    with closing(connection_factory()) as conn, closing(conn.cursor(dictionary=True)) as cur:
        cur.execute("""
            SELECT root_resource_id, payload_json, published_at FROM ofs_technician_schedule_snapshot
            WHERE week_start = %s AND root_resource_id IN (%s, %s)
        """, (week, *SCHEDULE_DIVISIONS))
        snapshots = cur.fetchall()
    technicians = [{**tech, "division": row["root_resource_id"]}
                   for row in snapshots for tech in json.loads(row["payload_json"])]
    return {
        "dates": week_dates(week),
        "published_at": _utc_timestamp(min(row["published_at"] for row in snapshots)) if snapshots else None,
        "published_divisions": [row["root_resource_id"] for row in snapshots],
        "technicians": technicians,
    }
