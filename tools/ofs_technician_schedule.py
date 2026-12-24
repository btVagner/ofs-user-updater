"""Prepare, synchronize or export planned shifts from OFS."""

import argparse
import sys
from contextlib import closing
from pathlib import Path

from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def prepare_schema(apply):
    from database.connection import get_connection
    from services.ofs_technician_schedule_service import PERMISSION

    with closing(get_connection()) as conn, closing(conn.cursor()) as cur:
        if apply:
            path = ROOT / "database/sql/2026_ofs_technician_schedule_apply.sql"
            for statement in path.read_text(encoding="utf-8").split(";"):
                if statement.strip():
                    cur.execute(statement)
        cur.execute("""
            SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME IN ('ofs_technician_schedule_snapshot', 'ofs_technician_schedule_month_snapshot')
        """)
        if dict(cur.fetchall()) != {"ofs_technician_schedule_snapshot": "InnoDB", "ofs_technician_schedule_month_snapshot": "InnoDB"}:
            raise RuntimeError("Tabela da escala semanal ou mensal ausente ou incompatível.")
        cur.execute("SELECT root_resource_id, week_start, payload_json, published_at FROM ofs_technician_schedule_snapshot LIMIT 0")
        cur.fetchall()
        cur.execute("SELECT root_resource_id, month_start, payload_json, published_at FROM ofs_technician_schedule_month_snapshot LIMIT 0")
        cur.fetchall()
        cur.execute("SELECT last_manual_started_at FROM ofs_technician_schedule_control WHERE id = 1")
        if cur.fetchone() is None:
            raise RuntimeError("Controle de atualização manual da escala não inicializado.")
        cur.execute("SELECT COUNT(*) FROM permissoes WHERE recurso = %s", (PERMISSION,))
        if cur.fetchone()[0] != 1:
            raise RuntimeError("Permissão da escala ausente ou duplicada.")
        conn.commit()


def _month_arg(value):
    from services.ofs_technician_schedule_service import parse_month

    try:
        return parse_month(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Informe o mês no formato AAAA-MM.") from exc


def show_progress(batch, total):
    if batch == 1 or batch % 8 == 0 or batch == total:
        print(f"Lotes consultados: {batch}/{total}.", flush=True)


def export_month(month, output, division):
    from services.ofs_technician_operational_service import operational_today
    from services.ofs_technician_schedule_export import export_schedule
    from services.ofs_technician_schedule_service import (
        SCHEDULE_DIVISIONS, ScheduleError, collect_month_schedule, monday, read_schedule,
    )

    if output.exists():
        raise ScheduleError("O arquivo de destino já existe. Escolha outro com --output.")
    current = read_schedule(monday(operational_today()))
    scopes = {division} if division else set(SCHEDULE_DIVISIONS)
    if not scopes.issubset(current["published_divisions"]):
        raise ScheduleError("A escala da semana atual precisa estar publicada para as operações selecionadas.")
    technicians = [tech for tech in current["technicians"] if tech["division"] in scopes]

    print(f"Consultando {len(technicians)} técnicos do cadastro publicado para {month:%m/%Y}.", flush=True)
    monthly = collect_month_schedule(month, technicians, on_progress=show_progress)
    workbook = export_schedule(monthly)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("xb") as file:
        try:
            file.write(workbook.getbuffer())
        except OSError:
            file.close()
            output.unlink()
            raise
    unavailable = sum(bool(tech.get("calendar_unavailable")) for tech in monthly["technicians"])
    print(f"XLSX salvo em {output}. Técnicos com calendário indisponível: {unavailable}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--apply", action="store_true", help="Cria tabela e permissão, sem conceder acesso a perfis.")
    modes.add_argument("--validate", action="store_true", help="Confere tabela e permissão, sem consultar o OFS.")
    modes.add_argument("--sync", action="store_true", help="Atualiza as duas semanas da escala.")
    modes.add_argument("--publish-month", type=_month_arg, metavar="AAAA-MM", help="Publica o mês na tela da Escala.")
    modes.add_argument("--export-month", type=_month_arg, metavar="AAAA-MM", help="Exporta o mês para XLSX.")
    parser.add_argument("--division", choices=("02", "REDES"), help="Limita a exportação à operação selecionada.")
    parser.add_argument("--output", type=Path, help="Caminho do XLSX mensal.")
    args = parser.parse_args()
    if args.export_month is None and (args.output or args.division):
        parser.error("--output e --division são usados com --export-month.")
    load_dotenv(ROOT / ".env")

    if args.export_month:
        from services.ofs_technician_operational_service import sanitize_operational_error

        suffix = f"-{args.division.lower()}" if args.division else ""
        target = args.output or ROOT / "instance" / "exports" / f"escala-tecnicos-{args.export_month:%Y-%m}{suffix}.xlsx"
        try:
            export_month(args.export_month, target, args.division)
        except Exception as exc:
            parser.exit(1, f"Falha ao exportar a escala mensal: {sanitize_operational_error(exc)}\n")
    elif args.publish_month:
        from services.ofs_technician_operational_service import sanitize_operational_error
        from services.ofs_technician_schedule_service import sync_month_schedule

        try:
            count = sync_month_schedule(args.publish_month, on_progress=show_progress)
        except Exception as exc:
            parser.exit(1, f"Falha ao publicar a escala mensal: {sanitize_operational_error(exc)}\n")
        if count is None:
            print("Uma sincronização da escala já está em andamento.")
        else:
            print(f"Escala de {args.publish_month:%m/%Y} publicada para {count} técnicos.")
    elif args.sync:
        from services.ofs_technician_operational_service import sanitize_operational_error
        from services.ofs_technician_schedule_service import sync_schedule
        try:
            count = sync_schedule()
        except Exception as exc:
            parser.exit(1, f"Falha ao sincronizar a escala: {sanitize_operational_error(exc)}\n")
        if count is None:
            print("Uma sincronização da escala já está em andamento.")
        else:
            print(f"Escala publicada para {count} técnicos na semana atual e na próxima.")
    else:
        prepare_schema(args.apply)
        print("Tabela e permissão da escala validadas.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
