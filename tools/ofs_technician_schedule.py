"""Prepare the weekly schedule schema or synchronize planned shifts from OFS."""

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
            SELECT ENGINE FROM information_schema.TABLES
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ofs_technician_schedule_snapshot'
        """)
        if cur.fetchone() != ("InnoDB",):
            raise RuntimeError("Tabela da escala ausente ou incompatível.")
        cur.execute("SELECT root_resource_id, week_start, payload_json, published_at FROM ofs_technician_schedule_snapshot LIMIT 0")
        cur.fetchall()
        cur.execute("SELECT last_manual_started_at FROM ofs_technician_schedule_control WHERE id = 1")
        if cur.fetchone() is None:
            raise RuntimeError("Controle de atualização manual da escala não inicializado.")
        cur.execute("SELECT COUNT(*) FROM permissoes WHERE recurso = %s", (PERMISSION,))
        if cur.fetchone()[0] != 1:
            raise RuntimeError("Permissão da escala ausente ou duplicada.")
        conn.commit()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--apply", action="store_true", help="Cria tabela e permissão, sem conceder acesso a perfis.")
    modes.add_argument("--validate", action="store_true", help="Confere tabela e permissão, sem consultar o OFS.")
    modes.add_argument("--sync", action="store_true", help="Atualiza as duas semanas da escala.")
    args = parser.parse_args()
    load_dotenv(ROOT / ".env")

    if args.sync:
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
