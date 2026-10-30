"""Register/validate the efficiency permission explicitly in the local project DB."""
import argparse
import json
import os
from pathlib import Path

import mysql.connector
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
RESOURCE = "relatorios.eficiencia_operacional"
LABEL = "Relatório Eficiencia Operacional"


def run(apply=False):
    # Same precedence as the app: environment variables override .env.
    load_dotenv(ROOT / ".env")
    host = os.getenv("DB_HOST", "").strip()
    if host.lower() not in {"localhost", "127.0.0.1", "::1"}:
        raise RuntimeError("Este comando aceita somente o banco local (loopback). Nenhuma alteração foi feita.")
    conn = mysql.connector.connect(
        host=host, user=os.getenv("DB_USER"), password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_NAME"), autocommit=False, connection_timeout=10,
    )
    cur = conn.cursor(dictionary=True)
    try:
        cur.execute("SELECT recurso, descricao FROM permissoes WHERE recurso=%s", (RESOURCE,))
        before = cur.fetchall()
        if len(before) > 1:
            raise RuntimeError("Existem permissões duplicadas para este recurso. Nenhuma alteração foi feita.")
        if apply:
            path = ROOT / "database/sql/20261030_ofs_efficiency_report_apply.sql"
            sql = "\n".join(line for line in path.read_text(encoding="utf-8").splitlines()
                            if not line.lstrip().startswith("--"))
            for statement in sql.split(";"):
                if statement.strip():
                    cur.execute(statement)
        cur.execute("SELECT recurso, descricao FROM permissoes WHERE recurso=%s", (RESOURCE,))
        rows = cur.fetchall()
        valid = len(rows) == 1 and rows[0]["descricao"] == LABEL
        if apply:
            if not valid:
                raise RuntimeError("O cadastro da permissão não foi validado; a transação será revertida.")
            conn.commit()
        else:
            conn.rollback()
        return {"mode": "apply" if apply else "validate", "local_database": True,
                "valid": valid, "created": bool(apply and not before and valid),
                "permission": rows[0] if valid else None, "profile_grants_changed": False}
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--validate", action="store_true")
    args = parser.parse_args()
    try:
        result = run(apply=args.apply)
    except mysql.connector.Error:
        parser.exit(1, "Não foi possível acessar o banco local. Confira se o MySQL está ativo e a configuração do projeto.\n")
    except RuntimeError as exc:
        parser.exit(1, str(exc) + "\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["valid"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
