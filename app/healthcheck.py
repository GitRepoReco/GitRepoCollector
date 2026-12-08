import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import psycopg2


def _read_heartbeat(path: Path, max_age_seconds: float) -> dict[str, Any]:
    if not path.exists():
        raise RuntimeError(f"Heartbeat introuvable : {path}")

    with path.open(encoding="utf-8") as heartbeat_file:
        heartbeat = json.load(heartbeat_file)

    timestamp = heartbeat.get("timestamp")
    if not isinstance(timestamp, (int, float)):
        raise RuntimeError("Heartbeat invalide : timestamp manquant")

    age = time.time() - timestamp
    if age < -5:
        raise RuntimeError(f"Heartbeat situé dans le futur de {-age:.1f}s")
    if age > max_age_seconds:
        raise RuntimeError(
            f"Heartbeat expiré : {age:.1f}s > {max_age_seconds:.1f}s"
        )

    pid = heartbeat.get("pid")
    if not isinstance(pid, int) or pid <= 0:
        raise RuntimeError("Heartbeat invalide : PID manquant")

    os.kill(pid, 0)
    return heartbeat


def _check_database() -> None:
    with psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "github_data"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres"),
        connect_timeout=int(os.getenv("HEALTHCHECK_DB_TIMEOUT_SECONDS", "4")),
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    to_regclass('github.repositories'),
                    to_regclass('monitoring.rate_limit_usage')
                """
            )
            schemas = cursor.fetchone()
            if not schemas or any(schema is None for schema in schemas):
                raise RuntimeError("Schémas applicatifs incomplets")


def check_health() -> dict[str, Any]:
    heartbeat = _read_heartbeat(
        Path(
            os.getenv(
                "HEARTBEAT_FILE",
                "/tmp/git-repo-collector-heartbeat.json",
            )
        ),
        float(os.getenv("HEALTHCHECK_MAX_AGE_SECONDS", "60")),
    )
    _check_database()
    return heartbeat


def main() -> None:
    try:
        heartbeat = check_health()
    except (OSError, ValueError, json.JSONDecodeError, psycopg2.Error, RuntimeError) as exc:
        print(f"Collector unhealthy: {exc}", file=sys.stderr)
        raise SystemExit(1)

    print(
        f"Collector healthy: phase={heartbeat.get('phase', 'unknown')}, "
        f"pid={heartbeat['pid']}"
    )


if __name__ == "__main__":
    main()
