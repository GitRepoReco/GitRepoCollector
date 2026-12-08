import json
import os
import sys
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from healthcheck import _read_heartbeat
from monitoring.heartbeat import CollectorHeartbeat


def test_heartbeat_ecrit_pid_phase_et_timestamp(tmp_path: Path):
    heartbeat_path = tmp_path / "collector.json"
    collector_heartbeat = CollectorHeartbeat(heartbeat_path, interval=60)

    collector_heartbeat.update_phase("historical_collection")

    payload = json.loads(heartbeat_path.read_text(encoding="utf-8"))
    assert payload["pid"] == os.getpid()
    assert payload["phase"] == "historical_collection"
    assert time.time() - payload["timestamp"] < 5


def test_healthcheck_refuse_un_heartbeat_expire(tmp_path: Path):
    heartbeat_path = tmp_path / "collector.json"
    heartbeat_path.write_text(
        json.dumps(
            {
                "pid": os.getpid(),
                "phase": "watching",
                "timestamp": time.time() - 61,
            }
        ),
        encoding="utf-8",
    )

    try:
        _read_heartbeat(heartbeat_path, max_age_seconds=60)
    except RuntimeError as exc:
        assert "expiré" in str(exc)
    else:
        raise AssertionError("Un heartbeat expiré doit être refusé")


def test_healthcheck_valide_un_heartbeat_frais(tmp_path: Path):
    heartbeat_path = tmp_path / "collector.json"
    heartbeat_path.write_text(
        json.dumps(
            {
                "pid": os.getpid(),
                "phase": "watching",
                "timestamp": time.time(),
            }
        ),
        encoding="utf-8",
    )

    with patch("healthcheck.os.kill", return_value=MagicMock()) as kill:
        heartbeat = _read_heartbeat(heartbeat_path, max_age_seconds=60)

    assert heartbeat["phase"] == "watching"
    kill.assert_called_once_with(os.getpid(), 0)
