import json
import logging
import os
import threading
import time
from pathlib import Path

logger = logging.getLogger(__name__)


class CollectorHeartbeat:

    def __init__(self, path: Path | None = None, interval: float | None = None) -> None:
        self.path = path or Path(
            os.getenv("HEARTBEAT_FILE", "/tmp/git-repo-collector-heartbeat.json")
        )
        self.interval = interval or float(
            os.getenv("HEARTBEAT_INTERVAL_SECONDS", "15")
        )
        self._phase = "starting"
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._write_locked()
            self._thread = threading.Thread(
                target=self._run,
                name="collector-heartbeat",
                daemon=True,
            )
            self._thread.start()

    def update_phase(self, phase: str) -> None:
        with self._lock:
            self._phase = phase
            self._write_locked()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread is not threading.current_thread():
            self._thread.join(timeout=max(1, self.interval))

    def _run(self) -> None:
        while not self._stop_event.wait(self.interval):
            try:
                with self._lock:
                    self._write_locked()
            except OSError:
                logger.exception("Impossible d'écrire le heartbeat du collector.")

    def _write_locked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        timestamp = time.time()
        payload = {
            "pid": os.getpid(),
            "phase": self._phase,
            "timestamp": timestamp,
            "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(timestamp)),
        }
        temporary_path = self.path.with_name(
            f".{self.path.name}.{os.getpid()}.tmp"
        )
        with temporary_path.open("w", encoding="utf-8") as heartbeat_file:
            json.dump(payload, heartbeat_file)
            heartbeat_file.flush()
            os.fsync(heartbeat_file.fileno())
        temporary_path.replace(self.path)


heartbeat = CollectorHeartbeat()
