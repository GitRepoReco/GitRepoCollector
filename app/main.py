import logging
import signal
import sys
import types

from config import LOG_LEVEL
from database.schema import initialize_schemas
from monitoring.heartbeat import heartbeat
from services.historical import HistoricalCollector
from services.profiles import start_worker as start_profile_worker
from services.watcher import WatcherService


def _configure_logging() -> None:
    logging.basicConfig(
        level=getattr(logging, LOG_LEVEL, logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )


def _handle_shutdown(signum: int, frame: types.FrameType | None) -> None:
    logging.getLogger(__name__).info("Signal %d reçu — arrêt propre.", signum)
    heartbeat.stop()
    sys.exit(0)


def main() -> None:
    _configure_logging()
    logger = logging.getLogger(__name__)
    heartbeat.start()

    signal.signal(signal.SIGTERM, _handle_shutdown)
    signal.signal(signal.SIGINT, _handle_shutdown)

    logger.info("=== GitHub GraphQL Collector démarré ===")

    logger.info("Initialisation/validation des schemas PostgreSQL...")
    heartbeat.update_phase("initializing_database")
    initialize_schemas()

    # Profils GitHub saisis par un admin : traités en parallèle de la collecte historique (qui peut durer des heures)
    start_profile_worker()

    logger.info("Démarrage de la collecte historique...")
    heartbeat.update_phase("historical_collection")
    HistoricalCollector().collect_all()

    logger.info("Démarrage du mode surveillance continue...")
    heartbeat.update_phase("watching")
    WatcherService().run()


if __name__ == "__main__":
    main()
