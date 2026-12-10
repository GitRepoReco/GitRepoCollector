import os
import logging

from dotenv import load_dotenv

load_dotenv()


def _require(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(f"Variable d'environnement manquante : {name}")
    return value


GITHUB_TOKEN: str = _require("GITHUB_TOKEN")

POSTGRES_HOST: str = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT: int = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB: str = os.getenv("POSTGRES_DB", "github_data")
POSTGRES_USER: str = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD: str = os.getenv("POSTGRES_PASSWORD", "postgres")

PAGE_SIZE: int = int(os.getenv("PAGE_SIZE", "100"))
MAX_REPOSITORIES: int = int(os.getenv("MAX_REPOSITORIES", "0"))
POLL_INTERVAL_SECONDS: int = int(os.getenv("POLL_INTERVAL_SECONDS", "300"))

# Seuils de stars pour les passes successives, du plus élevé au plus bas
STAR_TIERS: list[int] = sorted(
    [int(x.strip()) for x in os.getenv(
        "STAR_TIERS", "10000"
    ).split(",")],
    reverse=True,
)

LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO").upper()

GITHUB_GRAPHQL_URL: str = "https://api.github.com/graphql"

# Profils GitHub : le collecteur traite les demandes de la table profiles.requests (créées via l'API de l'analyseur)
PROFILE_ENABLED: bool = os.getenv("PROFILE_ENABLED", "1").strip().lower() not in ("0", "false", "no", "off")
def _poll_seconds() -> int:
    try:
        return max(5, int(os.getenv("PROFILE_POLL_SECONDS", "20")))
    except ValueError:        # valeur mal saisie : défaut, sans empêcher le collecteur de démarrer
        return 20


PROFILE_POLL_SECONDS: int = _poll_seconds()
# Liens récupérés pour un profil : repos mis en favori (starred), possédés hors forks (owned), suivis (watching)
PROFILE_RELATIONS: tuple[str, ...] = tuple(
    r for r in dict.fromkeys(x.strip().lower() for x in os.getenv("PROFILE_RELATIONS", "starred,owned,watching").split(","))
    if r in ("starred", "owned", "watching")
)

# Automatic refresh of the profiles already synchronized: a profile whose last synchronization is older than PROFILE_REFRESH_DAYS gets a
# new request (same queue as the manual ones). 0 disables it. At most PROFILE_REFRESH_BATCH requests are created per check
# (every PROFILE_REFRESH_CHECK_SECONDS), which bounds the GitHub quota used.
def _int_env(name: str, default: int, minimum: int) -> int:
    try:
        return max(minimum, int(os.getenv(name, str(default))))
    except ValueError:        # badly typed value: default, without preventing the collector from starting
        return default


PROFILE_REFRESH_DAYS: int = _int_env("PROFILE_REFRESH_DAYS", 7, 0)
PROFILE_REFRESH_BATCH: int = _int_env("PROFILE_REFRESH_BATCH", 5, 1)
PROFILE_REFRESH_CHECK_SECONDS: int = _int_env("PROFILE_REFRESH_CHECK_SECONDS", 600, 30)
