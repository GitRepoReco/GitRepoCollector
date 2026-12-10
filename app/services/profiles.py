"""Profils GitHub : traite la file de demandes `profiles.requests` (créées par un administrateur via l'API de l'analyseur).

Pour chaque demande, le collecteur récupère les repos du compte (mis en favori, possédés hors forks, suivis), écrit les
NOUVEAUX dans github.repositories / github.readmes comme tous les autres (l'encodeur les vectorise ensuite sans rien changer),
puis remplit profiles.profiles et profiles.profile_repos et termine la demande (done / failed).

Les deux côtés ne communiquent que par la base : le thread ProfileWorker interroge la table toutes les PROFILE_POLL_SECONDS
et prend la plus ancienne demande `pending` (FOR UPDATE SKIP LOCKED : jamais deux fois la même).

Essai à blanc, sans rien écrire en base (utile pour vérifier la requête GraphQL sur un vrai compte) :
    python -m services.profiles <login> [max_repos]        (depuis le dossier du code : /app dans le conteneur)
"""
import logging
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

import psycopg2
import psycopg2.errors

import time

from config import (PROFILE_ENABLED, PROFILE_POLL_SECONDS, PROFILE_REFRESH_BATCH, PROFILE_REFRESH_CHECK_SECONDS,
                    PROFILE_REFRESH_DAYS, PROFILE_RELATIONS)
from database.connection import get_connection
from github.client import GitHubGraphQLClient
from github.queries import QUERY_USER_PROFILE
from monitoring.rate_limit import RateLimitMonitor
from services.historical import (
    _create_snapshot_if_missing,
    _parse_repo,
    _update_repo_commit_state,
    _upsert_repositories,
    collect_readme_for_repo,
)

logger = logging.getLogger(__name__)

DBConn = Any
RELATION_ORDER = ("starred", "owned", "watching")
README_WORKERS = 4
MAX_MESSAGE = 500


class UserNotFound(Exception):
    pass


# ============================================================
# GitHub : lecture d'un profil
# ============================================================

def fetch_profile(client: GitHubGraphQLClient, login: str, first: int) -> tuple[dict, dict]:
    """(noeud `user` GraphQL, rate_limit). Lève UserNotFound si le compte n'existe pas (ou n'est pas un utilisateur)."""
    try:
        data, rate_limit = client.execute(QUERY_USER_PROFILE, {"login": login, "first": first}, "UserProfile")
    except RuntimeError as exc:
        if "NOT_FOUND" in str(exc) or "Could not resolve to a User" in str(exc):
            raise UserNotFound(login) from None
        raise
    user = data.get("user")
    if not user:
        raise UserNotFound(login)
    return user, rate_limit


def extract_candidates(user: dict, relations: tuple[str, ...]) -> dict[str, list[tuple[dict, str | None]]]:
    """Par type de lien : liste de (noeud repo, date de l'interaction si GitHub la donne), du plus récent au plus ancien."""
    out: dict[str, list[tuple[dict, str | None]]] = {}
    if "starred" in relations:
        edges = (user.get("starred") or {}).get("edges") or []
        out["starred"] = [(e["node"], e.get("starredAt")) for e in edges if e and e.get("node")]
    if "owned" in relations:
        nodes = (user.get("owned") or {}).get("nodes") or []
        out["owned"] = [(n, n.get("createdAt")) for n in nodes if n]
    if "watching" in relations:
        nodes = (user.get("watching") or {}).get("nodes") or []
        out["watching"] = [(n, None) for n in nodes if n]
    return out


def build_plan(user: dict, relations: tuple[str, ...], max_repos: int) -> tuple[dict[str, dict], list[tuple[str, str, str | None]]]:
    """Choisit au plus `max_repos` repos DISTINCTS en alternant les types de lien (un favori, un possédé, un suivi, ...) pour
    qu'aucun ne monopolise le plafond, puis liste TOUS les liens des repos retenus.
    Retourne ({repo_id: repo_parsé}, [(repo_id, relation, date_interaction)])."""
    candidates = extract_candidates(user, relations)
    order = [r for r in RELATION_ORDER if r in candidates]
    chosen: dict[str, dict] = {}
    depth = 0
    while len(chosen) < max_repos and any(depth < len(candidates[r]) for r in order):
        for relation in order:
            if depth < len(candidates[relation]) and len(chosen) < max_repos:
                node = candidates[relation][depth][0]
                if node.get("id") and node["id"] not in chosen:
                    chosen[node["id"]] = _parse_repo(node)
        depth += 1
    links: list[tuple[str, str, str | None]] = []
    for relation in order:
        seen: set[str] = set()
        for node, when in candidates[relation]:
            rid = node.get("id")
            if rid in chosen and rid not in seen:
                seen.add(rid)
                links.append((rid, relation, when))
    return chosen, links


# ============================================================
# Base : file de demandes et résultat
# ============================================================

def requeue_running(conn: DBConn) -> int:
    """Au démarrage : une demande restée `running` appartenait à un collecteur arrêté en cours de route -> on la refait."""
    with conn.cursor() as cur:
        cur.execute("UPDATE profiles.requests SET status = 'pending', started_at = NULL, "
                    "message = 'requeued after a collector restart' WHERE status = 'running'")
        n = cur.rowcount
    conn.commit()
    return n


def claim_next(conn: DBConn) -> dict | None:
    """Prend la plus ancienne demande `pending` et la passe en `running` (atomique ; jamais deux fois la même)."""
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE profiles.requests SET status = 'running', started_at = now(), message = NULL "
            "WHERE id = (SELECT id FROM profiles.requests WHERE status = 'pending' "
            "            ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1) "
            "RETURNING id, login, max_repos")
        row = cur.fetchone()
    conn.commit()
    return None if row is None else {"id": row[0], "login": row[1], "max_repos": row[2]}


def finish_request(conn: DBConn, request_id: int, status: str, n_repos: int | None, message: str | None) -> None:
    with conn.cursor() as cur:
        cur.execute("UPDATE profiles.requests SET status = %s, finished_at = now(), n_repos = %s, message = %s WHERE id = %s",
                    (status, n_repos, (message or "")[:MAX_MESSAGE] or None, request_id))
    conn.commit()


REFRESH_RETRY_HOURS = 24          # a profile is never re-requested more than once a day, whatever the previous outcome
REFRESH_REQUESTER = "auto-refresh"


def enqueue_stale_profiles(conn: DBConn, older_than_days: int, batch: int) -> list[str]:
    """Creates a `pending` request for the (at most `batch`) synchronized profiles whose last synchronization is older than
    `older_than_days`, the stalest first. Skipped: a profile that already has an active request, one requested during the last
    REFRESH_RETRY_HOURS hours (a failing account is not retried in a loop), and one whose account GitHub reported as not found
    (only a manual request retries it). The new request reuses the `max_repos` of the profile's last request.
    Returns the logins queued. A concurrent manual request is harmless: the unique index on active requests drops the duplicate."""
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO profiles.requests (login, max_repos, requested_by) "
            "SELECT p.login, COALESCE(last.max_repos, 50), %s "
            "FROM profiles.profiles p "
            "LEFT JOIN LATERAL (SELECT max_repos, status, message, requested_at FROM profiles.requests r "
            "                   WHERE r.login = p.login ORDER BY r.id DESC LIMIT 1) last ON TRUE "
            "WHERE p.synced_at < now() - make_interval(days => %s) "
            "  AND (last.status IS NULL OR last.status IN ('done', 'failed')) "
            "  AND (last.requested_at IS NULL OR last.requested_at < now() - make_interval(hours => %s)) "
            "  AND NOT COALESCE(last.status = 'failed' AND last.message LIKE '%%not found%%', FALSE) "
            "ORDER BY p.synced_at LIMIT %s "
            "ON CONFLICT DO NOTHING RETURNING login",
            (REFRESH_REQUESTER, older_than_days, REFRESH_RETRY_HOURS, batch))
        logins = [r[0] for r in cur.fetchall()]
    conn.commit()
    return logins


def existing_repo_ids(conn: DBConn, ids: list[str]) -> set[str]:
    if not ids:
        return set()
    with conn.cursor() as cur:
        cur.execute("SELECT id FROM github.repositories WHERE id = ANY(%s)", (ids,))
        return {r[0] for r in cur.fetchall()}


def name_conflicts(conn: DBConn, repos: dict[str, dict]) -> set[str]:
    """Ids de `repos` dont le nom complet (owner/repo) est déjà pris en base par un AUTRE id (repo supprimé puis recréé sous le
    même nom, par exemple) : full_name est UNIQUE, les écrire ferait échouer toute la demande."""
    names = [r["full_name"] for r in repos.values()]
    if not names:
        return set()
    with conn.cursor() as cur:
        cur.execute("SELECT full_name, id FROM github.repositories WHERE full_name = ANY(%s)", (names,))
        owner_of = dict(cur.fetchall())
    return {rid for rid, r in repos.items() if owner_of.get(r["full_name"], rid) != rid}


def save_profile(conn: DBConn, request_id: int, login: str, user: dict, links: list[tuple[str, str, str | None]]) -> None:
    """Remplace d'un seul bloc (une transaction) le profil et ses liens : tout ou rien."""
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO profiles.profiles (login, display_name, avatar_url, html_url, request_id, synced_at) "
            "VALUES (%s, %s, %s, %s, %s, now()) "
            "ON CONFLICT (login) DO UPDATE SET display_name = EXCLUDED.display_name, avatar_url = EXCLUDED.avatar_url, "
            "html_url = EXCLUDED.html_url, request_id = EXCLUDED.request_id, synced_at = now()",
            (login, user.get("name"), user.get("avatarUrl"), user.get("url"), request_id))
        cur.execute("DELETE FROM profiles.profile_repos WHERE login = %s", (login,))
        if links:
            cur.executemany("INSERT INTO profiles.profile_repos (login, repository_id, relation, interacted_at) "
                            "VALUES (%s, %s, %s, %s)", [(login, rid, rel, when) for rid, rel, when in links])
    conn.commit()


# ============================================================
# Traitement d'une demande
# ============================================================

def _collect_new_repo(repo: dict, client: GitHubGraphQLClient, monitor: RateLimitMonitor) -> bool:
    """README + stats + état du commit + snapshot, comme la collecte historique. False si ce repo échoue (il reste sans README)."""
    conn = get_connection()
    try:
        commit_sha = collect_readme_for_repo(conn, repo, client, monitor)
        if commit_sha:
            _update_repo_commit_state(conn, repo["id"], commit_sha)
        _create_snapshot_if_missing(conn, repo["id"])
        return True
    except Exception:
        conn.rollback()
        logger.exception("  Profil : README/stats impossibles pour %s — repo gardé sans README.", repo["full_name"])
        return False
    finally:
        conn.close()


def process_request(conn: DBConn, request: dict, client: GitHubGraphQLClient, monitor: RateLimitMonitor) -> tuple[int, str]:
    """Traite une demande déjà prise (`running`). Retourne (nombre de repos, message). Lève UserNotFound ou une erreur GitHub/BDD."""
    login, max_repos = request["login"], request["max_repos"]
    user, rate_limit = fetch_profile(client, login, first=max_repos)
    monitor.record(conn, rate_limit, "UserProfile")
    monitor.check_and_wait(rate_limit)

    repos, links = build_plan(user, PROFILE_RELATIONS, max_repos)
    conflicts = name_conflicts(conn, repos)
    for rid in conflicts:
        logger.warning("  Profil « %s » : %s ignoré (nom déjà utilisé par un autre repo en base).", login, repos[rid]["full_name"])
        del repos[rid]
    links = [link for link in links if link[0] in repos]
    already = existing_repo_ids(conn, list(repos))
    new_repos = [r for rid, r in repos.items() if rid not in already]
    _upsert_repositories(conn, new_repos)                      # seulement les nouveaux : on ne touche pas aux repos déjà suivis
    failed = 0
    if new_repos:
        with ThreadPoolExecutor(max_workers=min(README_WORKERS, len(new_repos))) as pool:
            failed = sum(1 for ok in pool.map(lambda r: _collect_new_repo(r, client, monitor), new_repos) if not ok)
    save_profile(conn, request["id"], login, user, links)

    by_relation = {rel: sum(1 for _, r, _ in links if r == rel) for rel in RELATION_ORDER if rel in PROFILE_RELATIONS}
    message = f"{len(repos)} repositories ({len(new_repos)} new, {len(already)} already known); links: " + \
              ", ".join(f"{n} {rel}" for rel, n in by_relation.items())
    if failed:
        message += f"; {failed} without README"
    if conflicts:
        message += f"; {len(conflicts)} skipped (name already used by another repository)"
    if not repos:
        message = "No public repository found for this account."
    return len(repos), message


class ProfileWorker(threading.Thread):
    """Thread de fond : traite les demandes de profil pendant que la collecte historique / la surveillance tournent."""

    def __init__(self, stop: threading.Event | None = None) -> None:
        super().__init__(name="profile-worker", daemon=True)
        self._stop_event = stop or threading.Event()
        self._client = GitHubGraphQLClient()
        self._monitor = RateLimitMonitor()

    def stop(self) -> None:
        self._stop_event.set()

    def process_next(self) -> bool:
        """Prend et traite UNE demande ; False s'il n'y en avait aucune."""
        conn = get_connection()
        try:
            request = claim_next(conn)
            if request is None:
                return False
            logger.info("Profil « %s » : demande #%d (max %d repos).", request["login"], request["id"], request["max_repos"])
            try:
                n, message = process_request(conn, request, self._client, self._monitor)
                finish_request(conn, request["id"], "done", n, message)
                logger.info("Profil « %s » terminé : %s", request["login"], message)
            except UserNotFound:
                conn.rollback()
                finish_request(conn, request["id"], "failed", None, f"GitHub user '{request['login']}' not found.")
                logger.warning("Profil « %s » : compte GitHub introuvable.", request["login"])
            except Exception as exc:
                conn.rollback()
                logger.exception("Profil « %s » : échec.", request["login"])
                finish_request(conn, request["id"], "failed", None, f"Collection failed: {exc.__class__.__name__}: {exc}")
            return True
        finally:
            conn.close()

    def run(self) -> None:
        logger.info("Traitement des profils GitHub actif (toutes les %ds ; liens : %s).",
                    PROFILE_POLL_SECONDS, ", ".join(PROFILE_RELATIONS) or "aucun")
        try:
            conn = get_connection()
            try:
                n = requeue_running(conn)
            finally:
                conn.close()
            if n:
                logger.info("Profils : %d demande(s) interrompue(s) remise(s) en file.", n)
        except Exception as exc:       # le thread ne doit jamais s'arrêter pour ça : la boucle réessaiera
            logger.warning("Profils : file de demandes inaccessible au démarrage (%s).", exc.__class__.__name__)
        warned = False
        next_refresh = 0.0
        while not self._stop_event.is_set():
            wait = PROFILE_POLL_SECONDS
            try:
                if self.process_next():
                    continue
                warned = False
                if PROFILE_REFRESH_DAYS > 0 and time.monotonic() >= next_refresh:      # only when the queue is empty: manual requests first
                    next_refresh = time.monotonic() + PROFILE_REFRESH_CHECK_SECONDS
                    self.refresh_stale()
            except (psycopg2.errors.UndefinedTable, psycopg2.errors.InvalidSchemaName, psycopg2.errors.InsufficientPrivilege):
                if not warned:       # GitRepoSetup not up to date yet: say it once, without noise or stopping the collector
                    logger.warning("Profiles: `profiles` schema missing or no access rights (05_schema_profiles.sql of GitRepoSetup?). "
                                   "Retrying regularly.")
                    warned = True
                wait = max(PROFILE_POLL_SECONDS, 60)
            except Exception:
                logger.exception("Profiles: unexpected error (the thread keeps running).")
                wait = max(PROFILE_POLL_SECONDS, 60)
            self._stop_event.wait(wait)

    def refresh_stale(self) -> list[str]:
        """Queues the refresh of the profiles that have not been synchronized for PROFILE_REFRESH_DAYS days."""
        conn = get_connection()
        try:
            logins = enqueue_stale_profiles(conn, PROFILE_REFRESH_DAYS, PROFILE_REFRESH_BATCH)
        finally:
            conn.close()
        if logins:
            logger.info("Profiles: automatic refresh queued for %s (not synchronized for %d days or more).", ", ".join(logins), PROFILE_REFRESH_DAYS)
        return logins


def start_worker() -> ProfileWorker | None:
    if not PROFILE_ENABLED:
        logger.info("Traitement des profils GitHub désactivé (PROFILE_ENABLED=0).")
        return None
    worker = ProfileWorker()
    worker.start()
    return worker


if __name__ == "__main__":
    # Essai à blanc : lit le profil sur GitHub et affiche ce qui serait retenu, sans rien écrire en base.
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if len(sys.argv) < 2:
        sys.exit("Usage : python -m services.profiles <login> [max_repos]")
    wanted = int(sys.argv[2]) if len(sys.argv) > 2 else 50
    try:
        node, limit = fetch_profile(GitHubGraphQLClient(), sys.argv[1].lstrip("@").lower(), wanted)
    except UserNotFound:
        sys.exit(f"Compte GitHub introuvable : {sys.argv[1]}")
    plan, plan_links = build_plan(node, PROFILE_RELATIONS, wanted)
    print(f"{node.get('name') or node['login']} — {len(plan)} repos retenus sur {wanted} max "
          f"(quota GitHub restant : {limit.get('remaining')}, coût : {limit.get('cost')})")
    for relation in RELATION_ORDER:
        names = [plan[rid]["full_name"] for rid, rel, _ in plan_links if rel == relation]
        print(f"  {relation:9s} {len(names):3d}  {', '.join(names[:8])}{' ...' if len(names) > 8 else ''}")
