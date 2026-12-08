"""Tests du traitement des profils GitHub (file `profiles.requests`).

Unitaires : choix des repos et des liens, détection d'un compte introuvable (sans base ni réseau).
Intégration : file d'attente et écriture en base, avec le VRAI schéma de GitRepoSetup (05_schema_profiles.sql). Activés par
PROFILES_TEST_DB=1 + POSTGRES_* (BASE JETABLE : les tests créent des lignes et ne nettoient que les leurs)."""
import os
import sys
import threading

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
os.environ.setdefault("GITHUB_TOKEN", "fake_token_for_tests")

from services import profiles                                           # noqa: E402


def node(i: int, owner: str = "someone", **extra) -> dict:
    return {"id": f"R_{i}", "name": f"repo{i}", "nameWithOwner": f"{owner}/repo{i}", "stargazerCount": 10 * i,
            "createdAt": f"2020-01-{i:02d}T00:00:00Z", **extra}


def user(starred=(), owned=(), watching=()) -> dict:
    return {"login": "pixis-py", "name": "Maelig", "avatarUrl": "https://a/x.png", "url": "https://github.com/Pixis-py",
            "starred": {"edges": [{"starredAt": f"2024-0{k + 1}-01T00:00:00Z", "node": n} for k, n in enumerate(starred)]},
            "owned": {"nodes": list(owned)}, "watching": {"nodes": list(watching)}}


ALL = ("starred", "owned", "watching")


class TestBuildPlan:
    def test_alterne_les_types_de_lien_sous_le_plafond(self):
        u = user(starred=[node(i) for i in (1, 2, 3, 4)], owned=[node(i) for i in (5, 6, 7)], watching=[node(i) for i in (8, 9)])
        repos, links = profiles.build_plan(u, ALL, max_repos=5)
        assert len(repos) == 5
        assert set(repos) == {"R_1", "R_5", "R_8", "R_2", "R_6"}        # un de chaque, puis un deuxième de chacun
        assert {rid for rid, _, _ in links} == set(repos)               # aucun lien vers un repo non retenu

    def test_un_repo_present_dans_deux_listes_compte_une_fois_mais_garde_ses_deux_liens(self):
        shared = node(1)
        repos, links = profiles.build_plan(user(starred=[shared], owned=[shared], watching=[node(2)]), ALL, max_repos=10)
        assert set(repos) == {"R_1", "R_2"}
        assert sorted(rel for rid, rel, _ in links if rid == "R_1") == ["owned", "starred"]

    def test_dates_d_interaction(self):
        _, links = profiles.build_plan(user(starred=[node(1)], owned=[node(2)], watching=[node(3)]), ALL, 10)
        when = {rel: w for _, rel, w in links}
        assert when["starred"] == "2024-01-01T00:00:00Z" and when["owned"] == "2020-01-02T00:00:00Z" and when["watching"] is None

    def test_relations_desactivees_ignorees(self):
        repos, links = profiles.build_plan(user(starred=[node(1)], owned=[node(2)], watching=[node(3)]), ("starred",), 10)
        assert set(repos) == {"R_1"} and [rel for _, rel, _ in links] == ["starred"]

    def test_compte_vide_et_noeuds_nuls(self):
        assert profiles.build_plan(user(), ALL, 50) == ({}, [])
        u = user(owned=[node(1)])
        u["starred"]["edges"] = [None, {"starredAt": None, "node": None}]       # dépôt supprimé côté GitHub
        u["watching"]["nodes"] = [None]
        repos, _ = profiles.build_plan(u, ALL, 50)
        assert set(repos) == {"R_1"}

    def test_plafond_exact(self):
        repos, _ = profiles.build_plan(user(starred=[node(i) for i in range(1, 30)]), ALL, max_repos=7)
        assert len(repos) == 7 and "R_1" in repos                       # les plus récemment mis en favori d'abord


class TestConfig:
    def test_valeur_mal_saisie_ne_plante_pas_le_demarrage(self, monkeypatch):
        import importlib
        import config
        monkeypatch.setenv("PROFILE_POLL_SECONDS", "vingt")
        monkeypatch.setenv("PROFILE_RELATIONS", "starred, bidon ,OWNED,starred")
        importlib.reload(config)
        assert config.PROFILE_POLL_SECONDS == 20 and config.PROFILE_RELATIONS == ("starred", "owned")
        monkeypatch.delenv("PROFILE_POLL_SECONDS"); monkeypatch.delenv("PROFILE_RELATIONS")
        importlib.reload(config)
        assert config.PROFILE_POLL_SECONDS == 20 and config.PROFILE_RELATIONS == ("starred", "owned", "watching")

    def test_poll_minimum(self, monkeypatch):
        import importlib
        import config
        monkeypatch.setenv("PROFILE_POLL_SECONDS", "1")
        importlib.reload(config)
        assert config.PROFILE_POLL_SECONDS == 5
        monkeypatch.delenv("PROFILE_POLL_SECONDS")
        importlib.reload(config)


class FakeClient:
    def __init__(self, data=None, error=None):
        self.data, self.error = data, error

    def execute(self, query, variables, operation_name="x"):
        if self.error:
            raise self.error
        return self.data, {"remaining": 4000, "cost": 1}


class TestFetchProfile:
    def test_utilisateur_introuvable_via_erreur_graphql(self):
        err = RuntimeError("[UserProfile] Erreur GraphQL : [{'type': 'NOT_FOUND', 'message': \"Could not resolve to a User with the login of 'x'.\"}]")
        with pytest.raises(profiles.UserNotFound):
            profiles.fetch_profile(FakeClient(error=err), "x", 50)

    def test_utilisateur_null(self):
        with pytest.raises(profiles.UserNotFound):
            profiles.fetch_profile(FakeClient({"user": None}), "x", 50)

    def test_autres_erreurs_remontent_telles_quelles(self):
        with pytest.raises(RuntimeError, match="HTTP 502"):
            profiles.fetch_profile(FakeClient(error=RuntimeError("[UserProfile] HTTP 502 après 6 tentatives")), "x", 50)

    def test_succes(self):
        u, rl = profiles.fetch_profile(FakeClient({"user": {"login": "x"}}), "x", 50)
        assert u == {"login": "x"} and rl["remaining"] == 4000


# --- intégration ---------------------------------------------------------------------------------------------------

integration = pytest.mark.skipif(os.getenv("PROFILES_TEST_DB") != "1",
                                 reason="PROFILES_TEST_DB=1 + POSTGRES_* (base jetable initialisée par GitRepoSetup)")


def _cleanup():
    """Nettoyage avec un compte ADMIN de test (TEST_ADMIN_USER / TEST_ADMIN_PASSWORD, défaut postgres) : le rôle du collecteur
    n'a volontairement pas DELETE sur le schéma github."""
    import psycopg2
    admin = psycopg2.connect(host=os.getenv("POSTGRES_HOST", "localhost"), port=int(os.getenv("POSTGRES_PORT", "5432")),
                             dbname=os.getenv("POSTGRES_DB", "github_data"),
                             user=os.getenv("TEST_ADMIN_USER", "postgres"), password=os.getenv("TEST_ADMIN_PASSWORD", "postgres"))
    try:
        with admin.cursor() as cur:
            cur.execute("DELETE FROM profiles.profile_repos WHERE login LIKE 'it-%'")
            cur.execute("DELETE FROM profiles.profiles WHERE login LIKE 'it-%'")
            cur.execute("DELETE FROM profiles.requests WHERE login LIKE 'it-%'")
            cur.execute("DELETE FROM github.repository_snapshots WHERE repository_id LIKE 'IT_%'")
            cur.execute("DELETE FROM github.readmes WHERE repository_id LIKE 'IT_%'")
            cur.execute("DELETE FROM github.repositories WHERE id LIKE 'IT_%'")
            cur.execute("UPDATE profiles.requests SET status = 'done' WHERE status IN ('pending', 'running')")
        admin.commit()
    finally:
        admin.close()


@pytest.fixture
def db():
    from database.connection import get_connection
    _cleanup()                                    # base de test : on repart d'une file vide
    conn = get_connection()
    yield conn
    conn.rollback()
    conn.close()
    _cleanup()


def _request(conn, login, max_repos=50):
    with conn.cursor() as cur:
        cur.execute("INSERT INTO profiles.requests (login, max_repos) VALUES (%s, %s) RETURNING id", (login, max_repos))
        rid = cur.fetchone()[0]
    conn.commit()
    return rid


def _status(conn, rid):
    with conn.cursor() as cur:
        cur.execute("SELECT status, n_repos, message FROM profiles.requests WHERE id = %s", (rid,))
        return cur.fetchone()


@integration
class TestQueue:
    def test_claim_prend_la_plus_ancienne_une_seule_fois(self, db):
        first, second = _request(db, "it-a"), _request(db, "it-b")
        got = profiles.claim_next(db)
        assert got["id"] == first and got["login"] == "it-a" and got["max_repos"] == 50
        assert _status(db, first)[0] == "running"
        assert profiles.claim_next(db)["id"] == second
        assert profiles.claim_next(db) is None

    def test_deux_collecteurs_ne_prennent_pas_la_meme_demande(self, db):
        from database.connection import get_connection
        _request(db, "it-concurrent")
        results, barrier = [], threading.Barrier(4)

        def grab():
            c = get_connection()
            try:
                barrier.wait()
                results.append(profiles.claim_next(c))
            finally:
                c.close()

        threads = [threading.Thread(target=grab) for _ in range(4)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        assert sum(1 for r in results if r and r["login"] == "it-concurrent") == 1

    def test_les_demandes_interrompues_sont_remises_en_file(self, db):
        rid = _request(db, "it-restart")
        profiles.claim_next(db)
        assert profiles.requeue_running(db) >= 1
        status, _, message = _status(db, rid)
        assert status == "pending" and "restart" in message

    def test_une_seule_demande_active_par_login(self, db):
        import psycopg2
        _request(db, "it-dup")
        with pytest.raises(psycopg2.errors.UniqueViolation):
            _request(db, "it-dup")
        db.rollback()


@integration
class TestProcess:
    def _patch(self, monkeypatch, data, readme_calls):
        monkeypatch.setattr(profiles, "fetch_profile", lambda client, login, first: (data, {"remaining": 4000, "cost": 1}))

        def fake_readme(conn, repo, client, monitor):
            readme_calls.append(repo["full_name"])
            from services.historical import _upsert_readme
            _upsert_readme(conn, repo["id"], "sha-" + repo["id"], "# README " + repo["name"])
            return "sha-" + repo["id"]
        monkeypatch.setattr(profiles, "collect_readme_for_repo", fake_readme)
        monkeypatch.setattr(profiles, "start_worker", lambda: None)
        monkeypatch.setattr(profiles, "RateLimitMonitor", lambda: type("M", (), {"record": lambda *a: None, "check_and_wait": lambda *a: None})())

    def test_flux_complet(self, db, monkeypatch):
        calls: list[str] = []
        starred = [node(1, "it_o", id="IT_1"), node(2, "it_o", id="IT_2")]
        owned = [node(3, "it_o", id="IT_3"), starred[0]]
        data = user(starred=starred, owned=owned, watching=[node(4, "it_o", id="IT_4")])
        # un repo déjà connu de la base (suivi par le watcher) : il ne doit être ni réécrit ni re-collecté
        with db.cursor() as cur:
            cur.execute("INSERT INTO github.repositories (id, name, full_name, stars) VALUES ('IT_2', 'repo2', 'it_o/repo2', 5000)")
        db.commit()
        self._patch(monkeypatch, data, calls)
        rid = _request(db, "it-flow")
        worker = profiles.ProfileWorker()
        assert worker.process_next() is True
        status, n, message = _status(db, rid)
        assert status == "done" and n == 4, message
        assert sorted(calls) == ["it_o/repo1", "it_o/repo3", "it_o/repo4"]            # IT_2 existait déjà
        with db.cursor() as cur:
            cur.execute("SELECT stars FROM github.repositories WHERE id = 'IT_2'")
            assert cur.fetchone()[0] == 5000                                           # intact
            cur.execute("SELECT repository_id, relation FROM profiles.profile_repos WHERE login = 'it-flow' ORDER BY 1, 2")
            assert cur.fetchall() == [("IT_1", "owned"), ("IT_1", "starred"), ("IT_2", "starred"), ("IT_3", "owned"), ("IT_4", "watching")]
            cur.execute("SELECT display_name, request_id FROM profiles.profiles WHERE login = 'it-flow'")
            assert cur.fetchone() == ("Maelig", rid)
            cur.execute("SELECT count(*) FROM github.readmes WHERE repository_id IN ('IT_1','IT_3','IT_4')")
            assert cur.fetchone()[0] == 3
        assert worker.process_next() is False                                          # file vide

        # Nouvelle synchronisation : les liens sont REMPLACÉS (un repo « dé-étoilé » disparaît), rien n'est dupliqué
        self._patch(monkeypatch, user(starred=[starred[1]]), calls)
        rid2 = _request(db, "it-flow")
        assert worker.process_next() is True and _status(db, rid2)[:2] == ("done", 1)
        with db.cursor() as cur:
            cur.execute("SELECT repository_id, relation FROM profiles.profile_repos WHERE login = 'it-flow'")
            assert cur.fetchall() == [("IT_2", "starred")]

    def test_nom_deja_pris_par_un_autre_repo_est_ignore_sans_faire_echouer_la_demande(self, db, monkeypatch):
        """Repo supprimé puis recréé : même owner/repo, autre id. full_name est UNIQUE : on l'écarte au lieu de tout perdre."""
        with db.cursor() as cur:
            cur.execute("INSERT INTO github.repositories (id, name, full_name, stars) VALUES ('IT_OLD', 'dup', 'it_o/dup', 500)")
        db.commit()
        data = user(starred=[node(1, "it_o", id="IT_1"), {**node(2, "it_o", id="IT_NEW"), "name": "dup", "nameWithOwner": "it_o/dup"}])
        calls: list[str] = []
        self._patch(monkeypatch, data, calls)
        rid = _request(db, "it-dupname")
        assert profiles.ProfileWorker().process_next() is True
        status, n, message = _status(db, rid)
        assert status == "done" and n == 1 and "skipped" in message, message
        with db.cursor() as cur:
            cur.execute("SELECT repository_id FROM profiles.profile_repos WHERE login = 'it-dupname'")
            assert cur.fetchall() == [("IT_1",)]
            cur.execute("SELECT count(*) FROM github.repositories WHERE id = 'IT_NEW'")
            assert cur.fetchone()[0] == 0

    def test_compte_introuvable_donne_failed(self, db, monkeypatch):
        def missing(client, login, first):
            raise profiles.UserNotFound(login)
        monkeypatch.setattr(profiles, "fetch_profile", missing)
        rid = _request(db, "it-ghost")
        assert profiles.ProfileWorker().process_next() is True
        status, _, message = _status(db, rid)
        assert status == "failed" and "not found" in message

    def test_erreur_github_donne_failed_sans_rien_ecrire(self, db, monkeypatch):
        def boom(client, login, first):
            raise RuntimeError("[UserProfile] HTTP 502 après 6 tentatives")
        monkeypatch.setattr(profiles, "fetch_profile", boom)
        rid = _request(db, "it-boom")
        assert profiles.ProfileWorker().process_next() is True
        status, _, message = _status(db, rid)
        assert status == "failed" and "HTTP 502" in message
        with db.cursor() as cur:
            cur.execute("SELECT count(*) FROM profiles.profiles WHERE login = 'it-boom'")
            assert cur.fetchone()[0] == 0
        # le même login peut être redemandé ensuite (la demande échouée n'est plus active)
        assert _request(db, "it-boom") > rid


class TestWorkerLoop:
    def test_schema_absent_ne_fait_pas_tomber_le_thread(self, monkeypatch):
        """Collecteur déployé AVANT GitRepoSetup : on le dit une fois (log) et on réessaie, sans exception ni arrêt."""
        import psycopg2.errors
        monkeypatch.setattr(profiles, "get_connection", lambda: (_ for _ in ()).throw(psycopg2.OperationalError("down")))
        worker = profiles.ProfileWorker()
        calls = []

        def missing_schema():
            calls.append(1)
            if len(calls) >= 3:
                worker.stop()
            raise psycopg2.errors.UndefinedTable("relation profiles.requests does not exist")

        monkeypatch.setattr(worker, "process_next", missing_schema)
        monkeypatch.setattr(profiles, "PROFILE_POLL_SECONDS", 0)
        worker._stop_event.wait = lambda t=None: False                       # pas d'attente réelle
        worker.run()                                                          # doit revenir proprement
        assert len(calls) == 3

    def test_erreur_inattendue_ne_tue_pas_le_thread(self, monkeypatch):
        monkeypatch.setattr(profiles, "get_connection", lambda: (_ for _ in ()).throw(RuntimeError("x")))
        worker = profiles.ProfileWorker()
        calls = []

        def flaky():
            calls.append(1)
            if len(calls) >= 2:
                worker.stop()
            raise ValueError("boom")

        monkeypatch.setattr(worker, "process_next", flaky)
        worker._stop_event.wait = lambda t=None: False
        worker.run()
        assert len(calls) == 2

    def test_desactivation(self, monkeypatch):
        monkeypatch.setattr(profiles, "PROFILE_ENABLED", False)
        assert profiles.start_worker() is None


@integration
def test_le_thread_traite_une_demande_de_bout_en_bout(db, monkeypatch):
    """Le vrai thread (pas seulement process_next) : une demande `pending` passe à `done` toute seule."""
    import time
    data = user(starred=[node(1, "it_o", id="IT_9")])
    monkeypatch.setattr(profiles, "fetch_profile", lambda c, login, first: (data, {"remaining": 4000, "cost": 1}))
    monkeypatch.setattr(profiles, "collect_readme_for_repo", lambda conn, repo, client, monitor: None)
    monkeypatch.setattr(profiles, "PROFILE_POLL_SECONDS", 0.2)
    rid = _request(db, "it-thread")
    worker = profiles.ProfileWorker()
    worker.start()
    try:
        deadline = time.time() + 15
        while time.time() < deadline and _status(db, rid)[0] != "done":
            db.rollback()
            time.sleep(0.2)
    finally:
        worker.stop()
        worker.join(timeout=5)
    assert _status(db, rid)[:2] == ("done", 1) and not worker.is_alive()
