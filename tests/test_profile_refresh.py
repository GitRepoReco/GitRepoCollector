"""Automatic refresh of the synchronized profiles: which profiles get a new request, and how the worker loop triggers it.

Integration tests (PROFILES_TEST_DB=1 + POSTGRES_*, disposable database initialized by GitRepoSetup) reuse the fixtures of test_profiles.py."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
os.environ.setdefault("GITHUB_TOKEN", "fake_token_for_tests")

from services import profiles                                           # noqa: E402
from .test_profiles import db, integration                              # noqa: E402,F401  (db is a fixture)


def _profile(conn, login, synced_days_ago, last=None, max_repos=50):
    """A synchronized profile; `last` = (status, requested_hours_ago, message) describes its last request (None = no request at all)."""
    with conn.cursor() as cur:
        rid = None
        if last:
            status, hours, message = last
            cur.execute("INSERT INTO profiles.requests (login, status, max_repos, requested_at, message) "
                        "VALUES (%s, %s, %s, now() - make_interval(hours => %s), %s) RETURNING id", (login, status, max_repos, hours, message))
            rid = cur.fetchone()[0]
        cur.execute("INSERT INTO profiles.profiles (login, request_id, synced_at) VALUES (%s, %s, now() - make_interval(days => %s))",
                    (login, rid, synced_days_ago))
    conn.commit()


def _active(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT login, max_repos, requested_by FROM profiles.requests WHERE status = 'pending' AND login LIKE 'it-%' ORDER BY id")
        return cur.fetchall()


@integration
class TestEnqueueStale:
    def test_only_stale_profiles_are_queued_with_their_previous_max_repos(self, db):
        _profile(db, "it-old", 10, ("done", 24 * 10, "ok"), max_repos=80)
        _profile(db, "it-fresh", 2, ("done", 24 * 2, "ok"))
        _profile(db, "it-norequest", 30)                                    # profile without any request row: default 50
        assert profiles.enqueue_stale_profiles(db, 7, 10) == ["it-norequest", "it-old"]        # stalest first
        assert _active(db) == [("it-norequest", 50, "auto-refresh"), ("it-old", 80, "auto-refresh")]

    def test_batch_limit_and_oldest_first(self, db):
        for i, d in enumerate((9, 30, 12)):
            _profile(db, f"it-p{i}", d, ("done", 24 * d, "ok"))
        assert profiles.enqueue_stale_profiles(db, 7, 2) == ["it-p1", "it-p2"]
        assert profiles.enqueue_stale_profiles(db, 7, 2) == ["it-p0"]       # the next check takes the remaining ones

    def test_no_duplicate_when_a_request_is_already_active(self, db):
        _profile(db, "it-busy", 20, ("pending", 1, None))
        _profile(db, "it-running", 20, ("running", 1, None))
        assert profiles.enqueue_stale_profiles(db, 7, 10) == []
        assert profiles.enqueue_stale_profiles(db, 7, 10) == []             # and a second pass changes nothing

    def test_recent_failure_is_not_retried_in_a_loop(self, db):
        _profile(db, "it-failed-now", 20, ("failed", 2, "Collection failed: boom"))
        _profile(db, "it-failed-old", 20, ("failed", 30, "Collection failed: boom"))
        assert profiles.enqueue_stale_profiles(db, 7, 10) == ["it-failed-old"]

    def test_account_not_found_is_left_to_manual_requests(self, db):
        _profile(db, "it-gone", 20, ("failed", 24 * 20, "GitHub user 'it-gone' not found."))
        assert profiles.enqueue_stale_profiles(db, 7, 10) == []

    def test_queued_requests_are_picked_up_like_manual_ones(self, db):
        _profile(db, "it-old", 10, ("done", 24 * 10, "ok"))
        profiles.enqueue_stale_profiles(db, 7, 10)
        got = profiles.claim_next(db)
        assert got["login"] == "it-old" and got["max_repos"] == 50


class TestWorkerRefresh:
    def _worker(self, monkeypatch, process_results):
        """Worker whose queue answers `process_results` in turn (then stops) and whose refresh is counted."""
        monkeypatch.setattr(profiles, "get_connection", lambda: (_ for _ in ()).throw(RuntimeError("no db")))
        worker = profiles.ProfileWorker()
        calls = {"process": 0, "refresh": 0}

        def process_next():
            calls["process"] += 1
            if calls["process"] > len(process_results):
                worker.stop()
                return False
            return process_results[calls["process"] - 1]

        def refresh_stale():
            calls["refresh"] += 1
            return []

        monkeypatch.setattr(worker, "process_next", process_next)
        monkeypatch.setattr(worker, "refresh_stale", refresh_stale)
        worker._stop_event.wait = lambda t=None: False
        return worker, calls

    def test_refresh_runs_only_when_the_queue_is_empty_and_not_on_every_pass(self, monkeypatch):
        monkeypatch.setattr(profiles, "PROFILE_REFRESH_DAYS", 7)
        monkeypatch.setattr(profiles, "PROFILE_REFRESH_CHECK_SECONDS", 600)
        worker, calls = self._worker(monkeypatch, [True, True, False, False, False])
        worker.run()
        assert calls["refresh"] == 1                      # two requests processed first, then one check, then the interval holds

    def test_refresh_disabled_with_zero_days(self, monkeypatch):
        monkeypatch.setattr(profiles, "PROFILE_REFRESH_DAYS", 0)
        worker, calls = self._worker(monkeypatch, [False, False])
        worker.run()
        assert calls["refresh"] == 0

    def test_refresh_error_does_not_kill_the_thread(self, monkeypatch):
        monkeypatch.setattr(profiles, "PROFILE_REFRESH_DAYS", 7)
        monkeypatch.setattr(profiles, "PROFILE_REFRESH_CHECK_SECONDS", 600)
        worker, calls = self._worker(monkeypatch, [False, False, False])

        def boom():
            calls["refresh"] += 1
            raise ValueError("boom")

        monkeypatch.setattr(worker, "refresh_stale", boom)
        worker.run()
        assert calls["refresh"] == 1 and calls["process"] >= 3


class TestConfig:
    def test_bad_values_fall_back_to_defaults(self, monkeypatch):
        import importlib
        import config
        monkeypatch.setenv("PROFILE_REFRESH_DAYS", "abc")
        monkeypatch.setenv("PROFILE_REFRESH_BATCH", "0")
        monkeypatch.setenv("PROFILE_REFRESH_CHECK_SECONDS", "1")
        importlib.reload(config)
        try:
            assert config.PROFILE_REFRESH_DAYS == 7 and config.PROFILE_REFRESH_BATCH == 1 and config.PROFILE_REFRESH_CHECK_SECONDS == 30
        finally:
            monkeypatch.undo()
            importlib.reload(config)
