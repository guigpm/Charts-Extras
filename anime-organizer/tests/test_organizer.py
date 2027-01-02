import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Lock
import unittest
import zipfile
import tarfile
from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient
from anime_organizer import identity, media, triage
from anime_organizer.metadata import MetadataSources
from anime_organizer.app import create_app
from anime_organizer.organizer import Organizer
from anime_organizer.torrents import TorrentInventory


class OrganizerTest(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.data, self.source, self.library, self.knowledge = [root / n for n in ("data", "source", "library", "knowledge")]
        for path in (self.data, self.source, self.library, self.knowledge):
            path.mkdir()
        self.original = self.source / "Anime S01E01.mkv"
        self.original.write_bytes(b"synthetic media")
        self.evidence = patch("anime_organizer.media.inspect", return_value=[{"type": "internal", "confirmed": True}])
        self.evidence.start()
        self.addCleanup(self.evidence.stop)
        self.decision = {"title": "Anime", "season": 1, "episode": 1, "remember": True, "confirm_anime": True}

    def organizer(self, dry=True, auto=False):
        return Organizer(self.data, [self.source], self.library, self.knowledge,
                         dry=dry, automatic=auto, stability=0, min_bytes=1)

    def test_copy_is_independent_and_learned_rule_survives_restart(self):
        app = self.organizer(dry=False, auto=True)
        app.enqueue("scan")
        app.step()
        self.assertEqual(app.approve(1, self.decision), "organized")
        target = self.library / "Anime/Season 01/Anime - S01E01.mkv"
        self.assertEqual(target.read_bytes(), self.original.read_bytes())
        self.assertNotEqual(target.stat().st_ino, self.original.stat().st_ino)
        restarted = self.organizer(dry=False, auto=True)
        (self.source / "Anime S01E02.mkv").write_bytes(b"second synthetic media")
        restarted.scan()
        self.assertTrue((target.parent / "Anime - S01E02.mkv").is_file())
        restarted.step()
        self.assertIn("S01E02", (self.knowledge / "catalogo.md").read_text())

    def test_dry_run_and_recover_queued_tasks(self):
        app = self.organizer()
        identity = app.enqueue("scan", dry=True)
        with app.db() as db:
            db.execute("UPDATE tasks SET status='running' WHERE id=?", (identity,))
        restarted = self.organizer()
        restarted.step()
        self.assertEqual(restarted.rows("SELECT status FROM tasks")[0]["status"], "done")
        with self.assertRaisesRegex(ValueError, "dry-run"):
            restarted.approve(1, self.decision)
        self.assertEqual(list(self.library.iterdir()), [])

    def test_test_mode_reports_destination_without_copy_extract_or_export(self):
        app = self.organizer(dry=True, auto=True)
        with app.db() as db:
            app.save_rule(db, "anime", {"title": "Anime"}, None, 10)
        (self.source / "archive.zip").write_bytes(b"not opened during TESTE")
        app.enqueue("scan")
        app.step()
        report = app.simulation_report()
        self.assertEqual(report["task"]["status"], "done")
        video = next(item for item in report["items"] if item["path"] == self.original.name)
        self.assertEqual(video["destination"], "Anime/Season 01/Anime - S01E01.mkv")
        self.assertEqual(video["status"], "planned_copy")
        package = next(item for item in report["items"] if item["path"] == "archive.zip")
        self.assertEqual(package["reason"], "archive_not_extracted_in_test")
        self.assertEqual(app.rows("SELECT * FROM files"), [])
        self.assertEqual(list(self.library.iterdir()), [])
        app.enqueue("export")
        app.step()
        self.assertEqual(app.rows("SELECT status FROM tasks WHERE kind='export'"), [{"status": "skipped"}])
        self.assertEqual(list(self.knowledge.iterdir()), [])

    def test_interrupted_test_reuses_hash_and_probe_after_restart_and_when_enabled(self):
        app = self.organizer()
        app.set_scan_workers(1)
        other = self.source / "Z Anime S01E01.mkv"
        other.write_bytes(self.original.read_bytes())
        task = app.enqueue("scan")
        evidence = [{"type": "internal", "confirmed": True}]
        with patch("anime_organizer.media.inspect", side_effect=[evidence, KeyboardInterrupt]):
            with self.assertRaises(KeyboardInterrupt):
                app.step()
        first = app.rows("SELECT sha256,sample_sha256,tested FROM file_analysis")
        self.assertEqual(len(first), 1)
        self.assertEqual(first[0]["tested"], 1)
        self.assertEqual(first[0]["sha256"], "")
        self.assertEqual(len(first[0]["sample_sha256"]), 64)

        resumed = self.organizer(dry=False)
        with patch("anime_organizer.media.inspect", return_value=evidence) as probe:
            resumed.step()
            probe.assert_called_once()
        self.assertEqual(resumed.rows("SELECT * FROM files"), [])
        self.assertFalse(list(self.library.iterdir()))
        with patch("anime_organizer.media.inspect") as probe, patch.object(media, "checksum") as digest:
            resumed.scan()
            probe.assert_not_called()
            digest.assert_not_called()
        self.assertEqual(len(resumed.rows("SELECT * FROM files")), 2)
        with patch.object(media, "checksum", wraps=media.checksum) as checksum:
            resumed.approve(1, self.decision)
            self.assertEqual(checksum.call_count, 1)  # Readback of the destination only.
        resumed.scan()
        full_digest = resumed.rows("SELECT sha256 FROM file_analysis WHERE path=?", (self.original.name,))[0]["sha256"]
        self.assertRegex(full_digest, r"^[a-f0-9]{64}$")
        credentials = ("admin", "test-only-credential")
        with resumed.db() as db:
            db.execute("INSERT INTO tasks(kind,status,started) VALUES ('inventory','done',1)")
        with TestClient(create_app(resumed, credentials, False)) as client:
            legacy = client.get("/api/tasks/history?q=inventory", auth=credentials).json()
            self.assertIsNone(legacy[0]["elapsed_seconds"])
            history = client.get("/api/tasks/history?q=teste", auth=credentials).json()
            self.assertEqual((history[0]["id"], history[0]["status"], history[0]["resumes"]), (task, "done", 1))
            records = client.get("/api/analysis", params={"duplicates": True, "q": full_digest},
                                 auth=credentials).json()
            self.assertEqual({row["path"] for row in records}, {self.original.name, other.name})
            self.assertTrue(all(row["matches"] == 2 and row["origin"] == "Origem 1" for row in records))
            self.assertTrue(any(row["destination"] for row in records))
            self.assertEqual(client.get("/api/analysis").status_code, 401)
        other.write_bytes(b"modified synthetic media")
        with patch("anime_organizer.media.inspect", return_value=evidence) as probe:
            resumed.scan()
            probe.assert_called_once()
        self.assertEqual(len(resumed.rows("SELECT DISTINCT sha256 FROM file_analysis")), 2)

    def test_scan_avoids_full_hash_without_candidate_and_checks_sample_collisions(self):
        app = self.organizer(dry=False)
        self.original.write_bytes(b"x" * (512 * 1024))
        with patch.object(media, "checksum", side_effect=AssertionError("unexpected full hash")):
            app.scan()
        self.assertEqual(app.rows("SELECT sha256 FROM file_analysis"), [{"sha256": ""}])
        candidate = self.library / "Different video.mkv"
        different = bytearray(self.original.read_bytes())
        different[100_000] = ord("y")
        candidate.write_bytes(different)
        with patch.object(media, "checksum", wraps=media.checksum) as checksum:
            app.scan()
            self.assertEqual(checksum.call_count, 2)
        with TestClient(create_app(app, ("admin", "test-only-credential"), False)) as client:
            response = client.get("/api/analysis", auth=("admin", "test-only-credential"))
            self.assertIsNone(response.json()[0]["library_match"])

    def test_test_checkpoint_resumes_without_rewalking_inventory_or_reprocessing_files(self):
        app = self.organizer()
        app.set_scan_workers(1)
        changed = self.source / "Anime S01E02.mkv"
        changed.write_bytes(b"old media")
        pending = self.source / "Anime S01E03.mkv"
        pending.write_bytes(b"pending media")
        task = app.enqueue("scan")
        with patch("anime_organizer.media.inspect", side_effect=[[], [], KeyboardInterrupt]):
            with self.assertRaises(KeyboardInterrupt):
                app.step()
        checkpoint = app.checkpoint_root / str(task)
        self.assertTrue((checkpoint / "ready-v1").is_file())
        changed.write_bytes(b"new media with a different size")

        restarted = self.organizer()
        observed = []
        prepare = restarted.prepare_scan_file.__func__

        def track(instance, root, path, **options):
            observed.append((path.name, instance.progress.snapshot()["reused"]))
            return prepare(instance, root, path, **options)

        with patch.object(Organizer, "prepare_scan_file", track):
            with patch.object(restarted, "inventory", side_effect=AssertionError("inventory was rebuilt")):
                restarted.step()
        self.assertEqual(observed, [(changed.name, 1), (pending.name, 1)])
        self.assertEqual({row["path"] for row in restarted.simulation_report()["items"]},
                         {self.original.name, changed.name, pending.name})
        self.assertFalse(checkpoint.exists())

    def test_workers_overlap_and_setting_is_persistent(self):
        app = self.organizer()
        (self.source / "Z Anime S01E02.mkv").write_bytes(b"second synthetic media")
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            url = "/api/scan/settings"
            self.assertEqual(client.get(url, auth=credentials).json(), {"workers": 2})
            self.assertEqual(client.post(url, json={"workers": 3}).status_code, 401)
            for invalid in [0, 17, 2.5, True, "2"]:
                self.assertEqual(client.post(url, auth=credentials, json={"workers": invalid}).status_code, 422)
            for workers in [1, 16, 2]:
                self.assertEqual(client.post(url, auth=credentials, json={"workers": workers}).json(),
                                 {"workers": workers})

        restarted = self.organizer()
        self.assertEqual(restarted.scan_workers(), 2)
        ready = Barrier(2)
        entered = []
        lock = Lock()

        def probe(handle, *args, **kwargs):
            with lock:
                entered.append(os.pread(handle.fileno(), 64, 0))
            ready.wait(timeout=5)
            return [{"type": "internal", "confirmed": True}]

        with patch("anime_organizer.media.inspect", side_effect=probe):
            restarted.enqueue("scan")
            restarted.step()
        self.assertEqual(set(entered), {b"synthetic media", b"second synthetic media"})
        self.assertEqual(restarted.progress.snapshot()["workers"], 2)
        self.assertEqual(restarted.simulation_report()["task"]["status"], "done")
        self.assertEqual(len(restarted.simulation_report()["items"]), 2)
        self.assertEqual(restarted.rows("SELECT * FROM files"), [])

    def test_folder_matching_ranks_local_names_and_reuses_configured_anidb_alias(self):
        app = self.organizer()
        name = "Shingeki no Kyojin"
        original = self.source / f"{name} S01E01.mkv"
        original.write_bytes(b"anime example")
        (self.library / "Attack on Titan (2013)").mkdir()
        calls = []

        def lookup(request):
            calls.append(request.url.host)
            return httpx.Response(200, content=b'<animetitles><anime aid="1"><title>Shingeki no Kyojin</title><title>Attack on Titan</title></anime></animetitles>')

        app.metadata = MetadataSources(transport=httpx.MockTransport(lookup))
        with app.db() as db:
            db.execute("INSERT INTO settings VALUES ('metadata_priority', ?)", ('{"series":["anidb"],"movies":[]}',))
        app.enqueue("scan")
        app.step()
        row = next(row for row in app.simulation_report()["items"] if row["path"] == original.name)
        self.assertEqual(calls, ["anidb.net"])
        self.assertEqual(row["folder_matches"][0]["provider"], "anidb")
        self.assertEqual(row["folder_matches"][0]["method"], "qualifier")
        self.assertTrue(row["destination"].startswith("Attack on Titan (2013)/"))
        self.assertEqual(row["status"], "review")

        app.folder_names = (name, name + " - Local nickname", "Shingeki no Kyojin (Season 2)", "Unrelated")
        with patch.object(app.metadata, "find", side_effect=AssertionError("exact local match should suffice")):
            matches, preferred = app.find_library_folders(name, "series")
        self.assertEqual(preferred, name)
        self.assertEqual([row["method"] for row in matches], ["exact", "qualifier"])
        self.assertGreater(triage.folder_score("Shingeki no Kyojin", "Shingeki no Kyojinx")[0], 0.90)
        self.assertEqual(triage.folder_score("Attack on Titan (2013)", "Attack on Titan (2023)")[0], 0)

    def test_library_logs_filter_new_copies_by_scan_and_preserve_manual_events(self):
        app = self.organizer(dry=False, auto=True)
        with app.db() as db:
            app.save_rule(db, "anime", {"title": "Anime"}, None, 10)
        duplicate = self.source / "Anime S01E02.mkv"
        duplicate.write_bytes(b"duplicate episode")
        (self.library / "Renamed episode.mkv").write_bytes(duplicate.read_bytes())
        scan = app.enqueue("scan")
        app.step()

        (self.source / "Different S01E01.mkv").write_bytes(b"manual episode")
        app.scan()
        identity = app.rows("SELECT id FROM files WHERE path='Different S01E01.mkv'")[0]["id"]
        app.approve(identity, {**self.decision, "title": "Different", "remember": False})
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            self.assertEqual(client.get("/api/logs").status_code, 401)
            added = client.get(f"/api/logs?task={scan}&q=Anime", auth=credentials).json()
            self.assertEqual(len(added), 1)
            row = added[0]
            self.assertEqual((row["event"], row["status"], row["task"], row["operation"], row["rule"], row["extension"]),
                             ("organized", "new", scan, "scan", "anime", ".mkv"))
            self.assertEqual((row["origin"], row["path"], row["title"]), ("Origem 1", self.original.name, "Anime"))
            self.assertIn("Anime - S01E01.mkv", row["destination"])
            duplicates = client.get(f"/api/logs?task={scan}&event=duplicate", auth=credentials).json()
            self.assertEqual([row["destination"] for row in duplicates], ["Renamed episode.mkv"])
            manual = client.get("/api/logs?q=Different", auth=credentials).json()
            self.assertEqual((manual[0]["operation"], manual[0]["task"]), ("manual", None))
            self.assertEqual(client.get("/api/logs?task=999", auth=credentials).json(), [])

    def test_home_recent_additions_only_returns_ten_real_copies(self):
        app = self.organizer()
        with app.db() as db:
            for number in range(12):
                detail = json.dumps({"destination": f"Anime/Season 01/Anime - S01E{number:02}.mkv",
                                     "season": 1, "episode": number})
                db.execute("INSERT INTO history(event,detail) VALUES ('organized',?)", (detail,))
            for event in ("duplicate", "replaced", "awaiting_review", "planned"):
                db.execute("INSERT INTO history(event,detail) VALUES (?,?)",
                           (event, '{"destination":"Unrelated/video.mkv"}'))
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            self.assertEqual(client.get("/api/library/recent-additions").status_code, 401)
            response = client.get("/api/library/recent-additions", auth=credentials)
            self.assertEqual(response.status_code, 200)
            rows = response.json()
            self.assertEqual([row["episode"] for row in rows], list(range(11, 1, -1)))
            self.assertTrue(all(row["title"] == "Anime" for row in rows))

    def test_log_status_filter_distinguishes_pending_review_and_not_copied(self):
        app = self.organizer(dry=False)
        app.min_bytes = 2
        incomplete = self.source / "Anime S01E02.mkv"
        incomplete.write_bytes(b"x")
        excluded = self.source / "Other S01E01.mkv"
        excluded.write_bytes(b"excluded media")
        with app.db() as db:
            db.execute("INSERT INTO content_decisions(source,path,category) VALUES (?,?,'non_anime_series')",
                       (str(self.source), excluded.name))
        task = app.enqueue("scan")
        app.step()
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            for status, path in [("awaiting_analysis", incomplete.name), ("awaiting_review", self.original.name),
                                 ("not_copied", excluded.name)]:
                response = client.get("/api/logs", params={"task": task, "event": "all", "status": status},
                                      auth=credentials)
                self.assertEqual([(row["status"], row["path"]) for row in response.json()], [(status, path)])
            def replacements():
                return client.get("/api/logs?event=all&status=replaced", auth=credentials).json()
            self.assertEqual(replacements(), [])
            with app.db() as db:
                db.execute("INSERT INTO history(event,detail,task) VALUES ('replaced','{}',?)", (task,))
            self.assertEqual(replacements()[0]["status"], "replaced")

    def test_scan_copies_new_video_before_verifying_library_candidate(self):
        app = self.organizer(dry=False, auto=True)
        duplicate = self.library / "Already there.mkv"
        duplicate.write_bytes(self.original.read_bytes())
        (self.source / "Anime S01E02.mkv").write_bytes(b"new synthetic media")
        target = self.library / "Anime/Season 01/Anime - S01E02.mkv"
        with app.db() as db:
            app.save_rule(db, "anime", {"title": "Anime"}, None, 10)
        with self.original.open("rb") as video:
            original_marker = media.fingerprint(video)
        checksum = media.checksum
        confirmed = []

        def check(handle):
            if media.fingerprint(handle) == original_marker:
                self.assertTrue(target.exists(), "new copy must precede candidate verification")
                self.assertEqual(app.progress.snapshot()["phase"], "verifying_library")
                confirmed.append(True)
            return checksum(handle)

        app.enqueue("scan")
        with app.writer_service(), patch.object(media, "checksum", side_effect=check):
            app.step()
        self.assertEqual(confirmed, [True])
        self.assertTrue(target.is_file())
        self.assertFalse((target.parent / "Anime - S01E01.mkv").exists())
        self.assertEqual(app.rows("SELECT reason FROM downloads WHERE path=?", (self.original.name,)),
                         [{"reason": "already_in_library"}])

    def test_folder_search_uses_provider_priority_and_persistent_cache(self):
        app = self.organizer()
        calls = []

        def remote(request):
            host = request.url.host
            calls.append(host)
            if host == "anidb.net":
                return httpx.Response(200, content=b'<animetitles><anime aid="1"><title>Example</title><title>First folder</title></anime></animetitles>')
            self.assertEqual(host, "graphql.anilist.co")
            return httpx.Response(200, json={"data": {"Page": {"media": [
                {"id": 2, "format": "TV", "title": {"romaji": "Example"}, "synonyms": ["Second folder"]},
            ]}}})

        def configure(state, providers):
            with state.db() as db:
                db.execute("INSERT OR REPLACE INTO settings VALUES ('metadata_priority',?)",
                           (json.dumps({"series": providers, "movies": []}),))
            state.metadata = MetadataSources(transport=httpx.MockTransport(remote))
            state.folder_names = ("First folder", "Second folder")

        configure(app, ["anidb", "anilist"])
        self.assertEqual(app.find_library_folders("Example", "series")[1], "First folder")
        self.assertEqual(calls, ["anidb.net"])

        restarted = self.organizer()
        configure(restarted, ["anidb", "anilist"])
        self.assertEqual(restarted.find_library_folders("EXAMPLE", "series")[1], "First folder")
        self.assertEqual(calls, ["anidb.net"])

        configure(restarted, ["anilist", "anidb"])
        self.assertEqual(restarted.find_library_folders("Example", "series")[1], "Second folder")
        configure(restarted, ["anilist"])
        restarted.folder_names = ("First folder",)
        self.assertEqual(restarted.find_library_folders("Example", "series"), ([], None))
        self.assertEqual(calls, ["anidb.net", "graphql.anilist.co"])

        configure(restarted, ["anidb", "anilist"])
        restarted.folder_names = ("Second folder",)
        self.assertEqual(restarted.find_library_folders("Example", "series")[1], "Second folder")
        self.assertEqual(calls, ["anidb.net", "graphql.anilist.co"])

    def test_metadata_cache_stores_misses_but_retries_errors_and_expired_entries(self):
        app = self.organizer()
        calls = []

        def remote(request):
            calls.append(request.url.params["query"])
            if calls[-1] == "Unavailable":
                return httpx.Response(503)
            return httpx.Response(200, json={"results": []})

        sources = MetadataSources("synthetic-token", httpx.MockTransport(remote))
        for _ in range(2):
            report = sources.find("Missing", "movies", ["tmdb"], cache=app)
            self.assertEqual(report["attempts"][0]["status"], "no_exact_title")
            report = sources.find("Unavailable", "movies", ["tmdb"], cache=app)
            self.assertEqual(report["attempts"][0]["status"], "unavailable")
        self.assertEqual(calls, ["Missing", "Unavailable", "Unavailable"])
        with app.db() as db:
            db.execute("UPDATE metadata_lookup_cache SET expires_at=0")
        sources.find("Missing", "movies", ["tmdb"], cache=app)
        self.assertEqual(calls[-2:], ["Unavailable", "Missing"])

    def test_queued_task_can_be_cancelled_without_discarding_history(self):
        app = self.organizer()
        app.enqueue("scan")
        app.step()
        previous = app.simulation_report()["task"]["id"]
        queued = app.enqueue("scan")
        credentials = ("admin", "test-only-credential")
        route = f"/api/tasks/{queued}/cancel"
        with TestClient(create_app(app, credentials, False)) as client:
            self.assertEqual(client.post(route, json={}).status_code, 401)
            self.assertEqual(client.post(route, auth=credentials, json={}).json(),
                             {"id": queued, "status": "cancelled"})
            self.assertEqual(client.post(route, auth=credentials, json={}).status_code, 200)
            self.assertEqual(client.get("/api/tasks?active=true", auth=credentials).json(), [])
            self.assertIsNone(app.claim_task())
            self.assertEqual(app.simulation_report()["task"]["id"], previous)
            history = client.get("/api/tasks/history?q=cancelada", auth=credentials).json()
            self.assertEqual([row["id"] for row in history], [queued])
            later = app.enqueue("scan")
            self.assertNotEqual(later, queued)
            self.assertEqual(app.claim_task()[0]["id"], later)
            self.assertEqual(client.post(f"/api/tasks/{later}/cancel", auth=credentials, json={}).status_code, 409)
            self.assertEqual(client.post("/api/tasks/9999/cancel", auth=credentials, json={}).status_code, 404)

    def test_ignored_source_directories_are_saved_and_pruned_in_both_modes(self):
        app = self.organizer()
        for folder in (self.source / "group" / "INCOMPLETE" / "nested",
                       self.source / "incomplete-other", self.library / "incomplete"):
            folder.mkdir(parents=True)
            (folder / "Anime S01E02.mkv").write_bytes(b"media example")
        credentials = ("admin", "test-only-credential")
        route = "/api/scan/ignored-directories"
        with TestClient(create_app(app, credentials, False)) as client:
            self.assertEqual(client.get(route, auth=credentials).json(), {"directories": []})
            self.assertEqual(client.post(route, json={"directories": ["incomplete"]}).status_code, 401)
            self.assertEqual(client.post(route, auth=credentials, json={"directories": ["group/incomplete"]}).status_code, 422)
            response = client.post(route, auth=credentials, json={"directories": [" incomplete ", "INCOMPLETE", ""]})
            self.assertEqual(response.json(), {"directories": ["incomplete"]})
        app = self.organizer()
        app.enqueue("scan")
        app.step()
        expected = {self.original.name, "incomplete-other/Anime S01E02.mkv"}
        self.assertEqual({row["path"] for row in app.simulation_report()["items"]}, expected)
        self.assertEqual(app.rows("SELECT path FROM inventory"), [{"path": "incomplete/Anime S01E02.mkv"}])
        app.set_test_mode(False)
        app.enqueue("scan")
        app.step()
        self.assertEqual({row["path"] for row in app.rows("SELECT path FROM downloads")}, expected)
        app.set_ignored_directories([])
        app.enqueue("scan")
        app.step()
        self.assertIn("group/INCOMPLETE/nested/Anime S01E02.mkv",
                      {row["path"] for row in app.rows("SELECT path FROM downloads")})

    def test_fast_test_reports_library_candidate_without_full_reads(self):
        app = self.organizer()
        identical = self.library / "Renamed episode.mkv"
        identical.write_bytes(self.original.read_bytes())
        app.enqueue("scan")
        with patch.object(media, "checksum", side_effect=AssertionError("TESTE must avoid full hash")), \
             patch.object(media, "inspect", side_effect=AssertionError("candidate already known")):
            app.step()
        report = app.simulation_report()["items"][0]
        self.assertEqual((report["status"], report["reason"], report["destination"]),
                         ("unchanged", "candidate_in_library", identical.name))
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            rows = client.get("/api/analysis", auth=credentials).json()
            self.assertEqual(rows[0]["library_candidate"], identical.name)
            self.assertIsNone(rows[0]["library_match"])
            self.assertIsNone(rows[0]["sha256"])
            url = "/api/scan/test-match-confirmation"
            self.assertEqual(client.get(url, auth=credentials).json(), {"enabled": False})
            self.assertEqual(client.post(url, auth=credentials, json={"enabled": True}).json(), {"enabled": True})
        self.assertTrue(self.organizer().test_match_confirmation())
        app.enqueue("scan")
        app.step()
        self.assertEqual(app.simulation_report()["items"][0]["reason"], "already_in_library")
        app.set_test_match_confirmation(False)
        with patch.object(media, "checksum", side_effect=AssertionError("reuse known full digests")):
            app.enqueue("scan")
            app.step()
        self.assertEqual(app.simulation_report()["items"][0]["reason"], "already_in_library")

    def test_sample_match_learns_named_season_and_preserves_incoming_crc(self):
        app = self.organizer()
        existing_name = "[BF] Pokemon Best Wishes 036 [HDTV][CD775858].mp4"
        incoming_name = "[BF] Pokemon Best Wishes 037 [HDTV][1234ABCD].mp4"
        folder = self.library / "Pokemon - The Series/S14 - Best Wishes"
        folder.mkdir(parents=True)
        (self.source / existing_name).write_bytes(b"existing episode")
        (folder / existing_name).write_bytes(b"existing episode")
        (self.source / incoming_name).write_bytes(b"new episode")
        app.enqueue("scan")
        app.step()
        report = {row["path"]: row for row in app.simulation_report()["items"]}
        self.assertEqual(report[existing_name]["status"], "unchanged")
        self.assertEqual(report[incoming_name]["destination"],
                         f"Pokemon - The Series/S14 - Best Wishes/{incoming_name}")
        self.assertFalse((folder / incoming_name).exists())

        app = self.organizer(dry=False)
        app.enqueue("scan")
        app.step()
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            rows = client.get("/api/approvals", auth=credentials).json()
            self.assertNotIn(existing_name, {row["path"] for row in rows})
            row = next(row for row in rows if row["path"] == incoming_name)
            suggestion = json.loads(row["suggestion"])
            self.assertEqual((suggestion["title"], suggestion["season"], suggestion["episode"]),
                             ("Pokemon - The Series", 14, 37))
            self.assertGreater(suggestion["library_match"], 0)

    def test_manual_library_copy_is_verified_in_test_without_a_probe(self):
        app = self.organizer()
        app.set_test_match_confirmation(True)
        existing = self.library / "Renamed episode.mkv"
        existing.write_bytes(self.original.read_bytes())
        different = self.library / "Different episode.mkv"
        different.write_bytes(b"x" * self.original.stat().st_size)
        with patch("anime_organizer.media.inspect") as probe:
            app.enqueue("scan")
            app.step()
            probe.assert_not_called()
        report = app.simulation_report()["items"][0]
        self.assertEqual((report["status"], report["reason"], report["destination"]),
                         ("unchanged", "already_in_library", existing.name))
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            result = client.get("/api/analysis?q=Renamed", auth=credentials).json()[0]
            self.assertEqual(result["library_match"], existing.name)
            self.assertIsNone(result["destination"])

        existing.unlink()
        with patch("anime_organizer.media.inspect", return_value=[]) as probe:
            app.enqueue("scan")
            app.step()
            probe.assert_called_once()
        self.assertEqual(app.simulation_report()["items"][0]["status"], "review")

    def test_http_test_mode_blocks_operational_controls(self):
        app = self.organizer(dry=True)
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            self.assertEqual(client.post("/api/tasks/scan", auth=credentials, json={}).status_code, 202)
            for route, payload in (("/api/rag/sync", {}), ("/api/rules", {"pattern":"anime","action":"delete"}),
                                   ("/api/approvals/1/approve", self.decision)):
                self.assertEqual(client.post(route, auth=credentials, json=payload).status_code, 409)
            app.step()
            report = client.get("/api/simulation", auth=credentials).json()
            self.assertEqual(report["items"][0]["status"], "review")
            self.assertEqual(report["items"][0]["destination"], "Anime/Season 01/Anime - S01E01.mkv")

    def test_test_mode_switch_preserves_test_tasks_and_blocks_active_writes(self):
        app = self.organizer()
        task = app.enqueue("scan")
        credentials = ("admin", "test-only-credential")
        route = "/api/scan/test-mode"
        with TestClient(create_app(app, credentials, False)) as client:
            self.assertEqual(client.post(route, json={"enabled": False}).status_code, 401)
            self.assertEqual(client.post(route, auth=credentials, json={"enabled": "false"}).status_code, 422)
            with app.db() as db:
                db.execute("UPDATE tasks SET status='running' WHERE id=?", (task,))
            response = client.post(route, auth=credentials, json={"enabled": False})
            self.assertEqual(response.json(), {"dry_run": False})
            self.assertFalse(self.organizer().dry)
            with app.db() as db:
                db.execute("UPDATE tasks SET status='queued' WHERE id=?", (task,))
            app.step()
            self.assertEqual(app.rows("SELECT dry FROM tasks WHERE id=?", (task,))[0]["dry"], 1)
            self.assertFalse(list(self.library.iterdir()))

            operational = app.enqueue("scan")
            with app.db() as db:
                db.execute("UPDATE tasks SET status='running' WHERE id=?", (operational,))
            self.assertEqual(client.post(route, auth=credentials, json={"enabled": True}).status_code, 409)
            with app.db() as db:
                db.execute("UPDATE tasks SET status='queued' WHERE id=?", (operational,))
            with app.db() as db:
                db.execute("BEGIN IMMEDIATE")
                self.assertEqual(client.post(route, auth=credentials, json={"enabled": True}).status_code, 409)
            self.assertEqual(client.post(route, auth=credentials, json={"enabled": True}).json(), {"dry_run": True})
            self.assertEqual(app.rows("SELECT dry FROM tasks WHERE id=?", (operational,))[0]["dry"], 1)
            self.assertTrue(self.organizer(dry=False).dry)

    def test_dashboard_reads_committed_state_during_exclusive_write(self):
        app = self.organizer()
        credentials = ("admin", "test-only-credential")
        routes = ("/api/content-decisions", "/api/simulation", "/api/approvals")
        with TestClient(create_app(app, credentials, False)) as client, app.db() as writer:
            self.assertEqual(writer.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            writer.execute("BEGIN EXCLUSIVE")
            writer.execute("INSERT INTO content_decisions(source,path,category) VALUES ('test','a.mkv','unknown')")
            for route in routes:
                response = client.get(route, auth=credentials)
                self.assertEqual(response.status_code, 200, route)
            self.assertEqual(client.get(routes[0], auth=credentials).json(), [])
            writer.commit()
            self.assertEqual(len(client.get(routes[0], auth=credentials).json()), 1)

    def test_analysis_retries_then_spools_by_sha_and_replays_after_restart(self):
        app = self.organizer()
        evidence = [{"type": "internal", "confirmed": True}]
        with app.db() as writer, media.regular(self.source, Path(self.original.name)) as video:
            writer.execute("BEGIN IMMEDIATE")
            with patch("anime_organizer.organizer.time.sleep") as wait:
                with patch("anime_organizer.media.inspect", return_value=evidence):
                    result, _ = app.analyze(video, str(self.source), Path(self.original.name),
                                            media.fingerprint(video), [], True)
            self.assertEqual(result, evidence)
            self.assertEqual([call.args for call in wait.call_args_list], [(3,), (3,)])
            self.assertEqual(app.rows("SELECT * FROM file_analysis"), [])
            app.replay_deferred_analysis()
            with patch.object(app, "defer_analysis", side_effect=OSError("disk full")):
                with patch("anime_organizer.organizer.time.sleep"):
                    with self.assertRaises(sqlite3.OperationalError) as failure:
                        app.analyze(video, str(self.source), Path("Other S01E02.mkv"),
                                    media.fingerprint(video), [], True)
            self.assertIsInstance(failure.exception.__cause__, OSError)
        queued = list(app.deferred_root.glob("*/*.json"))
        with self.original.open("rb") as video:
            self.assertEqual(queued[0].stem, "sample-" + media.sample_checksum(video, self.original.stat().st_size))

        app = self.organizer()
        with media.regular(self.source, Path(self.original.name)) as video:
            with patch("anime_organizer.media.inspect") as probe, patch("anime_organizer.media.checksum") as checksum:
                result, _ = app.analyze(video, str(self.source), Path(self.original.name),
                                        media.fingerprint(video), [], True)
                probe.assert_not_called()
                checksum.assert_not_called()
        self.assertEqual(result, evidence)
        app.replay_deferred_analysis()
        self.assertFalse(queued[0].exists())
        self.assertEqual(app.rows("SELECT sha256,sample_sha256,tested FROM file_analysis"),
                         [{"sha256": "", "sample_sha256": queued[0].stem.removeprefix("sample-"), "tested": 1}])

    def test_analyses_keep_running_while_single_writer_is_stalled(self):
        app = self.organizer()
        for episode in range(2, 7):
            (self.source / f"Anime S01E{episode:02}.mkv").write_bytes(bytes([episode]) * 20)
        release_writer = Event()
        analyzed = Event()
        count = 0
        lock = Lock()

        def spool(entry):
            nonlocal count
            item = original_spool(entry)
            with lock:
                count += 1
                if count == 6:
                    analyzed.set()
            return item

        original_spool = app.defer_analysis
        with app.writer_service(), ThreadPoolExecutor(max_workers=1) as coordinator:
            app.submit_write(lambda: release_writer.wait(timeout=10))
            with patch.object(app, "defer_analysis", side_effect=spool):
                scan = coordinator.submit(app.scan, dry=True, refresh_inventory=False, workers=4)
                try:
                    self.assertTrue(analyzed.wait(timeout=5))
                    self.assertEqual(len(list(app.deferred_root.glob("*/*.json"))), 6)
                    self.assertEqual(app.rows("SELECT * FROM file_analysis"), [])
                    self.assertFalse(scan.done())
                finally:
                    release_writer.set()
                scan.result(timeout=5)
        self.assertEqual(len(app.rows("SELECT * FROM file_analysis")), 6)
        self.assertEqual(len(app.rows("SELECT * FROM downloads")), 6)
        self.assertFalse(list(app.deferred_root.glob("*/*.json")))

    def test_sqlite_contention_returns_json_503(self):
        app = self.organizer()
        credentials = ("admin", "test-only-credential")
        with app.db() as writer:
            writer.execute("BEGIN IMMEDIATE")
            with sqlite3.connect(app.database, timeout=0) as other:
                with self.assertRaises(sqlite3.OperationalError) as busy:
                    other.execute("BEGIN IMMEDIATE")
        with TestClient(create_app(app, credentials, False)) as client:
            with patch.object(app, "rows", side_effect=busy.exception):
                response = client.get("/api/content-decisions", auth=credentials)
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.headers["Retry-After"], "2")
            self.assertIn("SQLite ocupado", response.json()["detail"])

    def test_current_task_api_reports_phase_path_progress_and_estimated_time(self):
        app = self.organizer(dry=True)
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            app.progress.start({"id": 12, "kind": "scan", "dry": 1})
            app.progress.phase("scanning", 10)
            app.progress.update(path="/downloads/sample/Anime S01E04.mkv", done=4)
            response = client.get("/api/tasks/current", auth=credentials)
            self.assertEqual(response.status_code, 200)
            current = response.json()
            self.assertEqual((current["id"], current["percent"], current["phase"]), (12, 40, "scanning"))
            self.assertEqual(current["path"], "/downloads/sample/Anime S01E04.mkv")
            self.assertIsInstance(current["eta_seconds"], int)
            self.assertEqual(client.get("/api/tasks/current").status_code, 401)
            self.assertEqual(client.get("/assets/bootstrap.min.css").status_code, 200)

    def test_simulation_publishes_live_progress_without_writing_its_snapshot_to_library(self):
        app = self.organizer(dry=True)
        task = app.enqueue("scan")
        snapshots = []

        def inspect(*args, **kwargs):
            snapshots.append(app.progress.snapshot())
            return [{"type": "internal", "confirmed": True}]

        with patch("anime_organizer.media.inspect", side_effect=inspect):
            app.step()
        self.assertEqual(snapshots[0]["id"], task)
        self.assertEqual(snapshots[0]["phase"], "scanning")
        self.assertTrue(snapshots[0]["path"].endswith(self.original.name))
        self.assertEqual(snapshots[0]["total"], 1)
        self.assertEqual(app.progress.snapshot()["status"], "done")
        self.assertFalse(list(self.library.iterdir()))

    def test_refuses_destination_symlink_and_conflicting_file(self):
        app = self.organizer(dry=False)
        app.scan()
        (self.library / "Anime").symlink_to(self.source, target_is_directory=True)
        with self.assertRaises(OSError):
            app.approve(1, self.decision)
        self.assertEqual(len(list(self.source.iterdir())), 1)
        (self.library / "Anime").unlink()
        destination = self.library / "Anime/Season 01/Anime - S01E01.mkv"
        destination.parent.mkdir(parents=True)
        destination.write_bytes(b"existing")
        with self.assertRaisesRegex(ValueError, "conflict"):
            app.approve(1, self.decision)
        self.assertEqual(destination.read_bytes(), b"existing")
        destination.write_bytes(self.original.read_bytes())
        self.assertEqual(app.approve(1, self.decision), "duplicate")

    def test_movies_use_s0_year_and_require_explicit_conflict_resolution(self):
        app = self.organizer(dry=False)
        app.scan()
        movie = dict(self.decision, kind="movie", episode=None, year=2015, original_title="Primeiro filme")
        self.assertEqual(app.approve(1, movie), "organized")
        self.assertTrue((self.library / "Anime/S0/Anime - S00E2015 - Primeiro filme.mkv").exists())
        (self.source / "Anime S01E02.mkv").write_bytes(b"second movie")
        app.scan()
        movie["original_title"] = "Segundo filme"
        with self.assertRaisesRegex(ValueError, "already assigned"):
            app.approve(2, movie)
        self.assertEqual(app.approve(2, dict(movie, episode=2016)), "organized")
        app.export()
        catalog = (self.knowledge / "catalogo.md").read_text()
        self.assertIn("Inconclusiva", catalog)
        self.assertIn("Primeiro filme", catalog)

    def test_remembered_movie_slot_and_existing_capitalization(self):
        (self.library / "ANIME").mkdir()
        app = Organizer(self.data, [self.source], self.library, self.knowledge, dry=False,
                        stability=0, min_bytes=1, movie_collision="remembered")
        app.scan()
        movie = dict(self.decision, kind="movie", episode=2016, year=2015, original_title="Teste")
        app.approve(1, movie)
        self.assertTrue((self.library / "ANIME/S0/ANIME - S00E2016 - Teste.mkv").is_file())
        rules = json.loads(app.rows("SELECT decision FROM rules")[0]["decision"])
        self.assertEqual(rules["episode"], 2016)
        self.assertEqual(rules["year"], 2015)
        self.assertFalse(rules["allow_unverified"])

    def test_movie_classification_from_test_results_is_reversible_and_never_copies(self):
        film = self.source / "Movie - Feature.mkv"
        film.write_bytes(b"film fixture")
        app = self.organizer()
        app.enqueue("scan")
        app.step()
        initial = next(item for item in app.simulation_report()["items"] if item["path"] == film.name)
        self.assertEqual(initial["category"], "unknown")
        self.assertIsNone(initial["manual_category"])
        app.classify_content(str(self.source), film.name, "non_anime_movie")
        saved = next(item for item in app.simulation_report()["items"] if item["path"] == film.name)
        self.assertEqual((saved["category"], saved["manual_category"]), ("unknown", "non_anime_movie"))
        app.step()
        result = next(item for item in app.simulation_report()["items"] if item["path"] == film.name)
        self.assertEqual((result["category"], result["status"]), ("non_anime_movie", "excluded"))
        app.classify_content(str(self.source), film.name, "unknown")
        cleared = next(item for item in app.simulation_report()["items"] if item["path"] == film.name)
        self.assertEqual((cleared["category"], cleared["manual_category"]), ("non_anime_movie", None))
        app.classify_content(str(self.source), film.name, "anime_movie")
        app.step()
        self.assertEqual(list(self.library.iterdir()), [])
        operational = self.organizer(dry=False, auto=True)
        operational.scan()
        row = operational.rows("SELECT id,suggestion FROM files WHERE path=?", (film.name,))[0]
        self.assertEqual(json.loads(row["suggestion"])["kind"], "movie")
        operational.approve(row["id"], dict(self.decision, kind="movie", episode=None, year=2015,
                                            original_title="Feature", confirm_anime=False))
        self.assertTrue((self.library / "Anime/S0/Anime - S00E2015 - Feature.mkv").is_file())

    def test_ignore_file_and_parent_folder_from_review(self):
        folder = self.source / "Extras"
        other = self.source / "Extras 2"
        for directory in (folder, other):
            directory.mkdir()
            (directory / "Anime S01E02.mkv").write_bytes(b"synthetic")
        app = self.organizer(dry=False)
        app.scan()
        path = "Extras/Anime S01E02.mkv"
        source = str(self.source)
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            def classify(path, category):
                response = client.post("/api/content-decisions", auth=credentials,
                                       json={"source": source, "path": path, "category": category})
                self.assertEqual(response.status_code, 202, response.text)

            classify(path, "ignored_file")
            app.scan()
            self.assertEqual(app.content_decision(source, path), "ignored_file")
            self.assertNotIn(path, {row["path"] for row in client.get("/api/approvals", auth=credentials).json()})
            classify(path, "unknown")
            app.scan()
            classify(path, "ignore_parent")
            app.enqueue("scan", dry=True)
            app.step()
            preview = {row["path"] for row in app.simulation_report()["items"]}
            self.assertNotIn(path, preview)
            self.assertIn("Extras 2/Anime S01E02.mkv", preview)
            decisions = client.get("/api/content-decisions", auth=credentials).json()
            self.assertEqual([(row["path"], row["category"]) for row in decisions], [("Extras", "ignored_folder")])
            classify("Extras", "unknown")
            app.scan()
            self.assertIn(path, {row["path"] for row in client.get("/api/approvals", auth=credentials).json()})
            self.assertEqual(list(self.library.iterdir()), [])

    def test_triage_search_and_novelty_filter_before_pagination(self):
        existing = self.library / "Anime/Season 01"
        existing.mkdir(parents=True)
        (existing / "Anime - S01E03.mkv").write_bytes(b"existing episode")
        (self.source / "Anime S02E01.mkv").write_bytes(b"new season")
        for number in range(55):
            (self.source / f"New Saga {number:02d} S01E01.mkv").write_bytes(f"new {number}".encode())
        app = self.organizer(dry=False)
        app.scan()
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            def search(**params):
                response = client.get("/api/triage", params=params, auth=credentials)
                self.assertEqual(response.status_code, 200, response.text)
                return response.json()

            self.assertEqual([row["filename"] for row in search(novelty="episode")["items"]], [self.original.name])
            self.assertEqual([row["filename"] for row in search(novelty="season")["items"]], ["Anime S02E01.mkv"])
            self.assertEqual(search(novelty="series")["total"], 55)
            self.assertEqual(len(search(novelty="series", offset=50)["items"]), 5)
            result = search(q="new saga 54", novelty="series")
            self.assertEqual([row["filename"] for row in result["items"]], ["New Saga 54 S01E01.mkv"])
            app.set_test_mode(True)
            app.enqueue("scan", dry=True)
            app.step()
            self.assertEqual([row["filename"] for row in search(novelty="season")["items"]], ["Anime S02E01.mkv"])

    def test_review_groups_distinguish_episode_movie_and_unknown(self):
        example = {
            "[BakeSubs] Kami no Tou Ouji no Kikan - 25 [1080p][1D17E9CE].mkv": "anime",
            "Anime S01E02.mkv": "anime",
            "Anime - OVA.mkv": "anime",
            "Anime - Movie.mkv": "movie",
            "Filme (2024).mkv": "movie",
            "Sem pistas.mkv": "other",
        }
        for filename in example:
            (self.source / filename).write_bytes(b"synthetic")
        app = self.organizer()
        app.enqueue("scan")
        app.step()
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            report = client.get("/api/simulation", auth=credentials).json()
            groups = {row["path"]: row["review_group"] for row in report["items"]}
            self.assertEqual({path: groups[path] for path in example}, example)
            app.classify_content(str(self.source), "Sem pistas.mkv", "anime_movie")
            report = client.get("/api/simulation", auth=credentials).json()
            row = next(row for row in report["items"] if row["path"] == "Sem pistas.mkv")
            self.assertEqual((row["review_group"], row["category"]), ("movie", "unknown"))
        self.assertEqual(list(self.library.iterdir()), [])

    def test_mixed_source_classifies_and_requires_anime_confirmation(self):
        for name in ("Supernatural S01E01.mkv", "The Big Bang Theory S01E01.mkv", "Meu Malvado Favorito.mkv",
                     "Game.nsp", "Setup.exe", "sample.jpg", "Incomplete.mkv.!qB"):
            (self.source / name).write_bytes(b"fixture")
        app = Organizer(self.data, [self.source], self.library, dry=False, automatic=True, stability=0, min_bytes=1,
                        excluded="Meu Malvado Favorito,Supernatural,The Big Bang Theory")
        app.scan()
        categories = {row["path"]: row["category"] for row in app.rows("SELECT path,category FROM downloads")}
        self.assertEqual(categories["Supernatural S01E01.mkv"], "non_anime_series")
        self.assertEqual(categories["The Big Bang Theory S01E01.mkv"], "non_anime_series")
        self.assertEqual(categories["Meu Malvado Favorito.mkv"], "non_anime_movie")
        self.assertEqual(categories["Game.nsp"], "game")
        self.assertEqual(categories["Setup.exe"], "software")
        self.assertEqual(categories["sample.jpg"], "auxiliary")
        self.assertEqual(categories["Incomplete.mkv.!qB"], "unknown")
        self.assertEqual(app.rows("SELECT path FROM files"), [{"path": self.original.name}])
        with self.assertRaisesRegex(ValueError, "Confirm that"):
            app.approve(1, dict(self.decision, confirm_anime=False))
        self.assertEqual(list(self.library.iterdir()), [])

    def test_inventory_suggests_existing_absolute_pattern_but_requires_review(self):
        existing = self.library / "Anime X/S1/[Grupo] ABC - 03.mkv"
        existing.parent.mkdir(parents=True)
        existing.write_bytes(b"previous")
        self.original.unlink()
        path = self.source / "[Grupo] ABC - 04.mkv"
        path.write_bytes(b"new")
        app = self.organizer(dry=False, auto=True)
        app.scan()
        record = app.rows("SELECT id,context FROM files")[0]
        match = json.loads(record["context"])["candidates"][0]
        self.assertEqual(match["example"], "Anime X/S1/[Grupo] ABC - 03.mkv")
        self.assertFalse((existing.parent / path.name).exists())
        chosen = dict(self.decision, episode=4, library_match=match["id"])
        self.assertEqual(app.preview(record["id"], chosen), {"destination": "Anime X/S1/[Grupo] ABC - 04.mkv", "exists": False})
        app.approve(record["id"], chosen)
        self.assertEqual((existing.parent / path.name).read_bytes(), b"new")
        app.inventory()
        self.assertEqual(len(app.rows("SELECT path FROM inventory")), 2)
        existing.unlink()
        app.inventory()
        self.assertEqual(len(app.rows("SELECT path FROM inventory")), 1)

    def test_zip_uses_temporary_copies_and_leaves_original_untouched(self):
        self.original.unlink()
        container = self.source / "bundle.zip"
        with zipfile.ZipFile(container, "w") as package:
            package.writestr("release/Anime S01E01.mkv", b"fixture episode")
            package.writestr("release/Setup.exe", b"fixture executable")
        before = container.read_bytes()
        temporary = self.data / "test-temp"
        temporary.mkdir()
        app = Organizer(self.data, [self.source], self.library, self.knowledge, dry=False, stability=0,
                        min_bytes=1, archive_formats=".zip", archive_reserve=0, temporary=temporary)
        app.scan()
        self.assertEqual(app.rows("SELECT path FROM files"), [{"path": "bundle.zip :: release/Anime S01E01.mkv"}])
        app.approve(1, self.decision)
        self.assertEqual((self.library / "Anime/Season 01/Anime - S01E01.mkv").read_bytes(), b"fixture episode")
        self.assertEqual(container.read_bytes(), before)
        self.assertEqual(list(temporary.iterdir()), [])

    def test_archive_member_layout_and_size_are_validated(self):
        self.original.unlink()
        layout = self.source / "layout.zip"
        with zipfile.ZipFile(layout, "w") as package:
            package.writestr("other/../Anime S01E01.mkv", b"fixture")
        source = self.source / "large.tar.gz"
        with tarfile.open(source, "w:gz") as package:
            handle = self.data / "Anime S01E01.mkv"
            handle.write_bytes(b"sample archive policy")
            package.add(handle, arcname=handle.name)
        temporary = self.data / "test-temp"
        temporary.mkdir()
        app = Organizer(self.data, [self.source], self.library, dry=False, stability=0, min_bytes=1,
                        archive_formats=".zip,.tar.gz", archive_bytes=16, archive_reserve=0, temporary=temporary)
        app.scan()
        self.assertEqual(app.rows("SELECT path FROM files"), [])
        self.assertEqual(list(temporary.iterdir()), [])
        reasons = {row["path"]: row["reason"] for row in app.rows("SELECT path,reason FROM downloads")}
        self.assertEqual(reasons["large.tar.gz"], "archive_size_limit")
        self.assertIn(reasons["layout.zip"], {"archive_unreadable", "unsafe_member"})

    def test_torrent_api_only_reads_torrent_info_and_blocks_incomplete_file(self):
        inventory = TorrentInventory("http://qbit.test", "admin", "sample-only", {str(self.source): "/torrent/downloads"})
        actions = []

        def handler(request):
            actions.append((request.method, request.url.path))
            if request.method == "POST":
                return httpx.Response(200, text="Ok.", headers={"Set-Cookie": "SID=test; Path=/"})
            self.assertEqual(request.headers["cookie"], "SID=test")
            return httpx.Response(200, json=[{"name": "Mixed", "content_path": "/torrent/downloads", "progress": 0.9}])

        rows = inventory.fetch(httpx.MockTransport(handler))
        _, blocked = inventory.evidence(self.source, Path(self.original.name), rows)
        self.assertEqual(blocked, "torrent_incomplete")
        self.assertEqual(actions, [("POST", "/api/v2/auth/login"), ("GET", "/api/v2/torrents/info")])

    def test_observed_rule_can_apply_a_batch_and_stays_deleted(self):
        example = self.library / "Anime/Season 01/Anime - S01E01.mkv"
        example.parent.mkdir(parents=True)
        example.write_bytes(self.original.read_bytes())
        second = self.source / "Anime S01E02.mkv"
        second.write_bytes(b"pending episode")
        unrelated = self.source / "Anime S02E02.mkv"
        unrelated.write_bytes(b"another season")
        app = self.organizer(dry=False)
        app.scan()
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            suggestions = client.get("/api/rules", auth=credentials).json()
            self.assertEqual(len(suggestions), 1)
            rule = suggestions[0]
            self.assertTrue(rule["verified"])
            self.assertEqual(rule["examples"], ["Anime/Season 01/Anime - S01E01.mkv"])
            response = client.post("/api/rules", auth=credentials, json={
                "pattern": rule["pattern"], "action": "enable", "apply_now": True,
                "season": 1, "season_folder": "Season 01",
            })
            self.assertEqual(response.status_code, 200, response.text)
            task = response.json()["id"]
            app.step()
            self.assertEqual(app.rows("SELECT status FROM tasks WHERE id=?", (task,)), [{"status": "done"}])
            self.assertEqual((example.parent / "Anime - S01E02.mkv").read_bytes(), second.read_bytes())
            self.assertEqual(app.rows("SELECT path FROM files WHERE status='pending'"), [{"path": unrelated.name}])
            self.assertEqual(app.rows("SELECT applied FROM rules"), [{"applied": 1}])
            response = client.post("/api/rules", auth=credentials,
                                   json={"pattern": rule["pattern"], "action": "delete"})
            self.assertEqual(response.status_code, 200, response.text)
            app.scan()
            self.assertEqual(client.get("/api/rules", auth=credentials).json(), [])
        self.assertEqual(self.organizer(dry=False).rule_suggestions(), [])

    def test_automatic_learning_uses_inventory_and_preserves_deleted_rule(self):
        existing = self.library / "Anime/Season 01"
        existing.mkdir(parents=True)
        for episode in (3, 4):
            (existing / f"Anime - S01E{episode:02d}.mkv").write_bytes(f"existing {episode}".encode())
        uncertain = self.source / "Anime - 07.mkv"
        uncertain.write_bytes(b"absolute numbering")
        app = self.organizer(dry=False, auto=True)
        app.scan()
        self.assertEqual((existing / "Anime - S01E01.mkv").read_bytes(), self.original.read_bytes())
        rules = app.rows("SELECT pattern,decision,active FROM rules")
        self.assertEqual(len(rules), 1)
        self.assertEqual(json.loads(rules[0]["decision"])["learned_from"], "inventory")
        self.assertEqual(rules[0]["active"], 1)
        self.assertEqual(app.rows("SELECT path FROM files WHERE status='pending'"), [{"path": uncertain.name}])
        later = self.source / "Anime S01E05.mkv"
        later.write_bytes(b"new episode on a second scan")
        app.scan()
        self.assertEqual((existing / "Anime - S01E05.mkv").read_bytes(), later.read_bytes())
        alternative = self.library / "Alternate/Season 01"
        alternative.mkdir(parents=True)
        (alternative / "Anime - S01E08.mkv").write_bytes(b"conflicting folder")
        pending = self.source / "Anime S01E06.mkv"
        pending.write_bytes(b"leave ambiguous episode pending")
        app.scan()
        self.assertFalse((existing / "Anime - S01E06.mkv").exists())
        self.assertFalse((alternative / "Anime - S01E06.mkv").exists())
        (alternative / "Anime - S01E08.mkv").unlink()
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            response = client.post("/api/rules", auth=credentials,
                                   json={"pattern": rules[0]["pattern"], "action": "delete"})
            self.assertEqual(response.status_code, 200, response.text)
        (self.source / "Anime S01E02.mkv").write_bytes(b"after deleting")
        app.scan()
        self.assertFalse((existing / "Anime - S01E02.mkv").exists())
        self.assertEqual(app.rows("SELECT pattern FROM rules"), [])

    def test_agent_requests_structured_json_and_accepts_wrapped_fallback(self):
        calls = []

        def respond(request):
            calls.append(json.loads(request.content))
            if len(calls) == 1:
                return httpx.Response(400)
            return httpx.Response(200, json={"choices": [{"message": {
                "content": '<think></think>\n```json\n{"result":"existing","index":0}\n```'}}]})

        agent = identity.Agent("http://test/v1", "fixture", transport=httpx.MockTransport(respond))
        self.assertEqual(agent.validate("Anime", {}, ["Anime"]), {"result": "existing", "index": 0})
        self.assertEqual(calls[0]["response_format"], {"type": "json_object"})
        self.assertNotIn("response_format", calls[1])
        agent.transport = httpx.MockTransport(lambda request: httpx.Response(200, json={"choices": [
            {"finish_reason": "length", "message": {"content": ""}}
        ]}))
        with self.assertRaises(identity.IncompleteIdentityResponse):
            agent.validate("Anime", {}, ["Anime"])

    def test_agent_diagnostics_in_test_mode(self):
        app = self.organizer()
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(app, credentials, False)) as client:
            def test_connection():
                return client.post("/api/ai/test", auth=credentials, json={})

            app.identity_agent = None
            self.assertEqual(test_connection().status_code, 409)
            for code in (200, 401, 403, 404):
                def respond(request):
                    self.assertEqual(request.headers["Authorization"], "Bearer synthetic")
                    self.assertEqual(request.url.path, "/v1/chat/completions")
                    inputs = json.loads(json.loads(request.content)["messages"][-1]["content"])
                    self.assertIn(inputs["incoming"], inputs["catalog"]["aliases"])
                    self.assertEqual(len(inputs["library_candidates"]), 2)
                    return httpx.Response(code, json={"choices": [{"message": {
                        "content": '{"result":"existing","index":0}'}}]})
                app.identity_agent = identity.Agent("http://test/v1", "fixture", "synthetic",
                                                    transport=httpx.MockTransport(respond))
                response = test_connection()
                if code == 200:
                    self.assertEqual(response.json(), {"model": "fixture"})
                else:
                    self.assertEqual(response.status_code, 502)
                    self.assertNotIn("synthetic", response.text)
            app.identity_agent.transport = httpx.MockTransport(lambda request: httpx.Response(200, json={
                "choices": [{"message": {"content": '{"result":"uncertain","index":null}'}}]
            }))
            response = test_connection()
            self.assertEqual(response.status_code, 502)
            self.assertIn("como incerto", response.json()["detail"])
            self.assertEqual(app.rows("SELECT * FROM tasks"), [])

    def test_identity_agent_supports_romaji_names_and_ranks_new_releases(self):
        self.original.unlink()
        self.assertEqual(identity.folder_name("Re:Zero kara Hajimeru Isekai Seikatsu", "Re:Zero", ["Re:Zero"]),
                         "ReZero kara Hajimeru Isekai Seikatsu")
        self.assertEqual(identity.folder_name("Gochuumon wa Usagi Desu ka?", "Gochiusa", ["Gochiusa"]),
                         "Gochuumon wa Usagi Desu ka - Gochiusa")
        self.assertEqual(identity.folder_name("Gochuumon wa Usagi Desu ka?", "Gochuumon wa Usagi Desu ka?",
                                              ["Gochiusa"]), "Gochuumon wa Usagi Desu ka - Gochiusa")
        catalog = dict(id="291", title="Gochuumon wa Usagi Desu ka?", anime=True, format="TV",
                       provider="anilist", aliases=["Gochiusa"], episodes=12)
        app = self.organizer(dry=False, auto=True)
        app.metadata = MetadataSources()
        app.metadata.find = lambda *args, **kwargs: {"matches": [catalog], "attempts": []}

        def agent(request):
            body = json.loads(request.content)
            titles = json.loads(body["messages"][-1]["content"])
            self.assertNotIn(str(self.source), json.dumps(titles))
            result = {"result": "existing", "index": 0} if titles["library_candidates"] else {"result": "new"}
            return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(result)}}]})

        app.identity_agent = identity.Agent("http://test/v1", "test", transport=httpx.MockTransport(agent))
        with app.db() as db:
            db.execute("INSERT INTO settings VALUES ('metadata_priority',?)", (json.dumps({"series": ["anilist"], "movies": []}),))
        best = self.source / "[Multi] Gochiusa S01E01.mkv"
        worse = self.source / "[Low] Gochiusa S01E01.mkv"
        no_subtitles = self.source / "[UHD] Gochiusa S01E01.mkv"
        best.write_bytes(b"confirmed HD")
        worse.write_bytes(b"confirmed SD")
        no_subtitles.write_bytes(b"unconfirmed 4K")

        def probe(file, sidecars, **kwargs):
            payload = file.read()
            confirmed = payload.startswith(b"confirmed")
            pixels = {b"confirmed HD": 2073600, b"confirmed SD": 409920, b"unconfirmed 4K": 8294400}[payload]
            return [{"type": "internal", "confirmed": confirmed}, {"type": "media", "confirmed": False, "video_details": [{"pixels": pixels}]}]

        with patch.object(media, "inspect", side_effect=probe):
            app.scan()
        target = self.library / "Gochuumon wa Usagi Desu ka - Gochiusa/Season 01"
        self.assertEqual([file.read_bytes() for file in target.iterdir()], [best.read_bytes()])
        later = self.source / "[Multi] Gochiusa S01E02.mkv"
        later.write_bytes(b"episode two")
        app.scan()
        self.assertEqual(len(list(target.iterdir())), 2)
        alternate = self.source / "[Other] Gochiusa S01E02.mkv"
        alternate.write_bytes(b"other episode two")
        app.scan()
        self.assertEqual(len(list(target.iterdir())), 2)
        self.assertTrue(app.rows("SELECT id FROM files WHERE status='pending' AND path=?", (alternate.name,)))

    def test_identity_rank_prefers_video_before_audio_and_extra_dubs_on_ties(self):
        def rank(pixels, languages):
            return identity.release_rank([{"type": "media", "video_details": [{"pixels": pixels}],
                                           "audio": [{"language": tag} for tag in languages]}], 100)
        self.assertGreater(rank(2073600, ["jpn"]), rank(921600, ["jpn", "por", "eng"]))
        self.assertGreater(rank(2073600, ["jpn", "por", "eng"]), rank(2073600, ["jpn", "eng"]))

    def test_new_arc_uses_anilist_prequel_for_new_season(self):
        existing = self.library / "Anime/S01"
        existing.mkdir(parents=True)
        existing.joinpath("Anime - S01E01.mkv").write_bytes(b"original season")
        self.original.unlink()
        continuation = self.source / "[Group] Anime New Arc - 01 [1080p].mkv"
        continuation.write_bytes(b"new season episode")

        def provider(request):
            item = {"id": 222, "format": "TV", "episodes": 12, "title": {"romaji": "Anime New Arc"},
                    "relations": {"edges": [{"relationType": "PREQUEL",
                                             "node": {"type": "ANIME", "format": "TV", "title": {"romaji": "Anime"}}}]}}
            return httpx.Response(200, json={"data": {"Page": {"media": [item]}}})

        app = self.organizer(dry=False, auto=True)
        app.metadata = MetadataSources(transport=httpx.MockTransport(provider))
        with app.db() as db:
            db.execute("INSERT INTO settings VALUES ('metadata_priority',?)", (json.dumps({"series": ["anilist"], "movies": []}),))
        app.scan()
        result = self.library / "Anime/Season 02/Anime - S02E01.mkv"
        self.assertEqual(result.read_bytes(), continuation.read_bytes())
        saved = app.rows("SELECT decision FROM rules")[0]["decision"]
        self.assertEqual(json.loads(saved)["learned_from"], "anilist")

    def test_anidb_numbered_alias_can_anchor_new_season(self):
        dump = b'<animetitles><anime aid="7"><title>Anime New Arc</title><title>Anime 2nd Season</title></anime></animetitles>'
        sources = MetadataSources(transport=httpx.MockTransport(lambda request: httpx.Response(200, content=dump)))
        result = sources.season_destination("Anime New Arc", ["anidb"], {"anime": {("Anime", 1)}})
        self.assertEqual(result, ("Anime", 2, "anidb", "7", None))

    def test_hevc_replacement_requires_manual_request_and_preserves_original(self):
        destination = self.library / "Anime/Season 01/Anime - S01E01.mkv"
        destination.parent.mkdir(parents=True)
        original = b"original video" * 30
        destination.write_bytes(original)
        self.original.unlink()
        version = self.source / "Anime S01E01 [HEVC].mkv"
        version.write_bytes(b"smaller video")
        state = self.organizer(dry=False)
        state.scan()
        self.assertEqual(destination.read_bytes(), original)
        credentials = ("admin", "test-only-credential")
        with TestClient(create_app(state, credentials, False)) as client:
            listed = client.get("/api/replacements", auth=credentials)
            self.assertEqual(listed.status_code, 200, listed.text)
            row = listed.json()["items"][0]
            selected = {key: row[key] for key in ("id", "destination", "revision")}
            state.set_test_mode(True)
            self.assertEqual(client.post("/api/replacements", auth=credentials, json={"items": [selected]}).status_code, 409)
            state.set_test_mode(False)
            queued = client.post("/api/replacements", auth=credentials, json={"items": [selected]})
            self.assertEqual(queued.status_code, 202, queued.text)
            self.assertEqual(destination.read_bytes(), original)
            with patch("anime_organizer.replacements.video_codec", side_effect=["hevc", "h264"]):
                state.step()
            self.assertEqual(destination.read_bytes(), version.read_bytes())
            self.assertEqual([file.read_bytes() for file in destination.parent.glob(".anime-backup-*")], [original])
            logs = client.get("/api/logs", params={"status": "replaced"}, auth=credentials).json()
            self.assertEqual(logs[0]["destination"], "Anime/Season 01/Anime - S01E01.mkv")

    def test_absolute_release_learns_season_from_manually_organized_files(self):
        destination = self.library / "Tougen Anki/S02 - CR"
        destination.mkdir(parents=True)

        def name(number, release="WEB-DL AVC", crc="E1994172"):
            return f"[Erai-raws] Tougen Anki - Nikko Kegon no Taki-hen - {number:02d} [1080p CR {release} AAC][MultiSub][{crc}].mkv"

        for episode in (9, 10):
            (destination / name(episode)).write_bytes(f"existing {episode}".encode())
        app = self.organizer(dry=False, auto=True)
        app.scan()
        self.assertEqual(app.rows("SELECT active FROM rules"), [{"active": 1}])
        matching = self.source / name(11)
        matching.write_bytes(b"matching existing release")
        variant = self.source / name(11, "WEBRip HEVC")
        variant.write_bytes(b"different release")
        app.scan()
        rules = app.rows("SELECT pattern,decision,active FROM rules")
        self.assertEqual(len(rules), 1)
        decision = json.loads(rules[0]["decision"])
        self.assertEqual((decision["season"], decision["season_folder"], rules[0]["active"]), (2, "S02 - CR", 1))
        copies = list(destination.glob("* - 11 *"))
        self.assertEqual([copy.read_bytes() for copy in copies], [matching.read_bytes()])
        self.assertTrue(app.rows("SELECT id FROM files WHERE status='pending' AND path=?", (variant.name,)))

        conflict = self.library / "Tougen Anki/S03 - CR"
        conflict.mkdir()
        (conflict / name(12)).write_bytes(b"conflicting season example")
        new = self.source / name(13)
        new.write_bytes(b"ambiguous season")
        app.scan()
        self.assertFalse(list(destination.glob("* - 13 *")))
        self.assertTrue(app.rows("SELECT id FROM files WHERE status='pending' AND path=?", (new.name,)))

    def test_automatic_learning_uses_verified_pair_in_same_scan(self):
        existing = self.library / "Anime remapped/S01"
        existing.mkdir(parents=True)
        (existing / "Anime remapped - S01E01.mkv").write_bytes(self.original.read_bytes())
        second = self.source / "Anime S01E02.mkv"
        second.write_bytes(b"unseen")
        app = self.organizer(dry=False, auto=True)
        app.scan()
        self.assertEqual((existing / "Anime remapped - S01E02.mkv").read_bytes(), second.read_bytes())
        self.assertEqual(json.loads(app.rows("SELECT decision FROM rules")[0]["decision"])["learned_from"], "sha256")

    def test_rule_disable_prevents_reuse_and_export_hides_inactive_rule(self):
        app = self.organizer(dry=False, auto=True)
        app.scan()
        app.approve(1, self.decision)
        with TestClient(create_app(app, ("admin", "test-only-credential"), False)) as client:
            response = client.post("/api/rules", auth=("admin", "test-only-credential"),
                                   json={"pattern": "anime", "action": "disable"})
            self.assertEqual(response.status_code, 200)
        (self.source / "Anime S01E02.mkv").write_bytes(b"later")
        app.scan()
        self.assertFalse((self.library / "Anime/Season 01/Anime - S01E02.mkv").exists())
        app.export()
        data = (self.knowledge / "catalogo.md").read_text()
        self.assertNotIn("Regras confirmadas", data)
        self.assertNotIn("S01E02", data)

    def test_media_parse_does_not_guess_ambiguous_numbering(self):
        self.assertEqual(media.identify("Anime - Film"), {"kind": "movie"})
        for filename in ("Anime S01E12-13", "Anime S01E12.5", "Anime 04"):
            self.assertEqual(media.identify(filename), {})
        self.assertEqual(media.identify("[Group] Anime - S02E03 [1080p]")["episode"], 3)

    def test_auth_and_explicit_approval(self):
        app = self.organizer(dry=False)
        app.scan()
        with TestClient(create_app(app, ("admin", "test-only-credential"), False)) as client:
            self.assertEqual(client.get("/api/approvals").status_code, 401)
            self.assertEqual(client.post("/api/tasks/scan", auth=("admin", "test-only-credential")).status_code, 415)
            response = client.post("/api/approvals/1/approve", auth=("admin", "test-only-credential"), json=self.decision)
            self.assertEqual(response.json(), {"status": "organized"})

    def test_changed_source_has_to_be_reprocessed(self):
        app = self.organizer(dry=False)
        app.scan()
        self.original.write_bytes(b"file changed")
        with self.assertRaisesRegex(ValueError, "Source changed"):
            app.approve(1, self.decision)
        self.assertEqual(list(self.library.iterdir()), [])


@unittest.skipUnless(shutil.which("ffmpeg"), "Requires FFmpeg from the application image")
class MediaTest(unittest.TestCase):
    def test_confirm_internal_text_even_with_wrong_tag(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            text = "Olá, você não está sozinho. Eu também estou aqui agora e nós vamos conversar muito. Obrigado!"
            (root / "test.srt").write_text(f"1\n00:00:00,100 --> 00:00:01,900\n{text}\n")
            subprocess.run(["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "color=black:s=64x64:d=2",
                            "-i", str(root / "test.srt"), "-metadata:s:s:0", "language=eng", "-c:s", "srt",
                            str(root / "test.mkv")], check=True)
            with media.regular(root, Path("test.mkv")) as handle:
                self.assertTrue(media.inspect(handle, [])[0]["confirmed"])

    @unittest.skipUnless(shutil.which("tesseract"), "Requires Tesseract from the application image")
    def test_detects_distributed_burned_portuguese_dialogue(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            font = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"
            first = root / "first.txt"
            first.write_text("Olá você não está sozinho. Eu também\nestou aqui agora e nós vamos conversar.")
            second = root / "second.txt"
            second.write_text("Eu ainda estou com você e nós não vamos\ndeixar ninguém sozinho agora. Obrigado.")
            filters = ",".join(
                f"drawtext=fontfile={font}:textfile={text}:fontcolor=white:fontsize=22:x=12:y=262:enable='{when}'"
                for text, when in ((first, "lt(t,40)"), (second, "gte(t,40)"))
            )
            subprocess.run(["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "color=black:s=640x360:r=1:d=80",
                            "-vf", filters, str(root / "burned.mkv")], check=True)
            with media.regular(root, Path("burned.mkv")) as handle:
                findings = media.inspect(handle, [], ocr_frames=4)
            self.assertTrue(findings[-1]["confirmed"], findings)
