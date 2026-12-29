import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
from anime_organizer import media
from anime_organizer.app import create_app
from anime_organizer.organizer import Organizer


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
        self.decision = {"title": "Anime", "season": 1, "episode": 1, "remember": True}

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
