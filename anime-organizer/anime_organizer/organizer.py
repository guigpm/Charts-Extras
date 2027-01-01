"""Persistent scanner, review queue and library publisher."""
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from copy import copy
from datetime import date
from dataclasses import dataclass
from functools import partial, wraps
from hashlib import sha256
import json
import logging
from pathlib import Path
import os
import shutil
import sqlite3
import stat
import subprocess
import time
from threading import Lock, local

from . import archive, identity, media, triage, replacements


DEFAULT_SCAN_WORKERS = 2
MAX_SCAN_WORKERS = 16
WRITE_RETRY_DELAY = 3
WRITE_ATTEMPTS = 3
DEFERRED_CONFIRMATION = object()
LOG = logging.getLogger(__name__)


def sqlite_busy(error):
    return (getattr(error, "sqlite_errorcode", 0) & 0xff) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}

def serialized_write(method):
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        return self.run_write(partial(method, self, *args, **kwargs))
    return wrapped


SCHEMA = """
CREATE TABLE IF NOT EXISTS library_patterns (
  title_key TEXT NOT NULL, release_group TEXT NOT NULL, source_season INTEGER NOT NULL,
  folder TEXT NOT NULL, example TEXT NOT NULL, fingerprint TEXT NOT NULL, verified INTEGER NOT NULL,
  PRIMARY KEY(title_key,release_group,source_season,folder)
);
CREATE TABLE IF NOT EXISTS deleted_rules (pattern TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS settings (name TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS metadata_lookup_cache (
  provider TEXT NOT NULL, title_key TEXT NOT NULL, media_group TEXT NOT NULL,
  results TEXT NOT NULL, expires_at INTEGER NOT NULL,
  PRIMARY KEY(provider,title_key,media_group)
);
CREATE TABLE IF NOT EXISTS tasks (
  id INTEGER PRIMARY KEY, kind TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'queued',
  dry INTEGER NOT NULL DEFAULT 0, started INTEGER, detail TEXT
);
CREATE TABLE IF NOT EXISTS file_analysis (
  source TEXT NOT NULL, path TEXT NOT NULL, fingerprint TEXT NOT NULL,
  inputs TEXT NOT NULL, sha256 TEXT NOT NULL, evidence TEXT NOT NULL,
  tested INTEGER NOT NULL, analyzed INTEGER NOT NULL DEFAULT (unixepoch()),
  PRIMARY KEY(source,path)
);
CREATE INDEX IF NOT EXISTS file_analysis_sha256 ON file_analysis(sha256);
CREATE TABLE IF NOT EXISTS simulation_results (
  task INTEGER NOT NULL, source TEXT NOT NULL, path TEXT NOT NULL,
  category TEXT NOT NULL, status TEXT NOT NULL, reason TEXT NOT NULL,
  destination TEXT, bytes INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(task, source, path)
);
CREATE TABLE IF NOT EXISTS files (
  id INTEGER PRIMARY KEY, source TEXT NOT NULL, path TEXT NOT NULL, fingerprint TEXT NOT NULL,
  status TEXT NOT NULL, suggestion TEXT NOT NULL, evidence TEXT NOT NULL,
  destination TEXT, bytes INTEGER NOT NULL, updated INTEGER NOT NULL DEFAULT (unixepoch()),
  UNIQUE(source, path)
);
CREATE TABLE IF NOT EXISTS history (
  id INTEGER PRIMARY KEY, file INTEGER, event TEXT NOT NULL, created INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE TABLE IF NOT EXISTS downloads (
  source TEXT NOT NULL, path TEXT NOT NULL, category TEXT NOT NULL, reason TEXT NOT NULL,
  evidence TEXT NOT NULL, updated INTEGER NOT NULL DEFAULT (unixepoch()), PRIMARY KEY(source, path)
);
CREATE TABLE IF NOT EXISTS content_decisions (
  source TEXT NOT NULL, path TEXT NOT NULL, category TEXT NOT NULL,
  updated INTEGER NOT NULL DEFAULT (unixepoch()), PRIMARY KEY(source,path)
);
CREATE TABLE IF NOT EXISTS inventory (
  id INTEGER PRIMARY KEY, path TEXT UNIQUE NOT NULL, fingerprint TEXT NOT NULL,
  title_key TEXT NOT NULL, release_group TEXT NOT NULL, metadata TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS inventory_size ON inventory(json_extract(fingerprint,'$[2]'));
CREATE INDEX IF NOT EXISTS inventory_title ON inventory(title_key);
CREATE INDEX IF NOT EXISTS inventory_group ON inventory(release_group);
CREATE TABLE IF NOT EXISTS specials (
  file INTEGER PRIMARY KEY, metadata TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rules (
  pattern TEXT PRIMARY KEY, decision TEXT NOT NULL, updated INTEGER NOT NULL DEFAULT (unixepoch())
);
"""


@dataclass
class Placement:
    destination: Path
    season: int
    episode: int
    kind: str
    year: int | None
    example: Path | None


class TaskProgress:
    def __init__(self):
        self.lock = Lock()
        self.task = None

    def start(self, task):
        task = dict(task)
        with self.lock:
            self.task = {"id": task["id"], "kind": task["kind"], "dry": bool(task["dry"]),
                         "status": "running", "started": time.monotonic(), "phase_started": time.monotonic(),
                         "prior_seconds": max(0, time.time() - task["started"]) if task.get("started") else 0,
                         "resumes": task.get("resumes", 0),
                         "phase": "preparing", "path": "", "done": 0, "total": None}

    def phase(self, phase, total=None):
        self.update(phase=phase, total=total, done=0, reused=0, path="", phase_started=time.monotonic())

    def update(self, **fields):
        with self.lock:
            if self.task and self.task["status"] == "running":
                self.task.update(fields)

    def snapshot(self):
        with self.lock:
            if not self.task:
                return None
            task = dict(self.task)
        now = task.pop("finished", time.monotonic())
        phase_elapsed = now - task.pop("phase_started")
        task["elapsed_seconds"] = round(now - task.pop("started") + task.pop("prior_seconds"))
        done, total = task["done"], task["total"]
        running = task["status"] == "running"
        task["percent"] = round(done * 100 / total) if total else (100 if task["status"] == "done" else None)
        processed = done - task.get("reused", 0)
        task["eta_seconds"] = round(phase_elapsed * (total - done) / processed) if running and total and processed >= 3 else None
        return task

    def finish(self, status):
        self.update(status=status, finished=time.monotonic(), path="")


class Organizer:
    def __init__(self, data, sources, library, knowledge=None, *, stability=120, min_bytes=1048576,
                 video_extensions=".mkv,.mp4", subtitle_extensions=".srt,.ass,.ssa,.vtt",
                 dry=True, automatic=False, checksum=True,
                 specials_dir="S0", movies_in_specials=True, movie_year_number=True,
                 preserve_existing=True, movie_collision="ask", ocr_frames=0, ocr_minimum=24, ocr_confidence=65,
                 excluded="",
                 similarity_weight=0.92, archive_formats="", archive_bytes=16 * 1024**3,
                 archive_reserve=2 * 1024**3, archive_timeout=120, temporary="/tmp", torrents=None):
        self.progress = TaskProgress()
        self.writer = None
        self.writer_context = local()
        self.database = Path(data) / "organizer.sqlite3"
        self.analysis_database = self.database
        self.deferred_root = self.database.parent / "pending-analysis"
        self.checkpoint_root = self.database.parent / "test-checkpoints"
        self.sources = [Path(path) for path in sources]
        self.library = Path(library)
        self.knowledge = Path(knowledge) if knowledge else None
        destinations = [Path(data), self.library, *([self.knowledge] if self.knowledge else [])]
        for i, root in enumerate([*self.sources, *destinations]):
            if not root.is_dir() or root.is_symlink():
                raise ValueError("Storage roots must exist and be real directories")
            for other in [*self.sources, *destinations][:i]:
                left, right = root.resolve(), other.resolve()
                if root.samefile(other) or left.is_relative_to(right) or right.is_relative_to(left):
                    raise ValueError("Source and destination mounts must be distinct")
        self.stability = stability
        self.min_bytes = min_bytes
        self.videos = set(video_extensions.lower().split(","))
        self.subtitles = set(subtitle_extensions.lower().split(","))
        self.initial_dry = dry
        self.simulation = False
        self.confirm_test_matches = False
        self.metadata = None
        self.identity_agent = None
        self.scan_collisions = set()
        self.occupied_slots = {}
        self.folder_cache = {}
        self.folder_lock = Lock()
        self.folder_names = ()
        self.automatic = automatic
        self.verify = checksum
        self.specials_dir = media.safe_component(specials_dir)
        self.movies_in_specials = movies_in_specials
        self.movie_year_number = movie_year_number
        self.preserve_existing = preserve_existing
        if movie_collision not in {"ask", "remembered"}:
            raise ValueError("Invalid movie collision policy")
        self.movie_collision = movie_collision
        if not 0 <= ocr_frames <= 12 or not 1 <= ocr_minimum <= 512 or not 0 <= ocr_confidence <= 100:
            raise ValueError("Invalid OCR limits")
        self.ocr = dict(ocr_frames=ocr_frames, ocr_minimum=ocr_minimum, ocr_confidence=ocr_confidence)
        self.excluded = [triage.normalized(name) for name in excluded.split(",") if triage.normalized(name)]
        self.similarity_weight = similarity_weight
        self.archive_formats = tuple(item.strip().lower() for item in archive_formats.split(",") if item.strip())
        if self.archive_formats and not set(self.archive_formats) <= set(archive.SUPPORTED):
            raise ValueError("Archive extraction supports ZIP and TAR variants")
        if not 0.5 <= similarity_weight <= 1 or archive_bytes < 1 or archive_reserve < 0 or not 1 <= archive_timeout <= 900:
            raise ValueError("Invalid similarity or archive limits")
        self.temporary = temporary
        self.torrents = torrents
        self.archive_config = dict(extensions=sorted(self.videos | self.subtitles), max_bytes=archive_bytes,
                                   reserve=archive_reserve, timeout=archive_timeout)
        with self.db() as db:
            journal_mode = db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            if journal_mode != "wal":
                raise ValueError("SQLite Data must support WAL. Use a local PVC or dataset.")
            db.executescript(SCHEMA)
            migrations = {
                "files": {"classification": "TEXT NOT NULL DEFAULT 'unknown'", "context": "TEXT NOT NULL DEFAULT '{}'",
                          "packed": "TEXT"},
                "history": {"detail": "TEXT", "task": "INTEGER", "operation": "TEXT"},
                "simulation_results": {"folder_matches": "TEXT NOT NULL DEFAULT '[]'"},
                "inventory": {"sha256": "TEXT"},
                "file_analysis": {"saved_ns": "INTEGER NOT NULL DEFAULT 0", "sample_sha256": "TEXT NOT NULL DEFAULT ''", "library_candidate": "TEXT"},
                "tasks": {"finished": "INTEGER", "resumes": "INTEGER NOT NULL DEFAULT 0", "rule_pattern": "TEXT", "payload": "TEXT"},
                "rules": {"active": "INTEGER NOT NULL DEFAULT 1", "origin": "INTEGER", "created": "INTEGER",
                          "applied": "INTEGER NOT NULL DEFAULT 0", "priority": "INTEGER NOT NULL DEFAULT 0"},
            }
            for table, columns in migrations.items():
                present = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
                for name, definition in columns.items():
                    if name not in present:
                        db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
            db.execute("CREATE INDEX IF NOT EXISTS inventory_sha256 ON inventory(sha256)")
            db.execute("CREATE INDEX IF NOT EXISTS history_task_event ON history(task,event,id)")
            db.execute("""UPDATE simulation_results SET status='unchanged'
                          WHERE reason='candidate_in_library' AND status='review'""")
            db.execute("CREATE INDEX IF NOT EXISTS history_recent_additions ON history(id) WHERE event='organized'")
            db.execute("DELETE FROM metadata_lookup_cache WHERE expires_at<=unixepoch()")
            db.execute("UPDATE rules SET created=updated WHERE created IS NULL")
            db.execute("""INSERT OR IGNORE INTO deleted_rules(pattern)
                          SELECT DISTINCT json_extract(detail,'$.pattern') FROM history
                          WHERE event='rule_delete' AND json_valid(detail)
                          AND typeof(json_extract(detail,'$.pattern'))='text'
                          AND NOT EXISTS (SELECT 1 FROM rules WHERE pattern=json_extract(history.detail,'$.pattern'))""")
            db.execute("UPDATE tasks SET status='queued',resumes=resumes+1 WHERE status='running'")
            if self.test_mode(db):
                db.execute("UPDATE tasks SET dry=1 WHERE kind='scan' AND status='queued'")

    @contextmanager
    def writer_service(self):
        def initialize():
            self.writer_context.active = True

        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="anime-db", initializer=initialize) as writer:
            self.writer = writer
            try:
                yield
            finally:
                writer.shutdown()
                self.writer = None

    def submit_write(self, operation):
        if self.writer is not None and not getattr(self.writer_context, "active", False):
            return self.writer.submit(operation)
        result = Future()
        try:
            result.set_result(operation())
        except BaseException as error:
            result.set_exception(error)
        return result

    def run_write(self, operation):
        return self.submit_write(operation).result()

    def background_write(self, operation):
        def report(future):
            error = future.exception()
            if error is not None:
                LOG.error("Falha em gravação assíncrona do Anime Organizer", exc_info=error)
        self.submit_write(operation).add_done_callback(report)

    @contextmanager
    def db(self, database=None, *, timeout=15):
        db = sqlite3.connect(database or self.database, timeout=timeout)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            db.close()

    @serialized_write
    def write_statement(self, sql, parameters, *, database=None, attempts=WRITE_ATTEMPTS):
        for attempt in range(attempts):
            try:
                with self.db(database, timeout=0 if attempts == 1 else 0.25) as db:
                    db.execute(sql, parameters)
                return
            except sqlite3.OperationalError as error:
                if not sqlite_busy(error) or attempt + 1 == attempts:
                    raise
                time.sleep(WRITE_RETRY_DELAY)

    def deferred_directory(self, source, path):
        key = sha256(json.dumps([source, str(path)]).encode()).hexdigest()
        return self.deferred_root / key

    def save_analysis(self, entry, *, attempts=WRITE_ATTEMPTS):
        entry = {"sample_sha256": "", "library_candidate": None, **entry}
        self.write_statement("""INSERT INTO file_analysis
                             (source,path,fingerprint,inputs,sha256,sample_sha256,library_candidate,evidence,tested,analyzed,saved_ns)
                             VALUES (:source,:path,:fingerprint,:inputs,:sha256,:sample_sha256,:library_candidate,:evidence,:tested,
                                     :saved_ns / 1000000000,:saved_ns)
                             ON CONFLICT(source,path) DO UPDATE SET
                             fingerprint=excluded.fingerprint,inputs=excluded.inputs,
                             sha256=CASE WHEN excluded.sha256='' AND excluded.fingerprint=file_analysis.fingerprint
                                         THEN file_analysis.sha256 ELSE excluded.sha256 END,
                             sample_sha256=excluded.sample_sha256,library_candidate=excluded.library_candidate,
                             evidence=excluded.evidence,tested=excluded.tested,analyzed=excluded.analyzed,
                             saved_ns=excluded.saved_ns WHERE excluded.saved_ns > file_analysis.saved_ns""",
                             entry, database=self.analysis_database, attempts=attempts)

    @staticmethod
    def deferred_filename(entry):
        return (entry["sha256"] or "sample-" + entry["sample_sha256"]) + ".json"

    def defer_analysis(self, entry):
        directory = self.deferred_directory(entry["source"], entry["path"])
        filename = self.deferred_filename(entry)
        payload = json.dumps(entry).encode()
        media.publish(self.deferred_root.parent, (self.deferred_root.name, directory.name, filename),
                      lambda handle: handle.write(payload), replace=True)
        return directory / filename

    def persist_spooled_analysis(self, item, entry):
        try:
            self.save_analysis(entry)
        except sqlite3.OperationalError as error:
            if not sqlite_busy(error):
                raise
            LOG.warning("SQLite ocupado. Resultado de análise adiado: %s", self.deferred_filename(entry))
            return
        self.remove_deferred(item)

    def remove_deferred(self, item):
        item.unlink(missing_ok=True)
        try:
            item.parent.rmdir()
        except OSError:
            pass

    def deferred_entries(self, paths):
        for item in paths:
            try:
                path = item.relative_to(self.deferred_root.parent)
                with media.regular(self.deferred_root.parent, path) as handle:
                    entry = json.load(handle)
                if (item.parent != self.deferred_directory(entry["source"], entry["path"])
                        or item.name != self.deferred_filename(entry)):
                    raise ValueError("Invalid pending analysis identity")
            except (OSError, ValueError, TypeError, KeyError):
                LOG.warning("Não foi possível ler um resultado de análise pendente.")
                continue
            yield item, entry

    @serialized_write
    def replay_deferred_analysis(self):
        for item, entry in self.deferred_entries(self.deferred_root.glob("*/*.json")):
            root = Path(entry["source"])
            if root not in self.sources:
                continue
            try:
                with media.regular(root, Path(entry["path"])) as handle:
                    current = json.dumps(media.fingerprint(handle))
            except FileNotFoundError:
                current = None
            except (OSError, ValueError):
                continue
            if current == entry["fingerprint"]:
                try:
                    self.save_analysis(entry, attempts=1)
                except sqlite3.OperationalError as error:
                    if sqlite_busy(error):
                        return
                    raise
            self.remove_deferred(item)
            return

    def rows(self, sql, args=()):
        with self.db() as db:
            return [dict(row) for row in db.execute(sql, args)]

    def test_mode(self, db):
        if self.simulation:
            return True
        row = db.execute("SELECT value FROM settings WHERE name='test_mode'").fetchone()
        return row["value"] == "true" if row else self.initial_dry

    @property
    def dry(self):
        with self.db() as db:
            return self.test_mode(db)

    @serialized_write
    def set_test_mode(self, enabled):
        with self.db() as db:
            db.execute("PRAGMA busy_timeout=0")
            try:
                db.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as error:
                if error.sqlite_errorcode == sqlite3.SQLITE_BUSY:
                    raise ValueError("Há uma gravação em andamento. Tente novamente quando ela terminar.") from error
                raise
            if enabled:
                active = db.execute("""SELECT 1 FROM tasks WHERE status='running'
                                       AND (kind!='scan' OR dry=0)""").fetchone()
                if active:
                    raise ValueError("Aguarde a tarefa operacional terminar para ativar o TESTE.")
                db.execute("UPDATE tasks SET dry=1 WHERE kind='scan' AND status='queued'")
                db.execute("""UPDATE tasks SET status='skipped', detail='test_mode', finished=unixepoch()
                              WHERE kind='export' AND status='queued'""")
            db.execute("""INSERT INTO settings(name,value) VALUES ('test_mode',?)
                          ON CONFLICT(name) DO UPDATE SET value=excluded.value""",
                       ("true" if enabled else "false",))

    @serialized_write
    def enqueue(self, kind, dry=False):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            if kind == "scan" and self.test_mode(db):
                dry = True
            pending = db.execute("SELECT id FROM tasks WHERE kind=? AND dry=? AND status='queued'", (kind, dry)).fetchone()
            if pending:
                return pending["id"]
            return db.execute("INSERT INTO tasks(kind,dry) VALUES (?,?)", (kind, dry)).lastrowid

    @serialized_write
    def cancel_queued_task(self, identity):
        with self.db() as db:
            result = db.execute("""UPDATE tasks SET status='cancelled', finished=unixepoch()
                                 WHERE id=? AND status='queued'""", (identity,))
            if result.rowcount:
                return True
            row = db.execute("SELECT status FROM tasks WHERE id=?", (identity,)).fetchone()
            if row is None:
                return None
            return row["status"] == "cancelled"

    @serialized_write
    def claim_task(self):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE status='queued' ORDER BY id LIMIT 1").fetchone()
            if not task:
                return
            test_at_start = self.test_mode(db)
            db.execute("UPDATE tasks SET status='running', started=coalesce(started,unixepoch()) WHERE id=?", (task["id"],))
        return task, test_at_start

    def step(self):
        claimed = self.claim_task()
        if claimed is None:
            return
        task, test_at_start = claimed
        self.progress.start(task)
        status, detail = "done", None
        try:
            if task["kind"] == "scan":
                if task["dry"] or test_at_start:
                    self.simulate(task["id"])
                else:
                    self.scan(task_id=task["id"])
            elif test_at_start:
                status, detail = "skipped", "test_mode"
            elif task["kind"] == "replace_hevc":
                detail = replacements.execute(self, json.loads(task["payload"]), task["id"])
            elif task["kind"] == "apply_rule":
                detail = self.apply_rule(task["rule_pattern"], task["id"])
            elif task["kind"] == "inventory":
                self.inventory()
            else:
                self.export()
        except (OSError, ValueError, sqlite3.Error) as error:
            LOG.exception("Falha na tarefa %s do Anime Organizer", task["id"])
            status, detail = "failed", type(error).__name__
        self.write_statement("UPDATE tasks SET status=?, detail=?, finished=unixepoch() WHERE id=?",
                             (status, detail, task["id"]))
        self.progress.finish(status)
        if status == "done" and task["kind"] == "scan" and (task["dry"] or test_at_start):
            try:
                shutil.rmtree(self.checkpoint_root / str(task["id"]))
            except FileNotFoundError:
                pass
            except OSError:
                LOG.warning("Não foi possível limpar o checkpoint concluído da tarefa %s.", task["id"])
        return True

    def record(self, root, path, category, reason, evidence=None):
        self.write_statement("""INSERT INTO downloads(source,path,category,reason,evidence)
                             VALUES (?,?,?,?,?) ON CONFLICT(source,path) DO UPDATE SET
                             category=excluded.category,reason=excluded.reason,evidence=excluded.evidence,
                             updated=unixepoch()""",
                             (str(root), str(path), category, reason, json.dumps(evidence or {})))

    @serialized_write
    def classify_content(self, source, path, category):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            known = db.execute("""SELECT 1 FROM downloads WHERE source=? AND path=?
                                  UNION SELECT 1 FROM simulation_results WHERE source=? AND path=?""",
                               (source, path, source, path)).fetchone()
            relative = Path(path.rsplit(" :: ", 1)[-1])
            if category == "ignore_parent":
                folder = Path(path.split(" :: ", 1)[0]).parent
                if folder == Path(".") or source not in {str(root) for root in self.sources}:
                    raise ValueError("Select a video inside a source folder")
            else:
                folder = None
            restoring = category == "unknown" and db.execute(
                "SELECT 1 FROM content_decisions WHERE source=? AND path=?",
                (source, path)).fetchone()
            if not restoring and (not known or relative.suffix.lower() not in self.videos):
                raise ValueError("Select a video from the analysis results")
            if folder:
                path, category = str(folder), "ignored_folder"
            prefix = path + "/"
            params = (source, path, len(prefix), prefix, bool(folder))
            if category == "unknown":
                db.execute("DELETE FROM content_decisions WHERE source=? AND path=?", (source, path))
            else:
                db.execute("""INSERT INTO content_decisions(source,path,category) VALUES (?,?,?)
                              ON CONFLICT(source,path) DO UPDATE SET category=excluded.category,updated=unixepoch()""",
                           (source, path, category))
            scope = "source=? AND (path=? OR (substr(path,1,?)=? AND ?))"
            if not self.dry or category in {"ignored_file", "ignored_folder"}:
                db.execute(f"UPDATE files SET status='blocked' WHERE {scope} AND status IN ('pending','ignored')",
                           params)
            db.execute("INSERT INTO history(event,detail) VALUES ('content_classified',?)",
                       (json.dumps({"source": source, "path": path, "category": category}),))
        return self.enqueue("scan", dry=True) if self.dry else None

    def content_decision(self, source, path, db=None):
        path = str(path)
        sql = """SELECT category FROM content_decisions WHERE source=? AND
                 (path=? OR (category='ignored_folder' AND substr(?,1,length(path)+1)=path || '/'))
                 ORDER BY category='ignored_folder' DESC LIMIT 1"""
        args = (str(source), path, path)
        rows = db.execute(sql, args).fetchall() if db is not None else self.rows(sql, args)
        return rows[0]["category"] if rows else None

    def ignored_directories(self):
        with self.db(self.analysis_database) as db:
            row = db.execute("SELECT value FROM settings WHERE name='ignored_directories'").fetchone()
        return json.loads(row["value"]) if row else []

    def set_ignored_directories(self, directories):
        names = {}
        for value in directories:
            name = value.strip()
            if name:
                media.safe_component(name)
                names.setdefault(name.casefold(), name)
        result = list(names.values())
        self.write_statement("""INSERT INTO settings(name,value) VALUES ('ignored_directories',?)
                             ON CONFLICT(name) DO UPDATE SET value=excluded.value""",
                             (json.dumps(result, ensure_ascii=False),))
        return result

    def test_match_confirmation(self):
        values = self.rows("SELECT value FROM settings WHERE name='test_match_confirmation'")
        return bool(values and values[0]["value"] == "true")

    def set_test_match_confirmation(self, enabled):
        self.write_statement("""INSERT INTO settings(name,value) VALUES ('test_match_confirmation',?)
                             ON CONFLICT(name) DO UPDATE SET value=excluded.value""",
                             ("true" if enabled else "false",))

    def scan_workers(self):
        with self.db(self.analysis_database) as db:
            row = db.execute("SELECT value FROM settings WHERE name='scan_workers'").fetchone()
        return int(row["value"]) if row else DEFAULT_SCAN_WORKERS

    @serialized_write
    def set_scan_workers(self, workers):
        if not 1 <= workers <= MAX_SCAN_WORKERS:
            raise ValueError("Invalid scan worker count")
        with self.db(self.analysis_database) as db:
            db.execute("""INSERT INTO settings(name,value) VALUES ('scan_workers',?)
                          ON CONFLICT(name) DO UPDATE SET value=excluded.value""", (str(workers),))

    def scan_stamp(self, root, relative):
        try:
            with media.regular(root, relative) as handle:
                return json.dumps(media.fingerprint(handle))
        except (OSError, ValueError):
            return None

    def checkpoint_action(self, action, root, relative, stamp):
        if action:
            action()
        if stamp is not None:
            self.write_statement("""INSERT INTO test_checkpoint(source,path,stamp) VALUES (?,?,?)
                                 ON CONFLICT(source,path) DO UPDATE SET stamp=excluded.stamp""",
                                 (str(root), str(relative), stamp))

    def prune_checkpoint(self, paths):
        if not paths:
            return
        def prune():
            with self.db() as db:
                db.executemany("DELETE FROM test_checkpoint WHERE source=? AND path=?", paths)
                db.executemany("DELETE FROM downloads WHERE source=? AND path=?", paths)
        self.run_write(prune)

    def folder_matches(self, path, classification):
        body, _, parsed = triage.media_name(path)
        title = parsed.get("title") or body
        group = "movies" if classification == "anime_movie" or parsed.get("kind") == "movie" else "series"
        key = (title, group)
        with self.folder_lock:
            result = self.folder_cache.get(key)
            owner = result is None
            if owner:
                result = self.folder_cache[key] = Future()
        if owner:
            try:
                result.set_result(self.find_library_folders(title, group))
            except BaseException as error:
                result.set_exception(error)
        return result.result()

    def cached_metadata(self, provider, title_key, group):
        with self.db(self.analysis_database) as db:
            row = db.execute("""SELECT results FROM metadata_lookup_cache
                             WHERE provider=? AND title_key=? AND media_group=? AND expires_at>unixepoch()""",
                             (provider, title_key, group)).fetchone()
        return json.loads(row["results"]) if row else None

    def cache_metadata(self, provider, title_key, group, results):
        ttl = 7 * 24 * 3600 if results else 6 * 3600
        self.background_write(partial(self.write_statement, """INSERT INTO metadata_lookup_cache
                      (provider,title_key,media_group,results,expires_at) VALUES (?,?,?,?,unixepoch()+?)
                      ON CONFLICT(provider,title_key,media_group) DO UPDATE SET
                      results=excluded.results,expires_at=excluded.expires_at""",
                      (provider, title_key, group, json.dumps(results), ttl), database=self.analysis_database))

    def metadata_priority(self):
        with self.db(self.analysis_database) as db:
            row = db.execute("SELECT value FROM settings WHERE name='metadata_priority'").fetchone()
        return json.loads(row["value"]) if row else {"series": [], "movies": []}

    def find_library_folders(self, title, group):
        def ranked(titles):
            if not titles:
                return []
            matches = []
            for folder in self.folder_names:
                choices = [(triage.folder_score(alias, folder), alias, provider) for alias, provider in titles]
                (score, reason), alias, provider = max(choices, key=lambda item: item[0][0])
                if score:
                    matches.append(dict(title=folder, similarity=score, method=reason, matched_title=alias,
                                        provider=provider))
            return sorted(matches, key=lambda row: (-row["similarity"], row["title"].casefold()))

        matches = ranked([(title, None)])
        alternatives = []
        ambiguous_metadata = False
        if self.metadata and self.folder_names and (not matches or matches[0]["method"] == "levenshtein"):
            for provider in self.metadata_priority().get(group, []):
                report = self.metadata.find(title, group, [provider], cache=self)
                titles = {}
                identities = set()
                for item in report["matches"]:
                    identities.add(item["id"])
                    for alias in (item["title"], *item.get("aliases", [])):
                        if isinstance(alias, str):
                            titles[alias] = provider
                candidates = ranked(list(titles.items()))
                if candidates:
                    selected = {candidate["title"] for candidate in candidates}
                    alternatives = [match for match in matches if match["title"] not in selected]
                    matches = candidates
                    ambiguous_metadata = len(identities) > 1
                    break
        preferred = None
        if matches and not ambiguous_metadata:
            best = matches[0]
            if len(matches) == 1 or best["similarity"] > matches[1]["similarity"]:
                preferred = best["title"]
        return (matches + alternatives)[:10], preferred

    def scan(self, dry=False, *, refresh_inventory=True, workers=None, task_id=None):
        workers = self.scan_workers() if workers is None else workers
        self.progress.update(workers=workers)
        if refresh_inventory:
            self.inventory()
        with media.directory(self.library) as fd:
            self.folder_names = tuple(entry.name for entry in os.scandir(fd) if entry.is_dir(follow_symlinks=False)
                                      and not entry.name.startswith("."))
        self.folder_cache = {}
        self.progress.phase("torrent_status")
        torrents = self.torrents.fetch() if self.torrents else None
        dry = dry or self.dry
        prepare = partial(self.prepare_scan_file, dry=dry, torrents=torrents, task_id=task_id)
        ignored_paths = {(row["source"], row["path"]) for row in self.rows(
            "SELECT source,path FROM content_decisions WHERE category='ignored_folder'")}
        files = self.enumerate_files(self.sources, "count_sources",
                                     ignored_dirs={name.casefold() for name in self.ignored_directories()},
                                     ignored_paths=ignored_paths)
        self.scan_collisions = set()
        self.occupied_slots = {}
        if self.automatic and not dry:
            self.occupied_slots = replacements.inventory_slots(self)
            seen = set()
            for _, path in files:
                key = self.release_slot(path)
                if key in seen:
                    self.scan_collisions.add(key)
                elif key[0] and key[2]:
                    seen.add(key)
        checkpoints = {}
        reused = 0
        total = len(files)
        if self.simulation:
            self.progress.phase("checking_checkpoint")
            checkpoints = {(row["source"], row["path"]): row["stamp"]
                           for row in self.rows("SELECT source,path,stamp FROM test_checkpoint")}
            if checkpoints:
                pending_files = []
                stale = set(checkpoints)
                for root, path in files:
                    key = str(root), str(path)
                    if key in checkpoints and self.scan_stamp(root, path) == checkpoints[key]:
                        stale.remove(key)
                        reused += 1
                    else:
                        pending_files.append((root, path))
                self.prune_checkpoint(stale)
                files = pending_files
        self.progress.phase("scanning", total)
        self.progress.update(done=reused, reused=reused)
        deferred = self.scan_batch(files, workers, partial(prepare, defer_confirmation=not dry or self.confirm_test_matches),
                                   done=reused, task_id=task_id)
        if deferred:
            self.progress.phase("verifying_library", len(deferred))
            self.scan_batch(deferred, workers, prepare, task_id=task_id)
        if not dry and self.automatic and self.preserve_existing:
            self.learn_existing_rules(task_id, torrents, files)

    def scan_batch(self, files, workers, prepare, *, done=0, task_id=None):
        # Apply decisions in traversal order and drain the writer before the next phase.
        deferred = []
        if files:
            self.progress.update(path=str(files[0][1]))
        pending = deque()
        writes = deque()

        def submit(pool, root, path):
            stamp = self.scan_stamp(root, path) if self.simulation else None
            return root, path, stamp, pool.submit(prepare, root, path)

        try:
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="anime-scan") as pool:
                remaining = iter(files)
                for _, (root, path) in zip(range(workers), remaining):
                    pending.append(submit(pool, root, path))
                while pending:
                    root, path, stamp, future = pending.popleft()
                    self.progress.update(path=str(path))
                    action = future.result()
                    if action is DEFERRED_CONFIRMATION:
                        deferred.append((root, path))
                        action = None
                    if self.simulation and action:
                        action = partial(self.checkpoint_action, action, root, path, stamp)
                    elif task_id is not None and action:
                        action = partial(self.log_scan_outcome, action, root, path, task_id)
                    if action:
                        writes.append(self.submit_write(action))
                    if len(writes) >= 256:
                        writes.popleft().result()
                    done += 1
                    self.progress.update(done=done)
                    following = next(remaining, None)
                    if following:
                        root, path = following
                        pending.append(submit(pool, root, path))
        finally:
            # A FIFO barrier also waits for cache updates submitted by analysis workers.
            self.run_write(lambda: None)
        for write in writes:
            write.result()
        return deferred

    def log_scan_outcome(self, action, root, path, task_id):
        action()
        if path.suffix.casefold() not in self.videos:
            return
        with self.db() as db:
            row = db.execute("""SELECT d.reason,f.status,f.suggestion,f.context FROM downloads d
                              LEFT JOIN files f ON d.source=f.source AND d.path=f.path
                              WHERE d.source=? AND d.path=?""", (str(root), str(path))).fetchone()
            if not row or row["reason"] in {"approved", "organized", "duplicate", "already_in_library"}:
                return
            if row["reason"] in {"incomplete_or_unstable", "incomplete_download", "torrent_api_unavailable",
                                 "torrent_not_confirmed", "torrent_incomplete"}:
                status = "awaiting_analysis"
            elif row["status"] == "pending" and row["reason"] in {"review_required", "learned_rule", "admin_classified"}:
                status = "awaiting_review"
            else:
                status = "not_copied"
            detail = {"source": str(root), "path": str(path), "message": row["reason"],
                      "title": json.loads(row["suggestion"] or "{}").get("title"),
                      "rule": json.loads(row["context"] or "{}").get("rule")}
            db.execute("INSERT INTO history(event,detail,task,operation) VALUES (?,?,?,'scan')",
                       (status, json.dumps(detail), task_id))

    def record_blocked(self, root, path, category, reason, context):
        self.record(root, path, category, reason, context)
        self.block_pending(root, path)

    def prepare_scan_file(self, root, relative, *, dry, torrents, defer_confirmation=False, task_id=None):
        category, reason = triage.classify(relative, self.videos, self.subtitles, self.excluded)
        torrent, blocked = self.torrents.evidence(root, relative, torrents) if self.torrents else (None, None)
        context = {"parent": str(relative.parent), "torrent": torrent}
        manual = self.content_decision(root, relative) if category in {"unknown", "archive"} else None
        if manual and manual not in triage.ANIME:
            return partial(self.record_blocked, root, relative, manual, "admin_excluded", context)
        if blocked and category in {"archive", "unknown"}:
            return partial(self.record_blocked, root, relative, category, blocked, context)
        if reason == "anime_identity_unconfirmed":
            return self.prepare_inspection(str(root), root, relative, dry, torrent=torrent,
                                           defer_confirmation=defer_confirmation, task_id=task_id)
        if category == "archive":
            if not dry:
                return partial(self.scan_archive, root, relative, torrent=torrent)
            reason = "archive_not_extracted_in_test"
        return partial(self.record, root, relative, category, reason, context)

    def enumerate_files(self, roots, counting_phase, *, suffixes=None, onerror=None, ignored_dirs=frozenset(), ignored_paths=frozenset()):
        self.progress.phase(counting_phase)
        files = []
        for root in roots:
            for folder, dirs, names in os.walk(root, followlinks=False, onerror=onerror):
                self.progress.update(path=str(Path(folder).relative_to(root)))
                relative_dir = Path(folder).relative_to(root)
                dirs[:] = sorted(d for d in dirs if not d.startswith(".") and d.casefold() not in ignored_dirs
                                 and (str(root), str(relative_dir / d)) not in ignored_paths)
                for name in sorted(names):
                    path = Path(folder, name)
                    if name.startswith(".") or path.is_symlink() or (suffixes and path.suffix.lower() not in suffixes):
                        continue
                    files.append((root, path.relative_to(root)))
        return files

    def walk_files(self, roots, phase, *, suffixes=None, onerror=None):
        files = self.enumerate_files(roots, "count_library" if phase == "inventory" else "count_sources",
                                     suffixes=suffixes, onerror=onerror)
        self.progress.phase(phase, len(files))
        for position, (root, path) in enumerate(files):
            self.progress.update(path=str(path), done=position)
            yield root, path
            self.progress.update(done=position + 1)

    def simulate(self, task):
        workers = self.scan_workers()
        self.progress.update(workers=workers)
        checkpoint = self.checkpoint_root / str(task)
        confirm_matches = self.test_match_confirmation()
        ready = checkpoint / "ready-v1"
        simulation = copy(self)
        simulation.database = checkpoint / "analysis.sqlite3"
        simulation.simulation = True
        simulation.confirm_test_matches = confirm_matches
        if not ready.is_file():
            self.inventory()
            checkpoint.mkdir(parents=True, exist_ok=True)
            self.run_write(partial(self.prepare_simulation_database, simulation))
            media.publish(self.database.parent, (self.checkpoint_root.name, checkpoint.name, ready.name),
                          lambda handle: handle.write(b"1"), replace=True)
        simulation.scan(dry=True, refresh_inventory=False, workers=workers)
        self.progress.phase("writing_report")
        self.publish_simulation_report(simulation, task)

    def prepare_simulation_database(self, simulation):
        with self.db() as original, simulation.db() as snapshot:
            original.backup(snapshot)
            snapshot.execute("DELETE FROM downloads")
            snapshot.execute("""CREATE TABLE IF NOT EXISTS test_checkpoint (
                             source TEXT NOT NULL, path TEXT NOT NULL, stamp TEXT NOT NULL, PRIMARY KEY(source,path))""")

    @serialized_write
    def publish_simulation_report(self, simulation, task):
        with simulation.db() as snapshot, self.db() as actual:
            actual.execute("DELETE FROM simulation_results WHERE task=?", (task,))
            actual.executemany("""INSERT INTO simulation_results
                               (task,source,path,category,status,reason,destination,bytes,folder_matches)
                               VALUES (?,?,?,?,?,?,?,?,?)""",
                               simulation.predictions(task, snapshot))
            actual.execute("""DELETE FROM simulation_results WHERE task NOT IN
                              (SELECT id FROM tasks WHERE kind='scan' AND dry=1
                               AND (status='done' OR id=?) ORDER BY id DESC LIMIT 5)""", (task,))

    def predictions(self, task, db):
        claimed = set()
        patterns = self.library_patterns()
        for row in db.execute("""SELECT d.source,d.path,d.category,d.reason,
                               f.status,f.suggestion,f.evidence,f.context,f.bytes,d.evidence AS download_evidence
                               FROM downloads d LEFT JOIN files f
                               ON d.source=f.source AND d.path=f.path ORDER BY d.source,d.path"""):
            status, reason, destination = "excluded", row["reason"], None
            if row["reason"] == "admin_excluded":
                reason = "admin_excluded"
            elif row["category"] == "archive":
                status = "review"
            elif row["reason"] in {"incomplete_or_unstable", "incomplete_download", "torrent_api_unavailable",
                                     "torrent_not_confirmed", "torrent_incomplete"}:
                status = "blocked"
            elif reason in {"already_in_library", "candidate_in_library"}:
                status = "unchanged"
                destination = json.loads(row["download_evidence"])["library_match"]
            elif row["status"] in {"organized", "duplicate"}:
                status, reason = "unchanged", row["status"]
            elif row["status"] == "pending":
                decision = json.loads(row["suggestion"])
                context = json.loads(row["context"] or "{}")
                decision = self.apply_library_pattern(Path(row["path"]), decision, context, patterns)
                evidence = json.loads(row["evidence"])
                status, reason = "review", "approval_required"
                if any(item["type"] == "unreadable" for item in evidence):
                    status, reason = "blocked", "unreadable_media"
                elif decision.get("title"):
                    try:
                        if decision.get("season") is None and decision.get("numbering") == "absolute":
                            candidates = json.loads(row["context"]).get("candidates", [])
                            if len(candidates) == 1 and candidates[0]["season"] is not None:
                                decision = {**decision, "season": candidates[0]["season"], "library_match": candidates[0]["id"]}
                        placement = self.placement(db, Path(row["path"]), decision)
                        destination = str(placement.destination)
                        try:
                            with media.regular(self.library, placement.destination):
                                status, reason = "review", "destination_exists"
                        except FileNotFoundError:
                            if row["category"] in triage.ANIME and self.automatic and any(item["confirmed"] for item in evidence):
                                status, reason = "planned_copy", "confirmed_active_rule"
                    except (OSError, ValueError, KeyError, TypeError):
                        reason = "destination_unconfirmed"
            if status == "planned_copy":
                if destination in claimed:
                    status, reason = "review", "planned_destination_collision"
                else:
                    claimed.add(destination)
            matches = json.loads(row["context"] or "{}").get("folder_matches", []) if row["status"] == "pending" else []
            yield task, row["source"], row["path"], row["category"], status, reason, destination, row["bytes"] or 0, json.dumps(matches)

    def simulation_report(self, offset=0):
        with self.db() as db:
            tasks = db.execute("""SELECT id,status,detail FROM tasks WHERE kind='scan' AND dry=1 AND status!='cancelled'
                                ORDER BY status='running' DESC, status!='queued' DESC, id DESC LIMIT 1""").fetchone()
            if not tasks:
                return {"task": None, "summary": [], "items": []}
            summary = db.execute("""SELECT status,count(*) AS count,sum(bytes) AS bytes FROM simulation_results
                                  WHERE task=? GROUP BY status""", (tasks["id"],))
            items = db.execute("""SELECT s.source,s.path,s.category,s.status,s.reason,s.destination,s.bytes,s.folder_matches,
                                       c.category AS manual_category
                                FROM simulation_results s
                                LEFT JOIN content_decisions c ON c.source=s.source AND c.path=s.path
                                WHERE s.task=? ORDER BY CASE s.status WHEN 'planned_copy' THEN 0 WHEN 'review' THEN 1
                                WHEN 'blocked' THEN 2 ELSE 3 END, s.source, s.path LIMIT 100 OFFSET ?""",
                               (tasks["id"], offset))
            return {"task": dict(tasks), "summary": [dict(row) for row in summary], "items": [{**dict(row), "folder_matches": json.loads(row["folder_matches"])} for row in items]}

    def inventory(self):
        entries = []
        failures = []
        for root, relative in self.walk_files([self.library], "inventory", suffixes=self.videos, onerror=failures.append):
            try:
                with media.regular(self.library, relative) as handle:
                    marker = json.dumps(media.fingerprint(handle))
            except (ValueError, OSError):
                continue
            _, group, parsed = triage.media_name(relative)
            entries.append((str(relative), marker, triage.normalized(parsed.get("title") or relative.stem),
                            group, json.dumps(parsed)))
        self.publish_inventory(entries, complete=not failures)

    @serialized_write
    def publish_inventory(self, entries, *, complete):
        with self.db() as db:
            db.executemany("""INSERT INTO inventory(path,fingerprint,title_key,release_group,metadata)
                              VALUES (?,?,?,?,?) ON CONFLICT(path) DO UPDATE SET
                              fingerprint=excluded.fingerprint,sha256=NULL,title_key=excluded.title_key,
                              release_group=excluded.release_group,metadata=excluded.metadata
                              WHERE excluded.fingerprint != inventory.fingerprint""", entries)
            if complete:
                observed = {entry[0] for entry in entries}
                db.executemany("DELETE FROM inventory WHERE path=?",
                               [(row[0],) for row in db.execute("SELECT path FROM inventory") if row[0] not in observed])

    def candidate_rows(self, path):
        _, group, parsed = triage.media_name(path)
        title = triage.normalized(parsed.get("title") or path.stem)
        rows = self.rows("SELECT id,path FROM inventory WHERE title_key=? OR (release_group=? AND release_group!='') LIMIT 1000",
                         (title, group))
        if not rows:
            token = max(title.split(), key=len, default="")
            if token:
                rows = self.rows("SELECT id,path FROM inventory WHERE instr(title_key,?)>0 LIMIT 1000", (token,))
        return rows

    @serialized_write
    def block_pending(self, root, path):
        prefix = str(path) + " :: "
        with self.db() as db:
            db.execute("""UPDATE files SET status='blocked'
                          WHERE source=? AND status='pending' AND (path=? OR substr(path,1,?)=?)""",
                       (str(root), str(path), len(prefix), prefix))

    def scan_archive(self, root, path, *, torrent=None):
        reason = "archive_review_required"
        packed = None
        try:
            with media.regular(root, path) as source:
                marker = media.fingerprint(source)
                if time.time_ns() - marker[3] < self.stability * 10**9:
                    self.record(root, path, "archive", "incomplete_or_unstable")
                    return
                if self.archive_formats and path.name.lower().endswith(self.archive_formats):
                    with archive.materialize(source, path, self.temporary, self.archive_config) as (work, members):
                        packed = {"archive": str(path), "marker": marker, "source": str(root)}
                        for member in members:
                            category, detail = triage.classify(member, self.videos, self.subtitles, self.excluded)
                            if detail == "anime_identity_unconfirmed":
                                self.inspect(str(root), work, member, True, packed=packed, torrent=torrent)
                            else:
                                self.record(root, f"{path} :: {member}", category, detail)
                    reason = "archive_members_reviewed"
        except (OSError, ValueError) as error:
            reason = str(error) if isinstance(error, ValueError) else "archive_unreadable"
        self.record(root, path, "archive", reason, {"torrent": torrent})
        if reason != "archive_members_reviewed":
            self.block_pending(root, path)

    def library_match(self, source_handle, fingerprint, digest, sample_digest, *, confirm):
        with self.db(self.analysis_database) as db:
            candidates = db.execute("""SELECT path,fingerprint,sha256 FROM inventory WHERE
                                       json_extract(fingerprint,'$[2]')=?
                                       AND (?='' OR sha256=? OR sha256 IS NULL)
                                       ORDER BY sha256 IS NULL,path""", (fingerprint[2], digest, digest)).fetchall()
        for row in candidates:
            try:
                with media.regular(self.library, Path(row["path"])) as handle:
                    marker = media.fingerprint(handle)
                    if json.dumps(marker) != row["fingerprint"]:
                        continue
                    known = row["sha256"]
                    if not (known and known == digest):
                        if media.sample_checksum(handle, marker[2]) != sample_digest:
                            continue
                        if not confirm:
                            if media.fingerprint(handle) == marker:
                                return (row["path"], False), digest
                            continue
                        if not digest:
                            digest = media.checksum(source_handle)
                        if not known:
                            known = digest if marker == fingerprint else media.checksum(handle)
                            if media.fingerprint(handle) != marker:
                                continue
                            self.background_write(partial(
                                self.write_statement, "UPDATE inventory SET sha256=? WHERE path=? AND fingerprint=?",
                                (known, row["path"], row["fingerprint"]), database=self.analysis_database))
                    if known == digest:
                        return (row["path"], True), digest
            except (OSError, ValueError):
                continue
        return None, digest

    def analyze(self, handle, source, path, actual, sidecars, dry, *, defer_confirmation=False):
        # Probe inputs can change independently of the video.
        def probe_inputs():
            markers = []
            for name, root, relative in sidecars:
                try:
                    with media.regular(root, relative) as subtitle:
                        marker = media.fingerprint(subtitle)
                except (ValueError, OSError):
                    marker = None
                markers.append((name, marker))
            return json.dumps([1, self.ocr, markers])

        inputs = probe_inputs()
        fingerprint = json.dumps(actual)
        with self.db(self.analysis_database) as db:
            saved = db.execute(
                "SELECT * FROM file_analysis WHERE source=? AND path=? AND fingerprint=?",
                (source, str(path), fingerprint),
            ).fetchone()
        queued = []
        if saved is None or saved["inputs"] != inputs:
            queued = [entry for _, entry in self.deferred_entries(self.deferred_directory(source, path).glob("*.json"))
                      if entry["fingerprint"] == fingerprint]
        if queued:
            latest = max(queued, key=lambda entry: entry["saved_ns"])
            if saved is None or latest["saved_ns"] > saved["saved_ns"]:
                saved = latest
        if isinstance(saved, sqlite3.Row):
            saved = dict(saved)
        old_digest = saved["sha256"] if saved else ""
        old_sample = saved.get("sample_sha256", "") if saved else ""
        sample_digest = old_sample or media.sample_checksum(handle, actual[2])
        match, digest = self.library_match(handle, actual, old_digest, sample_digest,
                                           confirm=(not dry or self.confirm_test_matches) and not defer_confirmation)
        if defer_confirmation and match and not match[1]:
            return None, match
        candidate = match[0] if match and not match[1] else None
        reusable = saved and (saved["inputs"] == inputs or (not saved["inputs"] and dry and match and not sidecars))
        if reusable:
            if (digest == old_digest and sample_digest == old_sample
                    and candidate == saved.get("library_candidate")):
                return json.loads(saved["evidence"]), match
            inputs, dry, evidence = saved["inputs"], saved["tested"], json.loads(saved["evidence"])
        elif match and (dry or match[1]) and not sidecars:
            # TESTE can report a library candidate without probing the media.
            inputs, evidence = "", []
        else:
            evidence = media.inspect(handle, sidecars, **self.ocr)
        if (not any(entry["type"] == "unreadable" for entry in evidence)
                and media.fingerprint(handle) == actual and (not inputs or probe_inputs() == inputs)):
            result = dict(source=source, path=str(path), fingerprint=fingerprint, inputs=inputs,
                          sha256=digest, sample_sha256=sample_digest, library_candidate=candidate, evidence=json.dumps(evidence),
                          tested=int(dry), saved_ns=time.time_ns())
            if self.writer is not None:
                try:
                    item = self.defer_analysis(result)
                except OSError as error:
                    raise sqlite3.OperationalError("Could not persist queued analysis") from error
                self.background_write(partial(self.persist_spooled_analysis, item, result))
                return evidence, match
            try:
                self.save_analysis(result)
            except sqlite3.OperationalError as error:
                if not sqlite_busy(error):
                    raise
                try:
                    self.defer_analysis(result)
                except OSError as queue_error:
                    raise error from queue_error
        return evidence, match

    def inspect(self, source, root, path, dry, *, packed=None, torrent=None):
        action = self.prepare_inspection(source, root, path, dry, packed=packed, torrent=torrent)
        if action:
            action()

    def prepare_inspection(self, source, root, path, dry, *, packed=None, torrent=None, defer_confirmation=False, task_id=None):
        display = f"{packed['archive']} :: {path}" if packed else str(path)
        manual = self.content_decision(source, display)
        if manual and manual not in triage.ANIME:
            return partial(self.record_blocked, source, display, manual, "admin_excluded", {})
        context = {"parent": str(path.parent), "torrent": torrent}
        try:
            with media.regular(root, path) as handle:
                actual = media.fingerprint(handle)
                mark = packed["marker"] if packed else actual
                if actual[2] < self.min_bytes or (not packed and time.time_ns() - actual[3] < self.stability * 10**9):
                    return partial(self.record, source, display, "unknown", "incomplete_or_unstable", context)
                files = self.rows("SELECT * FROM files WHERE source=? AND path=?", (source, display))
                if files and json.loads(files[0]["fingerprint"]) == mark and files[0]["status"] in {"organized", "duplicate", "ignored", "replaced"}:
                    return partial(self.record, source, display, files[0]["classification"], files[0]["status"], context)
                with media.directory(root, path.parts[:-1]) as fd:
                    neighbors = sorted(os.listdir(fd))
                context["neighbors"] = neighbors[:20]
                sidecars = [(name, root, path.parent / name) for name in neighbors
                            if Path(name).suffix.lower() in self.subtitles and
                            (Path(name).stem == path.stem or Path(name).stem.startswith(path.stem + "."))]
                match = None
                try:
                    if packed:
                        evidence = media.inspect(handle, sidecars, **self.ocr)
                    else:
                        evidence, match = self.analyze(handle, source, path, actual, sidecars, dry,
                                                       defer_confirmation=defer_confirmation)
                        if evidence is None:
                            return DEFERRED_CONFIRMATION
                except (subprocess.SubprocessError, ValueError, OSError):
                    evidence = [{"type": "unreadable", "confirmed": False}]
                if media.fingerprint(handle) != actual:
                    return
                if match and (dry or match[1]):
                    context["library_match"], confirmed = match
                    reason = "already_in_library" if confirmed else "candidate_in_library"
                    if dry:
                        return partial(self.record_observed_match, source, display, manual or "unknown", reason, context,
                                       confirmed)
                    return partial(self.record_verified_duplicate, source, display, manual or "unknown", context, task_id)
        except (ValueError, OSError):
            return
        if not packed:
            matches, preferred = self.folder_matches(path, manual)
            context["folder_matches"] = matches
            context["preferred_folder"] = preferred
        return partial(self.finish_inspection, source, path, dry, packed, display, mark, actual[2], evidence, context, task_id)

    @serialized_write
    def finish_inspection(self, source, path, dry, packed, display, mark, size, evidence, context, task_id):
        manual = self.content_decision(source, display)
        if manual and manual not in triage.ANIME:
            self.record_blocked(source, display, manual, "admin_excluded", context)
            return
        _, _, decision = triage.media_name(path)
        rules = []
        if self.movie_collision == "remembered" and not packed:
            rules = self.rows("SELECT * FROM rules WHERE pattern=? AND active=1", (self.movie_rule(path),))
        if rules:
            decision = json.loads(rules[0]["decision"])
        elif decision.get("title") and not decision.get("kind") and not decision.get("numbering"):
            rules = self.rows("SELECT * FROM rules WHERE pattern=? AND active=1", (decision["title"].casefold(),))
            if rules:
                decision.update(json.loads(rules[0]["decision"]))
        if not rules and not packed and not manual and decision.get("episode") and not decision.get("kind"):
            rules = self.rows("SELECT * FROM rules WHERE pattern=? AND active=1",
                              (self.observed_rule_key(self.observed_criteria(path)),))
            if rules:
                saved = json.loads(rules[0]["decision"])
                if saved.get("learned_from") and not saved.get("user_confirmed"):
                    rules = []
                else:
                    decision.update(saved)
        if rules:
            decision = self.resolve_rule_decision(decision)
        classification = "unknown"
        if rules:
            kind = decision.get("kind", "episode")
            classification = {"episode": "anime_episode", "movie": "anime_movie"}.get(kind, "anime_special")
        if manual:
            classification = manual
            kind = {"anime_episode": "episode", "anime_movie": "movie", "anime_special": "special"}[manual]
            decision.update(kind=kind)
            if kind != "episode":
                decision.update(season=0, episode=None if kind == "movie" else decision.get("episode"))
        if (not rules and self.preserve_existing and context.get("preferred_folder")
                and decision.get("title")):
            decision["title"] = context["preferred_folder"]
        candidates = triage.proposal(path, self.candidate_rows(path), self.similarity_weight)
        context.update(candidates=candidates, rule=rules[0]["pattern"] if rules else None)
        context["conflicts"] = [
            *([] if rules or manual else ["anime_identity_unconfirmed"]),
            *([] if decision.get("season") is not None else ["season_unconfirmed"]),
            *([] if decision.get("episode") else ["episode_unconfirmed"]),
            *([] if any(item["confirmed"] for item in evidence) else ["subtitle_unconfirmed"]),
            *(["multiple_matches"] if len(candidates) > 1 else []),
        ]
        self.record(source, display, classification, "admin_classified" if manual else "learned_rule" if rules else "review_required", context)
        for item in evidence:
            if item["type"] == "external" and item["confirmed"] and rules:
                subtitle_path = path.parent / item["name"]
                subtitle_display = f"{packed['archive']} :: {subtitle_path}" if packed else str(subtitle_path)
                self.record(source, subtitle_display, "anime_subtitle", "validated_sidecar")
        with self.db() as db:
            row = db.execute("""
                INSERT INTO files(source,path,fingerprint,status,suggestion,evidence,bytes,classification,context,packed)
                VALUES (?,?,?,'pending',?,?,?,?,?,?) ON CONFLICT(source,path) DO UPDATE SET
                fingerprint=excluded.fingerprint,status='pending',suggestion=excluded.suggestion,
                evidence=excluded.evidence,bytes=excluded.bytes,updated=unixepoch(),
                classification=excluded.classification,context=excluded.context,packed=excluded.packed
                WHERE files.fingerprint != excluded.fingerprint OR files.status IN ('pending','blocked')
                RETURNING id
            """, (source, display, json.dumps(mark), json.dumps(decision), json.dumps(evidence), size, classification,
                  json.dumps(context), json.dumps({**packed, "member": str(path)}) if packed else None)).fetchone()
        if row and decision and self.automatic and rules and not dry and not packed and not manual and any(item["confirmed"] for item in evidence):
            try:
                if self.release_slot(path) in self.scan_collisions:
                    return
                if self.automatic_collision(decision):
                    raise ValueError("Há mais de uma versão ou o episódio já ocupa um destino: revisão necessária.")
                self.approve(row["id"], decision, task_id=task_id, operation="scan")
            except (OSError, ValueError) as error:
                self.audit(row["id"], "conflict", {"message": str(error), "title": decision.get("title"),
                                                    "rule": context["rule"]}, task_id=task_id, operation="scan")

    @contextmanager
    def source_material(self, row):
        root, path = Path(row["source"]), Path(row["path"])
        if root not in self.sources:
            raise ValueError("The source mount is no longer configured")
        mark = json.loads(row["fingerprint"])
        if not row["packed"]:
            yield root, path, mark, False
            return
        packed = json.loads(row["packed"])
        container = Path(packed["archive"])
        if not self.archive_formats or not container.name.lower().endswith(self.archive_formats):
            raise ValueError("Archive extraction is disabled for this format")
        with media.regular(root, container) as source:
            if media.fingerprint(source) != mark:
                raise ValueError("Archive changed since inspection")
            with archive.materialize(source, container, self.temporary, self.archive_config) as (work, members):
                member = Path(packed["member"])
                if member not in members or media.fingerprint(source) != mark:
                    raise ValueError("Archive member changed since inspection")
                with media.regular(work, member) as extracted:
                    marker = media.fingerprint(extracted)
                yield work, member, marker, True

    def record_observed_match(self, source, path, category, reason, context, confirmed):
        self.record(source, path, category, reason, context)
        self.learn_library_pattern(Path(path), Path(context["library_match"]), confirmed)

    @serialized_write
    def learn_library_pattern(self, source, example, confirmed):
        if len(example.parts) < 3:
            return
        _, release_group, original = triage.media_name(source)
        _, _, existing = triage.media_name(example)
        season = triage.SEASON.fullmatch(example.parts[1])
        title = triage.normalized(original.get("title", ""))
        if (not title or not season or not int(season[1]) or not original.get("episode")
                or original["episode"] != existing.get("episode")
                or original.get("kind") or existing.get("kind")):
            return
        try:
            triage.existing_name(example, int(season[1]), original["episode"], source)
            with media.regular(self.library, example) as handle:
                fingerprint = json.dumps(media.fingerprint(handle))
        except (OSError, ValueError):
            return
        self.write_statement("""INSERT INTO library_patterns
                             (title_key,release_group,source_season,folder,example,fingerprint,verified)
                             SELECT ?,?,?,?,?,?,? WHERE EXISTS
                                 (SELECT 1 FROM inventory WHERE path=? AND fingerprint=?)
                             ON CONFLICT(title_key,release_group,source_season,folder)
                             DO UPDATE SET example=excluded.example,fingerprint=excluded.fingerprint,
                             verified=excluded.verified WHERE excluded.verified>library_patterns.verified
                                 OR NOT EXISTS (SELECT 1 FROM inventory WHERE path=library_patterns.example
                                                AND fingerprint=library_patterns.fingerprint)""",
                             (title, release_group, original.get("season", -1), str(example.parent),
                              str(example), fingerprint, int(confirmed), str(example), fingerprint),
                             database=self.analysis_database)

    @staticmethod
    def release_slot(path):
        _, _, parsed = triage.media_name(path)
        return triage.normalized(parsed.get("title", "")), parsed.get("season"), parsed.get("episode")

    def automatic_collision(self, decision):
        if decision.get("kind", "episode") != "episode":
            return False
        title = triage.normalized(decision.get("title", ""))
        slot = (title, decision.get("season"), decision.get("episode"))
        return slot in self.occupied_slots

    @staticmethod
    def observed_criteria(path):
        _, group, original = triage.media_name(path)
        return triage.normalized(original.get("title", "")), group, original.get("season", -1)

    @staticmethod
    def observed_rule_key(criteria):
        return "observed:" + json.dumps(criteria, ensure_ascii=False, separators=(",", ":"))

    def rule_suggestions(self, *, include_active=False, patterns=None):
        hidden = set() if include_active else {row["pattern"] for row in self.rows(
            "SELECT pattern FROM deleted_rules UNION SELECT pattern FROM rules")}
        suggestions = []
        for criteria, matches in (patterns if patterns is not None else self.library_patterns()).items():
            pattern = self.observed_rule_key(criteria)
            if pattern in hidden:
                continue
            ranked = [row for row in matches if row["verified"]] or matches
            sample = Path(ranked[0]["example"])
            season = int(triage.SEASON.fullmatch(sample.parts[1])[1])
            decision = {"title": sample.parts[0], "season": season, "season_folder": sample.parts[1],
                        "library_example": str(sample)}
            suggestions.append({"pattern": pattern, "decision": json.dumps(decision), "applied": 0,
                                "active": False, "suggested": True, "ambiguous": len(ranked) != 1,
                                "verified": bool(ranked[0]["verified"]), "examples": [row["example"] for row in matches]})
        return suggestions

    def resolve_rule_decision(self, decision):
        example = decision.get("library_example")
        if not example:
            return decision
        path = Path(example)
        if (decision["title"], decision.get("season_folder")) != tuple(path.parts[:2]):
            return decision
        rows = self.rows("SELECT id FROM inventory WHERE path=?", (example,))
        if rows:
            return {**decision, "library_match": rows[0]["id"]}
        return decision

    def pending_rule_files(self):
        return self.rows("""SELECT f.id,f.path,f.source,f.context,f.evidence,f.bytes,d.reason FROM files f
                            LEFT JOIN downloads d ON d.source=f.source AND d.path=f.path
                            WHERE f.status='pending' AND f.packed IS NULL ORDER BY f.id""")

    def inventory_rule_examples(self):
        seasons = {}
        occupied = {}
        for entry in self.rows("SELECT path FROM inventory ORDER BY path"):
            example = Path(entry["path"])
            if len(example.parts) != 3:
                continue
            _, group, parsed = triage.media_name(example)
            title = triage.normalized(parsed.get("title", ""))
            folder = triage.SEASON.fullmatch(example.parts[1])
            episode = parsed.get("episode")
            if not folder or not episode or parsed.get("kind"):
                continue
            season = int(folder[1])
            occupied.setdefault(example.parent, set()).add(episode)
            explicit = parsed.get("season")
            if not title or not season or (explicit is not None and explicit != season):
                continue
            if explicit is None and (parsed.get("numbering") != "absolute" or not group):
                continue
            try:
                template = triage.existing_name(example, season, 1)
            except ValueError:
                continue
            key = (title, explicit) if explicit is not None else (title, group, -1)
            seasons.setdefault(key, []).append((example, episode, template))
        examples = {}
        for key, entries in seasons.items():
            folders = {row[0].parent for row in entries}
            templates = {row[2] for row in entries}
            if len(folders) == len(templates) == 1 and len({row[1] for row in entries}) >= 2:
                examples[key] = (entries[0][0], entries[0][2])
        return examples, occupied

    @serialized_write
    def activate_observed_rules(self, candidates):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            if self.test_mode(db):
                return {}
            existing = {row["pattern"]: row for row in db.execute("SELECT pattern,decision,active FROM rules")}
            deleted = {row["pattern"] for row in db.execute("SELECT pattern FROM deleted_rules")}
            manual_titles = {triage.normalized(pattern) for pattern in existing.keys() | deleted
                             if not pattern.startswith(("observed:", "movie:"))}
            activated = {}
            for pattern, decision in candidates.items():
                if pattern in deleted or json.loads(pattern.removeprefix("observed:"))[0] in manual_titles:
                    continue
                prior = existing.get(pattern)
                if prior:
                    saved = json.loads(prior["decision"])
                    if (not prior["active"] or saved.get("user_confirmed")
                            or {k: v for k, v in saved.items() if k != "library_example"}
                            != {k: v for k, v in decision.items() if k != "library_example"}):
                        continue
                    # Reuse the current indexed example within the already learned folder.
                    if saved["library_example"] != decision["library_example"]:
                        db.execute("UPDATE rules SET decision=? WHERE pattern=?", (json.dumps(decision), pattern))
                    activated[pattern] = json.dumps(decision) if saved != decision else prior["decision"]
                    continue
                self.save_rule(db, pattern, decision, None, 5)
                saved = db.execute("SELECT decision FROM rules WHERE pattern=?", (pattern,)).fetchone()["decision"]
                activated[pattern] = saved
                db.execute("INSERT INTO history(event,detail) VALUES ('rule_auto_learned',?)",
                           (json.dumps({"pattern": pattern, "example": decision["library_example"]}),))
            return activated

    def learn_existing_rules(self, task_id, torrents, files):
        self.progress.phase("learning_rules")
        candidates = {}
        observed = self.library_patterns()
        for suggestion in self.rule_suggestions(include_active=True, patterns=observed):
            source_season = json.loads(suggestion["pattern"].removeprefix("observed:"))[2]
            if suggestion["verified"] and len(suggestion["examples"]) == 1 and source_season > 0:
                decision = json.loads(suggestion["decision"])
                decision["learned_from"] = "sha256"
                candidates[suggestion["pattern"]] = decision
        scanned = {(str(root), str(path)) for root, path in files}
        pending = [row for row in self.pending_rule_files() if (row["source"], row["path"]) in scanned
                   and row["reason"] in {"review_required", "learned_rule"}]
        examples, occupied = self.inventory_rule_examples()
        metadata_rules = {}
        anchors = {}
        if self.metadata:
            for row in self.rows("SELECT path FROM inventory"):
                path = Path(row["path"])
                if len(path.parts) != 3:
                    continue
                folder = triage.SEASON.fullmatch(path.parts[1])
                _, _, parsed = triage.media_name(path)
                if folder and int(folder[1]) and parsed.get("episode"):
                    title = triage.normalized(parsed.get("title", ""))
                    if title:
                        anchors.setdefault(title, set()).add((path.parts[0], int(folder[1])))
        priority = self.metadata_priority()["series"] if anchors else []
        for criteria, (placement, _) in examples.items():
            if len(criteria) != 3:
                continue
            if any(item["folder"] != str(placement.parent) for item in observed.get(criteria, [])):
                continue
            season = int(triage.SEASON.fullmatch(placement.parts[1])[1])
            candidates[self.observed_rule_key(criteria)] = {
                "title": placement.parts[0], "season": season, "season_folder": placement.parts[1],
                "library_example": str(placement), "learned_from": "inventory",
            }
        eligible_absolute = {}
        for row in pending:
            path = Path(row["path"])
            _, _, parsed = triage.media_name(path)
            if not parsed.get("episode") or parsed.get("kind"):
                continue
            criteria = self.observed_criteria(path)
            pattern = self.observed_rule_key(criteria)
            absolute = criteria[2] == -1
            evidence = examples.get(criteria if absolute else (criteria[0], criteria[2]))
            if not evidence and priority and pattern not in candidates and criteria not in observed:
                title = parsed.get("title", "")
                key = criteria[0]
                lookup = (key, criteria[2])
                # Only query potential continuations of titles already in the local library.
                prefixes = key.split()
                known_prefix = any(" ".join(prefixes[:end]) in anchors for end in range(1, len(prefixes) + 1))
                if known_prefix and lookup not in metadata_rules:
                    query = f"{title} Season {criteria[2]}" if not absolute and key in anchors else title
                    metadata_rules[lookup] = self.metadata.season_destination(query, priority, anchors, cache=self)
                match = metadata_rules.get(lookup)
                if match:
                    folder, season, provider, metadata_id, count = match
                    if 1 < season <= 99 and (absolute or criteria[2] == season) and (not count or parsed["episode"] <= count):
                        season_folders = [path for path in occupied if path.parts[0] == folder
                                          and int(triage.SEASON.fullmatch(path.parts[1])[1]) == season]
                        if len(season_folders) <= 1:
                            destination = season_folders[0] if season_folders else Path(folder, f"Season {season:02d}")
                            candidates[pattern] = {"title": folder, "season": season, "season_folder": destination.name,
                                                   "library_example": None, "learned_from": provider,
                                                   "metadata_id": metadata_id, "episode_limit": count}
            if not evidence or (absolute and pattern not in candidates) or (not absolute and criteria in observed):
                learned = candidates.get(pattern)
                if learned and learned.get("learned_from") in {"anidb", "anilist"}:
                    destination = Path(learned["title"], learned["season_folder"])
                    if (not learned["episode_limit"] or parsed["episode"] <= learned["episode_limit"]) and parsed["episode"] not in occupied.get(destination, set()):
                        eligible_absolute.setdefault((pattern, parsed["episode"]), []).append(row["id"])
                continue
            placement, template = evidence
            season = int(triage.SEASON.fullmatch(placement.parts[1])[1])
            if not absolute:
                candidates.setdefault(pattern, {"title": placement.parts[0], "season": season,
                                                "season_folder": placement.parts[1], "library_example": str(placement),
                                                "learned_from": "inventory"})
            elif parsed["episode"] not in occupied[placement.parent]:
                try:
                    incoming = triage.existing_name(placement.with_name(path.name), season, 1)
                except ValueError:
                    continue
                if incoming == template:
                    eligible_absolute.setdefault((pattern, parsed["episode"]), []).append(row["id"])
        activated = self.activate_observed_rules(candidates)
        if activated:
            allowed = {ids[0] for ids in eligible_absolute.values() if len(ids) == 1}
            eligible = []
            for row in pending:
                criteria = self.observed_criteria(Path(row["path"]))
                decision = candidates.get(self.observed_rule_key(criteria), {})
                needs_unique = criteria[2] == -1 or decision.get("learned_from") in {"anidb", "anilist"}
                if not needs_unique or row["id"] in allowed:
                    eligible.append(row)
            self.apply_rule_set(activated, eligible, task_id, torrents, automatic=True)
        new_rules, selected = identity.learn(self, pending, candidates, occupied)
        if selected:
            self.apply_rule_set(new_rules, [row for row in pending if row["id"] in selected],
                                task_id, torrents, automatic=True)
        multi_release = [row for row in pending if self.release_slot(Path(row["path"])) in self.scan_collisions
                         and json.loads(row["context"]).get("rule")]
        if multi_release:
            confirmed = {row["pattern"]: row["decision"] for row in self.rows(
                "SELECT pattern,decision FROM rules WHERE active=1")}
            self.apply_rule_set(confirmed, multi_release, task_id, torrents, automatic=True, confirmed_only=True)

    def apply_rule(self, pattern, task_id):
        rules = self.rows("SELECT decision FROM rules WHERE pattern=? AND active=1", (pattern,))
        if not rules:
            raise ValueError("The rule was removed or disabled")
        self.progress.phase("matching_rule")
        pending = self.pending_rule_files()
        torrents = self.torrents.fetch() if self.torrents else None
        return self.apply_rule_set({pattern: rules[0]["decision"]}, pending, task_id, torrents)

    def apply_rule_set(self, rules, pending, task_id, torrents, *, automatic=False, confirmed_only=False):
        decisions = {pattern: self.resolve_rule_decision(json.loads(saved)) for pattern, saved in rules.items()}
        candidates = []
        for row in pending:
            confirmed = json.loads(row["context"]).get("rule")
            if automatic and bool(confirmed) != confirmed_only:
                continue
            path = Path(row["path"])
            _, _, parsed = triage.media_name(path)
            keys = [confirmed] if confirmed_only else [self.movie_rule(path)]
            if not confirmed_only and parsed.get("episode") and not parsed.get("kind"):
                keys.append(self.observed_rule_key(self.observed_criteria(path)))
                if parsed.get("season") is not None:
                    keys.append(parsed.get("title", "").casefold())
            pattern = next((key for key in keys if key in decisions), None)
            if pattern is not None:
                decision = {**parsed, **decisions[pattern]}
                if automatic and self.automatic_collision(decision):
                    continue
                candidates.append((row, decision, pattern))
        if automatic:
            slots = {}
            for row, decision, pattern in candidates:
                key = (triage.normalized(decision["title"]), decision.get("season"), decision.get("episode"))
                slots.setdefault(key, []).append((row, decision, pattern))
            winners = []
            for slot in slots.values():
                if len(slot) == 1:
                    winners.extend(slot)
                else:
                    winner = identity.choose_release(self, [row for row, _, _ in slot])
                    winners.extend(candidate for candidate in slot if candidate[0]["id"] == winner)
            candidates = winners
        self.progress.phase("applying_rule", len(candidates))
        organized = conflicts = duplicates = 0
        for done, (row, decision, pattern) in enumerate(candidates, 1):
            self.progress.update(path=row["path"])
            try:
                if self.torrents:
                    _, blocked = self.torrents.evidence(Path(row["source"]), Path(row["path"]), torrents)
                    if blocked:
                        raise ValueError(blocked)
                status = self.approve(row["id"], decision, task_id=task_id,
                                      operation="scan" if automatic else "apply_rule",
                                      explicit_rule=(pattern, rules[pattern]))
                organized += status == "organized"
                duplicates += status == "duplicate"
            except (OSError, ValueError) as error:
                conflicts += 1
                self.audit(row["id"], "conflict", {"message": str(error), "rule": pattern,
                                                  "source": row["source"], "path": row["path"],
                                                  "title": decision.get("title")},
                           task_id=task_id, operation="scan" if automatic else "apply_rule")
            self.progress.update(done=done)
        return f"{organized} copiados · {duplicates} duplicados · {conflicts} em revisão"

    def library_patterns(self):
        with self.db(self.analysis_database) as db:
            deleted = {row["pattern"] for row in db.execute("SELECT pattern FROM deleted_rules")}
            rows = db.execute("""SELECT p.title_key,p.release_group,p.source_season,p.folder,p.example,p.verified,i.id
                              FROM library_patterns p JOIN inventory i
                              ON p.example=i.path AND p.fingerprint=i.fingerprint""").fetchall()
        patterns = {}
        for row in rows:
            key = (row["title_key"], row["release_group"], row["source_season"])
            if self.observed_rule_key(key) not in deleted:
                patterns.setdefault(key, []).append(row)
        return patterns

    def apply_library_pattern(self, path, decision, context, patterns):
        if not self.preserve_existing or context.get("rule") or decision.get("kind", "episode") != "episode":
            return decision
        if not decision.get("episode") or not decision.get("title") or decision.get("library_match"):
            return decision
        key = self.observed_criteria(path)
        matches = patterns.get(key, [])
        verified = [row for row in matches if row["verified"]]
        matches = verified or matches
        if len(matches) != 1:
            return decision
        row = matches[0]
        example = Path(row["example"])
        season = int(triage.SEASON.fullmatch(example.parts[1])[1])
        context["candidates"] = [{"id": row["id"], "title": example.parts[0], "folder": example.parts[1],
                                  "season": season, "example": str(example), "similarity": 1,
                                  "reason": ["Padrão observado por SHA-256" if row["verified"] else "Padrão observado por amostra"]},
                                 *[item for item in context.get("candidates", []) if item["id"] != row["id"]]]
        return {**decision, "title": example.parts[0], "season": season, "library_match": row["id"]}

    @serialized_write
    def record_verified_duplicate(self, source, path, category, context, task_id):
        self.record_blocked(source, path, category, "already_in_library", context)
        self.learn_library_pattern(Path(path), Path(context["library_match"]), True)
        destination = context["library_match"]
        self.audit(None, "duplicate", {"source": source, "path": path, "destination": destination,
                                       "title": Path(destination).parts[0]}, task_id=task_id, operation="scan")

    @serialized_write
    def audit(self, identity, event, detail, *, task_id=None, operation=None):
        with self.db() as db:
            db.execute("INSERT INTO history(file,event,detail,task,operation) VALUES (?,?,?,?,?)",
                       (identity, event, json.dumps(detail, ensure_ascii=False), task_id, operation))

    @staticmethod
    def movie_rule(path):
        return "movie:" + str(path).casefold()

    def directory_name(self, root, parents, preferred):
        if not self.preserve_existing:
            return preferred
        try:
            with media.directory(root, parents) as fd:
                matches = [name for name in os.listdir(fd) if name.casefold() == preferred.casefold()
                           and stat.S_ISDIR(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode)]
        except FileNotFoundError:
            return preferred
        if len(matches) > 1:
            raise ValueError("More than one library directory matches this name")
        return matches[0] if matches else preferred

    def placement(self, db, source_path, decision):
        title = media.safe_component(decision["title"].strip())
        kind = decision.get("kind", "episode")
        special = kind != "episode"
        forced_zero = special and (kind != "movie" or self.movies_in_specials)
        title = self.directory_name(self.library, (), title)
        season = 0 if forced_zero else decision.get("season")
        episode = decision.get("episode")
        release = decision.get("release_date")
        year = decision.get("year")
        if release:
            release_year = date.fromisoformat(release).year
            if year and release_year != year:
                raise ValueError("Release date and year do not match")
            year = release_year
        if not episode and kind == "movie" and forced_zero and self.movie_year_number:
            episode = year
        upper = 9999 if season == 0 else 999
        if season is None or not 0 <= season <= 99 or not episode or not 1 <= episode <= upper:
            raise ValueError("Enter a valid season and episode or a release year for a movie")
        match_id = decision.get("library_match")
        example = None
        if match_id:
            match = db.execute("SELECT path,fingerprint FROM inventory WHERE id=?", (match_id,)).fetchone()
            if not match:
                raise ValueError("Review a current library match before using its naming")
            example = Path(match["path"])
            title = media.safe_component(example.parts[0])
            with media.regular(self.library, example) as existing:
                if media.fingerprint(existing) != json.loads(match["fingerprint"]):
                    raise ValueError("The library example changed; refresh the inventory")
        folder = self.specials_dir if season == 0 else f"Season {season:02d}"
        if season != 0 and decision.get("season_folder"):
            folder = media.safe_component(decision["season_folder"])
            folder_season = triage.SEASON.fullmatch(folder)
            if not folder_season or int(folder_season[1]) != season:
                raise ValueError("The destination folder must match the destination season")
        folder = self.directory_name(self.library, (title,), folder)
        stem = f"{title} - S{season:02d}E{episode:02d}"
        if example:
            folder = example.parts[1]
            stem = triage.existing_name(example, season, episode, source_path)
        if special and decision.get("original_title") and not example:
            label = media.safe_component(decision["original_title"].strip())
            stem += f" - {label}"
        destination = Path(title, folder, media.safe_component(stem + source_path.suffix.lower()))
        if season == 0:
            slot = f"{title} - S00E{episode:02d}"
            try:
                with media.directory(self.library, (title, folder)) as fd:
                    names = os.listdir(fd)
            except FileNotFoundError:
                names = []
            if any(name != destination.name and Path(name).suffix.lower() in self.videos
                   and (Path(name).stem == slot or Path(name).stem.startswith(slot + " - "))
                   for name in names):
                raise ValueError("Special episode number already assigned. Choose a different episode explicitly")
        return Placement(destination, season, episode, kind, year, example)

    def preview(self, identity, decision):
        with self.db() as db:
            row = db.execute("SELECT * FROM files WHERE id=? AND status='pending'", (identity,)).fetchone()
            if not row:
                raise ValueError("File is not pending")
            path = Path(json.loads(row["packed"])["member"] if row["packed"] else row["path"])
            placement = self.placement(db, path, decision)
        try:
            with media.regular(self.library, placement.destination):
                exists = True
        except FileNotFoundError:
            exists = False
        return {"destination": str(placement.destination), "exists": exists}

    @serialized_write
    def approve(self, identity, decision, *, task_id=None, operation="manual", explicit_rule=None):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            if self.test_mode(db):
                raise ValueError("Disable dry-run before approving copies")
            row = db.execute("SELECT * FROM files WHERE id=? AND status='pending'", (identity,)).fetchone()
            if not row:
                raise ValueError("File is not pending")
            classified_path = Path(json.loads(row["packed"])["member"] if row["packed"] else row["path"])
            manual = self.content_decision(row["source"], row["path"], db)
            if manual and manual not in triage.ANIME:
                raise ValueError("This video was excluded in the content list")
            category, reason = triage.classify(classified_path, self.videos, self.subtitles, self.excluded)
            if reason != "anime_identity_unconfirmed":
                raise ValueError("This content is excluded by the current classification policy")
            applied = json.loads(row["context"]).get("rule")
            active = applied and db.execute("SELECT 1 FROM rules WHERE pattern=? AND active=1", (applied,)).fetchone()
            if explicit_rule and not db.execute("SELECT 1 FROM rules WHERE pattern=? AND decision=? AND active=1",
                                                explicit_rule).fetchone():
                raise ValueError("The rule was changed, removed or disabled")
            if (row["classification"] not in triage.ANIME or not active) and not decision.get("confirm_anime") and not manual and not explicit_rule:
                raise ValueError("Confirm that the content is anime before copying")
            if manual:
                expected = {"anime_episode": "episode", "anime_movie": "movie"}.get(manual)
                actual = decision.get("kind", "episode")
                if (expected and actual != expected) or (not expected and actual in {"episode", "movie"}):
                    raise ValueError("Use the content type selected in the content list")
            placement = self.placement(db, classified_path, decision)
            destination = placement.destination
            title, folder = destination.parts[:2]
            stem = destination.stem
            season, episode = placement.season, placement.episode
            kind, year = placement.kind, placement.year
            special, example = kind != "episode", placement.example
            evidence = json.loads(row["evidence"])
            if any(item["type"] == "unreadable" for item in evidence):
                raise ValueError("Reprocess the video after it is complete")
            if not any(item["confirmed"] for item in evidence) and not decision.get("allow_unverified"):
                raise ValueError("Explicit approval is required for unverified subtitles")
            with self.source_material(row) as (root, path, mark, packed):
                duplicated = False
                with media.regular(root, path) as source:
                    if media.fingerprint(source) != mark:
                        raise ValueError("Source changed since inspection")
                    try:
                        with media.regular(self.library, destination) as current:
                            digest = media.checksum(source)
                            duplicated = digest == media.checksum(current)
                    except FileNotFoundError:
                        digest = media.copy(self.library, destination.parts, source, mark, self.verify)
                    else:
                        if not duplicated:
                            raise ValueError("Destination conflict. Choose a different title or episode")
                for item in evidence:
                    if item["type"] != "external" or not item["confirmed"]:
                        continue
                    subtitle = Path(media.safe_component(item["name"]))
                    target = Path(title, folder, f"{stem}.pt{subtitle.suffix.lower()}")
                    with media.regular(root, path.parent / subtitle) as source:
                        try:
                            media.copy(self.library, target.parts, source, media.fingerprint(source) if packed else item["fingerprint"], self.verify)
                        except FileExistsError:
                            with media.regular(self.library, target) as prior:
                                if media.checksum(source) != media.checksum(prior):
                                    raise ValueError("Subtitle destination conflict")
            if not packed:
                db.execute("""INSERT INTO file_analysis
                              (source,path,fingerprint,inputs,sha256,evidence,tested,saved_ns)
                              VALUES (?,?,?,'',?,?,0,?)
                              ON CONFLICT(source,path) DO UPDATE SET sha256=excluded.sha256
                              WHERE file_analysis.fingerprint=excluded.fingerprint""",
                           (row["source"], row["path"], row["fingerprint"], digest, row["evidence"], time.time_ns()))
            status = "duplicate" if duplicated else "organized"
            category = {"episode": "anime_episode", "movie": "anime_movie"}.get(kind, "anime_special")
            db.execute("UPDATE files SET status=?,destination=?,classification=?,updated=unixepoch() WHERE id=?",
                       (status, str(destination), category, identity))
            db.execute("UPDATE downloads SET category=?,reason='approved' WHERE source=? AND path=?",
                       (category, row["source"], row["path"]))
            rule = explicit_rule[0] if explicit_rule else json.loads(row["context"]).get("rule")
            detail = {"title": title, "source": row["source"], "path": row["path"],
                      "destination": str(destination), "season": season, "episode": episode, "kind": kind,
                      "rule": rule if operation in {"scan", "apply_rule"} else None,
                      "library_example": str(example) if example else None}
            db.execute("INSERT INTO history(file,event,detail,task,operation) VALUES (?,?,?,?,?)",
                       (identity, status, json.dumps(detail), task_id, operation))
            if rule:
                db.execute("UPDATE rules SET applied=applied+1 WHERE pattern=?", (rule,))
            if special:
                metadata = {key: decision.get(key) for key in (
                    "original_title", "alternate_titles", "release_date", "watch_order",
                    "chronology", "canon", "metadata_sources", "confidence", "plex_note",
                )}
                metadata.update(title=title, kind=kind, season=season, episode=episode, year=year)
                db.execute("INSERT OR REPLACE INTO specials(file,metadata) VALUES (?,?)", (identity, json.dumps(metadata)))
            _, _, parsed = triage.media_name(path)
            if decision.get("remember") and not packed and kind == "movie" and self.movie_collision == "remembered":
                remembered = dict(decision, title=title, episode=episode, allow_unverified=False, remember=False)
                pattern = self.movie_rule(path)
                if not db.execute("SELECT 1 FROM deleted_rules WHERE pattern=?", (pattern,)).fetchone():
                    self.save_rule(db, pattern, remembered, identity, 100)
                db.execute("INSERT INTO history(file,event) VALUES (?,?)", (identity, "learned_movie_slot"))
            elif decision.get("remember") and not special and parsed.get("title"):
                pattern = parsed["title"].casefold()
                if not db.execute("SELECT 1 FROM deleted_rules WHERE pattern=?", (pattern,)).fetchone():
                    self.save_rule(db, pattern, {"title": title}, identity, 10)
                db.execute("INSERT INTO history(file,event) VALUES (?,?)", (identity, "learned_rule"))
            if self.knowledge:
                db.execute("INSERT INTO tasks(kind) SELECT 'export' WHERE NOT EXISTS "
                           "(SELECT 1 FROM tasks WHERE kind='export' AND status='queued')")
            return status

    @staticmethod
    def save_rule(db, pattern, decision, identity, priority):
        db.execute("""INSERT INTO rules(pattern,decision,origin,created,priority)
                      VALUES (?,?,?,unixepoch(),?) ON CONFLICT(pattern) DO UPDATE SET
                      decision=excluded.decision, origin=excluded.origin, priority=excluded.priority,
                      updated=unixepoch(), active=1""", (pattern, json.dumps(decision), identity, priority))

    @serialized_write
    def export(self):
        self.progress.phase("exporting")
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            if self.test_mode(db) or not self.knowledge:
                raise ValueError("Knowledge export is disabled")
            rows = self.rows("SELECT destination,status,updated FROM files WHERE destination IS NOT NULL AND status IN ('organized','duplicate') ORDER BY destination")
            content = "# Biblioteca de animes\n\n" + "".join(
                f"- {json.dumps(row['destination'], ensure_ascii=False)} — {row['status']} — Unix {row['updated']}\n"
                for row in rows)
            specials = self.rows("SELECT specials.metadata,files.destination FROM specials JOIN files ON files.id=specials.file "
                                 "WHERE files.status IN ('organized','duplicate') ORDER BY files.destination")
            if specials:
                content += "\n## Conteúdo especial e ordem de exibição\n\n"
                for row in specials:
                    entry = json.loads(row["metadata"])
                    entry["path"] = row["destination"]
                    entry["watch_order"] = entry.get("watch_order") or "Inconclusiva; requer confirmação"
                    entry["canon"] = entry.get("canon") or "unknown"
                    content += "- " + json.dumps(entry, ensure_ascii=False) + "\n"
            rules = self.rows("SELECT pattern,decision,priority FROM rules WHERE active=1 ORDER BY priority DESC,pattern")
            if rules:
                content += "\n## Regras confirmadas\n\n"
                for row in rules:
                    content += "- " + json.dumps({**row, "decision": json.loads(row["decision"])}, ensure_ascii=False) + "\n"
            media.publish(self.knowledge, ("catalogo.md",), lambda f: f.write(content.encode()), replace=True)
