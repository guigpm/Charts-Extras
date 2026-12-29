"""Persistent scanner, review queue and library publisher."""
from contextlib import contextmanager
from datetime import date
import json
from pathlib import Path
import os
import sqlite3
import stat
import subprocess
import time

from . import media


SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
  id INTEGER PRIMARY KEY, kind TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'queued',
  dry INTEGER NOT NULL DEFAULT 0, started INTEGER, detail TEXT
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
CREATE TABLE IF NOT EXISTS specials (
  file INTEGER PRIMARY KEY, metadata TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rules (
  pattern TEXT PRIMARY KEY, decision TEXT NOT NULL, updated INTEGER NOT NULL DEFAULT (unixepoch())
);
"""


class Organizer:
    def __init__(self, data, sources, library, knowledge=None, *, stability=120, min_bytes=1048576,
                 video_extensions=".mkv,.mp4", subtitle_extensions=".srt,.ass,.ssa,.vtt",
                 dry=True, automatic=False, checksum=True,
                 specials_dir="S0", movies_in_specials=True, movie_year_number=True,
                 preserve_existing=True, movie_collision="ask", ocr_frames=0, ocr_minimum=24, ocr_confidence=65):
        self.database = Path(data) / "organizer.sqlite3"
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
        self.dry = dry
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
        with self.db() as db:
            db.executescript(SCHEMA)
            db.execute("UPDATE tasks SET status='queued' WHERE status='running'")

    @contextmanager
    def db(self):
        db = sqlite3.connect(self.database, timeout=15)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            db.close()

    def rows(self, sql, args=()):
        with self.db() as db:
            return [dict(row) for row in db.execute(sql, args)]

    def enqueue(self, kind, dry=False):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            pending = db.execute("SELECT id FROM tasks WHERE kind=? AND dry=? AND status='queued'", (kind, dry)).fetchone()
            if pending:
                return pending["id"]
            return db.execute("INSERT INTO tasks(kind,dry) VALUES (?,?)", (kind, dry)).lastrowid

    def step(self):
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE status='queued' ORDER BY id LIMIT 1").fetchone()
            if not task:
                return
            db.execute("UPDATE tasks SET status='running', started=unixepoch() WHERE id=?", (task["id"],))
        status, detail = "done", None
        try:
            if task["kind"] == "scan":
                self.scan(bool(task["dry"]))
            else:
                self.export()
        except (OSError, ValueError, sqlite3.Error) as error:
            status, detail = "failed", type(error).__name__
        with self.db() as db:
            db.execute("UPDATE tasks SET status=?, detail=? WHERE id=?", (status, detail, task["id"]))

    def scan(self, dry=False):
        for root in self.sources:
            for folder, dirs, names in os.walk(root, followlinks=False):
                dirs[:] = sorted(d for d in dirs if not d.startswith("."))
                for name in sorted(names):
                    path = Path(folder, name)
                    if path.suffix.lower() in self.videos and not name.startswith("."):
                        self.inspect(str(root), root, path.relative_to(root), dry or self.dry)

    def inspect(self, source, root, path, dry):
        try:
            with media.regular(root, path) as handle:
                mark = media.fingerprint(handle)
                if mark[2] < self.min_bytes or time.time_ns() - mark[3] < self.stability * 10**9:
                    return
                files = self.rows("SELECT * FROM files WHERE source=? AND path=?", (source, str(path)))
                if files and json.loads(files[0]["fingerprint"]) == mark and files[0]["status"] in {"organized", "duplicate", "ignored"}:
                    return
                sidecars = [(entry.name, root, entry.relative_to(root)) for entry in (root / path.parent).iterdir()
                            if entry.suffix.lower() in self.subtitles and
                            (entry.stem == path.stem or entry.stem.startswith(path.stem + ".")) and not entry.is_symlink()]
                try:
                    evidence = media.inspect(handle, sidecars, **self.ocr)
                except (subprocess.SubprocessError, ValueError, OSError):
                    evidence = [{"type": "unreadable", "confirmed": False}]
                if media.fingerprint(handle) != mark:
                    return
        except (ValueError, OSError):
            return
        decision = media.identify(path.stem)
        rules = []
        if self.movie_collision == "remembered":
            rules = self.rows("SELECT decision FROM rules WHERE pattern=?", (self.movie_rule(path),))
        if rules:
            decision = json.loads(rules[0]["decision"])
        elif decision.get("title") and not decision.get("kind"):
            rules = self.rows("SELECT decision FROM rules WHERE pattern=?", (decision["title"].casefold(),))
            if rules:
                decision.update(json.loads(rules[0]["decision"]))
        with self.db() as db:
            row = db.execute("""
                INSERT INTO files(source,path,fingerprint,status,suggestion,evidence,bytes)
                VALUES (?,?,?,'pending',?,?,?) ON CONFLICT(source,path) DO UPDATE SET
                fingerprint=excluded.fingerprint,status='pending',suggestion=excluded.suggestion,
                evidence=excluded.evidence,bytes=excluded.bytes,updated=unixepoch()
                WHERE files.fingerprint != excluded.fingerprint OR files.status='pending'
                RETURNING id
            """, (source, str(path), json.dumps(mark), json.dumps(decision), json.dumps(evidence), mark[2])).fetchone()
        if row and decision and self.automatic and rules and not dry and any(item["confirmed"] for item in evidence):
            try:
                self.approve(row["id"], decision)
            except (OSError, ValueError):
                pass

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

    def approve(self, identity, decision):
        if self.dry:
            raise ValueError("Disable dry-run before approving copies")
        with self.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM files WHERE id=? AND status='pending'", (identity,)).fetchone()
            if not row:
                raise ValueError("File is not pending")
            title = media.safe_component(decision["title"].strip())
            kind = decision.get("kind", "episode")
            special = kind != "episode"
            forced_zero = special and (kind != "movie" or self.movies_in_specials)
            title = self.directory_name(self.library, (), title)
            season = 0 if forced_zero else decision["season"]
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
            if not 0 <= season <= 99 or not episode or not 1 <= episode <= upper:
                raise ValueError("Enter a valid season and episode or a release year for a movie")
            evidence = json.loads(row["evidence"])
            if any(item["type"] == "unreadable" for item in evidence):
                raise ValueError("Reprocess the video after it is complete")
            if not any(item["confirmed"] for item in evidence) and not decision.get("allow_unverified"):
                raise ValueError("Explicit approval is required for unverified subtitles")
            root, path = Path(row["source"]), Path(row["path"])
            if root not in self.sources:
                raise ValueError("The source mount is no longer configured")
            folder = self.specials_dir if season == 0 else f"Season {season:02d}"
            folder = self.directory_name(self.library, (title,), folder)
            stem = f"{title} - S{season:02d}E{episode:02d}"
            if special and decision.get("original_title"):
                label = media.safe_component(decision["original_title"].strip())
                stem += f" - {label}"
            destination = Path(title, folder, media.safe_component(stem + path.suffix.lower()))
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
            duplicated = False
            with media.regular(root, path) as source:
                mark = json.loads(row["fingerprint"])
                if media.fingerprint(source) != mark:
                    raise ValueError("Source changed since inspection")
                try:
                    with media.regular(self.library, destination) as current:
                        duplicated = media.checksum(source) == media.checksum(current)
                except FileNotFoundError:
                    media.copy(self.library, destination.parts, source, mark, self.verify)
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
                        media.copy(self.library, target.parts, source, item["fingerprint"], self.verify)
                    except FileExistsError:
                        with media.regular(self.library, target) as prior:
                            if media.checksum(source) != media.checksum(prior):
                                raise ValueError("Subtitle destination conflict")
            status = "duplicate" if duplicated else "organized"
            db.execute("UPDATE files SET status=?,destination=?,updated=unixepoch() WHERE id=?", (status, str(destination), identity))
            db.execute("INSERT INTO history(file,event) VALUES (?,?)", (identity, status))
            if special:
                metadata = {key: decision.get(key) for key in (
                    "original_title", "alternate_titles", "release_date", "watch_order",
                    "chronology", "canon", "metadata_sources", "confidence", "plex_note",
                )}
                metadata.update(title=title, kind=kind, season=season, episode=episode, year=year)
                db.execute("INSERT OR REPLACE INTO specials(file,metadata) VALUES (?,?)", (identity, json.dumps(metadata)))
            parsed = media.identify(path.stem)
            if decision.get("remember") and kind == "movie" and self.movie_collision == "remembered":
                remembered = dict(decision, title=title, episode=episode, allow_unverified=False, remember=False)
                db.execute("INSERT OR REPLACE INTO rules(pattern,decision) VALUES (?,?)",
                           (self.movie_rule(path), json.dumps(remembered)))
                db.execute("INSERT INTO history(file,event) VALUES (?,?)", (identity, "learned_movie_slot"))
            elif decision.get("remember") and not special and parsed.get("title"):
                db.execute("INSERT OR REPLACE INTO rules(pattern,decision) VALUES (?,?)",
                           (parsed["title"].casefold(), json.dumps({"title": title})))
                db.execute("INSERT INTO history(file,event) VALUES (?,?)", (identity, "learned_rule"))
            if self.knowledge:
                db.execute("INSERT INTO tasks(kind) SELECT 'export' WHERE NOT EXISTS "
                           "(SELECT 1 FROM tasks WHERE kind='export' AND status='queued')")
            return status

    def export(self):
        if not self.knowledge:
            raise ValueError("Knowledge export is disabled")
        rows = self.rows("SELECT destination,status,updated FROM files WHERE destination IS NOT NULL ORDER BY destination")
        content = "# Biblioteca de animes\n\n" + "".join(
            f"- {json.dumps(row['destination'], ensure_ascii=False)} — {row['status']} — Unix {row['updated']}\n"
            for row in rows)
        specials = self.rows("SELECT specials.metadata,files.destination FROM specials JOIN files ON files.id=specials.file "
                             "ORDER BY files.destination")
        if specials:
            content += "\n## Conteúdo especial e ordem de exibição\n\n"
            for row in specials:
                entry = json.loads(row["metadata"])
                entry["path"] = row["destination"]
                entry["watch_order"] = entry.get("watch_order") or "Inconclusiva; requer confirmação"
                entry["canon"] = entry.get("canon") or "unknown"
                content += "- " + json.dumps(entry, ensure_ascii=False) + "\n"
        media.publish(self.knowledge, ("catalogo.md",), lambda f: f.write(content.encode()), replace=True)
