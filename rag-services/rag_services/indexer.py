"""Incrementally index explicitly mounted local sources."""
from contextlib import closing
import fnmatch
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from urllib.error import HTTPError
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler
from uuid import NAMESPACE_URL, uuid5

from .common import OLLAMA_DEFAULT, QDRANT_DEFAULT, collection, endpoint, positive_env, vectors

LOG = logging.getLogger("rag-indexer")
SUFFIXES = set(".md .txt .json .yaml .yml .py .js .ts .jsx .tsx .go .rs .java .c .h .cpp .hpp .cs .rb .sh .sql .toml .html .css .vue .kt .swift .php".split())
SKIP_DIRS = {".git", "node_modules", "vendor", "build", "dist", "__pycache__", "secrets", "credentials"}
SKIP_NAMES = re.compile(r"(^|[._-])(credential[s]?|secret[s]?|token[s]?|password[s]?|backup|dump)([._-]|$)|^(id_rsa|id_ed25519)", re.I)
SECRET_TEXT = re.compile(
    r"-----BEGIN [^-\n]*PRIVATE KEY-----|\b(?:gh[pousr]_[A-Za-z0-9]{20,}|"
    r"github_pat_[A-Za-z0-9_]{20,}|glpat-[A-Za-z0-9_-]{15,}|AKIA[A-Z0-9]{16}|"
    r"xox[baprs]-[A-Za-z0-9-]{15,}|sk-[A-Za-z0-9_-]{20,})\b|"
    r"""(?im:^[ \t]*["']?(?:[\w.-]*(?:password|passwd|token|secret|api[_.-]?key)[\w.-]*)["']?\s*[:=]\s*["']?[A-Za-z0-9_./+=-]{8,})"""
)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Client:
    def __init__(self, base, key=None):
        self.base = endpoint(base)
        self.key = key
        self.opener = build_opener(ProxyHandler({}), NoRedirect())

    def request(self, method, path, body=None):
        headers = {"Content-Type": "application/json"}
        if self.key:
            headers["api-key"] = self.key
        data = None if body is None else json.dumps(body).encode()
        with self.opener.open(Request(self.base + path, data, headers, method=method), timeout=120) as result:
            return json.load(result)


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def chunks(text, size, overlap):
    step = size - overlap
    for start in range(0, len(text), step):
        yield text[start:start + size]
        if start + size >= len(text):
            break


def read_document(filename, max_bytes, directory_fd):
    # Open final components without following symlinks, and cap reads even if the file grows.
    fd = os.open(filename, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            return None
        data = stream.read(max_bytes + 1)
    if len(data) > max_bytes or b"\0" in data:
        return None
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return None
    return text if text.strip() and not SECRET_TEXT.search(text) else None


class Indexer:
    def __init__(self, state, qdrant, ollama):
        self.state = state
        self.qdrant = qdrant
        self.ollama = ollama
        self.name = collection()
        self.embedding = os.getenv("EMBEDDING_MODEL", "bge-m3")
        self.dimensions = positive_env("EMBEDDING_DIMENSIONS", 1024)
        self.size = positive_env("CHUNK_SIZE", 1024)
        self.overlap = int(os.getenv("CHUNK_OVERLAP", "150"))
        self.batch = positive_env("EMBEDDING_BATCH_SIZE", 16)
        self.max_bytes = positive_env("MAX_FILE_BYTES", 1048576)
        self.exclude = json.loads(os.getenv("EXCLUDE_GLOBS", "[]"))
        if not 0 <= self.overlap < self.size:
            raise ValueError("CHUNK_OVERLAP must be smaller than CHUNK_SIZE")
        if not isinstance(self.exclude, list) or any(not isinstance(item, str) for item in self.exclude):
            raise ValueError("EXCLUDE_GLOBS must be a JSON list of strings")
        self.base = "/collections/" + self.name
        with self.state:
            self.state.execute("""
                CREATE TABLE IF NOT EXISTS collection_settings (
                    name TEXT PRIMARY KEY, embedding TEXT, dimensions INTEGER
                )
            """)
            self.state.execute("INSERT OR IGNORE INTO collection_settings VALUES (?, ?, ?)",
                               (self.name, self.embedding, self.dimensions))
        configured = self.state.execute("SELECT embedding, dimensions FROM collection_settings WHERE name=?",
                                        (self.name,)).fetchone()
        if configured != (self.embedding, self.dimensions):
            raise ValueError("Embedding settings changed; select a new versioned collection")
        self.state.execute("""
            CREATE TABLE IF NOT EXISTS sources (
                collection TEXT, source TEXT, scope TEXT, root TEXT,
                PRIMARY KEY (collection, source)
            )
        """)
        self.state.execute("""
            CREATE TABLE IF NOT EXISTS documents (
                collection TEXT, source TEXT, path TEXT, revision TEXT,
                PRIMARY KEY (collection, source, path)
            )
        """)

    def ensure_collection(self):
        try:
            info = self.qdrant.request("GET", self.base)
        except HTTPError as error:
            if error.code != 404:
                raise
            with self.state:
                self.state.execute("UPDATE documents SET revision='' WHERE collection=?", (self.name,))
            self.qdrant.request("PUT", self.base, {"vectors": {"size": self.dimensions, "distance": "Cosine"}})
            return
        config = info["result"]["config"]["params"]["vectors"]
        if not isinstance(config, dict) or config.get("size") != self.dimensions or config.get("distance") != "Cosine":
            raise ValueError("Qdrant collection has incompatible vector settings")

    def preflight(self, sources):
        for source in sources:
            try:
                with os.scandir(source["path"]) as directory:
                    next(directory, None)
            except OSError as error:
                raise PermissionError(f"Source {source['id']} must be mounted and readable by UID 10001") from error
        probe = self.ollama.request("POST", "/api/embed", {
            "model": self.embedding, "input": ["RAG startup check"], "truncate": False,
        })
        vectors(probe, 1, self.dimensions)

    def filter_document(self, source, path):
        return [
            {"key": "indexer_source", "match": {"value": source}},
            {"key": "source_path", "match": {"value": path}},
        ]

    def delete(self, source, path, revision=None):
        filters = {"must": self.filter_document(source, path)}
        if revision:
            filters["must_not"] = [{"key": "revision", "match": {"value": revision}}]
        self.qdrant.request("POST", self.base + "/points/delete?wait=true", {"filter": filters})

    def index(self, source, scope, path, text, previous):
        revision = digest(json.dumps([self.embedding, self.dimensions, self.size, self.overlap, scope, text]))
        if previous == revision:
            return False
        key = self.name, source, path
        with self.state:
            self.state.execute("INSERT OR IGNORE INTO documents VALUES (?, ?, ?, '')", key)
        document_id = str(uuid5(NAMESPACE_URL, json.dumps(key)))
        parts = list(chunks(text, self.size, self.overlap))
        for start in range(0, len(parts), self.batch):
            batch = parts[start:start + self.batch]
            response = self.ollama.request("POST", "/api/embed", {"model": self.embedding, "input": batch, "truncate": False})
            batch_vectors = vectors(response, len(batch), self.dimensions)
            points = []
            for index, (part, vector) in enumerate(zip(batch, batch_vectors), start=start):
                points.append({
                    "id": str(uuid5(NAMESPACE_URL, f"{document_id}:{revision}:{index}")),
                    "vector": vector,
                    "payload": {
                        "document_id": document_id, "project_id": scope, "indexer_source": source,
                        "source_path": path, "source_type": Path(path).suffix.lower().lstrip("."),
                        "title": Path(path).stem, "chunk_index": index, "content": part,
                        "content_hash": digest(part), "revision": revision, "embedding_model": self.embedding,
                    },
                })
            self.qdrant.request("PUT", self.base + "/points?wait=true", {"points": points})
        self.delete(source, path, revision)
        with self.state:
            self.state.execute("UPDATE documents SET revision=? WHERE collection=? AND source=? AND path=?", (revision, *key))
        return True

    def scan(self, source, scope, root):
        if not root.is_dir() or root.is_symlink():
            raise OSError("Source mount unavailable")
        root_stat = root.stat()
        with self.state:
            self.state.execute("INSERT OR IGNORE INTO sources VALUES (?, ?, ?, ?)",
                               (self.name, source, scope, str(root)))
        saved = self.state.execute("SELECT scope, root FROM sources WHERE collection=? AND source=?",
                                   (self.name, source)).fetchone()
        if saved != (scope, str(root)):
            raise ValueError("Source scope or mount changed; use a new collection for migration")
        existing = dict(self.state.execute("SELECT path, revision FROM documents WHERE collection=? AND source=?",
                                           (self.name, source)))
        seen = set()
        complete = True
        indexed = 0

        def failed(_error):
            nonlocal complete
            complete = False

        for folder, dirs, files, directory_fd in os.fwalk(root, onerror=failed):
            dirs[:] = [name for name in dirs if not name.startswith(".") and name.lower() not in SKIP_DIRS and
                       not SKIP_NAMES.search(name) and not Path(folder, name).is_symlink()]
            for filename in files:
                path = Path(folder, filename)
                relative = path.relative_to(root).as_posix()
                if (filename.startswith(".") or SKIP_NAMES.search(filename) or path.suffix.lower() not in SUFFIXES
                        or path.is_symlink() or any(fnmatch.fnmatchcase(relative, pattern) for pattern in self.exclude)):
                    continue
                try:
                    text = read_document(filename, self.max_bytes, directory_fd)
                except OSError:
                    complete = False
                    continue
                if text is not None:
                    seen.add(relative)
                    indexed += self.index(source, scope, relative, text, existing.get(relative))
        removed = 0
        current = root.stat()
        complete &= (current.st_dev, current.st_ino) == (root_stat.st_dev, root_stat.st_ino)
        if complete:
            for path in existing.keys() - seen:
                self.delete(source, path)
                with self.state:
                    self.state.execute("DELETE FROM documents WHERE collection=? AND source=? AND path=?",
                                       (self.name, source, path))
                removed += 1
        if not complete:
            raise OSError("Incomplete source scan; stale entries were retained")
        LOG.info("source=%s eligible=%d indexed=%d removed=%d", source, len(seen), indexed, removed)


def sources_from_env():
    sources = json.loads(os.getenv("SOURCES_JSON", '[{"id":"knowledge","scope":"knowledge","path":"/knowledge"}]'))
    if not isinstance(sources, list) or not sources:
        raise ValueError("SOURCES_JSON must define one or more sources")
    ids = set()
    roots = set()
    for source in sources:
        if not isinstance(source, dict) or any(
            not isinstance(source.get(field), str) or not source[field] for field in ("id", "scope", "path")
        ):
            raise ValueError("Every source needs id, scope and path")
        if any(not re.fullmatch(r"[a-zA-Z0-9_-]+", source[field]) for field in ("id", "scope")):
            raise ValueError("Source IDs and scopes must use letters, digits, hyphens or underscores")
        path = Path(source["path"])
        if not path.is_absolute() or source["id"] in ids or path in roots:
            raise ValueError("Source IDs and absolute paths must be unique")
        ids.add(source["id"])
        roots.add(path)
    return sources


def ready(state_path, max_age, now=None):
    try:
        timestamp = (state_path / "last-success").stat().st_mtime
        return 0 <= (time.time() if now is None else now) - timestamp <= max_age
    except OSError:
        return False


def failure_reason(error):
    if isinstance(error, HTTPError):
        return f"HTTP {error.code}"
    if isinstance(error, PermissionError):
        return "mount unavailable or permissions denied for UID 10001"
    if isinstance(error, ValueError):
        return "incompatible settings or embeddings"
    return type(error).__name__


def main():
    import argparse
    import fcntl

    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true")
    mode.add_argument("--ready", action="store_true")
    options = parser.parse_args()
    state_path = Path(os.getenv("STATE_PATH", "/data"))
    if options.ready:
        return 0 if ready(state_path, positive_env("READINESS_MAX_AGE", 600)) else 1
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    sources = sources_from_env()
    interval = positive_env("SCAN_INTERVAL", 60)
    key = os.environ["QDRANT_API_KEY"]
    if not key:
        raise ValueError("QDRANT_API_KEY is required")
    try:
        lock = (state_path / "indexer.lock").open("a")
    except OSError:
        LOG.error("state mount /data must allow UID/GID 10001 to write and open SQLite")
        return 1
    with lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        marker = state_path / "last-success"
        marker.unlink(missing_ok=True)
        with closing(sqlite3.connect(state_path / "index.sqlite3")) as db:
            indexer = Indexer(db, Client(os.getenv("QDRANT_URL", QDRANT_DEFAULT), key),
                              Client(os.getenv("OLLAMA_BASE_URL", OLLAMA_DEFAULT)))
            failures = 0
            while True:
                success = True
                try:
                    if failures or not marker.exists():
                        indexer.preflight(sources)
                    indexer.ensure_collection()
                except (OSError, ValueError, KeyError, TypeError) as error:
                    LOG.error("preflight for sources, Ollama or Qdrant failed: %s", failure_reason(error))
                    success = False
                else:
                    for source in sources:
                        try:
                            indexer.scan(source["id"], source["scope"], Path(source["path"]))
                        except (OSError, ValueError, KeyError, TypeError) as error:
                            LOG.error("scan failed for source=%s: %s", source["id"], failure_reason(error))
                            success = False
                if success:
                    marker.touch()
                    failures = 0
                else:
                    marker.unlink(missing_ok=True)
                    failures = min(failures + 1, 6)
                if options.once:
                    return 0 if success else 1
                time.sleep(min(15 * (2 ** (failures - 1)), 300) if failures else interval)


if __name__ == "__main__":
    raise SystemExit(main())
