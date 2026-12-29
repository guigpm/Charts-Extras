"""Extract selected media in a bounded process, using only vetted paths."""
from contextlib import contextmanager
import json
import os
from pathlib import Path, PurePosixPath
import resource
import shutil
import stat
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
from threading import BoundedSemaphore
import zipfile

from . import media


SUPPORTED = (".zip", ".tar", ".tar.gz", ".tgz")
SLOT = BoundedSemaphore(1)
MAX_ENTRIES = 4000


def member_path(name):
    if name.startswith("/") or "\\" in name or ":" in name:
        raise ValueError("unsafe_member")
    while name.startswith("./"):
        name = name[2:]
    components = name.rstrip("/").split("/")
    if len(components) > 16:
        raise ValueError("directory_depth_limit")
    return PurePosixPath(*(media.safe_component(part) for part in components))


def entries(reader):
    if isinstance(reader, zipfile.ZipFile):
        for item in reader.infolist():
            mode = stat.S_IFMT(item.external_attr >> 16)
            if item.flag_bits & 1:
                raise ValueError("password_required")
            if mode not in (0, stat.S_IFDIR, stat.S_IFREG):
                raise ValueError("unsupported_member_type")
            if not item.is_dir() and item.file_size > 200 * max(item.compress_size, 1):
                raise ValueError("compression_ratio_limit")
            yield item.filename, item.is_dir(), item.file_size, item
    else:
        for item in reader:
            if not (item.isdir() or item.isfile()) or getattr(item, "sparse", None):
                raise ValueError("unsupported_member_type")
            yield item.name, item.isdir(), item.size, item


def process(fd, filename, output, config):
    resource.setrlimit(resource.RLIMIT_AS, (512 * 1024**2,) * 2)
    resource.setrlimit(resource.RLIMIT_CPU, (config["timeout"], config["timeout"] + 1))
    with os.fdopen(fd, "rb") as source:
        is_zip = filename.lower().endswith(".zip")
        reader = zipfile.ZipFile(source) if is_zip else tarfile.open(fileobj=source, mode="r:*")
        seen = set()
        selected = []
        total = 0
        with reader:
            for count, (name, is_dir, size, item) in enumerate(entries(reader), 1):
                if is_dir and name.rstrip("/") in {"", "."}:
                    continue
                path = member_path(name)
                total += size
                if count > MAX_ENTRIES or total > config["max_bytes"]:
                    raise ValueError("archive_size_limit")
                normalized = str(path).casefold()
                if normalized in seen:
                    raise ValueError("duplicate_member")
                seen.add(normalized)
                if is_dir or path.suffix.lower() not in config["extensions"]:
                    continue
                if size < 0 or shutil.disk_usage(output).free < size + config["reserve"]:
                    raise ValueError("insufficient_space")
                extracted = Path(output, *path.parts)
                extracted.parent.mkdir(parents=True, exist_ok=True)
                item_stream = reader.open(item) if is_zip else reader.extractfile(item)
                with item_stream as content, extracted.open("xb") as target:
                    remaining = size
                    while remaining:
                        chunk = content.read(min(1024 * 1024, remaining))
                        if not chunk:
                            raise ValueError("truncated_member")
                        target.write(chunk)
                        remaining -= len(chunk)
                    if content.read(1):
                        raise ValueError("member_exceeds_size")
                selected.append(str(path))
        print(json.dumps(selected))


@contextmanager
def materialize(source, path, temporary, config):
    if not SLOT.acquire(timeout=config["timeout"]):
        raise ValueError("archive_worker_busy")
    try:
        with TemporaryDirectory(dir=temporary, prefix="anime-archive-") as directory:
            fd = source.fileno()
            source.seek(0)
            try:
                result = subprocess.run([sys.executable, "-m", "anime_organizer.archive", str(fd), path.name,
                                         directory, json.dumps(config)], pass_fds=(fd,), capture_output=True,
                                        text=True, timeout=config["timeout"], check=False)
            except subprocess.TimeoutExpired as error:
                raise ValueError("archive_timeout") from error
            if result.returncode:
                detail = result.stdout[:100].strip()
                raise ValueError(detail if detail.isidentifier() else "archive_unreadable")
            yield Path(directory), [Path(item) for item in json.loads(result.stdout)]
    finally:
        SLOT.release()


if __name__ == "__main__":
    try:
        process(int(sys.argv[1]), sys.argv[2], sys.argv[3], json.loads(sys.argv[4]))
    except (ValueError, OSError, RuntimeError, zipfile.BadZipFile, tarfile.TarError) as error:
        detail = str(error)
        print(detail if detail.isidentifier() else "archive_unreadable")
        sys.exit(1)
