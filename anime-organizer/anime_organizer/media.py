"""Media inspection and safe filesystem operations on the NAS."""
from contextlib import contextmanager
import ctypes
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
from uuid import uuid4


DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
READ_FILE = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
LIBC = ctypes.CDLL(None, use_errno=True)


@contextmanager
def directory(root, parts=(), create=False):
    fd = os.open(root, DIRECTORY)
    try:
        for part in parts:
            safe_component(part)
            if create:
                try:
                    os.mkdir(part, dir_fd=fd)
                except FileExistsError:
                    pass
            child = os.open(part, DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def safe_component(value):
    if not value or value in (".", "..") or re.search(r'[/\\\x00-\x1f]', value) or len(value.encode()) > 240:
        raise ValueError("Invalid path component")
    return value


@contextmanager
def regular(root, path):
    with directory(root, path.parts[:-1]) as fd:
        opened = os.open(safe_component(path.name), READ_FILE, dir_fd=fd)
        with os.fdopen(opened, "rb") as handle:
            if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                raise ValueError("Expected a regular file")
            yield handle


def fingerprint(handle):
    info = os.fstat(handle.fileno())
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns]


def checksum(handle):
    handle.seek(0)
    return hashlib.file_digest(handle, "sha256").hexdigest()


def sample_checksum(handle, size):
    width = 64 * 1024
    digest = hashlib.sha256(str(size).encode() + b":")
    for offset in sorted({0, max(0, (size - width) // 2), max(0, size - width)}):
        digest.update(os.pread(handle.fileno(), width, offset))
    return digest.hexdigest()


def publish(root, parts, writer, replace=False, before_replace=None):
    with directory(root, parts[:-1], create=True) as fd:
        name = safe_component(parts[-1])
        temp = ".anime-" + uuid4().hex
        try:
            with os.fdopen(os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o640, dir_fd=fd), "wb") as handle:
                writer(handle)
                handle.flush()
                os.fsync(handle.fileno())
            if replace:
                if before_replace:
                    before_replace()
                os.replace(temp, name, src_dir_fd=fd, dst_dir_fd=fd)
            elif LIBC.renameat2(fd, os.fsencode(temp), fd, os.fsencode(name), 1):
                error = ctypes.get_errno()
                raise OSError(error, os.strerror(error))
            os.fsync(fd)
        finally:
            try:
                os.unlink(temp, dir_fd=fd)
            except FileNotFoundError:
                pass


def copy(root, parts, source, expected, verify=True, replace=False, before_replace=None):
    digest = hashlib.sha256()

    def write(target):
        if shutil.disk_usage(f"/proc/self/fd/{target.fileno()}").free < expected[2]:
            raise OSError(errno.ENOSPC, "Insufficient library space")
        source.seek(0)
        while chunk := source.read(1024 * 1024):
            target.write(chunk)
            digest.update(chunk)
        if fingerprint(source) != expected or target.tell() != expected[2]:
            raise ValueError("Source changed during copying")
        if verify:
            target.flush()
            with open(f"/proc/self/fd/{target.fileno()}", "rb") as check:
                if checksum(check) != digest.hexdigest():
                    raise ValueError("Copied data failed checksum validation")
    publish(root, parts, write, replace, before_replace)
    return digest.hexdigest()


SPECIAL = re.compile(r"(?:^|[ ._\-])(ova|oad|special|movie|film|recap|short)(?:[ ._\-]|$)", re.I)
EPISODE = re.compile(r"^(.+?)[ ._\-]+S(\d{1,2})E(\d{1,3})(?![\dEe]|\.\d|[-–]\d)", re.I)


def identify(stem):
    match = EPISODE.search(re.sub(r"^\[[^\]]+\]\s*", "", stem))
    if not match or not int(match[3]):
        special = SPECIAL.search(stem)
        return {"kind": {"film": "movie"}.get(special[1].lower(), special[1].lower())} if special else {}
    if int(match[2]) == 0 or SPECIAL.search(stem[match.end():]):
        return {"title": match[1].strip(), "season": 0, "episode": int(match[3]), "kind": "special"}
    return {"title": match[1].replace(".", " ").replace("_", " ").strip(),
            "season": int(match[2]), "episode": int(match[3])}


PORTUGUESE = set("não você vocês estão então olá obrigado também nós ainda ninguém tenha estou agora muito isso eu meu pela pelos".split())


def portuguese(text):
    words = re.findall(r"[^\W\d_]+", text.lower())
    return len(words) >= 12 and len(set(words) & PORTUGUESE) >= 4


def command(binary, arguments, media, timeout=30):
    fd = media.fileno()
    allowed = ["-protocol_whitelist", "file,pipe", "-format_whitelist", "matroska,webm,mov,mp4,m4a,3gp,3g2,mj2"]
    return subprocess.run([binary, *allowed, *[arg.replace("@MEDIA@", f"/proc/self/fd/{fd}") for arg in arguments]],
                          pass_fds=(fd,), capture_output=True, timeout=timeout, check=True)


def burned_subtitles(media, duration, frames, minimum, confidence):
    """Require distinct, distributed dialogue detections from the lower frame."""
    if duration < 60:
        return {"type": "burned", "confirmed": False, "samples": 0}
    matches = set()
    positions = set()
    for index in range(frames):
        position = duration * (0.15 + 0.7 * index / max(1, frames - 1))
        try:
            frame = command("ffmpeg", ["-v", "error", "-ss", str(position), "-i", "@MEDIA@",
                                       "-frames:v", "1", "-vf", "crop=iw:ih*0.35:0:ih*0.65,scale=960:-1",
                                       "-f", "image2pipe", "-vcodec", "png", "pipe:1"], media, timeout=8)
            result = subprocess.run(["tesseract", "stdin", "stdout", "-l", "por", "--psm", "6", "tsv"],
                                    input=frame.stdout, capture_output=True, check=True, timeout=8)
        except (OSError, subprocess.SubprocessError):
            continue
        words = []
        for line in result.stdout.decode(errors="replace").splitlines()[1:]:
            columns = line.split("\t", 11)
            if len(columns) == 12 and float(columns[10]) >= confidence and columns[11].strip():
                words.append(columns[11])
        phrase = " ".join(words)
        if len(phrase) >= minimum and portuguese(phrase):
            matches.add(phrase.casefold())
            positions.add(int(index * 3 / frames))
    return {"type": "burned", "confirmed": len(matches) >= 2 and len(positions) >= 2, "samples": len(matches)}


def video_details(streams):
    return [{"pixels": int(stream.get("width") or 0) * int(stream.get("height") or 0),
             "hdr": stream.get("color_transfer") in {"smpte2084", "arib-std-b67"},
             "bitrate": int(stream["bit_rate"]) if str(stream.get("bit_rate", "")).isdigit() else 0}
            for stream in streams if stream.get("codec_type") == "video"]


def inspect(media, sidecars, *, ocr_frames=0, ocr_minimum=24, ocr_confidence=65):
    probe = command("ffprobe", ["-v", "error", "-show_streams", "-show_format", "-of", "json", "@MEDIA@"], media)
    metadata = json.loads(probe.stdout)
    streams = metadata.get("streams", [])
    if not any(s.get("codec_type") == "video" for s in streams):
        raise ValueError("No valid video stream")
    evidence = []
    for row in streams:
        if row.get("codec_type") != "subtitle":
            continue
        disposition = row.get("disposition", {})
        tags = row.get("tags", {})
        confirmed = False
        if row.get("codec_name") in {"subrip", "ass", "ssa", "webvtt", "mov_text", "text"} and not disposition.get("forced"):
            try:
                sample = command("ffmpeg", ["-v", "error", "-i", "@MEDIA@", "-map", f"0:{int(row['index'])}",
                                             "-t", "180", "-f", "srt", "pipe:1"], media)
                confirmed = portuguese(sample.stdout.decode(errors="replace"))
            except (subprocess.SubprocessError, KeyError):
                pass
        evidence.append({"type": "internal", "codec": row.get("codec_name"), "language": tags.get("language"),
                         "title": tags.get("title"), "forced": bool(disposition.get("forced")),
                         "default": bool(disposition.get("default")), "confirmed": confirmed})
    for name, root, path in sidecars:
        try:
            with regular(root, path) as handle:
                data = handle.read(512 * 1024)
                confirmed = portuguese(data.decode("utf-8-sig", errors="replace")) and "forced" not in name.casefold()
                evidence.append({"type": "external", "name": name, "confirmed": confirmed,
                                 "fingerprint": fingerprint(handle)})
        except (OSError, ValueError):
            evidence.append({"type": "external", "name": name, "confirmed": False})
    evidence.append({"type": "media", "confirmed": False, "duration": metadata.get("format", {}).get("duration"),
                     "video": [stream.get("codec_name") for stream in streams if stream.get("codec_type") == "video"],
                     "video_details": video_details(streams),
                     "audio": [{"codec": stream.get("codec_name"), "language": stream.get("tags", {}).get("language")}
                               for stream in streams if stream.get("codec_type") == "audio"]})
    if ocr_frames and not any(item["confirmed"] for item in evidence):
        raw_duration = metadata.get("format", {}).get("duration")
        duration = float(raw_duration) if raw_duration and raw_duration != "N/A" else 0
        evidence.append(burned_subtitles(media, duration, ocr_frames, ocr_minimum, ocr_confidence))
    return evidence
