"""Read-only HEVC suggestions and explicitly requested episode replacements."""
import json
import os
from pathlib import Path
import re
import subprocess
from uuid import uuid4

from . import media, triage


HEVC_HINT = re.compile(r"\b(?:hevc|[xh][ ._-]?265)\b", re.I)


def inventory_slots(state):
    slots = {}
    for row in state.rows("SELECT path,fingerprint FROM inventory"):
        target = Path(row["path"])
        if len(target.parts) != 3:
            continue
        season = triage.SEASON.fullmatch(target.parts[1])
        _, _, parsed = triage.media_name(target)
        if not season or not int(season[1]) or not parsed.get("episode") or parsed.get("kind"):
            continue
        number = int(season[1])
        if parsed.get("season", number) != number:
            continue
        for title in {triage.normalized(target.parts[0]), triage.normalized(parsed.get("title", ""))} - {""}:
            slots.setdefault((title, number, parsed["episode"]), []).append(row)
    return slots


def candidates(state, query="", offset=0, ids=None):
    slots = inventory_slots(state)
    patterns = state.library_patterns()
    examples, _ = state.inventory_rule_examples()
    rows = state.rows("""SELECT id,source,path,fingerprint,evidence,suggestion,context
                        FROM files WHERE status IN ('pending','blocked') AND packed IS NULL
                        ORDER BY path,id""")
    result = []
    for row in rows:
        if ids is not None and row["id"] not in ids:
            continue
        path = Path(row["path"])
        evidence = json.loads(row["evidence"])
        codecs = {codec for item in evidence for codec in item.get("video", [])}
        if "hevc" not in codecs and (codecs or not HEVC_HINT.search(path.stem)):
            continue
        _, _, parsed = triage.media_name(path)
        context = json.loads(row["context"])
        placement = state.apply_library_pattern(path, json.loads(row["suggestion"]), context, patterns)
        title = placement.get("title") or parsed.get("title", "")
        season = placement.get("season", parsed.get("season"))
        episode = parsed.get("episode")
        if season is None:
            example = examples.get(state.observed_criteria(path))
            if example:
                title = example[0].parts[0]
                season = int(triage.SEASON.fullmatch(example[0].parts[1])[1])
        if not title or not season or not episode or parsed.get("kind"):
            continue
        targets = slots.get((triage.normalized(title), season, episode), [])
        if not targets:
            targets = slots.get((triage.normalized(parsed.get("title", "")), season, episode), [])
        if len(targets) != 1:
            continue
        target = Path(targets[0]["path"])
        if query and triage.normalized(query) not in triage.normalized(str(target) + " " + str(path)):
            continue
        old = json.loads(targets[0]["fingerprint"])
        incoming = json.loads(row["fingerprint"])
        if HEVC_HINT.search(target.stem) or old[2] <= incoming[2] or incoming[2] <= 0 or target.suffix.casefold() != path.suffix.casefold():
            continue
        if Path(row["source"]) not in state.sources or state.content_decision(row["source"], row["path"]) not in (None, "anime_episode"):
            continue
        result.append({"id": row["id"], "source": row["source"], "filename": path.name, "path": row["path"],
                       "destination": str(target), "source_stamp": incoming, "target_stamp": old,
                       "revision": json.dumps([incoming, old], separators=(",", ":")),
                       "series": target.parts[0], "season": target.parts[1], "episode": episode,
                       "old_bytes": old[2], "new_bytes": incoming[2], "codec_verified": "hevc" in codecs})
    result.sort(key=lambda row: (row["series"].casefold(), row["season"], row["episode"], row["new_bytes"], row["id"]))
    return result[offset:offset + 50], len(result)


def video_codec(handle):
    probe = media.command("ffprobe", ["-v", "error", "-select_streams", "V:0", "-show_entries",
                                       "stream=codec_name", "-of", "json", "@MEDIA@"], handle)
    streams = json.loads(probe.stdout)["streams"]
    if not streams:
        raise ValueError("Não foi possível identificar o codec de vídeo.")
    return streams[0]["codec_name"]


def replace(state, request, task_id):
    root, path = Path(request["source"]), Path(request["path"])
    destination = Path(request["destination"])
    if root not in state.sources or state.content_decision(str(root), str(path)) not in (None, "anime_episode"):
        raise ValueError("A origem foi removida ou excluída.")
    with media.regular(root, path) as incoming, media.regular(state.library, destination) as old:
        if media.fingerprint(incoming) != request["source_stamp"] or media.fingerprint(old) != request["target_stamp"]:
            raise ValueError("Um dos arquivos mudou. Atualize o inventário antes de substituir.")
        if video_codec(incoming) != "hevc" or video_codec(old) == "hevc":
            raise ValueError("O novo vídeo precisa ser HEVC e o atual deve usar outro codec.")
        backup = destination.with_name(f".anime-backup-{uuid4().hex}{destination.suffix}")

        def retain_original():
            with media.directory(state.library, destination.parts[:-1]) as fd:
                current = os.stat(destination.name, dir_fd=fd, follow_symlinks=False)
                stamp = [current.st_dev, current.st_ino, current.st_size, current.st_mtime_ns]
                if stamp != request["target_stamp"]:
                    raise ValueError("O destino mudou durante a cópia.")
                os.link(destination.name, backup.name, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
                os.fsync(fd)

        media.copy(state.library, destination.parts, incoming, request["source_stamp"],
                   verify=True, replace=True, before_replace=retain_original)
        with media.regular(state.library, destination) as current:
            stamp = json.dumps(media.fingerprint(current))
        with state.db() as db:
            db.execute("UPDATE inventory SET fingerprint=?,sha256=NULL WHERE path=?", (stamp, str(destination)))
            db.execute("UPDATE files SET status='replaced',destination=NULL WHERE destination=? AND id!=?",
                       (str(destination), request["id"]))
            db.execute("""UPDATE files SET status='organized',destination=?,classification='anime_episode',updated=unixepoch()
                          WHERE id=? AND fingerprint=?""",
                       (str(destination), request["id"], json.dumps(request["source_stamp"])))
            db.execute("UPDATE downloads SET category='anime_episode',reason='approved' WHERE source=? AND path=?",
                       (str(root), str(path)))
        state.audit(request["id"], "replaced", {"source": str(root), "path": str(path), "destination": str(destination),
                                                "message": f"Original preservado em {backup}",
                                                "title": request["series"], "episode": request["episode"]},
                    task_id=task_id, operation="replace_hevc")


def execute(state, items, task_id):
    state.progress.phase("replacing_hevc", len(items))
    completed = 0
    torrents = state.torrents.fetch() if state.torrents else None
    for count, item in enumerate(items, 1):
        if state.rows("SELECT 1 FROM history WHERE task=? AND file=? AND event='replaced'", (task_id, item["id"])):
            completed += 1
            state.progress.update(done=count)
            continue
        state.progress.update(path=item["destination"])
        try:
            if state.torrents:
                _, blocked = state.torrents.evidence(Path(item["source"]), Path(item["path"]), torrents)
                if blocked:
                    raise ValueError(blocked)
            state.run_write(lambda: replace(state, item, task_id))
            completed += 1
        except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            state.audit(item["id"], "conflict", {"source": item["source"], "path": item["path"],
                                                "destination": item["destination"], "message": str(error)},
                        task_id=task_id, operation="replace_hevc")
        state.progress.update(done=count)
    return f"{completed} substituídos · {len(items) - completed} em revisão"
