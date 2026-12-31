"""Review candidates based on explicit rules and library evidence."""
from difflib import SequenceMatcher
from pathlib import Path
import re
import unicodedata

from . import media


ARCHIVES = (".zip", ".tar", ".tar.gz", ".tgz", ".rar", ".7z")
ANIME = {"anime_episode", "anime_movie", "anime_special"}
CATEGORIES = ANIME | {"anime_subtitle", "non_anime_movie", "non_anime_series",
                      "game", "software", "archive", "auxiliary", "unknown"}
GROUP = re.compile(r"^\[([^\]]+)\]\s*")
QUALITY = re.compile(r"\[(?:\s*(?:\d{3,4}p|4k|x26[45]|h26[45]|hevc|av1|web[- ]?dl|bluray|aac|10bit|8bit)[\s._-]*)+\]", re.I)
ABSOLUTE = re.compile(r"^(.+?)\s+-\s+(\d{1,3})$", re.I)
SEASON = re.compile(r"^(?:season\s*|s)(\d{1,2})(?:\s+-\s+.+)?$", re.I)
TAGGED_EPISODE = re.compile(r"^(.+?)\s+(?:-\s+)?(\d{1,3})(?=\s*\[[^\]]+\])")
CHECKSUM_TAG = re.compile(r"\s*\[(?:[0-9a-f]{8}|[0-9a-f]{32}|[0-9a-f]{64})\]", re.I)


def normalized(text):
    text = unicodedata.normalize("NFKC", text).casefold()
    return " ".join(re.findall(r"[^\W_]+", text))


def folder_score(title, folder):
    left, right = normalized(title), normalized(folder)
    if not left or not right:
        return 0, ""
    if left == right:
        return 1, "exact"
    # Recognize explicit decorations without collapsing season or sequel numbering.
    def base(value):
        value = value.strip()
        if re.search(r"[([]\s*(?:(?:season|part|cour|temporada|parte|vol(?:ume)?)[ ._-]*|s)\d", value, re.I):
            return normalized(value)
        return normalized(re.sub(r"(?:\s*\([^()]+\)|\s*\[[^\[\]]+\]|\s+(?:19|20)\d{2})+$", "", value))

    years = [set(re.findall(r"\b(?:19|20)\d{2}\b", value)) for value in (left, right)]
    if all(years) and years[0] != years[1]:
        return 0, ""
    base_left, base_right = base(title), base(folder)
    if base_left and base_left == base_right:
        return 0.98, "qualifier"
    for full, other in ((folder, left), (title, right)):
        lead, separator, extra = full.partition(" - ")
        if (separator and len(other) >= 6 and normalized(lead) == other
                and not re.search(r"\d|\b(?:season|part|cour|temporada|parte|movie|filme)\b", extra, re.I)):
            return 0.96, "qualifier"
    numbers = [re.findall(r"\b\d+\b", value) for value in (left, right)]
    if numbers[0] != numbers[1] or min(len(left), len(right)) < 6:
        return 0, ""
    size = max(len(left), len(right))
    if 1 - abs(len(left) - len(right)) / size <= 0.9:
        return 0, ""
    previous = list(range(len(right) + 1))
    for index, char in enumerate(left, 1):
        current = [index]
        for column, other in enumerate(right, 1):
            current.append(min(current[-1] + 1, previous[column] + 1,
                               previous[column - 1] + (char != other)))
        previous = current
    score = 1 - previous[-1] / size
    return (score, "levenshtein") if score > 0.9 else (0, "")


def media_name(path):
    stem = QUALITY.sub("", path.stem).strip()
    group = GROUP.match(stem)
    body = stem[group.end():].strip() if group else stem
    parsed = media.identify(body)
    candidate = ABSOLUTE.fullmatch(body) or TAGGED_EPISODE.match(body)
    if not parsed and candidate:
        parsed = {"title": candidate[1].removesuffix(" -"), "episode": int(candidate[2]), "numbering": "absolute"}
    return body, normalized(group[1]) if group else "", parsed


def review_group(path, category, videos):
    """Suggest a review queue without changing the item's classification."""
    if category in {"anime_movie", "non_anime_movie"}:
        return "movie"
    if category in {"anime_episode", "anime_special"}:
        return "anime"
    path = Path(path.rsplit(" :: ", 1)[-1])
    if category != "unknown" or path.suffix.casefold() not in videos:
        return "other"
    body, _, parsed = media_name(path)
    if parsed.get("episode") is not None or parsed.get("kind") in {"ova", "oad", "special"}:
        return "anime"
    if parsed.get("kind") == "movie" or re.search(r"(?:[.(\[]|\s)(?:19|20)\d{2}(?=$|[.)\] _-])", body):
        return "movie"
    return "other"


def classify(path, videos, subtitles, excluded):
    name = path.name.casefold()
    if name.endswith((".!qb", ".part", ".partial", ".crdownload")):
        return "unknown", "incomplete_download"
    if name.endswith(ARCHIVES) or re.search(r"\.(?:r\d\d|z\d\d|\d{3})$", name):
        return "archive", "archive_detected"
    if path.suffix.casefold() in {".iso", ".rom", ".nsp", ".xci", ".cia", ".gba", ".nds"}:
        return "game", "game_extension"
    if path.suffix.casefold() in {".exe", ".msi", ".apk", ".sh", ".bat", ".ps1", ".deb", ".rpm", ".dll", ".py", ".js"}:
        return "software", "software_extension"
    if path.suffix.casefold() not in videos:
        return "auxiliary", "subtitle_unverified" if path.suffix.casefold() in subtitles else "auxiliary_extension"
    body, _, parsed = media_name(path)
    title = normalized(parsed.get("title") or body)
    for prefix in excluded:
        if title == prefix or title.startswith(prefix + " "):
            episodic = bool(parsed.get("season") or parsed.get("numbering")) or prefix in {
                "supernatural", "the big bang theory"
            }
            return ("non_anime_series" if episodic else "non_anime_movie"), "configured_exclusion"
    return "unknown", "anime_identity_unconfirmed"


def proposal(path, rows, weight):
    _, group, parsed = media_name(path)
    title = normalized(parsed.get("title") or path.stem)
    by_destination = {}
    for row in rows:
        relative = Path(row["path"])
        if len(relative.parts) < 3 or title == "":
            continue
        _, existing_group, existing = media_name(relative)
        show = relative.parts[0]
        aliases = [normalized(show), normalized(existing.get("title", ""))]
        similarity = max(SequenceMatcher(None, title, alias).ratio() for alias in aliases if alias or title)
        matching_group = bool(group and existing_group == group)
        season_match = SEASON.fullmatch(relative.parts[1])
        season = int(season_match[1]) if season_match else None
        if not season_match and relative.parts[1].casefold() == "specials":
            season = 0
        conflict = parsed.get("season") is not None and season is not None and parsed["season"] != season
        if similarity < 0.55:
            continue
        score = round(min(1.0, similarity * weight + (0.08 if matching_group else 0) - (0.22 if conflict else 0)), 3)
        key = (show, relative.parts[1])
        reason = ["normalized_name", * (["distribution_group"] if matching_group else []),
                  * (["season_conflict"] if conflict else [])]
        candidate = {"id": row["id"], "title": show, "folder": relative.parts[1], "season": season,
                     "example": str(relative), "similarity": score, "reason": reason}
        if key not in by_destination or score > by_destination[key]["similarity"]:
            by_destination[key] = candidate
    return sorted(by_destination.values(), key=lambda item: (-item["similarity"], item["example"]))[:5]


def existing_name(example, season, episode, source=None):
    """Rewrite the episode digits only, using a reviewed library convention."""
    match = SEASON.fullmatch(example.parts[1])
    existing_season = int(match[1]) if match else None
    if existing_season != season and not (season == 0 and example.parts[1].casefold() == "specials"):
        raise ValueError("The selected library example is in a different season")
    numbered = re.search(r"(?i)(?<!\w)S(\d{1,2})E(\d{1,4})(?![\dEe]|\.\d|[-–]\d)", example.stem)
    if numbered:
        if int(numbered[1]) != season:
            raise ValueError("The selected example has conflicting season numbering")
        index = 2
    else:
        numbered = re.search(r"\s+-\s+(\d{1,3})(?=\s*\[|$)", example.stem)
        index = 1
        if not numbered:
            group = GROUP.match(example.stem)
            offset = group.end() if group else 0
            tagged = TAGGED_EPISODE.match(example.stem[offset:])
            if tagged:
                left, right = tagged.span(2)
                if source:
                    source_group = GROUP.match(source.stem)
                    source_offset = source_group.end() if source_group else 0
                    incoming = TAGGED_EPISODE.match(source.stem[source_offset:])
                    if (incoming and int(incoming[2]) == episode
                            and source.stem[:source_offset + incoming.start(2)].casefold()
                            == example.stem[:offset + left].casefold()):
                        return source.stem
                return CHECKSUM_TAG.sub("", example.stem[:offset + left] + str(episode).zfill(right - left)
                                        + example.stem[offset + right:])
    if not numbered:
        raise ValueError("The selected example has no reusable episode pattern")
    left, right = numbered.span(index)
    return CHECKSUM_TAG.sub("", example.stem[:left] + str(episode).zfill(right - left) + example.stem[right:])
