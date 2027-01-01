"""Opt-in metadata lookups. Results are evidence for human review."""
from collections import defaultdict
import gzip
import re
from io import BytesIO
from threading import Lock
from time import monotonic
from xml.etree import ElementTree as ET

import httpx

from .triage import normalized


SOURCES = {"anidb": "AniDB", "anilist": "AniList", "tmdb": "The Movie Database"}
GROUPS = ("series", "movies")
DUMP_URL = "https://anidb.net/api/anime-titles.xml.gz"
DUMP_LIMIT = 32 * 1024**2
ANILIST_QUERY = """
query ($search: String!) {
  Page(perPage: 12) {
    media(search: $search, type: ANIME, isAdult: false) {
      id format seasonYear episodes title { romaji english native } synonyms
      relations { edges { relationType node { type format title { romaji english native } synonyms } } }
    }
  }
}
"""


def title_dump(content):
    if content.startswith(b"\x1f\x8b"):
        with gzip.GzipFile(fileobj=BytesIO(content)) as unpacked:
            content = unpacked.read(DUMP_LIMIT + 1)
    if len(content) > DUMP_LIMIT:
        raise ValueError("Invalid AniDB catalogue size")
    xml = content.decode("utf-8")
    if "<!DOCTYPE" in xml or "<!ENTITY" in xml:
        raise ValueError("Invalid AniDB catalogue declaration")
    entries = ET.fromstring(xml)
    if entries.tag != "animetitles":
        raise ValueError("Unexpected AniDB catalogue")
    index = defaultdict(dict)
    for anime in entries.findall("anime"):
        aid = anime.attrib.get("aid", "")
        titles = [node.text.strip() for node in anime.findall("title") if node.text and node.text.strip()]
        if not aid.isdecimal() or not titles:
            continue
        for title in titles:
            key = normalized(title)
            if key:
                index[key][aid] = {"id": aid, "title": title, "aliases": titles, "format": None, "anime": True}
    return index


class MetadataSources:
    def __init__(self, tmdb_token="", transport=None):
        self.tmdb_token = tmdb_token
        self.transport = transport
        self._lock = Lock()
        self._ani_lock = Lock()
        self._ani_next = 0
        self._index = None
        self._refresh = 0

    def available(self):
        return {key: {"label": label, "available": key != "tmdb" or bool(self.tmdb_token)}
                for key, label in SOURCES.items()}

    def anidb(self, client, title, group):
        with self._lock:
            now = monotonic()
            if now >= self._refresh:
                self._refresh = now + 600
                try:
                    data = bytearray()
                    with client.stream("GET", DUMP_URL, follow_redirects=True) as response:
                        response.raise_for_status()
                        for part in response.iter_bytes(128 * 1024):
                            data.extend(part)
                            if len(data) > DUMP_LIMIT:
                                raise ValueError("AniDB catalogue exceeds size limit")
                    self._index = title_dump(bytes(data))
                    self._refresh = now + 24 * 3600
                except (httpx.HTTPError, ValueError, OSError, EOFError, ET.ParseError):
                    if self._index is None:
                        raise
            if self._index is None:
                raise ValueError("AniDB catalogue temporarily unavailable")
            return list(self._index.get(normalized(title), {}).values())

    def anilist(self, client, title, group):
        with self._ani_lock:
            now = monotonic()
            if now < self._ani_next:
                raise ValueError("AniList lookup is temporarily throttled")
            self._ani_next = now + 2
            result = client.post("https://graphql.anilist.co", json={"query": ANILIST_QUERY,
                                                                    "variables": {"search": title}})
            if result.status_code == 429:
                retry = result.headers.get("retry-after", "")
                self._ani_next = now + (min(3600, max(2, int(retry))) if retry.isdecimal() else 60)
        result.raise_for_status()
        rows = result.json()["data"]["Page"]["media"]
        found = []
        for item in rows:
            titles = [name for name in item["title"].values() if isinstance(name, str)]
            aliases = [*titles, *(item.get("synonyms") or [])]
            if not titles or normalized(title) not in {normalized(name) for name in aliases if isinstance(name, str)}:
                continue
            if group == "movies" and item["format"] != "MOVIE":
                continue
            if group == "series" and item["format"] == "MOVIE":
                continue
            found.append({"id": str(item["id"]), "title": titles[0], "format": item["format"],
                          "aliases": aliases, "year": item.get("seasonYear"), "anime": True,
                          "episodes": item.get("episodes"), "romaji": item["title"].get("romaji"),
                          "prequels": [[*edge["node"]["title"].values(), *(edge["node"].get("synonyms") or [])]
                                       for edge in (item.get("relations") or {}).get("edges", [])
                                       if edge["relationType"] == "PREQUEL" and edge["node"]["type"] == "ANIME"
                                       and edge["node"]["format"] in {"TV", "TV_SHORT"}]})
        return found

    def tmdb(self, client, title, group):
        if not self.tmdb_token:
            raise ValueError("Missing TMDB token")
        collection = "movie" if group == "movies" else "tv"
        response = client.get(f"https://api.themoviedb.org/3/search/{collection}",
                              params={"query": title, "language": "pt-BR", "include_adult": "false"},
                              headers={"Authorization": f"Bearer {self.tmdb_token}"})
        response.raise_for_status()
        found = []
        field = "title" if group == "movies" else "name"
        date_field = "release_date" if group == "movies" else "first_air_date"
        for item in response.json()["results"]:
            titles = [item.get(field), item.get("original_" + field)]
            if not titles[0] or normalized(title) not in {normalized(name) for name in titles if isinstance(name, str)}:
                continue
            year = (item.get(date_field) or "")[:4]
            found.append({"id": str(item["id"]), "title": titles[0], "format": collection.upper(),
                          "aliases": [name for name in titles if isinstance(name, str)],
                          "year": int(year) if year.isdecimal() else None, "anime": None})
        return found

    def season_destination(self, title, priority, anchors, *, cache=None):
        report = self.find(title, "series", [name for name in priority if name in {"anidb", "anilist"}],
                           cache=cache)
        for provider in priority:
            matches = [item for item in report["matches"] if item["provider"] == provider]
            if len(matches) != 1:
                continue
            match = matches[0]
            choices = set()
            if provider == "anilist" and match["format"] in {"TV", "TV_SHORT"}:
                for aliases in match.get("prequels", []):
                    for alias in aliases:
                        if isinstance(alias, str):
                            choices.update((folder, season + 1) for folder, season in anchors.get(normalized(alias), ()))
            if provider == "anidb":
                for alias in match["aliases"]:
                    explicit = re.fullmatch(r"(.+?) (?:season (\d+)|(\d+)(?:st|nd|rd|th) season)", normalized(alias))
                    if explicit:
                        season = int(explicit[2] or explicit[3])
                        choices.update((folder, season) for folder, previous in anchors.get(explicit[1], ())
                                       if previous == season - 1)
            if len(choices) == 1:
                folder, season = choices.pop()
                return folder, season, provider, match["id"], match.get("episodes")
        return None

    def find(self, title, group, priority, *, cache=None):
        matches = []
        attempts = []
        key = normalized(title)
        with httpx.Client(timeout=8, trust_env=False, transport=self.transport) as client:
            for provider in priority:
                if provider not in SOURCES:
                    continue
                try:
                    if provider == "tmdb" and not self.tmdb_token:
                        raise ValueError("Missing TMDB token")
                    cache_group = group + "-relations-v1" if provider == "anilist" else group
                    candidates = cache.cached_metadata(provider, key, cache_group) if cache else None
                    if candidates is None:
                        candidates = getattr(self, provider)(client, title, group)
                        if cache:
                            cache.cache_metadata(provider, key, cache_group, candidates)
                except (httpx.HTTPError, ValueError, KeyError, TypeError, OSError, EOFError, ET.ParseError):
                    attempts.append({"provider": provider, "status": "unavailable"})
                    continue
                attempts.append({"provider": provider, "status": "matched" if candidates else "no_exact_title"})
                matches.extend({**candidate, "provider": provider} for candidate in candidates[:5])
                if len(candidates) == 1 and candidates[0]["format"] and candidates[0]["anime"] is not None:
                    break
        return {"matches": matches, "attempts": attempts}
