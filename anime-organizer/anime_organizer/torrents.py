"""Optional qBittorrent inventory access. No torrent mutation is performed."""
from pathlib import PurePosixPath

import httpx


class TorrentInventory:
    def __init__(self, url, username, password, mappings, required=True):
        self.url = url.rstrip("/")
        self.username = username
        self.password = password
        self.mappings = {local: PurePosixPath(remote) for local, remote in mappings.items()}
        if any(not path.is_absolute() or ".." in path.parts for path in self.mappings.values()):
            raise ValueError("Torrent paths must be absolute container paths")
        self.required = required

    def fetch(self, transport=None):
        items = []
        try:
            with httpx.Client(timeout=6, follow_redirects=False, trust_env=False, transport=transport,
                              headers={"Referer": self.url + "/"}) as client:
                if self.username:
                    response = client.post(self.url + "/api/v2/auth/login",
                                           data={"username": self.username, "password": self.password})
                    response.raise_for_status()
                    if response.text.strip() != "Ok.":
                        return None
                for page in range(10):
                    response = client.get(self.url + "/api/v2/torrents/info",
                                          params={"limit": 500, "offset": page * 500, "sort": "hash"})
                    response.raise_for_status()
                    batch = response.json()
                    if not isinstance(batch, list):
                        return None
                    items.extend(item for item in batch if isinstance(item, dict))
                    if len(batch) < 500:
                        break
            return items
        except (httpx.HTTPError, ValueError):
            return None

    def evidence(self, root, path, items):
        prefix = self.mappings.get(str(root))
        if not prefix:
            return None, None
        candidate = prefix.joinpath(*path.parts)
        if items is None:
            return None, "torrent_api_unavailable" if self.required else None
        matches = []
        for item in items:
            target = item.get("content_path")
            if not isinstance(target, str) or not target.startswith("/"):
                continue
            target = PurePosixPath(target)
            if candidate.is_relative_to(target):
                matches.append(item)
        if not matches:
            return None, "torrent_not_confirmed" if self.required else None
        if any(not isinstance(item.get("progress"), (int, float)) or item["progress"] < 1 for item in matches):
            return None, "torrent_incomplete"
        item = max(matches, key=lambda record: len(record["content_path"]))
        evidence = {key: str(item.get(key, ""))[:256] for key in ("name", "category", "tags", "hash")}
        return evidence, None
