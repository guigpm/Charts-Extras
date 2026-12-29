import gzip
import json
import unittest

import httpx

from anime_organizer.metadata import MetadataSources, title_dump


XML = b'<animetitles><anime aid="1"><title>Example Film</title></anime></animetitles>'


class MetadataTest(unittest.TestCase):
    def test_anidb_cached_titles_and_anilist_movie_fallback(self):
        calls = []

        def handler(request):
            calls.append(request.url.host)
            if request.url.host == "anidb.net":
                return httpx.Response(200, content=gzip.compress(XML + b"<!-- trailing catalogue timestamp -->"))
            self.assertEqual(request.url.host, "graphql.anilist.co")
            self.assertEqual(json.loads(request.content)["variables"], {"search": "Example Film"})
            return httpx.Response(200, json={"data": {"Page": {"media": [
                {"id": 2, "format": "TV", "title": {"romaji": "Example Film"}, "synonyms": []},
                {"id": 3, "format": "MOVIE", "seasonYear": 2015, "title": {"romaji": "Example Film"}, "synonyms": []},
            ]}}})

        sources = MetadataSources(transport=httpx.MockTransport(handler))
        report = sources.find("Example Film", "movies", ["anidb", "anilist", "tmdb"])
        self.assertEqual(calls, ["anidb.net", "graphql.anilist.co"])
        self.assertEqual([(row["provider"], row["format"]) for row in report["matches"]],
                         [("anidb", None), ("anilist", "MOVIE")])
        self.assertEqual(report["matches"][-1]["year"], 2015)
        sources.find("Example Film", "movies", ["anidb"])
        self.assertEqual(calls.count("anidb.net"), 1)

    def test_tmdb_uses_configured_priority_and_does_not_infer_anime(self):
        def handler(request):
            self.assertEqual(request.url.host, "api.themoviedb.org")
            self.assertEqual(request.url.path, "/3/search/movie")
            self.assertEqual(request.headers["Authorization"], "Bearer fake-test-token")
            return httpx.Response(200, json={"results": [
                {"id": 1, "title": "Example Film", "genre_ids": [16], "release_date": "2015-01-01"}
            ]})

        report = MetadataSources("fake-test-token", httpx.MockTransport(handler)).find(
            "Example Film", "movies", ["tmdb"])
        self.assertIsNone(report["matches"][0]["anime"])
        self.assertEqual(len(report["attempts"]), 1)

    def test_fallback_on_provider_failure_and_unrecognized_titles(self):
        def handler(request):
            if request.url.host == "anidb.net":
                return httpx.Response(503)
            return httpx.Response(200, json={"data": {"Page": {"media": [
                {"id": 2, "format": "MOVIE", "title": {"romaji": "Similar title"}, "synonyms": []}
            ]}}})

        report = MetadataSources(transport=httpx.MockTransport(handler)).find(
            "Example Film", "movies", ["anidb", "anilist"])
        self.assertFalse(report["matches"])
        self.assertEqual([item["status"] for item in report["attempts"]], ["unavailable", "no_exact_title"])
        with self.assertRaises(ValueError):
            title_dump(b"<error>catalogue temporarily unavailable</error>")
