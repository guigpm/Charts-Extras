from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import uuid4

from fastapi.testclient import TestClient
import httpx

from rag_services.gateway import Config, create_app
from rag_services.indexer import Client, Indexer, ready


def vector(text):
    return [1.0, 0.0] if "observatory" in text.lower() else [0.0, 1.0]


class Embedding:
    def request(self, method, path, body):
        return {"embeddings": [vector(text) for text in body["input"]]}


class FakeQdrant:
    def __init__(self):
        self.points = {}
        self.upserts = 0

    def request(self, method, path, body=None):
        if method == "GET":
            return {"result": {"config": {"params": {"vectors": {"size": 2, "distance": "Cosine"}}}}}
        if method == "PUT":
            for point in body["points"]:
                self.points[point["id"]] = point
                self.upserts += 1
        else:
            filters = body["filter"]
            for key, point in list(self.points.items()):
                payload = point["payload"]
                matches = all(payload[item["key"]] == item["match"]["value"] for item in filters["must"])
                keep = any(payload[item["key"]] == item["match"]["value"] for item in filters.get("must_not", []))
                if matches and not keep:
                    del self.points[key]


class IndexerTest(unittest.TestCase):
    def test_updates_deletes_skips_secrets_and_keeps_unavailable_sources(self):
        with TemporaryDirectory() as folder, closing(sqlite3.connect(":memory:")) as state, patch.dict(
            os.environ, {"EMBEDDING_DIMENSIONS": "2"},
        ):
            qdrant = FakeQdrant()
            indexer = Indexer(state, qdrant, Embedding())
            root = Path(folder)
            file = root / "facts.md"
            file.write_text("The observatory uses a blue telescope.")
            (root / "secret.json").write_text("{\"password\":\"my-test-password\"}")
            (root / "text.txt").write_text("api_key = test_only_password")
            (root / "link.md").symlink_to(file)
            indexer.scan("docs", "infra", root)
            self.assertEqual(len(qdrant.points), 1)
            indexer.scan("docs", "infra", root)
            self.assertEqual(qdrant.upserts, 1)
            with self.assertRaises(OSError):
                indexer.scan("docs", "infra", root / "missing")
            self.assertEqual(len(qdrant.points), 1)
            file.write_text("The observatory uses a red telescope.")
            indexer.scan("docs", "infra", root)
            self.assertEqual([point["payload"]["content"] for point in qdrant.points.values()],
                             ["The observatory uses a red telescope."])
            file.unlink()
            indexer.scan("docs", "infra", root)
            self.assertEqual(qdrant.points, {})


class ReadinessTest(unittest.TestCase):
    def test_marker_must_be_present_and_recent(self):
        with TemporaryDirectory() as folder:
            path = Path(folder)
            self.assertFalse(ready(path, 100, 1000))
            marker = path / "last-success"
            marker.touch()
            os.utime(marker, (950, 950))
            self.assertTrue(ready(path, 100, 1000))
            self.assertFalse(ready(path, 100, 1051))


class GatewayTest(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, {
            "QDRANT_URL": "http://qdrant", "OLLAMA_BASE_URL": "http://ollama",
            "QDRANT_READ_ONLY_API_KEY": "reader", "EMBEDDING_DIMENSIONS": "2",
            "GATEWAY_KEYS_JSON": json.dumps({"client-key": {"scopes": ["infra"], "models": ["mattioli-infra"]}}),
            "MODELS_JSON": json.dumps({"mattioli-infra": {"model": "qwen3:8b"},
                                      "other": {"model": "other", "url": "http://offline"}}),
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        self.headers = {"Authorization": "Bearer client-key"}
        self.requests = []
        self.body = {"model": "mattioli-infra", "messages": [{"role": "user", "content": "What telescope?"}],
                     "tools": [{"type": "function", "function": {"name": "lookup"}}], "tool_choice": "auto"}

    def handler(self, request):
        self.requests.append(request)
        if request.url.path == "/v1/models":
            return httpx.Response(200, json={"data": [{"id": "qwen3:8b"}]})
        data = json.loads(request.content)
        if request.url.path == "/api/embed":
            return httpx.Response(200, json={"embeddings": [[1.0, 0.0]]})
        if request.url.path.endswith("/points/query"):
            self.assertEqual(request.headers["api-key"], "reader")
            self.assertEqual(data["filter"]["must"][0]["match"]["any"], ["infra"])
            payload = {"project_id": "infra", "source_path": "facts.md", "chunk_index": 0,
                       "title": "Facts", "content_hash": "hash", "content": "Observatory: blue telescope."}
            return httpx.Response(200, json={"result": {"points": [
                {"score": 0.99, "payload": dict(payload, project_id="private", content="hidden")},
                {"score": 0.98, "payload": payload},
            ]}})
        self.assertEqual(data["tools"], self.body["tools"])
        self.assertEqual(data["tool_choice"], "auto")
        self.assertIn("blue telescope", json.dumps(data["messages"]))
        self.assertNotIn("hidden", json.dumps(data["messages"]))
        if data.get("stream"):
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"},
                                  content=b'data: {"model":"qwen3:8b","choices":[{"delta":{"tool_calls":[{"index":0}]}}]}\n\ndata: [DONE]\n\n')
        return httpx.Response(200, json={"model": "qwen3:8b", "choices": [{"message": {"tool_calls": [{"id": "call_1"}]}}]})

    def test_openai_chat_preserves_tools_and_provenance(self):
        with TestClient(create_app(Config(), httpx.MockTransport(self.handler))) as client:
            self.assertEqual(client.get("/v1/models").status_code, 401)
            models = client.get("/v1/models", headers=self.headers).json()
            self.assertEqual([item["id"] for item in models["data"]], ["mattioli-infra"])
            response = client.post("/v1/chat/completions", headers=self.headers, json=self.body)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json()["rag_sources"][0]["path"], "facts.md")
            self.assertEqual(response.json()["choices"][0]["message"]["tool_calls"][0]["id"], "call_1")
            stream = client.post("/v1/chat/completions", headers=self.headers, json=dict(self.body, stream=True))
            self.assertEqual(stream.status_code, 200, stream.text)
            self.assertIn('"tool_calls"', stream.text)
            self.assertIn('"rag_sources"', stream.text)
            self.assertIn("data: [DONE]\n\n", stream.text)

    def test_context_overflow_reports_counts_without_exposing_content(self):
        term = "confidential-example"
        payload = dict(self.body, messages=[{"role": "user", "content": (term + " ") * 5000}])
        with TestClient(create_app(Config(), httpx.MockTransport(self.handler))) as client:
            with self.assertLogs("uvicorn.error.rag-gateway", level="INFO") as logs:
                response = client.post("/v1/chat/completions", headers=self.headers, json=payload)
        self.assertEqual(response.status_code, 400)
        error = response.json()["error"]
        self.assertEqual(error["code"], "context_length_exceeded")
        self.assertEqual(error["available_input_tokens"], 6144)
        self.assertGreater(error["estimated_input_tokens"], 6144)
        self.assertEqual(error["output"], 2048)
        self.assertNotIn(term, response.text + str(logs.output))
        self.assertEqual([request.url.path for request in self.requests], ["/v1/models"])

    def test_three_models_share_retrieval_but_implicit_grants_stay_legacy(self):
        installed = {"mattioli-assistant": "qwen3:8b", "mattioli-dev": "qwen2.5-coder:7b",
                     "mattioli-reasoning": "gpt-oss:20b", "mattioli-infra": "qwen3:8b"}
        with patch.dict(os.environ, {
            "MODELS_JSON": json.dumps({alias: {"model": model, "context": 8192 if model.startswith("gpt-oss") else 16384}
                                       for alias, model in installed.items()}),
            "IMPLICIT_MODEL_ALIASES": '["mattioli-infra","mattioli-dev"]',
            "GATEWAY_KEYS_JSON": json.dumps({
                "client-key": {"scopes": ["infra"], "models": [*installed, "retired"]},
                "legacy": {"scopes": ["infra"]},
            }),
        }):
            cfg = Config()
        forward = []
        discoveries = []

        def backend(request):
            if request.url.path == "/v1/models":
                discoveries.append(request.url.host)
                return httpx.Response(200, json={"data": [{"id": model} for model in set(installed.values())]})
            if request.url.path == "/v1/chat/completions":
                forward.append(json.loads(request.content)["model"])
            return self.handler(request)

        with TestClient(create_app(cfg, httpx.MockTransport(backend))) as client:
            all_models = client.get("/v1/models", headers=self.headers).json()
            self.assertEqual({item["id"] for item in all_models["data"]}, set(installed))
            self.assertEqual(discoveries, ["ollama"])
            legacy = {"Authorization": "Bearer legacy"}
            legacy_models = client.get("/v1/models", headers=legacy).json()
            self.assertEqual({item["id"] for item in legacy_models["data"]}, {"mattioli-infra", "mattioli-dev"})
            self.assertEqual(client.post("/v1/chat/completions", headers=legacy,
                                         json=dict(self.body, model="mattioli-reasoning")).status_code, 404)
            for alias in list(installed)[:3]:
                response = client.post("/v1/chat/completions", headers=self.headers,
                                       json=dict(self.body, model=alias, stream=True))
                self.assertEqual(response.status_code, 200, response.text)
                self.assertIn('"tool_calls"', response.text)
                self.assertIn('facts.md', response.text)
            self.assertEqual(forward, [installed[alias] for alias in list(installed)[:3]])

    def test_scope_enforced_before_upstream_request(self):
        with TestClient(create_app(Config(), httpx.MockTransport(self.handler))) as client:
            response = client.post("/search", headers=self.headers, json={"query": "secret", "scope": "private"})
            self.assertEqual(response.status_code, 403)
            self.assertEqual(self.requests, [])

    def test_disabled_retrieval_never_queries_qdrant_in_chat(self):
        with patch.dict(os.environ, {"RETRIEVAL_ENABLED": "false"}):
            config = Config()

        def backend(request):
            self.assertEqual(request.url.host, "ollama")
            if request.url.path == "/v1/models":
                return httpx.Response(200, json={"data": [{"id": "qwen3:8b"}]})
            self.assertEqual(request.url.path, "/v1/chat/completions")
            return httpx.Response(200, json={"choices": []})

        with TestClient(create_app(config, httpx.MockTransport(backend))) as gateway:
            response = gateway.post("/v1/chat/completions", headers=self.headers, json=self.body)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json()["rag_retrieval"], "disabled")

    def test_secondary_key_is_only_sent_to_secondary_and_no_fallback_occurs(self):
        with patch.dict(os.environ, {
            "MODELS_JSON": '{"main":{"model":"qwen3:8b"},"reason":{"model":"gpt-oss:20b","url":"http://secondary"}}',
            "GATEWAY_KEYS_JSON": '{"client-key":{"scopes":["infra"]}}',
            "SECONDARY_OLLAMA_BASE_URL": "http://secondary",
            "SECONDARY_OLLAMA_API_KEY": "secondary-only",
        }):
            config = Config()
        seen = []
        available = True

        def backend(request):
            seen.append((request.url.host, request.url.path))
            if request.url.host == "secondary":
                self.assertEqual(request.headers["authorization"], "Bearer secondary-only")
                if not available:
                    return httpx.Response(503)
                if request.url.path == "/v1/models":
                    return httpx.Response(200, json={"data": [{"id": "gpt-oss:20b"}]})
                return httpx.Response(200, json={"choices": []})
            self.assertNotIn("authorization", request.headers)
            return self.handler(request)

        with TestClient(create_app(config, httpx.MockTransport(backend))) as gateway:
            body = dict(self.body, model="reason")
            response = gateway.post("/v1/chat/completions", json=body, headers=self.headers)
            self.assertEqual(response.status_code, 200, response.text)
            self.assertIn(("ollama", "/api/embed"), seen)
            self.assertIn(("secondary", "/v1/chat/completions"), seen)
            available = False
            seen.clear()
            response = gateway.post("/v1/chat/completions", json=body, headers=self.headers)
            self.assertEqual(response.status_code, 503)
            self.assertEqual(seen, [("secondary", "/v1/models")])
            visible = gateway.get("/v1/models", headers=self.headers).json()
            self.assertEqual([item["id"] for item in visible["data"]], ["main"])

    def test_dependency_failure_does_not_forward_chat(self):
        def unavailable(request):
            if request.url.host == "qdrant":
                return httpx.Response(503)
            return self.handler(request)

        with TestClient(create_app(Config(), httpx.MockTransport(unavailable))) as client:
            response = client.post("/v1/chat/completions", headers=self.headers, json=self.body)
            self.assertEqual(response.status_code, 503)
            self.assertNotIn("/v1/chat/completions", [request.url.path for request in self.requests])


@unittest.skipUnless(os.getenv("TEST_QDRANT_URL"), "Requires an isolated Qdrant test instance")
class ServiceIntegrationTest(unittest.TestCase):
    def test_indexer_and_gateway_with_real_qdrant(self):
        url = os.environ["TEST_QDRANT_URL"]
        name = "rag_test_" + uuid4().hex
        writer = Client(url, "integration-writer")
        with TemporaryDirectory() as folder, closing(sqlite3.connect(":memory:")) as state, patch.dict(os.environ, {
            "COLLECTION": name, "QDRANT_URL": url, "QDRANT_READ_ONLY_API_KEY": "integration-reader",
            "EMBEDDING_DIMENSIONS": "2", "OLLAMA_BASE_URL": "http://ollama",
            "GATEWAY_KEYS_JSON": json.dumps({"client-key": {"scopes": ["infra"]}}),
        }):
            indexer = Indexer(state, writer, Embedding())
            indexer.ensure_collection()
            try:
                root = Path(folder)
                docs, private = root / "docs", root / "private"
                docs.mkdir()
                private.mkdir()
                fact = docs / "fact.md"
                fact.write_text("The observatory telescope is blue.")
                (private / "classified.md").write_text("The observatory telescope is secret.")
                indexer.scan("docs", "infra", docs)
                indexer.scan("private", "private", private)

                async def transport(request):
                    if request.url.host == "ollama":
                        return httpx.Response(200, json={"embeddings": [[1.0, 0.0]]})
                    async with httpx.AsyncClient(trust_env=False) as upstream:
                        return await upstream.send(request)

                with TestClient(create_app(Config(), httpx.MockTransport(transport))) as gateway:
                    headers = {"Authorization": "Bearer client-key"}

                    def search():
                        response = gateway.post("/search", headers=headers, json={"query": "observatory"})
                        self.assertEqual(response.status_code, 200, response.text)
                        return [point["content"] for point in response.json()["results"]]

                    self.assertEqual(search(), ["The observatory telescope is blue."])
                    fact.write_text("The observatory telescope is red.")
                    indexer.scan("docs", "infra", docs)
                    self.assertEqual(search(), ["The observatory telescope is red."])
                    fact.unlink()
                    indexer.scan("docs", "infra", docs)
                    self.assertEqual(search(), [])
            finally:
                writer.request("DELETE", indexer.base)
