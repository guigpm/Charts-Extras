"""Shared server configuration and Ollama/Qdrant request formats."""
import os
import re
from urllib.parse import urlsplit

OLLAMA_DEFAULT = "http://ollama-rag.ix-ollama-rag.svc.cluster.local:11434"
QDRANT_DEFAULT = "http://qdrant.ix-qdrant.svc.cluster.local:6333"


def endpoint(value):
    parsed = urlsplit(value)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.query or parsed.fragment:
        raise ValueError("Expected an HTTP(S) endpoint without credentials or query parameters")
    return value.rstrip("/")


def collection():
    name = os.getenv("COLLECTION", "mattioli_knowledge_v1")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,100}", name):
        raise ValueError("Invalid collection name")
    return name


def positive_env(name, default):
    value = int(os.getenv(name, str(default)))
    if value < 1:
        raise ValueError(f"{name} must be positive")
    return value


def vectors(response, count, dimensions):
    result = response["embeddings"]
    if len(result) != count or any(len(vector) != dimensions for vector in result):
        raise ValueError("Ollama returned incompatible embedding dimensions")
    return result
