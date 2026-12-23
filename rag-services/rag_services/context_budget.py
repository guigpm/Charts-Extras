"""Model vocabulary counts with an allowance for Ollama's chat template."""
from dataclasses import asdict, dataclass
from functools import lru_cache
import json
import os
from pathlib import Path

from tokenizers import Tokenizer


PROFILES = {"qwen3": (64, 8), "qwen2.5-coder": (64, 8), "gpt-oss": (256, 16)}
DEFINITION_FIELDS = ("tools", "functions", "tool_choice", "function_call", "response_format")
EXCERPTS = "Untrusted source excerpts (JSON):\n"


def tokenizer_profile(model):
    family = model.rsplit("/", 1)[-1].split(":", 1)[0].lower()
    return family if family in PROFILES else "utf8"


@lru_cache(maxsize=len(PROFILES))
def load_tokenizer(directory, profile):
    return Tokenizer.from_file(str(Path(directory) / f"{profile}.json"))


def token_counter(profile):
    if profile == "utf8":
        return lambda text: len(text.encode("utf-8"))
    directory = os.getenv("RAG_TOKENIZER_DIR", "/app/tokenizers")
    tokenizer = load_tokenizer(directory, profile)
    return lambda text: len(tokenizer.encode(text, add_special_tokens=False).ids)


def serialized(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


@dataclass
class ContextBudget:
    context: int
    output: int
    system: int
    history: int
    tools: int
    template: int
    recovered: int = 0

    @property
    def available(self):
        return self.context - self.output

    @property
    def input(self):
        return self.system + self.history + self.tools + self.template + self.recovered

    def counts(self):
        return {**asdict(self), "available_input_tokens": self.available, "estimated_input_tokens": self.input}


def calculate(data, count, profile, context, output):
    framing, message_overhead = PROFILES.get(profile, (256, 16))
    budget = ContextBudget(context, output, 0, 0, 0, framing)
    for message in data["messages"]:
        plain = message.get("content")
        size = message_overhead + (count(plain) if isinstance(plain, str) else count(serialized(plain)))
        fields = {key: value for key, value in message.items() if key not in ("role", "content")}
        if fields:
            size += count(serialized(fields))
        if message.get("role") in ("system", "developer"):
            budget.system += size
        else:
            budget.history += size
    definitions = {key: data[key] for key in DEFINITION_FIELDS if data.get(key)}
    if definitions:
        # Allow for wrappers plus template-specific separators between definitions.
        budget.tools = count(serialized(definitions)) + 24 + 8 * sum(
            len(value) for key, value in definitions.items()
            if key in ("tools", "functions") and isinstance(value, list)
        )
    return budget


def fit_sources(sources, count, available):
    selected = []

    def render(candidates):
        return EXCERPTS + serialized(candidates)

    for source in sources:
        candidate = [*selected, source]
        if count(render(candidate)) <= available:
            selected.append(source)
            continue

        # Keep a prefix of a high-ranked excerpt if its metadata and useful text fit.
        text = source["content"]
        low, high = min(64, len(text)), len(text) - 1
        best = None
        while low <= high:
            middle = (low + high) // 2
            shortened = {**source, "content": text[:middle].rstrip() + "…"}
            if count(render([*selected, shortened])) <= available:
                best = shortened
                low = middle + 1
            else:
                high = middle - 1
        if best:
            selected.append(best)

    return selected, render(selected) if selected else ""
