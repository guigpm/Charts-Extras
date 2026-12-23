import json
import unittest

from rag_services.context_budget import calculate, token_counter, tokenizer_profile
from rag_services.gateway import contextualize


class ContextBudgetTest(unittest.TestCase):
    def test_each_model_uses_its_own_vocabulary(self):
        text = "A documentação contém árvores, ações e configurações. " * 50
        counts = []
        for model in ("qwen3:8b", "qwen2.5-coder:7b", "gpt-oss:20b"):
            count = token_counter(tokenizer_profile(model))(text)
            self.assertLess(count, len(text.encode()) // 2)
            counts.append(count)
        self.assertGreater(len(set(counts)), 1)

    def test_large_schema_and_tool_history_are_preserved_at_supported_windows(self):
        text = "Consulte a documentação técnica antes de sugerir alterações. "
        tools = [{"type": "function", "function": {
            "name": f"lookup_{i}", "description": text * 12,
            "parameters": {"type": "object", "properties": {"path": {"type": "string"}}},
        }} for i in range(25)]
        messages = [
            {"role": "system", "content": text},
            {"role": "user", "content": "Qual é a configuração?"},
            {"role": "assistant", "content": None, "tool_calls": [
                {"id": "call_1", "type": "function", "function": {"name": "lookup_0", "arguments": "{}"}},
            ]},
            {"role": "tool", "content": "Consulte o manual.", "tool_call_id": "call_1"},
            {"role": "user", "content": "E quais são os limites?"},
        ]
        source = {"id": 1, "path": "manual.md", "content": text * 5000}
        self.assertGreater(len(json.dumps(tools, ensure_ascii=False).encode()), 16384)
        for context in (8192, 16384, 32768):
            with self.subTest(context=context):
                data = {"messages": list(messages), "tools": tools, "tool_choice": "auto", "metadata": {"id": "x"}}
                count = token_counter("qwen3")
                budget = calculate(data, count, "qwen3", context, 2048)
                self.assertGreater(budget.tools, 2000)
                self.assertGreater(budget.history, 0)
                self.assertGreater(budget.system, 0)
                self.assertLess(budget.input, budget.available)
                refs = contextualize(data, [source], budget, count, "qwen3")
                self.assertEqual(refs, [{"id": 1, "path": "manual.md"}])
                self.assertEqual(data["tools"], tools)
                self.assertEqual(data["messages"][1:-2] + data["messages"][-1:], messages)
                self.assertTrue(data["messages"][-2]["content"].endswith('…"}]'))
                self.assertGreater(budget.recovered, 0)
                self.assertLessEqual(budget.input + budget.output, context)

    def test_skip_retrieval_when_even_guard_cannot_fit(self):
        data = {"messages": [{"role": "user", "content": "Question"}]}
        count = token_counter("qwen3")
        budget = calculate(data, count, "qwen3", 8192, 2048)
        budget.context = budget.input + budget.output
        self.assertEqual(contextualize(data, [{"id": 1, "content": "Fact"}], budget, count, "qwen3"), [])
        self.assertEqual(len(data["messages"]), 1)
        self.assertEqual(budget.recovered, 0)
