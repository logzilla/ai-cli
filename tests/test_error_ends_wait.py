"""An error from the server that ends the question ends the wait.
Run: python3 -m unittest discover -s tests -v"""

import asyncio
import importlib.util
import json
import sys
import time
import unittest
from pathlib import Path

TOOL = Path(__file__).resolve().parents[1] / "lz-ai-query.py"
spec = importlib.util.spec_from_file_location("lz_ai_query", TOOL)
tool = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = tool
spec.loader.exec_module(tool)

# The per-question timeout the fake client runs with. A wait that an error
# should have ended, and did not, runs into it and is reported as a timeout.
TIMEOUT_S = 1.0

MAX_ITERATIONS = ("Failed to get response from chat model: "
                  "Max iterations of 20 reached! Either something went wrong, "
                  "or you can increase the max iterations.\n")
MCP_NOTICE = ("Failed to load MCP tools from 'http://mcp.example.com/mcp': "
              "connection refused")


class FakeSocket:
    """Hands out the given server messages, then stays silent like a server
    that has nothing more to say."""

    def __init__(self, messages):
        self._messages = [json.dumps(m) for m in messages]
        self.sent = []

    async def send(self, raw):
        self.sent.append(json.loads(raw))

    async def recv(self):
        if self._messages:
            return self._messages.pop(0)
        await asyncio.Event().wait()


class FakeClient:
    timeout = TIMEOUT_S

    def __init__(self):
        self.reports = []

    def report(self, message, level="progress"):
        self.reports.append((level, message))


def ask(messages):
    client = FakeClient()
    session = tool._Session(client, FakeSocket(messages), conv_id=7)
    started = time.monotonic()
    result = asyncio.run(session.ask("How many events per severity?"))
    return result, time.monotonic() - started, client


class ErrorEndsWaitTests(unittest.TestCase):
    def test_an_error_that_ends_the_run_ends_the_wait(self):
        result, elapsed, client = ask([
            {"type": "thinking", "content": "Processing your request..."},
            {"type": "tool_call", "tool_name": "QueryAgentTool",
             "tool_kwargs": {"request": "count per severity"}, "tool_id": "t1"},
            {"type": "error", "content": MAX_ITERATIONS},
        ])
        self.assertLess(elapsed, TIMEOUT_S / 2)
        self.assertEqual(result.errors, [MAX_ITERATIONS])
        self.assertEqual(result.answer, "")
        self.assertFalse(result.ok)
        self.assertIn(("warn", f"server error: {MAX_ITERATIONS}"),
                      client.reports)

    def test_a_refused_question_ends_the_wait(self):
        refused = "Still processing previous request. Please wait."
        result, elapsed, _ = ask([{"type": "error", "content": refused}])
        self.assertLess(elapsed, TIMEOUT_S / 2)
        self.assertEqual(result.errors, [refused])
        self.assertFalse(result.ok)

    def test_an_error_with_no_text_ends_the_wait(self):
        result, elapsed, _ = ask([
            {"type": "thinking", "content": "Processing your request..."},
            {"type": "error"},
        ])
        self.assertLess(elapsed, TIMEOUT_S / 2)
        self.assertEqual(result.errors, ["unknown error"])

    def test_text_streamed_before_the_error_is_kept(self):
        result, elapsed, _ = ask([
            {"type": "thinking", "content": "Processing your request..."},
            {"type": "stream", "content": "There were "},
            {"type": "stream", "content": "12 events"},
            {"type": "error", "content": MAX_ITERATIONS},
        ])
        self.assertLess(elapsed, TIMEOUT_S / 2)
        self.assertEqual(result.answer, "There were 12 events")
        self.assertEqual(result.errors, [MAX_ITERATIONS])
        self.assertFalse(result.ok)

    def test_the_tool_notice_sent_while_the_agent_is_built_does_not_end_it(self):
        result, elapsed, client = ask([
            {"type": "error", "content": MCP_NOTICE},
            {"type": "thinking", "content": "Processing your request..."},
            {"type": "stream", "content": "12"},
            {"type": "message", "content": "12 events."},
        ])
        self.assertLess(elapsed, TIMEOUT_S / 2)
        self.assertEqual(result.answer, "12 events.")
        self.assertEqual(result.errors, [MCP_NOTICE])
        self.assertIn(("warn", f"server error: {MCP_NOTICE}"), client.reports)

    def test_a_run_that_fails_after_the_tool_notice_ends_the_wait(self):
        result, elapsed, _ = ask([
            {"type": "error", "content": MCP_NOTICE},
            {"type": "thinking", "content": "Processing your request..."},
            {"type": "error", "content": MAX_ITERATIONS},
        ])
        self.assertLess(elapsed, TIMEOUT_S / 2)
        self.assertEqual(result.errors, [MCP_NOTICE, MAX_ITERATIONS])
        self.assertFalse(result.ok)

    def test_silence_with_no_error_still_runs_into_the_timeout(self):
        result, elapsed, _ = ask([
            {"type": "thinking", "content": "Processing your request..."},
        ])
        self.assertGreaterEqual(elapsed, TIMEOUT_S)
        self.assertEqual(result.errors, [f"Timed out after {TIMEOUT_S}s"])


if __name__ == "__main__":
    unittest.main()
