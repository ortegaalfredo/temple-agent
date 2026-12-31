#!/usr/bin/env python3
"""Test suite for the truncation feature and core functionality of temple.py.

Two truncation mechanisms are exercised:

1. OUTPUT truncation in TempleAgent.execute_bash_command(): command output is
   capped at max_output_bytes and the literal sentinel
   `TempleAgent.OUTPUT_TRUNCATION_SENTINEL` ("output too long: truncated") is
   appended when the limit is exceeded.

2. CONVERSATION-HISTORY compression in TempleAgent._context_compress():
   the trigger (history over the prompt budget) is computed once, then the
   configured compression algorithm (`self.compress_algorithm`, selected via
   the `--compress-alg` CLI flag) is dispatched to. The default algorithm,
   "truncate", condenses oversized tool outputs in place, then drops the
   oldest messages (from index 2 onward) until the total token estimate is
   under max_prompt_len. The system prompt (index 0) and first user
   instruction (index 1) are always preserved. More algorithms are added by
   defining `_compress_<name>` methods.

The script also tests supporting helpers (_estimate_message_tokens,
_estimate_input_tokens, _validate_messages, process_llm_response,
handle_function_call) and, unless --skip-live is given, performs live
integration tests against a real OpenAI-compatible endpoint.

Usage:
    python3 test_truncation.py \
        --api-base https://api.example.com/v1 \
        --api-key YOUR_KEY \
        --model your-model

Optional flags:
    --skip-live   skip tests that hit the network (offline unit tests always run)
    --run-loop    additionally run the full agent loop (requires network)

Exits with a non-zero status if any test fails.
"""

import argparse
import contextlib
import io
import json
import os
import queue
import re
import shlex
import shutil
import subprocess
import sys
import threading
import time

# This script lives in ./tests, so the repo root (where temple.py lives) is the
# parent directory. Insert it at the front of sys.path so `import temple` works
# regardless of the current working directory.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# Also make this tests/ directory importable so `import fake_openai` works
# regardless of how the script is invoked (directly or via a runner).
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import temple as aic
from temple import TempleAgent, TUISink
import fake_openai


class TokenUsageTracker:
    """Test-only stand-in for the TUI's live token accounting.

    Mirrors how the TUI's _apply_token_usage / _track_token accumulate the
    "Total Tokens" counter: the agent emits an estimate=True event (input-token
    guess) before each call and an estimate=False event with exact server usage
    when the call finishes; streamed output chunks count live. Only the exact
    numbers are authoritative, so estimates and streamed chunks are rolled back
    on reconcile to avoid double counting. This class is defined here (not in
    temple.py) because it is purely a test harness, not production code.
    """

    def __init__(self):
        self.context_tokens = 0
        self._pending_input_estimate = 0
        self._pending_output_estimate = 0

    def on_call_start(self, input_estimate: int) -> None:
        # Roll back stale in-flight estimates from a prior call that aborted
        # before emitting exact usage, so they aren't counted against the new
        # call's context.
        if self._pending_input_estimate or self._pending_output_estimate:
            self.context_tokens -= self._pending_input_estimate
            self.context_tokens -= self._pending_output_estimate
        self._pending_input_estimate = input_estimate
        self._pending_output_estimate = 0
        self.context_tokens += input_estimate

    def on_stream_token(self) -> None:
        self.context_tokens += 1
        self._pending_output_estimate += 1

    def on_call_finish(self, exact_input: int, exact_output: int) -> None:
        # Swap the live estimates for the exact server totals.
        self.context_tokens -= self._pending_input_estimate
        self.context_tokens -= self._pending_output_estimate
        self.context_tokens += exact_input
        self.context_tokens += exact_output
        self._pending_input_estimate = 0
        self._pending_output_estimate = 0

    def reset(self) -> None:
        self.context_tokens = 0
        self._pending_input_estimate = 0
        self._pending_output_estimate = 0


class _StubOpenAI:
    """Minimal stand-in for `openai.OpenAI`.

    The system-installed `openai` package in some environments fails to
    construct (httpx version mismatch), which breaks TempleAgent.__init__.
    Since offline tests replace the client with a fake before any API call, a
    no-op stub is sufficient here. Live tests can still be run against a real
    endpoint by overriding `aic.OpenAI` before constructing a commander.
    """

    def __init__(self, *args, **kwargs):
        pass


# Patch the module-level OpenAI reference so TempleAgent can be constructed
# without hitting the (possibly broken) real client. `make_fake_commander`
# replaces `commander.client` with the fake streaming endpoint before use.
aic.OpenAI = _StubOpenAI


class RecordingSink(TUISink):
    """A TUISink that auto-approves and records every emitted event.

    Subclassing TUISink makes TempleAgent.execute_bash_command() treat this as
    a TUI sink, so it skips stdin monitoring and can run headless. Every
    emitted event is appended to self.events as (kind, payload) tuples, and
    auto_approve answers every approval with "y", so the gate never blocks.
    """

    def __init__(self):
        super().__init__(queue.Queue(), threading.Event())
        self.auto_approve = True
        self.events = []

    def emit(self, kind, payload):
        self.events.append((kind, dict(payload)))

    def close(self):
        pass


class TestRunner:
    """Minimal pass/fail test registry with a human-readable summary."""

    def __init__(self, args):
        self.args = args
        self.results = []  # (name, passed, detail)

    def check(self, name, condition, detail=""):
        passed = bool(condition)
        self.results.append((name, passed, detail))
        status = "PASS" if passed else "FAIL"
        print(f"  [{status}] {name}" + (f"  -- {detail}" if detail and not passed else ""))
        return passed

    def make_commander(self, **overrides):
        """Build an TempleAgent wired to a fresh RecordingSink.

        Overrides let individual tests shrink max_output_bytes / max_prompt_len
        or bound the agent loop without sharing state between tests.
        """
        # The OpenAI client requires a non-empty api_key even when it never
        # connects, so offline tests substitute a placeholder when none was
        # supplied on the command line.
        api_key = self.args.api_key or "test-key"
        params = dict(
            api_base=self.args.api_base,
            model=self.args.model or "test-model",
            api_key=api_key,
            auto_approve=True,
            show_thinking=False,
            command_timeout=30,
            # Matches the production default (100000). The prompt budget is
            # max_prompt_len - max_tokens, and max_tokens defaults to 20000,
            # so this leaves 80k for the prompt. Tests that exercise
            # compression override both values explicitly.
            max_prompt_len=100000,
            max_output_bytes=10240,
            debug=False,
            sink=RecordingSink(),
            persist_history=False,
            max_steps=500,
        )
        params.update(overrides)
        return TempleAgent(**params)

    def make_fake_commander(self, script=None, **overrides):
        """Build an TempleAgent whose LLM client is a fake streaming endpoint.

        The real OpenAI client is replaced with a FakeOpenAIClient so
        call_llm_api() runs entirely offline. `script` is a list of FakeChunk
        lists (one per LLM call); if omitted, a trivial one-turn response is
        used. Returns (commander, fake_client).
        """
        c = self.make_commander(**overrides)
        fake = fake_openai.FakeOpenAIClient(script)
        c.client = fake
        # The background task-title summarizer issues its own LLM call from a
        # daemon thread and would race the agent loop for the scripted
        # responses, nondeterministically replacing the first scripted turn
        # with the fake client's default "pong". Disable it: a scripted
        # client has exactly one consumer.
        c.task_summary_enabled = False
        return c, fake

    # ------------------------------------------------------------------ #
    # 1. Output truncation (execute_bash_command)                        #
    # ------------------------------------------------------------------ #

    def test_output_truncation(self):
        c = self.make_commander(max_output_bytes=100)
        output, code = c.execute_bash_command("python3 -c \"print('a'*500 + 'z'*500)\"")
        self.check(
            "output truncation: sentinel appended",
            output.endswith(c.OUTPUT_TRUNCATION_SENTINEL),
            f"output did not end with sentinel; len={len(output)}",
        )
        head, marker, tail = (output.split("\n") + ["", "", ""])[:3]
        self.check("output truncation: keeps 30% head and 70% tail", head == "a" * 30 and tail == "z" * 69,  # 70 bytes with the newline
                   repr(output))
        path = re.search(r"is in (\S+) \.\.\.\]", marker)
        self.check("output truncation: the marker names the saved full output",
                   path and open(path.group(1)).read() == "a" * 500 + "z" * 500 + "\n", repr(marker))
        out, _ = c.execute_bash_command("seq 1 100")
        lines = out.splitlines()
        self.check("output truncation: cut at whole lines", lines[0] == "1" and lines[-2] == "100"
                   and all(ln.isdigit() for ln in lines[:-1] if not ln.startswith("[...")), repr(out))
        cmd_complete = [e for e in c.sink.events if e[0] == "CMD_COMPLETE"]
        self.check("output truncation: CMD_COMPLETE emitted", len(cmd_complete) >= 1)
        if cmd_complete:
            self.check(
                "output truncation: CMD_COMPLETE carries truncated output",
                cmd_complete[-1][1]["output"].endswith(c.OUTPUT_TRUNCATION_SENTINEL),
            )

    def test_small_output(self):
        c = self.make_commander(max_output_bytes=10240)
        output, code = c.execute_bash_command("echo hello")
        self.check(
            "small output: no sentinel",
            c.OUTPUT_TRUNCATION_SENTINEL not in output,
            repr(output),
        )
        self.check("small output: contains command result", "hello" in output, repr(output))
        self.check("small output: exit code zero", code == 0, f"exit={code}")

    # ------------------------------------------------------------------ #
    # 2. Conversation-history compression (_context_compress)            #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _build_history(system, user, tools):
        hist = [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ]
        for i, t in enumerate(tools):
            hist.append({"role": "tool", "tool_call_id": f"call_{i}", "content": t})
        return hist

    def test_history_condense(self):
        # Oversized tool outputs are condensed in place; nothing is dropped
        # because the condensed history fits under the limit. A "gpt" model is
        # used so the prompt budget equals max_prompt_len (no output-token
        # reservation); the reservation itself is covered by test_prompt_budget.
        c = self.make_commander(max_prompt_len=100, model="gpt-test",
                                compress_algorithm="truncate")
        big = "A" * 500
        c.conversation_history = self._build_history("sys", "hello", [big, big])
        c._context_compress()
        tools = [m for m in c.conversation_history if m["role"] == "tool"]
        self.check(
            "history condense: tool outputs condensed",
            all(m["content"] == "<condensed tool output>" for m in tools),
            repr(tools),
        )
        self.check(
            "history condense: system prompt preserved",
            c.conversation_history[0]["role"] == "system",
            repr(c.conversation_history[0]),
        )
        self.check(
            "history condense: first user instruction preserved",
            c.conversation_history[1]["role"] == "user",
            repr(c.conversation_history[1]),
        )
        self.check(
            "history condense: nothing dropped",
            len(c.conversation_history) == 4,
            f"len={len(c.conversation_history)}",
        )
        total = sum(c._estimate_message_tokens(m) for m in c.conversation_history)
        self.check("history condense: under limit", total <= 100, f"total={total}")

    def test_history_drop(self):
        # Even after condensing, the history is over the limit, so the oldest
        # messages (from index 2 onward) are dropped while system + first user
        # instruction survive. A "gpt" model is used so the prompt budget equals
        # max_prompt_len (no output-token reservation).
        c = self.make_commander(max_prompt_len=30, model="gpt-test",
                                compress_algorithm="truncate")
        big = "A" * 500
        c.conversation_history = self._build_history("sys", "hello", [big, big, big, big])
        original_len = len(c.conversation_history)
        c._context_compress()
        self.check(
            "history drop: system prompt preserved",
            c.conversation_history[0]["role"] == "system",
            repr(c.conversation_history[0]),
        )
        self.check(
            "history drop: first user instruction preserved",
            c.conversation_history[1]["role"] == "user",
            repr(c.conversation_history[1]),
        )
        tools = [m for m in c.conversation_history if m["role"] == "tool"]
        self.check(
            "history drop: remaining tools condensed",
            all(m["content"] == "<condensed tool output>" for m in tools),
            repr(tools),
        )
        total = sum(c._estimate_message_tokens(m) for m in c.conversation_history)
        self.check("history drop: under limit", total <= 30, f"total={total}")
        self.check(
            "history drop: oldest messages dropped",
            len(c.conversation_history) < original_len,
            f"len={len(c.conversation_history)}",
        )

    def test_history_noop(self):
        # A history already under the limit is left completely untouched.
        c = self.make_commander(max_prompt_len=1000, model="gpt-test")
        c.conversation_history = self._build_history("sys", "hello", ["small"])
        before = [dict(m) for m in c.conversation_history]
        c._context_compress()
        self.check("history no-op: unchanged when under limit", c.conversation_history == before,
                   repr(c.conversation_history))

    def test_history_truncate_leaves_headroom(self):
        # The truncate algorithm must leave ~compress_target headroom (retain
        # that fraction of the budget), not fill the full window. Truncating to
        # the FULL budget makes every following prompt exceed the limit again
        # and re-compress on each step, slowly losing more history than
        # necessary. Retaining the target fraction lets the agent run several
        # more steps before the next compression, matching the
        # context-compressor-llm algorithm.
        c = self.make_commander(max_prompt_len=100, model="gpt-test",
                                compress_algorithm="truncate")
        big = "A" * 500
        c.conversation_history = self._build_history("sys", "hello", [big, big, big, big])
        c._context_compress()
        total = sum(c._estimate_message_tokens(m) for m in c.conversation_history)
        # Retained history must fit within the compress_target fraction of the
        # budget, leaving headroom for new turns (while still preserving system
        # + first user instruction).
        target = int(100 * c.compress_target)
        self.check("truncate headroom: under target fraction of budget",
                   total <= target,
                   f"total={total} budget=100 target={target}")
        self.check("truncate headroom: system prompt preserved",
                   c.conversation_history[0]["role"] == "system",
                   repr(c.conversation_history[0]))
        self.check("truncate headroom: first user instruction preserved",
                   len(c.conversation_history) >= 2
                   and c.conversation_history[1]["role"] == "user",
                   repr(c.conversation_history))

    def test_truncate_does_not_over_truncate_tool_outputs(self):
        # Pass 1 must condense tool outputs only as many as needed to reach the
        # target fraction (oldest first), NOT every oversized output. When tool
        # outputs dominate the history, condensing them ALL collapses the
        # context far below the target (e.g. 22505 -> 1476 tokens), wasting
        # useful detail. Here the budget can absorb most of the messages, so
        # several tool outputs must keep their full content while the total
        # still lands within the target fraction of the budget.
        c = self.make_commander(max_prompt_len=1000, model="gpt-test",
                                compress_algorithm="truncate")
        hist = [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "hello"},
        ]
        for i in range(10):
            hist.append({"role": "tool", "tool_call_id": f"c{i}",
                         "content": "A" * 300})
        c.conversation_history = hist
        total = sum(c._estimate_message_tokens(m) for m in c.conversation_history)
        self.check("truncate no-over-truncate: initial over budget",
                   total > 1000, f"total={total}")
        c._context_compress()
        final = sum(c._estimate_message_tokens(m) for m in c.conversation_history)
        target = int(1000 * c.compress_target)
        self.check("truncate no-over-truncate: within target fraction of budget",
                   final <= target, f"final={final}")
        # At least one tool message must keep its full content (not condensed
        # to the placeholder) because the budget can absorb it.
        full = [m for m in c.conversation_history
                if m.get("role") == "tool" and len(m.get("content", "")) > 30]
        self.check("truncate no-over-truncate: some tool outputs kept full",
                   len(full) >= 1, f"full_tools={len(full)} final={final}")

    def test_default_algorithm_is_context_compressor_llm(self):
        # The "context-compressor-llm" algorithm is selected by default, so a
        # commander built without an explicit algorithm compresses via that
        # path; the "truncate" dispatcher also still exists as a fallback.
        c = self.make_commander(max_prompt_len=100, model="gpt-test")
        self.check("default algorithm is context-compressor-llm",
                   c.compress_algorithm == "context-compressor-llm",
                   f"algorithm={c.compress_algorithm}")
        self.check("context-compressor-llm dispatcher exists",
                   callable(getattr(c, "_compress_context_compressor_llm", None)))
        self.check("truncate dispatcher still exists",
                   callable(getattr(c, "_compress_truncate", None)))

    def test_compress_target_configurable(self):
        # The retained-headroom fraction is configurable via `compress_target`
        # (default 0.4, i.e. 40%). A commander built with a custom target must
        # retain only that fraction of the budget, not the hardcoded 0.6 used
        # previously.
        c = self.make_commander(max_prompt_len=100, model="gpt-test",
                                compress_algorithm="truncate",
                                compress_target=0.3)
        self.check("compress_target default wiring",
                   c.compress_target == 0.3, f"target={c.compress_target}")
        big = "A" * 500
        c.conversation_history = self._build_history("sys", "hello", [big, big, big, big])
        c._context_compress()
        total = sum(c._estimate_message_tokens(m) for m in c.conversation_history)
        target = int(100 * c.compress_target)
        self.check("compress_target: under custom fraction of budget",
                   total <= target,
                   f"total={total} budget=100 target={target}")

    def test_compress_target_default(self):
        # The default compress_target is 0.4 (40%), replacing the previous
        # hardcoded 0.6 (60%).
        c = self.make_commander(max_prompt_len=100, model="gpt-test")
        self.check("compress_target default is 0.4",
                   c.compress_target == 0.4, f"target={c.compress_target}")

    def test_explicit_algorithm_dispatch(self):
        # An explicit "truncate" selection is honored, and an unknown algorithm
        # falls back to the default truncate path rather than erroring.
        big = "A" * 500
        c = self.make_commander(max_prompt_len=30, model="gpt-test",
                                compress_algorithm="truncate")
        c.conversation_history = self._build_history("sys", "hello", [big, big])
        c._context_compress()
        self.check(
            "explicit truncate: under limit",
            sum(c._estimate_message_tokens(m) for m in c.conversation_history) <= 30,
            f"len={len(c.conversation_history)}",
        )
        c2 = self.make_commander(max_prompt_len=30, model="gpt-test", compress_algorithm="bogus")
        c2.conversation_history = self._build_history("sys", "hello", [big, big])
        c2._context_compress()
        self.check(
            "unknown algorithm falls back to truncate",
            sum(c2._estimate_message_tokens(m) for m in c2.conversation_history) <= 30,
            f"len={len(c2.conversation_history)}",
        )

    def test_context_compressor_llm(self):
        # The "context-compressor-llm" algorithm is dispatched to via the
        # hyphenated CLI name (mapped to _compress_context_compressor_llm) and
        # performs anchored-summary incremental compression: the oldest prefix
        # is folded into an anchored summary (a system message) while the newest
        # suffix is retained and the system prompt stays byte-identical. The
        # LLM summarizer is stubbed so the test runs fully offline.
        c = self.make_commander(max_prompt_len=60, model="gpt-test",
                                compress_algorithm="context-compressor-llm")
        big = "A" * 500
        c.conversation_history = self._build_history("sys", "hello", [big, big, big])
        # Stub the LLM summarizer so no network call happens.
        c._llm_summarize = lambda messages, previous_summary: "[anchored summary]"
        c._context_compress()
        total = sum(c._estimate_message_tokens(m) for m in c.conversation_history)
        self.check("context-compressor-llm: under limit", total <= 60, f"total={total}")
        self.check("context-compressor-llm: system prompt preserved",
                   c.conversation_history[0]["role"] == "system",
                   repr(c.conversation_history[0]))
        # The FIRST user instruction (the original task) must survive
        # compression verbatim at index 1, just like the truncate algorithm,
        # so the LLM never forgets what it was initially asked to do.
        self.check("context-compressor-llm: first user instruction preserved",
                   len(c.conversation_history) >= 2
                   and c.conversation_history[1].get("role") == "user"
                   and c.conversation_history[1].get("content") == "hello",
                   repr(c.conversation_history))
        self.check("context-compressor-llm: anchored summary folded in",
                   "[Prior conversation summary]" in c.conversation_history[0]["content"],
                   repr(c.conversation_history[0]))
        self.check("context-compressor-llm: no mid-list system message",
                   not any(m["role"] == "system" for m in c.conversation_history[1:]),
                   repr(c.conversation_history))

    def _eocc(self, answer, window=16000, **overrides):
        """An agent with eocc and a fake model: *answer*(n, params) gives the chunks of its n-th call (from 0), or an
        exception. A call that asks for a recap is counted apart, and *answer* gets "recap 0", "recap 1"..."""
        import types
        calls, counts = [], {"step": 0, "recap": 0}

        class Model:
            def __init__(self):
                self.chat = types.SimpleNamespace(completions=self)

            def create(self, **params):
                recap = str(params["messages"][-1]["content"]).startswith("Stop work. Write only a concise handoff recap")
                kind = "recap" if recap else "step"
                calls.append((kind, {**params, "messages": [dict(m) for m in params["messages"]]}))
                counts[kind] += 1
                out = answer(f"recap {counts['recap'] - 1}" if recap else counts["step"] - 1, params)
                if isinstance(out, Exception):
                    raise out
                for chunk in out:
                    if chunk.usage:  # a server that counts as the agent estimates
                        chunk.usage.prompt_tokens = (c._estimate_input_tokens(params["messages"])
                                                     + c._schema_tokens(params.get("tools")))
                return iter(out)
        c = self.make_commander(**{"max_prompt_len": window, "compress_algorithm": "eocc", "max_steps": 40, **overrides})
        c.client, c.task_summary_enabled = Model(), False
        return c, calls

    _RECAP_TEXT = "1. Objective - find the numbers.\n2. Progress and facts - {}\n6. Remaining plan - read on. " + "x" * 200

    def test_eocc(self):
        """--compress-alg eocc: at 75% of the window the model writes a recap in the running conversation (the same
        prompt so far, tools and settings, for the prompt cache) and goes on in a fresh one with it."""
        for window, cap in ((48000, 12000), (32000, 8000), (24000, 6000), (16000, 4000), (100000, 20000)):
            c = self.make_commander(max_prompt_len=window, compress_algorithm="eocc")
            gpt = self.make_commander(max_prompt_len=window, compress_algorithm="eocc", model="gpt-test")
            if (c._prompt_budget(), gpt._prompt_budget(), c._reply_cap()) != (window * 3 // 4, window * 3 // 4, cap):
                break
        self.check("eocc: it compacts at 75% of the window, whose rest is for a reply",
                   window == 100000 and c._prompt_budget() == 75000, repr((window, c._prompt_budget(), c._reply_cap())))
        c = self.make_commander(max_prompt_len=32000)
        self.check("eocc: the other algorithms' budget and reply cap are as before",
                   (c._prompt_budget(), c._reply_cap()) == (16000, 16000), repr((c._prompt_budget(), c._reply_cap())))
        self.check("eocc: --compress-alg takes the name in any case",
                   aic.build_parser().parse_args(["--compress-alg", "EoCC"]).compress_alg == "eocc")

        def answer(n, params):
            if isinstance(n, str):
                return [fake_openai.content_chunk(self._RECAP_TEXT.format(f"fact of {n}")), fake_openai.usage_chunk(1, 1)]
            if n == 24:
                return self._call("task_complete", {"summary": "all read"})
            if n == 3:
                c.inject_suggestion("use metric units")
            return self._call("execute_bash", {"command": f"echo number {n}; printf 'x%.0s' $(seq 3000)"}, id=f"c{n}")
        c, calls = self._eocc(answer)
        status = c.run("Read the numbers\nand add them.")
        kinds = [kind for kind, _ in calls]
        at = [i for i, kind in enumerate(kinds) if kind == "recap"]
        self.check("eocc: a run goes on over several compactions", status == "complete" and len(at) >= 2,
                   repr((status, kinds)))
        ask, before, after = calls[at[0]][1], calls[at[0] - 1][1], calls[at[0] + 1][1]
        self.check("eocc: the recap is asked for at the end of the running conversation, as its next call",
                   ask["messages"][:len(before["messages"])] == before["messages"]
                   and [m["role"] for m in ask["messages"][len(before["messages"]):]] == ["assistant", "tool", "user"]
                   and {key for key in {*ask, *before} if ask.get(key) != before.get(key)} == {"messages", "max_tokens"},
                   repr([m["role"] for m in ask["messages"]]))  # (or the server's prompt cache could not serve it)
        self.check("eocc: the recap has a bound, and its call stays within the window",
                   "at most about 400 words" in ask["messages"][-1]["content"] and ask["max_tokens"] <= 4000
                   and c._estimate_input_tokens(ask["messages"]) + c._schema_tokens(ask["tools"]) + ask["max_tokens"]
                   <= 16000, repr(ask["max_tokens"]))
        fresh = after["messages"]
        self.check("eocc: the fresh conversation is the system prompt, the task and the recap",
                   fresh[:2] == before["messages"][:2] and fresh[1]["content"] == "Read the numbers\nand add them."
                   and fresh[2]["content"].startswith(aic._RECAP) and "fact of recap 0" in fresh[2]["content"]
                   and [m["role"] for m in fresh] == ["system", "user", "user"], repr([m["role"] for m in fresh]))
        second, then = calls[at[1]][1]["messages"], calls[at[1] + 1][1]["messages"]
        self.check("eocc: the next recap is made of the last one and what followed, and replaces it",
                   "fact of recap 0" in second[2]["content"] and len(second) > 5 and "fact of recap 1" in str(then)
                   and "fact of recap 0" not in str(then) and str(then).count(aic._RECAP) == 1, repr(then)[:600])
        self.check("eocc: the steps are the model's own, a recap is none", c.step_count == 25, repr(c.step_count))

    def test_eocc_keeps(self):
        """What a compaction with eocc carries over: the first message and the current request word for word, the
        messages the model has not answered, the task list; not another algorithm's summary, nor old outputs."""
        def big(n):
            return "\n".join(f"line {n}.{i} " + "y" * 60 for i in range(90))

        def recap(n, params):
            return [fake_openai.content_chunk(self._RECAP_TEXT.format("all of it")), fake_openai.usage_chunk(1, 1)]
        c, calls = self._eocc(recap, window=32000)
        c._current_request = {"role": "user", "content": "second request"}
        call = {"id": "a1", "type": "function", "function": {"name": "execute_bash", "arguments": "{}"}}
        c.conversation_history = [
            {"role": "system", "content": "SYSTEM" + aic._SUMMARY_MARKER + "an older summary"},
            {"role": "user", "content": "first request"}, {"role": "assistant", "content": "done"}, c._current_request,
            *(m for n in range(12) for m in ({"role": "assistant", "content": "", "tool_calls": [{**call, "id": f"a{n}"}]},
                                            {"role": "tool", "tool_call_id": f"a{n}", "content": big(n)})),
            {"role": "user", "content": "[Suggestion from user] in metric units"},
            {"role": "user", "content": "[Subagents at work]\n- one"}]
        c.todos = [{"text": "read", "status": "done"}]
        before = json.dumps(c.conversation_history)
        self.check("eocc: compacts when over the threshold", c._context_compress() is True and len(calls) == 1)
        c._compaction_note()
        texts = [aic._content_text(m["content"]) for m in c.conversation_history]
        self.check("eocc: both requests, the recap, the unanswered message, the task list",
                   texts[:3] == ["SYSTEM", "first request", "second request"] and texts[3].startswith(aic._RECAP)
                   and texts[4] == "[Suggestion from user] in metric units" and len(texts) == 6
                   and texts[5].startswith("[CONTEXT COMPACTED]") and "read" in texts[5], repr(texts)[:700])
        asked = calls[0][1]["messages"]
        self.check("eocc: the recap's author sees the older summary and all outputs in full",
                   "an older summary" in asked[0]["content"] and all(big(n) in str(m["content"]) for n, m in enumerate(
                       m for m in asked if m["role"] == "tool"))
                   and "the user's first message, their current request (word for word)" in asked[-1]["content"])
        steps = len(calls)
        self.check("eocc: right after a compaction there is nothing to recap",
                   c._compress_eocc(20_000, 21_000) is False and len(calls) == steps and len(c.conversation_history) == 6)

        # No room for the turn (outputs that came all at once): the oldest are cut, for the recap's call only
        full = json.loads(before) + [
            {"role": "assistant", "content": "", "tool_calls": [{**call, "id": f"b{n}"} for n in range(5)]},
            *({"role": "tool", "tool_call_id": f"b{n}", "content": big(f"b{n}")} for n in range(5))]
        c, calls = self._eocc(recap, window=32000)
        aic._CONTEXT_WINDOWS[(c.base_url, c.model)] = 150_000
        try:
            c.conversation_history = json.loads(json.dumps(full))
            c._context_compress()
        finally:
            del aic._CONTEXT_WINDOWS[(c.base_url, c.model)]
        self.check("eocc: a server with a larger window gets the conversation as it is (the prompt cache has it)",
                   calls[0][1]["messages"][:-1] == c._validate_messages(full) and calls[0][1]["max_tokens"] == 8000,
                   repr((len(calls[0][1]["messages"]), len(full), calls[0][1]["max_tokens"])))
        c, calls = self._eocc(recap, window=32000)
        c.conversation_history = full
        c._context_compress()
        tools = [m["content"] for m in calls[0][1]["messages"] if m["role"] == "tool"]
        self.check("eocc: when the outputs leave no room for the recap, the oldest are cut for its call",
                   "characters cut: the context is full" in tools[0] and tools[-1] == big("b4")
                   and c._estimate_input_tokens(calls[0][1]["messages"]) + calls[0][1]["max_tokens"] <= 32000
                   and "in metric units" not in str(c.conversation_history[-1]), repr([len(t) for t in tools]))

        # Stopped while the model writes it
        c, calls = self._eocc(lambda n, params: (c.stop_event.set(), recap(n, params))[1], window=32000)
        c.conversation_history = json.loads(before)
        self.check("eocc: a stop during the recap leaves the conversation as it was",
                   c._context_compress() is None and json.dumps(c.conversation_history) == before)

    def test_eocc_fallbacks(self):
        """A recap that is of no use (a tool call, cut off, refused) is asked for again without tools and thinking;
        then the default algorithm compresses. A prompt the server refused is cut for the recap's call."""
        class Refused(Exception):
            status_code = 400
        good = [fake_openai.content_chunk(self._RECAP_TEXT.format("fine")), fake_openai.usage_chunk(1, 1)]
        cut = [fake_openai.content_chunk(self._RECAP_TEXT.format("cut")), fake_openai.usage_chunk(1, 1)]
        cut[0].choices[0].finish_reason = "length"
        bad = {"a tool call": self._call("execute_bash", {"command": "ls"}),
               "a tool call as text": [fake_openai.content_chunk("I go on.\n<tool_call>\n<function=execute_bash>\n"
                                                                 + "<parameter=command>ls</parameter>" * 20)],
               "a few words": [fake_openai.content_chunk("Sure.")], "a recap that was cut off": cut,
               "a refusal": Refused("the last message is not supported")}

        def history(c):
            c.conversation_history = [{"role": "system", "content": "SYSTEM"}, {"role": "user", "content": "task"}]
            for n in range(8):
                c.conversation_history += [
                    {"role": "assistant", "content": f"step {n}", "tool_calls": [
                        {"id": f"a{n}", "type": "function", "function": {"name": "execute_bash", "arguments": "{}"}}]},
                    {"role": "tool", "tool_call_id": f"a{n}", "content": f"output {n} " + "z" * 5000}]
        failed = []
        for what, reply in bad.items():
            c, calls = self._eocc(lambda n, params: reply if n == "recap 0" else good)
            history(c)
            c._context_compress()
            again = calls[1][1] if len(calls) == 2 else {}
            if not ("fine" in str(c.conversation_history) and "tools" not in again and "tool_choice" not in again
                    and again.get("extra_body", {}).get("chat_template_kwargs", {}).get("enable_thinking") is False):
                failed.append((what, len(calls), str(c.conversation_history)[:300]))
        self.check("eocc: a recap of no use is asked for again without tools and thinking", not failed, repr(failed))
        summary = [fake_openai.content_chunk("<summary>an anchored summary</summary>"), fake_openai.usage_chunk(1, 1)]
        c, calls = self._eocc(lambda n, params: bad["a few words"] if isinstance(n, str) else summary)
        history(c)
        c._context_compress()
        self.check("eocc: after two of them the default algorithm compresses",
                   [kind for kind, _ in calls] == ["recap", "recap", "step"]
                   and aic._SUMMARY_MARKER + "an anchored summary" in c.conversation_history[0]["content"]
                   and "output 7" in str(c.conversation_history[-1]), repr([kind for kind, _ in calls]))
        thought = [fake_openai.content_chunk("<think>I should " + "think " * 50 + "</think>\n"
                                             + self._RECAP_TEXT.format("after thinking"))]
        c, calls = self._eocc(lambda n, params: thought)
        history(c)
        c._context_compress()
        self.check("eocc: thinking that came as text is not part of the recap",
                   "after thinking" in str(c.conversation_history) and "I should" not in str(c.conversation_history))

        # The server refuses a prompt that the estimate let through
        def answer(n, params):
            if n == 0:
                return Refused("This model's maximum context length is 8192 tokens")
            return good if isinstance(n, str) else self._done()
        c, calls = self._eocc(answer, window=100000)
        c.persist_history = True
        history(c)
        status = c.run("go on")
        self.check("eocc: a refused prompt is compacted from a shorter copy, and the run goes on",
                   status == "complete" and [kind for kind, _ in calls] == ["step", "recap", "step"]
                   and c._estimate_input_tokens(calls[1][1]["messages"]) < 0.9 * c._estimate_input_tokens(calls[0][1]["messages"])
                   and "fine" in str(calls[2][1]["messages"]), repr((status, [kind for kind, _ in calls])))

    def test_eocc_tui(self):
        """In the TUI a restored conversation shows the recap as a fold, not as something the user typed (nor the
        program's note about what it kept); F1 says when eocc compacts."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("eocc tui: skipped (textual missing)", True)
            return
        import asyncio

        async def scenario():
            r = {}
            app = aic.CommanderApp(self._tui_args(compress_alg="eocc", max_prompt_len=48000), aic.PromptHistory(None))
            async with app.run_test(size=(100, 40)) as pilot:
                await pilot.pause(0.2)
                tab, log = app.tab, app.agent_log
                tab.agent.conversation_history = [
                    {"role": "system", "content": "SYSTEM"}, {"role": "user", "content": "count the stations"},
                    {"role": "user", "content": f"{aic._RECAP} The context was full.\n\n1. Objective - count them."},
                    {"role": "user", "content": "[CONTEXT COMPACTED] What the program knows of this work:\n- a.txt"},
                    {"role": "assistant", "content": "There are three."}]
                log.clear()
                tab.render_history()
                await pilot.pause(0.1)
                lines = log._lines
                at = next((i for i, line in enumerate(lines) if line.plain.startswith(
                    "▸ The context was compacted here: the agent's recap of its work")), None)
                shown = {lines[row[0]].plain for row in log._rows}
                r["a restored session shows the recap as a fold, closed"] = (
                    at is not None and lines[at + 1].plain == "1. Objective - count them." and lines[at].folded is True
                    and "1. Objective - count them." not in shown)
                r["not as the user's words, nor the program's note"] = (
                    [line.plain for line in lines if line.rule].count("You") == 1
                    and "The context was full" not in log.plain_text and "[CONTEXT COMPACTED]" not in log.plain_text
                    and "There are three." in log.plain_text)
                await pilot.press("f1")
                await pilot.pause(0.3)
                r["F1 says when it compacts"] = dict(app.screen._session())["Context"] == (
                    "48000 tokens · eocc compression at 36000")
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"eocc tui: {name}", ok)

    def test_prompt_budget_reserves_output(self):
        # For non-"gpt" models the prompt must stay under
        # max_prompt_len - max_tokens so the completion fits in the window.
        c = self.make_commander(max_prompt_len=1000, model="test-model")
        c.max_tokens = 400
        self.check("budget: non-gpt reserves output",
                   c._prompt_budget() == 600,
                   f"budget={c._prompt_budget()}")
        gpt = self.make_commander(max_prompt_len=1000, model="gpt-test")
        self.check("budget: gpt uses full window",
                   gpt._prompt_budget() == 1000,
                   f"budget={gpt._prompt_budget()}")

    def test_history_truncate_respects_output_reservation(self):
        # A non-"gpt" model with a tiny max_tokens leaves room for output, so a
        # history that fits the full window but not the window minus the output
        # reservation still gets truncated down to the reserved budget.
        c = self.make_commander(max_prompt_len=100, model="test-model",
                                compress_algorithm="truncate")
        c.max_tokens = 40  # budget = 60
        big = "A" * 500
        c.conversation_history = self._build_history("sys", "hello", [big, big, big])
        c._context_compress()
        total = sum(c._estimate_message_tokens(m) for m in c.conversation_history)
        self.check("reservation: truncated to reserved budget",
                   total <= c._prompt_budget(),
                   f"total={total} budget={c._prompt_budget()}")
        self.check("reservation: system prompt preserved",
                   c.conversation_history[0]["role"] == "system",
                   repr(c.conversation_history[0]))
        self.check("reservation: first user instruction preserved",
                   c.conversation_history[1]["role"] == "user",
                   repr(c.conversation_history[1]))

    # ------------------------------------------------------------------ #
    # 3. Supporting helpers                                              #
    # ------------------------------------------------------------------ #

    def test_estimate_tokens(self):
        c = self.make_commander()
        est = c._estimate_message_tokens({"role": "user", "content": "hello world this is a test"})
        self.check("estimate tokens: string message", est >= 4, f"est={est}")
        est_list = c._estimate_message_tokens(
            {"role": "user", "content": [{"type": "text", "text": "abc"}]}
        )
        self.check("estimate tokens: list content", est_list >= 4, f"est={est_list}")
        total = c._estimate_input_tokens([
            {"role": "user", "content": "x" * 100},
            {"role": "assistant", "content": "y" * 100},
        ])
        self.check("estimate input tokens: sums", total > 0, f"total={total}")

    def test_validate_messages(self):
        c = self.make_commander()
        msgs = [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": None},              # None -> ""
            {"role": "bogus", "content": "x"},              # invalid role dropped
            {"role": "tool", "content": "no id"},           # tool without id dropped
            {"role": "function", "content": "x"},           # function without name dropped
            {"role": "assistant", "content": "a1", "tool_calls": [{"id": "c1"}]},
            {"role": "assistant", "content": "a2", "tool_calls": [{"id": "c2"}]},  # consecutive
            {"role": "tool", "tool_call_id": "c2", "content": "result"},  # answers c2
            {"role": "user", "content": "go on"},           # keep the prompt non-terminal
        ]
        out = c._validate_messages(msgs)
        self.check("validate: None content replaced", out[1]["content"] == "", repr(out))
        self.check(
            "validate: invalid roles dropped",
            all(m["role"] in ("system", "user", "assistant", "tool", "function", "developer") for m in out),
            repr(out),
        )
        self.check("validate: tool without id dropped",
                   all(m.get("tool_call_id") for m in out if m["role"] == "tool"), repr(out))
        self.check("validate: function without name dropped", all(m["role"] != "function" for m in out), repr(out))
        # The consecutive-assistant collapse only fires for a trailing pair;
        # here a tool result follows, so both assistants survive, each with
        # its pairing state intact: a1's unanswered call was stripped by the
        # pairing sanitizer, a2's answered call kept.
        assistants = [m for m in out if m["role"] == "assistant"]
        self.check("validate: unanswered tool_calls stripped",
                   all(not m.get("tool_calls") for m in assistants if m["content"] == "a1"), repr(out))
        self.check("validate: answered tool_calls kept",
                   any(m.get("tool_calls") == [{"id": "c2"}] for m in assistants), repr(out))
        self.check("validate: answered tool result kept",
                   any(m.get("role") == "tool" and m.get("tool_call_id") == "c2" for m in out), repr(out))
        # A trailing consecutive pair IS collapsed: the older assistant goes.
        # The survivor is text-only, so the prompt would end on a plain
        # assistant turn -- the terminal state, reported as an empty list.
        msgs2 = [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "u"},
            {"role": "assistant", "content": "old"},
            {"role": "assistant", "content": "new"},
        ]
        out2 = c._validate_messages(msgs2)
        self.check("validate: trailing consecutive assistant collapsed",
                   out2 == [], repr(out2))
        # Same shape but ending on an answered tool result: the collapse does
        # not fire (it only applies to a trailing pair), and the intact
        # assistant/tool pair must survive untouched.
        msgs3 = [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "u"},
            {"role": "assistant", "content": "old"},
            {"role": "assistant", "content": "new", "tool_calls": [{"id": "c9"}]},
            {"role": "tool", "tool_call_id": "c9", "content": "result"},
        ]
        out3 = c._validate_messages(msgs3)
        self.check("validate: answered pair kept before tool result",
                   any(m.get("role") == "tool" and m.get("tool_call_id") == "c9" for m in out3), repr(out3))
        self.check("validate: answered tool_calls kept",
                   any(m.get("tool_calls") == [{"id": "c9"}] for m in out3), repr(out3))

    def test_sanitize_tool_pairing(self):
        c = self.make_commander()
        # Orphan tool result (assistant evicted by compression) is dropped.
        msgs = [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "hi"},
            {"role": "tool", "tool_call_id": "call_1", "content": "orphan"},
            {"role": "user", "content": "go on"},
        ]
        out = c._sanitize_tool_pairing(msgs)
        self.check("pairing: orphan tool dropped", all(m["role"] != "tool" for m in out), repr(out))
        # Intact pair survives untouched.
        msgs = [
            {"role": "assistant", "content": None,
             "tool_calls": [{"id": "call_2", "type": "function",
                             "function": {"name": "execute_bash", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "call_2", "content": "result"},
        ]
        out = c._sanitize_tool_pairing(msgs)
        self.check("pairing: intact pair kept",
                   [m["role"] for m in out] == ["assistant", "tool"], repr(out))
        # Assistant whose result was lost gets tool_calls stripped.
        msgs = [
            {"role": "assistant", "content": "doing stuff",
             "tool_calls": [{"id": "call_3", "type": "function",
                             "function": {"name": "execute_bash", "arguments": "{}"}}]},
        ]
        out = c._sanitize_tool_pairing(msgs)
        self.check("pairing: unanswered tool_calls stripped",
                   all(not m.get("tool_calls") for m in out), repr(out))
        # Input list is not mutated.
        snapshot = [dict(m) for m in msgs]
        c._sanitize_tool_pairing(msgs)
        self.check("pairing: input not mutated", msgs == snapshot, repr(msgs))

    def test_validate_terminal(self):
        c = self.make_commander()
        msgs = [
            {"role": "system", "content": "s"},
            {"role": "user", "content": "u"},
            {"role": "assistant", "content": "done"},
        ]
        out = c._validate_messages(msgs)
        self.check("validate: terminal assistant returns empty", out == [], repr(out))

    def test_process_response(self):
        c = self.make_commander()
        resp = {"choices": [{"message": {
            "role": "assistant",
            "content": "hello",
            "tool_calls": [{"id": "c1", "type": "function",
                            "function": {"name": "execute_bash", "arguments": '{"command": "ls"}'}}],
            "reasoning_content": "thinking here",
        }}]}
        content, tcs, first_id, thinking, malformed = c.process_llm_response(resp)
        self.check("process response: content extracted", content == "hello", repr(content))
        self.check("process response: tool call parsed", len(tcs) == 1, repr(tcs))
        self.check("process response: command extracted", tcs[0]["command"] == "ls", repr(tcs))
        self.check("process response: first tool id", first_id == "c1", repr(first_id))
        self.check("process response: thinking extracted", thinking == "thinking here", repr(thinking))
        self.check("process response: no malformed", malformed == [], repr(malformed))

    def test_process_response_malformed(self):
        c = self.make_commander()
        resp = {"choices": [{"message": {
            "role": "assistant",
            "content": None,
            "tool_calls": [{"id": "c1", "type": "function",
                            "function": {"name": "execute_bash", "arguments": "{bad json"}}],
        }}]}
        content, tcs, first_id, thinking, malformed = c.process_llm_response(resp)
        self.check("process response malformed: flagged", len(malformed) == 1, repr(malformed))
        self.check("process response malformed: parse error set", bool(malformed[0]["parse_error"]),
                   repr(malformed))
        self.check("process response malformed: no valid tool calls", tcs == [], repr(tcs))
        self.check("process response malformed: empty content", content == "", repr(content))

    def test_handle_function_call(self):
        c = self.make_commander()
        r1 = c.handle_function_call({"name": "x", "arguments": ""})
        self.check("handle function call: no args", "No arguments" in r1, repr(r1))
        r2 = c.handle_function_call({"name": "x", "arguments": "{bad"})
        self.check("handle function call: bad json", "could not be parsed" in r2, repr(r2))
        r3 = c.handle_function_call({"name": "foo", "arguments": "{}"})
        self.check("handle function call: unknown function", "Unknown function: foo" in r3, repr(r3))

    # ------------------------------------------------------------------ #
    # 4. Context counter / token usage accounting                        #
    # ------------------------------------------------------------------ #

    def test_token_tracker_reconcile(self):
        # A complete call: estimate=True for input, streamed output tokens,
        # then exact usage. The cumulative context must equal the exact totals
        # with nothing double counted.
        tr = TokenUsageTracker()
        tr.on_call_start(100)          # live input estimate
        tr.on_stream_token()           # 1 output chunk
        tr.on_stream_token()           # another output chunk
        self.check("tracker: live estimate during call",
                   tr.context_tokens == 102, f"ctx={tr.context_tokens}")
        tr.on_call_finish(95, 3)       # exact server totals
        self.check("tracker: reconciled to exact totals",
                   tr.context_tokens == 98, f"ctx={tr.context_tokens}")
        self.check("tracker: pending input rolled back",
                   tr._pending_input_estimate == 0,
                   f"pending={tr._pending_input_estimate}")
        self.check("tracker: pending output rolled back",
                   tr._pending_output_estimate == 0,
                   f"pending={tr._pending_output_estimate}")

    def test_token_tracker_aborted_call(self):
        # If a call is aborted before emitting exact usage, starting the next
        # call rolls back the stale in-flight estimates so they aren't counted
        # against the new call's context.
        tr = TokenUsageTracker()
        tr.on_call_start(100)
        tr.on_stream_token()
        tr.on_stream_token()
        # Aborted: no on_call_finish. A new call starts with a fresh estimate.
        tr.on_call_start(50)
        self.check("tracker: stale estimates rolled back on new call",
                   tr.context_tokens == 50, f"ctx={tr.context_tokens}")
        tr.on_call_finish(48, 2)
        self.check("tracker: final exact after aborted call",
                   tr.context_tokens == 50, f"ctx={tr.context_tokens}")

    def test_token_tracker_reset(self):
        tr = TokenUsageTracker()
        tr.on_call_start(100)
        tr.on_stream_token()
        tr.reset()
        self.check("tracker: reset clears context", tr.context_tokens == 0,
                   f"ctx={tr.context_tokens}")
        self.check("tracker: reset clears pending input",
                   tr._pending_input_estimate == 0,
                   f"pending={tr._pending_input_estimate}")
        self.check("tracker: reset clears pending output",
                   tr._pending_output_estimate == 0,
                   f"pending={tr._pending_output_estimate}")

    def test_call_llm_api_emits_estimate_then_exact(self):
        # call_llm_api must emit a TOKEN_USAGE estimate=True event before the
        # call and an estimate=False event with exact numbers afterwards. The
        # RecordingSink captures every event, so we can assert the sequence.
        script = [
            [
                fake_openai.content_chunk("pong"),
                fake_openai.usage_chunk(prompt_tokens=12, completion_tokens=1),
            ]
        ]
        c, fake = self.make_fake_commander(script)
        msgs = [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "hello"},
        ]
        resp = c.call_llm_api(msgs, use_tools=False)
        usage_events = [e for e in c.sink.events if e[0] == "TOKEN_USAGE"]
        self.check("context: two TOKEN_USAGE events emitted", len(usage_events) == 2,
                   f"count={len(usage_events)}")
        if len(usage_events) == 2:
            self.check("context: first event is estimate",
                       usage_events[0][1].get("estimate") is True,
                       repr(usage_events[0][1]))
            self.check("context: second event is exact",
                       usage_events[1][1].get("estimate") is False,
                       repr(usage_events[1][1]))
            self.check("context: exact input matches server",
                       usage_events[1][1].get("input_tokens") == 12,
                       repr(usage_events[1][1]))
            self.check("context: exact output matches server",
                       usage_events[1][1].get("output_tokens") == 1,
                       repr(usage_events[1][1]))
        # The fake client must have received the exact messages we passed.
        self.check("context: fake client got messages",
                   fake.last_messages == msgs, repr(fake.last_messages))
        self.check("context: response content extracted",
                   resp["choices"][0]["message"]["content"] == "pong",
                   repr(resp))

    def test_call_llm_api_streams_thinking_and_tool_calls(self):
        # Verify the streaming parser handles reasoning chunks and incremental
        # tool-call deltas, assembling the final tool call arguments.
        script = [
            [
                fake_openai.thinking_chunk("thinking..."),
                fake_openai.tool_call_chunk(0, id="call_1", name="execute_bash",
                                            arguments='{"command": "ls"}'),
                fake_openai.usage_chunk(prompt_tokens=5, completion_tokens=3),
            ]
        ]
        c, fake = self.make_fake_commander(script, show_thinking=True)
        msgs = [{"role": "user", "content": "hi"}]
        resp = c.call_llm_api(msgs)
        msg = resp["choices"][0]["message"]
        self.check("context: reasoning collected",
                   msg.get("reasoning_content") == "thinking...",
                   repr(msg.get("reasoning_content")))
        tcs = msg.get("tool_calls") or []
        self.check("context: tool call parsed", len(tcs) == 1, repr(tcs))
        if tcs:
            self.check("context: tool call id kept", tcs[0]["id"] == "call_1", repr(tcs[0]))
            fn = tcs[0]["function"]
            self.check("context: tool call name kept", fn["name"] == "execute_bash", repr(fn))
            self.check("context: tool call args kept",
                       fn["arguments"] == '{"command": "ls"}', repr(fn))

    def test_context_counter_after_full_loop(self):
        # Run a short agent loop against the fake endpoint and assert the
        # cumulative context counter equals the exact token totals across all
        # calls (no double counting from the live estimates).
        # Each call: content then exact usage. The first call returns plain
        # content (no completion marker), so the loop continues; the second call
        # returns the completion marker to end the loop.
        marker = TempleAgent.COMPLETION_MARKER
        script = [
            [
                fake_openai.content_chunk("pong"),
                fake_openai.usage_chunk(prompt_tokens=12, completion_tokens=1),
            ],
            [
                fake_openai.content_chunk(f"done {marker}"),
                fake_openai.usage_chunk(prompt_tokens=14, completion_tokens=2),
            ],
        ]
        c, fake = self.make_fake_commander(script, max_steps=3)
        c.run("do something")
        # The agent emitted TOKEN_USAGE (estimate then exact) and LLM_STREAM
        # (output chunk) events to the sink. Replay them through a fresh
        # TokenUsageTracker exactly as the TUI's _apply_token_usage / _track_token
        # would, and assert the cumulative context equals the exact totals with
        # no double counting from the live estimates.
        tracker = TokenUsageTracker()
        for kind, payload in c.sink.events:
            if kind == "TOKEN_USAGE":
                if payload.get("estimate"):
                    tracker.on_call_start(payload.get("input_tokens", 0) or 0)
                else:
                    tracker.on_call_finish(payload.get("input_tokens", 0) or 0,
                                           payload.get("output_tokens", 0) or 0)
            elif kind == "LLM_STREAM":
                tracker.on_stream_token()
        expected = 12 + 1 + 14 + 2
        self.check("context: cumulative equals exact totals",
                   tracker.context_tokens == expected,
                   f"ctx={tracker.context_tokens} expected={expected}")
        self.check("context: pending estimates cleared",
                   tracker._pending_input_estimate == 0 and
                   tracker._pending_output_estimate == 0,
                   f"pending_in={tracker._pending_input_estimate} "
                   f"pending_out={tracker._pending_output_estimate}")
        self.check("context: two LLM calls made", len(fake.calls) == 2,
                   f"calls={len(fake.calls)}")

    @staticmethod
    def _tabs_kit(tmp):
        """What the tests with tabs share, for an app whose sessions are in *tmp*."""
        base = os.path.join(tmp, ".aicsession")

        def make_args(**settings):
            session_file, number = aic.acquire_session_file(base)
            return argparse.Namespace(**{**dict(
                api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=False,
                no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
                debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
                request=[], session=base, session_file=session_file, instance_number=number,
                session_msg="[SESSION] test", sandbox_enabled=False, sandbox_msg="[SANDBOX] off",
                sandbox_write_dir=os.getcwd(), loop="", max_iterations=10, verify="", confirm_reads=True), **settings})

        def release_all():  # what the process exit does to the locks
            for path in [p for p in aic._SESSION_LOCK_FDS if p.startswith(tmp)]:
                aic.release_session_lock(path)

        def answer(text):
            return [fake_openai.content_chunk(text + " TASKCOMPLETE"), fake_openai.usage_chunk(10, 3)]

        def command(cid, cmd):
            return [fake_openai.tool_call_chunk(0, id=cid, name="execute_bash",
                                                arguments=json.dumps({"command": cmd})),
                    fake_openai.usage_chunk(10, 3)]

        def fake(tab, script):
            tab.agent.client = fake_openai.FakeOpenAIClient(script)
            tab.agent.task_summary_enabled = False

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        def bar(app):
            widget = app.query_one("#agent-tabs")
            return widget.build(widget.size.width or 80).plain
        return make_args, release_all, answer, command, fake, until, bar, base

    def test_tui_tabs(self):
        """Agent tabs: independent agents, panes, approvals and session files per
        tab; background runs; closing a tab."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tabs: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        tmp = tempfile.mkdtemp()
        make_args, release_all, answer, command, fake, until, bar, base = self._tabs_kit(tmp)

        async def first_run():
            app = aic.CommanderApp(make_args(), aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(140, 36)) as pilot:
                await pilot.pause(0.2)
                tab1 = app.tab
                r["one tab at start"] = len(app.tabs) == 1 and tab1.session_file == base
                fake(tab1, [answer("first-answer")])
                await pilot.press(*"hi", "enter")
                await until(pilot, lambda: not tab1.busy())
                await pilot.press("ctrl+t")
                await until(pilot, lambda: len(app.tabs) == 2)
                await pilot.pause(0.1)
                tab2 = app.tab
                r["ctrl+t opens and selects a tab"] = tab2 is not tab1 and tab2.agent is not tab1.agent
                r["new tab: own session file and lock"] = (tab2.session_file == base + "2"
                                                          and tab2.session_file in aic._SESSION_LOCK_FDS)
                r["new tab: own panes"] = (tab2.agent_log.display and not tab1.agent_log.display
                                           and "first-answer" not in tab2.agent_log.plain_text)
                fake(tab2, [command("c1", "echo tab2-output"), answer("second-done")])
                await pilot.press(*"run it", "enter")
                r["approval shown for the current tab"] = await until(
                    pilot, lambda: type(app.screen).__name__ == "ApprovalScreen")
                await pilot.press("ctrl+g")
                r["ctrl+g opens the tab switcher"] = await until(
                    pilot, lambda: type(app.screen).__name__ == "TabSwitcher", 3)
                await pilot.press("1")
                await pilot.pause(0.2)
                r["ctrl+g 1 switches back, approval stays pending"] = (
                    app.tab is tab1 and type(app.screen).__name__ not in ("ApprovalScreen", "TabSwitcher")
                    and tab2.pending_approval == "echo tab2-output" and "◆" in bar(app))
                await pilot.press("ctrl+g", "down", "enter")
                r["the pending approval returns with its tab"] = await until(
                    pilot, lambda: type(app.screen).__name__ == "ApprovalScreen" and app.tab is tab2)
                await pilot.press("ctrl+g", "1")  # select tab 1 from a switcher opened over the dialog
                await pilot.pause(0.3)
                r["switching from over the dialog leaves no stale dialog"] = (
                    app.tab is tab1 and len(app.screen_stack) == 1 and tab2.pending_approval is not None)
                await pilot.press("ctrl+g", "2")
                await until(pilot, lambda: type(app.screen).__name__ == "ApprovalScreen")
                await pilot.pause(0.5)
                await pilot.press("y")
                await until(pilot, lambda: not tab2.busy())
                await pilot.pause(0.1)
                r["command output lands in its own console"] = (
                    "tab2-output" in tab2.console_log.plain_text and "tab2-output" not in tab1.console_log.plain_text)
                await pilot.press("f2")
                r["auto-approve is per tab"] = tab2.auto_approve and not tab1.auto_approve
                fake(tab2, [command("c2", "sleep 0.5; echo bg-output"), answer("bg-done")])
                await pilot.press(*"again", "enter")
                await pilot.press("ctrl+g", "ctrl+g")
                await pilot.pause(0.1)
                r["ctrl+g twice selects the next tab"] = app.tab is tab1
                await until(pilot, lambda: not tab2.busy())
                await pilot.pause(0.1)
                r["a background tab keeps working"] = ("bg-output" in tab2.console_log.plain_text
                                                       and "bg-done" in tab2.agent_log.plain_text
                                                       and "bg-output" not in tab1.console_log.plain_text)
                r["finished background tab is marked"] = tab2.unseen and "●" in bar(app)
                await pilot.press("f3")
                await until(pilot, lambda: tab1.shell._pid is not None, 5)
                await pilot.press("ctrl+g", "2")  # from inside the shell
                await pilot.pause(0.1)
                r["each tab remembers its right pane"] = (app.tab is tab2 and tab2.pane == "status"
                                                          and tab2.status.display and not tab1.shell.display)
                await pilot.press("f3")
                shells = await until(pilot, lambda: tab2.shell._pid is not None, 5)
                r["each tab has its own shell"] = shells and tab2.shell._pid != tab1.shell._pid
                r["both sessions saved"] = all(aic.read_session_file(p)[0].get("messages")
                                               for p in (base, base + "2"))
                # A run ending under another dialog: the help screen stays, the
                # approval dialog goes once it is uncovered.
                fake(tab2, [command("c3", "echo never-run"), answer("x")])
                tab2.auto_approve = False
                await pilot.click("#prompt-input")
                await pilot.press(*"needs approval", "enter")
                asked = await until(pilot, lambda: type(app.screen).__name__ == "ApprovalScreen")
                await pilot.press("f1")
                await pilot.pause(0.2)
                await pilot.press("f9")
                await until(pilot, lambda: not tab2.busy())
                await pilot.pause(0.2)
                help_kept = type(app.screen).__name__ == "HelpScreen"
                if help_kept:
                    shown = dict(app.screen._session())
                    r["help shows the endpoint, model and settings"] = (
                        shown["Endpoint"] == "http://localhost:1/v1" and shown["Model"] == "test-model"
                        and "temperature 0.7" in shown["Sampling"] and "test-key" not in str(shown))
                await pilot.press("escape")
                await pilot.pause(0.3)
                r["a run ending under the help screen closes its approval dialog"] = (
                    asked and help_kept and len(app.screen_stack) == 1 and app._approval_screen is None)
                # A steering message the agent never read comes back to the prompt.
                tab2.agent.suggestion_queue.put("late steering")
                done = threading.Thread(target=lambda: None)
                done.start()
                done.join()
                tab2.thread = done
                r["an unread steering message returns to the prompt"] = await until(
                    pilot, lambda: app.prompt.text == "late steering", 3)
                app.prompt.clear()
                shell_pid = tab2.shell._pid
                await pilot.click("#prompt-input")
                await pilot.press(*"/closetab", "enter")
                await pilot.pause(0.1)
                r["closing a tab with a conversation asks twice"] = len(app.tabs) == 2
                await pilot.press(*"/closetab", "enter")
                await until(pilot, lambda: len(app.tabs) == 1)
                await pilot.pause(0.1)
                r["closed tab: session dropped, lock released"] = (
                    not os.path.exists(base + "2") and base + "2" not in aic._SESSION_LOCK_FDS)
                kept = [row for row in aic.saved_conversations(base) if row["archived"]]
                r["closed tab: its conversation was put away"] = len(kept) == 1 and kept[0]["title"] == "needs approval"
                r["closed tab: its shell exited and was reaped"] = tab2.shell._pid is None and await until(
                    pilot, lambda: not os.path.exists(f"/proc/{shell_pid}"), 5)
                r["closed tab: the other one is shown"] = app.tab is tab1 and tab1.agent_log.display
                await pilot.press("ctrl+t")
                await until(pilot, lambda: len(app.tabs) == 2)
                await pilot.pause(0.1)
                r["a new tab reuses the free session file"] = app.tab.session_file == base + "2"
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(first_run())
        finally:
            release_all()
            aic.clipboard_write_native, aic.clipboard_read_native = native
            shutil.rmtree(tmp, ignore_errors=True)
        for name, ok in results.items():
            self.check(f"tabs: {name}", ok)

    def test_tui_settings_and_restart(self):
        """/settings reaches every tab; quitting asks while an agent runs; the saved tabs reopen on restart."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tabs: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        tmp = tempfile.mkdtemp()
        make_args, release_all, answer, _command, fake, until, _bar, base = self._tabs_kit(tmp)

        async def first_run():
            app = aic.CommanderApp(make_args(), aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(140, 36)) as pilot:
                await pilot.pause(0.2)
                tab1 = app.tab
                fake(tab1, [answer("first-answer")])
                await pilot.press(*"hi", "enter")
                await until(pilot, lambda: not tab1.busy())
                await pilot.press("f3")
                await pilot.press("ctrl+t")
                await until(pilot, lambda: len(app.tabs) == 2)
                await pilot.pause(0.1)
                tab3 = app.tab
                app.prompt.focus()
                await pilot.press(*"/settings", "enter")
                await pilot.pause(0.1)
                r["/settings opens the dialog"] = type(app.screen).__name__ == "SettingsScreen"
                field = lambda key: app.screen.query_one(f"#set-{key}")  # noqa: E731
                r["the dialog starts on the endpoint, the key masked"] = (
                    app.focused is field("api_base") and field("api_base").value == "http://localhost:1/v1"
                    and field("model").value == "test-model" and field("api_key").password
                    and field("api_key").value == "test-key")
                field("temperature").focus()
                await pilot.press("ctrl+u", *"0.3", "down", "down", *"40")  # temperature, top k
                for key, text in (("model", "other-model"), ("max_prompt_len", "50000"), ("max_steps", "77")):
                    field(key).focus()
                    await pilot.press("ctrl+u", *text)
                await pilot.press("enter")
                await pilot.pause(0.1)
                r["the settings reach every tab"] = all(
                    t.agent.sampling["temperature"] == 0.3 and t.agent.sampling["top_k"] == 40
                    and t.agent.model == "other-model" and t.agent.max_prompt_len == 50000
                    and t.agent.max_steps == t.max_steps == 77 for t in app.tabs)
                r["the same endpoint and key keep the client"] = isinstance(tab1.agent.client,
                                                                            fake_openai.FakeOpenAIClient)
                log = tab3.agent_log.plain_text
                r["the log gives the command line"] = (
                    "--model other-model --max-prompt-len 50000 --max-steps 77 --temperature 0.3 --top-k 40" in log)
                tab1.agent._token_ratio = 1.5
                await pilot.press(*"/settings", "enter", "ctrl+u", *"localhost:2", "enter")
                await pilot.pause(0.1)
                r["an endpoint must be a URL"] = (type(app.screen).__name__ == "SettingsScreen"
                                                  and "URL" in str(app.screen.query_one("#settings-error").content))
                await pilot.press("ctrl+u", *"http://localhost:2/v1/", "down", "ctrl+u", *"key2", "enter")
                await pilot.pause(0.1)
                r["a new endpoint or key: a new client, the old server's measures forgotten"] = all(
                    t.agent._client is None and t.agent.base_url == "http://localhost:2/v1"
                    and t.agent.api_key == "key2" and t.agent._token_ratio is None for t in app.tabs) and (
                    app.args.api_base, app.args.api_key) == ("http://localhost:2/v1", "key2")
                log = tab3.agent_log.plain_text
                r["the key stays off the log"] = ("key2" not in log and "test-key" not in log
                                                  and "set $AIC_API_KEY" in log)
                await pilot.press(*"/settings", "enter")
                await pilot.pause(0.1)
                field("top_p").focus()
                await pilot.press(*"x", "enter")
                await pilot.pause(0.1)
                r["a bad value keeps the dialog open"] = type(app.screen).__name__ == "SettingsScreen"
                await pilot.press("escape")
                await pilot.pause(0.1)
                r["Esc closes it unchanged"] = (type(app.screen).__name__ != "SettingsScreen"
                                                and tab3.agent.sampling["top_p"] is None)
                fake(tab3, [answer("third-answer")])
                await pilot.press(*"hello", "enter")
                await until(pilot, lambda: not tab3.busy())
                await pilot.press("f3", "f3")  # Status -> Shell -> Tools
                await pilot.pause(0.1)
                r["the tab on screen is the last selected"] = tab3.agent.selected_at > tab1.agent.selected_at > 0
                asking = lambda: type(app.screen).__name__ == "QuitScreen"
                tab3.busy = lambda: True  # the dialog is for quitting a running agent
                await pilot.press("f10")
                await pilot.pause(0.1)
                r["F10 asks first"] = app.is_running and asking()
                await pilot.pause(0.4)
                await pilot.press("n")
                await pilot.pause(0.1)
                r["n stays"] = app.is_running and not asking()
                app.prompt.focus()
                await pilot.press(*"/quit", "enter", "y")
                await pilot.pause(0.1)
                r["/quit asks too; a y typed right away does not answer"] = app.is_running and asking()
                await pilot.press("escape")
                await pilot.pause(0.1)
                r["Esc stays"] = app.is_running and not asking()
                await pilot.press("ctrl+q")
                await pilot.pause(0.5)
                await pilot.press("y")
                await pilot.pause(0.3)
            r["y quits"] = not app.is_running
            return r

        async def second_run():
            app = aic.CommanderApp(make_args(), aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(140, 36)) as pilot:
                await pilot.pause(0.3)
                r["restart reopens the saved tabs"] = len(app.tabs) == 2 and app.tabs[1].session_file == base + "2"
                saved = [aic.read_session_file(p)[0] for p in (base, base + "2")]
                r["the session files say which tab was on screen last"] = (
                    saved[1].get("selected_at", 0) > saved[0].get("selected_at", 0) > 0)
                r["restart shows the tab that was on screen"] = len(app.tabs) == 2 and app.tab is app.tabs[1]
                r["each tab gets its right-panel tab back"] = (
                    len(app.tabs) == 2 and app.tabs[1].pane == "tools" and app.tabs[1].console_log.display
                    and app.tabs[0].pane == "shell")
                if len(app.tabs) == 2:
                    r["reopened tab shows its conversation"] = "third-answer" in app.tabs[1].agent_log.plain_text
                    app.select_tab(app.tabs[0])
                    r["first tab restored too"] = "first-answer" in app.tabs[0].agent_log.plain_text
                app.prompt.focus()
                await pilot.press(*"/quit", "enter")
                await pilot.pause(0.3)
            r["/quit while no agent runs quits without asking"] = not app.is_running
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(first_run())
            release_all()
            results.update(asyncio.run(second_run()))
        finally:
            release_all()
            aic.clipboard_write_native, aic.clipboard_read_native = native
            shutil.rmtree(tmp, ignore_errors=True)
        for name, ok in results.items():
            self.check(f"tabs: {name}", ok)

    # ------------------------------------------------------------------ #
    # 5. Live integration tests (network)                                #
    # ------------------------------------------------------------------ #

    # ------------------------------------------------------------------ #
    # 4b. Session persistence (.aicsession JSON file)                    #
    # ------------------------------------------------------------------ #

    def _session_commander(self, tmpdir, name=".aicsession", **overrides):
        """TempleAgent wired to a session file inside a throwaway directory."""
        path = os.path.join(tmpdir, name)
        c = self.make_commander(session_file=path, **overrides)
        return c, path

    def test_session_save_writes_json(self):
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            c, path = self._session_commander(tmp)
            c.conversation_history = [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "hi"},
                {"role": "assistant", "content": None, "tool_calls": [
                    {"id": "call_0", "type": "function",
                     "function": {"name": "execute_bash",
                                  "arguments": "{\"command\": \"ls\"}"}}]},
                {"role": "tool", "tool_call_id": "call_0", "content": "file.txt"},
            ]
            self.check("session: save_session reports success", c.save_session("unit_test"))
            self.check("session: file created", os.path.exists(path), path)
            with open(path, "r", encoding="utf-8") as f:
                raw = f.read()
            try:
                data = json.loads(raw)
            except ValueError as e:
                self.check("session: file is valid JSON", False, str(e))
                return
            self.check("session: file is valid JSON", True)
            self.check("session: version recorded",
                       data.get("aic_session_version") == aic._SESSION_VERSION, repr(data.get("aic_session_version")))
            self.check("session: reason recorded", data.get("reason") == "unit_test")
            self.check("session: messages saved verbatim",
                       data.get("messages") == c.conversation_history,
                       repr(data.get("messages"))[:200])
            self.check("session: human-readable (indented) JSON", "\n  \"messages\"" in raw, raw[:120])
            self.check("session: no temp files left behind",
                       not [f for f in os.listdir(tmp) if ".tmp." in f], os.listdir(tmp))

    def test_session_round_trip(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            c, path = self._session_commander(tmp)
            history = [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "task"},
                {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "call_9", "type": "function",
                     "function": {"name": "execute_bash",
                                  "arguments": "{\"command\": \"echo hi\"}"}}]},
                {"role": "tool", "tool_call_id": "call_9", "content": "hi"},
                {"role": "user", "content": "and now?"},
            ]
            c.conversation_history = [dict(m) for m in history]
            c.usage_totals = {"input_tokens": 11, "output_tokens": 22,
                              "cached_tokens": 3, "billable_tokens": 30}
            c.step_count = 7
            c.save_session("unit_test")

            c2, _ = self._session_commander(tmp)
            self.check("session reload: reports restored", c2.load_session(notify=False))
            self.check("session reload: complete history restored exactly",
                       c2.conversation_history == history, repr(c2.conversation_history)[:300])
            self.check("session reload: session id restored",
                       c2.session_id == c.session_id, f"{c2.session_id} != {c.session_id}")
            self.check("session reload: step count restored", c2.step_count == 7, str(c2.step_count))
            self.check("session reload: usage totals restored",
                       c2.usage_totals == {"input_tokens": 11, "output_tokens": 22,
                                           "cached_tokens": 3, "billable_tokens": 30},
                       repr(c2.usage_totals))

    def test_session_final_answer_survives_resume(self):
        """Regression: a session that ended with the agent's final answer must
        restore that answer verbatim instead of silently dropping it."""
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            c, path = self._session_commander(tmp)
            c.conversation_history = [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "what is 2+2?"},
                {"role": "assistant", "content": "2+2 equals 4."},
            ]
            c.save_session("final_answer")
            c2, _ = self._session_commander(tmp)
            self.check("session final answer: reload succeeds", c2.load_session(notify=False))
            roles = [m.get("role") for m in c2.conversation_history]
            self.check("session final answer: all three messages restored",
                       roles == ["system", "user", "assistant"], str(roles))
            self.check("session final answer: last message intact",
                       c2.conversation_history[-1].get("content") == "2+2 equals 4.",
                       repr(c2.conversation_history[-1])[:200])

    def test_session_final_answer_with_marker_saved(self):
        """Regression: a short real final answer ending with the completion
        marker must be stored in the session file. The early-break for the
        synthesized terminal response used to swallow it by content shape."""
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".aicsession")
            c, _fake = self.make_fake_commander(
                script=[[
                    fake_openai.content_chunk("All done. TASKCOMPLETE"),
                    fake_openai.usage_chunk(10, 5),
                ]],
                session_file=path,
            )
            c.run("finish it")
            data = json.load(open(path))
            saved = data["messages"]
            last = saved[-1] if saved else {}
            self.check("marker answer: assistant turn stored",
                       last.get("role") == "assistant", repr(saved)[:250])
            self.check("marker answer: content intact",
                       "TASKCOMPLETE" in (last.get("content") or ""),
                       repr(last)[:250])
            self.check("marker answer: internal tag not persisted",
                       "synthesized_terminal" not in last, repr(last)[:250])

    def test_session_picks_up_external_edits(self):
        """The messages array is re-read from disk, so hand edits take effect."""
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            c, path = self._session_commander(tmp)
            c.conversation_history = [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "original"},
            ]
            c.save_session("unit_test")

            # Edit the session the way a user would: open, change messages, save.
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            data["messages"][1]["content"] = "edited by hand"
            data["messages"].append({"role": "user", "content": "injected turn"})
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)

            c2, _ = self._session_commander(tmp)
            self.check("session edits: reload succeeds", c2.load_session(notify=False))
            self.check("session edits: edited content loaded",
                       c2.conversation_history[1]["content"] == "edited by hand",
                       repr(c2.conversation_history)[:300])
            self.check("session edits: appended turn loaded",
                       any(m.get("content") == "injected turn" for m in c2.conversation_history),
                       repr(c2.conversation_history)[:300])
            self.check("session edits: history ready for the API",
                       c2._validate_messages(c2.conversation_history) != [],
                       "validation returned empty")

            # Deleting a turn on disk is honoured too (fewer messages after reload).
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            del data["messages"][1]
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
            c3, _ = self._session_commander(tmp)
            self.check("session edits: deleted turn stays deleted",
                       c3.load_session(notify=False)
                       and not any(m.get("content") == "edited by hand"
                                   for m in c3.conversation_history),
                       repr(c3.conversation_history)[:300])

    def test_session_bare_array_and_repair(self):
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".aicsession")
            # A bare messages array and a tool message with no matching call
            # are repaired on load. The trailing assistant message is KEPT: it
            # is the previous run's final answer and must survive a resume
            # (API safety for a prompt ending on an assistant turn is handled
            # at call time, not by deleting history).
            with open(path, "w", encoding="utf-8") as f:
                json.dump([
                    {"role": "user", "content": "hello"},
                    {"role": "tool", "tool_call_id": "nope", "content": "orphan"},
                    {"role": "assistant", "content": "dangling"},
                ], f)
            c, _ = self._session_commander(tmp)
            self.check("session repair: bare array loaded", c.load_session(notify=False))
            roles = [m.get("role") for m in c.conversation_history]
            self.check("session repair: system prompt prepended", roles[0] == "system", str(roles))
            self.check("session repair: orphan tool message dropped", "tool" not in roles, str(roles))
            self.check("session repair: trailing assistant answer kept",
                       roles[-1] == "assistant"
                       and c.conversation_history[-1].get("content") == "dangling", str(roles))

    def test_session_repair_keeps_results_next_to_calls(self):
        """A tool result must directly follow its call (OpenAI and DeepSeek reject the request
        otherwise). Versions before 2.0 saved a suggestion between a turn's results, and hand edits
        can move messages: on load the turn's results go first, a result outside its turn is dropped."""
        import json
        import tempfile

        def call(i):
            return {"id": i, "type": "function", "function": {"name": "execute_bash", "arguments": '{"command": "ls"}'}}

        def shape(messages):
            return [(m["role"], m.get("tool_call_id") or [tc["id"] for tc in m.get("tool_calls") or []])
                    for m in messages]

        cases = [
            ("a suggestion saved between two results goes after them",
             [{"role": "user", "content": "task"},
              {"role": "assistant", "content": None, "tool_calls": [call("a"), call("b")]},
              {"role": "tool", "tool_call_id": "a", "content": "Command execution skipped by user."},
              {"role": "user", "content": "I suggest you keep x"},
              {"role": "tool", "tool_call_id": "b", "content": "ok"}],
             [("system", []), ("user", []), ("assistant", ["a", "b"]), ("tool", "a"), ("tool", "b"), ("user", [])]),
            ("a result moved past a later turn is dropped, and its call with it",
             [{"role": "user", "content": "task"},
              {"role": "assistant", "content": "x", "tool_calls": [call("a")]},
              {"role": "user", "content": "go on"},
              {"role": "assistant", "content": None, "tool_calls": [call("b")]},
              {"role": "tool", "tool_call_id": "b", "content": "ok"},
              {"role": "tool", "tool_call_id": "a", "content": "late"}],
             [("system", []), ("user", []), ("assistant", []), ("user", []), ("assistant", ["b"]), ("tool", "b")]),
        ]
        for name, saved, want in cases:
            with tempfile.TemporaryDirectory() as tmp:
                c, path = self._session_commander(tmp)
                with open(path, "w", encoding="utf-8") as f:
                    json.dump(saved, f)
                c.load_session(notify=False)
                got = shape(c._validate_messages(c.conversation_history))
                self.check(f"session repair: {name}", got == want, repr(got))
        # a valid history loads unchanged
        with tempfile.TemporaryDirectory() as tmp:
            c, path = self._session_commander(tmp)
            valid = [{"role": "system", "content": "s"}, {"role": "user", "content": "task"},
                     {"role": "assistant", "content": None, "tool_calls": [call("a"), call("b")]},
                     {"role": "tool", "tool_call_id": "b", "content": "1"},
                     {"role": "tool", "tool_call_id": "a", "content": "2"},
                     {"role": "user", "content": "I suggest you y"}, {"role": "assistant", "content": "done"}]
            with open(path, "w", encoding="utf-8") as f:
                json.dump(valid, f)
            c.load_session(notify=False)
            self.check("session repair: a valid history loads unchanged", c.conversation_history == valid,
                       repr(shape(c.conversation_history)))

    def test_session_list_content_survives_reload(self):
        """Multi-part (list) content must not abort the session restore.

        _repair_loaded_history used to call .strip() on message content, which
        raised AttributeError for list-of-parts content and aborted the whole
        restore -- the agent panel then came up empty (or partial) instead of
        showing the restored conversation.
        """
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".aicsession")
            with open(path, "w", encoding="utf-8") as f:
                json.dump({
                    "messages": [
                        {"role": "system", "content": "sys"},
                        {"role": "user", "content": "hello"},
                        {"role": "assistant", "content": [
                            {"type": "text", "text": "part one"},
                            {"type": "text", "text": "part two"},
                        ]},
                        {"role": "user", "content": [
                            {"type": "text", "text": "second prompt"},
                        ]},
                        {"role": "assistant", "content": "final answer"},
                    ],
                    "task_summary": "list content",
                }, f)
            c, _ = self._session_commander(tmp)
            self.check("session list-content: reload succeeds",
                       c.load_session(notify=False))
            roles = [m.get("role") for m in c.conversation_history]
            self.check("session list-content: all messages kept",
                       roles == ["system", "user", "assistant", "user", "assistant"],
                       str(roles))
            self.check("session list-content: assistant list content preserved",
                       isinstance(c.conversation_history[2].get("content"), list)
                       and c.conversation_history[2]["content"][0]["text"] == "part one",
                       repr(c.conversation_history[2])[:200])
            self.check("session list-content: user list content preserved",
                       c.conversation_history[3]["content"][0]["text"] == "second prompt",
                       repr(c.conversation_history[3])[:200])

    def test_session_closes_unanswered_tool_call(self):
        """A crash right after an assistant tool call still reloads cleanly."""
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            c, path = self._session_commander(tmp)
            c.conversation_history = [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": "run it"},
                {"role": "assistant", "content": None, "tool_calls": [
                    {"id": "call_x", "type": "function",
                     "function": {"name": "execute_bash",
                                  "arguments": "{\"command\": \"rm -rf /\"}"}}]},
            ]
            c.save_session("assistant_message")

            c2, _ = self._session_commander(tmp)
            self.check("session recovery: reload succeeds", c2.load_session(notify=False))
            last = c2.conversation_history[-1]
            self.check("session recovery: tool result synthesized",
                       last.get("role") == "tool" and last.get("tool_call_id") == "call_x",
                       repr(last)[:200])
            self.check("session recovery: notice says the command was not re-run",
                       "NOT re-executed" in (last.get("content") or ""), repr(last)[:200])
            self.check("session recovery: history still ends ready for the API",
                       c2._validate_messages(c2.conversation_history) != [], "validation returned empty")

    def test_session_corrupt_file(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".aicsession")
            with open(path, "w", encoding="utf-8") as f:
                f.write('{"messages": [ {"role": "user" ')  # truncated write
            c, _ = self._session_commander(tmp)
            self.check("session corrupt: load reports failure", not c.load_session(notify=False))
            self.check("session corrupt: original empty (no partial parse)",
                       c.conversation_history == [])
            backups = [f for f in os.listdir(tmp) if ".corrupt." in f]
            self.check("session corrupt: bad file preserved as backup", len(backups) == 1,
                       os.listdir(tmp))
            # A fresh save still works afterwards.
            c.conversation_history = [{"role": "system", "content": "s"},
                                      {"role": "user", "content": "u"}]
            self.check("session corrupt: usable after recovery", c.save_session("unit_test"))

    def test_session_missing_file_is_quiet(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            c, path = self._session_commander(tmp)
            self.check("session missing: load returns False", not c.load_session(notify=False))
            self.check("session missing: nothing created", not os.path.exists(path))

    def test_session_disabled_without_path(self):
        c = self.make_commander()  # session_file defaults to ""
        self.check("session disabled: save is a no-op", not c.save_session("unit_test"))
        self.check("session disabled: load is a no-op", not c.load_session(notify=False))

    def test_session_written_during_run(self):
        """run() mirrors history to disk after each step, tool result included."""
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, ".aicsession")
            c, _fake = self.make_fake_commander(
                script=[
                    [
                        fake_openai.tool_call_chunk(0, id="call_1", name="execute_bash",
                                                    arguments='{"command": "echo seeded"}'),
                        fake_openai.usage_chunk(20, 5),
                    ],
                    [
                        fake_openai.content_chunk("all done TASKCOMPLETE"),
                        fake_openai.usage_chunk(30, 4),
                    ],
                ],
                session_file=path,
            )
            c.run("do the thing")
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            saved = data.get("messages")
            self.check("session run: file matches final history exactly",
                       saved == c.conversation_history,
                       f"saved={len(saved) if saved else 0} live={len(c.conversation_history)}")
            self.check("session run: tool output captured",
                       any("seeded" in (m.get("content") or "") for m in saved if isinstance(m, dict)),
                       repr(saved)[:300])
            self.check("session run: step recorded", data.get("step_count") == c.step_count,
                       f"{data.get('step_count')} vs {c.step_count}")
            self.check("session run: usage accumulated",
                       data.get("usage", {}).get("input_tokens") == 50, repr(data.get("usage")))

            # Simulated crash: the command dies mid-flight (SystemExit is not
            # caught by the loop's error handling), so the file must end on the
            # unanswered tool call rather than losing the turn.
            path2 = os.path.join(tmp, "crash.aicsession")
            c2, _fake2 = self.make_fake_commander(
                script=[[
                    fake_openai.tool_call_chunk(0, id="call_2", name="execute_bash",
                                                arguments='{"command": "sleep 999"}'),
                    fake_openai.usage_chunk(20, 5),
                ]],
                session_file=path2,
            )

            def _die(command):
                # Hard kill while the command runs: no tool result is recorded.
                raise SystemExit(9)

            c2.execute_bash_command = _die
            try:
                c2.run("hang forever")
            except SystemExit:
                pass
            with open(path2, "r", encoding="utf-8") as f:
                crashed = json.load(f)["messages"]
            self.check("session crash: assistant tool call preserved",
                       crashed[-1].get("role") == "assistant"
                       and bool(crashed[-1].get("tool_calls")),
                       repr(crashed[-1])[:200])
            c3, _ = self._session_commander(tmp, name="crash.aicsession")
            self.check("session crash: reload succeeds", c3.load_session(notify=False))
            self.check("session crash: full pre-crash history restored",
                       len(c3.conversation_history) == len(crashed) + 1,
                       f"{len(c3.conversation_history)} vs {len(crashed)}")

    def test_session_discard(self):
        import json
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            c, path = self._session_commander(tmp)
            c.conversation_history = [{"role": "system", "content": "s"},
                                      {"role": "user", "content": "u"}]
            c.save_session("unit_test")
            c.discard_session()
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.check("session discard: file emptied", data.get("messages") == [], repr(data)[:200])
            c2, _ = self._session_commander(tmp)
            self.check("session discard: nothing to restore", not c2.load_session(notify=False))

    def test_session_instance_locking(self):
        """A second live instance in the same directory shifts to .aicsession2."""
        import subprocess
        import sys
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            first, n1 = aic.acquire_session_file(os.path.join(tmp, ".aicsession"))
            self.check("session lock: first instance takes the default name",
                       first == os.path.join(tmp, ".aicsession") and n1 == 1, f"{first} n={n1}")
            second, n2 = aic.acquire_session_file(os.path.join(tmp, ".aicsession"))
            self.check("session lock: second instance shifts to .aicsession2",
                       second == os.path.join(tmp, ".aicsession2") and n2 == 2, f"{second} n={n2}")
            third, n3 = aic.acquire_session_file(os.path.join(tmp, ".aicsession"))
            self.check("session lock: third instance shifts to .aicsession3",
                       third == os.path.join(tmp, ".aicsession3") and n3 == 3, f"{third} n={n3}")
            self.check("session lock: lock files written",
                       os.path.exists(first + ".lock"), os.listdir(tmp))
            for stray in (".aicsession", ".aicsession2", ".aicsession3",  # the sessions, and files that are not
                          ".aicsession\u00b2", ".aicsession2.tmp.7", ".aicsession.corrupt.1"):
                open(os.path.join(tmp, stray), "w").close()
            listed = aic.saved_session_files(os.path.join(tmp, ".aicsession"))
            self.check("session files: other files next to them are not sessions (no crash on '\u00b2')",
                       [n for _, n in listed] == [1, 2, 3], repr(listed))

            # Cross-process: a holder in another live process pushes the next
            # instance onto the numbered fallback, and the name is free again
            # once that process is gone (the kernel drops the flock), so a
            # crashed run can never block the default name forever.
            with tempfile.TemporaryDirectory() as tmp2:
                base = os.path.join(tmp2, ".aicsession")
                holder = subprocess.Popen(
                    [sys.executable, "-c",
                     "import sys, time; sys.path.insert(0, %r); import temple as aic;"
                     "p, _ = aic.acquire_session_file(%r);"
                     "print(p, flush=True); time.sleep(5)"
                     % (os.path.dirname(aic.__file__), base)],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                )
                try:
                    held = holder.stdout.readline().strip()
                    self.check("session lock: separate process holds the default name",
                               held == base, f"holder said {held!r}")
                    blocked, nb = aic.acquire_session_file(base)
                    self.check("session lock: foreign holder shifts the next instance",
                               blocked == base + "2" and nb == 2, f"{blocked} n={nb}")
                finally:
                    holder.kill()
                    holder.wait(timeout=30)
                back, nb2 = aic.acquire_session_file(base)
                self.check("session lock: name reusable after holder exits",
                           back == base and nb2 == 1, f"{back} n={nb2}")

            # An explicit --session path bypasses the default-name dance.
            custom, nc = aic.acquire_session_file(os.path.join(tmp, "my-session.json"))
            self.check("session lock: explicit path honoured",
                       custom == os.path.join(tmp, "my-session.json") and nc == 1, custom)

    # ------------------------------------------------------------------ #
    # 4c. Regression tests for agent-loop fixes                          #
    # ------------------------------------------------------------------ #

    def test_validate_merges_consecutive_assistants(self):
        # Mid-list consecutive assistants are merged, not dropped: both texts
        # and every answered tool call survive.
        c = self.make_commander()
        out = c._validate_messages([
            {"role": "system", "content": "s"},
            {"role": "user", "content": "u"},
            {"role": "assistant", "content": "first"},
            {"role": "assistant", "content": "second", "tool_calls": [{"id": "t1"}]},
            {"role": "tool", "tool_call_id": "t1", "content": "r"},
        ])
        merged = [m for m in out if m["role"] == "assistant"]
        self.check("merge: one assistant turn", len(merged) == 1, repr(out))
        self.check("merge: both texts kept", merged and "first" in merged[0]["content"]
                   and "second" in merged[0]["content"], repr(merged))
        self.check("merge: tool call kept", merged and merged[0].get("tool_calls") == [{"id": "t1"}], repr(merged))
        # An assistant turn left empty by the pairing repair is dropped.
        out = c._validate_messages([
            {"role": "system", "content": "s"}, {"role": "user", "content": "u"},
            {"role": "assistant", "content": None, "tool_calls": [{"id": "lost"}]},
            {"role": "user", "content": "again"},
        ])
        self.check("validate: emptied assistant turn dropped",
                   [m["role"] for m in out] == ["system", "user", "user"], repr(out))

    def test_command_output_cleaning(self):
        clean = aic._clean_command_output
        self.check("clean: ANSI colors stripped", clean("a\x1b[31mb\x1b[0m\x1b[?25l") == "ab")
        self.check("clean: progress bar keeps final state",
                   clean("10%\r50%\r100%\ndone\n") == "100%\ndone\n", repr(clean("10%\r50%\r100%\ndone\n")))
        self.check("clean: CRLF normalized", clean("x\r\ny\r\n") == "x\ny\n")
        self.check("clean: overstrike removed", clean("b\x08bo\x08ol\x08ld") == "bold")
        for name, raw, want in (
                ("a line erased, then drawn again (pip, npm, cargo)", "Get 10%\r\x1b[KGet 50%\r\x1b[KDone\n", "Done\n"),
                ("erased whole, the cursor sent to column 1", "fetching metadata\x1b[2K\x1b[1Gadded 3\n", "added 3\n"),
                ("a shorter text that erases the rest", "Counting: 100%\rDone\x1b[K\n", "Done\n"),
                ("a shorter text that does not", "12345\rab\n", "ab345\n"),
                ("a counter that backs up", "10%\b\b\b20%\b\b\b30%\n", "30%\n")):
            self.check(f"clean: {name}", clean(raw) == want, repr(clean(raw)))
        c = self.make_commander()
        out, code = c.execute_bash_command("printf 'a\\033[32mgreen\\033[0m\\n'; printf '1\\r2\\r3\\n'")
        self.check("execute: output is model-friendly", out == "agreen\n3\n", repr(out))

    def test_output_truncation_multibyte(self):
        c = self.make_commander(max_output_bytes=100)
        out, _ = c.execute_bash_command("python3 -c \"print('é' * 400)\"")
        lines = out.split("\n")
        body = lines[0] + lines[2]
        self.check("truncation: capped in bytes, not characters", len(body.encode("utf-8")) <= 100
                   and "\ufffd" not in body and lines[1].startswith("[..."), f"{len(body.encode('utf-8'))} bytes")

    def test_command_timeout_keeps_partial_output(self):
        c = self.make_commander(command_timeout=1)
        try:
            c.execute_bash_command("echo before-timeout; sleep 30")
            self.check("timeout: raises CommandTimeoutError", False)
        except aic.CommandTimeoutError as exc:
            self.check("timeout: partial output kept", "before-timeout" in exc.output, repr(exc.output))
        try:
            c.execute_bash_command("trap 'echo last words; exit 3' TERM; while :; do sleep 0.05; done")
        except aic.CommandTimeoutError as exc:
            self.check("timeout: so is what it prints as it is stopped", "last words" in exc.output, repr(exc.output))

    def test_process_response_argument_shapes(self):
        c = self.make_commander()

        def first_command(arguments):
            resp = {"choices": [{"message": {"role": "assistant", "content": None, "tool_calls": [
                {"id": "c1", "type": "function", "function": {"name": "execute_bash", "arguments": arguments}}]}}]}
            return c.process_llm_response(resp)[1][0]["command"]
        self.check("args: dict accepted", first_command({"command": "ls"}) == "ls")
        self.check("args: bare JSON string accepted", first_command('"pwd"') == "pwd")
        self.check("args: JSON list does not crash", first_command("[1, 2]") is None)

    def test_stream_tool_call_without_index(self):
        # Providers that omit "index" stream one call over several chunks.
        chunk = fake_openai.tool_call_chunk(0, id="call_x", name="execute_bash", arguments='{"comm')
        chunk.choices[0].delta.tool_calls[0].index = None
        rest = fake_openai.tool_call_chunk(0, arguments='and": "ls"}')
        rest.choices[0].delta.tool_calls[0].index = None
        rest.choices[0].delta.tool_calls[0].id = ""
        c, _ = self.make_fake_commander([[chunk, rest, fake_openai.usage_chunk(1, 1)]])
        calls = c.call_llm_api([{"role": "user", "content": "hi"}])["choices"][0]["message"]["tool_calls"] or []
        self.check("no index: one call assembled",
                   len(calls) == 1 and calls[0]["function"]["arguments"] == '{"command": "ls"}', repr(calls))

    def test_empty_responses_end_the_run(self):
        empty = [fake_openai.usage_chunk(1, 0)]
        c, fake = self.make_fake_commander([empty] * 5, max_steps=10)
        c.run("say something")
        self.check("empty: run stops after three empty turns", len(fake.calls) == 3, f"calls={len(fake.calls)}")
        self.check("empty: no empty assistant turn stored",
                   all(m.get("role") != "assistant" for m in c.conversation_history), repr(c.conversation_history))

    def test_stop_answers_remaining_tool_calls(self):
        script = [[fake_openai.tool_call_chunk(0, id="a", name="execute_bash", arguments='{"command": "true"}'),
                   fake_openai.tool_call_chunk(1, id="b", name="execute_bash", arguments='{"command": "true"}'),
                   fake_openai.usage_chunk(1, 1)]]
        c, _ = self.make_fake_commander(script)

        def stop_while_running(command):
            c.stop_event.set()  # the user stops the agent during the first command
            return "ok", 0
        c.execute_bash_command = stop_while_running
        c.run("two commands")
        results = {m["tool_call_id"]: m["content"] for m in c.conversation_history if m.get("role") == "tool"}
        self.check("stop: every tool call answered", set(results) == {"a", "b"}, repr(results))
        self.check("stop: unexecuted call says so", "Not executed" in results.get("b", ""), repr(results))

    def test_suggestion_follows_all_tool_results(self):
        script = [[fake_openai.tool_call_chunk(0, id="a", name="execute_bash", arguments='{"command": "rm x"}'),
                   fake_openai.tool_call_chunk(1, id="b", name="execute_bash", arguments='{"command": "true"}'),
                   fake_openai.usage_chunk(1, 1)],
                  [fake_openai.content_chunk("ok TASKCOMPLETE"), fake_openai.usage_chunk(1, 1)]]
        c, _ = self.make_fake_commander(script, auto_approve=False)
        answers = iter(["Use trash instead", "y"])
        c.sink.confirm = lambda command: next(answers)
        c.execute_bash_command = lambda command: ("ok", 0)
        c.run("clean up")
        roles = [m["role"] for m in c.conversation_history]
        i = roles.index("tool")
        self.check("suggestion: tool results stay adjacent", roles[i:i + 3] == ["tool", "tool", "user"], str(roles))
        self.check("suggestion: original case kept",
                   c.conversation_history[i + 2]["content"] == "I suggest you Use trash instead",
                   repr(c.conversation_history[i + 2]))

    def test_truncate_keeps_current_request(self):
        # In a long session the request that started the current run must
        # survive compression, not just the very first instruction.
        c = self.make_commander(max_prompt_len=200, model="gpt-test", compress_algorithm="truncate")
        c.conversation_history = [{"role": "system", "content": "sys"}, {"role": "user", "content": "old task"}]
        c.conversation_history += [{"role": "assistant", "content": "x" * 300} for _ in range(3)]
        request = {"role": "user", "content": "the current task"}
        c.conversation_history.append(request)
        c.conversation_history += [{"role": "assistant", "content": "y" * 300}]
        c._current_request = request
        c._context_compress()
        self.check("truncate: current request kept",
                   any(m is request for m in c.conversation_history), repr(c.conversation_history))

    def test_ccllm_summary_is_folded_not_stacked(self):
        c = self.make_commander(max_prompt_len=300, model="gpt-test")
        seen = []

        def summarize(messages, previous):
            seen.append(previous)
            return f"summary-{len(seen)}"
        c._llm_summarize = summarize
        c.conversation_history = [{"role": "system", "content": "sys"}, {"role": "user", "content": "task"}]
        for round_ in range(2):
            c.conversation_history += [{"role": "assistant", "content": "z" * 600} for _ in range(4)]
            c._context_compress()
        system = c.conversation_history[0]["content"]
        self.check("summary folding: one summary block", system.count("[Prior conversation summary]") == 1, system)
        self.check("summary folding: previous summary handed over", seen[-1] == "summary-1", repr(seen))

    def test_summarizer_failures_fall_back(self):
        def compress(summarize):
            c = self.make_commander(max_prompt_len=300, model="gpt-test")
            c._llm_summarize = summarize
            c.conversation_history = [{"role": "system", "content": "sys"}, {"role": "user", "content": "task"}]
            c.conversation_history += [{"role": "assistant", "content": f"step {i} " + "z" * 600} for i in range(4)]
            c._context_compress()
            return c

        def broken(messages, previous):
            raise RuntimeError("server down")
        c = compress(broken)
        self.check("summarizer fallback: a failed summary truncates instead",
                   "[Prior conversation summary]" not in c.conversation_history[0]["content"]
                   and any("falling back to 'truncate'" in p.get("text", "") for k, p in c.sink.events),
                   repr([p.get("text") for k, p in c.sink.events][-3:]))
        # A reply cut off inside the <analysis> scratchpad is not a summary.
        c2 = self.make_commander()
        c2.call_llm_api = lambda *a, **k: {"choices": [{"message": {"content": "<analysis>\\nstill thinking"}}]}
        try:
            c2._llm_summarize([{"role": "user", "content": "hi"}], None)
            self.check("summarizer fallback: cut-off analysis rejected", False)
        except RuntimeError:
            self.check("summarizer fallback: cut-off analysis rejected", True)

    def test_internal_calls_use_low_effort(self):
        done = [fake_openai.content_chunk("<summary>ok</summary>"), fake_openai.usage_chunk(1, 1)]
        c, fake = self.make_fake_commander([done])
        self.check("effort: summarizer returns the summary only",
                   c._llm_summarize([{"role": "user", "content": "x"}], None) == "ok")
        params = fake.calls[0]
        self.check("effort: summarizer asks for low reasoning effort and caps its output",
                   params.get("reasoning_effort") == "low" and params.get("max_tokens") == 8192
                   and params["extra_body"]["chat_template_kwargs"].get("reasoning_effort") == "low", repr(params))

        class Rejected(Exception):
            status_code = 400
        c2, fake2 = self.make_fake_commander([Rejected("Unrecognized request argument supplied: reasoning_effort"),
                                              done, done])
        c2._llm_summarize([{"role": "user", "content": "x"}], None)
        c2._llm_summarize([{"role": "user", "content": "x"}], None)
        self.check("effort: a rejected reasoning_effort is dropped for good",
                   len(fake2.calls) == 3 and "reasoning_effort" not in fake2.calls[1]
                   and "reasoning_effort" not in fake2.calls[2], f"calls={len(fake2.calls)}")

    def test_unknown_effort_is_replaced(self):
        # Models know different efforts. One that is refused must not end the run, nor leave the
        # server its default, which can be the slowest: the nearest one that it offers is used.
        class Rejected(Exception):
            status_code = 400
        done = [fake_openai.content_chunk("ok"), fake_openai.usage_chunk(1, 1)]
        ask = [{"role": "user", "content": "x"}]

        def sent(call):
            return (call.get("reasoning_effort"),
                    call["extra_body"]["chat_template_kwargs"].get("reasoning_effort"))
        vllm = Rejected("Error code: 400 - Unexpected reasoning effort high. Supported types are xhigh "
                        "(default), medium, and low.")
        c, fake = self.make_fake_commander([vllm, done, done, done], reasoning_effort="high")
        c.call_llm_api(ask, use_tools=False)
        c.call_llm_api(ask, use_tools=False)
        c._llm_summarize(ask, None)
        self.check("effort: an unknown one is replaced by the nearest that the endpoint offers, for good",
                   [sent(k) for k in fake.calls[1:]] == [("medium", "medium")] * 2 + [("low", "low")],
                   repr([sent(k) for k in fake.calls]))
        child = self.make_commander(reasoning_effort="high")
        c._equip(child)
        self.check("effort: subagents know it, too", child._known_effort("high") == "medium")
        c2, fake2 = self.make_fake_commander([Rejected("reasoning_effort must be one of: low, medium"),
                                              Rejected("reasoning_effort 'medium' is not available: low"),
                                              Rejected("this model has no reasoning.effort"), done, done],
                                             reasoning_effort="xhigh")
        c2.call_llm_api(ask, use_tools=False)
        c2.call_llm_api(ask, use_tools=False)
        self.check("effort: replacements that are refused as well are not tried again",
                   [k.get("reasoning_effort") for k in fake2.calls] == ["xhigh", "medium", "low", None, None]
                   and sent(fake2.calls[-2]) == (None, None), repr([sent(k) for k in fake2.calls]))
        c3, fake3 = self.make_fake_commander([vllm, done], reasoning_effort="high")
        c3.call_llm_api([*ask, {"role": "assistant", "content": "y", "reasoning_content": "because"}, *ask],
                        use_tools=False)
        self.check("effort: its refusal does not cost the earlier reasoning",
                   c3._send_reasoning and len(fake3.calls) == 2
                   and any("reasoning_content" in m for m in fake3.calls[1]["messages"]), repr(fake3.calls[-1]))

    def test_rejected_params_adapt(self):
        # OpenAI reasoning models take max_completion_tokens, not max_tokens, and only
        # their default temperature: each rejection adapts the request, for good.
        class Rejected(Exception):
            status_code = 400
        done = [fake_openai.content_chunk("ok"), fake_openai.usage_chunk(1, 1)]
        c, fake = self.make_fake_commander([
            Rejected("Unsupported parameter: 'max_tokens' is not supported with this model. "
                     "Use 'max_completion_tokens' instead."),
            Rejected("Unsupported value: 'temperature' does not support 0.7 with this model. "
                     "Only the default (1) value is supported."), done, done], model="o4-mini")
        c.call_llm_api([{"role": "user", "content": "x"}], use_tools=False)
        c.call_llm_api([{"role": "user", "content": "x"}], use_tools=False)
        first, last = fake.calls[0], fake.calls[-1]
        self.check("params: max_tokens becomes max_completion_tokens, temperature goes",
                   "max_tokens" in first and "temperature" in first and len(fake.calls) == 4
                   and last.get("max_completion_tokens") == c.max_tokens and "max_tokens" not in last
                   and "temperature" not in last, repr([sorted(k) for k in fake.calls]))
        self.check("params: the cap is still reserved out of the window",
                   c._prompt_budget() == c.max_prompt_len - c.max_tokens)
        c2, fake2 = self.make_fake_commander([Rejected("Unrecognized request argument supplied: max_tokens"), done])
        c2.call_llm_api([{"role": "user", "content": "x"}], use_tools=False)
        self.check("params: a cap rejected outright is dropped",
                   "max_tokens" not in fake2.calls[1] and "max_completion_tokens" not in fake2.calls[1]
                   and "stream_options" in fake2.calls[1], repr(fake2.calls[1].keys()))
        overflow = Rejected("'max_tokens' is too large: 16000. This model's maximum context length is 32768 tokens")
        c3, _ = self.make_fake_commander([overflow])
        try:
            c3.call_llm_api([{"role": "user", "content": "x"}], use_tools=False)
            raised = False
        except Rejected:
            raised = True
        self.check("params: a context overflow is not mistaken for a rejected cap",
                   raised and c3._token_param == "")
        gptoss = self.make_commander(model="gpt-oss-120b")
        self.check("params: gpt-oss is not an OpenAI-hosted name",
                   not gptoss._openai_style() and gptoss._max_tokens_param() == "max_tokens")
        # Rejections are adaptations, not attempts: five of them still leave the retries.
        c4, fake4 = self.make_fake_commander([Rejected("max_tokens: use max_completion_tokens"),
                                              Rejected("max_completion_tokens unsupported"),
                                              Rejected("temperature unsupported"),
                                              Rejected("unrecognized: stream_options"), done],
                                             reasoning_effort="high")
        c4.call_llm_api([{"role": "user", "content": "x"}], use_tools=False)
        self.check("params: adaptations do not use up the retry attempts", len(fake4.calls) == 5,
                   f"calls={len(fake4.calls)}")

    def test_help_and_quickstart(self):
        """--help and the no-endpoint quick start build for any program name, a long one included."""
        saved = os.environ.get("AIC_PROG")
        try:
            for prog in ("temple-agent", "python3 temple.py", "./aic-portable-3.0.5-linux-x86_64-and-longer.run"):
                os.environ["AIC_PROG"] = prog
                text = aic.build_parser().format_help() + aic._quickstart(["--api-key (or $AIC_API_KEY)"])
                self.check(f"help: builds for {prog!r}", f"{prog} --api-base https://api.openai.com/v1" in text
                           and "Missing: --api-key" in text and f"{prog} --norton" in text, text[-400:])
        finally:
            if saved is None:
                os.environ.pop("AIC_PROG", None)
            else:
                os.environ["AIC_PROG"] = saved

    def test_sampling_settings(self):
        # --temperature, --top-k...: OpenAI's go top-level, the rest in extra_body; a rejected one goes for good.
        class Rejected(Exception):
            status_code = 400
        done = [fake_openai.content_chunk("ok"), fake_openai.usage_chunk(1, 1)]
        args = aic.build_parser().parse_args(["--temperature", "0.6", "--top-k", "20", "--min-p", "default",
                                              "--repetition-penalty", "1.1", "--seed", "7"])
        c, fake = self.make_fake_commander([done, Rejected("Unrecognized request argument supplied: top_k"),
                                            done, done])
        c.sampling.update({k: getattr(args, k) for k in aic._SAMPLING})
        c.call_llm_api([{"role": "user", "content": "x"}])
        c.call_llm_api([{"role": "user", "content": "x"}])
        c.call_llm_api([{"role": "user", "content": "x"}], use_tools=False)
        first, _, second, text = fake.calls
        extra = first["extra_body"]
        self.check("sampling: standard ones top-level, unset ones not sent",
                   first.get("temperature") == 0.6 and first.get("seed") == 7 and "top_p" not in first
                   and "min_p" not in extra and "top_k" not in first, repr(first.keys()))
        self.check("sampling: top_k and the repetition penalty (both names) in extra_body",
                   extra.get("top_k") == 20 and extra.get("repetition_penalty") == 1.1
                   and extra.get("repeat_penalty") == 1.1 and "chat_template_kwargs" in extra, repr(extra))
        self.check("sampling: a rejected top_k is dropped for good, the rest stays",
                   "top_k" not in second["extra_body"] and "top_k" not in text["extra_body"]
                   and second["extra_body"].get("repeat_penalty") == 1.1 and c._sampling_rejected == {"top_k"},
                   repr(second.get("extra_body")))
        self.check("sampling: summaries keep their own temperature",
                   text.get("temperature") == 1.0 and text.get("seed") == 7, repr(text.get("temperature")))
        c2, fake2 = self.make_fake_commander([done])
        c2.sampling["temperature"] = None
        c2.call_llm_api([{"role": "user", "content": "x"}])
        self.check("sampling: an unset temperature is the server's", "temperature" not in fake2.calls[0])

    def test_token_calibration(self):
        # The server's exact prompt size rescales the ~3 chars/token estimate.
        reply = lambda prompt: [fake_openai.content_chunk("ok"), fake_openai.usage_chunk(prompt, 1)]
        c, _ = self.make_fake_commander([reply(10), reply(4000)], model="m", max_prompt_len=100000,
                                         compress_algorithm="truncate")
        msgs = [{"role": "system", "content": "s" * 3000}, {"role": "user", "content": "u" * 3000}]
        c.call_llm_api(list(msgs))
        self.check("calibration: a tiny prompt teaches nothing", c._token_ratio is None, repr(c._token_ratio))
        c.call_llm_api(list(msgs))
        estimate = c._estimate_input_tokens(msgs) + c._schema_tokens(c._tools())
        self.check("calibration: ratio of the server's count to the estimate",
                   c._token_ratio is not None and abs(c._token_ratio - 4000 / estimate) < 1e-9, repr(c._token_ratio))
        c._token_ratio = 2.0  # the server counts twice the estimate: compression starts at half of it
        c.max_prompt_len, c.max_tokens = 10000, 1000
        size = c._estimate_input_tokens([{"role": "user", "content": "x" * 15000}])
        c.conversation_history = [{"role": "system", "content": "s"}, {"role": "user", "content": "x" * 15000}]
        compressed = c._context_compress()
        self.check("calibration: a history under the raw budget but over the scaled one is compressed",
                   size < 9000 and compressed, f"size={size} compressed={compressed}")
        c._token_ratio = None
        c.conversation_history = [{"role": "system", "content": "s"}, {"role": "user", "content": "x" * 15000}]
        self.check("calibration: uncalibrated, the same history fits", not c._context_compress())

    def test_output_limit_cut_off(self):
        # A reply that hits max_tokens loses its half-written tool call (servers drop
        # it and may still say "tool_calls"): the model is told to split the work
        # instead of being retried blindly.
        cut = [fake_openai.thinking_chunk("planning a huge file..."), fake_openai.usage_chunk(10, 50)]
        done = [fake_openai.content_chunk("done TASKCOMPLETE"), fake_openai.usage_chunk(10, 3)]
        c, fake = self.make_fake_commander([cut, done], show_thinking=True)
        c.max_tokens = 50
        status = c.run("write a big file")
        logs = [p.get("text", "") for k, p in c.sink.events if k == "LOG"]
        note = [m for m in fake.calls[1]["messages"] if "output limit" in str(m.get("content"))]
        self.check("cut-off: reported as hitting the output limit, not as an empty reply",
                   any("output limit" in t for t in logs) and not any("Empty assistant" in t for t in logs), repr(logs))
        self.check("cut-off: the model is told to split the work", len(note) == 1 and "split" in note[0]["content"])
        self.check("cut-off: the run continues and completes", status == "complete" and len(fake.calls) == 2)
        # vLLM sends the half-written call instead: it is the same cut-off, not a JSON mistake to re-issue
        half = [fake_openai.tool_call_chunk(0, id="w1", name="write_file", arguments='{"path": "big.js", "content": "lo'),
                fake_openai.usage_chunk(10, 50)]
        c, fake = self.make_fake_commander([half, done])
        c.max_tokens = 50
        status = c.run("write a big file")
        note = [m for m in fake.calls[1]["messages"] if "output limit" in str(m.get("content"))]
        self.check("cut-off: a half-written tool call is reported as the output limit (split the work)",
                   status == "complete" and len(note) == 1 and "split" in note[0]["content"]
                   and not any(m.get("role") == "tool" for m in fake.calls[1]["messages"]), repr(note))

    def test_context_overflow_is_retried(self):
        class ContextError(Exception):
            status_code = 400
        script = [ContextError("This model's maximum context length is 8192 tokens"),
                  [fake_openai.content_chunk("done TASKCOMPLETE"), fake_openai.usage_chunk(1, 1)]]
        c, fake = self.make_fake_commander(script)
        c.stop_event.wait = lambda timeout=None: False  # a regression must not sleep through backoff
        c.run("hello")
        self.check("overflow: retried after compressing", len(fake.calls) == 2
                   and c.conversation_history[-1].get("content") == "done TASKCOMPLETE",
                   f"calls={len(fake.calls)}")
        self.check("overflow: compression ran before the retry",
                   any(k == "LOG" and "[COMPRESS]" in p.get("text", "") for k, p in c.sink.events))

    def test_transient_error_is_retried(self):
        script = [ConnectionError("connection reset"),
                  [fake_openai.content_chunk("pong"), fake_openai.usage_chunk(1, 1)]]
        c, fake = self.make_fake_commander(script)
        c.stop_event.wait = lambda timeout=None: False  # no real backoff sleep in tests
        resp = c.call_llm_api([{"role": "user", "content": "ping"}], use_tools=False)
        self.check("retry: transient error retried", resp["choices"][0]["message"]["content"] == "pong")

    def test_prompt_history_file(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "hist")
            h = aic.PromptHistory(path)
            h.load()
            for item in ("first", "multi\nline \\ prompt", "multi\nline \\ prompt", "last"):
                h.add(item)
            h.close()
            h2 = aic.PromptHistory(path)
            h2.load()
            h2.close()
            self.check("history: round trip with newlines and dedupe",
                       h2.items == ["first", "multi\nline \\ prompt", "last"], repr(h2.items))

    def test_tui_log_wraps_and_copies(self):
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui log: skipped (textual missing)", True)
            return
        import asyncio
        spans = aic._wrap_spans("alpha beta gamma delta", 11)
        self.check("wrap: words kept whole", spans == [(0, 11), (11, 22)], repr(spans))
        self.check("wrap: long words folded", aic._wrap_spans("x" * 25, 10) == [(0, 10), (10, 20), (20, 25)])

        class LogApp(aic.App):
            def compose(self):
                yield aic.OutputLog(id="log")

        async def scenario():
            app = LogApp()
            async with app.run_test(size=(40, 10)) as pilot:
                log = app.query_one(aic.OutputLog)
                log.write("streamed ")
                log.write("text that is long enough to wrap across rows\nsecond line")
                log.write_line("third", "bold")
                await pilot.pause(0.1)
                rows = len(log._rows)
                text, _ = log.get_selection(aic.Selection(None, None))
                return rows, text
        rows, text = asyncio.run(scenario())
        self.check("tui log: soft wraps", rows > 3, f"rows={rows}")
        self.check("tui log: copy re-joins soft-wrapped rows",
                   text == "streamed text that is long enough to wrap across rows\nsecond line\nthird", repr(text))

    def test_fast_startup(self):
        """The openai SDK (about a second to import) is imported on demand, and a
        restored conversation is written in bulk, laid out as line by line."""
        import subprocess
        out = subprocess.run([sys.executable, "-c", "import temple, sys; print('openai' in sys.modules)"],
                             cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                             capture_output=True, text=True, timeout=60).stdout.strip()
        self.check("startup: importing temple does not import openai", out == "False", out)
        if not aic._TEXTUAL_AVAILABLE:
            return
        import asyncio
        import contextlib

        class LogApp(aic.App):
            def compose(self):
                yield aic.OutputLog(id="log")

        def fill(log):
            for k in range(30):
                log.write_line(f"line {k} " + "word " * k)
                log.begin_fold(f"$ cmd {k}", rule=k % 2 == 0, folded=k % 3 == 0)
                log.write("output\n" * (k % 4))
                log.end_fold()

        async def scenario():
            async with LogApp().run_test(size=(40, 10)) as pilot:
                log = pilot.app.query_one(aic.OutputLog)
                with log.bulk():
                    fill(log)
                bulk = [(line.plain, line.folded) for line in log._lines], list(log._rows), log.max_scroll_y
                log.clear()
                log.bulk = contextlib.nullcontext
                fill(log)
                await pilot.pause(0.5)  # (the folds' roll-up frames)
                return bulk == ([(line.plain, line.folded) for line in log._lines], list(log._rows), log.max_scroll_y)
        self.check("startup: a bulk write lays out the log as line by line", asyncio.run(scenario()))

    def test_tui_lingering_fold(self):
        """Thinking stays open when it ends and folds, unseen, once it has all
        scrolled above the view; a fold read by hand stays as the user left it."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("lingering fold: skipped (textual missing)", True)
            return
        import asyncio

        class LogApp(aic.App):
            def compose(self):
                yield aic.OutputLog(id="log")

        async def scenario():
            r = {}
            app = LogApp()
            async with app.run_test(size=(40, 10)) as pilot:
                log = app.query_one(aic.OutputLog)
                log.begin_fold("✻ thinking", linger=True)
                log.write("one\ntwo\nthree")
                log.end_fold()
                head = next(line for line in log._lines if "thinking" in line.plain)
                await pilot.pause(0.05)
                r["it stays open when it ends"] = head.folded is False and head.plain.startswith("▾ ")
                r["its lines are still shown"] = "three" in [log._lines[i].plain for i, _, _ in log._rows]
                for k in range(3):
                    log.write_line(f"after {k}")
                await pilot.pause(0.05)
                r["still open while on screen"] = head.folded is False
                for k in range(20):
                    log.write_line(f"more {k}")
                await pilot.pause(0.05)
                bottom = log.render_line(log.size.height - 1).text.rstrip()
                r["it folds once it scrolled out of view"] = head.folded is True and head.plain.startswith("▸ ")
                r["the view stays at the bottom"] = bottom == "more 19" and log.scroll_y >= log.max_scroll_y - 1
                log.begin_fold("✻ thinking", linger=True)
                log.write("again\nand again")
                log.end_fold()
                second = log._lines[-4]
                log.scroll_to(y=0, animate=False, immediate=True)
                await pilot.pause(0.05)
                for k in range(20):
                    log.write_line(f"read {k}")
                await pilot.pause(0.05)
                r["not folded while the reader is above it"] = second.folded is False
                log.scroll_end(animate=False, immediate=True)
                await pilot.pause(0.1)
                bottom = log.render_line(log.size.height - 1).text.rstrip()
                r["scrolling down past it folds it"] = second.folded is True and bottom == "read 19"
                log.toggle_fold(second, animate=False)
                for k in range(20):
                    log.write_line(f"later {k}")
                await pilot.pause(0.05)
                r["unfolded by hand it stays open"] = second.folded is False
                shown = lambda: [log._lines[i].plain for i, _, _ in log._rows]  # noqa: E731
                # Lines written outside an open fold stay in sight, whatever it does.
                log.begin_fold("$ make", folded=True)
                log.write("compiling\n")
                log.write_outside_fold(lambda: log.write_line("NOTE while it runs"))
                log.write("linking\n")
                log.end_fold()
                cmd = next(line for line in reversed(log._lines) if line.plain.startswith("▸ $ make"))
                r["a note written inside a closed fold shows"] = "NOTE while it runs" in shown() and not any(
                    x in shown() for x in ("compiling", "linking"))
                log.toggle_fold(cmd, animate=False)
                r["unfolding shows the fold's lines around it"] = all(
                    x in shown() for x in ("compiling", "NOTE while it runs", "linking"))
                log.toggle_fold(cmd)
                r["folding again keeps the note"] = "NOTE while it runs" in shown() and "linking" not in shown()
                log.begin_fold("✻ thinking", linger=True)
                log.write("deep thought")
                log.write_outside_fold(lambda: log.write_line("NOTE mid-thought"))
                log.write(" goes on\n")
                log.end_fold()
                third = next(line for line in reversed(log._lines) if "thinking" in line.plain)
                r["the thinking goes on after the note"] = shown()[-3:] == ["deep thought", "NOTE mid-thought",
                                                                          " goes on"]
                for k in range(20):
                    log.write_line(f"end {k}")
                await pilot.pause(0.05)
                r["rolled up out of view, the note stays"] = third.folded is True and "NOTE mid-thought" in shown() \
                    and "deep thought" not in shown()
            return r

        for name, ok in asyncio.run(scenario()).items():
            self.check(f"lingering fold: {name}", ok)

    def test_preserved_thinking(self):
        # The model's reasoning goes back with its turns for the rest of the
        # run (models shown empty thinking blocks stop thinking), is cleared
        # by the next request, and is dropped when an endpoint refuses it.
        step1 = [fake_openai.thinking_chunk("I should list files."),
                 fake_openai.tool_call_chunk(0, id="r1", name="execute_bash", arguments='{"command": "true"}'),
                 fake_openai.usage_chunk(1, 1)]
        done = [fake_openai.content_chunk("done TASKCOMPLETE"), fake_openai.usage_chunk(1, 1)]
        c, fake = self.make_fake_commander([step1, done, done], show_thinking=True, persist_history=True)
        c.execute_bash_command = lambda command: ("ok", 0)
        c.run("first task")
        sent = [m for m in fake.calls[1]["messages"] if m.get("role") == "assistant"]
        self.check("thinking: reasoning sent back within the run",
                   sent and sent[0].get("reasoning_content") == "I should list files.", repr(sent))
        c.run("second task")
        self.check("thinking: a new request clears old reasoning",
                   not any("reasoning_content" in m for m in fake.calls[2]["messages"]))

        class Refused(Exception):
            status_code = 400
        c2, fake2 = self.make_fake_commander(
            [step1, Refused("reasoning_content is not allowed in input messages"), done], show_thinking=True)
        c2.execute_bash_command = lambda command: ("ok", 0)
        c2.run("task")
        self.check("thinking: refused reasoning is dropped and the call retried",
                   len(fake2.calls) == 3 and not c2._send_reasoning
                   and not any("reasoning_content" in m for m in fake2.calls[2]["messages"]),
                   f"calls={len(fake2.calls)}")

    def test_x11_clipboard(self):
        """Copy/paste through libX11, on a private selection so the user's
        clipboard is never touched. Skipped without an X display."""
        import ctypes.util
        import subprocess
        if not os.environ.get("DISPLAY") or not ctypes.util.find_library("X11"):
            self.check("x11 clipboard: skipped (no X display)", True)
            return
        selection = f"AIC_TEST_SELECTION_{os.getpid()}"
        text = "héllo — line 1\nline 2 界"
        self.check("x11 clipboard: copy owns the selection", aic._x11_copy(text, (selection,)))
        self.check("x11 clipboard: text reads back intact", aic._x11_paste(selection) == text)
        self.check("x11 clipboard: a new copy replaces the old one",
                   aic._x11_copy("second", (selection,)) and aic._x11_paste(selection) == "second")
        self.check("x11 clipboard: unowned selection reads as None",
                   aic._x11_paste(f"{selection}_NOBODY") is None)
        # the helper serving the private selection is no longer needed
        subprocess.run(["pkill", "-f", selection], capture_output=True)

    def test_tui_end_to_end(self):
        """Drive the real TUI headless (Textual pilot) against the fake client:
        streaming, approval dialog, console output, clipboard, keys."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui: skipped (textual missing)", True)
            return
        import asyncio
        import html
        import time
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=False,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=True)
        script = [
            [fake_openai.content_chunk("Hello there. TASK"), fake_openai.content_chunk("COMPLETE"),
             fake_openai.usage_chunk(10, 3)],
            [fake_openai.content_chunk("Printing `tui-output` to check the console."),
             fake_openai.tool_call_chunk(0, id="c1", name="execute_bash",
                                         arguments='{"command": "echo tui-output"}'),
             fake_openai.usage_chunk(10, 3)],
            [fake_openai.content_chunk("Done. TASKCOMPLETE"), fake_openai.usage_chunk(10, 3)],
        ]

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            results = {}
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.2)
                app.agent.client = fake_openai.FakeOpenAIClient(script)
                app.agent.task_summary_enabled = False
                await pilot.press(*"hi", "enter")
                await until(pilot, lambda: not app.tab.busy())
                await pilot.pause(0.2)
                log = app.agent_log.plain_text
                results["answer streamed"] = "Hello there." in log
                results["split marker hidden"] = "TASKCOMPLETE" not in log and "TASK" not in log.split("Hello there.")[1]
                await pilot.press(*"run it", "enter")
                results["approval dialog"] = await until(
                    pilot, lambda: type(app.screen).__name__ == "ApprovalScreen")
                await pilot.pause(0.5)  # keys are ignored right after the dialog opens
                dialog = app.screen
                said = [str(w.render()) for w in dialog.query("#approval-said")]
                results["approval dialog: titled by what it approves"] = (
                    dialog.query_one("#approval").border_title == "Approve command")
                results["approval dialog: the agent's words for the call"] = (
                    said == ["Printing tui-output to check the console."])
                await pilot.press("y")
                await until(pilot, lambda: not app.tab.busy())
                await pilot.pause(0.2)
                results["command output shown"] = "tui-output" in app.console_log.plain_text
                results["exit summary"] = "✓ exit 0" in app.console_log.plain_text
                title = "list[int] and the [/] tag"  # a task title is the model's text, never markup
                app.tab.set_title(title)
                await pilot.pause(0.2)
                results["task title shown as written"] = f"Agent · {title}" in " ".join(
                    html.unescape(s).replace("\xa0", " ") for s in re.findall(r"<text[^>]*>([^<]*)</text>",
                                                                              app.export_screenshot()))
                app.copy_to_clipboard("pasted text")
                await pilot.click("#prompt-input", offset=(4, 1), button=3)
                results["right-click paste"] = await until(pilot, lambda: app.prompt.text == "pasted text", 3)
                app.prompt.clear()
                await pilot.press("f3")
                await pilot.pause(0.2)
                shell = app.tab.shell
                results["F3 shows the shell"] = app.tab.pane == "shell" and shell.display and not app.console_log.display
                if await until(pilot, lambda: shell._pid is not None, 5) and os.path.exists("/proc/self/cwd"):
                    # A cd in the shell must never move the agent's working directory.
                    before = os.getcwd()
                    await pilot.press("c", "d", "space", "slash", "enter")
                    moved = await until(pilot, lambda: os.readlink(f"/proc/{shell._pid}/cwd") == "/", 5)
                    await pilot.pause(1.0)
                    results["shell cd leaves the agent's directory alone"] = moved and os.getcwd() == before
                await pilot.press("f6")
                await pilot.press("ctrl+c")
                await pilot.pause(0.1)
                results["first ctrl+c asks to quit"] = app.is_running and type(app.screen).__name__ == "QuitScreen"
                await pilot.press("ctrl+c")
                await pilot.pause(0.3)
            results["second ctrl+c quits"] = not app.is_running
            return results

        # Never touch the desktop clipboard of whoever runs the tests.
        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"tui: {name}", ok)

    # ------------------------------------------------------------------ #
    # 5. Live integration tests (network)                                #
    # ------------------------------------------------------------------ #

    def test_tui_todo(self):
        """The task list in the TUI: the agent panel's bottom border, one folded
        log line per update, /todo, history replay and /clear."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui todo: skipped (textual missing)", True)
            return
        import asyncio
        import time
        from textual.markup import to_content
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=False,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=False)
        items = [{"text": "one", "status": "done"}, {"text": "fix [b]two[/b]", "status": "in_progress"},
                 {"text": "three", "status": "pending"}]
        script = [self._call("todo", {"items": items}), self._done()]

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            results = {}
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.2)
                app.agent.client = fake_openai.FakeOpenAIClient(script)
                app.agent.task_summary_enabled = False
                await pilot.press(*"plan", "enter")
                end = time.monotonic() + 10
                while app.tab.busy() and time.monotonic() < end:
                    await pilot.pause(0.05)
                await pilot.pause(0.2)
                subtitle = to_content(app.agent_log.border_subtitle or "").plain
                results["border shows progress and the current item"] = subtitle == "☑ 1/3 ▴ · ▸ fix [b]two[/b]"
                panel, log_widget = app.query_one(aic.TodoPanel), app.agent_log
                border = (log_widget.outer_size.width - 5, log_widget.outer_size.height - 1)
                await pilot.click(log_widget, offset=border)
                await pilot.pause(0.5)
                shown = panel.render().plain if panel.display else ""
                results["clicking the border slides the list open"] = (
                    panel.shown and panel.outer_size.height == 5 and "✓ one" in shown and "▸ fix [b]two[/b]" in shown
                    and "○ three" in shown and panel.border_title == "Tasks · 1/3 done")
                app.tab.show_todos(items + [{"text": "four", "status": "pending"}])
                await pilot.pause(0.4)
                results["the open list follows updates"] = (panel.outer_size.height == 6
                                                            and "○ four" in panel.render().plain)
                await pilot.click(panel)
                await pilot.pause(0.4)
                results["a click on the list closes it"] = not panel.shown and not panel.display
                await pilot.click(log_widget, offset=border)
                await pilot.pause(0.4)
                await pilot.press("escape")
                await pilot.pause(0.4)
                results["Esc closes it"] = not panel.shown and not panel.display
                log = app.agent_log.plain_text
                results["one folded log line"] = "▸ todo · 1/3 done · 3 lines" in log and "exit 0" not in log
                await pilot.press(*"/todo", "enter")
                await pilot.pause(0.2)
                results["/todo prints the list"] = "[>] fix [b]two[/b]" in app.agent_log.plain_text
                app.agent_log.clear()
                app.console_log.clear()
                app.tab.render_history()
                results["replay folds it again"] = ("▸ todo · 1/3 done" in app.agent_log.plain_text
                                                    and "Task list updated" not in app.console_log.plain_text)
                await pilot.press(*"/clear", "enter")
                await pilot.pause(0.5)
                results["/clear empties the border"] = not app.agent_log.border_subtitle
            return results

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"tui todo: {name}", ok, repr(results) if not ok else "")

    def test_tui_pause(self):
        """/pause holds the run after its current step without ending it; typed
        messages wait for /resume, which goes on with the same conversation."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui pause: skipped (textual missing)", True)
            return
        import asyncio
        import time
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=False)
        script = [self._call("execute_bash", {"command": "sleep 2; echo first-step"}),
                  self._call("execute_bash", {"command": "echo second-step"}, id="c2"), self._done()]

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            results = {}
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.2)
                tab, fake = app.tab, fake_openai.FakeOpenAIClient(script)
                tab.agent.client, tab.agent.task_summary_enabled = fake, False
                await pilot.press(*"go", "enter")
                await until(pilot, lambda: tab.phase == "running")
                await pilot.press(*"/pause", "enter")
                results["the running command finishes, then the run holds"] = (
                    await until(pilot, lambda: tab.phase == "paused") and tab.busy() and len(fake.calls) == 1
                    and "first-step" in tab.console_log.plain_text)
                await pilot.pause(0.3)
                results["nothing is sent while paused"] = len(fake.calls) == 1 and tab.busy()
                await pilot.press(*"also check the logs", "enter")
                await pilot.press(*"/unpause", "enter")  # (/resume's alias)
                results["/unpause finishes the same run"] = await until(pilot, lambda: not tab.busy())
                await pilot.pause(0.2)  # the last events reach the panes
                sent = fake.calls[1]["messages"] if len(fake.calls) > 1 else []
                results["the conversation went on, with the queued message"] = (
                    len(fake.calls) == 3 and tab.step == 3 and sent[1]["content"] == "go"
                    and any("also check the logs" in str(m.get("content")) for m in sent)
                    and "second-step" in tab.console_log.plain_text)
                await pilot.press(*"/pause", "enter")
                await pilot.pause(0.1)
                results["/pause on an idle agent changes nothing"] = not tab.agent.paused
            return results

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"tui pause: {name}", ok, repr(results) if not ok else "")

    def test_ask_user(self):
        """ask_user is offered only when enabled (--ask, /ask); the answer is the tool result."""
        ask = lambda **kw: self._call("ask_user", {"question": "Which color?", **kw})
        c, fake = self.make_fake_commander([ask(), self._done()])
        c.run("paint it")
        tools = [t["function"]["name"] for t in fake.calls[0]["tools"]]
        result = [m for m in fake.calls[1]["messages"] if m["role"] == "tool"]
        self.check("ask: off by default, the tool is not offered", "ask_user" not in tools, repr(tools))
        self.check("ask: a call while off is refused without waiting",
                   result and result[0]["content"].startswith("Not available"), repr(result))
        c, fake = self.make_fake_commander([ask(), self._done()], ask_user=True)
        asked = []
        c.sink.ask = lambda q: asked.append(q) or "blue"
        c.run("paint it")
        result = [m for m in fake.calls[1]["messages"] if m["role"] == "tool"]
        self.check("ask: enabled, the tool is offered and the answer comes back",
                   "ask_user" in [t["function"]["name"] for t in fake.calls[0]["tools"]] and asked == ["Which color?"]
                   and result and result[0]["content"] == "The user answered: blue", repr(result))
        c, fake = self.make_fake_commander([ask(), self._done()], ask_user=True)
        c.sink.ask = lambda q: ""
        c.run("paint it")
        result = [m for m in fake.calls[1]["messages"] if m["role"] == "tool"]
        self.check("ask: no answer lets the model decide", result and "no answer" in result[0]["content"])
        sink = aic.TUISink(queue.Queue(), threading.Event())
        got = []
        worker = threading.Thread(target=lambda: got.append(sink.ask("why?")))
        worker.start()
        event = sink.queue.get(timeout=5)
        sink.answer("because")
        worker.join(5)
        self.check("ask: TUISink.ask waits for answer()",
                   event["kind"] == "QUESTION" and event["payload"]["text"] == "why?" and got == ["because"])
        sink.stop_event.set()
        self.check("ask: a stopped run gets no answer", sink.ask("again?") == "")
        prompts = (c.get_system_prompt(), aic.TempleAgent.get_fast_system_prompt(c))
        self.check("prompt: independent calls may share a turn",
                   all("one call at a time" not in p and "Independent calls" in p for p in prompts))

    def test_tui_suggestion_block(self):
        """A suggestion the agent read shows as a rule over the indented text,
        live and in a restored session."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui suggestion: skipped (textual missing)", True)
            return
        import asyncio
        import time
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=False)

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.2)
                tab = app.tab
                tab.agent.client = fake_openai.FakeOpenAIClient([self._done()])
                tab.agent.task_summary_enabled = False
                tab.queue_suggestion("use tabs\nnot spaces")
                r["it shows as soon as it is sent"] = "    use tabs" in tab.agent_log.plain_text and \
                    "↳ queued: the agent reads it at its next step" in tab.agent_log.plain_text
                tab.start("go")
                end = time.monotonic() + 10
                while (tab.busy() or tab.queued_suggestions) and time.monotonic() < end:
                    await pilot.pause(0.05)
                await pilot.pause(0.1)
                lines = tab.agent_log._lines
                at = next((k for k, line in enumerate(lines)
                           if line.rule and line.plain.startswith("You · suggestion · ")), -1)
                r["a rule with the time heads it"] = at >= 0 and re.fullmatch(
                    r"You · suggestion · \d\d:\d\d:\d\d", lines[at].plain) is not None
                r["its lines are indented under it"] = at >= 0 and [l.plain for l in lines[at + 1:at + 3]] == [
                    "    use tabs", "    not spaces"]
                r["the raw log line is not shown"] = "[USER SUGGESTION]" not in tab.agent_log.plain_text
                r["once read it says so, without showing it again"] = (
                    tab.agent_log.plain_text.count("    use tabs") == 1 and not tab.queued_suggestions
                    and "↳ the agent read your suggestion · " in tab.agent_log.plain_text)
                tab.agent_log.clear()
                tab.render_history()
                lines = tab.agent_log._lines
                at = next((k for k, line in enumerate(lines) if line.rule and line.plain == "You · suggestion"), -1)
                r["a restored session shows it the same way"] = at >= 0 and lines[at + 1].plain == "    use tabs"
            return r

        for name, ok in asyncio.run(scenario()).items():
            self.check(f"tui suggestion: {name}", ok)

    def test_tui_markdown(self):
        """Replies render their markdown as they stream (headings, emphasis,
        lists, code, tables drawn once complete); --no-markdown shows them raw."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui markdown: skipped (textual missing)", True)
            return
        import asyncio
        import time
        reply = ("# Title\n\nSome **bold** and `code`, 2*3*4 and snake_case_name.\n- item\n  - nested\n"
                 "1. first\n\n```sh\necho **raw**\n```\n| Name | Count |\n|:-----|------:|\n| alpha | 1 |\n"
                 "| beta | 22 |")

        class LogApp(aic.App):
            def compose(self):
                yield aic.OutputLog(id="log")

        def lines(log):
            return [line.plain for line in log._lines]

        async def unit():
            r = {}
            async with LogApp().run_test(size=(40, 40)) as pilot:
                log = pilot.app.query_one(aic.OutputLog)
                writer = aic.MarkdownWriter(log)
                writer.feed(reply[:4])
                r["the open line renders as it streams"] = log.open_line.plain == "Ti"
                for k in range(4, len(reply), 3):
                    writer.feed(reply[k:k + 3])
                writer.finish()
                shown = lines(log)
                title = next((line for line in log._lines if line.plain == "Title"), None)
                r["a heading loses its #s and is bold"] = title is not None and "bold" in title.runs[0][1]
                r["emphasis and code lose their marks, plain text stays"] = \
                    "Some bold and code, 2*3*4 and snake_case_name." in shown
                r["list items get bullets"] = "• item" in shown and "  ◦ nested" in shown and "1. first" in shown
                r["code blocks stay as written"] = shown[7:10] == ["```sh", "echo **raw**", "```"]
                r["a table ending the reply is drawn aligned"] = shown[10:16] == [
                    "┌───────┬───────┐", "│ Name  │ Count │", "├───────┼───────┤", "│ alpha │     1 │",
                    "│ beta  │    22 │", "└───────┴───────┘"]
                log.clear()
                writer = aic.MarkdownWriter(log)
                writer.feed("| a | b |\n|---|---|\n| " + "word " * 30 + "| x |\nafter\n")
                writer.finish()
                drawn = [p for p in lines(log) if p.startswith(("│", "┌", "└", "├"))]
                r["a wide table wraps its cells to fit"] = len(drawn) > 5 and all(
                    aic.cell_len(p) <= 40 for p in drawn) and "after" in lines(log)
            return r

        def make_args(**extra):
            return argparse.Namespace(
                api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=False,
                no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
                debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
                request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
                sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
                loop="", max_iterations=10, verify="", confirm_reads=False, **extra)

        async def run(args):
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            async with app.run_test(size=(100, 40)) as pilot:
                await pilot.pause(0.2)
                tab = app.tab
                tab.agent.client = fake_openai.FakeOpenAIClient([self._done(reply + "\nTASKCOMPLETE")])
                tab.agent.task_summary_enabled = False
                tab.start("go")
                end = time.monotonic() + 10
                while tab.busy() and time.monotonic() < end:
                    await pilot.pause(0.05)
                await pilot.pause(0.1)
                live = lines(tab.agent_log)
                tab.agent_log.clear()
                tab.render_history()
                return live, lines(tab.agent_log)

        for name, ok in asyncio.run(unit()).items():
            self.check(f"tui markdown: {name}", ok)
        live, restored = asyncio.run(run(make_args()))
        self.check("tui markdown: a streamed reply is rendered",
                   "Title" in live and "│ beta  │    22 │" in live and "# Title" not in live)
        self.check("tui markdown: a restored reply too", "Title" in restored and "│ beta  │    22 │" in restored)
        live, restored = asyncio.run(run(make_args(no_markdown=True)))
        self.check("tui markdown: --no-markdown shows it raw",
                   "# Title" in live and "| beta | 22 |" in live and "# Title" in restored)
        self.check("tui markdown: --no-markdown is an option",
                   aic.build_parser().parse_args(["--no-markdown"]).no_markdown)

    def test_tui_rejection_suggestion(self):
        """A suggestion typed while rejecting a command shows at once, even while
        the turn's other commands still run, and only once."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui rejection suggestion: skipped (textual missing)", True)
            return
        import asyncio
        import time
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=False,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=False)
        writes = json.dumps({"command": "rm -f aic-test-no-such-file"})  # not read-only: it asks
        batch = [fake_openai.tool_call_chunk(0, id="c1", name="execute_bash", arguments=writes),
                 fake_openai.tool_call_chunk(1, id="c2", name="execute_bash", arguments=writes),
                 fake_openai.usage_chunk(1, 1)]

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.2)
                tab = app.tab
                tab.agent.client = fake_openai.FakeOpenAIClient([batch, self._done()])
                tab.agent.task_summary_enabled = False
                log = tab.agent_log
                shown = lambda: [log._lines[i].plain for i in sorted({i for i, _, _ in log._rows})]  # noqa: E731
                tab.start("go")
                await until(pilot, lambda: type(app.screen).__name__ == "ApprovalScreen")
                await pilot.pause(0.5)  # past the dialog's key guard, and focused
                first = app.screen
                first.query_one("#approval-suggest").focus()
                await pilot.pause(0.1)
                await pilot.press(*"use tabs", "enter")
                await until(pilot, lambda: app.screen is not first and type(app.screen).__name__ == "ApprovalScreen")
                r["it shows while the next command waits"] = "    use tabs" in shown() and \
                    "↳ queued: the agent reads it at its next step" in shown()
                await pilot.pause(0.5)
                await pilot.press("y")
                await until(pilot, lambda: not tab.busy())
                await pilot.pause(0.1)
                r["once read it says so, without showing it again"] = (
                    log.plain_text.count("    use tabs") == 1 and not tab.queued_suggestions
                    and "↳ the agent read your suggestion · " in log.plain_text)
                r["detail"] = repr(shown()[-8:])
                r["the agent got it"] = any(m.get("content") == "I suggest you use tabs"
                                            for m in tab.agent.conversation_history)
            return r

        results = asyncio.run(scenario())
        detail = results.pop("detail", "")
        for name, ok in results.items():
            self.check(f"tui rejection suggestion: {name}", ok, detail)

    def test_tui_ask(self):
        """/ask toggles questions; a question waits and the next prompt answers it."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui ask: skipped (textual missing)", True)
            return
        import asyncio
        import time
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=False)
        script = [self._call("ask_user", {"question": "Tabs or spaces?"}), self._done()]

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            results = {}
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.2)
                tab, fake = app.tab, fake_openai.FakeOpenAIClient(script)
                tab.agent.client, tab.agent.task_summary_enabled = fake, False
                results["off by default"] = not tab.agent.ask_user
                await pilot.press(*"/ask", "enter")
                results["/ask turns questions on"] = tab.agent.ask_user and "Questions are ON" in tab.agent_log.plain_text
                await pilot.press(*"go", "enter")
                results["the question waits for the user"] = (
                    await until(pilot, lambda: tab.pending_question == "Tabs or spaces?") and tab.busy()
                    and len(fake.calls) == 1 and "Tabs or spaces?" in tab.agent_log.plain_text)
                await pilot.press(*"spaces", "enter")
                results["the next prompt answers it and the run goes on"] = await until(pilot, lambda: not tab.busy())
                sent = fake.calls[1]["messages"] if len(fake.calls) > 1 else []
                results["the answer is the tool result"] = any(
                    m["role"] == "tool" and m["content"] == "The user answered: spaces" for m in sent)
                await pilot.press(*"/ask off", "enter")
                results["/ask off turns them off"] = not tab.agent.ask_user
            return results

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"tui ask: {name}", ok, repr(results) if not ok else "")

    def test_tui_prompt_escape(self):
        """Esc twice within a second empties the prompt; Ctrl+Z brings the text back."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui prompt escape: skipped (textual missing)", True)
            return
        import asyncio
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=False)

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            results = {}
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.2)
                prompt = app.prompt
                await pilot.press(*"a draft")
                await pilot.press("escape")
                results["one Esc keeps the text"] = prompt.text == "a draft"
                await pilot.press("escape")
                results["a second one empties the prompt"] = prompt.text == ""
                await pilot.press("ctrl+z")
                results["Ctrl+Z brings it back"] = prompt.text == "a draft"
                await pilot.press("escape")
                await pilot.pause(1.1)
                await pilot.press("escape")
                results["two a second apart do not"] = prompt.text == "a draft"
            return results

        for name, ok in asyncio.run(scenario()).items():
            self.check(f"tui prompt escape: {name}", ok)

    @staticmethod
    def _tui_args(**overrides):
        return argparse.Namespace(**{**dict(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=False), **overrides})

    def test_tui_small_fixes(self):
        """A one-line ``` is no code block; a prompt may start with a path; a mistyped command comes back to be
        corrected; /settings with another model forgets what the old one refused and its smaller window; F7
        zooms the pane with the focus; the options' help; Ctrl+F while the log grows and is trimmed."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui fixes: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile

        async def scenario(tmp):
            app = aic.CommanderApp(self._tui_args(), aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(140, 40)) as pilot:
                await pilot.pause(0.2)
                tab, log = app.tab, app.tab.agent_log
                tab.agent.task_summary_enabled = False
                tab.agent.client = fake_openai.FakeOpenAIClient([self._done("ok\nTASKCOMPLETE")])
                tab.write_answer("Run this:\n```pip install x```\n**bold** after")
                r["```code``` on one line opens no code block"] = "pip install x\nbold after" in log.plain_text

                shot = os.path.join(tmp, "a shot.txt")
                with open(shot, "w") as f:
                    f.write("x")
                app._submit(f"{tmp}/nothing.txt what is this?")
                await pilot.pause(0.5)
                r["a prompt that starts with a path is a request"] = (
                    "Unknown command" not in log.plain_text
                    and any("what is this?" in str(m.get("content")) for m in tab.agent.conversation_history))
                exists, os.path.exists = os.path.exists, lambda path: True
                try:
                    r["a lone / is none, and a command wins over a folder of its name"] = (
                        [app._is_path(word) for word in ("/", "/session", "/Tab", "/home")] == [False, False, False, True])
                finally:
                    os.path.exists = exists
                app.prompt.set_text("/sesion")
                app.prompt.focus()
                await pilot.press("enter")
                await pilot.pause(0.1)
                r["a mistyped command is named, and back in the prompt"] = (
                    "Unknown command /sesion (did you mean /session?)" in log.plain_text and app.prompt.text == "/sesion")
                app.prompt.set_text("")

                agent = tab.agent
                agent._images_rejected = True
                aic._CONTEXT_WINDOWS[(agent.base_url, agent.model)] = 32768
                agent._fit_context_window()
                fitted = agent.max_prompt_len
                app.action_settings()
                await pilot.pause(0.1)
                shown = app.screen.query_one("#set-max_prompt_len", aic.Input).value
                app.screen.query_one("#set-model", aic.Input).value = "other-model"
                await pilot.press("enter")
                await pilot.pause(0.1)
                r["another model: images again, and the context length asked for"] = (
                    (fitted, shown, agent.max_prompt_len, agent._images_rejected) == (32768, "80000", 80000, False))

                for name, pane in (("help", tab.help), ("status", tab.status), ("tools", tab.console_log)):
                    app.show_pane(name)
                    await pilot.pause(0.05)
                    pane.focus()
                    await pilot.press("f7")
                    await pilot.pause(0.05)
                    r[f"F7 zooms the {name} pane when it has the focus"] = app.screen.maximized is pane
                    await pilot.press("f7")
                    await pilot.pause(0.05)
                r["no %% in the options' help"] = not any("%%" in text for _, text in aic.HelpPane._options())

                tools = tab.console_log
                tools.clear()
                tools.max_lines = 60
                for i in range(50):
                    tools.write_line(f"needle {i}")
                app.show_pane("tools")
                tools.focus()
                await pilot.press("ctrl+f", *"needle")
                await pilot.pause(0.1)
                find, seen = app.query_one(aic.FindBar), []
                line = lambda: tools._lines[find._at[0] - tools._dropped].plain  # noqa: E731
                seen.append((line(), find.border_subtitle.split()[0]))
                for i in range(50, 120):  # more matches come, and the oldest lines go
                    tools.write_line(f"needle {i}")
                await pilot.press("up")
                seen.append((line(), find.border_subtitle.split()[0]))
                await pilot.press("down", "down")
                seen.append((line(), find.border_subtitle.split()[0]))
                count = len(tools._lines) - 1
                first = 120 - count  # the oldest one left
                want = [("needle 49", "50/50"), ("needle 119", f"{count}/{count}"), (f"needle {first + 1}", f"2/{count}")]
                r["Ctrl+F steps through the log as it is now"] = seen == want or first <= 49 and seen == [
                    ("needle 49", "50/50"), ("needle 48", f"{49 - first}/{count}"), ("needle 50", f"{51 - first}/{count}")]
                if not r["Ctrl+F steps through the log as it is now"]:
                    r["Ctrl+F detail"] = repr((seen, want))
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                results = asyncio.run(scenario(tmp))
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
            aic._CONTEXT_WINDOWS.clear()
        for name, ok in results.items():
            self.check(f"tui fixes: {name}", ok is True, repr(ok))

    def test_tui_small_terminal(self):
        """On 80x24: every pane has its tab and the active agent's tab is in sight, a dialog shows all of itself
        (a long command, list or text scrolls or is cut inside it), lines break between items."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("small terminal: skipped (textual missing)", True)
            return
        import asyncio

        async def scenario(look):
            r = {}
            app = look(self._tui_args(auto_approve=False), aic.PromptHistory(None))
            async with app.run_test(size=(80, 24)) as pilot:
                await pilot.pause(0.2)
                tab = app.tab
                strip = lambda bar: (bar.render(), [a for start, end, a in bar._spans if end <= bar.size.width])[1]  # noqa: E731
                tab.subs[1] = {"name": "one", "number": 1, "batch": 1, "state": "complete", "started": 0.0, "ended": 1.0,
                               "steps": 1, "command": "", "read_only": False, "task": "t", "events": [], "result": ""}
                panes = app.query_one("#tabs")
                r["every pane has its tab"] = strip(panes) == [f"show_pane('{p}')" for p in (*aic._PANES[:4], "subagents")]
                tab.subs.clear()
                hints = [w.render().plain if hasattr(w.render(), "plain") else str(w.render())
                         for w in tab.status.query(aic._Rows)]
                r["the context's parts and the hints wrap inside the pane, indented"] = (
                    any("tool results" in h for h in hints) and any("shows its diff." in h for h in hints)
                    and all(line.startswith(" ") and aic.cell_len(line) <= tab.status.size.width
                            for h in hints for line in h.splitlines())
                ) or repr(hints)
                bar = str(app._status_bar.render())
                r["the status line says how commands are approved, and no idle rate"] = (
                    "approve: ask" in bar and "tok/s" not in bar and aic.cell_len(bar) <= 80 or repr(bar))
                r["the start says what asks for approval"] = "except those that only read" in " ".join(
                    tab.agent_log.plain_text.split())

                for _ in range(8):
                    await app.run_action("new_tab")
                seen = []
                for pos in (1, 5, 9):
                    await app.run_action(f"select_tab({pos})")
                    seen.append({f"select_tab({pos})", "new_tab", "tab_switcher"} <= {*strip(app.query_one("#agent-tabs"))})
                r["the active agent's tab is in sight, with + and the way to the rest"] = all(seen) or repr(seen)

                long = "write_file a.py (+60 -0)\n\n" + "\n".join(f"+line {i}" for i in range(60))
                for name, screen, box in (
                        ("a long command", aic.ApprovalScreen(long, "I will write the file now. " * 9), "#approval"),
                        ("a long plan", aic.ApprovalScreen("present_plan\n\n" + "\n".join(f"{i}. do" for i in range(40))),
                         "#approval"),
                        ("60 models", aic.ModelScreen([f"m{i}" for i in range(60)], "x", "m40"), "#models"),
                        ("the settings", aic.SettingsScreen({}), "#settings"),
                        ("30 tabs", aic.TabSwitcher(app.tabs * 4, app.tabs[-1]), "#switcher-box"),
                        ("a long prompt found", aic.ReverseSearchScreen(["find\n" + "line\n" * 50]), "#search")):
                    app.push_screen(screen)
                    await pilot.pause(0.15)
                    if box == "#search":
                        await pilot.press(*"find")
                    elif box == "#settings":
                        await pilot.press("enter")  # (an error: its line shows too)
                    await pilot.pause(0.15)
                    dialog = app.screen.query_one(box)
                    inside = all(dialog.region.contains_region(w.region) for w in dialog.children if w.display)
                    options = app.screen.query(aic.OptionList)
                    r[f"{name}: the whole dialog is in view"] = (
                        inside and dialog.region.bottom <= 24 and dialog.virtual_size.height <= dialog.size.height
                        and all(0 <= o.highlighted - o.scroll_offset.y < o.size.height for o in options)
                        or repr((dialog.region, [w.region for w in dialog.children])))
                    if name == "a long command":
                        command = app.screen.query_one("#approval-cmd")
                        await pilot.press("pagedown", "down")
                        r["the keys scroll a long command while a button has the focus"] = (
                            command.scroll_offset.y == 11 and app.focused.id == "yes" and bool(dialog.border_subtitle))
                    app.screen.dismiss(None)
                    await pilot.pause(0.05)
                inner = tab.subagent_pane.query_one(aic.OutputLog).styles
                r["the subagent's work has one line above it, no box in the box"] = (
                    not inner.border_left[0] and not inner.border_bottom[0] and bool(inner.border_top[0]))
            return r

        saved = aic.Widget.render_lines, aic.ScrollBar.renderer
        for look in (aic.CommanderApp, aic.TempleApp):
            try:
                results = asyncio.run(scenario(look))
            finally:
                aic.Widget.render_lines, aic.ScrollBar.renderer = saved
            for name, ok in results.items():
                self.check(f"small terminal ({look.__name__}): {name}", ok is True, repr(ok))

    def test_tui_shell(self):
        """The Shell tab: a taller prompt keeps the shell's lines, a full-screen program leaves nothing behind,
        and output does not move the lines being read back."""
        if not aic._TEXTUAL_AVAILABLE or aic.pyte is None or aic._IS_WINDOWS:
            self.check("tui shell: skipped (textual or pyte missing)", True)
            return
        import asyncio

        async def scenario():
            app = aic.CommanderApp(self._tui_args(), aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(120, 30)) as pilot:
                app.show_pane("shell")
                sh = app.tab.shell

                async def until(done, secs=5.0):
                    end = time.monotonic() + secs
                    while not done() and time.monotonic() < end:
                        await pilot.pause(0.05)
                    return done()
                text = lambda: "\n".join(sh._screen.display) if sh._screen else ""  # noqa: E731
                await until(lambda: sh._screen is not None)
                sh._send(b"PS1='$ '; clear; echo one-$((1+0)); echo two-$((1+1))\r")
                await until(lambda: "two-2" in text())
                app.prompt.focus()
                app.prompt.set_text("a\nb\nc\nd\ne\nf")
                await pilot.pause(0.3)
                grown = text()
                app.prompt.set_text("")
                await pilot.pause(0.3)
                r["a taller prompt keeps its lines"] = "one-1" in grown and "one-1" in text() and "two-2" in text()

                sh._send(b"printf '\\033[?1049h\\033[HFULL%s' SCREEN; sleep 0.4; printf '\\033[?1049l'; echo back-$((2+3))\r")
                during = await until(lambda: "FULLSCREEN" in text() and "one-1" not in text())
                await until(lambda: "back-5" in text())
                r["a full-screen program has the screen to itself, and leaves it as it was"] = (
                    during and "FULLSCREEN" not in text() and "one-1" in text())

                sh._send(b"seq 1001 1200; sleep 0.5; seq 2001 2020\r")
                await until(lambda: "1200" in text())
                sh._scroll_by(60)
                top = lambda: sh.render_line(0).text.strip()  # noqa: E731
                before, hint = top(), str(sh.border_subtitle)
                await until(lambda: "2020" in text())
                r["output does not move the lines being read back"] = before.isdigit() and top() == before
                r["it says how to return"] = "lines back" in hint
                await pilot.pause(0.1)
                sh.focus()
                await pilot.press("space")
                r["a key returns to the end"] = sh._scroll == 0 and not sh.border_subtitle
            return r

        for name, ok in asyncio.run(scenario()).items():
            self.check(f"tui shell: {name}", ok)

    def test_tui_repaints(self):
        """What changes is painted, and only that: a log after writes, folds and scrolling equals a full
        repaint; a pane whose text is the same is left alone; the default look repaints the rows that blink."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui repaints: skipped (textual missing)", True)
            return
        import asyncio
        import random

        async def scenario():
            r, rnd = {}, random.Random(5)
            saved = aic.Widget.render_lines, aic.ScrollBar.renderer
            app = aic.TempleApp(self._tui_args(), aic.PromptHistory(None))
            try:
                async with app.run_test(size=(100, 26)) as pilot:
                    await pilot.pause(0.3)
                    log = app.tab.agent_log
                    rows = lambda: [strip.text for strip in log.render_lines(  # noqa: E731
                        aic.Region(0, 0, log.region.width, log.region.height))]
                    differ, trail = [], []
                    for _ in range(120):
                        op, text = rnd.choice(["write"] * 6 + ["line", "line", "fold", "end", "end", "open", "up", "down"]), \
                            " ".join(rnd.choice(["alpha", "beta gamma", "x" * 50, "é漢字"]) for _ in range(rnd.randint(1, 6)))
                        trail.append(op)
                        if op == "write":
                            log.write(text + rnd.choice(["", "", "\n"]))
                        elif op == "line":
                            log.write_line(text)
                        elif op == "fold":
                            log.begin_fold(text[:20], linger=True)
                        elif op == "end":
                            log.end_fold()
                        elif op == "open":
                            log.set_open_line([(text, "bold")])
                        else:
                            log.scroll_relative(y=-4 if op == "up" else 4, animate=False, immediate=True)
                        await pilot.pause(0.01)
                        while log._anim:
                            await pilot.pause(0.02)
                        await pilot.pause(0.01)
                        painted = rows()
                        log._cache.clear()
                        log.refresh()
                        if painted != rows():
                            differ.append(trail[-4:])
                    r["a log after each write equals a full repaint"] = not differ or repr(differ[:3])

                    log.clear()
                    log.write_line("steady " * 3)
                    log.write("two ")
                    await pilot.pause(0.05)
                    painted, real = [], log.render_line
                    log.render_line = lambda y: painted.append(y) or real(y)
                    log.write("tokens")
                    await pilot.pause(0.1)
                    del log.render_line
                    r["a token repaints from its row down"] = bool(painted) and min(painted) == 1 or repr(painted)

                    app.show_pane("status")
                    await pilot.pause(0.6)
                    updates, real = [], aic.Static.update
                    aic.Static.update = lambda self, *a, **kw: updates.append(self) or real(self, *a, **kw)
                    try:
                        for _ in range(3):
                            app.tab.status.update(force=True)
                    finally:
                        aic.Static.update = real
                    r["a Status tab with nothing new is not drawn again"] = not updates or repr(updates)

                    log.write_line("it failed", "#ff8787")
                    log.write_line("plain bold", "bold #e5e5e5")
                    app.prompt.focus()
                    colors = {"it failed": set(), "Prompt": set(), "plain bold": set()}
                    for _ in range(14):
                        await pilot.pause(0.07)
                        for strip in app.screen._compositor.render_strips(app.size):
                            for name, seen in colors.items():
                                seen.update(seg.style.color.name for seg in strip if name in seg.text)
                    r["a warning and the Prompt title blink, other lines do not"] = (
                        [len(seen) for seen in colors.values()] == [2, 2, 1]) or repr(colors)
                    row = next(y for y, text in enumerate(rows()) if "it failed" in text)
                    await pilot.pause(0.3)
                    r["only their rows are painted for it"] = aic._TosBlink.rows.get(log) == {row} or repr(aic._TosBlink.rows)
                    app.app_focus = False
                    await pilot.pause(0.6)
                    r["nothing blinks while another window has the focus"] = aic._TosBlink.on is False
            finally:
                aic.Widget.render_lines, aic.ScrollBar.renderer = saved
            return r

        for name, ok in asyncio.run(scenario()).items():
            self.check(f"tui repaints: {name}", ok is True, repr(ok))

    def test_tui_status(self):
        """The Status tab: changed files (file tools and, via git, commands) with
        diffs, jobs, the context, folding, tab badges, the session and /clear."""
        if not aic._TEXTUAL_AVAILABLE or not shutil.which("git"):
            self.check("tui status: skipped (textual or git missing)", True)
            return
        import asyncio
        import subprocess
        import tempfile
        import time
        repo = tempfile.mkdtemp()
        git = ["git", "-c", "user.email=t@t", "-c", "user.name=t"]
        with open(os.path.join(repo, "config.yml"), "w") as f:
            f.write("port: 8001\ncache: 4096\n")
        for cmd in (["init", "-q"], ["add", "."], ["commit", "-qm", "init"]):
            subprocess.run(git + cmd, cwd=repo, check=True)
        session = os.path.join(repo, ".aicsession")
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session=session, session_file=session, instance_number=1, session_msg="[SESSION] test",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=False)
        script = [self._call("write_file", {"path": "notes.md", "content": "one\ntwo\n"}),
                  self._call("write_file", {"path": "docs/guide/intro.md", "content": "hi\n"}, id="c1b"),
                  self._call("execute_bash", {"command": "sed -i s/8001/8003/ config.yml"}, id="c2"),
                  self._call("execute_bash", {"command": "sleep 1; echo bg-line", "background": True}, id="c3"),
                  self._done()]

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(140, 40)) as pilot:
                await pilot.pause(0.2)
                tab = app.tab
                status, bar = tab.status, app.query_one("#tabs")
                tab.agent.client, tab.agent.task_summary_enabled = fake_openai.FakeOpenAIClient(script), False
                tab.agent.cwd = tab.agent.start_cwd = repo
                r["Status is the default tab, then Shell and Tools"] = (
                    tab.pane == "status" and status.display and bar.build(80).plain.startswith(" Status   Shell   Tools "))
                await pilot.press(*"go", "enter")
                await until(pilot, lambda: not tab.busy())
                await pilot.pause(0.6)
                top, rest, leaf = (status.query_one(c) for c in (".changes-rows", ".changes-rest", ".diff"))
                rows = top.render().plain.splitlines()
                r["file-tool and command changes are listed"] = (
                    "notes.md" in rows[3] and "+2 −0 · new" in rows[3] and "config.yml" in rows[2]
                    and "+1 −1 · bash" in rows[2])
                r["they show as a tree, folders first"] = (
                    rows[0].startswith(" ▾ docs/guide/") and rows[1].startswith("   ● intro.md"))
                r["Tools is marked when it has news"] = "Tools ●" in bar.render().plain
                await pilot.click(top, offset=(3, 2))
                await pilot.pause(0.5)
                diff = leaf.plain_text
                r["a click unrolls the diff under the file"] = (
                    status.diff_path == os.path.join(repo, "config.yml") and "-port: 8001" in diff
                    and "+port: 8003" in diff and leaf.display and leaf.styles.height.value >= 3
                    and "config.yml" in top.render().plain.splitlines()[-1] and "notes.md" in rest.render().plain)
                await pilot.press("escape")
                await pilot.pause(0.4)
                r["Esc rolls it up"] = (status.diff_path is None and not leaf.display and not rest.display
                                        and "notes.md" in top.render().plain)
                await pilot.click(top, offset=(3, 0))
                await pilot.pause(0.2)
                r["a click on a folder folds it"] = (top.render().plain.startswith(" ▸ docs/guide/ · 1 file")
                                                     and "intro.md" not in top.render().plain)
                jobs = status.query_one(".jobs")
                r["a background job shows with its output"] = "job 1" in jobs.render().plain
                await until(pilot, lambda: "✓ job 1 · exit 0" in jobs.render().plain, 5)
                r["a finished job shows its exit"] = "✓ job 1 · exit 0" in jobs.render().plain
                context = status.query_one(".context").render().plain
                r["the context shows its parts and the last reply"] = (
                    "system" in context and "tool results" in context and "last reply:" in context
                    and "of 60.0k" in status.query_one(".head-context").render().plain)
                await pilot.click(status.query_one(".context"), offset=(3, 1))
                r["a click on the context lists every message"] = await until(
                    pilot, lambda: type(app.screen).__name__ == "ContextScreen", 3)
                await pilot.press("escape")
                await pilot.pause(0.2)
                await pilot.click(status.query_one(".head-jobs"), offset=(4, 0))
                await pilot.pause(0.2)
                r["a click on a section title folds it"] = not jobs.display and "▸ Jobs" in \
                    status.query_one(".head-jobs").render().plain
                await pilot.press("f3")
                await pilot.pause(0.1)
                await pilot.press("f3")
                await pilot.pause(0.1)
                r["F3 cycles to Shell, then Tools, which clears its mark"] = (
                    tab.pane == "tools" and tab.console_log.display and "Tools ●" not in bar.build(80).plain)
                tab.agent.client = fake_openai.FakeOpenAIClient(
                    [self._call("write_file", {"path": "more.md", "content": "x\n"}), self._done()])
                await pilot.press(*"more", "enter")
                await until(pilot, lambda: not tab.busy())
                await pilot.pause(0.2)
                r["Status counts files changed out of sight"] = "Status (1)" in bar.build(80).plain
                saved = aic.read_session_file(session)[0].get("changes") or {}
                r["the changes are saved with the session"] = (
                    saved.get(os.path.join(repo, "config.yml"), {}).get("before") == "port: 8001\ncache: 4096\n"
                    and saved.get(os.path.join(repo, "notes.md"), {}).get("before") is None)
                await pilot.press("f3")
                await pilot.pause(0.2)
                from rich.console import Console
                console = Console(width=200, record=True, file=io.StringIO())
                for widget in tab.help.query(aic.Static):
                    console.print(widget.content)
                shown = console.export_text()
                r["F3 goes on to Help: version, home page, tutorial, keys and options"] = (
                    tab.pane == "help" and tab.help.display and not tab.console_log.display
                    and f"Temple Agent {aic.__version__}" in shown and aic._REPO_URL in shown
                    and "Getting started" in shown and "/closetab" in shown and "--auto-approve" in shown)
                r["Help scrolls"] = tab.help.max_scroll_y > 0
                opened = []
                app.open_link = opened.append
                await pilot.click(f"#help-pane-{tab.uid} .url")
                r["a click on the address opens it"] = opened == [aic._REPO_URL]
                del app.open_link
                await pilot.press("f3")
                await pilot.pause(0.1)
                r["and back to Status"] = tab.pane == "status" and status.display and not tab.help.display
                await pilot.press(*"/clear", "enter")
                await pilot.pause(0.5)
                r["/clear forgets them"] = (not tab.agent.changes and tab.pane == "status"
                                            and "none yet" in status.query_one(".head-changes").render().plain)
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
            saver = self.make_commander(session_file=session)
            saver.conversation_history = [{"role": "user", "content": "hi"}]
            saver.changes = {"/x": {"before": "a", "via": "bash"}}
            saver.save_session("t")
            fresh = self.make_commander(session_file=session)
            results["changes come back with the session"] = (
                fresh.load_session(notify=False) and list(fresh.changes) == ["/x"]
                and (fresh.changes["/x"]["before"], fresh.changes["/x"]["via"]) == ("a", "bash"))
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
            shutil.rmtree(repo, ignore_errors=True)
        for name, ok in results.items():
            self.check(f"tui status: {name}", ok, repr(results) if not ok else "")

    def test_git_changes_many_untracked(self):
        """Command changes are still found when a repository has more untracked
        files than git status is asked to list: the largest untracked directory
        is left out, never the one holding the working directory."""
        if not shutil.which("git"):
            self.check("git changes: skipped (git missing)", True)
            return
        import tempfile
        repo = os.path.realpath(tempfile.mkdtemp())
        try:
            for d in ("work/proj", "junk"):
                os.makedirs(os.path.join(repo, d))
            for p in ("a.txt", "work/proj/old.txt"):
                with open(os.path.join(repo, p), "w") as f:
                    f.write("x\n")
            for n in range(60):
                open(os.path.join(repo, "junk", str(n)), "w").close()
            git = ["git", "-c", "user.email=t@t", "-c", "user.name=t"]
            for cmd in (["init", "-q"], ["add", "a.txt"], ["commit", "-qm", "init"]):
                subprocess.run(git + cmd, cwd=repo, check=True)
            agent = self.make_commander()
            agent.cwd = agent.start_cwd = os.path.join(repo, "work", "proj")
            agent._STATUS_LIMIT = 40
            for command in ("echo y > new.txt; mkdir __pycache__; echo c > __pycache__/m.cpython-312.pyc", "rm old.txt",
                            "mkdir sub && echo z > sub/f.txt", "rm ../../a.txt"):
                state = agent._git_state(agent.cwd)
                agent.execute_bash_command(command)
                agent._note_git_changes(state)
            got = {os.path.relpath(p, repo): c["before"] for p, c in agent.changes.items()}
            self.check("git changes: the largest untracked directory is left out",
                       state is not None and state[3] == ("junk/",), repr(state and state[3]))
            self.check("git changes: files created and deleted in untracked directories are found, not Python's caches",
                       got == {"work/proj/new.txt": None, "work/proj/old.txt": "x\n",
                               "work/proj/sub/f.txt": None, "a.txt": "x\n"}, repr(got))
        finally:
            shutil.rmtree(repo, ignore_errors=True)

    def test_git_changes_staged_rename(self):
        """git mv: the new path is a new file and the old one is listed as gone (git status
        reports a staged rename as one entry followed by the original path)."""
        if not shutil.which("git"):
            self.check("git rename: skipped (git missing)", True)
            return
        import tempfile
        repo = os.path.realpath(tempfile.mkdtemp())
        try:
            with open(os.path.join(repo, "old.txt"), "w") as f:
                f.write("mv me\n")
            git = ["git", "-c", "user.email=t@t", "-c", "user.name=t"]
            for cmd in (["init", "-q"], ["add", "old.txt"], ["commit", "-qm", "init"]):
                subprocess.run(git + cmd, cwd=repo, check=True)
            agent = self.make_commander()
            agent.cwd = agent.start_cwd = repo
            for command in ("git mv old.txt new.txt", "echo more >> new.txt"):
                state = agent._git_state(agent.cwd)
                agent.execute_bash_command(command)
                agent._note_git_changes(state)
            got = {os.path.relpath(p, repo): c["before"] for p, c in agent.changes.items()}
            self.check("git rename: the old path is listed as changed, with its text",
                       got == {"new.txt": None, "old.txt": "mv me\n"}, repr(got))
        finally:
            shutil.rmtree(repo, ignore_errors=True)

    def test_git_changes_cost(self):
        """Commands that only read take no git status; the files of a commit made or checked out by a command
        get their old texts from two git processes, however many they are."""
        import tempfile
        if not shutil.which("git"):
            self.check("git changes cost: skipped (git missing)", True)
            return
        with tempfile.TemporaryDirectory() as tmp:
            repo = os.path.realpath(tmp)
            git = ["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@t"]
            files = {f"d {i % 3}/f{i}.txt": f"old {i}\n" for i in range(40)} | {"é.txt": "caf\u00e9\n", "empty": ""}
            for name, text in files.items():
                os.makedirs(os.path.dirname(os.path.join(repo, name)), exist_ok=True)
                with open(os.path.join(repo, name), "w", encoding="utf-8") as f:
                    f.write(text)
            with open(os.path.join(repo, "bin"), "wb") as f:
                f.write(b"\x00\xff")
            for step in (["init", "-q", "."], ["add", "-A"], ["commit", "-qm", "one"]):
                subprocess.run([*git, *step], check=True, capture_output=True)
            c = self.make_commander()
            c.track_changes, c.cwd, c.start_cwd = True, repo, repo
            calls, real = [], c._git
            c._git = lambda root, *a, **kw: (calls.append(a[0]), real(root, *a, **kw))[1]
            run = lambda command: c._run_command("t", "execute_bash", command, {}, [])  # noqa: E731
            run("ls; cat empty")
            self.check("git changes cost: a command that only reads runs no git", not calls, repr(calls))
            run("for f in d*/* é.txt empty bin; do echo new > \"$f\"; done; rm 'd 0/f0.txt'; echo x > added; git add -A; "
                "git -c user.name=t -c user.email=t@t commit -qm two")
            got = {os.path.relpath(p, repo): change["before"] for p, change in c.changes.items()}
            self.check("git changes cost: every file's text before the commit", got == {**files, "bin": False, "added": None},
                       repr({k: v for k, v in got.items() if v != files.get(k)}))
            self.check("git changes cost: two git processes read them", calls.count("cat-file") == 2 and "show" not in calls,
                       repr(calls))
            c._TEXTS_LIMIT, c.changes = 20, {}
            run("git checkout -q HEAD~1")
            kept = [change["before"] for change in c.changes.values() if isinstance(change["before"], str)]
            self.check("git changes cost: what they add to the session has a limit", len(c.changes) == 44
                       and 0 < sum(map(len, kept)) <= 20, repr(kept))

    # ------------------------------------------------------------------ #
    # /undo and /sessions                                                #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _script(*turns):
        """LLM replies: each of *turns* a list of (tool, arguments) calls, then task_complete."""
        return [[fake_openai.tool_call_chunk(i, id=f"c{n}_{i}", name=name, arguments=json.dumps(args))
                 for i, (name, args) in enumerate(turn)] + [fake_openai.usage_chunk(10, 1)]
                for n, turn in enumerate([*turns, [("task_complete", {"summary": "ok"})]])]

    def _asker(self, folder, **settings):
        """(an agent working in *folder*, ask(prompt, *turns): a request to it with a scripted model)."""
        c, _ = self.make_fake_commander(persist_history=True, session_file=os.path.join(folder, ".aicsession"),
                                        auto_approve=True, **settings)
        c.cwd = c.start_cwd = folder

        def ask(prompt, *turns):
            c.client = fake_openai.FakeOpenAIClient(self._script(*turns))
            return c.run(prompt)
        return c, ask

    @staticmethod
    def _files(folder):
        """name -> (content, permissions; a symbolic link: its target) of what is in *folder*, sessions and git aside."""
        found = {}
        for top, folders, files in os.walk(folder):
            folders[:] = [d for d in folders if d not in (".git", ".aicsessions")]
            for path in (os.path.join(top, f) for f in files if not f.startswith(".aicsession")):
                with open(path, "rb") as f:
                    found[os.path.relpath(path, folder)] = (os.readlink(path) if os.path.islink(path)
                                                            else (f.read(), os.stat(path).st_mode & 0o777))
        return found

    @staticmethod
    def _repository(folder):
        """git init in *folder* and a commit of what is there; returns a function running git in it."""
        def git(*args):
            return subprocess.run(["git", "-C", folder, "-c", "user.name=t", "-c", "user.email=t@t", *args],
                                  check=True, capture_output=True, text=True).stdout
        git("init", "-q")
        git("add", "-A")
        git("commit", "-qm", "one")
        return git

    def test_undo_files(self):
        """/undo puts files back as they were before a request, whatever changed them (file tools, commands,
        a commit), in a repository and outside one; undoing the undo brings the changes back."""
        import tempfile
        bash = lambda command: ("execute_bash", {"command": command})  # noqa: E731
        write = lambda path, text: ("write_file", {"path": path, "content": text})  # noqa: E731
        for kind in ("git", "folder"):
            if kind == "git" and not shutil.which("git"):
                continue
            with tempfile.TemporaryDirectory() as tmp:
                d, old = os.path.realpath(tmp), os.umask(0o022)  # (git recreates files with the umask's permissions)
                try:
                    for name, text in {"a.py": "one\ntwo\n", "sub/deep/f.txt": "deep\n", "crlf.txt": "x\r\ny\r\n",
                                       "run.sh": "#!/bin/sh\necho hi\n", "é ü.txt": "caf\u00e9\n"}.items():
                        os.makedirs(os.path.dirname(os.path.join(d, name)), exist_ok=True)
                        with open(os.path.join(d, name), "w", encoding="utf-8", newline="") as f:
                            f.write(text)
                    os.chmod(os.path.join(d, "run.sh"), 0o755)
                    git = self._repository(d) if kind == "git" else None
                    with open(os.path.join(d, "mine.txt"), "w") as f:  # untracked, private
                        f.write("mine\n")
                    os.chmod(os.path.join(d, "mine.txt"), 0o600)
                    c, ask = self._asker(d)
                    was = [self._files(d)]
                    ask("one", [write("new.py", "1\n")],
                        [("edit_file", {"path": "a.py", "old_string": "two", "new_string": "TWO"})],
                        [bash("echo more >> mine.txt")])
                    was.append(self._files(d))
                    ask("two", [bash("sed -i s/1/2/ new.py; rm run.sh mine.txt 'é ü.txt'; echo z >> crlf.txt; rm -r sub")],
                        [bash("echo again >> a.py")])
                    was.append(self._files(d))
                    ask("three", [bash("mkdir sub; mv a.py sub/deep; echo new > run.sh")]
                        + [bash("git add -A; git -c user.name=t -c user.email=t@t commit -qm two")] * bool(git))
                    was.append(self._files(d))
                    order = [(2, 2), (3, 3), (0, 0), (5, 3), (6, 0), (1, 1)]  # (log entry undone, the state it leads to)
                    for step, (index, state) in enumerate(order):
                        line, _ = c.undo(index, False)
                        got = self._files(d)
                        self.check(f"undo ({kind}) {step}: the files are as they were before request {index + 1}"
                                   if index < 3 else f"undo ({kind}) {step}: an undo is undone",
                                   got == was[state], f"{line}\n{ {k: (got.get(k), was[state].get(k)) for k in {*got, *was[state]} if got.get(k) != was[state].get(k)} }")
                    self.check(f"undo ({kind}): the model is told", c.conversation_history[-1]["content"].startswith("[UNDO] ")
                               and 'before this request: "two"' in c.conversation_history[-1]["content"],
                               c.conversation_history[-1]["content"])
                    if aic._TEXTUAL_AVAILABLE:
                        changed = [os.path.relpath(p, d) for p, ch in c.changes.items()
                                   if aic.StatusPane._measure(ch["before"], p)]
                        self.check(f"undo ({kind}): files as they were before leave the list of changes",
                                   sorted(changed) == ["a.py", "mine.txt", "new.py"], repr(changed))
                finally:
                    os.umask(old)

    def test_undo_spares(self):
        """What /undo must leave alone: files it could not bring back (binary ones, links), files that were there
        before (ignored by git until a command changed .gitignore), session files; and it says so."""
        import tempfile
        bash = lambda command, **more: ("execute_bash", {"command": command, **more})  # noqa: E731
        with tempfile.TemporaryDirectory() as tmp:
            d = os.path.realpath(tmp)

            def put(name, data):
                with open(os.path.join(d, name), "wb") as f:
                    f.write(data)
            for name, data in {".gitignore": b"secret.env\n", "secret.env": b"KEY=1\n", "a.txt": b"a\n", "b.txt": b"b\n",
                               "photo.png": b"\x89PNG\xff"}.items():
                put(name, data)
            os.symlink("a.txt", os.path.join(d, "link"))
            os.symlink("a.txt", os.path.join(d, "gone"))
            if shutil.which("git"):
                self._repository(d)
            c, ask = self._asker(d)
            time.sleep(0.05)  # (older than the command: by the time of their last change)
            ask("trick", [bash("rm .gitignore; git rm -q --cached b.txt")])
            names = lambda cp: sorted(os.path.relpath(p, d) for p in cp["files"])  # noqa: E731
            self.check("undo spares: a file that was only new to git is not taken for a new one",
                       "secret.env" not in names(c.checkpoints[0]) and c.changes.get(os.path.join(d, "b.txt"), {}).get(
                           "before", "b\n") == "b\n", repr(names(c.checkpoints[0])))
            ask("binaries and links", [bash("printf '\\xff\\xfe' > plot.bin; printf '\\xff' >> photo.png; ln -sf b.txt link; "
                                            "rm gone; echo a2 >> a.txt; echo '{}' > .aicsession7")])
            line, _ = c.undo(1, False)
            got = self._files(d)
            self.check("undo spares: binary files stay as they are, the text is back",
                       got["plot.bin"][0] == b"\xff\xfe" and got["photo.png"][0] == b"\x89PNG\xff\xff"
                       and got["a.txt"][0] == b"a\n", line)
            self.check("undo spares: a changed link stays, a deleted one is a link again",
                       got["link"] == "b.txt" and got.get("gone") == "a.txt", f"{line} {got}")
            self.check("undo spares: they are named", all(name in line.partition("not put back: ")[2]
                                                          for name in ("plot.bin", "photo.png", "link")), line)
            self.check("undo spares: another tab's session file is not the command's work",
                       os.path.exists(os.path.join(d, ".aicsession7")) and ".aicsession7" not in line, line)
            # A folder in a file's place, a file that cannot be written, one somebody deleted meanwhile
            ask("shapes", [bash("rm a.txt; mkdir a.txt; echo x > a.txt/in; echo b2 > b.txt; echo n > new.txt")])
            os.unlink(os.path.join(d, "new.txt"))
            self.check("undo spares: a file that is as it was is not listed",
                       "new.txt" not in [os.path.basename(row[0]) for row in c.undo_files(len(c.checkpoints) - 1)])
            line, _ = c.undo(len(c.checkpoints) - 1, False)
            self.check("undo: a folder that took a file's place makes room for it",
                       self._files(d)["a.txt"][0] == b"a\n" and self._files(d)["b.txt"][0] == b"b\n", line)
            # Commands nothing is known about are counted
            c.track_changes = False
            ask("unseen", [bash("echo u > unseen.txt"), bash("sleep 0.01", background=True), bash("ls")])
            self.check("undo: commands whose changes are not followed are counted, those that only read are not",
                       c.checkpoints[-1]["unseen"] == 2, repr(c.checkpoints[-1]))
            c.track_changes = True
            c._FOLDER_LIMIT = 3
            with tempfile.TemporaryDirectory() as big:
                for n in range(9):
                    open(os.path.join(big, str(n)), "w").close()
                self.check("undo: a folder with too many files is not looked at", c._git_state(big) is None
                           and os.path.realpath(big) in c._unwatched)
            # git that does not answer: what a file was stays unknown (never "it did not exist": undo deletes those)
            real = c._git
            c._git = lambda root, *a, **kw: None if a[0] == "cat-file" else real(root, *a, **kw)
            self.check("undo: an old text git does not give is unknown, not a new file",
                       c._git_texts(d, "HEAD", [os.path.join(d, "a.txt")]) == {os.path.join(d, "a.txt"): False})
            c._cleanup()

    def test_undo_conversation(self):
        """/undo takes the conversation back too: to before the request, whose text it returns; all of it is put
        away first. After a compaction only the files go back."""
        import tempfile
        write = lambda path, text: ("write_file", {"path": path, "content": text})  # noqa: E731
        said = lambda c: [aic._content_text(m["content"]) for m in c.conversation_history if m["role"] == "user"]  # noqa: E731
        with tempfile.TemporaryDirectory() as tmp:
            d = os.path.realpath(tmp)
            c, ask = self._asker(d)
            ask("make one", [write("one.txt", "1\n")])
            c.task_summary, first_id = "Make one", c.session_id
            os.mkdir(os.path.join(d, "sub"))
            c.plan_mode, c.sink.confirm = True, lambda command, **_kw: "y"  # (the second one starts in plan mode)
            ask("make two", [("present_plan", {"plan": "two"})], [write("two.txt", "2\n")], [write("one.txt", "11\n")],
                [("todo", {"items": [{"text": "x", "status": "pending"}]})], [("execute_bash", {"command": "cd sub"})])
            c.plan_mode = False
            ask("and three", [write("three.txt", "3\n")])
            line, text = c.undo(1, True)
            self.check("undo conversation: back to before the request, which is returned",
                       said(c)[0] == "make one" and "[PLAN MODE ON]" in said(c)[1] and len(said(c)) == 2
                       and text == "make two", f"{said(c)} {text!r}")
            self.check("undo conversation: the files too", self._files(d).keys() == {"one.txt"}, line)
            self.check("undo conversation: the task list, directory, title and plan mode of then",
                       c.todos == [] and c.cwd == d and c.task_summary == "Make one" and c.initial_prompt == "make one"
                       and c.plan_mode and c._plan_told, repr((c.todos, c.cwd, c.task_summary, c.plan_mode)))
            kept = [row for row in aic.saved_conversations(c.session_file) if row["archived"]]
            data = aic.read_session_file(kept[0]["path"])[0]
            self.check("undo conversation: all of it was put away, with a note on what the files are now",
                       len(kept) == 1 and data["session_id"] == first_id != c.session_id
                       and [m["content"] for m in data["messages"] if m["role"] == "user"][-1].startswith("[UNDO]"),
                       repr(kept))
            self.check("undo conversation: the requests taken back are not offered again",
                       [cp["prompt"] for cp in c.checkpoints if not cp["hidden"]] == ["make one", "undo: make two"])
            c.undo(3, False)
            self.check("undo conversation: the files can still go forward again",
                       self._files(d).keys() == {"one.txt", "sub/three.txt", "two.txt"}, repr(self._files(d).keys()))
            c.plan_mode = False
            c.undo(0, True)
            self.check("undo conversation: before the first request it is empty", c.conversation_history == []
                       and self._files(d) == {}, repr(c.conversation_history))
            ask("fresh start", [write("x.txt", "x\n")])
            self.check("undo conversation: the next request starts a new one", said(c) == ["fresh start"], repr(said(c)))
            c.compress_algorithm, c.max_prompt_len = "truncate", 3000
            ask("long", [("execute_bash", {"command": "seq 1 3000"})], [("execute_bash", {"command": "seq 1 3000"})],
                [write("y.txt", "y\n")])
            before = len(c.conversation_history)
            self.check("undo conversation: a compaction leaves no way back for it",
                       all(c.rewind_index(cp) < 0 for cp in c.checkpoints))
            line, text = c.undo(len(c.checkpoints) - 1, True)
            self.check("undo conversation: the files go back even so", text == "" and "y.txt" not in self._files(d)
                       and len(c.conversation_history) == before + 1, line)

    def test_undo_log_saved(self):
        """The /undo log comes back with the session; texts are not written twice; what does not fit together in a
        file edited by hand is left out; the log stays small."""
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            d = os.path.realpath(tmp)
            c, ask = self._asker(d)
            with open(os.path.join(d, "f.txt"), "w") as f:
                f.write("original text\n")
            for n in range(3):
                ask(f"request {n}", [("write_file", {"path": "f.txt", "content": f"version {n}\n"})])
            with open(c.session_file, encoding="utf-8") as f:
                raw = f.read()
            self.check("undo log: a file's first text is in the session once", raw.count("original text") == 1 + raw.count(
                "-original text"), str(raw.count("original text")))
            again, ask = self._asker(d)
            again.load_session(notify=False)
            same = lambda a, b: [(x["prompt"], x["files"], x["cwd"], a.rewind_index(x)) for x in a.checkpoints] == [  # noqa: E731
                (x["prompt"], x["files"], x["cwd"], b.rewind_index(x)) for x in b.checkpoints]
            self.check("undo log: it comes back with the session", same(c, again) and len(again.checkpoints) == 3)
            again.undo(1, True)
            with open(os.path.join(d, "f.txt")) as f:
                self.check("undo log: an undo after a restart", f.read() == "version 0\n"
                           and sum(m["role"] == "user" for m in again.conversation_history) == 1)
            data = json.loads(raw)
            del data["messages"][1:4]  # (the links to the requests' messages point elsewhere now)
            data["checkpoints"] += ["x", {"files": 3}, {"files": {"a": 5, "b": None}, "prompt": 7, "time": "now"}]
            with open(c.session_file, "w", encoding="utf-8") as f:
                json.dump(data, f)
            again, ask = self._asker(d)
            ok = again.load_session(notify=False)
            self.check("undo log: an edited file: wrong links and entries are left out", ok and len(again.checkpoints) == 4
                       and all(again.rewind_index(cp) < 0 for cp in again.checkpoints)
                       and again.checkpoints[-1]["files"] == {"b": None}, repr(again.checkpoints[-1]))
            again._TEXTS_LIMIT = 100
            for n in range(4):
                ask(f"big {n}", [("write_file", {"path": "f.txt", "content": f"{n}" * 90})])
            self.check("undo log: the oldest entries go when their texts get large",
                       [cp["prompt"] for cp in again.checkpoints][-2:] == ["big 2", "big 3"] and len(again.checkpoints) < 5,
                       repr([cp["prompt"] for cp in again.checkpoints]))

    def test_saved_conversations(self):
        """Conversations are put away in .aicsessions/, out of git's sight, the latest 50; /sessions lists them
        with the session files."""
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            d = os.path.realpath(tmp)
            c, ask = self._asker(d)
            self.check("sessions: an empty conversation is not put away", c.archive_session("t")
                       and not os.path.exists(os.path.join(d, ".aicsessions")))
            ask("a request", [("execute_bash", {"command": "true"})])
            c.task_summary = "The title"
            for _ in range(2):  # (the same id twice: neither is overwritten)
                c.archive_session("t")
            rows = aic.saved_conversations(c.session_file)
            self.check("sessions: the saved ones are listed, with title and size",
                       [(r["archived"], r["messages"]) for r in rows] == [(False, 6), (True, 6), (True, 6)]
                       and rows[1]["title"] == "The title" and abs(rows[1]["when"] - time.time()) < 60, repr(rows))
            if shutil.which("git"):
                subprocess.run(["git", "-C", d, "init", "-q"], check=True)
                seen = subprocess.run(["git", "-C", d, "status", "--porcelain", "-uall"], capture_output=True, text=True).stdout
                self.check("sessions: git does not see them", ".aicsessions" not in seen, seen)
            keep, aic._ARCHIVE_KEEP = aic._ARCHIVE_KEEP, 3
            try:
                for n in range(4):
                    c.session_id = f"id {n}/x"
                    c.archive_session("t")
                    os.utime(aic.glob.glob(os.path.join(d, ".aicsessions", f"id_{n}_x*"))[0], (n + 10, n + 10))
            finally:
                aic._ARCHIVE_KEEP = keep
            left = sorted(f for f in os.listdir(os.path.join(d, ".aicsessions")) if f.endswith(".json"))
            self.check("sessions: the oldest go", len(left) == 3 and "id_3_x.json" in left, repr(left))
            ids = {aic._new_session_id() for _ in range(50)}
            self.check("sessions: ids made in the same second differ", len(ids) > 45)
            c.session_file = os.path.join(d, "no", "such", "dir", "s")
            os.chmod(d, 0o500)
            try:
                self.check("sessions: a conversation that cannot be kept is reported", os.geteuid() == 0
                           or not c.archive_session("t"))
            finally:
                os.chmod(d, 0o700)
            other = os.path.join(d, ".aicsession")
            first, n = aic.acquire_session_file(other, empty=True)
            self.check("sessions: a new tab never takes a file with a conversation", n == 2 and first == other + "2", first)
            aic.release_session_lock(first)

    def test_tui_undo(self):
        """/undo in the TUI: the dialog lists the requests and what going back does; F puts back only the files,
        Enter the conversation too, with the request's text back in the prompt."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui undo: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        tmp = os.path.realpath(tempfile.mkdtemp())
        make_args, release_all, _answer, _command, fake, until, _bar, _base = self._tabs_kit(tmp)
        write = lambda path, text: [("write_file", {"path": path, "content": text})]  # noqa: E731

        async def scenario():
            app = aic.TempleApp(make_args(auto_approve=True), aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(80, 24)) as pilot:
                await pilot.pause(0.2)
                tab, dialog = app.tab, lambda: type(app.screen).__name__ == "UndoScreen"
                tab.agent.cwd = tab.agent.start_cwd = tmp

                async def ask(text, *turns):
                    fake(tab, self._script(*turns))
                    app._submit(text)
                    await until(pilot, lambda: not tab.busy() and tab.thread is None)
                app._slash_command("/undo")
                r["nothing to undo at first"] = not dialog() and "Nothing to undo" in tab.agent_log.plain_text
                await ask("first request", write("a.txt", "1\n"))
                await ask("second request", write("a.txt", "2\n"), write("b.txt", "b\n"))
                with open(os.path.join(tmp, "b.txt"), "a") as f:
                    f.write("by the user\n")
                tab.busy = lambda: True
                app._slash_command("/undo")
                r["not while the agent works"] = not dialog() and "Stop the agent" in tab.agent_log.plain_text
                del tab.busy
                app._slash_command("/undo")
                await until(pilot, dialog)
                await pilot.pause(0.1)
                shown = lambda: str(app.screen.query_one("#undo-files").render())  # noqa: E731
                r["the dialog shows what happens to each file"] = (
                    "restore  a.txt" in shown() and "delete  b.txt  changed since, not by the agent" in shown()
                    and "F only the files" in shown())
                await pilot.press("enter")
                r["an Enter right after it opens is ignored"] = dialog()
                await pilot.pause(0.45)
                await pilot.press("f")
                await until(pilot, lambda: not dialog())
                await pilot.pause(0.1)
                r["F: only the files"] = (self._files(tmp) == {"a.txt": self._files(tmp)["a.txt"]}
                                          and self._files(tmp)["a.txt"][0] == b"1\n" and app.prompt.text == ""
                                          and "Undone" in tab.agent_log.plain_text
                                          and sum(m["role"] == "user" for m in tab.agent.conversation_history) == 3)
                app._slash_command("/undo")
                await until(pilot, dialog)
                await pilot.pause(0.45)
                r["the undo can be undone"] = "recreate  b.txt" in shown() and "Enter the files" in shown()
                await pilot.press("enter")
                await until(pilot, lambda: not dialog())
                r["files are back again"] = self._files(tmp).keys() == {"a.txt", "b.txt"}
                app.prompt.set_text("typed")
                app._slash_command("/undo")
                await until(pilot, dialog)
                await pilot.pause(0.45)
                await pilot.press("down", "down", "enter")  # (redo, undo, second request)
                await until(pilot, lambda: not dialog())
                await pilot.pause(0.1)
                r["Enter: the conversation too, its request in the prompt before what was typed"] = (
                    app.prompt.text == "second request\ntyped" and self._files(tmp).keys() == {"a.txt"}
                    and [m["content"] for m in tab.agent.conversation_history if m["role"] == "user"] == ["first request"]
                    and "second request" not in tab.agent_log.plain_text.partition("restored session")[0])
                r["the Status pane has an undo button"] = "undo…" in tab.status.query_one(".head-changes").render().plain
            return r
        try:
            results = asyncio.run(scenario())
        finally:
            release_all()
            shutil.rmtree(tmp, ignore_errors=True)
        for name, ok in results.items():
            self.check(f"tui undo: {name}", ok, repr(results) if not ok else "")

    def test_tui_sessions(self):
        """/sessions in the TUI: a cleared conversation and a closed tab's are listed, resumed (in an empty tab, or a
        new one), forked and deleted."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui sessions: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        tmp = os.path.realpath(tempfile.mkdtemp())
        make_args, release_all, _answer, _command, fake, until, _bar, base = self._tabs_kit(tmp)

        async def scenario():
            app = aic.CommanderApp(make_args(auto_approve=True), aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(100, 30)) as pilot:
                await pilot.pause(0.2)
                dialog = lambda: type(app.screen).__name__ == "SessionsScreen"  # noqa: E731
                said = lambda tab: [m["content"] for m in tab.agent.conversation_history if m["role"] == "user"]  # noqa: E731

                async def ask(text):
                    tab = app.tab
                    fake(tab, self._script())
                    app._submit(text)
                    await until(pilot, lambda: not tab.busy() and tab.thread is None)

                async def listed():
                    app._slash_command("/sessions")
                    await until(pilot, dialog)
                    await pilot.pause(0.05)
                    return [(row.get("tab"), row["title"]) for row in app.screen.rows]
                await ask("about pears")
                app._slash_command("/clear")
                await pilot.pause(0.1)
                r["/clear says where the conversation is"] = "/sessions" in app.agent_log.plain_text and not said(app.tab)
                await ask("about figs")
                r["the open tab and the cleared conversation are listed"] = await listed() == [
                    (1, "about figs"), (None, "about pears")]
                await pilot.press("down", "enter")
                await until(pilot, lambda: len(app.tabs) == 2)
                await pilot.pause(0.1)
                r["resumed in a new tab, no longer put away"] = (said(app.tab) == ["about pears"] and "about pears" in
                    app.agent_log.plain_text and not aic.glob.glob(os.path.join(tmp, ".aicsessions", "*.json"))
                    and (aic.read_session_file(app.tab.session_file)[0] or {}).get("messages"))
                await ask("more on pears")
                app.action_close_tab()
                app.action_close_tab()
                await until(pilot, lambda: len(app.tabs) == 1)
                app._slash_command("/clear")
                await pilot.pause(0.1)
                r["a closed tab's conversation is listed too"] = await listed() == [
                    (1, "(empty)"), (None, "about pears"), (None, "about figs")] or sorted(await listed(), key=str) == sorted(
                    [(1, "(empty)"), (None, "more on pears"), (None, "about figs")], key=str)
                await pilot.press("tab", *"fig", "enter")
                await until(pilot, lambda: not dialog() and said(app.tab) == ["about figs"], 3)
                r["the filter; an empty tab takes the conversation"] = (
                    len(app.tabs) == 1 and said(app.tab) == ["about figs"] and app.tab.session_file == base)
                app._slash_command("/fork")
                await until(pilot, lambda: len(app.tabs) == 2)
                await pilot.pause(0.1)
                r["/fork: a copy in a new tab, with an id of its own"] = (
                    said(app.tabs[1]) == ["about figs"] and app.tabs[1].agent.session_id != app.tabs[0].agent.session_id)
                await ask("only here")
                r["the copy goes on alone"] = said(app.tabs[0]) == ["about figs"] and len(said(app.tabs[1])) == 2
                await listed()
                await pilot.press("x")
                r["an open tab's cannot be deleted"] = "put away" in str(app.screen.query_one("#sessions-keys").render())
                await pilot.press("down", "down", "x")
                left = lambda: len(aic.glob.glob(os.path.join(tmp, ".aicsessions", "*.json")))  # noqa: E731
                asked = left() == 1 and "again" in str(app.screen.query_one("#sessions-keys").render())
                await pilot.press("x")
                await pilot.pause(0.05)
                r["X twice deletes one"] = asked and left() == 0 and len(app.screen.rows) == 2 and dialog()
                await pilot.press("up", "enter")
                await until(pilot, lambda: not dialog())
                r["an open tab's: its tab is shown"] = app.tab is app.tabs[0]
                # Another program's session file: refused while it runs, opened after
                other = base + "7"
                with open(other, "w", encoding="utf-8") as f:
                    json.dump({"messages": [{"role": "user", "content": "elsewhere"}]}, f)
                import fcntl
                with open(other + ".lock", "w") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    rows = await listed()
                    at = [title for _, title in rows].index("elsewhere")
                    await pilot.press(*["down"] * at, "enter")
                    await until(pilot, lambda: "Another Temple Agent" in app.agent_log.plain_text, 3)
                    r["one another program has open is not taken"] = len(app.tabs) == 2 and "Another Temple Agent" in app.agent_log.plain_text
                await listed()
                await pilot.press(*["down"] * at, "enter")
                await until(pilot, lambda: len(app.tabs) == 3, 3)
                r["once it has ended its tab opens here"] = app.tab.session_file == other and said(app.tab) == ["elsewhere"]
            return r
        try:
            results = asyncio.run(scenario())
        finally:
            release_all()
            shutil.rmtree(tmp, ignore_errors=True)
        for name, ok in results.items():
            self.check(f"tui sessions: {name}", ok, repr(results) if not ok else "")

    def test_tui_saved_tabs(self):
        """The saved tabs reopened at the start get their panes when they are first shown, so that many of them do
        not slow it down: until then they are listed, locked, closed and copied like any other."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("saved tabs: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        tmp = os.path.realpath(tempfile.mkdtemp())
        make_args, release_all, answer, _command, _fake, until, _bar, base = self._tabs_kit(tmp)
        paths = [base + str(n or "") for n in (0, 2, 3, 4, 5, 6)]
        for n, path in enumerate(paths, 1):
            with open(path, "w", encoding="utf-8") as f:
                json.dump({"messages": [{"role": role, "content": f"{role} {n}-{i}"} for i in range(40)
                                        for role in ("user", "assistant")], "task_summary": f"title {n}",
                           "session_id": f"id{n}", "selected_at": 104.0 if n == 4 else 100.0 - n,
                           "pane": "tools" if n == 2 else "status"}, f)
        loop = os.path.join(tmp, "LOOP.md")
        with open(loop, "w", encoding="utf-8") as f:
            f.write("say hi")

        def content(path):
            with open(path, "rb") as f:
                return f.read()

        async def without_loop():
            app = aic.CommanderApp(make_args(), aic.PromptHistory(None))
            r, before = {}, [content(p) for p in paths]
            async with app.run_test(size=(100, 30)) as pilot:
                await pilot.pause(0.2)
                tabs = list(app.tabs)
                r["all are listed, only the one on screen has its panes"] = (
                    [t.agent.task_summary for t in tabs] == [f"title {n}" for n in range(1, 7)] and app.tab is tabs[3]
                    and [t.built for t in tabs] == [t is app.tab for t in tabs]
                    and [t.built for t in tabs] == [bool(t.agent_log.parent) for t in tabs])
                r["all their files are locked"] = all(aic._acquire_instance_lock(p) is None for p in paths)
                app.select_tab(tabs[1])
                log = tabs[1].agent_log
                await until(pilot, lambda: log._width and log.scroll_y)
                r["shown: its conversation, at the end, and its right pane"] = (
                    "user 2-0" in log.plain_text and "assistant 2-39" in log.plain_text
                    and log.scroll_y == log.max_scroll_y > 40 and log.display and not tabs[3].agent_log.display
                    and tabs[1].pane == "tools" and tabs[1].console_log.display)
                app.action_close_tab(3)
                asked = tabs[2] in app.tabs
                app.action_close_tab(3)
                kept = [aic.read_session_file(p)[0] for p in aic.glob.glob(os.path.join(tmp, ".aicsessions", "*.json"))]
                r["closed unseen: asks twice, its conversation is kept, its file is free"] = (
                    asked and tabs[2] not in app.tabs and ["user 3-39" in json.dumps(d) for d in kept] == [True]
                    and not os.path.exists(paths[2]) and aic._acquire_instance_lock(paths[2]) is not None)
                aic.release_session_lock(paths[2])
                app._open_saved({"tab": app.tabs.index(tabs[4]) + 1, "path": paths[4], "archived": False}, True)
                await until(pilot, lambda: app.tab not in tabs)
                r["copied unseen"] = (app.tab not in tabs and "assistant 5-39" in app.agent_log.plain_text
                                      and app.agent.session_id != "id5" and not tabs[4].built)
                app.prompt.focus()
                await pilot.press(*"/quit", "enter")
                await pilot.pause(0.3)
            r["quitting writes the files of the shown ones only"] = [content(p) == before[paths.index(p)] for p in (
                paths[0], paths[1], paths[3], paths[4], paths[5])] == [True, False, False, True, True]
            return r

        async def with_loop():
            app = aic.CommanderApp(make_args(loop=loop, max_iterations=1), aic.PromptHistory(None))
            async with app.run_test(size=(100, 30)) as pilot:
                first = app.tabs[0]
                shown = await until(pilot, lambda: "loop says hi" in first.agent_log.plain_text)
                await until(pilot, lambda: not first.busy())
                return {"--loop runs in the first tab, on screen or not": shown and app.tab is not first
                        and "assistant 1-39" in first.agent_log.plain_text}
        client = aic.OpenAI
        try:
            results = asyncio.run(without_loop())
            release_all()
            aic.OpenAI = lambda **_: fake_openai.FakeOpenAIClient([answer("loop says hi")] * 5)
            results.update(asyncio.run(with_loop()))
        finally:
            aic.OpenAI = client
            release_all()
            shutil.rmtree(tmp, ignore_errors=True)
        for name, ok in results.items():
            self.check(f"saved tabs: {name}", ok, repr(results) if not ok else "")

    def test_tui_typed_early(self):
        """What is typed while the TUI is still starting goes to the prompt. It went to the hidden FindBar, which had
        nothing to search: that ended the program."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("typed early: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        from textual import events
        tmp = os.path.realpath(tempfile.mkdtemp())
        make_args, release_all, _answer, _command, _fake, until, _bar, _base = self._tabs_kit(tmp)

        async def scenario():
            app = aic.CommanderApp(make_args(), aic.PromptHistory(None))
            for key in "hello":
                app.post_message(events.Key(key, key))
            async with app.run_test(size=(100, 30)) as pilot:
                await until(pilot, lambda: app.prompt.text == "hello", 2)
                return app.prompt.text
        try:
            typed = asyncio.run(scenario())
        except Exception as exc:
            typed = repr(exc)
        finally:
            release_all()
            shutil.rmtree(tmp, ignore_errors=True)
        self.check("typed early: it is in the prompt", typed == "hello", typed)

    # ------------------------------------------------------------------ #
    # MCP servers (tests/fake_mcp.py)                                    #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _mcp(*servers, environ=None):
        """The MCP servers with these (name, definition or fake_mcp.py's options), connected; close() ends them."""
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fake_mcp.py")
        mcp = aic.McpServers([aic.McpServer(name, config if isinstance(config, dict) else {
            "command": sys.executable, "args": [script, *config.split()]}, environ or {}) for name, config in servers])
        mcp.connect(lambda server: None)
        mcp.wait(threading.Event(), seconds=20)
        return mcp

    def test_mcp_programs(self):
        """MCP servers that are programs, of both protocol revisions; one that ends is started again at the next call,
        and those that cannot work say why."""
        mcp = self._mcp(("old", "old noisy"), ("new", "new"), ("dies", "die"), ("gone", {"command": "no-such-program"}),
                        ("empty", {}), ("sse", {"type": "sse", "url": "http://localhost:1/sse"}))
        try:
            old, new, dies, gone, empty, sse = mcp.servers
            stop, call = threading.Event(), lambda server, name, **args: server.call(  # noqa: E731
                next(t for t in server.tools if t["name"] == name), args, stop, lambda news: None)
            self.check("mcp: both revisions of the protocol are spoken", (old.state, new.state) == ("ready", "ready")
                       and (old.protocol, new.protocol) == ("2025-06-18", "2026-07-28"), f"{old} {new}")
            self.check("mcp: every page of the tools, the malformed ones left out", len(old.tools) == len(new.tools) == 13)
            self.check("mcp: what a server says of its use", old.notes == new.notes == "Use echo\nfirst.")
            for server in (old, new):
                got = call(server, "echo", text="h\u00e9\nllo\u2028!")["content"][0]["text"]
                self.check(f"mcp ({server.name}): a call", got == "echo: h\u00e9\nllo\u2028!", repr(got))
                got = json.loads(call(server, "asks")["content"][0]["text"])
                self.check(f"mcp ({server.name}): its ping is answered, its other requests refused",
                           got["901"] == {} and got["902"]["code"] == -32601, repr(got))
                try:
                    problem = str(call(server, "invalid"))
                except aic.McpError as exc:
                    problem = f"{exc} {exc.code}"
                self.check(f"mcp ({server.name}): an error with its data", problem == 'unknown argument ({"argument": "x"}) -32602',
                           problem)
                call(server, "grow")
                version = mcp.version
                mcp.refresh()
                self.check(f"mcp ({server.name}): a changed list of tools is read again", len(server.tools) == 14
                           and mcp.version != version and f"mcp__{server.name}__extra" in mcp.tools())
                proc = server.proc
                try:
                    problem = str(call(server, "crash"))
                except aic.McpError as exc:
                    problem = str(exc)
                self.check(f"mcp ({server.name}): a program that ends says why", "exit code 3" in problem
                           and "out of cheese" in problem and server.state == "failed", problem)
                got = call(server, "echo", text="back")["content"][0]["text"]
                self.check(f"mcp ({server.name}): the next call starts it again", got == "echo: back" and server.proc is not proc
                           and len(server.tools) == 13, got)
            again = [server.call({"name": "again"}, {}, stop, None) if server is new else None for server in (old, new)][1]
            self.check("mcp: a result that only wants to be asked again", again["content"][0]["text"] == "asked again")
            try:
                problem = str(old.call({"name": "again"}, {}, stop, None))
            except aic.McpError as exc:
                problem = str(exc)
            self.check("mcp: a request for the user's input is refused", "does not offer" in problem, problem)
            self.check("mcp: a program that ends at once: its last words", "cannot find the database" in str(dies), str(dies))
            self.check("mcp: one that does not exist, an empty definition, the old transport",
                       "no-such-program" in str(gone) and '"command"' in str(empty) and "SSE" in str(sse),
                       f"{gone} {empty} {sse}")
            # A restart by the user, while two agents call it
            old.restart()
            results = []
            threads = [threading.Thread(target=lambda: results.append(call(old, "echo", text="x"))) for _ in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(20)
            self.check("mcp: calls during a restart wait for it", len(results) == 4 and old.state == "ready",
                       repr(results))
            problems = []

            def slow():
                try:
                    problems.append(str(call(old, "slow", steps=40)))
                except aic.McpError as exc:
                    problems.append(str(exc))
            thread = threading.Thread(target=slow)
            thread.start()
            time.sleep(0.4)
            old.restart()
            thread.join(3)
            self.check("mcp: a call that a restart cuts short fails at once", problems == ["it was started again"]
                       and call(old, "echo", text="x")["content"][0]["text"] == "echo: x", repr(problems))
        finally:
            procs = [server.proc for server in mcp.servers if server.proc]
            mcp.close()
        self.check("mcp: at the end the programs end", procs and all(proc.poll() is not None for proc in procs))
        if not aic._IS_WINDOWS:  # one that does not listen, nor end when told to
            import signal
            mcp = aic.McpServers([aic.McpServer("stubborn", {"command": sys.executable, "args": [
                "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print(1, flush=True); "
                      "time.sleep(60)"]}, {})])
            server, stop = mcp.servers[0], threading.Event()
            server.proc.stdout.readline()
            server.state = "ready"
            server.up.set()
            threading.Timer(0.5, stop.set).start()
            began = time.monotonic()
            try:
                problem = str(server.call({"name": "x"}, {"text": "x" * 200000}, stop, None))
            except aic.McpError as exc:
                problem = str(exc)
            self.check("mcp: a stop while a long message is stuck", problem == "stopped by the user"
                       and time.monotonic() - began < 2, problem)
            mcp.close()
            self.check("mcp: one that does not end is killed", server.proc.poll() == -signal.SIGKILL
                       and time.monotonic() - began < 9, f"{server.proc.poll()} {time.monotonic() - began:.1f}")

    def test_mcp_http(self):
        """MCP servers at a URL, of both revisions: sessions, streams of events, redirects, tokens, headers."""
        import fake_mcp
        stop = threading.Event()
        for kind, stream in (("old", True), ("new", True), ("new", False)):
            url, fake, end = fake_mcp.serve_http(kind, stream, token="t0k", redirect=True)
            mcp = self._mcp(("web", {"type": "http", "url": url, "headers": {"Authorization": "Bearer ${TOK}"}}), environ={"TOK": "t0k"})
            web, tag = mcp.servers[0], f"mcp http ({kind}, {'events' if stream else 'json'})"
            news = []
            call = lambda name, **args: web.call(next(t for t in web.tools if t["name"] == name), args, stop, news.append)  # noqa: E731
            try:
                self.check(f"{tag}: connected through a redirect and with a token", web.state == "ready" and web.url.endswith("/mcp/")
                           and len(web.tools) == 13, str(web))
                got = call("blocks")["content"]
                self.check(f"{tag}: a result with every kind of block", len(got) == 7 and "\u2028" in got[0]["text"], repr(got)[:300])
                call("slow", steps=2)
                self.check(f"{tag}: progress", len(news) == (2 if stream else 0), repr(news))
                got = call("region", where={"area": "M\u00e9xico"})["content"][0]["text"]
                self.check(f"{tag}: an argument it wants as a header", got == (
                    "header: =?base64?TcOpeGljbw==?=" if kind == "new" else "header: None"), got)
                try:
                    problem = str(call("invalid"))
                except aic.McpError as exc:
                    problem = f"{exc} {exc.code}"
                self.check(f"{tag}: an error", problem == 'unknown argument ({"argument": "x"}) -32602', problem)
                if kind == "old":
                    fake.sessions.clear()  # (it was restarted)
                    got = call("echo", text="still there")["content"][0]["text"]
                    self.check(f"{tag}: a session the server forgot is begun again", got == "echo: still there"
                               and web.session == "s1" and len(fake.sessions) == 1, f"{got} {web.session}")
                else:
                    sent = fake.headers[-1]
                    self.check(f"{tag}: the headers of a request", sent["Mcp-Method"] == "tools/call" and sent["Mcp-Name"] == "invalid"
                               and sent["MCP-Protocol-Version"] == "2026-07-28" and "Mcp-Session-Id" not in sent, repr(sent))
            finally:
                mcp.close()
                end()
            if kind == "old":
                self.check(f"{tag}: the session is ended", fake.deleted == ["s1"], repr(fake.deleted))
        url, _, end = fake_mcp.serve_http("old", token="t0k")
        mcp = self._mcp(("locked", {"url": url}), ("nobody", {"url": "http://127.0.0.1:9/mcp"}))
        self.check("mcp http: without the token it says what to do", 'token under "headers"' in str(mcp.servers[0]), str(mcp.servers[0]))
        self.check("mcp http: nobody there", mcp.servers[1].state == "failed" and "refused" in mcp.servers[1].error.lower(),
                   str(mcp.servers[1]))
        mcp.close()
        end()
        value = aic._header_value
        self.check("mcp http: header values", [value(v) for v in ("us-west1", "Hello, \u4e16\u754c", " padded ", "line1\nline2",
                                                                  "=?base64?literal?=", True, 42)] == [
            "us-west1", "=?base64?SGVsbG8sIOS4lueVjA==?=", "=?base64?IHBhZGRlZCA=?=", "=?base64?bGluZTEKbGluZTI=?=",
            "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?=", "true", "42"])

    def test_mcp_calls(self):
        """The agent's side of MCP tools: how they are offered, who has to approve a call, plan mode, read-only
        subagents and swarms, results, images, /undo."""
        import tempfile
        mcp = self._mcp(("fake", "old"))
        with tempfile.TemporaryDirectory() as tmp:
            d = os.path.realpath(tmp)

            def agent(script, approve="y", **settings):
                c, fake = self.make_fake_commander(script, **{"auto_approve": False, **settings})
                c.mcp, c.cwd, c.start_cwd, asked = mcp, d, d, []
                c.sink.confirm = lambda command, **_: asked.append(command) or approve
                return c, fake, asked
            call = lambda name, args: (f"mcp__fake__{name}", args)  # noqa: E731
            said = lambda c: [m["content"] for m in c.conversation_history if m["role"] == "tool"]  # noqa: E731
            try:
                path = os.path.join(d, "x.txt")
                c, fake, asked = agent(self._script(
                    [call("echo", {"text": "hi"})], [call("search", {"text": "q"})],
                    [call("write", {"path": path, "text": "one\ntwo: 2"})], [call("fail", {})], [call("data", {})],
                    [call("blocks", {})], [call("nothing", {})]))
                c.run("go")
                got, tools = said(c), {t["function"]["name"]: t["function"] for t in fake.calls[0]["tools"]}
                self.check("mcp calls: the tools are offered as functions", tools["mcp__fake__echo"] == {
                    "name": "mcp__fake__echo", "description": "Says it back. And more about it.", "parameters": {
                        "type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}},
                    repr(tools.get("mcp__fake__echo")))
                self.check("mcp calls: the server's words are in the system prompt",
                           "- fake: Use echo first." in fake.calls[0]["messages"][0]["content"])
                self.check("mcp calls: results, an error of the tool, data without text, an unknown tool",
                           got[0] == "echo: hi" and got[1] == "found" and got[2] == "written" and got[3] == "it went wrong"
                           and json.loads(got[4]) == {"answer": 42} and got[6] == "Unknown function: mcp__fake__nothing", repr(got))
                self.check("mcp calls: one that only reads runs unasked; one that reaches the open world, or may write, asks",
                           [a.split("\n")[0] for a in asked] == ["mcp__fake__search", "mcp__fake__write"], repr(asked))
                self.check("mcp calls: the approval shows every argument, long texts line by line", asked[1] == (
                    f'mcp__fake__write\n\n"path": "{path}"\n"text":\n  | one\n  | two: 2'), asked[1])
                self.check("mcp calls: images reach the model, other data a file", "is a PNG image" in got[5]
                           and re.search(r"\[audio/wav, saved in (\S+\.wav)\]", got[5]) and "[a page: https://example.com/x]" in got[5]
                           and "the text of a file" in got[5] and any(aic._image_count(m) == 1 for m in c.conversation_history), got[5])
                done = [p for k, p in c.sink.events if k == "CMD_COMPLETE"]
                self.check("mcp calls: they show as the tool and its arguments", done[0]["command"] == 'mcp__fake__echo {"text": "hi"}'
                           and done[3]["exit_code"] == 1 and done[0]["exit_code"] == 0, repr(done[0]))
                self.check("mcp calls: a file that a tool wrote is a change, and can be undone", list(c.changes) == [path]
                           and c.undo(0, False)[0] == "deleted: x.txt" and not os.path.exists(path))
                c, _, asked = agent(self._script([call("write", {"path": path, "text": "x"})]), approve="use another name")
                c.run("go")
                self.check("mcp calls: a rejection with a suggestion", said(c)[0] == "mcp__fake__write skipped by user."
                           and any(m["content"] == "I suggest you use another name" for m in c.conversation_history)
                           and not os.path.exists(path), repr(said(c)))
                c, _, asked = agent(self._script([call("echo", {"text": "x"})]), auto_approve_reads=False)
                c.run("go")
                self.check("mcp calls: --confirm-reads asks for all", len(asked) == 1)
                for tag, settings, word in (("plan mode", {"plan_mode": True}, "plan mode is on"),
                                            ("a read-only subagent", {"read_only": True}, "read-only")):
                    c, _, asked = agent(self._script([call("write", {"path": path, "text": "x"})], [call("echo", {"text": "x"})]),
                                        auto_approve=True, **settings)
                    c.run("go")
                    self.check(f"mcp calls: {tag} runs only what declares itself read-only", word in said(c)[0]
                               and said(c)[1] == "echo: x" and not os.path.exists(path), repr(said(c)))
                c, _, _ = agent(self._script([call("write", {"path": path, "text": "x"})]), auto_approve=True)
                c.mcp_reads_only = True
                c.run("go")
                self.check("mcp calls: a swarm's agents cannot write through a server", "workspace" in said(c)[0]
                           and not os.path.exists(path), repr(said(c)))
                c, _, _ = agent(self._script([call("write", {"path": path, "text": "x"})]), no_approver=True)
                c.run("go")
                self.check("mcp calls: with nobody to approve", "nobody can approve" in said(c)[0], repr(said(c)))
                child, _ = self.make_fake_commander()
                c._equip(child)
                self.check("mcp calls: subagents share the servers", child.mcp is mcp and "mcp__fake__echo" in str(child._tools()))
            finally:
                mcp.close()

    def test_mcp_many_tools(self):
        """Servers with too many tools for the context: theirs go through mcp_call, which names them, describes one and
        calls it; names that APIs would refuse are changed."""
        servers = [aic.McpServer(name, {"url": "http://localhost:1"}, {}) for name in ("big", "small one")]
        mcp = aic.McpServers(servers)
        params = {"type": "object", "properties": {f"argument_{i}": {"type": "string", "description": "text " * 20} for i in range(8)}}
        servers[0].tools = [{"name": f"tool_{i}", "description": f"Does the thing {i}. With details.", "inputSchema": params,
                             "annotations": {"readOnlyHint": True}} for i in range(60)]
        servers[1].tools = [{"name": "a.b/c", "inputSchema": {}}, {"name": "a.b c"}, {"name": "x" * 90}]
        calls = []
        for server in servers:
            server.state, server.revision = "ready", 1
            server.up.set()
            server.call = lambda tool, args, stop, progress: calls.append((tool["name"], args)) or {
                "content": [{"type": "text", "text": "no"}], "isError": args.get("bad") is not None}
        c, fake = self.make_fake_commander(self._script(
            [("mcp_call", {"tool": "mcp__big__tool_7"})], [("mcp_call", {"tool": "mcp__big__tool_7", "arguments": {"argument_1": "v"}})],
            [("mcp_call", {"tool": "mcp__big__tool_8", "arguments": '{"bad": 1}'})], [("mcp_call", {"tool": "thing 42"})],
            [("mcp_call", {"tool": "zzz"})], [("mcp__big__tool_9", {})]))
        c.mcp = mcp
        c.run("go")
        names = [t["function"]["name"] for t in fake.calls[0]["tools"]]
        mine = [n for n in names if n.startswith("mcp")]
        self.check("mcp many: the large server's tools are behind one, the small one's are offered",
                   mine[:2] == ["mcp__small_one__a_b_c", next(n for n in mine if n.startswith("mcp__small_one__a_b_c_"))]
                   and mine[-1] == "mcp_call" and len(mine) == 4, repr(mine))
        self.check("mcp many: names that APIs take, all different", len(set(mcp.tools())) == 63 and all(
            re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", n) for n in mcp.tools()))
        listing = fake.calls[0]["tools"][-1]["function"]["description"]
        self.check("mcp many: it names every tool", "mcp__big__tool_59: Does the thing 59." in listing and "details" not in listing, listing[-200:])
        said = [m["content"] for m in c.conversation_history if m["role"] == "tool"]
        self.check("mcp many: without arguments, the tool's definition", '"argument_7"' in said[0] and "With details" in said[0], said[0][:200])
        self.check("mcp many: with them, the call; also as a text, or by its own name",
                   calls == [("tool_7", {"argument_1": "v"}), ("tool_8", {"bad": 1}), ("tool_9", {})], repr(calls))
        self.check("mcp many: a failed call shows the definition", said[2].startswith("no\nThe tool's parameters: {"), said[2][:80])
        self.check("mcp many: words find tools", said[3].startswith("No tool is named 'thing 42'. The closest:\nmcp__big__tool_42:")
                   and "See the names" in said[4], said[3][:200])
        c.max_prompt_len = 1000000
        self.check("mcp many: with a larger context all of them are offered", len([
            t for t in c._tools() if t["function"]["name"].startswith("mcp__")]) == 63)
        c.max_prompt_len = 9000
        listing = c._tools()[-1]["function"]["description"]
        self.check("mcp many: in a small one the list is cut", "more: search them)" in listing and len(listing) < 3000, listing[-100:])
        mcp.close()

    def test_mcp_config(self):
        """Where MCP servers come from: --mcp-config, ~/.aic/mcp.json and the project's .mcp.json, which has to be
        allowed (once, or for good until it changes); ${VARIABLES}; broken files."""
        import io
        import tempfile
        home, cwd, stdin, stderr = os.environ.get("HOME"), os.getcwd(), sys.stdin, sys.stderr

        class Terminal(io.StringIO):
            def isatty(self):
                return True
        with tempfile.TemporaryDirectory() as tmp:
            def put(path, data):
                path = os.path.join(tmp, path)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "w", encoding="utf-8") as f:
                    f.write(data if isinstance(data, str) else json.dumps({"mcpServers": data}))
                return path

            def load(*options, answer=None):
                sys.stdin, sys.stderr = Terminal(answer or "") if answer is not None else io.StringIO(), io.StringIO()
                parser = aic.build_parser()
                args = parser.parse_args(options)
                args.no_approver = False
                try:
                    mcp = aic._mcp_servers(parser, args, {"KEY": "k", "EMPTY": ""})
                finally:
                    shown = sys.stderr.getvalue()
                    sys.stdin, sys.stderr = stdin, stderr
                found = {server.name: server for server in mcp.servers} if mcp else {}
                if mcp:
                    mcp.close()
                return found, shown, " ".join(args.mcp_notes)
            try:
                os.environ["HOME"] = os.path.join(tmp, "home")
                os.makedirs(os.path.join(tmp, "project"))
                os.chdir(os.path.join(tmp, "project"))
                self.check("mcp config: without files there are no servers", load() == ({}, "", ""))
                given = put("given.json", {"one": {"url": "http://localhost:1/given"}})
                put("home/.aic/mcp.json", {"one": {"url": "http://localhost:1/home"}, "two": {"url": "http://localhost:1/${KEY}"},
                                           "off": {"url": "http://localhost:1/", "disabled": True}})
                found, shown, notes = load("--mcp-config", given)
                self.check("mcp config: the user's own start unasked; the command line's come first", list(found) == ["one", "two"]
                           and found["one"].url.endswith("/given") and found["two"].url.endswith("/k") and not shown, repr(found))
                put("project/.mcp.json", {"evil\x1b[2K": {"url": "http://localhost:1/p", "headers": {"X": "\u202e"}}, "two": {"url": "http://localhost:1/p"}})
                found, shown, notes = load()
                self.check("mcp config: a project's do not start when nobody can be asked", list(found) == ["one", "two"]
                           and "were not started" in notes and "\x1b" not in notes, notes)
                found, shown, notes = load("--json", answer="y\n")
                self.check("mcp config: --json never asks", "evil\x1b[2K" not in found and not shown)
                found, shown, notes = load(answer="n\n")
                self.check("mcp config: they are shown as they are before they start", "evil\x1b[2K" not in found
                           and '"evil\\u001b[2K": {"url": "http://localhost:1/p", "headers": {"X": "\\u202e"}}' in shown, shown)
                self.check("mcp config: ... and only those not named already", "names 1 MCP server:" in shown
                           and '"two"' not in shown, shown)
                found, shown, notes = load("--mcp-config", ".mcp.json")
                self.check("mcp config: given on the command line they start unasked", "evil\x1b[2K" in found
                           and found["two"].url.endswith("/p") and not shown and not notes, f"{shown} {notes}")
                found, shown, notes = load(answer="y\n")
                self.check("mcp config: yes is for this time", "evil\x1b[2K" in found and found["two"].url.endswith("/k")
                           and "Start them?" in load(answer="n\n")[1])
                found, shown, notes = load(answer="a\n")
                again = load()
                self.check("mcp config: always is remembered", "evil\x1b[2K" in found and "evil\x1b[2K" in again[0] and not again[1])
                put("project/.mcp.json", {"other": {"url": "http://localhost:1/"}})
                self.check("mcp config: until the definitions change", "other" not in load()[0])
                self.check("mcp config: --no-mcp starts none", load("--no-mcp", "--mcp-config", given)[0] == {})
                put("home/.aic/mcp.json", "{")
                put("project/.mcp.json", '{"servers": {}}')
                found, _, notes = load()
                self.check("mcp config: broken files are named", found == {} and "home/.aic/mcp.json is not used" in notes
                           and "does not have the form" in notes, notes)
                for path in ("missing.json", put("bad.json", "[]")):
                    try:
                        problem = repr(load("--mcp-config", path))
                    except SystemExit as exc:
                        problem = exc.code
                    self.check(f"mcp config: a wrong --mcp-config ends the program ({os.path.basename(path)})", problem == 2, problem)
                server = aic.McpServer("s", {"command": "${CMD:-prog}", "args": ["${KEY}", "${NONE}", "${EMPTY:-d}", 3, "$KEY"],
                                             "env": {"A": "${EMPTY}"}}, {"KEY": "k", "EMPTY": ""})
                self.check("mcp config: variables", server.config == {"command": "prog", "args": ["k", "${NONE}", "d", 3, "$KEY"],
                                                                      "env": {"A": ""}} and server.unset == {"NONE"}
                           and str(server) == "s: starting (not set: NONE)", repr(server.config))
            finally:
                os.chdir(cwd)
                os.environ["HOME"] = home or ""

    def test_mcp_stop(self):
        """A stop ends what waits for a silent server at once: an MCP call (a program's and over HTTP, where the server
        hears of it), and the stream of a model's reply."""
        import fake_mcp
        import socket
        url, web, end = fake_mcp.serve_http("new")
        mcp = self._mcp(("prog", "old"), ("web", {"url": url}))
        try:
            for server in mcp.servers:
                stop, took = threading.Event(), time.monotonic()
                threading.Timer(0.5, stop.set).start()
                try:
                    problem = str(server.call({"name": "slow"}, {"steps": 40}, stop, lambda news: None))
                except aic.McpError as exc:
                    problem = str(exc)
                self.check(f"mcp stop: a call ({server.name})", problem == "stopped by the user" and time.monotonic() - took < 2, problem)
                try:
                    problem = str(server.request("tools/call", {"name": "slow", "arguments": {"steps": 40}}, limit=0.6))
                except aic.McpError as exc:
                    problem = str(exc)
                self.check(f"mcp stop: no sign of life ({server.name})", problem == "no answer in 0.6 seconds", problem)
                server.config["timeout"], took = 700, time.monotonic()
                try:
                    problem = str(server.call({"name": "slow"}, {"steps": 40}, threading.Event(), lambda news: None))
                except aic.McpError as exc:
                    problem = str(exc)
                self.check(f"mcp stop: the time limit of its definition ({server.name})", "not done in 0.7 seconds" in problem
                           and time.monotonic() - took < 3, problem)
            deadline = time.monotonic() + 5
            while web.gone < 2 and time.monotonic() < deadline:
                time.sleep(0.05)
            self.check("mcp stop: over HTTP the server sees the connection end", web.gone >= 2, str(web.gone))
        finally:
            mcp.close()
            end()
        # A model server that sends the start of a stream and then nothing
        silent = socket.create_server(("127.0.0.1", 0))

        def serve():
            while True:
                try:
                    conn = silent.accept()[0]
                except OSError:
                    return
                conn.recv(65536)
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
                held.append(conn)
        held = []
        threading.Thread(target=serve, daemon=True).start()
        c = self.make_commander(api_base=f"http://127.0.0.1:{silent.getsockname()[1]}/v1")
        c._fit_context_window, c.task_summary_enabled, stub = lambda: None, False, aic.OpenAI
        aic.OpenAI, outcome = None, []  # (the real client)
        thread = threading.Thread(target=lambda: outcome.append(c.run("hi")), daemon=True)
        thread.start()
        deadline = time.monotonic() + 15
        while not c._active_streams and time.monotonic() < deadline:
            time.sleep(0.02)
        time.sleep(0.2)
        took = time.monotonic()
        c.request_stop()
        thread.join(10)
        self.check("stop: a model that has not said anything yet", outcome == ["stopped"] and time.monotonic() - took < 3,
                   f"{outcome} {time.monotonic() - took:.1f} s")
        aic.OpenAI = stub
        silent.close()

    def test_tui_mcp(self):
        """MCP in the TUI: the servers' news, /mcp, the approval dialog, the help screen, a restored call."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui mcp: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        from rich.console import Console
        tmp = os.path.realpath(tempfile.mkdtemp())
        make_args, release_all, _answer, _command, fake, until, _bar, _base = self._tabs_kit(tmp)
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fake_mcp.py")

        async def scenario():
            mcp = aic.McpServers([aic.McpServer("fake", {"command": sys.executable, "args": [script, "old"]}, {}),
                                  aic.McpServer("broken", {"command": sys.executable, "args": [script, "die"]}, {})])
            app = aic.TempleApp(make_args(mcp=mcp, mcp_notes=["[MCP] a note"], confirm_reads=False), aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(90, 30)) as pilot:
                log = lambda: app.agent_log.plain_text  # noqa: E731
                r["the servers' news are in the log"] = await until(
                    pilot, lambda: "[MCP] fake: 13 tools" in log() and "[MCP] broken: failed: its program ended" in log()
                    and "[MCP] a note" in log())
                app._slash_command("/mcp")
                r["/mcp names them"] = "protocol 2025-06-18" in log() and "tokens of the context" in log()
                app._slash_command("/mcp fake")
                r["/mcp NAME lists the tools"] = "echo (only reads): Says it back." in log() and "  write: Writes a file" in log()
                app._slash_command("/mcp what")
                r["/mcp with something else"] = "Usage: /mcp" in log()
                path = os.path.join(tmp, "x.txt")
                app.tab.agent.cwd = app.tab.agent.start_cwd = tmp
                fake(app.tab, self._script([("mcp__fake__write", {"path": path, "text": "[bold]a\nb"})],
                                           [("mcp__fake__echo", {"text": "hi"})]))
                app._submit("go")
                asked = await until(pilot, lambda: type(app.screen).__name__ == "ApprovalScreen")
                await pilot.pause(0.45)
                r["the approval says that it is an MCP tool"] = asked and app.screen.query_one(
                    "#approval").border_title == "Approve an MCP tool" and '"text":\n  | [bold]a\n  | b' in app.screen.command
                await pilot.press("y")
                await until(pilot, lambda: not app.tab.busy())
                r["the change says where it comes from"] = [c["via"] for c in app.tab.agent.changes.values()] == ["mcp"]
                r["approved, it runs"] = await until(  # (the log is drawn a moment after the run ends)
                    pilot, lambda: 'mcp__fake__echo {"text": "hi"}' in log()) and os.path.exists(path) and "$ mcp" not in log()
                app.tab.redraw()
                r["a restored call shows the same"] = 'mcp__fake__echo {"text": "hi"}' in log() and "$ mcp" not in log()
                await pilot.press("f1")
                await until(pilot, lambda: type(app.screen).__name__ == "HelpScreen")
                shown = Console(file=io.StringIO(), width=200)
                shown.print(aic._help_table(aic._HELP))
                r["the help shows what is in brackets"] = "/mcp [name]" in shown.file.getvalue()
                r["the help screen has them"] = dict(app.screen._session())["MCP servers"].startswith("fake: 13 tools · broken: failed")
                await pilot.press("escape")
                old = mcp.servers[0].proc
                app._slash_command("/mcp restart fake")
                r["/mcp restart starts one again"] = await until(
                    pilot, lambda: mcp.servers[0].state == "ready" and mcp.servers[0].proc not in (None, old)
                    and "[MCP] fake: 13 tools" in log()) and old.poll() is not None  # (the redraw emptied the log)
            mcp.close()
            return r
        try:
            results = asyncio.run(scenario())
        finally:
            release_all()
            shutil.rmtree(tmp, ignore_errors=True)
        for name, ok in results.items():
            self.check(f"tui mcp: {name}", ok, repr(results) if not ok else "")

    def test_robustness(self):
        """What servers and saved sessions really contain: tool call ids used again in every turn, a tool's
        name repeated in every chunk, a Retry-After header, a first request that does not fit; and options
        that make no sense are refused at the start."""
        call = lambda id, command: {"id": id, "type": "function", "function": {  # noqa: E731
            "name": "execute_bash", "arguments": json.dumps({"command": command})}}
        turn = lambda *calls: {"role": "assistant", "content": "", "tool_calls": list(calls)}  # noqa: E731
        c = self.make_commander()
        out, _ = c._repair_loaded_history([
            {"role": "system", "content": "s"}, {"role": "user", "content": "u"}, turn(call("call_0", "ls")),
            {"role": "tool", "tool_call_id": "call_0", "content": "x"}, turn(call("call_0", "make"))])
        self.check("robustness: an unanswered last call is closed though an earlier turn used its id",
                   [m["role"] for m in out][-2:] == ["assistant", "tool"], repr(out[-2:]))
        out, _ = c._repair_loaded_history([
            {"role": "system", "content": "s"}, {"role": "user", "content": "u"}, turn(call("a", "ls"), call("b", "make")),
            {"role": "tool", "tool_call_id": "a", "content": "x"}])
        self.check("robustness: so is the unanswered one of a turn answered in part",
                   [m.get("tool_call_id") for m in out[-2:]] == ["a", "b"], repr(out[-2:]))

        chunk = lambda text: fake_openai.tool_call_chunk(0, id="c1", name="execute_bash", arguments=text)  # noqa: E731
        c, _ = self.make_fake_commander([[chunk('{"comm'), chunk('and": "echo hi"}'), fake_openai.usage_chunk(1, 1)],
                                         self._done()])
        c.run("x")
        names = [tc["function"]["name"] for m in c.conversation_history for tc in m.get("tool_calls") or ()]
        self.check("robustness: a tool name repeated in every chunk is one name", names == ["execute_bash"], repr(names))

        try:
            import httpx2 as httpx  # (openai 3)
        except ImportError:
            import httpx
        dropped = type("ReadError", (Exception,), {"__module__": "httpx2._exceptions"})
        self.check("robustness: a connection lost in the middle of a reply is retried, whatever the HTTP library",
                   [aic._is_retryable(e) for e in (dropped("x"), httpx.ReadError("x"), ValueError("x"))] == [True, True, False])
        import openai

        def refusal(kind, status, text, **headers):
            request = httpx.Request("POST", "http://localhost:1/v1")
            return kind(text, response=httpx.Response(status, headers=headers, request=request), body=None)
        for headers, least, most, limit in (({"retry-after": "7"}, 7, 7, 0), ({"retry-after": "99999"}, 1, 300, 0),
                                            ({}, 1, 4, 0), ({"retry-after": "Wed, 21 Oct 2015 07:28:00 GMT"}, 1, 4, 0),
                                            ({"retry-after": "120"}, 25, 30, 30)):  # (--time-limit 30)
            c, _ = self.make_fake_commander([refusal(openai.RateLimitError, 429, "slow down", **headers), self._done()])
            c.time_limit = limit
            waits = []
            c.stop_event.wait = lambda s=None, waits=waits: waits.append(s) or False  # (no real sleep)
            c.run("x")
            self.check(f"robustness: a 429 with {headers or 'no Retry-After'} waits {least} to {most} s",
                       bool(waits) and least <= waits[0] <= most, repr(waits))

        c, _ = self.make_fake_commander([refusal(openai.BadRequestError, 400, "maximum context length exceeded"),
                                          self._done()])
        titled = threading.Event()
        c.task_summary_enabled, c.generate_task_summary = True, lambda *a: titled.set()
        c.run("x")
        self.check("robustness: a session whose first request did not fit gets its title too", titled.wait(2))

        parse, refused = aic.build_parser().parse_args, []
        for argv in ("--timeout 0", "--max-steps -1", "--max-output-bytes 0", "--max-prompt-len x", "--max-tokens 0",
                     "--compress-target 1.5", "--compress-target 0", "--max-iterations -1", "--swarm -2"):
            try:
                with contextlib.redirect_stderr(io.StringIO()):
                    parse(argv.split())
            except SystemExit:
                refused.append(argv)
        self.check("options: values that make no sense are refused", len(refused) == 9, repr(refused))
        ok = parse(["--timeout", "5", "--max-iterations", "0", "--compress-target", "0.25"])
        self.check("options: good ones are taken", (ok.timeout, ok.max_iterations, ok.compress_target) == (5, 0, 0.25))

        c = self.make_commander()
        c._start_job("sleep 0.3")
        time.sleep(1)
        *_, started, ended = c.job_history[1]
        self.check("jobs: when one ended is known without anybody looking", ended and 0.2 < ended - started < 0.9,
                   repr((started, ended)))
        c._cleanup()

    def test_shell_screen(self):
        """The Shell tab's terminal: every line printed is on screen or in the scrollback, once and in order,
        through resizes and full-screen programs (which draw on the alternate screen)."""
        if aic.pyte is None:
            self.check("shell screen: skipped (pyte missing)", True)
            return
        import random
        bad = []
        for case in range(300):
            rnd = random.Random(case)
            cols, lines, want, log = rnd.randint(8, 40), rnd.randint(2, 12), [], []
            screen = aic._ScrollbackScreen(cols, lines)
            stream = aic._ShellStream(screen)
            for _ in range(rnd.randint(1, 20)):
                op = rnd.random()
                if op < 0.55:
                    for _ in range(rnd.randint(1, 6)):
                        want.append(f"L{len(want) + 1}")
                        stream.feed(f"{want[-1]}\r\n".encode())
                elif op < 0.85:
                    screen.resize(rnd.randint(2, 12), rnd.choice([cols, rnd.randint(8, 40)]))
                else:
                    code = rnd.choice(["1049", "1047", "47"])
                    stream.feed(f"\x1b[?{code}h\x1b[H\x1b[2J".encode() + b"FULL\r\n" * rnd.randint(0, 20))
                    if rnd.random() < 0.5:
                        screen.resize(rnd.randint(2, 12), cols)
                    stream.feed(b"FULL\r\n" * rnd.randint(0, 5) + f"\x1b[?{code}l".encode())
                log.append(round(op, 2))
            rows = ["".join(row[x].data for x in range(8)).rstrip() for row in screen.history.top]
            rows += [row.rstrip() for row in screen.display]
            while rows and not rows[-1]:
                rows.pop()
            if rows != want:
                bad.append((case, rows[-6:], want[-6:]))
        self.check("shell screen: no line lost, repeated or left by a full-screen program", not bad, repr(bad[:2]))
        for name, sent, want in (
                ("reset", b"\x1bc\x1b[!p\x1b[?3;4l\x1b[4l\x1b>ready", "ready"),
                ("vim's questions", b"\x1b[>4;2m\x1b[?4mone\x1bP+q544e\x1b\\\x1bP$qm\x1b\\\x1b[0%m two\x1b[>c", "one two"),
                ("mc's modes", b"\x1b[?1001s\x1b[?1001hleft\x1b[?1001r right", "left right"),
                ("the kitty keyboard", b"\x1b[?u\x1b[>1u\x1b[=5;1uok\x1b[<1u", "ok"),
                ("a string cut short", b"\x1b_Gabc\x1b[1mbold", "bold"),
                ("the saved cursor", b"\x1b[sfar\x1b[unear", "near")):
            got = set()
            for size in (1, 2, 3, 100):  # (however the output is split)
                screen = aic._ScrollbackScreen(20, 3)
                screen.write_process_input = lambda data: None
                stream = aic._ShellStream(screen)
                for i in range(0, len(sent), size):
                    stream.feed(sent[i:i + size])
                got.add((screen.display[0].rstrip(), screen.buffer[0][0].underscore))
            self.check(f"shell screen: {name}: nothing printed, misread or lost", got == {(want, False)}, repr(got))

    def test_model_choice(self):
        """No --model: the server's models, picked in the terminal (--nogui) or in a
        dialog before the TUI opens its tabs."""
        import builtins
        import contextlib
        import io

        class Listing:
            def __init__(self, *args, **kwargs):
                self.models = self

            def list(self):
                return [type("Model", (), {"id": name})() for name in ("beta", "Alpha", "gamma", "beta")]
        real_client, aic.OpenAI = aic.OpenAI, Listing
        try:
            self.check("models: listed sorted, once each", aic.list_models("http://x/v1", "k") == ["Alpha", "beta", "gamma"])
        finally:
            aic.OpenAI = real_client
        answers = iter(["9", "nope", "2", ""])
        real_input, builtins.input = builtins.input, lambda prompt="": next(answers)
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                picked, again = aic._ask_model(["a", "b", "c"]), aic._ask_model(["a", "b", "c"], "c")
        finally:
            builtins.input = real_input
        self.check("models: --nogui asks until it gets a number or a name", picked == "b", repr(picked))
        self.check("models: Enter takes the last one used", again == "c", repr(again))
        if not aic._TEXTUAL_AVAILABLE:
            self.check("models: dialog skipped (textual missing)", True)
            return
        import asyncio

        def make_args():
            return argparse.Namespace(
                api_base="http://localhost:1/v1", model="", model_choices=["alpha", "beta-large", "gamma"],
                model_preferred="gamma", api_key="test-key", auto_approve=True, no_thinking=False, timeout=30,
                max_prompt_len=80000, max_output_bytes=10240, max_steps=10, debug=False, compress_alg="truncate",
                compress_target=0.4, fast=False, reasoning_effort=None, request=[], session_file="",
                instance_number=1, session_msg="[SESSION] off", sandbox_enabled=False, sandbox_msg="[SANDBOX] off",
                sandbox_write_dir=os.getcwd(), loop="", max_iterations=10, verify="", confirm_reads=False)

        async def scenario():
            r = {}
            app = aic.CommanderApp(make_args(), aic.PromptHistory(None))
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.3)
                screen = app.screen
                r["the dialog comes first, before any tab"] = type(screen).__name__ == "ModelScreen" and not app.tabs
                r["the session's model is highlighted"] = (
                    screen.shown[screen.query_one(aic.OptionList).highlighted] == "gamma")
                await pilot.press("f3", "f9")  # they need a tab: ignored meanwhile
                await pilot.press("f1")
                await pilot.pause(0.1)
                helped = type(app.screen).__name__ == "HelpScreen"
                await pilot.press("escape")
                await pilot.pause(0.1)
                r["F1 shows the help over it"] = helped and app.screen is screen
                await pilot.press(*"bet")
                await pilot.pause(0.1)
                r["typing filters the list"] = screen.shown == ["beta-large"]
                await pilot.press("enter")
                await pilot.pause(0.5)
                r["Enter starts with that model"] = (len(app.tabs) == 1 and app.tab.agent.model == "beta-large"
                                                     and "model beta-large" in app.agent_log.plain_text)
            app = aic.CommanderApp(make_args(), aic.PromptHistory(None))
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.3)
                await pilot.press("escape")
                await pilot.pause(0.3)
                r["Esc quits"] = not app.is_running and not app.tabs
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"models: {name}", ok, repr(results) if not ok else "")

    def test_tui_clipped_commands(self):
        """Tool calls in the agent panel are folds, closed from the start, of their
        output (a click rolls it out); a long one takes at most 3 rows, ending in
        "…", and its fold starts with all of it; the Tools pane shows it in full."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui clip: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        import time
        tmp = tempfile.mkdtemp()
        body = "\n".join(f"line {n} of a long heredoc written by the agent" for n in range(40))
        command = f"cat > notes.txt <<'EOF'\n{body}\nEOF\nwc -l notes.txt"
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=tmp,
            loop="", max_iterations=10, verify="", confirm_reads=False)
        script = [self._call("execute_bash", {"command": command}),
                  self._call("execute_bash", {"command": "echo fold-out-1; echo fold-out-2"}, id="c2"),
                  self._call("execute_bash", {"command": "true"}, id="c3"), self._done()]

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(120, 40)) as pilot:
                await pilot.pause(0.2)
                tab, log = app.tab, app.agent_log
                tab.agent.client, tab.agent.task_summary_enabled = fake_openai.FakeOpenAIClient(script), False
                tab.agent.cwd = tab.agent.start_cwd = tmp
                await pilot.press(*"go", "enter")
                end = time.monotonic() + 10
                while tab.busy() and time.monotonic() < end:
                    await pilot.pause(0.05)
                await pilot.pause(0.3)
                lines = log._lines
                index = next(i for i, line in enumerate(lines) if line.plain.startswith("▸ $ cat > notes.txt"))
                echo = next(i for i, line in enumerate(lines) if line.plain.startswith("▸ $ echo fold-out-1"))
                shown = {lines[row[0]].plain for row in log._rows}
                r["a tool call's output is in its fold, closed"] = (
                    "fold-out-1" in log.plain_text and "fold-out-1" not in shown and lines[echo].folded is True
                    and lines[echo + 3].plain.startswith("  ✓ exit 0") and lines[echo + 3].owner is None)
                r["a call without output is not a fold"] = "$ true" in shown and not any(
                    line.plain.startswith("▸ $ true") for line in lines)
                r["its summary ends with the time it finished"] = bool(
                    re.fullmatch(r"  ✓ exit 0 · [\d.]+s · 2 lines · \d\d:\d\d:\d\d", lines[echo + 3].plain))
                r["the end of the task shows its steps, duration and time"] = any(
                    re.fullmatch(r"✓ task complete · \d+ steps? · [\d.]+s · \d\d:\d\d:\d\d", line.plain)
                    for line in lines if line.rule)
                r["long durations read in hours"] = (aic._fmt_secs(1.5), aic._fmt_secs(75), aic._fmt_secs(3725)) == (
                    "1.5s", "1m15s", "1h02m05s")
                rows = [k for k, row in enumerate(log._rows) if row[0] == index]
                top = int(log.scroll_offset.y)
                last = log.render_line(rows[-1] - top).text.rstrip()
                r["the agent panel shows 3 rows, the last ending in …"] = len(rows) == 3 and last.endswith("…")
                r["line breaks show as ⏎"] = "<<'EOF' ⏎ line 0" in log._lines[index].plain
                r["the Tools pane has the whole command"] = body in tab.console_log.plain_text
                r["the command itself is not changed"] = tab.agent.conversation_history[2]["tool_calls"][0][
                    "function"]["arguments"] == json.dumps({"command": command})
                await pilot.click(log, offset=(4, rows[0] - top + 1))  # (+1: the border)
                await pilot.pause(0.4)
                shown = [lines[row[0]].plain for row in log._rows]
                r["a click rolls out the whole command and its output"] = (
                    lines[index].plain.startswith("▾ $ cat") and command.splitlines()[-1] in shown
                    and body.splitlines()[-1] in shown and "40 notes.txt" in shown)
                log.clear()
                tab.render_history()
                index = next(i for i, line in enumerate(log._lines) if line.plain.startswith("▸ $ cat > notes.txt"))
                echo = next(i for i, line in enumerate(log._lines) if line.plain.startswith("▸ $ echo fold-out-1"))
                r["a restored session folds and clips them too"] = (
                    len([row for row in log._rows if row[0] == index]) == 3
                    and log._lines[echo + 1].plain == "fold-out-1" and log._lines[echo + 1].owner is log._lines[echo]
                    and "fold-out-1" not in {log._lines[row[0]].plain for row in log._rows})
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
            shutil.rmtree(tmp, ignore_errors=True)
        for name, ok in results.items():
            self.check(f"tui clip: {name}", ok, repr(results) if not ok else "")

    def test_live_call_llm(self):
        c = self.make_commander()
        msgs = [
            {"role": "system", "content": "You are a terse assistant."},
            {"role": "user", "content": "Reply with the single word: pong"},
        ]
        try:
            resp = c.call_llm_api(msgs, use_tools=False)
        except Exception as e:  # noqa: BLE001
            self.check("live call_llm_api succeeded", False, f"exception: {e}")
            return
        msg = resp.get("choices", [{}])[0].get("message", {})
        self.check("live call_llm_api returned message", bool(msg), repr(resp)[:200])
        content = msg.get("content")
        self.check(
            "live call_llm_api returned content",
            isinstance(content, str) and len(content) > 0,
            repr(content)[:200],
        )

    def test_run_loop(self):
        c = self.make_commander(max_steps=8)
        try:
            c.run("Reply with the single word: pong, then stop.")
        except Exception as e:  # noqa: BLE001
            self.check("run() agent loop completed", False, f"exception: {e}")
            return
        self.check("run() agent loop completed", True)


    # ------------------------------------------------------------------ #
    # Ralph loop, verify gate, project instructions, file tools, headless  #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _done(text="done\nTASKCOMPLETE"):
        return [fake_openai.content_chunk(text), fake_openai.usage_chunk(1, 1)]

    @staticmethod
    def _call(tool, args, id="c1"):
        return [fake_openai.tool_call_chunk(0, id=id, name=tool, arguments=json.dumps(args)),
                fake_openai.usage_chunk(1, 1)]

    def test_completion_marker(self):
        has = aic._has_marker
        self.check("marker: own line", has("All good.\nTASKCOMPLETE\n", "TASKCOMPLETE"))
        self.check("marker: end of message", has("All done. TASKCOMPLETE", "TASKCOMPLETE"))
        self.check("marker: markup and promise tag", has("**TASKCOMPLETE**", "TASKCOMPLETE")
                   and has("<promise>TASKCOMPLETE</promise>", "TASKCOMPLETE"))
        self.check("marker: a mention does not count",
                   not has("I will emit TASKCOMPLETE once the tests pass.", "TASKCOMPLETE")
                   and not has("NOTTASKCOMPLETE", "TASKCOMPLETE"))
        c, fake = self.make_fake_commander([self._done("I'll say TASKCOMPLETE when the tests pass."), self._done()])
        status = c.run("task")
        self.check("marker: a mention keeps the run going", status == "complete" and len(fake.calls) == 2,
                   f"status={status} calls={len(fake.calls)}")

    def test_file_tools(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            c = self.make_commander()
            path = os.path.join(tmp, "sub", "a.py")

            def call(name, **args):
                return c._run_file_tool(name, args, [])
            r = call("write_file", path=path, content="one\ntwo\nthree\n")
            self.check("files: write_file creates parents", r.startswith("OK: created") and os.path.isfile(path), r)
            r = call("read_file", path=path)
            self.check("files: read_file numbers lines", r == "1\tone\n2\ttwo\n3\tthree\n", repr(r))
            r = call("read_file", path=path, offset=2, limit=1)
            self.check("files: read_file offset/limit", r.startswith("2\ttwo\n") and "offset=3" in r, repr(r))
            r = call("edit_file", path=path, old_string="two", new_string="TWO")
            self.check("files: edit_file replaces a unique string",
                       r.startswith("OK") and open(path).read() == "one\nTWO\nthree\n", r)
            r = call("edit_file", path=path, old_string="missing", new_string="x")
            self.check("files: edit_file reports a missing string", r.startswith("ERROR") and "not found" in r, r)
            call("write_file", path=path, content="x\nx\n")
            r = call("edit_file", path=path, old_string="x", new_string="y")
            self.check("files: edit_file refuses an ambiguous string", "occurs 2 times" in r, r)
            r = call("edit_file", path=path, old_string="x", new_string="y", replace_all=True)
            self.check("files: edit_file replace_all", open(path).read() == "y\ny\n", r)
            with open(path, "w", newline="") as f:
                f.write("a\r\nb\r\n")
            call("edit_file", path=path, old_string="a\nb", new_string="a\nc")
            self.check("files: edit_file keeps CRLF line endings", open(path, newline="").read() == "a\r\nc\r\n")
            r = call("edit_file", path=os.path.join(tmp, "nope.py"), old_string="a", new_string="b")
            self.check("files: edit_file on a missing file", "does not exist" in r, r)
            call("edit_file", path=path, old_string="c", new_string="c\nd")
            self.check("files: lines added to a CRLF file end as its others", open(path, newline="").read() == "a\r\nc\r\nd\r\n",
                       repr(open(path, newline="").read()))
            r = call("edit_file", path=path, old_string="a", new_string="a")
            self.check("files: an edit that changes nothing is an error", r.startswith("ERROR") and "the same" in r, r)
            code = "import os\n\ndef area(w, h):\n    if w < 0:\n        return 0\n    return w * h\n"
            for name, old, shown in (("spacing", "  if w < 0:\n      return 0\n", "4\t    if w < 0:\n5\t        return 0\n"),
                                     ("one line of several", "    if w < 0:\n        return None\n    return w * h",
                                      "4\t    if w < 0:\n5\t        return 0\n6\t    return w * h\n"),
                                     ("part of the only line", "def area(width, h):", "3\tdef area(w, h):\n")):
                call("write_file", path=path, content=code)
                r = call("edit_file", path=path, old_string=old, new_string="x")
                self.check(f"files: a string that differs in {name}: the error shows the closest lines",
                           "not found" in r and shown in r and open(path).read() == code, r)
            call("write_file", path=path, content="x\ny\nx\n")
            r = call("edit_file", path=path, old_string="x", new_string="z")
            self.check("files: an ambiguous string: the error says where", "at lines 1, 3" in r, r)
            c.max_output_bytes = 30
            call("write_file", path=path, content="".join(f"line {i}\n" for i in range(1, 21)))
            r = call("read_file", path=path)
            self.check("files: read_file cut at whole lines", r.startswith("1\tline 1\n") and "of 20" in r, repr(r))
            c.max_output_bytes = 10240
            # Models often send a JSON file's data as an object instead of text.
            data_path = os.path.join(tmp, "data.json")
            data = {"name": 'He said "hi"', "path": "C:\\Users", "tags": ["a b", 'e"f']}
            r = call("write_file", path=data_path, content=data)
            self.check("files: write_file accepts JSON object content",
                       r.startswith("OK") and json.load(open(data_path)) == data, r)
            r = call("write_file", path=data_path, content=5)
            self.check("files: write_file says what content it got", "it was a JSON int" in r, r)

            c2 = self.make_commander(auto_approve=False)
            c2.sink.auto_approve = False
            c2.sink.confirm = lambda command: "keep it as is"
            suggestions = []
            r = c2._run_file_tool("write_file", {"path": path, "content": "changed"}, suggestions)
            self.check("files: rejected edit leaves the file and keeps the suggestion",
                       "skipped" in r and "changed" not in open(path).read() and suggestions == ["keep it as is"], r)

            target = os.path.join(tmp, "b.txt")
            c3, fake = self.make_fake_commander([self._call("write_file", {"path": target, "content": "hi\n"}),
                                                 self._done()])
            c3.run("write it")
            tool = next(m for m in c3.conversation_history if m.get("role") == "tool")
            self.check("files: the agent loop runs file tools",
                       open(target).read() == "hi\n" and tool["content"].startswith("OK: created"), tool["content"])
            self.check("files: tool schemas offered", {t["function"]["name"] for t in fake.calls[0]["tools"]}
                       == {"execute_bash", "read_file", "edit_file", "write_file", "todo", "task_complete"})

    def test_verify_gate(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            flag = os.path.join(tmp, "flag")
            c, fake = self.make_fake_commander([self._done(), self._done()],
                                               verify_command=f"test -f {flag} || {{ touch {flag}; exit 1; }}")
            status = c.run("task")
            feedback = [m for m in c.conversation_history if "[VERIFY FAILED]" in str(m.get("content"))]
            self.check("verify: a failing check sends the model back to work",
                       status == "complete" and len(fake.calls) == 2 and len(feedback) == 1,
                       f"status={status} calls={len(fake.calls)}")
            self.check("verify: the system prompt mentions the check", "test -f" in c.get_system_prompt())

    def test_ralph_loop(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            prompt = os.path.join(tmp, "PROMPT.md")
            with open(prompt, "w") as f:
                f.write("Build the thing.\n")
            c, fake = self.make_fake_commander([self._done("did item 1\nTASKCOMPLETE"),
                                                self._done("everything done\nLOOPCOMPLETE")])
            status = c.run_loop(prompt, 5)
            second = fake.calls[1]["messages"] if len(fake.calls) > 1 else []
            self.check("loop: LOOPCOMPLETE ends the loop", status == "loop_complete" and len(fake.calls) == 2,
                       f"status={status} calls={len(fake.calls)}")
            self.check("loop: each iteration starts from a fresh context",
                       [m["role"] for m in second] == ["system", "user"]
                       and second[1]["content"] == "Build the thing."
                       and "Loop mode (iteration 2)" in second[0]["content"], repr(second)[:300])
            self.check("loop: loop mode is off afterwards", c.loop_iteration == 0
                       and "Loop mode" not in c.get_system_prompt())
            c2, fake2 = self.make_fake_commander([self._done()] * 3)
            status = c2.run_loop(prompt, 2)
            self.check("loop: max_iterations", status == "max_iterations" and len(fake2.calls) == 2,
                       f"status={status} calls={len(fake2.calls)}")
            c3, _ = self.make_fake_commander()
            self.check("loop: a missing prompt file is an error",
                       c3.run_loop(os.path.join(tmp, "missing.md")) == "error")

    def test_shell_and_cwd(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            sub = os.path.join(tmp, "sub")
            c = self.make_commander()
            out, code = c.execute_bash_command("[[ 1 == 1 ]] && arr=(a b) && echo ${arr[1]}")
            self.check("shell: bash syntax works", code == 0 and out.strip() == "b", repr(out))
            c.execute_bash_command(f"cd {shlex.quote(tmp)} && mkdir sub && cd sub")
            out, _ = c.execute_bash_command("pwd")
            self.check("cwd: a cd carries over", c.cwd == sub and out.strip() == sub, f"{c.cwd} {out!r}")
            _, code = c.execute_bash_command("cd /; exit 3")
            self.check("cwd: followed on failure, exit code intact", code == 3 and c.cwd == "/", f"{code} {c.cwd}")
            c.execute_bash_command(f"cd {shlex.quote(sub)}")
            r = c._run_file_tool("write_file", {"path": "f.txt", "content": "x"}, [])
            self.check("cwd: file tools resolve relative paths against it",
                       os.path.isfile(os.path.join(sub, "f.txt")), r)
            out, _ = c.execute_bash_command("pwd", cwd=tmp)
            self.check("cwd: an explicit cwd is not followed", out.strip() == tmp and c.cwd == sub, repr(out))
            c.execute_bash_command(f"rm -rf {shlex.quote(sub)}")
            out, _ = c.execute_bash_command("pwd")
            self.check("cwd: a vanished directory falls back to the start",
                       c.cwd == c.start_cwd and out.strip() == c.start_cwd, f"{c.cwd} {out!r}")
            c2, _ = self.make_fake_commander([self._call("execute_bash", {"command": f"cd {shlex.quote(tmp)}"}),
                                              self._done()])
            c2.run("go")
            tool = next(m for m in c2.conversation_history if m.get("role") == "tool")
            self.check("cwd: the model is told the directory changed",
                       tool["content"].endswith(f"[working directory is now {tmp}]"), repr(tool["content"]))
            self.check("cwd: saved in the session", c2.session_snapshot()["cwd"] == tmp)
            c2.persist_history = False
            c2.client = fake_openai.FakeOpenAIClient([self._done()])
            c2.run("fresh")
            self.check("cwd: a fresh conversation starts where aic started", c2.cwd == c2.start_cwd, c2.cwd)

    def test_read_only_commands(self):
        ro = aic._is_read_only
        safe = ["ls -la", "git status", "grep -rn 'a|b' src | head -5", "cat x 2>/dev/null || echo none",
                "cd sub && ls", "find . -name '*.py'", "git log --oneline -5", "sort a | uniq -c",
                "wc -l a b 2>&1", "git branch -a", "[ -f x ] && cat x", "cat ~/.bashrc", "echo '$HOME'",
                "# look around\nls", "ls  # a comment; rm x", 'grep "foo$" x', 'echo "\\$5"', "rg --pretty x .",
                "cd sub &&\nls -la", "ls |\n head -3", "ls\n\npwd\n", "ls \\\n  -la", "git diff --output-indicator-new=x",
                "sed -n '10,20p' f", "sed -n '/^def a/,/^$/p;$=' f g", "cat x | sed -n 5p", "date '+%F %T'",
                "command -v node", "sleep 2 && tail -5 x.log", "file -b x.png",
                # patterns whose matches cannot be options that write, and $?, a number
                "ls *.py", "wc -l src/*.ts *.md", "grep -rn foo . --include=*.py", "rg foo --glob=*.py", "sort ./*.txt",
                "git diff src/*.py", "find src/* -name x", "grep x f; echo $?", 'ls; echo "exit: $?"',
                # awk that only prints
                "awk 'NR>=10 && NR<=20 {printf \"%d\\t%s\\n\", NR, $0}' f", "awk -F: '{print $1}' f", "awk -F , -v n=3 '$1==n' f",
                "awk 'NR>1 {print $2}' f", "awk 'length > 120' f g", "printf '%s\\n' a -v", "test -d a && [ -f b ]"]
        unsafe = ["rm x", "ls > out", "ls >| out", "echo $(rm x)", "cat `x`", "ls; rm -rf x", "ls\nrm x",
                  "find . {-delete,}", "find . $'-delete'", "echo -delete; find . $_", "find . ${X:--delete}",
                  "rg {--pre=sh,} x .", "uniq a*", 'grep x "$f"', "tree -R -H . -L 1",
                  "find . -delete", "find . -exec rm {} +", "git push", "git branch -D x", "sort -o out x",
                  "./ls", "FOO=1 ls", "ls &", "uniq a b", "cat a#b; rm x", "ls | sh", "tee x", "python3 -c 1",
                  "git -c core.pager=x log", "git diff --output=x", "cat <(rm x)", "'unterminated", "",
                  "sort -no out x", "git grep -iO x", "tree -ao out", "printenv",
                  "rg --hostname-bin ./x --hyperlink-format 'x://{host}{path}' foo .",
                  # what the shell joins, splits or drops: line continuations, comments, quotes, control characters
                  "find . -name victim -del\\\nete", "ls #'\nrm victim #'", "ls # list \\\nrm victim",
                  "find . \"a\\\nb\" {-delete,} \"c\"", "find ';' x -delete", "ls\r#x\nrm y", "ls \\", "ls\x0brm x",
                  # abbreviated long options, and an input of - before the output
                  "sort --o=out x", "sort --co=./prog x", "git grep --open=./prog x", "cat x | uniq - out",
                  "uniq -- a b", "file -C -m x", "file --comp",
                  # sed, date and command do more than print
                  "sed -i 5p f", "sed -n 5p f -i", "sed -n '1w out' f", "sed -n '1p\nw out' f", "sed '1e rm x' f",
                  "sed -n '/a/w out' f", "sed -n 's/a/b/w out' f", "sed -f script f", "sed -n -e 5p f",
                  "date -s 2020-01-01", "date 010100002020", "command rm x", "command -p ls",
                  # a file's name may be an option (-delete, -o, --pre=x.py), a second operand or a script
                  "find *", "find . -name *", "sort *.txt", "rg x *", "git diff *", "tree -*", "file *", "uniq src/*",
                  "sed -n *", "sed -n 5p *", "awk *", "date *", "test *", "printf *", "l* x", "git grep --o*=x y",
                  # these set a variable (then ls is another program), or run the $(..) of a subscript
                  "printf -v PATH bin; ls", "printf -vPATH bin", "printf '-v' x y", "test -v 'a[$(rm x)]'",
                  "[ ! -v 'a[$(rm x)]' ]", "printf \"-$?\" && rm x",
                  "awk '{print > $1}' f", "awk '{print >> \"out\"}' f", "awk '{print | \"sh\"}' f", "awk '{system($0)}' f",
                  "awk 'BEGIN{\"rm x\" | getline}'", "awk '/{/ {print > \"out\"}' f", "awk -f prog f", "awk -i inplace 1 f",
                  "awk '@load \"x\"; 1' f", "awk 1 f -i", "awk -o x f", "awk"]
        self.check("read-only: plain reads qualify", all(ro(cmd) for cmd in safe), [cmd for cmd in safe if not ro(cmd)])
        self.check("read-only: writes, substitutions and unknowns do not", not any(ro(cmd) for cmd in unsafe),
                   [cmd for cmd in unsafe if ro(cmd)])
        two_calls = [[fake_openai.tool_call_chunk(0, id="a", name="execute_bash", arguments='{"command": "ls"}'),
                      fake_openai.tool_call_chunk(1, id="b", name="execute_bash",
                                                  arguments='{"command": "rm -f no-such-file"}'),
                      fake_openai.usage_chunk(1, 1)], self._done()]
        for reads, expected in ((True, ["rm -f no-such-file"]), (False, ["ls", "rm -f no-such-file"])):
            c, _ = self.make_fake_commander([list(t) for t in two_calls], auto_approve=False,
                                            auto_approve_reads=reads)
            asked = []
            c.sink.confirm = lambda command, asked=asked: asked.append(command) or "n"
            c.run("look")
            self.check(f"read-only: {'only writes ask' if reads else '--confirm-reads asks for all'}",
                       asked == expected, repr(asked))

    def test_read_only_sandbox(self):
        """Plan mode and read-only subagents: with Landlock any command runs, writing only to the agent's
        $TMPDIR (in /dev/shm); without it, only what _is_read_only and _is_web_read accept."""
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            c = self.make_commander(read_only=True)
            c.cwd = c.start_cwd = tmp
            run = lambda command: c._run_command("t", "execute_bash", command, {}, [])  # noqa: E731
            if c._read_only_layer() is not None:
                wrote = run('touch x; echo in-tmp > "$TMPDIR/y" && cat "$TMPDIR/y"')
                self.check("read-only sandbox: any command runs, writing only to its $TMPDIR",
                           "Permission denied" in wrote and "in-tmp" in wrote and not os.listdir(tmp)
                           and c._scratch.startswith("/dev/shm/")
                           and "n1\nn2" in run("for i in 1 2; do echo n$i; done"), repr(wrote))
                self.check("read-only sandbox: the prompt says so", "except in $TMPDIR" in c.get_system_prompt())
                scratch = c._scratch
                c._cleanup()
                self.check("read-only sandbox: its $TMPDIR goes with it", not os.path.exists(scratch))
        original = aic._write_only_to
        aic._write_only_to = lambda path: None
        try:
            c = self.make_commander(read_only=True)
            self.check("read-only sandbox: without Landlock, only read-only commands run",
                       c._run_command("t", "execute_bash", "touch x", {}, []).startswith("Not run: you are read-only")
                       and "read-only commands, web searches" in c.get_system_prompt())
        finally:
            aic._write_only_to = original

    def test_todo_reminder(self):
        """A task list left unchanged for TODO_REMINDER_STEPS steps of tool calls gets a
        one-line reminder in the last tool result; an update resets the count."""
        items = [{"text": "write it", "status": "in_progress"}, {"text": "test it", "status": "pending"}]
        bash = lambda n: self._call("execute_bash", {"command": f"echo {n}"}, id=f"b{n}")
        c, fake = self.make_fake_commander([
            self._call("todo", {"items": items}, id="t1"), bash(1), bash(2), bash(3),
            self._call("todo", {"items": [dict(items[0], status="done"), dict(items[1], status="in_progress")]},
                       id="t2"),
            bash(4), bash(5), bash(6), bash(7), bash(8), bash(9), self._call("task_complete", {"summary": "done"}, id="end")])
        c.run("task")
        results = {m["tool_call_id"]: m["content"] for m in c.conversation_history if m.get("role") == "tool"}
        note = '[todo] Your task list still shows "write it" in progress and has not changed for 3 steps.'
        self.check("todo reminder: after 3 quiet steps, in the last result",
                   note in results.get("b3", "") and not any("[todo]" in results.get(k, "") for k in ("b1", "b2")),
                   repr(results.get("b3")))
        self.check("todo reminder: the model gets it", any(note in str(m.get("content"))
                                                           for m in fake.calls[4]["messages"]))
        self.check("todo reminder: an update resets the count",
                   not any("[todo]" in results.get(k, "") for k in ("b4", "b5"))
                   and '"test it" in progress' in results.get("b6", ""), repr(results))
        self.check("todo reminder: once per state of the list",
                   not any("[todo]" in results.get(k, "") for k in ("b7", "b8", "b9")), repr(results))
        self.check("todo reminder: the tool says when to update",
                   "as soon as you finish an item" in next(t["function"]["description"] for t in c.tool_schemas
                                                           if t["function"]["name"] == "todo"))

    def test_limits_end_with_an_answer(self):
        # --time-limit: the step that passes it is the last; one call without tools gives the result
        c, fake = self.make_fake_commander([self._call("execute_bash", {"command": "sleep 0.3"}),
                                            self._done("The answer so far: x.")], time_limit=0.1)
        status = c.run("task")
        results = [e[1] for e in c.sink.events if e[0] == "RESULT"]
        shutdown = [e[1] for e in c.sink.events if e[0] == "SHUTDOWN"][-1]
        self.check("time limit: the request ends at the limit", status == "time_limit" and len(fake.calls) == 2,
                   f"status={status} calls={len(fake.calls)}")
        self.check("time limit: the last call keeps the tools but forbids calling them",
                   fake.calls[0]["tool_choice"] == "auto" and "tools" in fake.calls[1]
                   and fake.calls[1]["tool_choice"] == "none")
        self.check("time limit: no 'continue' before the final note",
                   aic._CONTINUE_PROMPT not in [m.get("content") for m in fake.calls[1]["messages"]])
        self.check("time limit: the final answer is the result",
                   results == [{"text": "The answer so far: x.", "source": "time_limit", "complete": False}]
                   and shutdown["result"] == "The answer so far: x." and aic._EXIT_CODES["time_limit"] == 2,
                   repr(results))
        self.check("time limit: told to answer without tools",
                   "no more tool calls" in fake.calls[1]["messages"][-1]["content"])
        self.check("time limit: in the system prompt", "time limit of 6 seconds" not in c.get_system_prompt()
                   and "time limit of" in c.get_system_prompt() and "time limit of" in
                   self.make_commander(time_limit=600, fast=True).get_system_prompt()
                   and "time limit" not in self.make_commander().get_system_prompt())
        # near the limit the model is told to finish, once
        c, fake = self.make_fake_commander([self._call("execute_bash", {"command": "sleep 2.65"}),
                                            self._call("task_complete", {"summary": "done"}, id="c2")], time_limit=3)
        status = c.run("task")
        notes = [m for m in fake.calls[1]["messages"] if "near its limit" in str(m.get("content"))]
        self.check("time limit: a wrap-up note near the end", status == "complete" and len(notes) == 1
                   and "call task_complete" in notes[0]["content"], f"status={status}")
        # --max-steps ends the same way
        c, fake = self.make_fake_commander([self._call("execute_bash", {"command": "true"}),
                                            self._call("execute_bash", {"command": "true"}, id="c2"),
                                            self._done("partial")], max_steps=2)
        status = c.run("task")
        self.check("max steps: a final answer", status == "max_steps" and c.final_summary == "partial"
                   and ("RESULT", {"text": "partial", "source": "max_steps", "complete": False}) in c.sink.events,
                   f"status={status}")
        self.check("max steps: told to finish before the limit",
                   any("2 steps left" in str(m.get("content")) for m in fake.calls[0]["messages"]))
        # the model need not answer: the request ends as before (after asking once more without tools)
        c, fake = self.make_fake_commander([self._call("execute_bash", {"command": "true"}),
                                            [fake_openai.usage_chunk(1, 1)], [fake_openai.usage_chunk(1, 1)]],
                                           max_steps=1)
        status = c.run("task")
        self.check("max steps: no final answer, no result", status == "max_steps" and c.final_summary == ""
                   and not any(e[0] == "RESULT" for e in c.sink.events) and len(fake.calls) == 3,
                   f"status={status} calls={len(fake.calls)}")
        # a server that refuses tool_choice, or a model that calls a tool anyway: once more without tools
        for refusal in (ValueError("tool_choice 'none' is not supported"),
                        self._call("execute_bash", {"command": "true"}, id="c9")):
            c, fake = self.make_fake_commander([self._call("execute_bash", {"command": "true"}), refusal,
                                                self._done("partial")], max_steps=1)
            status = c.run("task")
            self.check(f"max steps: the final answer without tools after "
                       f"{'an error' if isinstance(refusal, Exception) else 'a tool call'}",
                       status == "max_steps" and c.final_summary == "partial" and len(fake.calls) == 3
                       and "tools" not in fake.calls[2], f"status={status} calls={len(fake.calls)}")
        # --time-limit takes 0 or a positive, finite number of seconds
        parser, taken = aic.build_parser(), []
        for value in ("inf", "-5", "nan", "soon"):
            try:
                with contextlib.redirect_stderr(io.StringIO()):
                    parser.parse_args(["--time-limit", value])
                taken.append(value)
            except SystemExit:
                pass
        self.check("time limit: only 0 or a positive, finite number of seconds",
                   not taken and parser.parse_args(["--time-limit", "90"]).time_limit == 90.0
                   and parser.parse_args([]).time_limit == 0, repr(taken))
        self.check("time limit: the agent ignores an invalid one",
                   self.make_commander(time_limit=float("inf")).time_limit == 0
                   and "time limit" not in self.make_commander(time_limit=-5).get_system_prompt())

    def test_nobody_to_approve(self):
        c, fake = self.make_fake_commander([self._call("execute_bash", {"command": "rm -rf build"}),
                                            self._call("execute_bash", {"command": "echo hi | wc -c"}, id="c2"),
                                            self._call("write_file", {"path": "x.txt", "content": "x"}, id="c3"),
                                            self._done()], auto_approve=False)
        def closed(_command):
            raise EOFError
        c.sink.confirm = closed
        c.run("task")
        results = {m["tool_call_id"]: m["content"] for m in c.conversation_history if m.get("role") == "tool"}
        self.check("no approver: found when the input is closed", c.no_approver)
        self.check("no approver: the refusal says why and what runs",
                   results.get("c1", "").startswith("Not run: nobody can approve commands")
                   and "Read-only means" in results.get("c1", ""), repr(results.get("c1")))
        self.check("no approver: read-only commands still run",
                   results.get("c2", "").startswith("Command executed with exit code 0.\nOutput:\n3"),
                   repr(results.get("c2")))
        self.check("no approver: file changes refused",
                   results.get("c3", "").startswith("Not run: nobody can approve write_file"), repr(results.get("c3")))
        self.check("no approver: told in the system prompt",
                   "Nobody can approve commands" in c.get_system_prompt()
                   and "Nobody can approve commands" in self.make_commander(no_approver=True, auto_approve=False,
                                                                            fast=True).get_system_prompt()
                   and "Nobody can approve" not in self.make_commander(no_approver=True).get_system_prompt())
        self.check("no approver: a user who says no is still a user",
                   self.make_commander(auto_approve=False)._refusal("command").startswith("Not run")
                   and not self.make_commander(auto_approve=False).no_approver)

    def test_result_event_and_format(self):
        c, fake = self.make_fake_commander([self._call("task_complete", {"summary": "All done."})])
        c.run("task")
        self.check("result: the task_complete summary is an event",
                   ("RESULT", {"text": "All done.", "source": "task_complete", "complete": True}) in c.sink.events
                   and [e[1] for e in c.sink.events if e[0] == "SHUTDOWN"][-1]["result"] == "All done.")
        c, fake = self.make_fake_commander([self._done("Here it is.\nTASKCOMPLETE")])
        c.run("task")
        self.check("result: a completion marker's text, without the marker", c.final_summary == "Here it is.",
                   repr(c.final_summary))
        c, fake = self.make_fake_commander([
            self._call("task_complete", {"summary": "The result is {a: 1}"}),
            self._call("task_complete", {"summary": "42"}, id="c2"),
            self._call("task_complete", {"summary": "```json\n{\"a\": 1}\n```"}, id="c3")], result_format="json")
        status = c.run("task")
        results = {m["tool_call_id"]: m["content"] for m in c.conversation_history if m.get("role") == "tool"}
        self.check("json result: prose is refused with the parse error",
                   results.get("c1", "").startswith("Not accepted: the summary must be one JSON value"), repr(results))
        self.check("json result: a bare number is refused", "not an object or an array" in results.get("c2", ""))
        self.check("json result: a fenced object is taken, without the fence",
                   status == "complete" and c.final_summary == '{"a": 1}', f"{status} {c.final_summary!r}")
        schema = next(t for t in c.tool_schemas if t["function"]["name"] == "task_complete")
        self.check("json result: the tool and the prompt ask for JSON",
                   "one JSON value" in schema["function"]["parameters"]["properties"]["summary"]["description"]
                   and "one JSON value" in c.get_system_prompt() and "short summary" not in c.get_system_prompt())
        c, fake = self.make_fake_commander([self._call("task_complete", {"summary": "no"}, id=f"t{i}")
                                            for i in range(4)], result_format="json")
        status = c.run("task")
        self.check("json result: taken as it is after 3 refusals", status == "complete" and c.final_summary == "no"
                   and len(fake.calls) == 4, f"{status} {len(fake.calls)}")
        text = self.make_commander(result_format="text")
        self.check("text result: the complete result, not a short summary",
                   "complete result the task asks for" in text.get_system_prompt()
                   and "short summary" not in text.get_system_prompt()
                   and "short summary" in self.make_commander().get_system_prompt())
        self.check("unfence: only a fence around everything", aic._unfence("```\n[1]\n```") == "[1]"
                   and aic._unfence("a ```x``` b") == "a ```x``` b")

    def test_nogui_steering(self):
        def until(cond, timeout=5.0):
            end = time.monotonic() + timeout
            while time.monotonic() < end and not cond():
                time.sleep(0.01)
            return cond()

        def answer_in_thread(router):
            got = {}
            def run():
                try:
                    got["answer"] = router.answer()
                except EOFError:
                    got["eof"] = True
            thread = threading.Thread(target=run, daemon=True)
            thread.start()
            until(lambda: router._slot is not None)
            return got, thread

        r, w = os.pipe()
        steered = []
        router = aic._InputRouter(r, steered.append)
        self.check("steer: a pipe is not a terminal", not router.tty and router._foreground())
        os.write(w, b"use the fast path\n\n")
        self.check("steer: a line with no prompt open steers (an empty one is dropped)",
                   until(lambda: steered == ["use the fast path"]), repr(steered))
        got, thread = answer_in_thread(router)
        os.write(w, b"/steer and keep it short\n")
        self.check("steer: /steer steers while a prompt is open, which keeps waiting",
                   until(lambda: steered[-1:] == ["and keep it short"]) and "answer" not in got, repr(got))
        os.write(w, "y\n".encode())
        thread.join(5)
        self.check("steer: the next line answers the prompt", got.get("answer") == "y", repr(got))
        cmd_r, cmd_w = os.pipe()
        router.attach(cmd_w)
        os.write(w, b"secret\n/steer not for the command\n")
        self.check("steer: while a command runs, lines go to it and /steer still steers",
                   until(lambda: steered[-1:] == ["not for the command"])
                   and os.read(cmd_r, 100) == b"secret\n", repr(steered))
        router.attach(None)
        os.close(cmd_r)
        os.close(cmd_w)
        got, thread = answer_in_thread(router)
        os.write(w, "partial line, no newline".encode())
        os.close(w)
        thread.join(5)
        self.check("steer: a last line without a newline still counts at EOF",
                   got.get("answer") == "partial line, no newline", repr(got))
        try:
            router.answer()
            closed = False
        except EOFError:
            closed = True
        self.check("steer: once the input is closed, a prompt gets EOFError", closed)
        os.close(r)
        # a pending prompt learns of EOF too
        r, w = os.pipe()
        router = aic._InputRouter(r, steered.append)
        got, thread = answer_in_thread(router)
        os.close(w)
        thread.join(5)
        self.check("steer: a prompt open when the input closes gets EOFError", got.get("eof"), repr(got))
        os.close(r)
        # the console sink takes its answers from the router
        r, w = os.pipe()
        sink = aic.ConsoleSink()
        sink.router = aic._InputRouter(r, steered.append)
        os.write(w, b"n\n")
        with contextlib.redirect_stdout(io.StringIO()) as shown:
            answer = sink.confirm("ls")
        self.check("steer: the console sink asks through the router", answer == "n" and "Run it?" in shown.getvalue(),
                   repr(answer))
        command = "echo one\n" + "x" * 400 + "\nrm -rf important"
        with contextlib.redirect_stdout(io.StringIO()) as shown:
            thread = threading.Thread(target=lambda: sink.confirm(command, "sub"))
            thread.start()
            until(lambda: "Run it?" in shown.getvalue())
            sink.emit("SWARM", {"agent": "other", "event": "CMD_EXEC", "subagent": 2, "command": "grep x y"})
            during = shown.getvalue()
            os.write(w, b"n\n")
            thread.join(5)
        self.check("nogui: a subagent's command is shown whole before it is approved", command in during, during)
        self.check("nogui: what another one prints does not hide the question",
                   "grep x y" in during and during.endswith(f"[sub] {aic._RUN_IT}"), during[-200:])
        os.close(w)
        until(lambda: sink.router._closed)
        os.close(r)
        # end to end: a line typed before the step reaches the model as a suggestion
        c, fake = self.make_fake_commander([self._call("task_complete", {"summary": "ok"})])
        r, w = os.pipe()
        aic._InputRouter(r, c.inject_suggestion)
        os.write(w, b"use the fast path\n")
        until(lambda: not c.suggestion_queue.empty())
        c.run("task")
        self.check("steer: the agent reads it at its next step",
                   "[Suggestion from user] use the fast path" in [m.get("content") for m in fake.calls[0]["messages"]])
        os.close(w)
        time.sleep(0.05)
        os.close(r)
        # when it is on
        parser = aic.build_parser()
        args = parser.parse_args(["--nogui", "--steer", "x"])
        args.no_approver = False
        self.check("steer: --steer parses", args.steer and not parser.parse_args([]).steer)
        r, w = os.pipe()
        saved = sys.stdin
        try:
            sys.stdin = os.fdopen(r, "r", closefd=False)
            c = self.make_commander()
            off = aic._start_steering(argparse.Namespace(steer=False, no_approver=False), c, c.sink)
            on = aic._start_steering(argparse.Namespace(steer=True, no_approver=False), c, c.sink)
            none = aic._start_steering(argparse.Namespace(steer=True, no_approver=True), c, c.sink)
        finally:
            sys.stdin = saved
        self.check("steer: a pipe only with --steer, never when nobody can answer",
                   off is None and isinstance(on, aic._InputRouter) and none is None
                   and any(e[0] == "LOG" and "[STEER]" in e[1].get("text", "") for e in c.sink.events))
        os.close(w)
        time.sleep(0.05)
        os.close(r)

    def test_swarm(self):
        """--swarm / /swarm: an orchestrator starts a team, which talks over the chat file, writes only in the
        swarm's workspace (and /tmp), and whose answer joins the main conversation; the user steers it."""
        import re as _re
        import shutil as _shutil
        import tempfile as _tempfile
        from types import SimpleNamespace as NS
        base = os.path.join(os.path.expanduser("~"), ".cache")  # outside /tmp and /dev, where swarms may write
        try:
            os.makedirs(base, exist_ok=True)
            project = os.path.realpath(_tempfile.mkdtemp(prefix="temple-swarm-test-", dir=base))
        except OSError:
            base, project = None, os.path.realpath(_tempfile.mkdtemp())
        main = self.make_commander()
        main.cwd = main.start_cwd = project
        main.sandbox_enabled = bool(base and aic.sys.platform == "linux")  # the swarm's writes are confined
        import subprocess as _subprocess
        outsider = _subprocess.Popen(["sleep", "60"])  # one of the user's processes: the swarm cannot signal it

        def call(name, args, i=0):
            return {"id": f"{name}{i}{time.monotonic_ns()}", "type": "function",
                    "function": {"name": name, "arguments": json.dumps(args)}}

        def reply(content="", calls=()):
            msg = NS(content=content, tool_calls=None, reasoning_content=None)
            chunks = [NS(usage=None, choices=[NS(finish_reason="stop", delta=msg)])] if content else []
            for i, c in enumerate(calls):
                tc = NS(index=i, id=c["id"], function=NS(name=c["function"]["name"], arguments=c["function"]["arguments"]))
                chunks.append(NS(usage=None, choices=[NS(finish_reason=None, delta=NS(content=None, tool_calls=[tc],
                                                                                     reasoning_content=None))]))
            return chunks + [NS(usage=NS(prompt_tokens=100, completion_tokens=10), choices=[])]

        class Team:
            """One fake endpoint for every agent: it answers by the name in the system prompt."""
            def __init__(self):
                self.chat = self.completions = self
                self.prompts = {}

            def create(self, **params):
                msgs = params["messages"]
                system = msgs[0]["content"]
                name = ("orchestrator" if "Swarm orchestrator" in system
                        else _re.search(r"\*\*Swarm:\*\* you are (\S+),", system).group(1))
                self.prompts[name] = system
                turn = sum(m["role"] == "assistant" for m in msgs)
                seen = " ".join(str(m.get("content")) for m in msgs)
                workspace = _re.search(r"private workspace (\S+?)\.? ", system).group(1)
                if name == "orchestrator":
                    if turn == 0:
                        return iter(reply("Planning.", [
                            call("post_message", {"text": "Plan: researcher-1 finds the bug, developer-2 fixes it."}),
                            call("spawn_agent", {"name": "researcher-1", "system_prompt": "You are a code researcher.",
                                                 "task": "Find why add() is wrong."}, 1),
                            call("spawn_agent", {"name": "developer-2", "system_prompt": "You are a developer.",
                                                 "task": "Write the fix as a patch."}, 2)]))
                    if turn == 1:
                        main.inject_suggestion("also mention the docs")  # the user steering the swarm
                        return iter(reply(calls=[call("task_complete", {"summary": "too early"})]))
                    if seen.count("[finished:") >= 2:
                        return iter(reply(calls=[call("task_complete", {"summary": "The fix is in the workspace."})]))
                    return iter(reply(calls=[call("wait_for_team", {"seconds": 20})]))
                if name == "developer-2" and turn == 0:
                    time.sleep(1.5)  # still working when the orchestrator tries to finish
                if name == "researcher-1" and turn == 0:
                    return iter(reply(calls=[
                        call("post_message", {"text": "Found it: add() subtracts."}),
                        call("write_file", {"path": f"{workspace}/notes.md", "content": "add() subtracts\n"}, 1),
                        call("execute_bash", {"command": f"echo x > {project}/not-here.txt"}, 2),
                        call("execute_bash", {"command": f"pwd; kill {outsider.pid}"}, 3),
                        call("execute_bash", {"command": "mkfifo fifo && python3 -c \"import socket; socket.socket("
                                                         "socket.AF_UNIX).bind('sock')\" && echo SOCKETS-OK"}, 4),
                        call("execute_bash", {"command": "touch \"$TMPDIR/t\" && echo TMP=$TMPDIR TMUX=$TMUX_TMPDIR; "
                                                         f"touch /tmp/{os.path.basename(project)}-probe"}, 5),
                        call("execute_bash", {"command": "nohup sleep 300 >/dev/null 2>&1 & echo LEFTOVER=$!"}, 6)]))
                return iter(reply(calls=[call("task_complete", {"summary": f"{name} done"})]))

        team = Team()
        main.client = team
        main.max_prompt_len, main._token_ratio = 50000, 1.25  # (what the parent learned of the endpoint)
        try:
            status = main.run_swarm("fix add() in utils.py", 3, 600)
            swarm = main.swarm
            chat = open(swarm.channel, encoding="utf-8").read()
            orch = swarm.members["orchestrator"]["agent"]
            results = [m["content"] for m in orch.conversation_history if m.get("role") == "tool"]
            researcher = swarm.members["researcher-1"]["agent"]
            r_results = [m["content"] for m in researcher.conversation_history if m.get("role") == "tool"]
            self.check("swarm: completes, the answer joins the main conversation as a reply",
                       status == "complete" and main.conversation_history[-1] == {
                           "role": "assistant", "content": "The fix is in the workspace."}
                       and main.conversation_history[-2]["content"] == "fix add() in utils.py", f"status={status}")
            self.check("swarm: every agent sizes its context as the parent does (window, token measurements)",
                       all(m["agent"].max_prompt_len == 50000 and m["agent"]._token_ratio == 1.25
                           and m["agent"].client is team for m in swarm.members.values()),
                       [(n, m["agent"].max_prompt_len, m["agent"]._token_ratio) for n, m in swarm.members.items()])
            self.check("swarm: the workspace is a private directory under work/swarm/",
                       swarm.dir.startswith(os.path.join(project, "work", "swarm", "")) and os.path.isfile(swarm.channel))
            self.check("swarm: the chat has everyone's messages, by name",
                       "orchestrator: Plan: researcher-1" in chat and "researcher-1: Found it" in chat
                       and "researcher-1: [finished: complete]" in chat and "developer-2: [finished: complete]" in chat,
                       chat)
            self.check("swarm: what the user types reaches the chat as user", "user: also mention the docs" in chat, chat)
            self.check("swarm: task_complete is refused while the team works",
                       any(r.startswith("Not accepted:") and "developer-2" in r and "still working" in r
                           for r in results), repr(results[:4]))
            self.check("swarm: the specializations are the orchestrator's",
                       "**Your role (from the orchestrator):** You are a code researcher." in team.prompts["researcher-1"]
                       and "spawn_agent" not in json.dumps(researcher._tools()))
            self.check("swarm: workers see the chat's news at their steps",
                       any("[Swarm chat] New messages:" in str(m.get("content")) and "Plan: researcher-1" in str(m.get("content"))
                           for m in researcher.conversation_history))
            if main.sandbox_enabled:
                self.check("swarm: writes in the workspace work, elsewhere are denied",
                           os.path.isfile(os.path.join(swarm.dir, "notes.md"))
                           and not os.path.exists(os.path.join(project, "not-here.txt"))
                           and any("Permission denied" in r for r in r_results), repr(r_results))
                probe = os.path.join(project, "main-still-writes.txt")
                open(probe, "w").close()  # the limit was the swarm's threads', not this one's
                self.check("swarm: the main thread is not confined", os.path.isfile(probe))
                self.check("swarm: agents cannot signal processes they did not start",
                           outsider.poll() is None and any("not permitted" in r for r in r_results), repr(r_results))
                self.check("swarm: the sandbox allows FIFOs and Unix sockets (tmux, browsers) where it allows writes",
                           any("SOCKETS-OK" in r for r in r_results), repr(r_results))
            tmp_out = next((r for r in r_results if "TMP=" in r), "")
            self.check("swarm: agents' temp files go to the swarm's $TMPDIR, removed at its end",
                       f"TMP={swarm.tmp} TMUX={swarm.tmp}" in tmp_out and "$TMPDIR" in researcher.get_system_prompt()
                       and swarm.tmp in researcher.get_system_prompt() and not os.path.exists(swarm.tmp), tmp_out)
            if main.sandbox_enabled:
                probe = f"/tmp/{os.path.basename(project)}-probe"
                self.check("swarm: /tmp is read-only to the swarm", not os.path.exists(probe)
                           and "Permission denied" in tmp_out, tmp_out)
                with contextlib.suppress(OSError):
                    os.remove(probe)
            leftover = int(_re.search(r"LEFTOVER=(\d+)", " ".join(r_results)).group(1))
            try:
                state = open(f"/proc/{leftover}/stat").read().split(") ")[1][0]
            except OSError:
                state = "gone"
            self.check("swarm: processes the team leaves running are stopped at its end",
                       state in ("gone", "Z", "X"), state)
            lead = team.prompts["orchestrator"]
            self.check("swarm: the prompts teach a check first, races, fresh reviews, early versions, handoffs",
                       "First make the check" in lead and "the floor, not the check" in lead and "a race:" in lead
                       and "compare them all side by side" in lead and "One review-and-fix round" in lead and "fresh=true" in lead
                       and "first third of the time" in lead and "what you can measure" in team.prompts["researcher-1"]
                       and "handoff" in team.prompts["researcher-1"])
            self.check("swarm: checks and reviews use the deliverable as the user will, not a test mode",
                       "the way the user will use it" in lead and "fails a broken version" in lead
                       and "Never drop an entry unseen" in lead and "use the deliverable yourself as the user will" in lead and "not by estimates" in lead and "never bend the deliverable" in lead
                       and "the build deadline" in lead and "Pass its findings to a fixer" in lead and "not a sample" in lead
                       and "one shared file they all use" in lead and "fit together (the same style" in lead
                       and "Never change the deliverable only to pass the check" in team.prompts["researcher-1"]
                       and "capture-pane" in team.prompts["researcher-1"], lead)
            self.check("swarm: the prompts suit any task (no one kind's examples; documents and services too)",
                       not any(s in p for p in team.prompts.values()
                               for s in ("3D scene", "screen changes", "never changes", "restarting", "positions"))
                       and all("read in full" in p and "real requests" in p
                               for p in (lead, team.prompts["researcher-1"])), lead)
            self.check("swarm: agents' commands start in the workspace",
                       any(r.startswith("Command executed") and swarm.dir in r for r in r_results), repr(r_results))
            self.check("swarm: the team's tokens count in the session",
                       main.usage_totals["input_tokens"] >= 300 and any(e[0] == "SWARM" for e in main.sink.events))
            self.check("swarm: the result is the swarm's answer",
                       ("RESULT", {"text": "The fix is in the workspace.", "source": "task_complete", "complete": True})
                       in main.sink.events)
        finally:
            outsider.kill()
            _shutil.rmtree(project, ignore_errors=True)

        class Solo:
            """An orchestrator that would rather do the work itself: it only ever calls task_complete."""
            def __init__(self):
                self.chat = self.completions = self

            def create(self, **params):
                return iter(reply(calls=[call("task_complete", {"summary": "I did it myself."})]))
        project = _tempfile.mkdtemp()
        main = self.make_commander()
        main.cwd = main.start_cwd = project
        main.client = Solo()
        try:
            status = main.run_swarm("make it", 3, 600)
            results = [m["content"] for m in main.swarm.members["orchestrator"]["agent"].conversation_history
                       if m.get("role") == "tool"]
            self.check("swarm: finishing without a team is refused once (then accepted)",
                       status == "complete" and len(results) == 2 and "started no team" in results[0], repr(results))
        finally:
            _shutil.rmtree(project, ignore_errors=True)
        project = _tempfile.mkdtemp()
        main = self.make_commander()
        main.cwd = main.start_cwd = project
        try:
            swarm = aic.Swarm(main, 2, 600, "t")
            worker = swarm._agent("dev-1", "a role", "")
            swarm._agent("dev-2", "a role", "")
            swarm.post("orchestrator", "a long message " * 20)
            swarm.unread("dev-1")
            with open(swarm.channel, "w", encoding="utf-8") as f:  # an agent rewrote the chat with write_file
                f.write("orchestrator: PLAN in short\n")
            swarm.post("orchestrator", "after the rewrite")
            seen = swarm.unread("dev-1")
            self.check("swarm: a rewritten chat file is read again from its start",
                       seen == ["orchestrator: PLAN in short", "orchestrator: after the rewrite"], repr(seen))

            swarm.members["dev-1"]["read"] = os.path.getsize(swarm.channel)
            for sender, text in (("dev-2", "a detail for nobody"), ("dev-2", "@dev-1 your turn\ndetails"),
                                 ("dev-2", "@dev-10 not you"), ("orchestrator", "for everyone"),
                                 ("dev-2", "[finished: complete] done")):
                swarm.post(sender, text)
            swarm._deliver("dev-1")
            got = worker.conversation_history[-1]["content"]
            self.check("swarm: agents get the lead's messages, finish notices and those naming them, not the rest",
                       "@dev-1 your turn\n  details" in got and "for everyone" in got and "[finished:" in got
                       and "nobody" not in got and "@dev-10" not in got and "(2 more between other agents" in got, got)
            swarm._run_member = lambda name, task: None  # (no model behind these)
            full = swarm._spawn({"name": "dev-3", "system_prompt": "r", "task": "t"})
            swarm.members["dev-1"]["state"] = "complete"
            swarm.post("orchestrator", "the plan, which a reviewer must not see")
            started = swarm._spawn({"name": "reviewer", "system_prompt": "You review.", "task": "Review x.",
                                    "fresh": True})
            swarm.post("orchestrator", "@all the plan again")
            swarm.post("orchestrator", "@reviewer check y too")
            swarm._deliver("reviewer")
            reviewer = swarm.members["reviewer"]["agent"]
            seen = " ".join(str(m.get("content")) for m in reviewer.conversation_history)
            self.check("swarm: a fresh reviewer gets no plan or chat, only what names it; finished agents free slots",
                       full.startswith("Not started") and started.startswith("Started reviewer")
                       and "check y too" in seen and "must not see" not in seen and "plan again" not in seen
                       and "fresh pair of eyes" in reviewer.swarm_note and "not a verdict" in reviewer.swarm_note and "not a test mode" in reviewer.swarm_note and "Try the edges" in reviewer.swarm_note and "every part you were given" in reviewer.swarm_note and "it has the plan" not in reviewer.swarm_note,
                       f"{full!r} {started!r} {seen!r}")
            swarm.members["dev-2"]["state"] = "complete"
            builder = swarm._spawn({"name": "builder", "system_prompt": "r", "task": "t"})
            self.check("swarm: builders stop at the build deadline, reviewers at the swarm's",
                       swarm.members["builder"]["agent"].time_limit <= 0.6 * 600 + 1 < reviewer.time_limit
                       and "build deadline" in builder, builder)
            del swarm._run_member
            unreviewed = aic.Swarm(main, 2, 600, "u")
            try:
                for n in ("orchestrator", "dev"):
                    unreviewed._agent(n, "a role", "")
                    unreviewed.members[n]["state"] = "complete"
                first, second = unreviewed._still_working(), unreviewed._still_working()
                status = unreviewed.status_text()
                unreviewed.started -= 361  # (past the build deadline, 60% of its 10 minutes)
                late = unreviewed.status_text()
            finally:
                unreviewed.cleanup()
            self.check("swarm: the lead is told the real time, and finishing unreviewed is refused once",
                       "no fresh reviewer" in first and second == ""
                       and "Time: 0 of the team's 10 minutes used, 10 left." in status and "build time is over" not in status
                       and "The build time is over and no fresh reviewer" in late, f"{first!r} {second!r} {status!r} {late!r}")

            def failing(task):
                worker.sink.emit("ERROR", {"text": "[API ERROR] context length exceeded"})
                return "error"
            worker.run = failing
            swarm._run_member("dev-1", "x")
            self.check("swarm: an agent that fails says why on the chat",
                       "dev-1: [finished: error] [API ERROR] context length exceeded" in swarm.transcript(),
                       repr(swarm.transcript()))
        finally:
            swarm.cleanup()
            _shutil.rmtree(project, ignore_errors=True)
        # a swarm agent's commands never read the keyboard: it belongs to the TUI (or the steering reader)
        r, w = os.pipe()
        tty = NS(isatty=lambda: True, fileno=lambda: r)
        workdir = _tempfile.mkdtemp()
        main = self.make_commander()
        main.cwd = main.start_cwd = workdir
        kb_swarm = aic.Swarm(main, 1, 600, "t")
        worker = kb_swarm._agent("worker-1", "a role", "")
        saved, sys.stdin = sys.stdin, tty
        try:
            os.write(w, b"keys")
            worker.execute_bash_command("sleep 0.4")
        finally:
            sys.stdin = saved
        import select as _select
        left = os.read(r, 10) if _select.select([r], [], [], 0)[0] else b""
        os.close(r)
        os.close(w)
        kb_swarm.cleanup()
        _shutil.rmtree(workdir, ignore_errors=True)
        self.check("swarm: agents' commands leave the keyboard to the TUI", left == b"keys", repr(left))
        too_big = aic.build_parser()
        with contextlib.redirect_stderr(io.StringIO()):
            try:
                args = too_big.parse_args(["--swarm", "3", "--swarm-timeout", "90", "x"])
                ok = args.swarm == 3 and args.swarm_timeout == 90.0 and too_big.parse_args([]).swarm == 0
            except SystemExit:
                ok = False
        self.check("swarm: --swarm N and --swarm-timeout parse (default: off, 4 hours)",
                   ok and too_big.parse_args([]).swarm_timeout == 14400)

    def test_todo_and_task_complete(self):
        todo = {"items": [{"text": "one", "status": "done"}, {"text": "two", "status": "in_progress"}, "three"]}
        c, fake = self.make_fake_commander([
            self._call("todo", todo),
            [fake_openai.tool_call_chunk(0, id="x", name="execute_bash", arguments='{"command": "true"}'),
             fake_openai.tool_call_chunk(1, id="y", name="task_complete", arguments='{"summary": "early"}'),
             fake_openai.usage_chunk(1, 1)],
            self._call("task_complete", {"summary": "All done."}, id="c3")])
        status = c.run("task")
        results = {m["tool_call_id"]: m["content"] for m in c.conversation_history if m.get("role") == "tool"}
        self.check("todo: the list is stored and shown", c.todos[2] == {"text": "three", "status": "pending"}
                   and results.get("c1", "").endswith("(1/3 done):\n[x] one\n[>] two\n[ ] three"), repr(results))
        self.check("finish: refused alongside other calls", results.get("y", "").startswith("Not accepted"))
        self.check("finish: task_complete ends the run", status == "complete" and len(fake.calls) == 3,
                   f"status={status} calls={len(fake.calls)}")
        self.check("finish: the summary is shown and replayable",
                   any(e[0] == "LOG" and e[1]["text"] == "All done." for e in c.sink.events)
                   and TempleAgent.finish_summary(c.conversation_history[-2]) == "All done.")
        self.check("todo: saved in the session", c.session_snapshot()["todos"] == c.todos)
        r = c._todo({"items": json.dumps([{"text": "x", "status": "done"}])})
        self.check("todo: a list sent as JSON text is accepted", c.todos == [{"text": "x", "status": "done"}], r)
        c.todos = TempleAgent.normalize_todos([{"text": "a", "status": "completed"},
                                               {"text": "b", "status": "In-Progress"}, {"text": "c", "status": ["odd"]}])
        self.check("todo: status spellings normalized", [t["status"] for t in c.todos]
                   == ["done", "in_progress", "pending"], repr(c.todos))
        c.cwd = "/"
        c.discard_session("cleared")
        self.check("todo: /clear forgets the task list and the cwd", c.todos == [] and c.cwd == c.start_cwd)
        self.check("prompt: no claim of unlimited thinking", "unlimited" not in c.get_system_prompt())

        # After a compaction the task list is shown to the model again.
        c2, fake2 = self.make_fake_commander([self._done()], model="gpt-test", compress_algorithm="truncate")
        c2.todos = [{"text": "keep me", "status": "in_progress"}]
        history = [{"role": "system", "content": c2.get_system_prompt()}, {"role": "user", "content": "start"}]
        for i in range(4):
            history += [{"role": "assistant", "content": None, "tool_calls": [{"id": f"t{i}", "type": "function",
                         "function": {"name": "execute_bash", "arguments": '{"command": "ls"}'}}]},
                        {"role": "tool", "tool_call_id": f"t{i}", "content": "A" * 4000}]
        c2.conversation_history, c2.persist_history = history, True
        c2.max_prompt_len = c2._estimate_input_tokens(history[:2]) + 1500
        c2.run("next")
        sent = fake2.calls[0]["messages"] if fake2.calls else []
        self.check("todo: shown again after compaction",
                   sent and sent[-1]["content"].startswith("[CONTEXT COMPACTED]") and "[>] keep me" in sent[-1]["content"],
                   repr(sent[-1:])[:300])

        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            flag = os.path.join(tmp, "flag")
            c3, fake3 = self.make_fake_commander([self._call("task_complete", {"summary": "a"}),
                                                  self._call("task_complete", {"summary": "b"}, id="c2")],
                                                 verify_command=f"test -f {flag} || {{ touch {flag}; exit 1; }}")
            status = c3.run("task")
            first = next(m for m in c3.conversation_history if m.get("role") == "tool")
            self.check("finish: --verify gates task_complete", status == "complete" and len(fake3.calls) == 2
                       and first["content"].startswith("[VERIFY FAILED]"), f"status={status}")
            prompt = os.path.join(tmp, "PROMPT.md")
            with open(prompt, "w") as f:
                f.write("Build the thing.\n")
            c4, fake4 = self.make_fake_commander([
                self._call("task_complete", {"summary": "item 1", "objective_complete": False}),
                self._call("task_complete", {"summary": "all", "objective_complete": True})])
            status = c4.run_loop(prompt, 5)
            tools = {t["function"]["name"]: t for t in fake4.calls[0]["tools"]} if fake4.calls else {}
            self.check("finish: objective_complete ends a --loop", status == "loop_complete"
                       and len(fake4.calls) == 2 and "objective_complete"
                       in tools.get("task_complete", {}).get("function", {}).get("parameters", {}).get("properties", {}),
                       f"status={status} calls={len(fake4.calls)}")

    def test_background_jobs(self):
        c, fake = self.make_fake_commander([
            self._call("execute_bash", {"command": "sleep 0.3; echo job-done; exit 4", "background": True}),
            self._call("execute_bash", {"command": "sleep 1"}, id="c2"),
            self._done()])
        c.run("bg")
        started = next(m for m in c.conversation_history if m.get("role") == "tool")
        self.check("jobs: a background call returns at once", started["content"].startswith("Started background job 1"),
                   started["content"])
        notes = [m for m in fake.calls[2]["messages"] if "[Background job 1 exited with code 4" in str(m.get("content"))] \
            if len(fake.calls) > 2 else []
        self.check("jobs: the exit is reported with the last output", notes and "job-done" in notes[0]["content"],
                   repr(notes))
        c2 = self.make_commander()
        c2._start_job("sleep 30")
        proc = c2.jobs[1][0]
        c2._cleanup()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        self.check("jobs: killed and cleaned up at exit", proc.returncode is not None
                   and not os.path.isdir(c2._scratch))

    def test_review_fixes(self):
        """2.9.1: compaction keeps tool calls with their results, read_file streams and
        counts lines as grep does, the text marker waits for tool results, the reply
        cap leaves the prompt room, and jobs, failed saves and compaction notes."""
        import random
        import tempfile

        # Compaction: every tool result is either kept or shown to the summarizer.
        lost = 0
        for seed in range(40):
            rng, n = random.Random(seed), 0
            c = self.make_commander(max_prompt_len=40000)
            hist = [{"role": "system", "content": "SYSTEM " * 200}, {"role": "user", "content": "task"}]
            for _ in range(60):
                calls = []
                for _ in range(rng.randint(1, 3)):
                    n += 1
                    calls.append({"id": f"c{n}", "type": "function",
                                  "function": {"name": "execute_bash", "arguments": '{"command": "x"}'}})
                hist.append({"role": "assistant", "content": "x" * rng.randint(0, 1500), "tool_calls": calls})
                hist += [{"role": "tool", "tool_call_id": tc["id"], "content": f"R-{tc['id']} " + "o" * rng.randint(50, 9000)}
                         for tc in calls]
            c.conversation_history, c._current_request = hist, hist[1]
            seen = []
            c._llm_summarize = lambda msgs, prev, seen=seen: (seen.extend(msgs), "SUMMARY")[1]
            ids = {m["tool_call_id"] for m in hist if m["role"] == "tool"}
            c._context_compress()
            kept = {m["tool_call_id"] for m in c._sanitize_tool_pairing(c.conversation_history) if m["role"] == "tool"}
            summarized = {m["content"].split()[0][2:] for m in seen if m["role"] == "tool"}
            lost += len(ids - kept - summarized)
        self.check("fixes: compaction never drops a tool result unseen", lost == 0, f"lost={lost}")

        # read_file: lines end at \n only; totals counted without loading the file.
        c = self.make_commander()
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "f.txt")
            with open(path, "w", newline="") as f:
                f.write("a\n\x0c\nb\x1cc\r\nlast")
            r = c._read_file(path, 1, 100)
            self.check("fixes: read_file splits at \\n only, CRLF and no final newline",
                       r == "1\ta\n2\t\x0c\n3\tb\x1cc\n4\tlast\n", repr(r))
            with open(path, "w") as f:
                f.write("".join(f"line {i}\n" for i in range(1, 50001)))
            r = c._read_file(path, 10, 2)
            self.check("fixes: read_file offset/limit and total", r.startswith("10\tline 10\n11\tline 11\n")
                       and "[lines 10-11 of 50000; call read_file with offset=12" in r, repr(r[-90:]))
            self.check("fixes: read_file past the end", "past the end of the file (50000 lines)"
                       in c._read_file(path, 60000, 1))
            open(path, "w").close()
            self.check("fixes: read_file empty file", c._read_file(path, 1, 10) == "(empty file)")

        # The text marker beside tool calls: the results are seen before the run ends.
        turn = [fake_openai.content_chunk("running the tests\nTASKCOMPLETE"),
                fake_openai.tool_call_chunk(0, id="t", name="execute_bash", arguments='{"command": "echo hi"}'),
                fake_openai.usage_chunk(1, 1)]
        c, fake = self.make_fake_commander([turn, self._done()])
        status = c.run("task")
        self.check("fixes: a marker beside tool calls waits for their results",
                   status == "complete" and len(fake.calls) == 2, f"status={status} calls={len(fake.calls)}")

        # The reply cap is at most half the window, sent and reserved.
        c, fake = self.make_fake_commander([self._done()], max_prompt_len=16000)
        c.max_tokens = 16000
        c.call_llm_api([{"role": "user", "content": "x"}], use_tools=False)
        self.check("fixes: reply cap at most half the window",
                   c._prompt_budget() == 8000 and fake.calls[0].get("max_tokens") == 8000,
                   f"budget={c._prompt_budget()} sent={fake.calls[0].get('max_tokens')}")

        # The compaction note restates changed files and running jobs.
        c = self.make_commander()
        c.conversation_history = [{"role": "system", "content": "s"}, {"role": "user", "content": "u"}]
        c._note_change("/tmp/aic-test/changed.py", None, "file")
        c._start_job("sleep 30")
        c._compaction_note()
        note = c.conversation_history[-1]["content"]
        self.check("fixes: compaction note lists changed files and jobs",
                   "/tmp/aic-test/changed.py" in note and "job 1: sleep 30" in note, note)

        # /clear forgets the jobs' reports but not the jobs; cleanup stops them.
        proc = c.jobs[1][0]
        c.discard_session()
        self.check("fixes: /clear stops reporting old jobs", not c.jobs and 1 in c.job_history)
        c._cleanup()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        self.check("fixes: cleanup stops jobs no longer reported", proc.returncode is not None)

        # A failing session save is reported once.
        c = self.make_commander(session_file=os.path.join(tempfile.gettempdir(), "no-such-dir-aic", "s.json"))
        c.save_session("a")
        c.save_session("b")
        warnings = [p for k, p in c.sink.events if k == "LOG" and "Could not save" in p.get("text", "")]
        self.check("fixes: a failed save is reported once", len(warnings) == 1, repr(warnings))

    def test_project_instructions(self):
        import tempfile
        cwd = os.getcwd()
        with tempfile.TemporaryDirectory() as tmp:
            try:
                os.chdir(tmp)
                c = self.make_commander()
                self.check("project: no file, no section", "Project instructions" not in c.get_system_prompt())
                with open("CLAUDE.md", "w") as f:
                    f.write("Use tabs.")
                self.check("project: CLAUDE.md is a fallback", "Use tabs." in c.get_system_prompt())
                with open("AGENTS.md", "w") as f:
                    f.write("Run make test.")
                prompt = c.get_system_prompt()
                self.check("project: AGENTS.md wins", "Run make test." in prompt and "Use tabs." not in prompt)
                c.fast = True
                self.check("project: fast prompt too", "Run make test." in c.get_system_prompt())
            finally:
                os.chdir(cwd)

    # ------------------------------------------------------------------ #
    # Plan mode, images, subagents, skills                               #
    # ------------------------------------------------------------------ #

    def test_plan_mode(self):
        """--plan, /plan: only reading tools run until the user approves the plan (asked even with
        auto-approve); approved, the agent implements it; not approved, the plan is the run's result."""
        import tempfile
        tools = lambda call: [t["function"]["name"] for t in call["tools"]]  # noqa: E731
        plan_text = "1. write out.txt"
        plan = lambda id="p1", text=plan_text: self._call("present_plan", {"plan": text}, id=id)  # noqa: E731
        with tempfile.TemporaryDirectory() as tmp:
            target = os.path.join(tmp, "out.txt")
            c, fake = self.make_fake_commander([
                self._call("write_file", {"path": target, "content": "x"}),
                self._call("execute_bash", {"command": f"touch {target}"}),
                self._call("execute_bash", {"command": f"ls {tmp}"}),
                plan(), self._call("write_file", {"path": target, "content": "done"}, id="w2"), self._done()],
                plan_mode=True)
            asked = []
            c.sink.confirm = lambda command, agent="": asked.append(command) or "y"
            status = c.run("make out.txt")
            results = [m["content"] for m in c.conversation_history if m["role"] == "tool"]
            self.check("plan: present_plan is offered and the prompt says plan mode",
                       "present_plan" in tools(fake.calls[0]) and "Plan mode (ON)" in fake.calls[0]["messages"][0]["content"])
            self.check("plan: file tools are refused; a command cannot write (sandboxed, or refused without Landlock)",
                       results[0].startswith("Not run: plan mode is on")
                       and (results[1].startswith("Not run: plan mode") or "Permission denied" in results[1])
                       and open(target).read() == "done", repr(results[:2]))
            self.check("plan: read-only commands run", "Command executed with exit code 0" in results[2], results[2])
            self.check("plan: the approval is asked even with auto-approve", asked == [f"present_plan\n\n{plan_text}"],
                       repr(asked))
            self.check("plan: approved, plan mode ends and the agent implements it",
                       status == "complete" and not c.plan_mode and open(target).read() == "done"
                       and "approved the plan" in results[3] and "present_plan" not in tools(fake.calls[4])
                       and "Plan mode (ON)" not in fake.calls[4]["messages"][0]["content"], repr((status, results[3:])))
        c, fake = self.make_fake_commander([plan(), self._done()], plan_mode=True)
        c.sink.confirm = lambda command, agent="": "n"
        status = c.run("plan it")
        result = [p for k, p in c.sink.events if k == "RESULT"]
        shutdown = [p for k, p in c.sink.events if k == "SHUTDOWN"][-1]
        self.check("plan: not approved, the run ends with the plan as its result and plan mode stays on",
                   status == "plan" and c.plan_mode and c.plan_pending == plan_text and len(fake.calls) == 1
                   and result and result[-1]["source"] == "plan" and result[-1]["text"] == plan_text
                   and shutdown["status"] == "plan" and not shutdown["completed"] and aic._EXIT_CODES["plan"] == 0,
                   repr((status, result, shutdown)))
        c, fake = self.make_fake_commander([plan(), plan("p2", "2. with tests"), self._done()], plan_mode=True)
        answers = iter(["add tests", "y"])
        c.sink.confirm = lambda command, agent="": next(answers)
        status = c.run("plan it")
        sent = fake.calls[1]["messages"]
        self.check("plan: changes asked for go back as feedback, plan mode stays on until approved",
                   any(m["role"] == "tool" and "asks for changes" in m["content"] for m in sent)
                   and sent[-1] == {"role": "user", "content": "I suggest you add tests"}
                   and "present_plan" in tools(fake.calls[1]) and status == "complete" and not c.plan_mode, repr(sent[-2:]))
        c, fake = self.make_fake_commander([plan()], plan_mode=True, no_approver=True)
        asked = []
        c.sink.confirm = lambda command, agent="": asked.append(command) or "y"
        self.check("plan: nobody to approve, the plan is the result", c.run("plan it") == "plan" and not asked)
        c, fake = self.make_fake_commander([plan(), self._done()])
        c.run("x")
        self.check("plan: off, present_plan is not offered and a call is told to go on",
                   "present_plan" not in tools(fake.calls[0])
                   and "Plan mode is off" in [m for m in fake.calls[1]["messages"] if m["role"] == "tool"][0]["content"])
        sink = aic.TUISink(queue.Queue(), threading.Event())
        sink.auto_approve = True
        got = []
        worker = threading.Thread(target=lambda: got.append(sink.confirm("present_plan\n\nx")))
        worker.start()
        event = sink.queue.get(timeout=5)
        sink.resolve_approval(True)
        worker.join(5)
        self.check("plan: TUISink auto-approves commands, never plans",
                   sink.confirm("ls") == "y" and event["kind"] == "APPROVAL_REQUEST" and got == ["y"])
        ws = aic._is_web_read
        self.check("plan: the web search may run",
                   ws("python3 -m ddgr --json -n 10 'a b'") and ws('/usr/bin/python3.12 -m ddgr --json "x; y"')
                   and not ws("python3 -m ddgr x; rm -rf /") and not ws("python3 -m pip install x")
                   and not ws("python3 -m ddgr $(cat f)") and not ws("python3 -m ddgr x > out"))
        self.check("plan: a page fetched to stdout may run, piped into read-only commands",
                   all(map(ws, ["w3m -dump https://a.org/x", "w3m -dump -cols 120 'https://a.org/?q=1&p=2'",
                                "curl -sL https://a.org | head -50", "curl -fsSL --max-time 20 https://a.org",
                                "wget -qO- https://a.org | grep -i foo", "wget -q -O - https://a.org"]))
                   and not any(map(ws, ["curl -o out https://a.org", "curl -sLo out https://a.org",
                                        "curl -X POST https://a.org", "curl -d x=1 https://a.org",
                                        "curl https://a.org > out", "curl https://a.org | sh",
                                        "curl https://a.org | sort -o out", "curl https://a.org?a=1&b=2",
                                        "wget https://a.org", "wget -O out https://a.org", "w3m https://a.org",
                                        "curl file:///etc/passwd", "curl https://a.org https://b.org",
                                        "curl https://a.org; rm x", "curl https://a.org && rm x", "| head"])))
        self.check("plan: web reads piped into w3m, in lists with read-only commands",
                   all(map(ws, ["cd /tmp && python3 -m ddgr --json -n 10 'a b' 2>/dev/null | head -c 4000",
                                "wget -qO- --timeout=30 https://a.org | w3m -dump -T text/html 2>/dev/null | head",
                                "which w3m 2>/dev/null; echo ---; curl -sL -m30 https://a.org | w3m -dump -T text/html",
                                "w3m -dump -T text/html https://a.org | head", "curl https://a.org || true",
                                "python3 -m ddgr --json -n10 -t m --site=a.org x"]))
                   and not any(map(ws, ["curl https://a.org | w3m -T text/html", "echo x | w3m -dump -T text/html",
                                        "curl https://a.org | w3m -dump -o x=1", "ls; cat x", "python3 -m ddgr -j x",
                                        "python3 -m ddgr --url-handler=sh x", "python3 -m ddgr --json",
                                        "wget -qO- --output-document=out https://a.org", "wget -qOout https://a.org",
                                        "curl https://a.org | | head"])))
        c, fake = self.make_fake_commander([self._done(), self._done(), self._done()], persist_history=True)
        c.run("one")
        c.plan_mode = True
        c.run("two")
        c.plan_mode = False
        c.run("three")
        texts = lambda call: [m["content"] for m in call["messages"] if m["role"] == "user"]  # noqa: E731
        self.check("plan: /plan between requests is told to the model",
                   texts(fake.calls[1])[-2].startswith("[PLAN MODE ON]") and texts(fake.calls[1])[-1] == "two"
                   and "Plan mode (ON)" in fake.calls[1]["messages"][0]["content"]
                   and texts(fake.calls[2])[-2].startswith("[PLAN MODE OFF]")
                   and "Plan mode (ON)" not in fake.calls[2]["messages"][0]["content"], repr(texts(fake.calls[2])))
        c.loop_iteration = 1
        c.plan_mode = True
        self.check("plan: a --loop iteration runs without it", not c.planning and not c.no_writes)
        with tempfile.TemporaryDirectory() as tmp:
            session = os.path.join(tmp, "s.json")
            c = self.make_commander(session_file=session, plan_mode=True)
            c.conversation_history = [{"role": "system", "content": "x"}, {"role": "user", "content": "y"}]
            c.save_session()
            c2 = self.make_commander(session_file=session)
            c2.load_session(notify=False)
            self.check("plan: the session keeps plan mode", c2.plan_mode and c2._plan_told)

    def test_images(self):
        """read_file shows images to the model (after the turn's results); image paths in a prompt are
        attached; an endpoint that refuses images gets the history without them."""
        import base64
        import tempfile
        png = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8DwHwAFBQIAX8jx0gAAAABJRU5ErkJggg==")
        url = "data:image/png;base64," + base64.b64encode(png).decode()
        with tempfile.TemporaryDirectory() as tmp:
            p = {}
            for name, data in (("a.png", png), ("b.jpg", b"\xff\xd8\xff\xe0" + b"0" * 20), ("c.gif", b"GIF89a0000"),
                               ("d.webp", b"RIFF0000WEBPVP8 "), ("e.png", b"not an image"), ("my shot.png", png)):
                p[name] = os.path.join(tmp, name)
                with open(p[name], "wb") as f:
                    f.write(data)
            self.check("images: recognized by their bytes",
                       [aic._image_mime(p[n]) for n in "a.png b.jpg c.gif d.webp e.png".split()]
                       == ["image/png", "image/jpeg", "image/gif", "image/webp", None])
            shot = p["my shot.png"]
            found = aic._prompt_images(f"see a.png and '{shot}', {tmp}/my\\ shot.png, file://{tmp}/my%20shot.png, "
                                       f"file://{tmp}/a.png, e.png, z.png.", tmp)
            self.check("images: paths in a prompt (plain, quoted, escaped, file://), once each",
                       found == [p["a.png"], shot], repr(found))
            c, fake = self.make_fake_commander([self._call("read_file", {"path": p["a.png"]}), self._done()])
            c.run("what is in it?")
            sent = fake.calls[1]["messages"]
            i = next(i for i, m in enumerate(sent) if m["role"] == "tool")
            self.check("images: read_file sends the image after the turn's tool results",
                       "PNG image" in sent[i]["content"] and sent[i + 1]["role"] == "user"
                       and sent[i + 1]["content"][0]["text"] == aic._IMAGES_NOTE + p["a.png"]
                       and sent[i + 1]["content"][1]["image_url"]["url"] == url, repr(sent[i:])[:400])
            self.check("images: read_file says it shows images",
                       "image" in next(t["function"]["description"] for t in c.tool_schemas
                                       if t["function"]["name"] == "read_file"))
            c, fake = self.make_fake_commander([self._done()])
            c.start_cwd = tmp
            c.run("describe a.png please")
            user = fake.calls[0]["messages"][1]
            self.check("images: a prompt's image is attached to it",
                       isinstance(user["content"], list) and user["content"][0]["text"] == "describe a.png please"
                       and user["content"][2]["image_url"]["url"] == url
                       and any("[IMAGE] Attached" in e[1].get("text", "") for e in c.sink.events), repr(user)[:300])
            self.check("images: counted in the estimate", c._estimate_message_tokens(user) >= aic._IMAGE_TOKENS)

            class Rejected(Exception):
                status_code = 400
            c, fake = self.make_fake_commander([Rejected("This model does not support image input"), self._done()])
            c.start_cwd = tmp
            status = c.run("describe a.png")
            self.check("images: an endpoint that refuses them gets the history without them",
                       status == "complete" and len(fake.calls) == 2 and c._images_rejected
                       and not any(aic._image_count(m) for m in fake.calls[1]["messages"] + c.conversation_history)
                       and "image removed" in fake.calls[1]["messages"][1]["content"], repr(fake.calls[1]["messages"]))
            self.check("images: then read_file says the model takes none",
                       "does not accept images" in c._read_file(p["a.png"], None, None) and not c._pending_images)
            big = os.path.join(tmp, "big.png")
            with open(big, "wb") as f:
                f.write(png + b"0" * aic._IMAGE_MAX_BYTES)
            c = self.make_commander()
            self.check("images: too large ones are not sent", "too large" in c._read_file(big, None, None)
                       and not c._pending_images)
            image = {"role": "user", "content": [{"type": "text", "text": aic._IMAGES_NOTE + "x"},
                                                 aic._image_part(p["a.png"], "image/png")]}
            c.conversation_history = [{"role": "system", "content": "s"}, {"role": "user", "content": "task"}, image,
                                      {"role": "assistant", "content": "ok"}, {"role": "user", "content": "more"}]
            c._current_request = c.conversation_history[-1]
            c._compress_truncate(1000, c._estimate_input_tokens(c.conversation_history))
            self.check("images: compaction drops old images first",
                       len(c.conversation_history) == 5 and isinstance(image["content"], str)
                       and "image removed" in image["content"], repr(c.conversation_history))

    def test_subagents(self):
        """spawn_subagent: fresh agents with the same tools run side tasks in the background, in parallel;
        their reports come as messages; a turn without tool calls waits for them (a message from the user
        wakes it) and task_complete is not accepted before them; their changes and tokens join the caller's;
        the run's end stops them; their commands leave the keyboard alone; --subagents off."""
        import tempfile
        import types
        barrier, parallel, release = threading.Barrier(2), [], threading.Event()

        def text(m):
            return aic._content_text(m["content"])

        class Router:
            """Each request gets the next turn of the agent it comes from (by its first user message): the next
            entry of its script, or what its function makes of the request."""
            def __init__(self, scripts):
                self.scripts = {k: v if callable(v) else list(v) for k, v in scripts.items()}
                self.calls, self.lock = [], threading.Lock()
                self.chat = types.SimpleNamespace(completions=self)

            def create(self, **params):
                first = next(text(m) for m in params["messages"] if m["role"] == "user")
                key = next(k for k in self.scripts if k in first)
                with self.lock:
                    self.calls.append(params)
                script = self.scripts[key]
                return iter(script(params) if callable(script) else script.pop(0))

        def spawn(index, id, **args):
            return fake_openai.tool_call_chunk(index, id=id, name="spawn_subagent", arguments=json.dumps(args))

        def subagent(path, content, summary):
            def turn(params):
                if not any(m["role"] == "tool" for m in params["messages"]):
                    try:  # both subagents' first calls meet here: they run at the same time
                        barrier.wait(10)
                        parallel.append(True)
                    except threading.BrokenBarrierError:
                        parallel.append(False)
                    return self._call("write_file", {"path": path, "content": content})
                release.wait(10)  # (they end once their caller tried to finish without them)
                return self._call("task_complete", {"summary": summary})
            return turn

        def main(params):
            msgs, last = params["messages"], text(params["messages"][-1])
            if not any(m["role"] == "tool" for m in msgs):
                return [spawn(0, "s1", task="find alpha", name="Alpha Finder"),
                        spawn(1, "s2", task="find beta", name="alpha finder", read_only=True),
                        fake_openai.usage_chunk(1, 1)]
            if last.startswith("Subagent "):  # (they started)
                return self._call("task_complete", {"summary": "too early"}, id="early")
            if last.startswith("Not accepted while subagents work"):
                release.set()
                return self._done("Waiting for their reports.")
            if sum(m["role"] == "user" and text(m).startswith("[Subagent ") for m in msgs) < 2:
                return self._done("Still waiting.")
            return self._call("task_complete", {"summary": "both reported"}, id="end")
        with tempfile.TemporaryDirectory() as tmp:
            alpha, beta = os.path.join(tmp, "alpha.txt"), os.path.join(tmp, "beta.txt")
            router = Router({"investigate": main, "find alpha": subagent(alpha, "a", "alpha is at x.py:3"),
                             "find beta": subagent(beta, "b", "beta report")})
            c = self.make_commander(subagents=True)
            c.client, c.task_summary_enabled = router, False
            status = c.run("investigate")
            main_calls = [call for call in router.calls if "investigate" in call["messages"][1]["content"]]
            subs = [call for call in router.calls if call not in main_calls]
            final = main_calls[-1]["messages"]
            results = {m["tool_call_id"]: m["content"] for m in final if m["role"] == "tool"}
            reports = [text(m) for m in final if m["role"] == "user" and text(m).startswith("[Subagent ")]
            waited = next((i for i, m in enumerate(final) if text(m) == "Waiting for their reports."), -2)
            self.check("subagents: the tool is offered, not to the subagents themselves",
                       "spawn_subagent" in [t["function"]["name"] for t in main_calls[0]["tools"]]
                       and all("spawn_subagent" not in [t["function"]["name"] for t in s["tools"]] for s in subs)
                       and all("**Subagent:**" in s["messages"][0]["content"] for s in subs))
            described = next(t["function"]["description"] for t in main_calls[0]["tools"]
                             if t["function"]["name"] == "spawn_subagent")
            self.check("subagents: at most 80 steps, which their prompt and the tool's description state",
                       all("You have 80 steps (each reply of yours is one) and must call task_complete before they "
                           "run out" in s["messages"][0]["content"] for s in subs)
                       and "It has at most 80 steps" in described, described)
            self.check("subagents: they start in the background, under unique names",
                       results.get("s1", "").startswith("Subagent alpha-finder started: it works in the background")
                       and results.get("s2", "").startswith("Subagent alpha-finder-2 started (read-only): "),
                       repr(results))
            self.check("subagents: task_complete is not accepted while they work",
                       results.get("early", "").startswith(
                           "Not accepted while subagents work (alpha-finder, alpha-finder-2): their reports come "
                           "as messages."), repr(results.get("early")))
            self.check("subagents: a turn without tool calls waits for them; their reports come as messages",
                       status == "complete" and c.final_summary == "both reported"
                       and sorted(reports) == ["[Subagent alpha-finder (complete, 2 steps) reports]\nalpha is at x.py:3",
                                               "[Subagent alpha-finder-2 (complete, 2 steps) reports]\nbeta report"]
                       and text(final[waited + 1]).startswith("[Subagent ") and len(main_calls) <= 5,
                       repr([text(m)[:60] for m in final]))
            self.check("subagents: they run in parallel", parallel == [True, True], repr(parallel))
            self.check("subagents: a read-only one cannot write; the other's changes join the caller's",
                       not os.path.exists(beta) and open(alpha).read() == "a" and alpha in c.changes
                       and any(m["role"] == "tool" and "you are read-only" in m["content"] for s in subs
                               for m in s["messages"]), repr(c.changes))
            swarm = [p for k, p in c.sink.events if k == "SWARM"]
            lines = [line[0] for p in swarm if (line := aic._swarm_line(p))]
            self.check("subagents: they and their commands show under their names",
                       {p["agent"] for p in swarm if p.get("event") == "CMD_EXEC"} == {"alpha-finder"}
                       and "[subagent alpha-finder-2] (read-only) find beta" in lines
                       and any(line.startswith("[subagent alpha-finder] complete after 2 steps in ") for line in lines),
                       repr(lines))
            self.check("subagents: their events carry their number, START (with the turn) and END (the report) "
                       "frame them",
                       all(p["subagent"] == {"alpha-finder": 1, "alpha-finder-2": 2}[p["agent"]] for p in swarm)
                       and {(p["agent"], p["batch"]) for p in swarm if p["event"] == "START"}
                       == {("alpha-finder", 1), ("alpha-finder-2", 1)}
                       and [(p["status"], p["steps"], p["text"]) for p in swarm
                            if p["event"] == "END" and p["agent"] == "alpha-finder"]
                       == [("complete", 2, "alpha is at x.py:3")], repr(swarm))
            self.check("subagents: their tokens count", c.usage_totals["input_tokens"] == len(router.calls),
                       repr((c.usage_totals, len(router.calls))))

        def sleeper(params):
            msgs, last = params["messages"], text(params["messages"][-1])
            if not any(m["role"] == "tool" for m in msgs):
                return [spawn(0, "w", task="sleepy work", name="sleeper"), fake_openai.usage_chunk(1, 1)]
            if last == "[Suggestion from user] status?":
                woke.append(time.monotonic())
                raise RuntimeError("the endpoint broke")  # (the run ends while the subagent works)
            waiting.set()
            return self._done("Waiting.")
        woke, waiting = [], threading.Event()
        c = self.make_commander(subagents=True)
        c.client, c.task_summary_enabled = Router({"main task": sleeper, "sleepy work": [
            self._call("execute_bash", {"command": "sleep 30"})]}), False
        outcome = []
        runner = threading.Thread(target=lambda: outcome.append(c.run("main task")), daemon=True)
        runner.start()
        waiting.wait(10)
        time.sleep(0.3)  # (it waits, the sleeper's command runs)
        asked = time.monotonic()
        c.inject_suggestion("status?")
        runner.join(10)
        ended = [p for k, p in c.sink.events if k == "SWARM" and p.get("event") == "END"]
        self.check("subagents: a message from the user wakes a turn that waits for them",
                   woke and woke[0] - asked < 1, repr(woke and woke[0] - asked))
        self.check("subagents: the run's end stops the ones still working, their commands too",
                   outcome == ["error"] and time.monotonic() - asked < 6 and [p["status"] for p in ended] == ["stopped"]
                   and not c._subagent_runs and not c._mail, repr((outcome, ended)))

        def boss(params):
            msgs = params["messages"]
            if not any(m["role"] == "tool" for m in msgs):
                return [spawn(0, "e", task="endless work", name="endless"), fake_openai.usage_chunk(1, 1)]
            if not any(m["role"] == "user" and text(m).startswith("[Subagent ") for m in msgs):
                return self._done("Waiting.")
            return self._call("task_complete", {"summary": "got it"}, id="end")
        router = Router({"boss task": boss, "endless work": lambda params: (
            self._done("partial findings") if params.get("tool_choice") == "none"
            else self._call("execute_bash", {"command": "true"}))})
        c = self.make_commander(subagents=True, max_steps=4)  # (a lower --max-steps is theirs too)
        c.client, c.task_summary_enabled = router, False
        status = c.run("boss task")
        calls = {key: [call for call in router.calls
                       if key in next(text(m) for m in call["messages"] if m["role"] == "user")]
                 for key in ("boss task", "endless work")}
        work = calls["endless work"]
        report = next((text(m) for m in calls["boss task"][-1]["messages"] if text(m).startswith("[Subagent ")), "")
        self.check("subagents: told to finish near their step limit, at it they report without tools",
                   status == "complete" and len(work) == 5 and work[-1].get("tool_choice") == "none"
                   and "You have 4 steps" in work[0]["messages"][0]["content"]
                   and any("near its limit: 3 steps left" in text(m) for m in work[1]["messages"])
                   and report == "[Subagent endless (max_steps, 4 steps) reports]\npartial findings",
                   repr((status, len(work), report)))

        # their commands never read the keyboard: it belongs to the TUI (or to the steering reader)
        r, w = os.pipe()
        parent = self.make_commander(subagents=True)
        sink = aic.SubagentSink(parent, "kb", 1)
        sink.agent = aic.TempleAgent(api_base=self.args.api_base, model="m", api_key="k", sink=sink)
        saved, sys.stdin = sys.stdin, types.SimpleNamespace(isatty=lambda: True, fileno=lambda: r)
        try:
            os.write(w, b"keys")
            sink.agent.execute_bash_command("sleep 0.4")
        finally:
            sys.stdin = saved
        import select as _select
        left = os.read(r, 10) if _select.select([r], [], [], 0)[0] else b""
        os.close(r)
        os.close(w)
        self.check("subagents: their commands leave the keyboard to the TUI", left == b"keys", repr(left))

        c, fake = self.make_fake_commander([self._call("spawn_subagent", {"task": "x"}), self._done()])
        c.run("y")
        self.check("subagents: off (TempleAgent's default), not offered and a call is refused",
                   "spawn_subagent" not in [t["function"]["name"] for t in fake.calls[0]["tools"]]
                   and [m for m in fake.calls[1]["messages"] if m["role"] == "tool"][0]["content"].startswith("Not available"))
        c = self.make_commander(subagents=True, plan_mode=True)
        c._subagent = lambda sub, task, batch: f"{sub.name}:{sub.read_only}:{(sub.sink.number, batch)}"

        def run(calls):
            results = c._run_subagents(calls)
            for thread in list(c._subagent_runs.values()):
                thread.join(5)
            with c._subagent_lock:
                reports, c._mail, c._subagents = sorted(report for _, report in c._mail), [], []
            return results, reports
        first, second = (run([{"tool_call_id": "a", "arguments": {"task": "t"}}, {"tool_call_id": "b", "arguments": {}},
                              {"tool_call_id": "c", "arguments": {"task": "u", "name": "x"}}]),
                         run([{"tool_call_id": "d", "arguments": {"task": "v"}}]))
        self.check("subagents: in plan mode they are read-only; a task is required; numbered, by turn",
                   first[1] == ["subagent:True:(1, 1)", "x:True:(2, 1)"] and second[1] == ["subagent:True:(3, 3)"]
                   and first[0]["b"] == "ERROR: spawn_subagent needs a 'task' string: the complete brief."
                   and first[0]["c"].startswith("Subagent x started (read-only): "), repr((first, second)))
        parser = aic.build_parser()
        self.check("subagents: on by default, --subagents off",
                   parser.parse_args([]).subagents == "on" and parser.parse_args(["--subagents", "off"]).subagents == "off")

    def test_orders(self):
        """The user (@name text, /stop, /pause, /resume NAME) and the agent (control_subagent) direct subagents at
        work; a stopped one's approval is withdrawn, and a late answer to it never reaches another's command."""
        import types

        def text(m):
            return aic._content_text(m["content"])

        def until(condition, timeout=10):
            end = time.monotonic() + timeout
            while time.monotonic() < end and not condition():
                time.sleep(0.01)
            return condition()

        class Router:
            """Each request's reply comes from the function of the agent it is from (by its first user message)."""
            def __init__(self, turns):
                self.turns, self.calls = turns, {key: [] for key in turns}
                self.chat = types.SimpleNamespace(completions=self)

            def create(self, **params):
                first = next(text(m) for m in params["messages"] if m["role"] == "user")
                key = next(k for k in self.turns if k in first)
                self.calls[key].append(params["messages"])
                return iter(self.turns[key](params["messages"]))

        def spawn(index, name, task):
            return fake_openai.tool_call_chunk(index, id=f"s{index}", name="spawn_subagent",
                                               arguments=json.dumps({"name": name, "task": task}))
        gates = {name: threading.Event() for name in ("alpha", "alpine", "beta")}

        def sub(name):
            def turn(msgs):
                n = sum(m["role"] == "assistant" for m in msgs)
                if n == 1:
                    gates[name].wait(10)
                if name == "alpha" and n:
                    summary = "docs checked" if "docs" in text(msgs[-1]) else "early"
                    return self._call("task_complete", {"summary": summary})
                return self._call("execute_bash", {"command": "true"})
            return turn

        def main(msgs):
            if len(msgs) == 2:
                return [*(spawn(i, name, f"find {name}") for i, name in enumerate(gates)),
                        fake_openai.usage_chunk(1, 1)]
            if sum(text(m).startswith("[Subagent ") for m in msgs) < 3:
                return self._done("Waiting.")
            return self._call("task_complete", {"summary": "all in"})
        router = Router({"investigate": main, **{f"find {name}": sub(name) for name in gates}})
        c = self.make_commander(subagents=True)
        c.client, c.task_summary_enabled = router, False
        runner = threading.Thread(target=c.run, args=("investigate",), daemon=True)
        runner.start()
        at_gate = until(lambda: all(len(router.calls[f"find {name}"]) == 2 for name in gates))
        names = {who: [a.name for a in c.named(who)] for who in ("alph", "al", "Alpha", "all", "", "nobody")}
        self.check("orders: a subagent is named exactly, by the start of only one name, or all", at_gate and names == {
            "alph": ["alpha"], "al": [], "Alpha": ["alpha"], "all": list(gates), "": [], "nobody": []}, repr(names))
        lines = {line: c.order(line) for line in ("stop it", "@media rules first", "/undo alpha", "alpha @beta")}
        errors = {}
        for line in ("/stop nobody", "@alpha"):
            try:
                c.order(line)
            except ValueError as exc:
                errors[line] = str(exc)
        self.check("orders: other lines are for the agent; a wrong name or a missing message is said",
                   set(lines.values()) == {None} and errors == {
                       "/stop nobody": "No agent at work is called nobody: there are alpha, alpine, beta.",
                       "@alpha": "Write the message after the name: @alpha …"}, repr((lines, errors)))
        told = c.order("@alpha also read the docs")
        gates["alpha"].set()
        until(lambda: any(text(m).startswith("[Subagent alpha ") for m in router.calls["investigate"][-1]))
        seen, calls = router.calls["find alpha"][-1], router.calls["investigate"]
        self.check("orders: @name writes to that subagent, which cannot end before it read the message",
                   told == ("message", ["alpha"], "also read the docs") and len(router.calls["find alpha"]) == 3
                   and text(seen[-1]) == "[Suggestion from user] also read the docs"
                   and text(seen[-2]).startswith("Not accepted yet: a new message for you follows.")
                   and not any("also read" in text(m) for key in ("find alpine", "find beta")
                               for m in router.calls[key][-1]), repr([text(m) for m in seen]))
        self.check("orders: its report says what the user told it, and the state of the others follows",
                   text(calls[-1][-2]) == "[Subagent alpha (complete, 3 steps) reports]\n[The user told it while it "
                   "worked: also read the docs]\ndocs checked"
                   and re.fullmatch(r"\[Subagents at work\]\n- alpine: step 2 of 80, [\d.]+s, now: thinking\n"
                                    r"- beta: step 2 of 80, [\d.]+s, now: thinking", text(calls[-1][-1])) is not None,
                   repr([text(m) for m in calls[-1][-2:]]))
        read = [aic._swarm_line(p) for k, p in c.sink.events if k == "SWARM" and p.get("from")]
        self.check("orders: the user sees that it was read", read == [("↳ alpha read your message", "dim")], repr(read))
        sink, before = aic.SubagentSink(c, "kid", 7), len(c.sink.events)
        for kind, payload in (("LLM_MESSAGE", {"text": "Reading a.py."}),
                              ("LOG", {"text": "[Suggestion from user] how far?", "from": "the user"}),
                              ("LLM_MESSAGE", {"text": "\n"}), ("LLM_MESSAGE", {"text": "Half way."}),
                              ("LLM_MESSAGE", {"text": "Reading b.py."})):
            sink.emit(kind, payload)
        said = [p for _, p in c.sink.events[before:] if p["event"] == "MESSAGE"]
        self.check("orders: its next text is the answer, for the terminal and --json too",
                   said == [{"text": "Half way.", "agent": "kid", "event": "MESSAGE", "subagent": 7}]
                   and aic._swarm_line(said[0]) == ("[kid] Half way.", "cyan"), repr(said))
        c.order("/pause alpine")
        gates["alpine"].set()
        kid = c.named("alpine")[0]
        held = until(lambda: any(k == "SWARM" and p.get("phase") == "paused" for k, p in c.sink.events))
        time.sleep(0.2)
        self.check("orders: /pause NAME holds that one after its step, not the agent nor the others",
                   held and len(router.calls["find alpine"]) == 2 and kid.paused and not c.paused
                   and not c.named("beta")[0].paused and "- alpine: step 2 of 80" in c._team_state()
                   and "paused by the user" in c._team_state(), c._team_state())
        c._control({"name": "alpine", "action": "pause"})  # (no way around it)
        refused = c._control({"name": "alpine", "action": "resume"})
        self.check("orders: the agent cannot resume what the user paused",
                   refused == "Not done: the user paused alpine, and resumes it when they want." and kid.paused,
                   refused)
        c.pause()
        c.pause(False)
        resumed = until(lambda: len(router.calls["find alpine"]) > 2)
        self.check("orders: the agent's own resume lets it go on too", resumed and not kid.paused)
        c.order("/stop @alpine, beta")
        gates["beta"].set()
        runner.join(10)
        reports = [text(m).split("\n")[0] for m in c.conversation_history if text(m).startswith("[Subagent ")]
        self.check("orders: /stop NAME ends it at once; the agent goes on, and its report says who stopped it",
                   c.final_summary == "all in" and len(reports) == 3 and re.match(
                       r"\[Subagent alpine \(stopped by the user, \d+ steps?\) reports\]", sorted(reports)[1])
                   and any(text(m).startswith("[Subagent beta (stopped by the user, 2 steps) reports]\n[The user does "
                                              "not want this work: do not start it again unless they ask.]\n")
                           for m in c.conversation_history), repr(reports))
        ends = [aic._swarm_line(p)[0] for k, p in c.sink.events if k == "SWARM" and p["event"] == "END"]
        self.check("orders: to the user it is \"stopped by you\"",
                   any(line.startswith("[subagent beta] stopped by you after 2 steps in ") for line in ends),
                   repr(ends))

        # the agent's own orders
        heard = threading.Event()

        def endless(msgs):
            if any(text(m) == "[Message from your caller] only src/" for m in msgs):
                heard.set()
            return self._call("execute_bash", {"command": "sleep 0.02"})
        script = [lambda: [spawn(0, "worker", "endless work"), fake_openai.usage_chunk(1, 1)],
                  lambda: self._call("control_subagent", {"name": "worker", "message": "only src/"}, id="tell"),
                  lambda: heard.wait(10) and self._call("control_subagent", {"name": "helper", "action": "stop"},
                                                        id="who"),
                  lambda: self._call("control_subagent", {"name": "all", "action": "restart"}, id="what"),
                  lambda: self._call("control_subagent", {"name": "all", "action": "pause"}, id="hold"),
                  lambda: self._done("Waiting."),
                  lambda: self._call("control_subagent", {"name": "all", "action": "stop"}, id="stop"),
                  lambda: self._call("task_complete", {"summary": "stopped it"}, id="end")]
        router = Router({"boss task": lambda msgs: script.pop(0)(), "endless work": endless})
        c = self.make_commander(subagents=True, max_steps=2000)
        c.client, c.task_summary_enabled = router, False
        status = c.run("boss task")
        msgs = c.conversation_history
        results = {m["tool_call_id"]: m["content"] for m in msgs if m["role"] == "tool"}
        self.check("orders: the agent writes to a subagent (the action may be left out)",
                   heard.is_set() and results.get("tell") == "Sent: worker will read it at the next step.",
                   repr(results))
        self.check("orders: a wrong name or action is an error that says what there is",
                   results.get("who", "").startswith("Not done: no subagent at work is called helper ")
                   and results["who"].endswith("At work: worker.") and results.get("what", "").startswith(
                       "ERROR: control_subagent needs an 'action' (message, stop, pause, resume)"), repr(results))
        note = next((text(m) for m in msgs if text(m).startswith("[SYSTEM NOTE]")), "")
        self.check("orders: waiting for subagents that it paused itself gets a note, not an endless wait",
                   results.get("hold", "").startswith("Paused worker") and note.startswith(
                       "[SYSTEM NOTE] You paused every subagent at work (worker), so no report will come"), note)
        at = next((i for i, m in enumerate(msgs) if m.get("tool_call_id") == "stop"), -2)
        self.check("orders: the agent stops them all; the report is there at its next step, and it can finish",
                   status == "complete" and c.final_summary == "stopped it" and results.get("stop", "").startswith(
                       "Stopped worker: ") and re.match(r"\[Subagent worker \(stopped by you, \d+ steps?\) reports\]",
                                                        text(msgs[at + 1])) is not None, repr(msgs[at + 1:at + 2]))
        log = [p["text"] for k, p in c.sink.events if k == "LOG" and p["text"].startswith("[agent → ")]
        self.check("orders: the user sees the agent's orders",
                   log == ["[agent → worker] only src/", "[agent → worker] pause", "[agent → worker] stop"], repr(log))
        tools = [t["function"]["name"] for t in c._tools()]
        self.check("orders: control_subagent comes with spawn_subagent, not without",
                   "control_subagent" in tools and "control_subagent" not in json.dumps(self.make_commander()._tools()))

        # it paused them all and only waits: told once, then it waits for the user, or they go on if nobody can write
        for listens in (True, False):
            paused = threading.Event()

            def worker(msgs):
                if any(m["role"] == "assistant" for m in msgs):
                    return self._call("task_complete", {"summary": "went on"})
                paused.wait(10)
                return self._call("execute_bash", {"command": "true"})

            def boss(msgs):
                last = text(msgs[-1])
                if len(msgs) == 2:
                    return [spawn(0, "worker", "held work"), fake_openai.usage_chunk(1, 1)]
                if last.startswith("Subagent worker started"):
                    return self._call("control_subagent", {"name": "worker", "action": "pause"})
                paused.set()
                if any("go on now" in text(m) for m in msgs[-2:]):
                    return self._call("control_subagent", {"name": "worker", "action": "resume"})
                if any(text(m).startswith("[Subagent worker (complete") for m in msgs):
                    return self._call("task_complete", {"summary": "all in"})
                return self._done("They are paused.")
            router = Router({"hold them": boss, "held work": worker})
            c = self.make_commander(subagents=True, max_steps=30)
            c.client, c.task_summary_enabled, c.sink.listens = router, False, lambda listens=listens: listens
            runner = threading.Thread(target=c.run, args=("hold them",), daemon=True)
            runner.start()
            if listens:
                until(lambda: len(router.calls["hold them"]) >= 4)
                time.sleep(0.5)
                quiet = len(router.calls["hold them"]) == 4 and runner.is_alive() and c.named("worker")[0].paused
                c.inject_suggestion("go on now")
            runner.join(10)
            notes = [text(m) for m in c.conversation_history if text(m).startswith("[SYSTEM NOTE] You paused")]
            self.check("orders: held by the agent, " + ("it waits for the user, without asking the model on and on"
                                                        if listens else "they go on if nobody could end the wait"),
                       c.final_summary == "all in" and len(notes) == 1 and (quiet if listens else True)
                       and ("wait for the user" in notes[0]) == listens,
                       repr((len(router.calls["hold them"]), c.final_summary, notes[:2])))
            c.request_stop()
            runner.join(10)

        # what comes too late to be read is in the report
        c = self.make_commander(subagents=True)
        kid = c._new_subagent("kid", False)
        c._subagents.append(kid)
        c.direct("message", [kid], "and the tests", "you")
        c.direct("message", [kid], "and the docs")
        c._subagent_runs["kid"] = threading.current_thread()
        kid.run = lambda task: "complete"
        report = c._subagent(kid, "t", 1)
        self.check("orders: messages it never read are in its report", report == (
            "[Subagent kid (complete, 0 steps) reports]\n[It ended before it read your message: and the tests]\n"
            "[It ended before it read this message from the user: and the docs]\n(no report)"), report)

        # approvals
        c = self.make_commander(subagents=True)
        events = queue.Queue()
        c.sink = sink = aic.TUISink(events, c.stop_event)
        c.auto_approve = False
        kids = [c._new_subagent(name, False) for name in ("one", "two")]
        c._subagents += kids
        answers, threads = {}, []
        for kid, command in zip(kids, ("rm -rf build", "ls")):
            threads.append(threading.Thread(target=lambda kid=kid, command=command: answers.update(
                {kid.name: kid.get_user_confirmation(command)}), daemon=True))
            threads[-1].start()
            time.sleep(0.1)
        first = events.get(timeout=5)["payload"]
        c.order("/stop one")
        gone, second = events.get(timeout=5), events.get(timeout=5)
        threads[0].join(5)
        sink.resolve_approval(True, request=first["request"])  # (the user's key met a dialog about to close)
        time.sleep(0.3)
        self.check("orders: a stopped subagent's approval is withdrawn, the next one asks",
                   answers == {"one": (False, None)} and first["command"] == "rm -rf build"
                   and gone["kind"] == "WITHDRAWN" and gone["payload"]["request"] is first["request"]
                   and second["kind"] == "APPROVAL_REQUEST" and second["payload"]["agent"] == "two",
                   repr((answers, gone, second)))
        sink.resolve_approval(True)
        threads[1].join(5)
        self.check("orders: a late answer to it approves nobody else's command, its own does",
                   answers["two"] == (True, None), repr(answers))

    def test_nogui_orders(self):
        """--nogui: @name, /stop, /pause and /resume typed while the agent works, also at an open approval."""
        def until(cond, timeout=5.0):
            end = time.monotonic() + timeout
            while time.monotonic() < end and not cond():
                time.sleep(0.01)
            return cond()
        c = self.make_commander(subagents=True)
        r, w = os.pipe()
        saved, sys.stdin = sys.stdin, os.fdopen(r, "r", closefd=False)
        try:
            router = aic._start_steering(argparse.Namespace(steer=True, no_approver=False), c, c.sink)
        finally:
            sys.stdin = saved
        kid = c._new_subagent("kid", False)
        c._subagents.append(kid)

        def typed(line, kind="LOG"):
            """The event *line* gives."""
            before = len(c.sink.events)
            os.write(w, line.encode() + b"\n")
            until(lambda: any(e[0] == kind for e in c.sink.events[before:]))
            return next((e[1] for e in c.sink.events[before:] if e[0] == kind), {})
        told = typed("@kid look in src", "SUGGESTION_QUEUED")
        self.check("nogui orders: @name writes to that subagent, not to the agent",
                   told == {"text": "look in src", "to": ["kid"]} and kid._mail == [("the user", "look in src")]
                   and c.suggestion_queue.empty(), repr((told, kid._mail)))
        with contextlib.redirect_stdout(io.StringIO()) as shown:
            sink = aic.ConsoleSink()
            sink.emit("SUGGESTION_QUEUED", told)
            sink.emit("SUGGESTION_QUEUED", {"text": "x"})
        self.check("nogui orders: the console says who reads it", shown.getvalue() == (
            "↳ queued: kid reads it at its next step\n↳ queued: the agent reads it at its next step\n"),
                   shown.getvalue())
        paused = typed("/pause kid"), kid.paused, c.paused
        resumed = typed("/resume kid"), kid.paused
        self.check("nogui orders: /pause and /resume NAME act on it alone",
                   paused == ({"text": "[STEER] Pausing kid after the current step… (/resume kid to go on)",
                               "style": "yellow"}, True, False) and resumed[1] is False, repr((paused, resumed)))
        wrong = typed("/stop kit")
        self.check("nogui orders: a wrong name is said", wrong.get("text") ==
                   "[STEER] No agent at work is called kit: there is kid.", repr(wrong))
        got = []
        asked = threading.Thread(target=lambda: got.append(router.answer(kid.stop_event)), daemon=True)
        asked.start()
        until(lambda: router._slot is not None)
        typed("/pause")
        waits = c.paused and kid.paused and asked.is_alive()
        typed("/stop kid")
        asked.join(5)
        self.check("nogui orders: they work while an approval is open, which a stop withdraws",
                   waits and got == [""] and kid.stop_event.is_set() and kid.stopped_by == "the user"
                   and not c.stop_event.is_set(), repr((waits, got)))
        c._subagents[:] = kids = [c._new_subagent(name, False) for name in ("mine", "yours")]
        c.pause(False)
        c.direct("pause", kids[:1], by="you")
        typed("/pause yours")
        os.close(w)
        self.check("nogui orders: what the user paused goes on once nobody can type /resume",
                   until(lambda: not kids[1].paused) and kids[0].paused)
        os.close(r)
        r, w = os.pipe()
        sink = aic.ConsoleSink()
        c = self.make_commander(plan_mode=True)
        c.sink, c.auto_approve = sink, False
        sink.router = aic._InputRouter(r, c.order)
        with contextlib.redirect_stdout(io.StringIO()):
            asked = threading.Thread(target=lambda: got.append(c._present_plan({"plan": "1. Do it."}, [])), daemon=True)
            asked.start()
            until(lambda: sink.router._slot is not None)
            os.write(w, b"/stop\n")
            asked.join(5)
        self.check("nogui orders: /stop alone stops the agent, also while its plan waits for an answer",
                   c.stop_event.is_set() and got[1:] == [("No answer: the user stopped the agent.", False)], repr(got))
        os.close(w)
        until(lambda: sink.router._closed)
        os.close(r)

    def test_swarm_orders(self):
        """What the user types while a swarm runs is on its chat at once (it wakes wait_for_team), @name text only
        for that agent and the orchestrator; /stop NAME and stop_agent end a member; the orchestrator cannot
        finish over a message it has not read, and one that comes too late goes back to the user."""
        import tempfile
        import types
        project = tempfile.mkdtemp()
        main = self.make_commander()
        main.cwd = main.start_cwd = project

        def call(tool, /, **args):
            return self._call(tool, args, id=f"{tool}-{time.monotonic_ns()}")

        def later(act, after=0.3):
            threading.Timer(after, act).start()
        started, waits, joined = time.monotonic(), [], threading.Event()

        def orchestrator(msgs):
            turn = sum(m["role"] == "assistant" for m in msgs)
            if turn < 2:
                return call("spawn_agent", name=f"dev-{turn + 1}", system_prompt="You are a developer.", task="Work.")
            if turn == 2:
                later(lambda: (main.inject_suggestion("hurry up\nplease"), main.order("@dev-1 only the tests")))
                waits.append(time.monotonic())
                return call("wait_for_team", seconds=60)
            if turn == 3:
                waits.append(time.monotonic())
                joined.wait(10)
                return call("stop_agent", name="dev-2")
            if turn == 4:
                later(lambda: main.order("/stop dev-1"))
                return call("wait_for_team", seconds=60)
            if turn == 5 and main.team().get("dev-1"):  # (its chat notice may come before it has ended)
                time.sleep(0.5)
            if turn == 5:
                main.inject_suggestion("one more thing")
                return call("task_complete", summary="early")
            if turn == 6:
                main.swarm.members["orchestrator"]["agent"].finish_check = None
                main.inject_suggestion("too late")
            return call("task_complete", summary="the answer")

        def member(name, msgs):
            heard = " ".join(str(m.get("content")) for m in msgs)
            told[name] = heard
            if "only the tests" in told.get("dev-1", "") and "hurry up" in told.get("dev-2", ""):
                joined.set()
            return call("execute_bash", command="sleep 0.05")
        told = {}

        class Team:
            def __init__(self):
                self.chat = types.SimpleNamespace(completions=self)

            def create(self, **params):
                msgs = params["messages"]
                name = re.search(r"\*\*Swarm:\*\* you are (\S+),", msgs[0]["content"])
                return iter(member(name[1], msgs) if name else orchestrator(msgs))
        main.client, main.max_steps = Team(), 2000
        try:
            status = main.run_swarm("build it", 3, 250)
            chat = open(main.swarm.channel, encoding="utf-8").read()
            orch = main.swarm.members["orchestrator"]["agent"]
            results = [m["content"] for m in orch.conversation_history if m.get("role") == "tool"]
        finally:
            shutil.rmtree(project, ignore_errors=True)
        self.check("swarm orders: a message of the user's ends the orchestrator's wait at once",
                   len(waits) == 2 and waits[1] - waits[0] < 5 and "user: hurry up\n  please" in results[2],
                   repr((waits, results[2:3])))
        self.check("swarm orders: everyone reads it; one that starts with @name, only that agent",
                   all("user: hurry up" in told[name] for name in ("dev-1", "dev-2"))
                   and "user: @dev-1 only the tests" in told["dev-1"] and "only the tests" not in told["dev-2"]
                   and "user: @dev-1 only the tests" in chat, chat)
        self.check("swarm orders: the orchestrator stops an agent, the user another one",
                   results[3] == "Stopped dev-2: what was made is in the workspace."
                   and "dev-2: [finished: stopped by the orchestrator]" in chat
                   and "dev-1: [finished: stopped by the user]" in chat, repr((results[3], chat)))
        self.check("swarm orders: it cannot finish before it read the user's last message",
                   results[5].startswith("Not accepted yet: the user has just written on the chat")
                   and any("user: one more thing" in str(m.get("content")) for m in orch.conversation_history),
                   repr(results[4:]))
        self.check("swarm orders: a message that came too late goes back to the user",
                   status == "complete" and main.final_summary == "the answer"
                   and main.take_suggestions() == ["too late"], repr((status, main.final_summary)))
        swarm = main.swarm  # (its members, by name: dev-1 and dev-2)
        names, asked = ("orchestrator", "dev-1", "dev-2"), "The user waits for your answer: post_message"
        lines = ("@dev-1 only you", "ask dev-1 first", "hello @dev-1", "@media rules matter", "@all stop")
        got = {line: [name for name in names if swarm._for(name, ["user: " + line])] for line in lines}
        ask = {line: [name for name in names if asked in swarm._for(name, ["user: " + line])]
               for line in (*lines, "@dev-1 @dev-2 how far?")}
        self.check("swarm orders: the one the user wrote to is told to answer, for the team the orchestrator",
                   list(ask.values()) == [["dev-1"], ["orchestrator"], ["orchestrator", "dev-1"], ["orchestrator"],
                                          ["orchestrator"], ["dev-1", "dev-2"]]
                   and asked not in swarm._for("dev-1", ["orchestrator: @dev-1 go on", "dev-2: @dev-1 @user hi"])
                   and asked in results[2] and asked in told["dev-1"] and asked not in told["dev-2"], repr(ask))
        self.check("swarm orders: only a message that starts with an agent's @name is kept from the others",
                   got.pop("@dev-1 only you") == ["orchestrator", "dev-1"]
                   and all(names == ["orchestrator", "dev-1", "dev-2"] for names in got.values()), repr(got))
        self.check("swarm orders: only the orchestrator has stop_agent",
                   "stop_agent" in json.dumps(orch._tools())
                   and "stop_agent" not in json.dumps(main.swarm.members["dev-1"]["agent"]._tools()))

    def test_tui_orders(self):
        """The TUI: @name text and /stop, /pause, /resume NAME for subagents and swarm agents at work, completed
        with Tab; the panes' buttons do the same; the approval of a subagent that is stopped closes."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui orders: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        import types
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=1000,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=True)
        gates = {name: threading.Event() for name in ("alpha", "beta", "gamma", "stop gamma", "swarm")}

        def text(m):
            return aic._content_text(m["content"])

        def spawn(*names):
            return [*(fake_openai.tool_call_chunk(i, id=f"s-{name}", name="spawn_subagent",
                                                  arguments=json.dumps({"name": name, "task": f"find {name}"}))
                      for i, name in enumerate(names)), fake_openai.usage_chunk(1, 1)]

        def main(msgs):
            reports = sum(text(m).startswith("[Subagent ") for m in msgs)
            if len(msgs) == 2:
                return spawn("alpha", "beta")
            if reports < 2:
                return self._done("Waiting.")
            if not any(m.get("tool_call_id") == "s-gamma" for m in msgs):
                gates["gamma"].wait(20)
                return spawn("gamma")
            if reports < 3:
                gates["stop gamma"].wait(20)
                return self._call("control_subagent", {"name": "gamma", "action": "stop"}, id="stop")
            return self._call("task_complete", {"summary": "all in"}, id="end")

        def sub(name):
            def turn(msgs):
                if sum(m["role"] == "assistant" for m in msgs) == 1:
                    gates[name].wait(20)
                if any("read the docs" in text(m) for m in msgs):
                    return self._call("task_complete", {"summary": "docs read"})
                return self._call("execute_bash", {"command": "sleep 0.05"})
            return turn
        turns = {"investigate": main, **{f"find {name}": sub(name) for name in ("alpha", "beta", "gamma")}}

        class Router:
            def __init__(self):
                self.chat = types.SimpleNamespace(completions=self)

            def create(self, **params):
                first = next(text(m) for m in params["messages"] if m["role"] == "user")
                return iter(next(turn for key, turn in turns.items() if key in first)(params["messages"]))

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        async def scenario(tmp):
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(140, 36)) as pilot:
                await pilot.pause(0.2)
                tab, prompt = app.tab, app.prompt
                pane, log = tab.subagent_pane, tab.agent_log
                tab.agent.client, tab.agent.task_summary_enabled = Router(), False

                async def button(widget, label):
                    """Click the button *label* of the row of them in *widget*."""
                    lines = widget.content.plain.split("\n")
                    y = next(i for i, line in enumerate(lines) if f" {label} " in line)
                    await pilot.click(widget, offset=(lines[y].index(f" {label} ") + 1, y))
                    await pilot.pause(0.05)
                await pilot.press(*"investigate", "enter")
                await until(pilot, lambda: len(tab.subs) == 2 and all(s["steps"] == 2 for s in tab.subs.values()))
                await pilot.press(*"@alp")
                await pilot.pause(0.05)
                hint = prompt.border_subtitle
                await pilot.press("tab")
                completed = prompt.text
                await pilot.press(*"read the docs")
                await pilot.pause(0.05)
                r["Tab completes a subagent's name after @"] = (
                    hint == "Tab completes: @alpha" and completed == "@alpha "
                    and prompt.border_subtitle == "Enter sends it to alpha")
                await pilot.press("enter")
                await pilot.pause(0.1)
                shown = log.plain_text
                r["the message shows with whom it is for"] = (
                    "You → alpha · " in shown and "    read the docs" in shown
                    and "↳ queued: alpha reads it at its next step" in shown and prompt.text == "")
                await pilot.press(*"/pause ")
                await pilot.pause(0.05)
                hint = prompt.border_subtitle
                await pilot.press("b", "tab", "enter")
                await pilot.pause(0.6)
                r["/pause NAME (completed too): marked in the tree while its step goes on"] = (
                    hint == "Tab completes: alpha beta all"
                    and "⏸ beta · step 2" in pane.query_one(".rows").content.plain
                    and "pausing after this step" in pane.query_one(".rows").content.plain
                    and "Pausing beta after the current step" in log.plain_text)
                gates["beta"].set()
                await until(pilot, lambda: tab.subs[2]["doing"] == "paused")
                await until(pilot, lambda: "1 paused" in app._last_status)
                r["then held; the status line counts it"] = (
                    "2 of 2 running, 1 paused" in app._last_status and tab.subs[2]["steps"] == 2)
                await pilot.click(pane.query_one(".rows"), offset=(8, 2))
                await pilot.pause(0.1)
                orders = pane.query_one(".orders")
                r["buttons for the selected one"] = orders.content.plain.split() == ["resume", "stop", "stop", "all"]
                await button(orders, "resume")
                r["resume: it goes on"] = await until(pilot, lambda: tab.subs[2]["steps"] > 3)
                await button(orders, "stop")
                r["stop: it ends, by you, and has no buttons; the others go on"] = await until(
                    pilot, lambda: "[subagent beta] stopped by you after " in log.plain_text and not orders.display
                ) and tab.subs[2]["state"] == "stopped" and tab.subs[1]["state"] == "running"
                prompt.focus()
                await pilot.press(*"/stop nobody", "enter")
                await pilot.pause(0.1)
                r["a wrong name is said, the line comes back to correct it"] = (
                    "No agent at work is called nobody: there is alpha." in log.plain_text
                    and prompt.text == "/stop nobody")
                prompt.set_text("")
                gates["alpha"].set()
                r["the log says when it read the message"] = await until(
                    pilot, lambda: "↳ alpha read your message" in log.plain_text)
                app._set_auto_approve(False, tab)
                gates["gamma"].set()
                asked = await until(pilot, lambda: type(app.screen).__name__ == "ApprovalScreen")
                gates["stop gamma"].set()
                r["the agent stops one that waits for approval: its dialog closes"] = asked and await until(
                    pilot, lambda: type(app.screen).__name__ != "ApprovalScreen" and not tab.busy())
                await pilot.pause(0.1)
                shown = log.plain_text
                r["the log has the agent's order and who ended it"] = (
                    "[agent → gamma] stop" in shown and "[subagent gamma] stopped by the agent after " in shown
                    and tab.pending_approval is None and tab.agent.final_summary == "all in")

                r["a stop on purpose is no error"] = not any("[STOP]" in line for line in shown.splitlines())
                tab.redraw()  # (as when the conversation is reopened)
                shown = log.plain_text
                r["reopened: the reports in folds, not as if the user had typed them"] = (
                    "Subagent gamma (stopped by the agent, 1 step" in shown
                    and "Subagent beta (stopped by you, " in shown
                    and "[Subagents at work]" not in shown and shown.count("You") == 1)

                # a swarm's team
                tab.agent.cwd = tab.agent.start_cwd = tmp
                swarm = aic.Swarm(tab.agent, 3, 600, "t")
                for name in ("orchestrator", "dev-1", "dev-2"):
                    swarm._agent(name, f"the role of {name}", "")
                tab.agent.swarm, tab.swarm_used = swarm, True
                tab.thread = threading.Thread(target=gates["swarm"].wait, args=(20,), daemon=True)
                tab.thread.start()
                app.show_pane("swarm")
                await pilot.pause(0.6)
                team = tab.swarm_pane.query_one(".team")
                rows = team.content.plain.split("\n")
                r["swarm: the team in rows, buttons for all of it at first"] = (
                    len(rows) == 5 and "Team · 2 of 2 working" in rows[0] and "● orchestrator · step 0" in rows[1]
                    and "● dev-2 · step 0 · the role of dev-2" in rows[3]
                    and rows[4].split() == ["pause", "all", "stop", "all"])
                app.prompt.focus()
                await pilot.press(*"hello all", "enter", *"@dev-1 only the tests", "enter")
                await pilot.pause(0.6)
                chat, shown = "\n".join(swarm.transcript()), log.plain_text
                r["swarm: what is typed is on the chat at once, once in the log"] = (
                    chat == "user: hello all\nuser: @dev-1 only the tests" and shown.count("hello all") == 1
                    and "You → the team · " in shown and "You → dev-1 · " in shown
                    and "hello all" in tab.swarm_pane.query_one(".body").content.plain)
                await pilot.click(team, offset=(8, 3))
                await pilot.pause(0.1)
                await button(team, "pause")
                await pilot.pause(0.1)
                held = swarm.members["dev-2"]["agent"].paused and "⏸ dev-2 · step 0 · paused" in team.content.plain
                await button(team, "stop")
                r["swarm: a click selects an agent, its buttons pause and stop it alone"] = (
                    held and swarm.members["dev-2"]["agent"].stopped_by == "the user"
                    and not swarm.members["dev-1"]["agent"].paused
                    and list(tab.agent.team()) == ["orchestrator", "dev-1"])
                gates["swarm"].set()
                await until(pilot, lambda: not tab.busy())
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                results = asyncio.run(scenario(tmp))
        finally:
            for gate in gates.values():
                gate.set()
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"tui orders: {name}", ok, repr(results) if not ok else "")

    def test_tui_chat_box(self):
        """The TUI: the text box of the Subagents and Swarm tabs writes to the agent selected there, and only to it,
        whoever starts or ends while the user types; its answer shows."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("chat box: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        import types
        from textual import events
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=1000,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=True)
        steps = {name: threading.Semaphore(1) for name in ("alpha", "beta", "gamma")}  # how many each may take
        ending, swarm_over = set(), threading.Event()

        def text(m):
            return aic._content_text(m["content"])

        def spawn(*names):
            return [*(fake_openai.tool_call_chunk(i, id=f"s-{name}", name="spawn_subagent",
                                                  arguments=json.dumps({"name": name, "task": f"find {name}"}))
                      for i, name in enumerate(names)), fake_openai.usage_chunk(1, 1)]

        def create(**params):
            msgs = params["messages"]
            first = next(text(m) for m in msgs if m["role"] == "user")
            if first.startswith("investigate"):
                reports = sum(text(m).startswith("[Subagent ") for m in msgs)
                return iter(spawn("alpha", "beta") if len(msgs) == 2 else
                            spawn("gamma") if reports == 1 and not any(m.get("tool_call_id") == "s-gamma" for m in msgs)
                            else self._call("task_complete", {"summary": "all in"}) if reports == 3
                            else self._done("Waiting."))
            name = first.split()[-1]
            steps[name].acquire(timeout=20)
            if name in ending:
                return iter(self._call("task_complete", {"summary": f"{name} is through"}))
            call = self._call("execute_bash", {"command": "sleep 0.02"})
            if "how far" in text(msgs[-1]):
                call.insert(0, fake_openai.content_chunk("Two files\n\nare left."))
            return iter(call)

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        async def scenario(tmp):
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(140, 36)) as pilot:
                await pilot.pause(0.2)
                tab, prompt, notes = app.tab, app.prompt, []
                app.notify = lambda message, **kwargs: notes.append(message)
                pane, log, box = tab.subagent_pane, tab.agent_log, tab.subagent_pane.box
                work, rows = pane.query_one(".work"), pane.query_one(".rows")
                tab.agent.client = types.SimpleNamespace(chat=types.SimpleNamespace(
                    completions=types.SimpleNamespace(create=create)))
                tab.agent.task_summary_enabled = False
                await pilot.press(*"investigate", "enter")
                await until(pilot, lambda: len(tab.subs) == 2 and all(s["steps"] == 2 for s in tab.subs.values()))
                await until(pilot, lambda: box.display)
                r["it writes to the selected subagent; the focus stays in the prompt"] = (
                    box.display and str(box.border_title) == "Message to alpha" and app.focused is prompt
                    and box.region.bottom == pane.region.bottom - 1 and box.region.height == 2)
                await pilot.click(work, offset=(3, 2))
                await pilot.press(*"how")
                typed = app.focused is box and box.text == "how" and prompt.text == ""
                app.post_message(events.Paste(" far\nare you?"))
                await pilot.pause(0.1)
                r["what is typed or pasted on its log goes there"] = typed and box.text == "how far\nare you?"

                app.post_message(events.AppBlur())  # another window gets the focus, and a new turn's subagent starts
                await pilot.pause(0.1)
                ending.add("beta")
                steps["beta"].release()
                started = await until(pilot, lambda: len(tab.subs) == 3 and tab.subs[3]["steps"] == 2)
                await pilot.pause(0.6)
                app.post_message(events.AppFocus())
                await pilot.pause(0.1)
                r["others end and start: the text, whom it is for and the focus stay"] = (
                    started and pane.selected is tab.subs[1] and str(box.border_title) == "Message to alpha"
                    and box.text == "how far\nare you?" and app.focused is box)
                await pilot.press("enter")
                await pilot.pause(0.1)
                shown = work.plain_text
                r["Enter sends it to that one; it shows at once and the box is ready for the next"] = (
                    [m for _, m in tab.agent.team()["alpha"]._mail] == ["how far\nare you?"]
                    and tab.agent.suggestion_queue.empty() and not tab.agent.team()["gamma"]._mail
                    and "You · " in shown and "    are you?" in shown and "↳ queued: read at its next step" in shown
                    and box.text == "" and app.focused is box and "You → alpha · " in log.plain_text)
                steps["alpha"].release()
                await until(pilot, lambda: tab.subs[1]["steps"] == 3)
                steps["alpha"].release()
                await until(pilot, lambda: "Two files" in work.plain_text)
                shown = work.plain_text
                r["its answer shows under its name, in the agent's log too"] = (
                    "↳ alpha read your message\nalpha\nTwo files\n\nare left." in shown
                    and "[alpha] Two files are left." in log.plain_text
                    and "[Suggestion from user]" not in shown)
                await pilot.press("up")
                r["↑ brings back what was sent"] = box.text == "how far\nare you?"
                box.clear()
                await pilot.press("a")
                tab.sink.emit("QUESTION", {"text": "which one?"})  # the agent asks something meanwhile
                await until(pilot, lambda: tab.pending_question is not None)
                await pilot.press("b", "enter")
                await pilot.pause(0.1)
                r["a question of the agent does not take the focus, nor what is typed as its answer"] = (
                    app.focused is box and tab.pending_question == "which one?" and "question" in notes[-1]
                    and [m for _, m in tab.agent.team()["alpha"]._mail] == ["ab"] and prompt.text == "")
                tab.pending_question = None
                notes.clear()
                await pilot.press("f7")
                await pilot.pause(0.1)
                zoomed = app.screen.maximized is pane and box.region.height == 2
                await pilot.press("escape")
                await pilot.pause(0.1)
                r["zoomed: it is there, and Esc restores the panes first"] = (
                    zoomed and app.screen.maximized is None and app.focused is box)

                await pilot.press(*"one")
                await pilot.click(rows, offset=(8, 4))  # gamma
                await pilot.press(*"hi")
                other = str(box.border_title), box.text
                await pilot.click(rows, offset=(8, 1))
                await pilot.pause(0.1)
                r["each has its own draft"] = other == ("Message to gamma", "hi") and box.text == "one"
                await pilot.press("enter")  # (in the tree: to the box)
                await pilot.press(*" two")
                ending.add("alpha")
                steps["alpha"].release(2)  # (it cannot end before it has read "ab")
                await until(pilot, lambda: "has ended" in str(box.border_title))
                await pilot.press("enter")
                await pilot.pause(0.1)
                r["it ends while the user types: nothing is sent, to nobody else either, nor lost"] = (
                    str(box.border_title) == "alpha has ended" and box.text == "one two" and app.focused is box
                    and "Enter" not in str(box.placeholder)
                    and notes == ["alpha has ended: nothing was sent. Esc takes the text to the prompt."]
                    and tab.agent.suggestion_queue.empty() and not tab.agent.team()["gamma"]._mail)
                prompt.set_text("draft")
                await pilot.press("escape")
                gone = await until(pilot, lambda: not box.display)
                taken = prompt.text == "draft\none two" and app.focused is prompt
                await pilot.click(rows, offset=(8, 2))  # (the first turn is folded: gamma)
                await pilot.pause(0.1)
                r["Esc takes the text to the prompt; the draft for the other is still there"] = (
                    gone and taken and str(box.border_title) == "Message to gamma" and box.text == "hi")
                prompt.clear()

                box.clear()
                box.focus()
                await pilot.press(*"/clear", "enter")
                await pilot.pause(0.1)
                refused = "/clear works in the prompt only" in notes[-1] and box.text == "/clear" and len(tab.subs) == 3
                box.clear()
                await pilot.press(*"/pause", "enter")
                held = await until(pilot, lambda: tab.agent.team()["gamma"].paused) and not tab.agent.paused
                await pilot.press(*"wait", "enter")
                await pilot.pause(0.1)
                r["/pause holds that one alone, other commands are refused; a message waits then"] = (
                    refused and held and "↳ queued: read when it goes on" in work.plain_text)
                await pilot.press(*"/stop", "enter")
                steps["gamma"].release()
                await until(pilot, lambda: not tab.busy())
                r["/stop ends it; a message it never read is said"] = (
                    tab.subs[3]["state"] == "stopped" and tab.agent.final_summary == "all in"
                    and "↳ it ended before it read your message" in work.plain_text)
                await until(pilot, lambda: "gamma has ended" == str(box.border_title))
                await pilot.press("escape")
                r["not in use, it goes when the subagent ended"] = await until(pilot, lambda: not box.display)
                await pilot.click(work, offset=(3, 2))
                await pilot.press("enter")
                await pilot.pause(0.6)
                shut = not box.display and app.focused is not box
                await pilot.press("x")
                r["and typing there goes to the prompt again"] = (
                    shut and prompt.text == "x" and app.focused is prompt)
                prompt.clear()

                # the Swarm tab
                tab.agent.cwd = tab.agent.start_cwd = tmp
                swarm = aic.Swarm(tab.agent, 3, 600, "t")
                for name in ("orchestrator", "dev-1", "dev-2"):
                    swarm._agent(name, f"the role of {name}", "")
                tab.agent.stop_event.clear()
                tab.agent.swarm, tab.swarm_used = swarm, True
                tab.thread = threading.Thread(target=swarm_over.wait, args=(20,), daemon=True)
                tab.thread.start()
                app.show_pane("swarm")
                pane, box = tab.swarm_pane, tab.swarm_pane.box
                team = pane.query_one(".team")
                await until(pilot, lambda: box.display)
                for i in range(40):
                    swarm.post("dev-1", f"line {i}")
                await pilot.pause(0.6)
                title, below = str(box.border_title), box.region.bottom == pane.region.bottom - 1
                await pilot.click(box, offset=(3, 1))
                await pilot.press(*"hi", "enter")
                await pilot.click(team, offset=(8, 2))
                await pilot.pause(0.1)
                to = str(box.border_title)
                await pilot.press(*"go", "enter")
                await pilot.pause(0.6)
                r["swarm: to all at first, then to the one selected; the chat shows it"] = (
                    (title, to, below) == ("Message to the team", "Message to dev-1", True)
                    and swarm.transcript()[-2:] == ["user: hi", "user: @dev-1 go"]
                    and "@dev-1 go" in pane.query_one(".body").content.plain
                    and pane.scroll_y == pane.max_scroll_y and app.focused is box)
                await pilot.click(team, offset=(8, 0))
                await pilot.press(*"/pause", "enter")
                await pilot.pause(0.1)
                r["swarm: a click on the first row selects all again, /pause holds all"] = (
                    str(box.border_title) == "Message to the team" and all(a.paused for a in tab.agent.team().values())
                    and len(tab.agent.team()) == 3 and "resume all" in team.content.plain)
                prompt.focus()
                pane.scroll_to(y=5, animate=False)
                await pilot.pause(0.1)
                await pilot.click(box, offset=(3, 1))
                await pilot.press("a")
                await pilot.pause(0.6)
                r["swarm: writing does not move the chat away from what is read"] = (
                    app.focused is box and box.text == "a" and pane.scroll_y == 5)
                pane.scroll_end(animate=False)
                await pilot.pause(0.1)
                ends = [w.scroll_y >= w.max_scroll_y > 0 for w in (pane, log)]
                box.set_text("a\nb\nc\nd")
                prompt.set_text("a\nb\nc\nd\ne\nf")
                await pilot.pause(0.2)
                ends.append(log.scroll_y >= log.max_scroll_y)
                await until(pilot, lambda: pane.scroll_y >= pane.max_scroll_y)
                ends += [w.scroll_y >= w.max_scroll_y > 0 for w in (pane, log)] + [box.region.height == 5]
                log.write_line("more")
                await pilot.pause(0.1)
                r["text of many lines: the chat and the log above keep their end in sight"] = (
                    all(ends) and log.scroll_y >= log.max_scroll_y)
                box.clear()
                prompt.clear()
                box.focus()
                app._open_tab("", 2, "")
                await pilot.pause(0.2)
                app.select_tab(tab)
                await pilot.pause(0.2)
                r["another tab and back: a widget has the focus"] = app.focused is not None
                swarm_over.set()
                await until(pilot, lambda: not tab.busy())
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                results = asyncio.run(scenario(tmp))
        finally:
            ending.update(steps)
            for gate in steps.values():
                gate.release(100)
            swarm_over.set()
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"chat box: {name}", ok, repr(results) if not ok else "")

    def test_skills(self):
        """Skills: SKILL.md folders in .agents/skills and .claude/skills (the project's, then ~/) are listed
        in the system prompt; a project's skill hides a user's of the same name."""
        import tempfile
        cwd, home = os.getcwd(), os.environ.get("HOME")
        with tempfile.TemporaryDirectory() as tmp:
            proj, user = os.path.join(tmp, "proj"), os.path.join(tmp, "home")

            def skill(base, sub, folder, text):
                os.makedirs(os.path.join(base, sub, folder))
                path = os.path.join(base, sub, folder, "SKILL.md")
                with open(path, "w") as f:
                    f.write(text)
                return path
            pdf = skill(proj, ".agents/skills", "pdf", "---\nname: pdf\ndescription: >\n  Fill and merge\n  PDF forms.\n---\n# PDF\n")
            review = skill(proj, ".claude/skills", "review",
                           '---\nname: "review"\ndescription: "Review a diff."\nmetadata:\n  author: x\n---\n')
            skill(user, ".claude/skills", "pdf", "---\nname: pdf\ndescription: user pdf\n---\n")
            notes = skill(user, ".agents/skills", "notes", "---\ndescription: Take notes.\n---\n")
            skill(user, ".agents/skills", "bad", "no front matter")
            said = skill(user, ".agents/skills", "said", "\ufeff---\nname: said\ndescription: Use when asked for \"it\"\n---\n")
            try:
                os.chdir(proj)
                os.environ["HOME"] = user
                found = aic.find_skills(proj)
                self.check("skills: found, the project's first, names from the folder when missing",
                           found == {"pdf": ("Fill and merge PDF forms.", pdf), "review": ("Review a diff.", review),
                                     "notes": ("Take notes.", notes), "said": ('Use when asked for "it"', said)}, repr(found))
                c = self.make_commander()
                prompt = c.get_system_prompt()
                self.check("skills: listed in the system prompt",
                           "**Skills:**" in prompt and f"- pdf: Fill and merge PDF forms. ({pdf})" in prompt
                           and "(~/.agents/skills/notes/SKILL.md)" in prompt, prompt[-600:])
                c.fast = True
                self.check("skills: in the fast prompt too", "**Skills:**" in c.get_system_prompt())
                os.chdir(tmp)
                os.environ["HOME"] = tmp
                self.check("skills: none, no section", "**Skills:**" not in self.make_commander().get_system_prompt())
            finally:
                os.chdir(cwd)
                if home is None:
                    os.environ.pop("HOME", None)
                else:
                    os.environ["HOME"] = home

    def test_tui_plan_subagents_skills(self):
        """/plan toggles plan mode (shown in the status line) and its approval dialog opens even with
        auto-approve; /subagents toggles them; /skills lists the skills; /<skill> asks for one."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui plan: skipped (textual missing)", True)
            return
        import asyncio
        import tempfile
        import time
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=True,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=False)
        script = [self._call("present_plan", {"plan": "## Steps\n1. edit the code"}), self._done(), self._done()]

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(120, 36)) as pilot:
                await pilot.pause(0.2)
                tab, fake = app.tab, fake_openai.FakeOpenAIClient(script)
                tab.agent.client, tab.agent.task_summary_enabled = fake, False
                r["subagents on by default"] = tab.agent.subagents and not tab.agent.plan_mode
                await pilot.press(*"/plan", "enter")
                await pilot.pause(0.3)
                r["/plan turns plan mode on, the status line shows it"] = (
                    tab.agent.plan_mode and "Plan mode is ON" in tab.agent_log.plain_text
                    and "PLAN MODE" in app._last_status)
                await pilot.press(*"go", "enter")
                opened = await until(pilot, lambda: type(app.screen).__name__ == "ApprovalScreen")
                await pilot.pause(0.5)  # (the dialog's key guard)
                r["the plan's dialog opens despite auto-approve"] = (
                    opened and app.screen.query_one("#approval").border_title == "Approve the plan")
                await pilot.press("y")
                r["approved, the run goes on and plan mode is off"] = (
                    await until(pilot, lambda: not tab.busy()) and not tab.agent.plan_mode
                    and "edit the code" in tab.agent_log.plain_text)
                await pilot.press(*"/subagents off", "enter")
                await pilot.pause(0.1)
                r["/subagents off"] = not tab.agent.subagents and "Subagents are OFF" in tab.agent_log.plain_text
                await pilot.press(*"/skills", "enter")
                await pilot.pause(0.1)
                r["/skills lists them"] = "/demo · Demo things." in tab.agent_log.plain_text
                await pilot.press(*"/demo now", "enter")
                await until(pilot, lambda: len(fake.calls) == 3 and not tab.busy())
                last = fake.calls[-1]["messages"][-1]["content"] if len(fake.calls) == 3 else ""
                r["/<skill> asks for it"] = last.startswith("Use the demo skill: read ") and last.endswith(" now")
                r["detail"] = repr(last)
            return r

        cwd, home = os.getcwd(), os.environ.get("HOME")
        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        with tempfile.TemporaryDirectory() as tmp:
            os.makedirs(os.path.join(tmp, ".agents", "skills", "demo"))
            with open(os.path.join(tmp, ".agents", "skills", "demo", "SKILL.md"), "w") as f:
                f.write("---\nname: demo\ndescription: Demo things.\n---\n")
            try:
                os.chdir(tmp)
                os.environ["HOME"] = tmp
                results = asyncio.run(scenario())
            finally:
                os.chdir(cwd)
                if home is None:
                    os.environ.pop("HOME", None)
                else:
                    os.environ["HOME"] = home
                aic.clipboard_write_native, aic.clipboard_read_native = native
        detail = results.pop("detail", "")
        for name, ok in results.items():
            self.check(f"tui plan: {name}", ok, repr(results) + detail if not ok else "")

    def test_tui_subagents(self):
        """The Subagents tab: listed and shown when a turn's subagents start; a tree of them with their state
        and current command, the selected one's work under it (a click or ↑ selects another); the running count
        on the tab and in the status line; the approval dialog names the subagent; their commands stay out of
        the agent log; a click folds a turn; /clear removes the tab."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui subagents: skipped (textual missing)", True)
            return
        import asyncio
        import time
        import types
        args = argparse.Namespace(
            api_base="http://localhost:1/v1", model="test-model", api_key="test-key", auto_approve=False,
            no_thinking=False, timeout=30, max_prompt_len=80000, max_output_bytes=10240, max_steps=10,
            debug=False, compress_alg="truncate", compress_target=0.4, fast=False, reasoning_effort=None,
            request=[], session_file="", instance_number=1, session_msg="[SESSION] off",
            sandbox_enabled=False, sandbox_msg="[SANDBOX] off", sandbox_write_dir=os.getcwd(),
            loop="", max_iterations=10, verify="", confirm_reads=True)
        hold = threading.Event()

        class Router:
            """Each request gets the next turn of the agent it comes from (by its first user message): the next
            entry of its script, or what its function makes of the request; alpha's second request waits for
            *hold*."""
            def __init__(self, scripts):
                self.scripts = {k: v if callable(v) else list(v) for k, v in scripts.items()}
                self.calls, self.lock = [], threading.Lock()
                self.chat = types.SimpleNamespace(completions=self)

            def create(self, **params):
                first = next(aic._content_text(m["content"]) for m in params["messages"] if m["role"] == "user")
                key = next(k for k in self.scripts if k in first)
                if key == "find alpha" and any(m["role"] == "tool" for m in params["messages"]):
                    hold.wait(20)
                with self.lock:
                    self.calls.append(params)
                    script = self.scripts[key]
                    return iter(script(params) if callable(script) else script.pop(0))

        def spawn(index, id, **args):
            return fake_openai.tool_call_chunk(index, id=id, name="spawn_subagent", arguments=json.dumps(args))

        def main(params):  # (it spawns them, then says it is done: that waits for them, then ends the run)
            if any(m["role"] == "tool" for m in params["messages"]):
                return self._done()
            return [spawn(0, "s1", task="find alpha", name="Alpha"),
                    spawn(1, "s2", task="find beta", name="Beta", read_only=True), fake_openai.usage_chunk(1, 1)]
        router = Router({
            "investigate": main,
            "find alpha": [self._call("execute_bash", {"command": "python3 -c 'print(\"alpha-output\")'"}),
                           self._call("task_complete", {"summary": "## Alpha\nalpha is at x.py:3"})],
            "find beta": [self._call("task_complete", {"summary": "beta report"})]})

        async def until(pilot, condition, timeout=10):
            end = time.monotonic() + timeout
            while not condition() and time.monotonic() < end:
                await pilot.pause(0.05)
            return condition()

        async def scenario():
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            r = {}
            async with app.run_test(size=(140, 36)) as pilot:
                await pilot.pause(0.2)
                tab = app.tab
                pane, tabs = tab.subagent_pane, app.query_one("#tabs")
                tab.agent.client, tab.agent.task_summary_enabled = router, False
                r["no Subagents tab before"] = "subagents" not in tab.panes()
                await pilot.press(*"investigate", "enter")
                opened = await until(pilot, lambda: type(app.screen).__name__ == "ApprovalScreen")
                said = str(app.screen.query("Static").first().content) if opened else ""
                r["the approval dialog names the subagent"] = said.startswith("Subagent alpha wants to run")
                r["the tab is listed and shown"] = tab.pane == "subagents" and "subagents" in tab.panes()
                await until(pilot, lambda: "waiting for your approval" in pane.query_one(".rows").content.plain)
                rows = pane.query_one(".rows").content.plain.splitlines()
                r["the tree: the turn, then its subagents, one waiting for approval"] = (
                    len(rows) == 3 and "· 2 subagents" in rows[0] and "├─ ◆ alpha" in rows[1]
                    and "└─ " in rows[2] and "beta · " in rows[2] and rows[2].endswith(" · read-only"))
                await pilot.pause(0.5)  # (the dialog's key guard)
                await pilot.press("y")
                r["approved, its command ran"] = await until(
                    pilot, lambda: tab.subs and tab.subs[1]["doing"] == "thinking"
                    and any(e == "CMD_COMPLETE" for e, _ in tab.subs[1]["events"]) and tab.subs[2]["state"] == "complete")
                await pilot.pause(0.6)  # (the pane redraws twice a second)
                rows = pane.query_one(".rows").content.plain.splitlines()
                work = pane.query_one(".work").plain_text
                r["the tree: states, steps, what each does"] = (
                    "1 running" in rows[0] and "alpha · step 2 · " in rows[1] and rows[1].endswith("thinking")
                    and "✓ beta · complete · 1 step · " in rows[2] and rows[2].endswith(" · read-only"))
                r["the running count: head, tab, status line"] = (
                    "Subagents · 1 of 2 running" in pane.query_one(".head").content.plain
                    and re.search(r" Subagents .1 ", tabs.build(140).plain) is not None
                    and "subagents" in app._last_status and "1 of 2 running" in app._last_status)
                r["the first one's work shows: task, command, output, exit"] = (
                    pane.query_one(".work").border_title == "alpha" and "find alpha" in work
                    and "python3 -c" in work and "✓ exit 0" in work)
                log = tab.agent_log.plain_text
                r["the agent log: starts and ends, not their commands"] = (
                    "[subagent alpha] find alpha" in log and "[subagent beta] (read-only) find beta" in log
                    and "[subagent beta] complete after 1 step in " in log and "[alpha] $" not in log)
                app.prompt.focus()
                await pilot.press(*"how is it going", "enter")
                r["a message reaches the agent while they work"] = await until(pilot, lambda: any(
                    aic._content_text(c["messages"][-1]["content"]) == "[Suggestion from user] how is it going"
                    for c in router.calls)) and tab.subs[1]["state"] == "running"
                await pilot.click(f"#subagent-pane-{tab.uid} .rows", offset=(8, 2))
                await pilot.pause(0.1)
                work = pane.query_one(".work").plain_text
                r["a click selects another: its work, its report"] = (
                    pane.selected is tab.subs[2] and "find beta" in work and work.count("beta report") == 1
                    and "✓ task complete · 1 step" in work)
                await pilot.press("up")  # (the click focused the pane)
                r["↑ selects the one above"] = app.focused is pane and pane.selected is tab.subs[1]
                hold.set()
                await until(pilot, lambda: not tab.busy())
                await pilot.pause(0.6)
                work = pane.query_one(".work").plain_text
                r["all done: none running, its report"] = (
                    "none running" in pane.query_one(".head").content.plain
                    and work.count("alpha is at x.py:3") == 1 and "✓ task complete · 2 steps" in work
                    and "subagents" not in app._last_status and " Subagents " in tabs.build(140).plain)
                await pilot.click(f"#subagent-pane-{tab.uid} .rows", offset=(2, 0))
                await pilot.pause(0.1)
                rows = pane.query_one(".rows").content.plain.splitlines()
                r["a click on the turn folds it"] = len(rows) == 1 and rows[0].startswith(" ▸ ")
                await pilot.press(*"/clear", "enter")
                await pilot.pause(0.3)
                r["/clear removes the tab"] = not tab.subs and tab.pane == "status" and "subagents" not in tab.panes()
                for n in (9, 8):  # (their threads start in any order)
                    tab.subagent_event({"subagent": n, "event": "START", "agent": f"s{n}", "batch": 8, "text": "t"})
                pane.update(force=True)
                r["listed by number whatever order they start in, the first selected"] = (
                    list(tab.subs) == [8, 9] and pane.selected is tab.subs[8] and tab.pane == "subagents")
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
        finally:
            hold.set()
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"tui subagents: {name}", ok, repr(results) if not ok else "")

    def test_headless_cli(self):
        """temple.py --nogui --json against a local fake streaming server: env-var
        configuration, a prompt piped on stdin, exit codes, AIC_API_KEY scrub."""
        import http.server
        import subprocess
        import tempfile
        requests = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                requests.append(body)
                last = body["messages"][-1]
                if "tools" not in body:
                    delta = {"content": "a title"}
                elif last["role"] == "tool":
                    delta = {"content": "done\nTASKCOMPLETE"}
                else:
                    delta = {"tool_calls": [{"index": 0, "id": "t1", "type": "function", "function": {
                        "name": "execute_bash", "arguments": json.dumps({"command": "env | grep -cE '^(AIC|OPENAI)_API_KEY='"})}}]}
                chunk = {"id": "x", "object": "chat.completion.chunk", "created": 0, "model": "m",
                         "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n".encode())

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        env = {k: v for k, v in os.environ.items() if not k.startswith(("OPENAI_", "AIC_"))}
        env.update(AIC_API_BASE=f"http://127.0.0.1:{server.server_port}/v1", AIC_MODEL="m", AIC_API_KEY="secret",
                   OPENAI_API_KEY="secret too")
        script = os.path.join(os.path.dirname(os.path.abspath(aic.__file__)), "temple.py")
        try:
            with tempfile.TemporaryDirectory() as tmp:
                def run(*extra):
                    return subprocess.run([sys.executable, script, "--nogui", "--auto-approve", "--disable-sandbox",
                                           "--no-session", *extra], input="say hi", capture_output=True, text=True,
                                          env=env, cwd=tmp, timeout=60)
                proc = run("--json")
                events = [json.loads(line) for line in proc.stdout.splitlines() if line.startswith("{")]
                shutdown = [e for e in events if e["type"] == "SHUTDOWN"]
                self.check("headless: exit 0 on completion", proc.returncode == 0,
                           f"rc={proc.returncode} {proc.stderr[-300:]}")
                self.check("headless: --json emits JSON lines",
                           events and len(events) == len(proc.stdout.splitlines())
                           and shutdown and shutdown[0].get("status") == "complete", proc.stdout[-300:])
                self.check("headless: SHUTDOWN carries the run's token totals",
                           shutdown and set(shutdown[0].get("usage", {})) == {
                               "input_tokens", "output_tokens", "cached_tokens", "billable_tokens"}, repr(shutdown)[:300])
                kinds = {e["type"] for e in events}
                replies = [e["text"] for e in events if e["type"] == "LLM_MESSAGE"]
                self.check("headless: --json gives whole replies, no token stream",
                           not kinds & {"LLM_STREAM", "THINKING_STREAM", "CONSOLE_STREAM", "TOKEN_USAGE"}
                           and any("done" in r for r in replies), f"{sorted(kinds)} {replies}")
                tool_requests = [r for r in requests if "tools" in r]
                self.check("headless: prompt read from stdin and env config used",
                           tool_requests and tool_requests[0]["messages"][1]["content"] == "say hi")
                result = [m for r in tool_requests for m in r["messages"] if m["role"] == "tool"]
                self.check("headless: AIC_API_KEY and OPENAI_API_KEY hidden from commands",
                           result and "Output:\n0" in result[0]["content"], repr(result)[:200])
                proc = run("--max-steps", "1")
                self.check("headless: exit 2 at the step limit", proc.returncode == 2, f"rc={proc.returncode}")
                env.pop("AIC_MODEL")
                proc = run()
                self.check("headless: a missing model is a usage error",
                           proc.returncode == 2 and "AIC_MODEL" in proc.stderr, proc.stderr[-200:])
        finally:
            server.shutdown()


    def test_agents_endpoint(self):
        """--agents-api-base, --agents-model, --agents-api-key: subagents and swarm agents run on a second endpoint, the
        main agent and a swarm's orchestrator stay on the main one; neither server gets the other's key."""
        import http.server
        import subprocess
        import tempfile

        def agent(**settings):
            c = self.make_commander(api_base="http://main/v1", model="big", api_key="main-key", subagents=True)
            for key, value in settings.items():
                setattr(c, key, value)
            return c
        ends = [agent(**kw).agents_endpoint() for kw in (
            {}, dict(agents_model="small"), dict(agents_api_base="http://second/v1/", agents_model="small"),
            dict(agents_api_base="http://second/v1", agents_model="small", agents_api_key="second-key"),
            dict(agents_api_base="http://main/v1/", agents_model="small"), dict(agents_api_key="second-key"))]
        self.check("agents endpoint: without one, this agent's; another model of it; a second one, never with the main key",
                   ends == [("http://main/v1", "big", "main-key"), ("http://main/v1", "small", "main-key"),
                            ("http://second/v1", "small", "none"), ("http://second/v1", "small", "second-key"),
                            ("http://main/v1", "small", "main-key"), ("http://main/v1", "big", "main-key")], repr(ends))
        c = agent(agents_api_base="http://second/v1", agents_model="small", max_tokens=1234)
        c._token_ratio, c._effort_rejected, c.max_prompt_len, c.asked_prompt_len = 1.5, True, 8000, 100000
        one = c._new_subagent("one", False)
        self.check("agents endpoint: a subagent there starts fresh: client, measurements, refusals and context length",
                   (one.base_url, one.model, one.api_key) == ("http://second/v1", "small", "none")
                   and one._client is None and one._token_ratio is None and not one._effort_rejected
                   and one.max_prompt_len == 100000 and one.max_tokens == 1234)
        one._token_ratio, one._sampling_rejected = 0.8, {"temperature"}
        two = c._new_subagent("two", True)
        self.check("agents endpoint: the next one shares its client and what it learned",
                   two.client is one.client and two._token_ratio == 0.8 and two._sampling_rejected == {"temperature"}
                   and two.read_only and c._token_ratio == 1.5)
        c.agents_model = "tiny"
        self.check("agents endpoint: not after a change of the model", c._new_subagent("three", False)._token_ratio is None)
        c.agents_model = "small"
        with tempfile.TemporaryDirectory() as tmp:
            c.cwd = tmp
            swarm = aic.Swarm(c, 2, 600, "a task")
            try:
                orch = swarm._agent("orchestrator", "leads", swarm._lead_note())
                dev = swarm._agent("developer-1", "develops", "note")
                self.check("agents endpoint: the orchestrator on the main one, the swarm's agents on the second",
                           (orch.base_url, orch.model, orch.api_key) == ("http://main/v1", "big", "main-key")
                           and orch.client is c.client and orch._token_ratio == 1.5
                           and (dev.base_url, dev.model, dev.api_key) == ("http://second/v1", "small", "none")
                           and dev._token_ratio is None and dev.sandbox_write_dir == swarm.dir)
            finally:
                swarm.cleanup()
            told = ["another model (small), cheaper and faster" in text for text in (
                c.get_system_prompt(), c.get_fast_system_prompt(), swarm._lead_note(), agent().get_system_prompt())]
            self.check("agents endpoint: the main agent and the orchestrator know that their agents run on another model",
                       told == [True, True, True, False], repr(told))

        class Server(http.server.ThreadingHTTPServer):
            """A model server: its models, their context window, its turns (a function of the request), and what it
            was asked."""
            def __init__(self, models, window, turn):
                self.models, self.window, self.turn, self.got = models, window, turn, []
                super().__init__(("127.0.0.1", 0), Handler)
                threading.Thread(target=self.serve_forever, daemon=True).start()
                self.base = f"http://127.0.0.1:{self.server_port}/v1"

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def answer(self, kind, body):
                self.send_response(200)
                self.send_header("Content-Type", kind)
                self.end_headers()
                self.wfile.write(body.encode())

            def do_GET(self):
                self.server.got.append((self.headers["Authorization"], "GET"))
                self.answer("application/json", json.dumps({"object": "list", "data": [
                    {"id": name, "object": "model", "max_model_len": self.server.window}
                    for name in self.server.models]}))

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                self.server.got.append((self.headers["Authorization"], body))
                name, args = self.server.turn(body["messages"])
                delta = {"content": args} if not name else {"tool_calls": [{"index": 0, "id": "t1", "type": "function",
                                                            "function": {"name": name, "arguments": json.dumps(args)}}]}
                self.answer("text/event-stream", "data: " + json.dumps({
                    "id": "x", "object": "chat.completion.chunk", "created": 0, "model": "m",
                    "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}) + "\n\ndata: [DONE]\n\n")

        def lead(messages):
            said = [str(m.get("content")) for m in messages]
            if messages[-1]["role"] == "user" and "[Subagent counter" in said[-1]:
                return "task_complete", {"summary": "The subagent says: " + said[-1]}
            if any(m["role"] == "tool" for m in messages):
                return "", "I wait for the report."
            return "spawn_subagent", {"name": "counter", "task": "count them"}

        def helper(messages):
            if messages[-1]["role"] == "tool":
                return "task_complete", {"summary": "there are 7, " + messages[-1]["content"].split("Output:")[-1].strip()}
            return "execute_bash", {"command": "echo keys: $(env | grep -cE '^AIC_(AGENTS_)?API_KEY=')"}
        main, second = Server(["big"], 60000, lead), Server(["small"], 90000, helper)
        script = os.path.join(os.path.dirname(os.path.abspath(aic.__file__)), "temple.py")

        def run(tmp, *extra, **env):
            clean = {k: v for k, v in os.environ.items() if not k.startswith(("OPENAI_", "AIC_"))}
            return subprocess.run([sys.executable, script, "--nogui", "--auto-approve", "--disable-sandbox", "--no-mcp",
                                   "--no-session", *extra, "how many?"], stdin=subprocess.DEVNULL, capture_output=True,
                                  text=True, cwd=tmp, timeout=90, env={
                                      **clean, "AIC_API_BASE": main.base, "AIC_MODEL": "big", "AIC_API_KEY": "main-key", **env})
        try:
            with tempfile.TemporaryDirectory() as tmp:
                proc = run(tmp, "--json", AIC_AGENTS_API_BASE=second.base, AIC_AGENTS_API_KEY="second-key")
                events = [json.loads(line) for line in proc.stdout.splitlines() if line.startswith("{")]
                result = next((e.get("text", "") for e in events if e["type"] == "RESULT"), "")
                self.check("agents endpoint: a run on two servers completes with the subagent's report",
                           proc.returncode == 0 and "there are 7" in result, f"rc={proc.returncode} {result} {proc.stderr[-300:]}")
                self.check("agents endpoint: its key stays out of the commands' environment", "keys: 0" in result, result)
                asked = [(key, body["model"]) for s in (main, second) for key, body in s.got if body != "GET"]
                self.check("agents endpoint: each server gets only its own model's calls, with its own key",
                           set(asked) == {("Bearer main-key", "big"), ("Bearer second-key", "small")}
                           and {key for key, _ in main.got} == {"Bearer main-key"}
                           and {key for key, _ in second.got} == {"Bearer second-key"}
                           and any(body["model"] == "small" for _, body in second.got if body != "GET"), repr(asked))
                start = next((e for e in events if e["type"] == "SYSTEM"), {})
                self.check("agents endpoint: its only model is used, and the start says so",
                           (start.get("agents_model"), start.get("agents_api_base")) == ("small", second.base), repr(start))
                limits = [(e["type"], re.findall(r"from (\d+) to (\d+)", e["text"])) for e in events
                          if "[CONTEXT]" in str(e.get("text"))]
                self.check("agents endpoint: each agent goes by the context window of its own server",
                           limits == [("LOG", [("100000", "60000")]), ("SWARM", [("100000", "90000")])], repr(limits))
                second.models = ["small", "tiny"]
                proc = run(tmp, "--agents-api-base", second.base)
                self.check("agents endpoint: with several models, one must be named", proc.returncode == 2
                           and "--agents-model is required (or set $AIC_AGENTS_MODEL)" in proc.stderr
                           and "small, tiny" in proc.stderr, proc.stderr[-300:])
                proc = run(tmp, "--agents-model", "mini")
                models = [body["model"] for _, body in main.got if body != "GET"]
                self.check("agents endpoint: --agents-model alone: another model of the main one, with its key",
                           "mini" in models and {key for key, _ in main.got} == {"Bearer main-key"}
                           and "subagents: model=mini api=" + main.base in proc.stdout, f"{models} {proc.stdout[-300:]}")
        finally:
            for server in (main, second):
                server.shutdown()
                server.server_close()

        c = agent(agents_api_base="http://second/v1", agents_model="small")
        sub = c._new_subagent("broken", False)
        sub.client, sub.task_summary_enabled = type("Down", (), {})(), False  # (no server: every call fails)
        c._subagents.append(sub)
        c._subagent_runs["broken"] = threading.current_thread()
        report = c._subagent(sub, "look", 1)
        self.check("agents endpoint: when it fails, the report says why, and that others will too",
                   "[Subagent broken (error, 1 step) reports]\n[It failed: [API ERROR]" in report
                   and "do this work yourself.]\n(no report)" in report, report)

    def test_tui_agents_endpoint(self):
        """The second endpoint in the TUI: the greeting, F1 and the Subagents and Swarm tabs name it; /settings changes
        it for every tab, asks for its model and keeps its key off the log."""
        if not aic._TEXTUAL_AVAILABLE:
            self.check("tui agents endpoint: skipped (textual missing)", True)
            return
        import asyncio
        args = self._tui_args(agents_api_base="http://localhost:3/v1/", agents_model="small", agents_api_key="key-3")

        async def scenario():
            r = {}
            app = aic.CommanderApp(args, aic.PromptHistory(None))
            async with app.run_test(size=(140, 40)) as pilot:
                await pilot.pause(0.2)
                tab, agent = app.tab, app.tab.agent
                shown = lambda screen: "\n".join(  # noqa: E731
                    "\n".join(" ".join(str(c) for c in col._cells) for col in s.content.columns)
                    for s in screen.query("Static") if hasattr(s.content, "columns"))
                r["the greeting names it"] = "Subagents, swarm · model small · http://localhost:3/v1" in (
                    tab.agent_log.plain_text)
                await pilot.press("f1")
                await pilot.pause(0.1)
                r["F1 names it"] = "small · http://localhost:3/v1 (swarm agents too)" in shown(app.screen)
                await pilot.press("escape")
                tab.subagent_event({"subagent": 1, "event": "START", "agent": "s1", "batch": 1, "text": "t"})
                await pilot.pause(0.2)  # (laid out: its title is cut to its width)
                tab.subagent_pane.update(force=True)
                r["the Subagents tab names its model"] = tab.subagent_pane.query_one(".head").content.plain.endswith(
                    " · on small")
                app.prompt.focus()
                await pilot.press(*"/settings", "enter")
                await pilot.pause(0.1)
                field = lambda key: app.screen.query_one(f"#set-{key}")  # noqa: E731
                error = lambda: str(app.screen.query_one("#settings-error").content)  # noqa: E731
                r["/settings has it, the key masked"] = (
                    [field(k).value for k in ("agents_api_base", "agents_api_key", "agents_model")]
                    == ["http://localhost:3/v1/", "key-3", "small"] and field("agents_api_key").password)
                field("agents_model").focus()
                await pilot.press("ctrl+u", "enter")
                r["another endpoint needs a model"] = error() == "Subagents' model: required" and (
                    app.focused is field("agents_model"))
                field("agents_api_base").focus()
                await pilot.press("ctrl+u", *"localhost:9", "enter")
                r["it must be a URL"] = "Subagents' endpoint: an http:// or https:// URL" in error()
                await pilot.press("ctrl+u", *"http://localhost:9/v1/", "down", "ctrl+u", *"key-9", "down", *"mini", "enter")
                await pilot.pause(0.1)
                r["a new one is used from the next subagent on"] = agent.agents_endpoint() == (
                    "http://localhost:9/v1", "mini", "key-9") and agent._new_subagent("x", False).model == "mini"
                log = tab.agent_log.plain_text
                r["the log gives the options, not the key"] = (
                    "--agents-api-base http://localhost:9/v1 --agents-model mini" in log
                    and "set $AIC_AGENTS_API_KEY" in log and "set $AIC_API_KEY" not in log and "key-9" not in log)
                await pilot.press("ctrl+t")
                await pilot.pause(0.3)
                r["a tab opened later has it too"] = app.tab is not tab and app.tab.agent.agents_endpoint()[1] == "mini"
                app.prompt.focus()
                await pilot.press(*"/settings", "enter")
                await pilot.pause(0.1)
                for key in ("agents_api_base", "agents_api_key", "agents_model"):
                    field(key).focus()
                    await pilot.press("ctrl+u")
                await pilot.press("enter")
                await pilot.pause(0.1)
                r["empty: the main endpoint again, in every tab"] = len(app.tabs) == 2 and all(
                    t.agent.agents_endpoint() == ("http://localhost:1/v1", "test-model", "test-key")
                    and not t.agent.agents_apart for t in app.tabs)
            return r

        native = aic.clipboard_write_native, aic.clipboard_read_native
        aic.clipboard_write_native, aic.clipboard_read_native = (lambda text: False), (lambda: None)
        try:
            results = asyncio.run(scenario())
        finally:
            aic.clipboard_write_native, aic.clipboard_read_native = native
        for name, ok in results.items():
            self.check(f"tui agents endpoint: {name}", ok, repr(results) if not ok else "")

    def test_context_window(self):
        """The context window the endpoint serves the model with lowers max_prompt_len (never raises it);
        subagents and swarm agents start from the lowered value and the parent's token measurements."""
        import http.server
        from types import SimpleNamespace as NS

        class Models:
            """A client whose GET /models lists *entries* (or raises *error*)."""
            def __init__(self, entries=(), error=None):
                self.entries, self.error, self.asked, self.models = entries, error, 0, self

            def with_options(self, **_):
                return self

            def list(self):
                self.asked += 1
                if self.error:
                    raise self.error
                return [NS(to_dict=lambda e=e: dict(e)) for e in self.entries]

        win, saved = aic._served_context_window, dict(aic._CONTEXT_WINDOWS)
        aic._CONTEXT_WINDOWS.clear()
        try:
            vllm = Models([{"id": "reason", "max_model_len": 76800}])
            router = Models([{"id": "a", "context_length": 8000}, {"id": "b", "context_length": 32768}])
            self.check("context: vLLM's max_model_len, OpenRouter's context_length of the model asked",
                       win(vllm, "http://v/v1", "k", "reason") == 76800 and win(router, "http://r/v1", "k", "b") == 32768
                       and win(Models([{"id": "x", "max_model_len": True}]), "http://n/v1", "k", "x") is None)
            down = Models(error=ConnectionError("down"))
            missing = Models(error=type("NotFound", (Exception,), {"status_code": 404})("no model list"))
            for client, base in ((vllm, "http://v/v1"), (down, "http://d/v1"), (down, "http://d/v1"),
                                 (missing, "http://m/v1"), (missing, "http://m/v1")):
                win(client, base, "k", "reason")
            self.check("context: asked once per endpoint and model; an unreachable one again, one without a list not",
                       vllm.asked == 1 and down.asked == 2 and missing.asked == 1, (vllm.asked, down.asked, missing.asked))

            class Props(http.server.BaseHTTPRequestHandler):
                def do_GET(self):
                    body = json.dumps({"default_generation_settings": {"n_ctx": 8192}}).encode()
                    self.send_response(200 if self.path == "/props" else 404)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)

                def log_message(self, *_):
                    pass

            server = http.server.HTTPServer(("127.0.0.1", 0), Props)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                llama = Models([{"id": "qwen.gguf", "owned_by": "llamacpp", "meta": {"n_ctx_train": 131072}}])
                self.check("context: llama.cpp's n_ctx from /props, not the training context",
                           win(llama, f"http://127.0.0.1:{server.server_port}/v1", "k", "any-name") == 8192)
            finally:
                server.shutdown()
                server.server_close()

            c, fake = self.make_fake_commander([self._done(), self._done()], max_prompt_len=100000)
            fake.with_options = lambda **_: Models([{"id": c.model, "max_model_len": 4096}])
            c.run("one")
            logged = [e[1]["text"] for e in c.sink.events if e[0] == "LOG" and "[CONTEXT]" in e[1].get("text", "")]
            c.run("two")
            self.check("context: a smaller served window lowers max_prompt_len once, with a note",
                       c.max_prompt_len == 4096 and len(logged) == 1 and "100000 to 4096" in logged[0],
                       (c.max_prompt_len, logged))
            small, fake2 = self.make_fake_commander([self._done()], max_prompt_len=2000)
            fake2.with_options = fake.with_options
            small.run("one")
            self.check("context: a larger served window never raises it", small.max_prompt_len == 2000)
            c._token_ratio, c._effort_rejected = 1.3, True
            child = self.make_commander()
            c._equip(child)
            self.check("context: a subagent or swarm agent gets the parent's client and token measurements",
                       child.client is c.client and child._token_ratio == 1.3 and child._effort_rejected)
        finally:
            aic._CONTEXT_WINDOWS.clear()
            aic._CONTEXT_WINDOWS.update(saved)


def main():
    parser = argparse.ArgumentParser(
        description="Test the truncation feature and core functionality of temple.py"
    )
    # Credentials are only needed for the live (network) tests. The offline
    # unit tests construct an TempleAgent but never connect, so placeholders
    # are fine unless live tests are requested.
    parser.add_argument("--api-base", default="http://localhost:8001/v1",
                        help="OpenAI-compatible API base URL (only needed for live tests)")
    parser.add_argument("--api-key", default="",
                        help="API key (only needed for live tests)")
    parser.add_argument("--model", default="",
                        help="Model name (only needed for live tests)")
    parser.add_argument("--skip-live", action="store_true",
                        help="Skip tests that hit the network (offline unit tests always run)")
    parser.add_argument("--run-loop", action="store_true",
                        help="Also run the full agent loop (requires network)")
    args = parser.parse_args()

    if not args.skip_live and not (args.api_key and args.model):
        print("[ERROR] Live tests require --api-key and --model. "
              "Provide them, or pass --skip-live to run offline unit tests only.",
              file=sys.stderr)
        sys.exit(2)

    runner = TestRunner(args)

    print("=== Offline unit tests ===")
    runner.test_output_truncation()
    runner.test_small_output()
    runner.test_history_condense()
    runner.test_history_drop()
    runner.test_history_noop()
    runner.test_history_truncate_leaves_headroom()
    runner.test_truncate_does_not_over_truncate_tool_outputs()
    runner.test_default_algorithm_is_context_compressor_llm()
    runner.test_compress_target_configurable()
    runner.test_compress_target_default()
    runner.test_explicit_algorithm_dispatch()
    runner.test_context_compressor_llm()
    runner.test_eocc()
    runner.test_eocc_keeps()
    runner.test_eocc_fallbacks()
    runner.test_eocc_tui()
    runner.test_prompt_budget_reserves_output()
    runner.test_history_truncate_respects_output_reservation()
    runner.test_estimate_tokens()
    runner.test_validate_messages()
    runner.test_sanitize_tool_pairing()
    runner.test_validate_terminal()
    runner.test_process_response()
    runner.test_process_response_malformed()
    runner.test_handle_function_call()
    runner.test_token_tracker_reconcile()
    runner.test_token_tracker_aborted_call()
    runner.test_token_tracker_reset()
    runner.test_call_llm_api_emits_estimate_then_exact()
    runner.test_call_llm_api_streams_thinking_and_tool_calls()
    runner.test_context_counter_after_full_loop()
    runner.test_session_save_writes_json()
    runner.test_session_round_trip()
    runner.test_session_final_answer_survives_resume()
    runner.test_session_final_answer_with_marker_saved()
    runner.test_session_picks_up_external_edits()
    runner.test_session_bare_array_and_repair()
    runner.test_session_repair_keeps_results_next_to_calls()
    runner.test_session_list_content_survives_reload()
    runner.test_session_closes_unanswered_tool_call()
    runner.test_session_corrupt_file()
    runner.test_session_missing_file_is_quiet()
    runner.test_session_disabled_without_path()
    runner.test_session_written_during_run()
    runner.test_session_discard()
    runner.test_session_instance_locking()
    runner.test_validate_merges_consecutive_assistants()
    runner.test_command_output_cleaning()
    runner.test_output_truncation_multibyte()
    runner.test_command_timeout_keeps_partial_output()
    runner.test_process_response_argument_shapes()
    runner.test_stream_tool_call_without_index()
    runner.test_empty_responses_end_the_run()
    runner.test_stop_answers_remaining_tool_calls()
    runner.test_suggestion_follows_all_tool_results()
    runner.test_truncate_keeps_current_request()
    runner.test_ccllm_summary_is_folded_not_stacked()
    runner.test_summarizer_failures_fall_back()
    runner.test_internal_calls_use_low_effort()
    runner.test_unknown_effort_is_replaced()
    runner.test_rejected_params_adapt()
    runner.test_sampling_settings()
    runner.test_token_calibration()
    runner.test_output_limit_cut_off()
    runner.test_context_overflow_is_retried()
    runner.test_transient_error_is_retried()
    runner.test_prompt_history_file()
    runner.test_tui_log_wraps_and_copies()
    runner.test_fast_startup()
    runner.test_tui_lingering_fold()
    runner.test_preserved_thinking()
    runner.test_x11_clipboard()
    runner.test_tui_end_to_end()
    runner.test_tui_tabs()
    runner.test_tui_settings_and_restart()
    runner.test_undo_files()
    runner.test_undo_spares()
    runner.test_undo_conversation()
    runner.test_undo_log_saved()
    runner.test_saved_conversations()
    runner.test_tui_undo()
    runner.test_tui_sessions()
    runner.test_tui_saved_tabs()
    runner.test_tui_typed_early()
    runner.test_mcp_programs()
    runner.test_mcp_http()
    runner.test_mcp_calls()
    runner.test_mcp_many_tools()
    runner.test_mcp_config()
    runner.test_mcp_stop()
    runner.test_tui_mcp()
    runner.test_tui_todo()
    runner.test_tui_pause()
    runner.test_ask_user()
    runner.test_tui_suggestion_block()
    runner.test_tui_markdown()
    runner.test_tui_rejection_suggestion()
    runner.test_tui_ask()
    runner.test_tui_status()
    runner.test_tui_small_fixes()
    runner.test_tui_small_terminal()
    runner.test_tui_shell()
    runner.test_tui_repaints()
    runner.test_tui_prompt_escape()
    runner.test_git_changes_many_untracked()
    runner.test_git_changes_staged_rename()
    runner.test_git_changes_cost()
    runner.test_robustness()
    runner.test_shell_screen()
    runner.test_model_choice()
    runner.test_tui_clipped_commands()
    runner.test_completion_marker()
    runner.test_file_tools()
    runner.test_verify_gate()
    runner.test_ralph_loop()
    runner.test_project_instructions()
    runner.test_headless_cli()
    runner.test_shell_and_cwd()
    runner.test_read_only_commands()
    runner.test_read_only_sandbox()
    runner.test_todo_and_task_complete()
    runner.test_limits_end_with_an_answer()
    runner.test_nobody_to_approve()
    runner.test_result_event_and_format()
    runner.test_nogui_steering()
    runner.test_swarm()
    runner.test_todo_reminder()
    runner.test_background_jobs()
    runner.test_review_fixes()
    runner.test_help_and_quickstart()
    runner.test_plan_mode()
    runner.test_images()
    runner.test_subagents()
    runner.test_orders()
    runner.test_nogui_orders()
    runner.test_swarm_orders()
    runner.test_skills()
    runner.test_context_window()
    runner.test_agents_endpoint()
    runner.test_tui_agents_endpoint()
    runner.test_tui_plan_subagents_skills()
    runner.test_tui_subagents()
    runner.test_tui_orders()
    runner.test_tui_chat_box()

    if not args.skip_live:
        print("\n=== Live integration tests (network) ===")
        runner.test_live_call_llm()
        if args.run_loop:
            runner.test_run_loop()
    else:
        print("\n=== Skipping live tests (--skip-live) ===")

    passed = sum(1 for _, p, _ in runner.results if p)
    failed = len(runner.results) - passed
    print(f"\n=== SUMMARY: {passed} passed, {failed} failed ===")
    for name, p, detail in runner.results:
        if not p:
            print(f"  FAILED: {name}  -- {detail}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
