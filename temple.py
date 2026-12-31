#!/usr/bin/env python3
"""Temple Agent: a ralph-loop AI agent that gives an LLM shell access through
function calling.

One agent core (TempleAgent) drives two front-ends through an EventSink: the
default Textual TUI (TUISink), where every tab is an independent agent, and a
plain CLI (--nogui, ConsoleSink).
"""
from __future__ import annotations

__version__ = "3.7.1"

import argparse
import asyncio
import atexit
import base64
import bisect
import codecs
import collections
import contextlib
import copy
import difflib
import glob
import hashlib
import itertools
import json
import os
import queue
import re
import select
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from datetime import datetime, timezone
from importlib.util import find_spec
from typing import Any
from urllib.parse import unquote, urljoin, urlsplit


_IS_WINDOWS = os.name == "nt"
if not _IS_WINDOWS:  # the PTY command runner and the embedded shell are POSIX-only
    import fcntl
    import pty
    import termios

try:  # optional: the TUI (--nogui runs without it)
    from rich.cells import cell_len
    from rich.color import Color, blend_rgb
    from rich.segment import Segment, Segments
    from rich.style import Style
    from rich.syntax import Syntax
    from rich.table import Table
    from rich.text import Text
    from textual import events
    from textual.app import App, ComposeResult
    from textual.binding import Binding
    from textual.containers import Horizontal, Vertical, VerticalScroll
    from textual.geometry import Offset, Region, Size
    from textual.markup import escape as escape_markup
    from textual.message import Message
    from textual.screen import ModalScreen
    from textual.scroll_view import ScrollView
    from textual.selection import Selection
    from textual.strip import Strip
    from textual.widget import Widget
    from textual.widgets import Button, Input, OptionList, Static, TextArea
    _TEXTUAL_AVAILABLE = True
except ImportError:
    _TEXTUAL_AVAILABLE = False

try:  # a click on a toast as it closes crashed textual's text selection (its parent was already gone)
    from textual.widgets._toast import Toast
    Toast.ALLOW_SELECT = False
except ImportError:
    pass

try:  # optional: the embedded interactive shell tab
    import pyte
except ImportError:
    pyte = None

if pyte is not None:
    class _ScrollbackScreen(pyte.Screen):
        """pyte.HistoryScreen minus its paging, which hooks every attribute
        access (most of the shell's CPU time under heavy output). Lines that
        scroll off the top go to ``history.top``, as in HistoryScreen. Plus the
        alternate screen that full-screen programs (vim, less, htop) draw on."""

        def __init__(self, columns: int, lines: int, history: int = 5000):
            self.history = _Scrollback(collections.deque(maxlen=history))
            self.pushed = 0  # lines that went to the history so far (its length stops growing when it is full)
            self.main: tuple | None = None  # on the alternate screen: the normal one's (rows, cursor, lines)
            super().__init__(columns, lines)

        def reset(self) -> None:
            super().reset()
            self.history.top.clear()
            self.main = None

        def _push(self, *rows) -> None:
            if self.main is None:
                self.history.top.extend(rows)
                self.pushed += len(rows)

        def resize(self, lines: int | None = None, columns: int | None = None) -> None:
            """As terminals do: fewer lines drop the empty ones under the cursor, then the top ones into the
            history (pyte loses those); more lines bring them back, if the cursor is at the bottom."""
            lines = lines or self.lines
            up = (max(0, self.cursor.y + 1 - lines) if lines < self.lines
                  else 0 if self.main or self.cursor.y < self.lines - 1
                  else -min(lines - self.lines, len(self.history.top)))
            rows = [self.buffer[y] for y in range(self.lines)]
            self._push(*rows[:max(0, up)])
            rows = [self.history.top.pop() for _ in range(-up)][::-1] + rows[max(0, up):]
            self.buffer.clear()
            self.buffer.update(enumerate(rows[:lines]))
            self.cursor.y, self.lines, self.margins = max(0, self.cursor.y - up), lines, None
            super().resize(lines, columns)

        def set_mode(self, *modes, **kwargs) -> None:
            if kwargs.get("private") and {47, 1047, 1049} & {*modes} and self.main is None:
                self.main = dict(self.buffer), copy.copy(self.cursor), self.lines
                self.buffer.clear()
            super().set_mode(*modes, **kwargs)

        def reset_mode(self, *modes, **kwargs) -> None:
            if kwargs.get("private") and {47, 1047, 1049} & {*modes} and self.main is not None:
                (rows, self.cursor, was), now, self.main = self.main, self.lines, None
                self.buffer.clear()
                self.buffer.update(rows)
                self.lines, self.margins = was, None
                self.resize(now)  # (the pane may have changed size meanwhile)
            super().reset_mode(*modes, **kwargs)

        def erase_in_display(self, how: int = 0, *args, **kwargs) -> None:
            super().erase_in_display(how, *args, **kwargs)
            if how == 3:  # "clear scrollback"
                self.history.top.clear()

        def restore_cursor(self) -> None:
            super().restore_cursor()  # it would bring back the saved cursor's visibility too
            self.cursor.hidden = pyte.modes.DECTCEM not in self.mode

        def index(self) -> None:
            top, bottom = self.margins or pyte.screens.Margins(0, self.lines - 1)
            if self.cursor.y == bottom and not top:
                self._push(self.buffer[top])
            super().index()

    _Scrollback = collections.namedtuple("_Scrollback", "top")

    class _ShellStream(pyte.ByteStream):
        """The sequences that pyte does not know, which vim, tmux, mc and reset send: it would print the end of
        some, read others as colors, or raise and lose the output after them."""

        _UNKNOWN = re.compile(rb"\x1b(?:\[(?:[<=>][0-?]*[ -/]*|[0-?]*[ -/]+)[@-~]|[PX^_][^\x1b]*(?:\x1b\\|(?=\x1b[^\\])))")
        _UNFINISHED = re.compile(rb"\x1b(?:\[[0-?]*[ -/]*|[PX^_][^\x1b]*\x1b?)?\Z")
        _held = b""  # a sequence that the next output finishes

        def feed(self, data: bytes) -> None:
            data = self._UNKNOWN.sub(b"", self._held + data)
            cut = self._UNFINISHED.search(data)
            self._held = re.sub(rb"\A(\x1b[PX^_])[^\x1b]+", rb"\1", cut[0]) if cut else b""
            data = data[:cut.start()] if cut else data
            super().feed(data.replace(b"\x1b[s", b"\x1b7").replace(b"\x1b[u", b"\x1b8"))  # save and restore the cursor

        def _send_to_parser(self, data: str) -> bool | None:
            try:
                return self._parser.send(data)
            except Exception:  # a known sequence in a form that pyte does not take: only that one is lost
                self._initialize_parser()
                return True

try:
    _DDGR_AVAILABLE = find_spec("ddgr") is not None
except (ImportError, ValueError):
    _DDGR_AVAILABLE = False

DEFAULT_MAX_PROMPT_LEN = 100000
# Browser-like User-Agent for API calls and for curl/wget run by the agent, so
# Cloudflare-fronted endpoints do not block the requests as bot traffic.
USER_AGENT = "Mozilla/5.0 (compatible; OpenAI-Client/1.0)"
_SUMMARY_MARKER = "\n\n[Prior conversation summary]\n"
_CONTINUE_PROMPT = "Continue with the current task."
_RECAP = "[HANDOFF RECAP]"  # starts the message a fresh conversation goes on from (see _compress_eocc)
_CONTINUATION_PREFIX = "Continue working on the task. You previously responded without using any tools."
_VALID_ROLES = ("system", "user", "assistant", "tool", "developer", "function")
# Agent commands run on a PTY nobody reads interactively: a pager (git log,
# man, systemctl) would wait for a keypress until the command times out.
_COMMAND_ENV = {"PAGER": "cat", "GIT_PAGER": "cat", "MANPAGER": "cat",
                "SYSTEMD_PAGER": "", "HTTP_USER_AGENT": USER_AGENT}
_SHELL_PRELUDE = ('curl() { command curl -A "$HTTP_USER_AGENT" "$@"; }; '
                  'wget() { command wget --user-agent="$HTTP_USER_AGENT" "$@"; }; ')
# The tool is execute_bash: /bin/sh is often dash, without [[ ]], arrays or pipefail.
_POSIX_SHELL = "" if _IS_WINDOWS else (shutil.which("bash") or "/bin/sh")
# --sandbox-allow-ports / --sandbox-disable-network (set by enable_sandbox): called in every command's
# child before exec, it adds the Landlock layer that limits TCP connections to the allowed ports. Its
# ruleset fd is close-on-exec, so a command cannot add rules to it for the next ones.
_confine_command = None
_SHELL_NAME = "PowerShell" if _IS_WINDOWS else os.path.basename(_POSIX_SHELL)
# Records the shell's final directory, so a `cd` carries over to the next command.
_CWD_TRAP = "trap 'pwd >| \"$AIC_CWD_FILE\"' EXIT; "
_PS_CWD = ("\nif ($env:AIC_CWD_FILE) { try { [IO.File]::WriteAllText($env:AIC_CWD_FILE, "
           "(Get-Location).ProviderPath) } catch {} }")

# Windows: PowerShell must speak UTF-8 on the redirected pipe (it would use the
# OEM code page otherwise), child Pythons too, and the exit code of the last
# native command must propagate like it did under cmd /c.
_PS_UTF8_PREFIX = (
    "try { [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false) } catch {}\n"
    "try { $OutputEncoding = [Text.UTF8Encoding]::new($false) } catch {}\n"
    "$env:PYTHONIOENCODING = 'utf-8'\n"
    "$env:PYTHONUTF8 = '1'\n"
)
_PS_UTF8_SUFFIX = "\nif ($LASTEXITCODE -ne $null) { exit $LASTEXITCODE }\n"


def _powershell_argv(command: str, track_cwd: bool = False) -> list:
    """powershell.exe argv for a command; -EncodedCommand passes it verbatim."""
    script = _PS_UTF8_PREFIX + command + (_PS_CWD if track_cwd else "") + _PS_UTF8_SUFFIX
    encoded = base64.b64encode(script.encode("utf-16-le")).decode("ascii")
    return ["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded]


OpenAI = None  # the API client class (tests put a stub here); None: openai.OpenAI, see _openai


def _openai():
    """The openai SDK, imported on demand: it takes about a second to import, so
    the TUI opens without it (and imports it in the background once it is up)."""
    import openai
    return openai


def _client(**kwargs):
    return (OpenAI or _openai().OpenAI)(default_headers={"User-Agent": USER_AGENT}, max_retries=0, **kwargs)


def _check_openai_version() -> None:
    """Exit with a clear message when the installed openai SDK is older than 2.0
    (read from its metadata: importing it would slow down every start)."""
    from importlib.metadata import PackageNotFoundError, version
    try:
        installed = version("openai")
        major = int(installed.split(".")[0])
    except (PackageNotFoundError, ValueError):
        return
    if major < 2:
        sys.exit(f"ERROR: Temple Agent requires openai>=2.0.0 but found {installed}. "
                 "Upgrade with: pip install --upgrade 'openai>=2.0.0'")


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ[name])
    except (KeyError, ValueError):
        return default


# Sampling settings (--temperature ..., /settings in the TUI): name -> type. None leaves one to the
# server. The ones OpenAI lacks go in extra_body, under every name the local servers use for them.
_SAMPLING = {"temperature": float, "top_p": float, "top_k": int, "min_p": float, "presence_penalty": float,
             "frequency_penalty": float, "repetition_penalty": float, "seed": int}
_SAMPLING_EXTRA = {"top_k": ("top_k",), "min_p": ("min_p",),
                   "repetition_penalty": ("repetition_penalty", "repeat_penalty")}  # vLLM/SGLang, llama.cpp


def _sampling_value(kind: type, raw: str) -> int | float | None:
    """A sampling setting typed by the user: "" or "default" leaves it to the server."""
    raw = raw.strip()
    return None if raw.lower() in ("", "default", "none") else kind(raw)


def _seconds(raw: str) -> float:
    """--time-limit: a number of seconds, 0 for none (not negative, inf or nan)."""
    try:
        value = float(raw)
    except ValueError:
        value = -1.0
    if not 0 <= value < float("inf"):  # (nan fails the comparison too)
        raise argparse.ArgumentTypeError(f"a number of seconds, 0 for no limit: {raw!r}")
    return value


def _at_least(low: int):
    """An option's type: a whole number, *low* or more."""
    def parse(raw: str) -> int:
        with contextlib.suppress(ValueError):
            if int(raw) >= low:
                return int(raw)
        raise argparse.ArgumentTypeError(f"a whole number, {low} or more: {raw!r}")
    return parse


def _fraction(raw: str) -> float:
    """--compress-target: above 0 and below 1."""
    with contextlib.suppress(ValueError):
        if 0 < float(raw) < 1:
            return float(raw)
    raise argparse.ArgumentTypeError(f"a number between 0 and 1: {raw!r}")


def _setting_text(value: Any) -> str:
    """A setting as typed back: 0.95, 20, "" for none."""
    return "" if value is None else f"{value:g}" if isinstance(value, float) else str(value)


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    return default if raw is None else raw.strip().lower() in ("1", "true", "yes", "on", "y")


class colors:
    """ANSI codes used by ConsoleSink."""
    RED, GREEN, YELLOW, BLUE, CYAN = "\033[91m", "\033[92m", "\033[93m", "\033[94m", "\033[96m"
    BOLD, DIM, END = "\033[1m", "\033[2m", "\033[0m"


# CSI (incl. private "?" modes), OSC (BEL or ST terminated), DCS/PM/APC strings
# and two-byte escapes.
_ANSI_RE = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)"
                      r"|[PX^_][^\x1b]*\x1b\\|[ -/]*[0-~])")
# An escape sequence cut off at the end of a chunk (completed by the next one).
_ESC_TAIL_RE = re.compile(r"\x1b(?:\[[0-?]*[ -/]*|\][^\x07\x1b]*|[ -/]*)?\Z")
_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_ERASE_RE = re.compile(r"\x1b\[(?:0?[JK]|(2)K)")  # erase to the end of the line (or screen), or the whole line


def _strip_ansi(text: str) -> str:
    """Remove ANSI escape sequences from text ("cursor to column 1" becomes the \\r it amounts to)."""
    return _ANSI_RE.sub(lambda m: "\r" if m[0][-1] == "G" and m[0][2:-1] in ("", "0", "1") else "", text)


def _redrawn(line: str) -> str:
    """*line* as a terminal shows it: text after a \\r or \\b overwrites what is there, a \\0 erases what follows."""
    out, pos = "", 0
    for part in re.split("([\r\b\0])", line):
        if part == "\0":
            out = out[:pos]
        elif part in ("\r", "\b"):
            pos = max(0, pos - 1) if part == "\b" else 0
        else:
            out, pos = out[:pos] + part + out[pos + len(part):], pos + len(part)
    return out


def _clean_command_output(text: str) -> str:
    """Make raw PTY output model-friendly: no escape codes, progress-bar
    rewrites (and man pages' overstrikes) collapsed to their final state, no stray control characters."""
    text = _ERASE_RE.sub(lambda m: "\r\0" if m[1] else "\0", text.replace("\0", ""))
    text = _strip_ansi(text).replace("\r\n", "\n")
    if re.search("[\r\b\0]", text):
        text = "\n".join(map(_redrawn, text.split("\n")))
    return _CTRL_RE.sub("", text)


def _content_text(content) -> str:
    """Message content as text; list-of-parts content is flattened, other shapes give ''."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(p if isinstance(p, str) else p.get("text", "") for p in content
                         if isinstance(p, str) or (isinstance(p, dict) and isinstance(p.get("text"), str)))
    return ""


_IMAGE_EXTS = (".png", ".jpg", ".jpeg", ".gif", ".webp")
_IMAGE_MAX_BYTES = 8 << 20  # base64 adds a third; APIs take up to ~20 MB
_IMAGE_TOKENS = 1000  # per image, for the estimate (servers count ~250-1600 by its size)
_IMAGES_NOTE = "[Images from read_file] "  # the user message carrying a turn's images, after its tool results


def _image_mime(path: str) -> str | None:
    """The MIME type of an image file a vision model can be shown (by its first bytes), else None."""
    try:
        with open(path, "rb") as f:
            head = f.read(12)
    except OSError:
        return None
    return ("image/png" if head.startswith(b"\x89PNG\r\n\x1a\n") else "image/jpeg" if head.startswith(b"\xff\xd8\xff")
            else "image/gif" if head[:6] in (b"GIF87a", b"GIF89a")
            else "image/webp" if head[:4] == b"RIFF" and head[8:12] == b"WEBP" else None)


def _image_part(path: str, mime: str) -> dict:
    with open(path, "rb") as f:
        return {"type": "image_url", "image_url": {"url": f"data:{mime};base64,{base64.b64encode(f.read()).decode()}"}}


def _image_count(msg) -> int:
    content = msg.get("content") if isinstance(msg, dict) else None
    return sum(isinstance(p, dict) and p.get("type") == "image_url" for p in content) if isinstance(content, list) else 0


def _drop_images(msg: dict, why: str) -> None:
    """Replace *msg*'s images by a note, in place (an endpoint without vision, or compression)."""
    n = _image_count(msg)
    if n:
        msg["content"] = f"{_content_text(msg['content'])}\n[{_count(n, 'image')} removed: {why}]".lstrip()


def _prompt_images(text: str, cwd: str) -> list[str]:
    """The image files a prompt names (at most 8), as terminals paste a dropped file: a plain path,
    one in quotes, with backslash-escaped spaces, or a file:// URL."""
    found = []
    for m in re.finditer(r"'([^'\n]+)'|\"([^\"\n]+)\"|((?:\\ |[^\s'\"])+)", text):
        word = next(g for g in m.groups() if g).replace("\\ ", " ").rstrip(".,;:!?)")
        word = unquote(word[7:]) if word.startswith("file://") else word
        path = os.path.abspath(os.path.join(cwd, os.path.expanduser(word)))
        if word.lower().endswith(_IMAGE_EXTS) and path not in found and os.path.isfile(path) and _image_mime(path):
            found.append(path)
    return found[:8]


_SKILL_DIRS = (".agents/skills", ".claude/skills")  # of the project, then of the home directory


def _front_matter(path: str) -> dict[str, str]:
    """A SKILL.md's YAML front matter, simply: `key: value` lines, indented lines continuing the value."""
    try:
        with open(path, encoding="utf-8-sig", errors="replace") as f:  # (Windows editors may start it with a BOM)
            m = re.match(r"---[ \t]*\r?\n(.*?)\r?\n---", f.read(16384), re.S)
    except OSError:
        return {}
    meta: dict[str, str] = {}
    key = None
    for line in m.group(1).splitlines() if m else []:
        if key and line[:1] in (" ", "\t"):
            meta[key] = f"{meta[key]} {line.strip()}".strip()
        elif ":" in line and not line.startswith("#"):
            key, _, value = (s.strip() for s in line.partition(":"))
            meta[key] = "" if value in (">", "|", ">-", "|-", ">+", "|+") else re.sub(r"""^(["'])(.*)\1$""", r"\2", value)
    return meta


def find_skills(cwd: str) -> dict[str, tuple[str, str]]:
    """Agent Skills: folders with a SKILL.md whose front matter has a name and a description, in
    .agents/skills and .claude/skills of *cwd*, then of the home directory (a project's skill hides a
    user's of the same name). name -> (description, SKILL.md path)."""
    skills: dict[str, tuple[str, str]] = {}
    for base in dict.fromkeys((cwd, os.path.expanduser("~"))):
        for sub in _SKILL_DIRS:
            for path in sorted(glob.glob(os.path.join(base, sub, "*", "SKILL.md"))):
                meta = _front_matter(path)
                name = meta.get("name") or os.path.basename(os.path.dirname(path))
                if name not in skills and meta.get("description"):
                    skills[name] = (" ".join(meta["description"].split()), path)
    return skills


def _call_args(tool_call) -> dict | None:
    """A tool call's arguments as a dict (sent as JSON text, or already parsed); None when they are not one."""
    args = ((tool_call.get("function") or {}) if isinstance(tool_call, dict) else {}).get("arguments")
    if not isinstance(args, dict):
        try:
            args = json.loads(args or "{}")
        except (json.JSONDecodeError, TypeError):
            return None
    return args if isinstance(args, dict) else None


def _is_continuation(msg) -> bool:
    return (isinstance(msg, dict) and msg.get("role") == "user"
            and isinstance(msg.get("content"), str) and msg["content"].startswith(_CONTINUATION_PREFIX))


def _tool(name: str, description: str, required: list[str], /, **props) -> dict:
    """An OpenAI function-tool schema."""
    return {"type": "function", "function": {"name": name, "description": description, "parameters": {
        "type": "object", "properties": props, "required": required}}}


def _marker_patterns(marker: str) -> tuple[str, str]:
    """Where a completion *marker* (optionally <promise>-wrapped) counts: on a line of
    its own, or at the end of the message."""
    tag = rf"(?:<promise>\s*)?{re.escape(marker)}(?:\s*</promise>)?"
    return rf"(?m)^[^\w\n]*{tag}[^\w\n]*$", rf"(?<!\w){tag}\W*\Z"


def _has_marker(text: str, marker: str) -> bool:
    """True when *marker* stands on a line of its own or ends the message, so merely
    mentioning it ("I will emit X once the tests pass") does not count."""
    return any(re.search(pattern, text) for pattern in _marker_patterns(marker))


def _strip_markers(text: str, markers) -> str:
    """*text* without the completion markers that end it or stand on their own lines (see _has_marker)."""
    for marker in markers:
        for pattern in _marker_patterns(marker):
            text = re.sub(pattern, "", text)
    return text.strip()


def _unfence(text: str) -> str:
    """*text* without a code fence around all of it (```json ... ```)."""
    match = re.fullmatch(r"\s*```[\w-]*[ \t]*\n(.*?)\n?```\s*", text, re.S)
    return match.group(1).strip() if match else text.strip()


def _minutes(seconds: float | None) -> str:
    """A duration for the model, in whole minutes (seconds under 2 minutes)."""
    seconds = max(0.0, float(seconds or 0))
    return f"{int(seconds)} seconds" if seconds < 120 else f"{round(seconds / 60)} minutes"


# Commands that only read, run without asking (unless --confirm-reads); extend
# the list with $AIC_READ_ONLY_COMMANDS. Options that write or run something are denied.
_READ_ONLY_COMMANDS = frozenset(
    "ls cat head tail wc grep egrep fgrep rg find pwd cd echo printf stat du df which type tree diff cmp sort "
    "uniq cut tr nl column jq basename dirname realpath readlink whoami id uname ps od hexdump "
    "strings md5sum sha1sum sha256sum sha512sum cksum test [ true false git file comm paste tac rev fold seq sleep "
    "nproc free uptime lscpu lsblk date sed awk command".split()
    + os.environ.get("AIC_READ_ONLY_COMMANDS", "").split())
_READ_ONLY_DENY = {"find": ("-exec", "-ok", "-delete", "-fprint", "-fls"),
                   "sort": ("-o", "--output", "--compress-program"),
                   "rg": ("--pre", "--hostname-bin"), "tree": ("-o", "--output", "-R"), "file": ("-C", "--compile"),
                   "git": ("--output", "-O", "--open-files-in-pager", "--ext-diff")}
_GIT_READ_ONLY = frozenset("status diff log show blame ls-files grep rev-parse describe shortlog branch".split())
_GIT_BRANCH_LIST = frozenset("-a -r -v -vv --all --list --show-current".split())
# These are read-only with such arguments alone (a \0 after each): the date printed; command -v; sed printing
# lines (-n '10,20p', '/^def/p', '$p') and nothing else; awk without system(), pipes, @load or a > that may write
# (before the first { it compares); printf and test without -v: it sets a variable (PATH!) or runs a subscript's $(..)
_SED_LINE = r"(?:\d+|\$|/(?:[^/\\\[\n\0]|\\[^\n\0])*/I?)"
_READ_ONLY_ARGS = {"date": r"((\+[^\0]*|-[uR]|-I\w*|--utc)\0)*", "command": r"-[vV]\0([^\0]*\0)*",
                   "sed": rf"(-[nEr]+\0)*({_SED_LINE}(,[+~]?{_SED_LINE})?!?[p=][; ]*)+\0([^-\0][^\0]*\0)*",
                   "awk": r"(-F\0?[^\0]+\0|-v\0?\w+=[^\0]*\0)*(?!-|[^\0]*(system|getline))"
                          r"[^\0|@{]*(\{([^\0|@>]|>=)*)?\0([^-\0][^\0]*\0)*",
                   "printf": r"(?!-v)([^\0]*\0)*", **dict.fromkeys(("test", "["), r"((?!-v\0)[^\0]*\0)*")}


def _read_only_words(words: list[str]) -> bool:
    name, args = words[0], words[1:]
    if name not in _READ_ONLY_COMMANDS:  # so are ./ls and VAR=x ls
        return False
    if name == "git" and not (args and args[0] in _GIT_READ_ONLY
                              and (args[0] != "branch" or set(args[1:]) <= _GIT_BRANCH_LIST)):
        return False
    if name == "uniq" and ("--" in args or sum(a == "-" or a[:1] != "-" for a in args) > 1):  # uniq IN OUT writes OUT
        return False
    if name in _READ_ONLY_ARGS and not re.fullmatch(_READ_ONLY_ARGS[name], "".join(a + "\0" for a in args)):
        return False
    deny = _READ_ONLY_DENY.get(name, ())
    short = "".join(d[1] for d in deny if len(d) == 2)  # -o also hides in -no
    return not any(  # (long options may be abbreviated: --out=FILE)
        len(a) > 2 and any(d.startswith(a.partition("=")[0]) for d in deny) if a.startswith("--")
        else a.startswith(deny) or (short and re.match(rf"-[^-]*[{short}]", a)) for a in args)


# The pieces of a word the shell takes as it stands: quoted text, an escaped character, $? (a number), plain ones.
# What it would expand is none of them ($x, `..`, $'..', {a,b}: `find . {-delete,}` runs find . -delete); a * or ?
# is one, where _glob_only_reads.
_SHELL_PIECE = r"""'[^']*'|"(?:[^"\\$`]|\\.|\$\?|\$(?=["| )]))*"|\\.|\$\?|[^\s\\'"`${\[;&|()<>\x00-\x1f]"""
# A command's tokens: nothing to run (blanks, joined lines, comments, output to /dev/null or 2>&1), operators, words
_SHELL_TOKEN = re.compile(rf"""(?P<skip>(?:[ \t]|\\\n)+|\#[^\n]*|\d?>&\d(?![^ \t\n;&|])
                               |[\d&]?>[ \t]*/dev/null(?![^ \t\n;&|]))
                               |(?P<op>\|\|?|&&|;|\n)|(?P<word>\[(?=[ \t])|(?:{_SHELL_PIECE})+)""", re.S | re.X)


def _shell_word(word: str) -> str:
    """What a command gets for *word*: its quotes and escapes resolved."""
    def resolve(m) -> str:
        piece = m[0]
        if piece[0] == '"':
            return re.sub(r'\\([\\"$`\n])|\$\?', lambda e: (e[1] or "0").strip("\n"), piece[1:-1])
        return (piece[1:-1] if piece[0] == "'" else piece[1:].strip("\n") if piece[0] == "\\"
                else "0" if piece == "$?" else piece)
    return re.sub(_SHELL_PIECE, resolve, word, flags=re.S)


def _glob_only_reads(name: str, word: str) -> bool:
    """Whether command *name* only reads with whatever files match *word*, an argument with an unquoted * or ?
    (their names replace it): with options that write, none may be an option (a file called -delete)."""
    if name in _FETCH_FLAGS:
        return word.startswith(("http://", "https://"))
    return name in _READ_ONLY_COMMANDS and name != "uniq" and name not in _READ_ONLY_ARGS and (
        name not in _READ_ONLY_DENY or bool(re.match(r"[^-*?]|--[\w-]+=", word)))


def _pipelines(command: str) -> list[list[list[str]]] | None:
    """*command*'s pipelines (those of its lists: ;, &&, ||), each a list of its commands' words, when the
    shell would run nothing else: no expansion (but see _SHELL_PIECE), no redirection other than to /dev/null
    (or 2>&1), no background job, no subshell. None when it cannot tell."""
    if _IS_WINDOWS:  # PowerShell: \ is no escape, and curly quotes are quotes
        command = command.replace("\\", "/") if command.isascii() else "$"
    pipelines, pipeline, words, last = [], [], [], None  # last: the token before
    for m in _SHELL_TOKEN.finditer(command + "\n"):
        if m.start() != (last.end() if last else 0) or m["word"] and last and last["word"]:
            return None  # (something that is no token before it; a [ inside a word)
        last = m
        if m["word"]:
            words.append(_shell_word(m["word"]))
            glob = {"*", "?"} & set(re.findall(_SHELL_PIECE, m["word"], re.S))
            if glob and not _glob_only_reads(words[0], words[-1]):
                return None
        elif m["op"] and (words or m["op"] != "\n"):  # (a line may end after an operator)
            if not words:
                return None
            pipeline.append(words)
            words = []
            if m["op"] != "|":
                pipelines.append(pipeline)
                pipeline = []
    return pipelines if last and last["op"] and last.end() > len(command) and pipelines and not pipeline else None


def _is_read_only(command: str) -> bool:
    """True when every command of *command*'s pipelines and lists only reads (see _pipelines). Anything it
    cannot tell is not read-only."""
    pipelines = _pipelines(command)
    return pipelines is not None and all(_read_only_words(words) for pipeline in pipelines for words in pipeline)


# Web reads to stdout plan mode allows: (flags alone, flags taking a value); wget's -O only as "-". ddgr's
# exclude -j and --url-handler, which open a result with a program.
_FETCH_FLAGS = {"curl": (r"-[sSLfIik]+|--(silent|show-error|location|fail|compressed|head|include|insecure)",
                         r"-m|--max-time|--connect-timeout|-A|--user-agent"),
                "wget": (r"-q|-qO-|-O-|--quiet|-nv|--no-verbose",
                         r"-q?O|--output-document|-T|--timeout|-t|--tries|-U|--user-agent"),
                "w3m": (r"-dump", r"-cols|-T"),
                "ddgr": (r"--json|-x|--expand|-C|--nocolor|--np|--noprompt|--unsafe|--noua",
                         r"-n|--num|-r|--reg|-t|--time|-w|--site")}


def _web_words(words: list[str], piped: bool = False) -> bool:
    """One command that only reads the web, to stdout: a ddgr search, or one http(s) page fetched with
    _FETCH_FLAGS; *piped* (fed by a |): w3m -dump turning the page it is given into text."""
    name, args = os.path.basename(words[0]), words[1:]
    if name.startswith("python") and args[:2] == ["-m", "ddgr"]:
        name, args = "ddgr", args[2:]
    if name not in _FETCH_FLAGS:
        return False
    (single, valued), to_stdout, rest, i = _FETCH_FLAGS[name], name != "wget", [], 0
    while i < len(args):
        a = args[i]
        if not a.startswith("-") or a == "-":
            rest.append(a)
        elif re.fullmatch(single, a):
            to_stdout |= a.endswith("O-")
        else:  # a flag and its value: -X V, --xx V, --xx=V or -XV
            flag, value = (a.split("=", 1) if a.startswith("--") and "=" in a
                           else (a, None) if a.startswith("--") or re.fullmatch(valued, a) else (a[:2], a[2:]))
            if value is None and i + 1 < len(args):
                i += 1
                value = args[i]
            output = flag in ("-O", "-qO", "--output-document")  # (wget's file to write)
            if not re.fullmatch(valued, flag) or value is None or output and value != "-":
                return False
            to_stdout |= output
        i += 1
    if piped:
        return name == "w3m" and not rest and "-dump" in args
    if name == "ddgr":
        return bool(rest)
    return (to_stdout and len(rest) == 1 and rest[0].startswith(("http://", "https://"))
            and (name != "w3m" or "-dump" in args))


def _is_web_read(command: str) -> bool:
    """Web searches and page fetches (see _web_words), alone or piped into read-only commands and w3m
    (| w3m -dump -T text/html | head), in lists with read-only commands (cd DIR && ...; ... || true): plan
    mode and read-only subagents may run them, with approval as usual."""
    pipelines, fetches = _pipelines(command) or [], 0
    for first, *rest in pipelines:
        web = _web_words(first)
        if not (web or _read_only_words(first)) or not all(
                _read_only_words(words) or web and _web_words(words, piped=True) for words in rest):
            return False
        fetches += web
    return fetches > 0

# Process exit status per run()/run_loop() outcome (--nogui).
_EXIT_CODES = {"complete": 0, "loop_complete": 0, "plan": 0, "error": 1, "max_steps": 2, "time_limit": 2,
               "max_iterations": 2, "stopped": 130}
# What runs without approval, for the model when nobody can approve (see _approval_note)
_READ_ONLY_HINT = ("Read-only means reading, listing and searching files (cat, head, tail, grep, rg, find, ls, wc, "
                   "diff, jq, git log/show/diff/grep, and pipelines of them) with no $ or backticks, no {a,b}, "
                   "patterns in quotes (find -name '*.py'), no redirection to a file other than /dev/null and no "
                   "background job. sed and awk are only to print lines: sed -n '10,20p' FILE, awk 'NR>=10 && "
                   "NR<=20' FILE (or read part of a file, a long output's saved file too, with read_file, head, "
                   "tail or grep).")


def _diff_stat(diff: list[str]) -> tuple[int, int]:
    """(added, removed) lines of a unified diff, past its two header lines."""
    return sum(ln.startswith("+") for ln in diff[2:]), sum(ln.startswith("-") for ln in diff[2:])


def _is_empty_assistant(msg) -> bool:
    return (msg.get("role") == "assistant" and not msg.get("tool_calls")
            and not _content_text(msg.get("content")).strip())


def _shell_code(code: int) -> int:
    return 128 - code if code < 0 else code  # killed by signal N -> 128+N, like a shell


def _exit_code(status: int) -> int:
    return _shell_code(os.waitstatus_to_exitcode(status))


def _safe_cwd() -> str:
    try:
        return os.getcwd()
    except OSError:
        return ""


def _describe_error(exc: Exception) -> str:
    status = getattr(exc, "status_code", None)
    text = str(exc) or type(exc).__name__
    return f"HTTP {status}: {text}" if status else text


def _is_retryable(exc: Exception) -> bool:
    """Transient failures worth retrying (network, rate limit, server errors)."""
    openai = _openai()
    if isinstance(exc, openai.APIStatusError):
        return exc.status_code in (408, 409, 425, 429) or exc.status_code >= 500
    if isinstance(exc, (openai.APIConnectionError, openai.APIError, ConnectionError, TimeoutError)):
        return True
    return type(exc).__module__.startswith(("httpx", "httpcore"))  # (httpx2 with openai 3)


def _retry_after(exc: Exception) -> float:
    """The seconds a busy endpoint asks to wait (its Retry-After header, at most 5 minutes), or 0."""
    try:
        return min(300.0, float(exc.response.headers["retry-after"]))
    except (AttributeError, KeyError, TypeError, ValueError):
        return 0.0


def _is_param_rejection(exc: Exception) -> bool:
    """A 4xx complaining about the optional stream_options/extra_body extensions."""
    if getattr(exc, "status_code", 400) not in (400, 422):
        return False
    text = str(exc).lower()
    return any(k in text for k in ("stream_options", "extra_body", "chat_template_kwargs",
                                   "enable_thinking", "unrecognized", "unexpected keyword",
                                   "extra fields", "extra inputs"))


_EFFORTS = ("minimal", "low", "medium", "high", "xhigh", "max")  # reasoning efforts, ascending


def _offered_effort(refused: str, exc: Exception, known_bad) -> str:
    """The effort nearest to *refused* that an endpoint names in its refusal, the lower of two equally near
    ones, or "" ("Unexpected reasoning effort high. Supported types are xhigh (default), medium, and low.")."""
    at = _EFFORTS.index(refused) if refused in _EFFORTS else _EFFORTS.index("medium")
    offered = [e for e in _EFFORTS if e != refused and e not in known_bad
               and re.search(rf"\b{e}\b", str(exc), re.I)]
    return min(offered, key=lambda e: (abs(_EFFORTS.index(e) - at), _EFFORTS.index(e)), default="")


def _is_context_overflow(exc: Exception) -> bool:
    if getattr(exc, "status_code", 400) not in (400, 413, 422):
        return False
    text = str(exc).lower()
    return any(k in text for k in ("context length", "context_length", "maximum context",
                                   "context window", "too many tokens", "prompt is too long",
                                   "exceed context", "exceeds the context", "context size", "reduce the length"))


# The context window each (api base, model) is served with, as its endpoint says (None: it does not say)
_CONTEXT_WINDOWS: dict[tuple[str, str], int | None] = {}
_CONTEXT_KEYS = ("max_model_len", "context_length", "max_context_length", "context_window")  # vLLM/SGLang, others


def _served_context_window(client, api_base: str, api_key: str, model: str) -> int | None:
    """The context window *model* is served with, asked once per endpoint and model: its GET /models entry
    (vLLM, SGLang: max_model_len; OpenRouter and others: context_length), or llama.cpp's GET /props (its
    model list gives only the training context). None when the endpoint does not say."""
    key = (api_base, model)
    if key not in _CONTEXT_WINDOWS:
        try:
            entries = [m.to_dict() for m in client.with_options(timeout=10).models.list()]
        except Exception as exc:  # no answer: asked again at the next request; no model list: not again
            if getattr(exc, "status_code", None) is None:
                return None
            entries = []
        entry = next((e for e in entries if e.get("id") == model), entries[0] if len(entries) == 1 else {})
        windows = [entry.get(k) for k in _CONTEXT_KEYS]
        if isinstance(entry.get("meta"), dict) and "n_ctx_train" in entry["meta"]:  # llama.cpp
            windows.append(_llama_cpp_n_ctx(api_base, api_key))
        _CONTEXT_WINDOWS[key] = next((w for w in windows if type(w) is int and w > 0), None)
    return _CONTEXT_WINDOWS[key]


def _llama_cpp_n_ctx(api_base: str, api_key: str):
    """llama.cpp's context per slot (GET /props at the server's root), or None."""
    import urllib.request
    try:
        request = urllib.request.Request(re.sub(r"/v1/?$", "", api_base) + "/props",
                                         headers={"Authorization": f"Bearer {api_key}", "User-Agent": USER_AGENT})
        with urllib.request.urlopen(request, timeout=10) as response:
            return (json.load(response).get("default_generation_settings") or {}).get("n_ctx")
    except Exception:
        return None


# --- Clipboard ---------------------------------------------------------------
# The TUI copies through OSC 52 (Textual) and an in-app clipboard. Terminals
# without OSC 52 (VTE: GNOME Terminal, Tilix...) need the desktop clipboard set
# directly: clipboard tools when installed, otherwise X11 through libX11.

def _clipboard_commands(read: bool) -> list[list[str]]:
    cmds = []
    if os.environ.get("WAYLAND_DISPLAY"):
        cmds.append(["wl-paste", "--no-newline"] if read else ["wl-copy"])
    if os.environ.get("DISPLAY"):
        cmds.append(["xclip", "-selection", "clipboard", "-o"] if read else ["xclip", "-selection", "clipboard"])
        cmds.append(["xsel", "--clipboard", "--output"] if read else ["xsel", "--clipboard", "--input"])
    if sys.platform == "darwin":
        cmds.append(["pbpaste"] if read else ["pbcopy"])
    if _IS_WINDOWS or os.environ.get("WSL_DISTRO_NAME"):
        cmds.append(["powershell.exe", "-NoProfile", "-Command", "Get-Clipboard"] if read else ["clip.exe"])
    return [c for c in cmds if shutil.which(c[0])]


def _x11_clipboard(data: bytes | None = None, selections: tuple = ("CLIPBOARD", "PRIMARY"),
                   timeout: float = 2.0) -> str | None:
    """The X11 clipboard through libX11 (Xwayland bridges it on Wayland desktops).

    Without *data*: return the text of the first selection, or None. With
    *data*: own the selections, write "1" to stdout, then answer paste requests
    until other programs have taken every selection over (blocking, like xclip).
    It always runs in a helper interpreter (see _x11_helper): Xlib may exit()
    on fatal errors, and the owner must outlive the app, so it is self-contained.
    """
    import ctypes
    import ctypes.util
    import os
    import select
    import sys
    import time
    library = ctypes.util.find_library("X11")
    if not library or not os.environ.get("DISPLAY"):
        return None
    x, ul, vp, cint = ctypes.CDLL(library), ctypes.c_ulong, ctypes.c_void_p, ctypes.c_int
    for name, restype, argtypes in (
            ("XOpenDisplay", vp, [ctypes.c_char_p]), ("XDefaultRootWindow", ul, [vp]),
            ("XCreateSimpleWindow", ul, [vp, ul, cint, cint, ctypes.c_uint, ctypes.c_uint, ctypes.c_uint, ul, ul]),
            ("XInternAtom", ul, [vp, ctypes.c_char_p, cint]), ("XSetSelectionOwner", cint, [vp, ul, ul, ul]),
            ("XGetSelectionOwner", ul, [vp, ul]), ("XConvertSelection", cint, [vp, ul, ul, ul, ul, ul]),
            ("XChangeProperty", cint, [vp, ul, ul, ul, cint, cint, vp, cint]),
            ("XSendEvent", cint, [vp, ul, cint, ctypes.c_long, vp]), ("XNextEvent", cint, [vp, vp]),
            ("XPending", cint, [vp]), ("XConnectionNumber", cint, [vp]), ("XFlush", cint, [vp]),
            ("XFree", cint, [vp]),
            ("XGetWindowProperty", cint, [vp, ul, ul, ctypes.c_long, ctypes.c_long, cint, ul, ctypes.POINTER(ul),
                                          ctypes.POINTER(cint), ctypes.POINTER(ul), ctypes.POINTER(ul),
                                          ctypes.POINTER(vp)])):
        getattr(x, name).restype, getattr(x, name).argtypes = restype, argtypes
    ignore_errors = ctypes.CFUNCTYPE(cint, vp, vp)(lambda display, error: 0)  # e.g. a requestor vanished
    x.XSetErrorHandler(ignore_errors)
    display = x.XOpenDisplay(None)
    if not display:
        return None
    window = x.XCreateSimpleWindow(display, x.XDefaultRootWindow(display), 0, 0, 1, 1, 0, 0, 0)

    def atom(name):
        return x.XInternAtom(display, name.encode(), 0)
    utf8, targets, wanted = atom("UTF8_STRING"), atom("TARGETS"), [atom(name) for name in selections]
    event = (ul * 24)()  # an XEvent: past type/serial/send_event/display, the fields are longs
    if data is None:  # read
        prop = atom("AIC_CLIPBOARD")
        x.XConvertSelection(display, wanted[0], utf8, prop, window, 0)
        x.XFlush(display)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if not x.XPending(display):
                select.select([x.XConnectionNumber(display)], [], [], max(0.0, deadline - time.monotonic()))
                continue
            x.XNextEvent(display, event)
            if ctypes.c_int.from_buffer(event).value != 31:  # SelectionNotify
                continue
            if not event[7]:  # no owner, or it cannot provide text
                return None
            kind, fmt, count, rest, buf = ul(), cint(), ul(), ul(), vp()
            x.XGetWindowProperty(display, window, prop, 0, 1 << 24, 1, 0, ctypes.byref(kind), ctypes.byref(fmt),
                                 ctypes.byref(count), ctypes.byref(rest), ctypes.byref(buf))
            try:  # an INCR (chunked) transfer of a huge clipboard is not supported
                if fmt.value != 8 or not buf.value or kind.value == atom("INCR"):
                    return None
                return ctypes.string_at(buf.value, count.value).decode("utf-8", "replace")
            finally:
                if buf.value:
                    x.XFree(buf)
        return None
    owned = set()
    for selection in wanted:
        x.XSetSelectionOwner(display, selection, window, 0)
        if x.XGetSelectionOwner(display, selection) == window:
            owned.add(selection)
    sys.stdout.write("1" if owned else "0")
    sys.stdout.flush()
    latin1 = data.decode("utf-8", "replace").encode("latin-1", "replace")
    formats = {atom("STRING"): (31, latin1), atom("TEXT"): (utf8, data), utf8: (utf8, data),
               atom("text/plain"): (utf8, data), atom("text/plain;charset=utf-8"): (utf8, data)}
    offered = (ul * (len(formats) + 1))(targets, *formats)
    while owned:
        x.XNextEvent(display, event)
        kind = ctypes.c_int.from_buffer(event).value
        if kind == 29:  # SelectionClear: another program owns this selection now
            owned.discard(event[5])
        elif kind == 30:  # SelectionRequest: owner, requestor, selection, target, property, time
            requestor, selection, target, prop, when = event[5], event[6], event[7], event[8] or event[7], event[9]
            if target == targets:
                x.XChangeProperty(display, requestor, prop, 4, 32, 0, offered, len(offered))  # XA_ATOM list
            elif target in formats:
                kind_atom, payload = formats[target]
                x.XChangeProperty(display, requestor, prop, kind_atom, 8, 0, payload, len(payload))
            else:
                prop = 0  # refuse other targets
            reply = (ul * 24)()
            ctypes.c_int.from_buffer(reply).value = 31  # SelectionNotify
            reply[3:9] = [display, requestor, selection, target, prop, when]
            x.XSendEvent(display, requestor, 0, 0, reply)
            x.XFlush(display)
    return None


_CLIPBOARD_LOCK = threading.Lock()


def _x11_helper(tail: str) -> list[str] | None:
    """argv running _x11_clipboard's own source plus *tail* in a fresh interpreter."""
    if _IS_WINDOWS or sys.platform == "darwin" or not os.environ.get("DISPLAY"):
        return None
    import inspect
    try:
        source = inspect.getsource(_x11_clipboard)
    except (OSError, TypeError):
        return None
    return [sys.executable, "-c", f"from __future__ import annotations\nimport sys\n{source}\n{tail}"]


def _x11_copy(text: str, selections: tuple = ("CLIPBOARD", "PRIMARY")) -> bool:
    argv = _x11_helper(f"_x11_clipboard(sys.stdin.buffer.read(), {selections!r})")
    if not argv:
        return False
    with _CLIPBOARD_LOCK:  # one owner at a time, so copies land in order
        try:
            proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                    stderr=subprocess.DEVNULL, start_new_session=True)
            proc.stdin.write(text.encode("utf-8"))
            proc.stdin.close()
            ready = select.select([proc.stdout], [], [], 5)[0]
            ok = bool(ready) and proc.stdout.read(1) == b"1"
            proc.stdout.close()
            return ok
        except (OSError, ValueError):
            return False


def _x11_paste(selection: str = "CLIPBOARD") -> str | None:
    argv = _x11_helper(f"t = _x11_clipboard(None, ({selection!r},))\n"
                       f"sys.stdout.buffer.write(t.encode()) if t is not None else sys.exit(1)")
    if not argv:
        return None
    try:
        result = subprocess.run(argv, capture_output=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None
    return result.stdout.decode("utf-8", "replace") if result.returncode == 0 else None


def clipboard_write_native(text: str) -> bool:
    for cmd in _clipboard_commands(read=False):
        try:  # DEVNULL: xclip forks a server that would otherwise hold our pipes open
            subprocess.run(cmd, input=text.encode("utf-8"), stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=3, check=True)
            return True
        except (OSError, subprocess.SubprocessError):
            continue
    return _x11_copy(text)


def clipboard_read_native() -> str | None:
    for cmd in _clipboard_commands(read=True):
        try:
            result = subprocess.run(cmd, capture_output=True, timeout=3, check=True)
            return result.stdout.decode("utf-8", "replace").replace("\r\n", "\n")
        except (OSError, subprocess.SubprocessError):
            continue
    return _x11_paste()


# --- Prompt history ----------------------------------------------------------

class PromptHistory:
    """Prompt history persisted in ~/.aic_history, one entry per line with
    backslashes and newlines escaped (so multi-line prompts survive).

    The append descriptor is opened before the Landlock sandbox is applied, so
    new prompts are still saved although the sandbox blocks writes to $HOME.
    """

    def __init__(self, path: str | None = None, maxlen: int = 1000):
        self.path = path
        self.maxlen = maxlen
        self.items: list[str] = []
        self._fd: int | None = None

    @staticmethod
    def _escape(line: str) -> str:
        return line.replace("\\", "\\\\").replace("\n", "\\n")

    @staticmethod
    def _unescape(line: str) -> str:
        return re.sub(r"\\(.)", lambda m: "\n" if m.group(1) == "n" else m.group(1), line)

    def load(self) -> None:
        if not self.path:
            return
        try:
            with open(self.path, encoding="utf-8", errors="replace") as f:
                raw = [ln.rstrip("\n") for ln in f if ln.strip() and ln.strip() != "_HiStOrY_V2_"]
        except OSError:
            raw = []
        self.items = [self._unescape(ln) for ln in raw[-self.maxlen:]]
        if len(raw) > 2 * self.maxlen:  # compact the file now, before the sandbox applies
            with contextlib.suppress(OSError), open(self.path, "w", encoding="utf-8") as f:
                f.writelines(self._escape(item) + "\n" for item in self.items)
        with contextlib.suppress(OSError):
            self._fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
            os.set_inheritable(self._fd, False)

    def add(self, line: str) -> None:
        if not line.strip() or (self.items and self.items[-1] == line):
            return
        self.items.append(line)
        del self.items[:-self.maxlen]
        if self._fd is not None:
            with contextlib.suppress(OSError):
                os.write(self._fd, (self._escape(line) + "\n").encode("utf-8"))

    def close(self) -> None:
        if self._fd is not None:
            with contextlib.suppress(OSError):
                os.close(self._fd)
            self._fd = None


# --- Session persistence -----------------------------------------------------
# The conversation is mirrored to a hand-editable JSON file after every step, so
# a crash loses at most the in-flight turn. Each agent (a process, or a TUI
# tab) holds an flock on "<file>.lock"; the next one in the same directory
# takes .aicsession2, .aicsession3, ...
_SESSION_BASENAME = ".aicsession"
_SESSION_LOCK_SUFFIX = ".lock"
_SESSION_VERSION = 1
_SESSION_LOCK_FDS: dict[str, int] = {}  # session path -> locked fd, kept open while the agent lives
# Conversations put away (/clear, a closed tab, /undo) stay next to the session file, for /sessions.
_ARCHIVE_DIR, _ARCHIVE_KEEP = ".aicsessions", 50


def _new_session_id() -> str:
    return f"{datetime.now():%Y%m%d_%H%M%S}_{os.urandom(2).hex()}"  # (tabs opened in the same second differ)


def _acquire_instance_lock(session_path: str) -> int | None:
    """Non-blocking exclusive lock on ``<session_path>.lock``; None if held elsewhere."""
    try:
        fd = os.open(session_path + _SESSION_LOCK_SUFFIX, os.O_RDWR | os.O_CREAT, 0o644)
    except OSError:
        return None
    with contextlib.suppress(OSError):
        os.set_inheritable(fd, False)  # agent commands must not inherit (and keep) the lock
    try:
        if _IS_WINDOWS:
            import msvcrt
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    with contextlib.suppress(OSError):  # diagnostics only; the lock is the truth
        os.ftruncate(fd, 0)
        os.write(fd, f"pid={os.getpid()}\nstarted={datetime.now().isoformat()}\n".encode())
    _SESSION_LOCK_FDS[session_path] = fd
    return fd


def release_session_lock(session_path: str) -> None:
    """Drop the lock taken by _acquire_instance_lock (a closed TUI tab)."""
    fd = _SESSION_LOCK_FDS.pop(session_path, None)
    if fd is not None:
        with contextlib.suppress(OSError):
            os.close(fd)


def _session_base(session_path: str | None) -> str:
    return (os.path.abspath(os.path.expanduser(session_path))
            if session_path else os.path.join(os.getcwd(), _SESSION_BASENAME))


def acquire_session_file(session_path: str | None = None, empty: bool = False) -> tuple[str, int]:
    """Reserve a session file for one agent; returns ``(path, instance_number)``.

    ``<path>2``, ``<path>3`` ... are tried while the preferred file is locked by
    another live agent (or, with *empty*, holds a conversation). ``("", 0)`` means
    persistence could not be set up.
    """
    base = _session_base(session_path)
    for instance in range(1, 1000):
        candidate = base if instance == 1 else f"{base}{instance}"
        if _acquire_instance_lock(candidate) is not None:
            if not empty or not (read_session_file(candidate)[0] or {}).get("messages"):
                return candidate, instance
            release_session_lock(candidate)
    return "", 0


def _can_write_in(folder: str) -> bool:
    """Whether a file can be created in *folder* (the Landlock sandbox may forbid it)."""
    try:
        fd, probe = tempfile.mkstemp(prefix=".aic-probe-", dir=folder or None)
    except OSError:
        return False
    os.close(fd)
    with contextlib.suppress(OSError):
        os.unlink(probe)
    return True


def saved_session_files(session_path: str | None = None) -> list[tuple[str, int]]:
    """The session files of ``<path>``, ``<path>2``, ... on disk, as (path, instance_number)."""
    base = _session_base(session_path)
    folder, name = os.path.split(base)
    try:
        entries = os.listdir(folder)
    except OSError:
        return []
    found = [(os.path.join(folder, e), int(e[len(name):] or 1)) for e in entries
             if e.startswith(name) and re.fullmatch(r"[0-9]*", e[len(name):])]
    return sorted(found, key=lambda item: item[1])


def read_session_file(path: str) -> tuple[dict | None, str | None]:
    """Load a session file as ``(data, error)``; a missing file is ``(None, None)``.
    A bare JSON array is accepted as the messages list."""
    if not path:
        return None, None
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except FileNotFoundError:
        return None, None
    except OSError as exc:
        return None, str(exc)
    except ValueError as exc:
        return None, f"invalid JSON: {exc}"
    if isinstance(data, list):
        return {"messages": data}, None
    if not isinstance(data, dict):
        return None, "session file is neither a JSON object nor an array"
    return data, None


def write_session_file(path: str, data: dict) -> None:
    """Replace a session file in one go: a temp file, fsync, rename."""
    tmp = f"{path}.tmp.{os.getpid()}"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def archive_path(session_file: str, session_id: str) -> str:
    """A free file for a conversation put away: .aicsessions/<id>.json next to *session_file*. Makes the folder
    (git does not see it), which keeps the _ARCHIVE_KEEP latest."""
    folder = os.path.join(os.path.dirname(session_file), _ARCHIVE_DIR)
    os.makedirs(folder, exist_ok=True)
    if not os.path.exists(os.path.join(folder, ".gitignore")):
        with open(os.path.join(folder, ".gitignore"), "w", encoding="utf-8") as f:
            f.write("*\n")
    with contextlib.suppress(OSError):  # (another agent may do the same now)
        kept = sorted(glob.glob(os.path.join(glob.escape(folder), "*.json")), key=os.path.getmtime)
        for old in kept[:1 - _ARCHIVE_KEEP]:
            os.unlink(old)
    base = os.path.join(folder, re.sub(r"[^\w.-]+", "_", session_id))
    names = (f"{base}{n}.json" for n in ("", *(f"-{i}" for i in range(2, 9999))))
    return next(path for path in names if not os.path.exists(path))


def saved_conversations(session_path: str | None = None) -> list[dict[str, Any]]:
    """The conversations saved in a directory: its session files (*session_path*, as for saved_session_files) and
    those put away, the latest request first. Each: path, archived, title, when, messages (their number)."""
    folder = os.path.join(os.path.dirname(_session_base(session_path)), _ARCHIVE_DIR)
    rows = []
    for path, archived in ([(path, False) for path, _ in saved_session_files(session_path)]
                           + [(path, True) for path in glob.glob(os.path.join(glob.escape(folder), "*.json"))]):
        data = read_session_file(path)[0] or {}
        messages = data["messages"] if isinstance(data.get("messages"), list) else []
        asked = [_content_text(m.get("content")) for m in messages if isinstance(m, dict) and m.get("role") == "user"]
        if asked:
            log = data["checkpoints"] if isinstance(data.get("checkpoints"), list) else []
            times = [cp["time"] for cp in log if isinstance(cp, dict) and isinstance(cp.get("time"), (int, float))]
            with contextlib.suppress(OSError):
                rows.append({"path": path, "archived": archived, "messages": len(messages),
                             "title": _one_line(data.get("task_summary") or data.get("initial_prompt") or asked[0]),
                             "when": max(times) if times else os.path.getmtime(path)})
    return sorted(rows, key=lambda row: -row["when"])


# --- Event sinks -------------------------------------------------------------

_RUN_IT = "Run it? [y]es / [n]o / or type a suggestion: "


def _confirm_prompt(command: str) -> str:
    """The question under an approval: a plan's (present_plan), or a command's."""
    return ("Approve the plan? [y]es / [n]o / or type what to change: " if command.startswith("present_plan")
            else _RUN_IT)

class EventSink:
    """Presentation-layer I/O for TempleAgent.

    Event kinds: LOG, ERROR, USER_REQUEST, LLM_STREAM, THINKING_STREAM,
    CONSOLE_STREAM (internal calls such as the summarizer), LLM_MESSAGE (a
    finished reply's whole text: text, label for internal calls), CMD_EXEC,
    CMD_OUTPUT, CMD_COMPLETE, APPROVAL_REQUEST, STATUS_UPDATE, TOKEN_USAGE,
    TASK_TITLE, TODO (the task list: items), CHANGES (a file the agent changed:
    path, count), QUESTION (the model asks the user: text), RESULT (the request's
    result: text, source, complete), SUGGESTION_QUEUED (--nogui steering: a line
    typed for the agent's next step: text; to: the subagents or swarm agents it is
    for), WITHDRAWN (TUI: the open question needs no answer, its agent was stopped),
    SYSTEM and SHUTDOWN.
    """

    asker: threading.Event | None = None  # the stop event of the agent whose question is open (see ask_for)
    router: _InputRouter | None = None  # --nogui steering: what the user types comes from it, answers too

    def listens(self) -> bool:
        """Whether the user can write to the agent while it works."""
        return self.router is not None and not self.router._closed

    def emit(self, kind: str, payload: dict):
        raise NotImplementedError

    def confirm(self, command: str, agent: str = "") -> str:
        """Ask whether to run *command* (for *agent*, a swarm's); returns y / n / a free-text suggestion."""
        raise NotImplementedError

    def ask(self, question: str) -> str:
        """Put the model's *question* to the user and wait for the answer ("": none)."""
        return ""

    def ask_for(self, agent: TempleAgent, lock: threading.Lock, ask: collections.abc.Callable[[], str]) -> str:
        """The answer to *agent*'s question, which *ask* puts with confirm() or ask(), one at a time (*lock*).
        Once the agent is stopped its question is withdrawn: "", whatever is answered."""
        while not lock.acquire(timeout=0.2):
            if agent.stop_event.is_set():
                return ""
        self.asker = agent.stop_event
        try:
            answer = "" if agent.stop_event.is_set() else ask()
            return "" if agent.stop_event.is_set() else answer
        finally:
            self.asker = None
            lock.release()

    def close(self):
        pass


class _InputRouter:
    """--nogui steering: one thread owns the input (a terminal, or a pipe with --steer)
    and routes each line. While an approval or a question waits, the line answers it;
    while a command runs (from a terminal), it goes to the command, as typed keys always
    did; otherwise it steers the agent at its next step (on_steer). A line starting
    with /steer always steers, and so do /stop, /pause and /resume. The descriptor is
    read directly (a read blocked in sys.stdin would hold its lock at exit), and only
    while the process is in the terminal's foreground (a read from the background
    stops it with SIGTTIN)."""

    STEER = "/steer"

    def __init__(self, fd: int, on_steer):
        self.fd, self.on_steer, self.tty = fd, on_steer, os.isatty(fd)
        self.on_close = lambda: None  # the input ended: nobody types any more
        self._forward: int | None = None  # the running command's terminal (attach)
        self._lock = threading.Lock()
        self._slot: queue.Queue | None = None  # the open prompt's answer
        self._closed = False
        threading.Thread(target=self._read, name="steer-input", daemon=True).start()

    def answer(self, stop: threading.Event | None = None) -> str:
        """The next line, as the answer to a prompt ("" once *stop* is set); EOFError once the input is closed."""
        slot: queue.Queue = queue.Queue()
        with self._lock:
            if self._closed:
                raise EOFError
            self._slot = slot
        line: str | None = ""
        try:
            while not (stop and stop.is_set()):
                with contextlib.suppress(queue.Empty):
                    line = slot.get(timeout=0.2 if stop else None)
                    break
        finally:
            with self._lock:
                self._slot = None
        if line is None:
            raise EOFError
        return line

    def attach(self, fd: int | None) -> None:
        """Send the typed lines to the running command's terminal *fd* (None: no command runs)."""
        with self._lock:  # (a line is never written to the fd after it is detached and closed)
            self._forward = fd

    def _foreground(self) -> bool:
        try:
            return os.tcgetpgrp(self.fd) == os.getpgrp()
        except OSError:  # not a terminal
            return True

    def _read(self) -> None:
        pending = b""
        while True:
            try:
                if not self._foreground():
                    time.sleep(0.5)
                    continue
                if not select.select([self.fd], [], [], 0.5)[0]:
                    continue
                chunk = os.read(self.fd, 65536)
            except InterruptedError:
                continue
            except (OSError, ValueError):
                chunk = b""
            if not chunk:
                break
            *lines, pending = (pending + chunk).split(b"\n")
            for line in lines:
                self._route(line.decode("utf-8", "replace").rstrip("\r"))
        if pending:
            self._route(pending.decode("utf-8", "replace").rstrip("\r"))
        with self._lock:
            self._closed, slot = True, self._slot
        if slot is not None:
            slot.put(None)
        self.on_close()

    def _route(self, line: str) -> None:
        word, _, rest = line.strip().partition(" ")
        steer = word == self.STEER
        always = steer or word.lower() in _USER_ORDERS
        with self._lock:
            slot = None if always else self._slot
            if slot is not None:
                self._slot = None
            elif not always and self._forward is not None:
                with contextlib.suppress(OSError):  # (non-blocking: a full buffer drops the line)
                    os.write(self._forward, (line + "\n").encode())
                return
        if slot is not None:
            slot.put(line)
        elif (rest if steer else line).strip():
            self.on_steer((rest if steer else line).strip())


def _fmt_secs(s: float) -> str:
    if s < 60:
        return f"{s:.1f}s"
    m, sec = divmod(int(s), 60)
    return f"{m}m{sec:02d}s" if m < 60 else f"{m // 60}h{m % 60:02d}m{sec:02d}s"


def _count(n, noun: str) -> str:
    return f"{n} {noun}{'s' * (n != 1)}"


def _one_line(text: Any, most: int = 200) -> str:
    """*text* on one line, cut to *most* characters."""
    text = " ".join(str(text).split())
    return text if len(text) <= most else text[:most - 1] + "…"


def _slug(text: Any) -> str:
    """*text* as an agent's name: its words, joined by dashes."""
    return "-".join(re.findall(r"[a-z0-9]+", str(text or "").lower()))[:30]


# What the user (typing these) and an agent (control_subagent) can have the agents at work do
_USER_ORDERS = {"/stop": "stop", "/pause": "pause", "/resume": "resume", "/unpause": "resume"}


def _order_line(action: str, names: list[str]) -> str:
    """What the user is told of an order they gave: one of _USER_ORDERS', or a message."""
    who, one = ", ".join(names) or "the agent", len(names) < 2
    return {"stop": f"Stopping {who}…", "resume": f"Resuming {who}.",
            "pause": f"Pausing {who} after the current step… (/resume{' ' * bool(names) + ' '.join(names)} to go on)",
            "message": f"↳ queued: {who} {'reads it at its' if one else 'read it at their'} next step"}[action]


def _swarm_line(p: dict) -> tuple[str, str] | None:
    """A SWARM event worth a line in the console or the TUI's agent log: (text, style), or None."""
    name, event, text = p.get("agent", "?"), p.get("event"), " ".join(str(p.get("text") or "").split())
    if p.get("from") == "the user":  # (a subagent's LOG: its mail)
        return f"↳ {name} read your message", "dim"
    if p.get("subagent") and event == "START":
        return f"[subagent {name}]{' (read-only)' if p.get('read_only') else ''} {text[:300]}", "yellow"
    if p.get("subagent") and event == "END":
        by = f" by {p['by']}" if p.get("by") else ""
        return (f"[subagent {name}] {p.get('status')}{by} after {_count(p.get('steps'), 'step')} in "
                f"{_fmt_secs(p.get('duration') or 0)}", "green" if p.get("status") == "complete" else "yellow")
    return {"MESSAGE": (f"[{name}] {text}", "cyan"), "START": (f"[{name}] joined: {text[:200]}", "bold bright_yellow"),
            "CMD_EXEC": (f"[{name}] " + TempleAgent.command_label(p.get("function_name"), " ".join(
                str(p.get("command", "")).split())[:300]), "dim"),
            "ERROR": (f"[{name}] {text}", "red")}.get(event)


class ConsoleSink(EventSink):
    """Direct terminal output for --nogui mode."""

    _STREAMS = {"LLM_STREAM": colors.CYAN, "THINKING_STREAM": colors.YELLOW,
                "CONSOLE_STREAM": colors.YELLOW, "CMD_OUTPUT": colors.GREEN}
    _LOG_STYLES = {"yellow": colors.YELLOW, "green": colors.GREEN, "red": colors.RED,
                   "cyan": colors.CYAN, "dim": colors.DIM, "bold bright_yellow": colors.BOLD + colors.YELLOW}

    def __init__(self):
        self._at_line_start = True
        self._stream = None
        self._prompt = ""  # the question that waits for an answer
        self._lock = threading.RLock()
        self._tty = sys.stdout.isatty()
        self._color = self._tty and not os.environ.get("NO_COLOR")

    def _write(self, text: str, style: str = "", out=None) -> None:
        if not text:
            return
        out = out or sys.stdout
        if not self._tty:  # piped: PTY line endings would show up as ^M
            text = text.replace("\r\n", "\n")
        out.write(f"{style}{text}{colors.END}" if style and self._color else text)
        out.flush()
        self._at_line_start = text.endswith("\n")

    def _line(self, text: str, style: str = "", out=None) -> None:
        if not self._at_line_start:
            self._write("\n")
        self._write(text + "\n", style, out)
        self._stream = None
        if self._prompt:  # a subagent's line: the question stays the last one
            self._write(self._prompt)

    def emit(self, kind: str, payload: dict):
        text = payload.get("text", "")
        with self._lock:
            if kind in self._STREAMS:
                if self._stream not in (None, kind) and not self._at_line_start:
                    self._write("\n")
                if payload.get("label"):
                    self._line(payload["label"], colors.BOLD + colors.YELLOW)
                self._stream = kind
                self._write(text, self._STREAMS[kind])
            elif kind == "LOG":
                self._line(text, self._LOG_STYLES.get(payload.get("style", ""), ""))
            elif kind == "ERROR":
                self._line(text, colors.RED, sys.stderr)
            elif kind == "USER_REQUEST":
                self._line(f"[USER REQUEST] {text}", colors.BOLD + colors.YELLOW)
                self._line("=" * 60)
            elif kind == "CMD_EXEC":
                self._line(TempleAgent.command_label(payload.get("function_name"), payload.get("command", "")),
                           colors.BOLD + colors.YELLOW)
            elif kind == "CMD_COMPLETE":
                self._line(f"[exit {payload.get('exit_code')}]", colors.BOLD)
            elif kind == "TODO" and payload.get("items"):
                items = payload["items"]
                self._line(f"todo · {sum(t['status'] == 'done' for t in items)}/{len(items)} done",
                           colors.BOLD + colors.YELLOW)
                for t in items:
                    self._line(f"  {TempleAgent._TODO_MARKS[t['status']]} {t['text']}")
            elif kind == "SYSTEM":
                self._line(f"[TEMPLE-AGENT STARTED] model={payload.get('model')} api={payload.get('api_base')}" + (
                    f" subagents: model={payload['agents_model']} api={payload['agents_api_base']}"
                    if "agents_model" in payload else ""), colors.BOLD + colors.BLUE)
            elif kind == "SHUTDOWN" and payload.get("completed"):
                self._line("[TASK COMPLETE]", colors.BOLD + colors.GREEN)
            elif kind == "SHUTDOWN" and payload.get("status") == "plan":
                self._line("[PLAN NOT APPROVED] The plan is the result; nothing was changed.", colors.BOLD + colors.YELLOW)
            elif kind == "SUGGESTION_QUEUED":
                self._line(_order_line("message", payload.get("to") or []), colors.DIM)
            elif kind == "SWARM" and (line := _swarm_line(payload)):
                self._line(line[0], self._LOG_STYLES.get(line[1], ""))
            # STATUS_UPDATE, TOKEN_USAGE, TASK_TITLE, APPROVAL_REQUEST: TUI only

    def input(self, prompt: str) -> str:
        with self._lock:
            if not self._at_line_start:
                self._write("\n")
            if self.router:
                self._write(prompt)
            self._prompt, self._at_line_start = prompt, False
        try:
            if self.router:
                answer, tty = self.router.answer(self.asker), self.router.tty
            else:
                with contextlib.suppress(ImportError):
                    import readline  # noqa: F401  (line editing for the answer)
                answer, tty = input(prompt), sys.stdin.isatty()
        finally:
            self._prompt = ""
        if self.asker and self.asker.is_set():
            print("(no answer needed: it was stopped)")
        elif not tty:  # nothing echoed the answer's newline
            print(answer)
        self._at_line_start = True
        return answer

    def confirm(self, command: str, agent: str = "") -> str:
        prompt = f"[{agent}] {_confirm_prompt(command)}" if agent else _confirm_prompt(command)
        if agent and ("\n" in command or len(command) > 300):  # all of it: _swarm_line cuts, and has no diffs
            with self._lock:
                self._line(command, colors.YELLOW)
        return self.input(f"{colors.BOLD}{colors.YELLOW}{prompt}{colors.END}" if self._color else prompt)

    def ask(self, question: str) -> str:
        with self._lock:
            self._line(f"[QUESTION] {question}", colors.BOLD + colors.YELLOW)
        return self.input("Your answer: ")


class JsonSink(EventSink):
    """--json: every event as one JSON object per line on stdout ({"type": KIND,
    "ts": ..., **payload}); approval questions go to stderr, answers come from stdin.
    Replies come whole (LLM_MESSAGE), without the per-token stream events and
    the per-call TOKEN_USAGE (which feed the TUI's live gauges)."""

    _SKIPPED = ("LLM_STREAM", "THINKING_STREAM", "CONSOLE_STREAM", "TOKEN_USAGE")

    def __init__(self):
        self._lock = threading.Lock()

    def emit(self, kind: str, payload: dict):
        if kind in self._SKIPPED:
            return
        line = json.dumps({"type": kind, "ts": round(time.time(), 3), **payload}, ensure_ascii=False, default=str)
        with self._lock:
            sys.stdout.write(line + "\n")
            sys.stdout.flush()

    def input(self, prompt: str) -> str:
        sys.stderr.write(prompt)
        sys.stderr.flush()
        if self.router:
            return self.router.answer(self.asker)
        line = sys.stdin.readline()
        if not line:
            raise EOFError
        return line.rstrip("\n")

    def confirm(self, command: str, agent: str = "") -> str:
        return self.input(f"{f'[{agent}] ' if agent else ''}{command}\n{_confirm_prompt(command)}")

    def ask(self, question: str) -> str:
        self.emit("QUESTION", {"text": question})
        return self.input("Your answer: ")


class TUISink(EventSink):
    """Queue bridge to the Textual app: the agent thread only enqueues events and
    the UI thread renders them. confirm() blocks until resolve_approval(), ask()
    until answer()."""

    def __init__(self, event_queue: queue.Queue, stop_event: threading.Event):
        self.queue = event_queue
        self.stop_event = stop_event
        self.auto_approve = False
        self._request: list | None = None  # the open question: [the event of its answer, the answer]

    def listens(self) -> bool:
        return True

    def emit(self, kind: str, payload: dict):
        # The TUI styles text itself, so terminal escape codes are removed here.
        self.queue.put({"kind": kind, "payload": {
            k: _strip_ansi(v) if isinstance(v, str) else v for k, v in payload.items()}})

    def confirm(self, command: str, agent: str = "") -> str:
        if self.auto_approve and not command.startswith(TempleAgent.PLAN_TOOL):  # (a plan is always asked)
            return "y"
        return self._wait_for("APPROVAL_REQUEST", {"command": command, **({"agent": agent} if agent else {})}) or "n"

    def ask(self, question: str) -> str:
        return self._wait_for("QUESTION", {"text": question}) or ""

    def _wait_for(self, kind: str, payload: dict) -> str | None:
        """Publish *kind* and block until the UI responds, or the run or the agent that asks stops (None)."""
        # The question goes with its event: the UI answers that one, never the next (another agent's command).
        request = self._request = [threading.Event(), None]
        self.emit(kind, {**payload, "request": request})
        while not request[0].wait(0.1):
            if self.stop_event.is_set():
                break
            if self.asker and self.asker.is_set():
                self.emit("WITHDRAWN", {"request": request})  # (the UI closes its dialog)
                break
        self._request = None
        return request[1]

    def resolve_approval(self, approved: bool, suggestion: str = "", request: list | None = None):
        self.answer("y" if approved else (suggestion or "n"), request)

    def answer(self, text: str, request: list | None = None):
        """The user's answer to *request* (by default the open one)."""
        if request := request or self._request:
            request[1] = text
            request[0].set()

    def close(self):
        if request := self._request:
            request[0].set()


class CommandTimeoutError(Exception):
    """A command exceeded the timeout; ``output`` holds what it printed so far."""

    def __init__(self, message: str, output: str = ""):
        super().__init__(message)
        self.output = output


# --- MCP servers --------------------------------------------------------------

# The protocol's revisions spoken: the last that begins with a handshake, which nearly every server knows, and the
# stateless one that followed. (Its text asks for that one first; but some older servers end, or stay silent, at a
# question they do not know, while the newest ones refuse the handshake at once.)
_MCP_HANDSHAKE, _MCP_STATELESS = "2025-11-25", "2026-07-28"


class McpError(Exception):
    """An MCP server gave no result: its error (code: JSON-RPC's, status: HTTP's), or why no answer came."""

    def __init__(self, text: str, code: int = 0, status: int = 0):
        super().__init__(text)
        self.code, self.status = code, status


def _hang_up(reply) -> None:
    """End an HTTP reply another thread is reading: closing it alone does not wake a read that waits for a silent
    server."""
    with contextlib.suppress(Exception):
        reply.extensions["network_stream"].get_extra_info("socket").shutdown(socket.SHUT_RDWR)
    with contextlib.suppress(Exception):
        reply.close()


def _header_value(value: Any) -> str:
    """A name or an argument as MCP puts it in an HTTP header: base64, unless it is plain text."""
    text = str(value).lower() if isinstance(value, bool) else str(value)
    if re.fullmatch(r"[!-~]([ -~]*[!-~])?", text) and not text.startswith("=?base64?"):
        return text
    return f"=?base64?{base64.b64encode(text.encode('utf-8', 'replace')).decode()}?="


def _param_headers(schema: Any, args: Any) -> dict[str, str]:
    """The arguments that a tool's schema wants to see as headers too ("x-mcp-header")."""
    found = {}
    properties = schema.get("properties") if isinstance(schema, dict) and isinstance(args, dict) else None
    for key, prop in properties.items() if isinstance(properties, dict) else ():
        if isinstance(prop, dict) and args.get(key) is not None:
            if re.fullmatch(r"[\w!#$%&'*+.^`|~-]+", str(prop.get("x-mcp-header") or ""), re.A):
                found[f"Mcp-Param-{prop['x-mcp-header']}"] = _header_value(args[key])
            found.update(_param_headers(prop, args[key]))
    return found


def _end_programs(procs: list, patience: float = 0) -> None:
    """End these programs: *patience* seconds for those that go by themselves, then they are told to, then killed."""
    kill = lambda proc: proc.kill() if _IS_WINDOWS else os.killpg(proc.pid, signal.SIGKILL)  # noqa: E731
    for end, seconds in ((None, patience), (TempleAgent._kill_proc, 2), (kill, 2)):
        limit = time.monotonic() + seconds
        for proc in procs:
            if end and proc.poll() is None:
                with contextlib.suppress(OSError):
                    end(proc)
        for proc in procs:
            with contextlib.suppress(subprocess.TimeoutExpired):
                proc.wait(max(0.0, limit - time.monotonic()))


class McpServer:
    """An MCP server of a configuration file: a program (its messages are lines on its stdin and stdout) or a URL (a
    message is a POST, answered with JSON or a stream of events). Any thread may call request() and call(): the
    threads that read what the server sends hand them the answer."""

    START, IDLE = 300, 300  # seconds: for a program to start (npx may download it), for a sign of life in a call
    CLIENT = {"name": "temple-agent", "version": __version__}

    def __init__(self, name: str, config: dict, environ: dict[str, str]):
        self.name = name
        self.unset: set[str] = set()  # variables its definition names that have no value

        def value(m: re.Match) -> str:  # ${NAME} or ${NAME:-default}
            found = environ.get(m[1])
            if found is None and m[2] is None:
                self.unset.add(m[1])
                return m[0]
            return found or m[2] or ""

        def expand(item: Any) -> Any:
            if isinstance(item, dict):
                return {key: expand(inner) for key, inner in item.items()}
            if isinstance(item, list):
                return [expand(inner) for inner in item]
            return re.sub(r"\$\{(\w+)(?::-([^}]*))?\}", value, item) if isinstance(item, str) else item
        self.config: dict[str, Any] = expand(config)
        self.url = str(self.config.get("url") or "")
        args = config.get("args") if isinstance(config.get("args"), list) else []
        self.where = str(config.get("url") or " ".join(map(str, [config.get("command") or "", *args])))
        self.state, self.error = "starting", ""  # starting, ready or failed, and why
        self.tools: list[dict] = []
        self.starts = self.revision = 0  # how often it was started, and how many lists of tools it gave
        self.stale = False  # it said that the last list is old
        self.notes = self.protocol = self.session = ""  # its instructions, the revision spoken, the HTTP session
        self.proc: subprocess.Popen | None = None
        self.http: Any = None
        self.log: collections.deque = collections.deque(maxlen=50)  # what its program printed besides messages
        self.up, self._again = threading.Event(), threading.Event()  # up: it is ready or has failed
        self._ids, self._writing, self._reviving = itertools.count(1), threading.Lock(), threading.Lock()
        self._waiting: dict[int, queue.SimpleQueue] = {}  # the requests under way: id -> where the answer goes
        self._replies: dict[int, Any] = {}  # their HTTP replies

    def __str__(self) -> str:
        now = {"failed": f"failed: {self.error}", "ready": _count(len(self.tools), "tool")}.get(self.state, self.state)
        return f"{self.name}: {now}" + (f" (not set: {', '.join(sorted(self.unset))})" if self.unset else "")

    # Its thread ---------------------------------------------------------------------

    def start(self) -> None:
        """Start its program, if it is one (and end the one before)."""
        proc, self.proc = self.proc, None
        self.starts += 1
        _end_programs([proc] if proc else [])
        self.state, self.error = "starting", ""
        try:
            if self.config.get("type") == "sse":
                raise ValueError("the old HTTP+SSE transport is not supported: use its streamable HTTP URL (often "
                                 "/mcp), or a bridge such as npx mcp-remote")
            if self.url:
                return
            command, args = self.config.get("command"), self.config.get("args") or []
            if not command or not isinstance(command, str):
                raise ValueError('its definition has neither a "command" nor a "url"')
            if not isinstance(args, list):
                raise ValueError('the "args" of its definition are not a list')
            env = {**os.environ, **{key: str(value) for key, value in (self.config.get("env") or {}).items()}}
            self.proc = subprocess.Popen(
                [shutil.which(command, path=env.get("PATH")) or command, *map(str, args)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env,
                cwd=self.config.get("cwd") or None, start_new_session=not _IS_WINDOWS,
                creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0))
        except (OSError, ValueError, TypeError, AttributeError) as exc:
            self._fail(f"it did not start: {exc}")

    def keep(self, report) -> None:
        """Its thread: connects to it, now and after each restart, and hands *report* the outcome. (Programs start only
        here or before the sandbox: one started by a swarm's agent would have that agent's limits.)"""
        while True:
            if self.state != "failed":
                self._connect()
            if not self._again.is_set():  # (else that was the end of a start that restart() cut short)
                report(self)
                self.up.set()
            self._again.wait()
            self._again.clear()
            self.up.clear()
            self.start()

    def restart(self) -> None:
        """Have its thread start it again. Its calls under way fail."""
        self.up.clear()
        self._again.set()

    def _connect(self) -> None:
        """Agree on a protocol revision and get the list of tools; state and error say how it went."""
        for read in (self._read, self._read_log) if self.proc and not self.url else ():
            threading.Thread(target=read, args=(self.proc,), daemon=True, name=f"mcp-{self.name}").start()
        self.protocol = self.session = ""
        try:
            try:
                hello = self.request("initialize", {"protocolVersion": _MCP_HANDSHAKE, "capabilities": {},
                                                    "clientInfo": self.CLIENT}, self.START)
                self.protocol = str(hello.get("protocolVersion") or _MCP_HANDSHAKE)
                (self._post if self.url else self._write)({"jsonrpc": "2.0", "method": "notifications/initialized"})
            except McpError as exc:
                self.protocol = _MCP_STATELESS
                try:
                    hello = self.request("server/discover", limit=30)
                except McpError:
                    raise exc from None
            self.notes = str(hello.get("instructions") or "").strip()
            self.list_tools()
            self.state = "ready"
        except Exception as exc:
            self._fail(str(exc) or repr(exc))

    def list_tools(self) -> None:
        self.stale, tools, more = False, [], {}
        try:
            for _ in range(100):  # (pages)
                page = self.request("tools/list", more, 60)
                listed = page.get("tools")
                tools += [tool for tool in (listed if isinstance(listed, list) else ())
                          if isinstance(tool, dict) and isinstance(tool.get("name"), str)]
                if not isinstance(page.get("nextCursor"), str):
                    break
                more = {"cursor": page["nextCursor"]}
        except McpError as exc:
            if exc.code != -32601:  # (a server without tools: it has something else)
                raise
        self.tools, self.revision = tools, self.revision + 1

    def _fail(self, why: str) -> None:
        self.state, self.error = "failed", why
        for n in list(self._waiting):
            self._answer(n, {"error": {"message": why}})

    # Requests -----------------------------------------------------------------------

    def call(self, tool: dict, args: dict, stop: threading.Event, progress) -> dict:
        """A tool's result. A program that ended is started again first; a session the server forgot, begun again."""
        with self._reviving:
            if self.state == "failed" and self.up.is_set():
                self.restart()
        while not self.up.wait(0.2):
            if stop.is_set():
                raise McpError("stopped by the user")
        if self.state == "failed":
            raise McpError(self.error)
        limit = self.config.get("timeout")  # (in milliseconds, of the whole call)
        limit = limit / 1000 if isinstance(limit, (int, float)) else 0
        params, forgotten = {"name": tool["name"], "arguments": args}, False
        for _ in range(10):
            try:
                result = self.request("tools/call", params, self.IDLE, limit, stop, progress,
                                      _param_headers(tool.get("inputSchema"), args))
            except McpError as exc:
                if exc.status != 404 or not self.session or forgotten:
                    raise
                forgotten = True
                self._connect()
                continue
            if result.get("resultType") != "input_required":
                return result
            if result.get("inputRequests") or "requestState" not in result:
                break
            params = {**params, "requestState": result["requestState"]}  # (it only wants to be asked again)
        raise McpError("it asks for something that this agent does not offer (a question to the user, a model's reply)")

    def request(self, method: str, params: dict | None = None, limit: float = IDLE, total: float = 0,
                stop: threading.Event | None = None, progress=None, headers: dict | None = None) -> dict:
        """The result of a request. McpError without one: the server's error, *limit* seconds without a sign of life
        (an answer, or a report for *progress*), *total* in all (0: no limit), or *stop* is set."""
        params, answers, meta, n = dict(params or {}), queue.SimpleQueue(), {}, next(self._ids)
        self._waiting[n], starts = answers, self.starts
        if progress:
            meta["progressToken"] = n
        if self.protocol == _MCP_STATELESS:
            meta.update({f"io.modelcontextprotocol/{key}": value for key, value in (
                ("protocolVersion", _MCP_STATELESS), ("clientInfo", self.CLIENT), ("clientCapabilities", {}))})
            named = {"Mcp-Name": _header_value(params["name"])} if "name" in params else {}
            headers = {"Mcp-Method": method, **named, **(headers or {})}
        params.update({"_meta": meta} if meta else {})
        begun = alive = time.monotonic()
        try:
            self._send({"jsonrpc": "2.0", "id": n, "method": method, "params": params},
                       headers if self.protocol == _MCP_STATELESS else None)
            while True:
                if self._again.is_set() or self.starts != starts:
                    raise McpError("it was started again")
                now = time.monotonic()
                why = ("stopped by the user" if stop and stop.is_set() else
                       f"no answer in {limit:g} seconds" if now - alive > limit else
                       f"not done in {total:g} seconds, the limit in its definition" if 0 < total < now - begun else "")
                if why:
                    self._cancel(n, method, why)
                    raise McpError(why)
                with contextlib.suppress(queue.Empty):
                    answer = answers.get(timeout=0.2)
                    if "progressToken" in answer:
                        alive = time.monotonic()
                        if progress:
                            progress(answer)
                    elif answer.get("error") is not None:
                        error = answer["error"] if isinstance(answer["error"], dict) else {"message": answer["error"]}
                        code, data = error.get("code"), error.get("data")
                        raise McpError(str(error.get("message") or "an error without a message") + (
                            f" ({_one_line(json.dumps(data, ensure_ascii=False), 500)})" if data else ""),
                            code if isinstance(code, int) else 0, answer.get("status", 0))
                    else:
                        return answer["result"] if isinstance(answer.get("result"), dict) else {}
        finally:
            self._waiting.pop(n, None)
            self._replies.pop(n, None)

    def _cancel(self, n: int, method: str, why: str) -> None:
        """Nobody waits for request *n* any more."""
        if method != "initialize" and not (self.url and self.protocol == _MCP_STATELESS):
            self._send({"jsonrpc": "2.0", "method": "notifications/cancelled",
                        "params": {"requestId": n, "reason": why}})
        if n in self._replies:
            _hang_up(self._replies[n])

    def _answer(self, n: Any, message: dict) -> None:
        answers = self._waiting.get(n) if isinstance(n, int) else None
        if answers:
            answers.put(message)

    def _receive(self, raw: bytes) -> None:
        """What the server sent: a message, or a list of them."""
        try:
            messages = json.loads(raw)
        except ValueError:  # (a program that prints on its stdout)
            self.log.append(raw.decode("utf-8", "replace").rstrip()[:500])
            return
        for message in messages if isinstance(messages, list) else [messages]:
            if not isinstance(message, dict):
                continue
            method, n = message.get("method"), message.get("id")
            if method is None:
                self._answer(n, message)
            elif n is not None:  # a request of its own: only pings are answered, nothing else was offered
                self._send({"jsonrpc": "2.0", "id": n, **({"result": {}} if method == "ping" else {
                    "error": {"code": -32601, "message": f"{method} is not supported"}})})
            elif method == "notifications/tools/list_changed":
                self.stale = True
            elif method == "notifications/progress" and isinstance(message.get("params"), dict):
                self._answer(message["params"].get("progressToken"), {"progressToken": 0, **message["params"]})

    def _send(self, message: dict, headers: dict | None = None) -> None:
        """Send *message* from a thread of its own: a server that does not listen holds up nobody else."""
        threading.Thread(target=self._post if self.url else self._write, args=(message, headers), daemon=True,
                         name=f"mcp-{self.name}").start()

    # A program ----------------------------------------------------------------------

    def _write(self, message: dict, _headers: dict | None = None) -> None:
        try:
            with self._writing:
                self.proc.stdin.write(json.dumps(message).encode() + b"\n")
                self.proc.stdin.flush()
        except (OSError, ValueError, AttributeError) as exc:  # it ended: the thread that reads it soon knows more
            end = time.monotonic() + 2
            while not self.error and time.monotonic() < end:
                time.sleep(0.05)
            self._answer(message.get("id"), {"error": {"message": self.error or f"its program does not listen: {exc}"}})

    def _read(self, proc: subprocess.Popen) -> None:
        """Its messages, one a line, until it ends."""
        with contextlib.suppress(OSError, ValueError):
            for line in proc.stdout:
                self._receive(line)
        with contextlib.suppress(subprocess.TimeoutExpired):
            proc.wait(5)
        time.sleep(0.1)  # (for its last words, which another thread reads)
        if proc is self.proc:
            said, code = " · ".join([line for line in self.log if line.strip()][-4:]), proc.poll()
            self._fail(("its program closed its output" if code is None else f"its program ended (exit code {code})")
                       + (f": {said[-600:]}" if said else ""))

    def _read_log(self, proc: subprocess.Popen) -> None:
        with contextlib.suppress(OSError, ValueError):
            for line in proc.stderr:
                self.log.append(line.decode("utf-8", "replace").rstrip()[:500])

    # A URL --------------------------------------------------------------------------

    def _post(self, message: dict, headers: dict | None = None) -> None:
        """Send *message*, and hand over what comes back."""
        n = message.get("id") if "method" in message else None
        try:
            with self._writing:
                self.http = self.http or _openai().DefaultHttpxClient(timeout=2.0 * self.IDLE)
            own = self.config.get("headers") if isinstance(self.config.get("headers"), dict) else {}
            sent = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream",
                    "User-Agent": USER_AGENT, **{key: str(value) for key, value in own.items()}, **(headers or {}),
                    **({"MCP-Protocol-Version": self.protocol} if self.protocol else {}),
                    **({"Mcp-Session-Id": self.session} if self.session else {})}
            for _ in range(5):
                with self.http.stream("POST", self.url, headers=sent, content=json.dumps(message).encode(),
                                      follow_redirects=False) as reply:
                    there = urljoin(self.url, reply.headers.get("location") or "")
                    if reply.status_code in (301, 302, 307, 308):  # (/mcp to /mcp/, most often)
                        (old, host, *_), (new, new_host, *_) = urlsplit(self.url), urlsplit(there)
                        if host != new_host or new not in (old, "https"):  # (the headers may hold a key)
                            raise McpError(f"it has moved to {there}: put that URL in its definition")
                        self.url = there
                        continue
                    if n is None:
                        return
                    self._replies[n] = reply
                    if message["method"] == "initialize":
                        self.session = reply.headers.get("mcp-session-id") or ""
                    self._read_reply(reply, n)
                    return
            raise McpError("it redirects in circles")
        except Exception as exc:
            self._answer(n, {"error": {"message": str(exc) or type(exc).__name__}, "status": getattr(exc, "status", 0)})

    def _read_reply(self, reply, n: int) -> None:
        if reply.headers.get("content-type", "").lower().startswith("text/event-stream"):
            rest, data = b"", []
            for chunk in reply.iter_bytes():  # (its lines end at \n: text may hold the other line breaks Python knows)
                *lines, rest = (rest + chunk).split(b"\n")
                for line in lines:
                    line = line.rstrip(b"\r")
                    if line.startswith(b"data:"):
                        data.append(line[5:])
                    elif not line and data:
                        self._receive(b"\n".join(data))
                        data = []
            raise McpError("the connection ended before the answer")
        body, error, status = reply.read(), None, reply.status_code
        with contextlib.suppress(ValueError, AttributeError):
            error = json.loads(body).get("error")
        if status >= 400:
            error = error if isinstance(error, dict) else {"message": f"HTTP {status} " + _one_line(reply.text)}
            if status in (401, 403):
                error["message"] = (f"{error.get('message')} · It wants a login: put a token under \"headers\" in its "
                                    'definition ("Authorization": "Bearer ${TOKEN}"), or use a bridge that logs in '
                                    '(npx mcp-remote URL)')
        if isinstance(error, dict):  # (often without the request's id)
            self._answer(n, {"error": error, "status": status})
        elif body.strip():
            self._receive(body)
        raise McpError("the reply had no answer")  # (nobody hears it when it had)


class McpServers:
    """The MCP servers of a run, shared by all its agents."""

    def __init__(self, servers: list[McpServer]):
        self.servers = servers
        self._named: tuple = (None, {})  # tools(), for a version
        self._waited = False  # a request has waited for them
        for server in servers:
            server.start()  # (before the sandbox closes: npx and uvx fill their caches)
        atexit.register(self.close)

    def connect(self, report) -> None:
        """Connect to the servers, each in a thread of its own (started once the sandbox is on: it covers only the
        threads that come after it); *report* gets each when it is up, or has failed."""
        for server in self.servers:
            threading.Thread(target=server.keep, args=(report,), daemon=True, name=f"mcp-{server.name}").start()

    def wait(self, stop: threading.Event, say=lambda text: None, seconds: float = 30) -> None:
        """The first request waits for the servers still starting; the tools of a slower one come when it is up."""
        end, first, self._waited = time.monotonic() + seconds, not self._waited, True
        late = lambda: ", ".join(server.name for server in self.servers if not server.up.is_set())  # noqa: E731
        if first and late():
            say(f"[MCP] Waiting for {late()} to start.")
            while late() and time.monotonic() < end and not stop.wait(0.05):
                pass
            if late() and not stop.is_set():
                say(f"[MCP] Going on without {late()}: the tools come when it is up.")

    def refresh(self) -> None:
        """Before a step: list the tools again of the servers that said that theirs changed."""
        for server in self.servers:
            if server.stale and server.state == "ready":
                with contextlib.suppress(McpError):
                    server.list_tools()

    @property
    def version(self) -> tuple:
        """Another one after every change of the tools."""
        return tuple(server.revision for server in self.servers)

    def tools(self) -> dict[str, tuple[McpServer, dict]]:
        """The name the model calls a tool by -> (its server, the tool)."""
        version, found = self.version, {}
        if self._named[0] != version:
            for server in self.servers:
                for tool in server.tools:
                    whole = f"mcp__{server.name}__{tool['name']}"
                    name = re.sub(r"[^\w-]", "_", whole, flags=re.A)
                    if len(name) > 64 or name in found:  # (what APIs take)
                        name = f"{name[:55]}_{hashlib.sha256(whole.encode('utf-8', 'replace')).hexdigest()[:8]}"
                    found[name] = (server, tool)
            self._named = version, found
        return self._named[1]

    def close(self) -> None:
        """At exit: a program's stdin is closed, which ends most."""
        for server in self.servers:
            if server.url and server.session and server.http:
                with contextlib.suppress(Exception):
                    server.http.request("DELETE", server.url, timeout=1.0, headers={
                        **(server.config.get("headers") or {}), "Mcp-Session-Id": server.session})
            if server.proc and server._writing.acquire(timeout=0.5):  # (else a message is stuck there)
                with contextlib.suppress(OSError):
                    server.proc.stdin.close()
                server._writing.release()
        servers, self.servers = self.servers, []
        _end_programs([server.proc for server in servers if server.proc], 2)


# --- The agent ----------------------------------------------------------------

_PLAN_SCHEMA = _tool(
    "present_plan", "Plan mode: show the user your plan and ask for approval. If they approve it, plan mode ends and "
                    "you implement it; otherwise you get their feedback to revise it.", ["plan"],
    plan={"type": "string", "description": "The plan, in markdown: the goal, what you found, what will change and "
                                           "how (files, commands, settings), the steps in order, how you will "
                                           "verify them, open questions"})
_SUBAGENT_MAX_STEPS = 80  # a subagent's step limit (--max-steps, if lower): its prompt tells it to report before
_SUBAGENT_SCHEMA = _tool(
    "spawn_subagent", "Hand a self-contained side task to a subagent: a fresh agent with the same tools and a context of "
                      "its own. Use it to keep your context small: searching or reading many files (a large codebase, "
                      "documents, logs), researching a question on the web, a separate piece of work. It sees nothing "
                      "of this conversation: the task must say all it needs. It works in the background (several run "
                      "in parallel) and its final report comes as a message when it ends; meanwhile you can go on. "
                      f"It has at most {_SUBAGENT_MAX_STEPS} steps (its replies), so give it a task that fits.",
    ["task"],
    task={"type": "string", "description": "The complete brief: the goal, where to look, what to do and not do, and "
                                           "what to report back (e.g. file paths and line numbers, source URLs)"},
    name={"type": "string", "description": "A short label for it, e.g. find-auth-code"},
    read_only={"type": "boolean", "description": "true: it may only read and search, never change files "
                                                 "(default false)"})
_ORDERS = ("message", "stop", "pause", "resume")
_CONTROL_SCHEMA = _tool(
    "control_subagent", "Direct a subagent at work, or all of them: message (a correction, news, a changed task: it "
                        "reads it at its next step), stop (at once, when its work is no longer needed or goes wrong: "
                        "what it found so far comes as its report), pause (after its current step) and resume. Do not "
                        "use it to ask how they get on: their reports come by themselves.", ["name", "action"],
    name={"type": "string", "description": "The subagent's name, or \"all\""},
    action={"type": "string", "enum": list(_ORDERS)},
    message={"type": "string", "description": "What to tell it (action message)"})
_SUBAGENT_NOTE = """

**Subagent:** another agent (your caller) gave you this task and sees nothing of your work but your final report. Do the task, staying within it; when it is done, call task_complete with the report as its summary: everything the caller needs (findings with their sources: file paths and line numbers, URLs; what you changed and how you checked it, what you could not do), complete but concise. Messages from your caller or the user may come while you work: follow them, they add to the task or change it. The user reads what you write: answer a message of theirs in a sentence or two, as text along with your next tool call. You have {steps} steps (each reply of yours is one) and must call task_complete before they run out: plan your work to fit them; if it cannot, report what you found and what is left."""


class TempleAgent:
    """The agent: conversation state, streaming LLM calls, command execution,
    context compression and session persistence. All I/O goes to ``self.sink``."""

    COMPLETION_MARKER = "TASKCOMPLETE"
    LOOP_COMPLETE_MARKER = "LOOPCOMPLETE"  # --loop: the whole objective is done, stop iterating
    OUTPUT_TRUNCATION_SENTINEL = "output too long: truncated"
    PROJECT_FILES = ("AGENTS.md", "CLAUDE.md")  # the first one found is added to the system prompt
    MAX_PROJECT_FILE_CHARS = 16000
    FILE_TOOLS = ("read_file", "edit_file", "write_file")
    PLAN_TOOL, SUBAGENT_TOOL, CONTROL_TOOL = "present_plan", "spawn_subagent", "control_subagent"
    # Handled by the agent itself
    AGENT_TOOLS = ("todo", "task_complete", "ask_user", PLAN_TOOL, SUBAGENT_TOOL, CONTROL_TOOL)
    MCP_TOOL = "mcp_call"  # calls the tools of the MCP servers that have too many of them to offer each
    _TODO_MARKS = {"pending": "[ ]", "in_progress": "[>]", "done": "[x]"}
    TODO_REMINDER_STEPS = 3  # steps of tool calls without a todo update before the model is reminded

    @classmethod
    def command_label(cls, name, command: str) -> str:
        """How a tool call shows: file, agent and MCP tools by their summary, commands as `$ command`."""
        return command if name in cls.FILE_TOOLS + cls.AGENT_TOOLS or str(name).startswith("mcp_") else f"$ {command}"

    @classmethod
    def mcp_label(cls, name: str, args: Any) -> str:
        """An MCP call on one line: the tool's name and its arguments."""
        if name == cls.MCP_TOOL and isinstance(args, dict):
            name, args = str(args.get("tool") or name), args.get("arguments")
        return f"{name} {json.dumps(args, ensure_ascii=False)}" if args else name

    def __init__(self, api_base: str, model: str, api_key: str, auto_approve: bool = False,
                 show_thinking: bool = True, command_timeout: int = 120,
                 max_prompt_len: int = DEFAULT_MAX_PROMPT_LEN, max_output_bytes: int = 10240,
                 debug: bool = False, sink: EventSink | None = None, persist_history: bool = False,
                 max_steps: int = 1000, compress_algorithm: str = "context-compressor-llm",
                 compress_target: float = 0.4, fast: bool = False, reasoning_effort: str | None = None,
                 sandbox_enabled: bool = False, sandbox_write_dir: str = "",
                 sandbox_read: list[str] | None = None, sandbox_write: list[str] | None = None,
                 sandbox_ports: list[int] | None = None, session_file: str = "", instance_number: int = 1, verify_command: str = "",
                 auto_approve_reads: bool = True, ask_user: bool = False, time_limit: float = 0,
                 result_format: str = "", no_approver: bool = False, plan_mode: bool = False,
                 subagents: bool = False, read_only: bool = False):
        self.base_url = api_base.rstrip("/")
        self.model = model
        self.api_key = api_key
        self.auto_approve = auto_approve
        self.auto_approve_reads = auto_approve_reads  # read-only commands and read_file run without asking
        self.show_thinking = show_thinking
        self.command_timeout = command_timeout
        self.max_prompt_len = max_prompt_len
        self.asked_prompt_len = 0  # what it was before the model's context window lowered it
        self.max_output_bytes = max_output_bytes
        self.max_tokens = 20000  # completion reservation, sent as the reply cap (see _max_tokens_param)
        self.debug = debug
        self.sink: EventSink = sink if sink is not None else ConsoleSink()
        self.persist_history = persist_history  # run() extends the history instead of resetting it
        self.max_steps = max_steps
        self.compress_algorithm = compress_algorithm  # "context-compressor-llm" or "truncate"
        self.compress_target = compress_target  # fraction of the budget kept after compressing
        self.fast = fast
        self.reasoning_effort = reasoning_effort
        self.sandbox_enabled = sandbox_enabled
        self.sandbox_write_dir = sandbox_write_dir
        # --sandbox-read/-write paths and allowed TCP ports ([]: no network); None: the default limits
        self.sandbox_read, self.sandbox_write, self.sandbox_ports = sandbox_read, sandbox_write, sandbox_ports
        self.sandbox_custom = _custom_limits(sandbox_read, sandbox_write, sandbox_ports)
        self.session_file = session_file  # "" disables persistence
        self.instance_number = instance_number
        self.verify_command = verify_command  # must exit 0 before a completion signal is accepted
        self.ask_user = ask_user  # offer the ask_user tool (it waits for the user: not for unattended runs)
        # seconds per request, 0: none (near the end the model is told to finish)
        self.time_limit = time_limit if time_limit and 0 < time_limit < float("inf") else 0
        self.result_format = result_format  # "", "text" or "json": the task_complete summary is the run's result
        self.no_approver = no_approver  # nobody can approve: only what runs without approval runs
        # Plan mode (--plan, /plan): read-only until the user approves a plan (present_plan); read_only: a
        # read-only subagent's limits for good. _plan_told: the plan mode the model last heard of.
        self.plan_mode = self._plan_told = plan_mode
        self.read_only = read_only
        self.subagents = subagents  # offer spawn_subagent (--subagents, /subagents)
        # A second endpoint for its subagents and swarm agents, e.g. a cheaper one (--agents-api-base, -model and
        # -api-key; "": this agent's), and the last agent started there: the next learns from it (see _equip)
        self.agents_api_base = self.agents_model = self.agents_api_key = ""
        self._last_helper: TempleAgent | None = None
        self._subagents: list[TempleAgent] = []  # the ones running, stopped with this agent
        self._subagent_seq = 0  # subagents started so far: each one's number tags its events
        # Subagents work in the background: the running ones' threads by name. _mail: what reaches the model at
        # its next step, (sender, text): the reports of those that ended ("") and, in a subagent, the messages
        # from "the user" and from its caller ("you"). _news wakes a turn that waits for them (a report, a message
        # from the user, a stop). _asking: one approval or question at a time, this agent's or theirs.
        self._subagent_runs: dict[str, threading.Thread] = {}
        self._mail: list[tuple[str, str]] = []
        self._subagent_lock = threading.Lock()
        self._news = threading.Event()
        self._asking = threading.Lock()
        # Of a subagent or swarm agent: its name, who stopped or paused it (see direct) and what the user told it
        self.name = self.stopped_by = self.paused_by = ""
        self.told: list[str] = []
        self._held_told = False  # it was told that no report comes while it holds all its subagents
        self._images_rejected = False  # the endpoint refused images: they are no longer sent
        self._pending_images: list[tuple[str, dict]] = []  # read_file images, sent after the turn's results
        self._deadline: float | None = None  # this request's --time-limit, as time.monotonic()
        self.plan_pending = ""  # the plan the last request ended on, not approved
        self.final_summary = ""  # the last request's result: its task_complete summary or its final answer
        self._json_rejections = 0  # task_complete summaries refused as not JSON in this request
        self.loop_iteration = 0  # > 0 while run_loop() drives the runs
        self.start_cwd = _safe_cwd() or os.path.expanduser("~")
        self.cwd = self.start_cwd  # where the next command starts: follows the last command's `cd`
        self.todos: list[dict[str, str]] = []  # the model's task list (the todo tool)
        self._todo_quiet = 0  # steps with tool calls since the last todo update (see _todo_reminder)
        self._todo_reminded: list | None = None  # the list as it was at the last reminder
        self.jobs: dict[int, tuple] = {}  # background jobs still to report: n -> (Popen, log path, command)
        self.job_history: dict[int, list] = {}  # every job, for the TUI: n -> [Popen, log path, command, start, end]
        # Files the agent changed: path -> {"before": text before its first change (None: it did
        # not exist, False: binary or too large), "mode": its permissions then (0: not known), "via":
        # "file", "bash" or "mcp", "stat": what _stat gave after its last change}. What commands and
        # MCP tools change is found with git status around each, or by looking at all the files where
        # there is no repository (AIC_TRACK_CHANGES=0 turns that off).
        self.changes: dict[str, dict] = {}
        # What /undo goes by: an entry per request (see _checkpoint), each with the files it changed first
        # changed as they were before that. Nothing is taken out of it: an undo is an entry too.
        self.checkpoints: list[dict[str, Any]] = []
        self.track_changes = _env_bool("AIC_TRACK_CHANGES", True)
        self._dirty_text: dict[str, tuple] = {}  # files' text before a command: path -> (stat, text)
        self._git_excluded: dict[str, tuple] = {}  # repo root -> untracked directories too large to watch
        self._modes: tuple = (None, {})  # _git_modes of the last commit asked for
        self._unwatched: set[str] = set()  # directories outside a repository with too many files to look at
        self.last_reply: dict[str, Any] = {}  # the last agent-loop reply: finish reason, tokens, speed
        self.selected_at = 0.0  # when the TUI last showed this session's tab (the latest reopens on screen)
        self.pane = ""  # the TUI's right-panel tab for this session (status, shell or tools)
        self._job_count = self._output_count = 0
        self._scratch: str | None = None  # temp dir for the cwd file, saved outputs and job logs
        self._ro_layer: int | None = None  # while read-only, its commands' Landlock layer (see _read_only_layer)
        self._ro_layer_tried = False
        self.command_env: dict[str, str] = {}  # added to its commands' environment (a swarm's TMPDIR and tag)

        self.conversation_history: list[dict[str, Any]] = []
        self.session_id = _new_session_id()
        self.step_count = 0
        self.usage_totals = {"input_tokens": 0, "output_tokens": 0, "cached_tokens": 0, "billable_tokens": 0}
        self.initial_prompt = ""
        self.task_summary = ""
        # The background title summarizer makes its own LLM call; tests driving a
        # scripted fake client disable it so it cannot consume scripted turns.
        self.task_summary_enabled = True
        self.stop_event = threading.Event()
        self.resume_event = threading.Event()  # cleared while paused (see pause)
        self.resume_event.set()
        self.suggestion_queue: queue.Queue = queue.Queue()
        self._session_write_lock = threading.RLock()
        self._save_warned = False  # a failed session save was reported (see save_session)
        self._active_streams: set = set()
        self._summary_generation = 0
        self._current_request: dict | None = None
        self._started_banner_shown = False
        self._command_started = 0.0
        self._send_reasoning = True  # off once an endpoint rejects reasoning_content in requests
        self._effort_rejected = False  # set once an endpoint rejects reasoning_effort
        self._effort_instead: dict[str, str] = {}  # an effort the endpoint does not know: the one it gets
        self.sampling: dict[str, int | float | None] = {k: None for k in _SAMPLING}  # see _SAMPLING
        self.sampling["temperature"] = _env_float("AIC_TEMPERATURE_TOOL", 0.7)
        self._sampling_rejected: set[str] = set()  # settings an endpoint refused (e.g. o-series temperature)
        self._token_param: str | None = ""  # the reply-cap parameter an endpoint asked for ("": by model name)
        self._token_ratio: float | None = None  # server tokens per estimated token (see _calibrate)
        self._client = None  # made on first use (see client)
        self.tool_schemas, self.loop_tool_schemas, self.ask_schema = self._tool_schemas()
        self.mcp: McpServers | None = None  # shared by all the agents of a run
        self.mcp_reads_only = False  # a swarm's agents: a server could write outside their workspace
        self._mcp_offer: tuple = (None, [])  # _mcp_schemas() for a version of the tools and a context length
        # Set by a Swarm on its agents: tools of its own (name -> (schema, handler(args))), a call at each
        # step's start (the chat's news), a system-prompt note, and a refusal of task_complete ("" accepts).
        self.extra_tools: dict[str, tuple[dict, Any]] = {}
        self.on_step = self.finish_check = None
        self.swarm_note = ""
        self.swarm: Swarm | None = None  # this agent's latest swarm (run_swarm), for the TUI

    def _tool_schemas(self) -> tuple[list[dict], list[dict], dict]:
        """The tools offered to the model: (the usual ones, the --loop ones, ask_user)."""
        tool = _tool
        path = {"type": "string", "description": "File path, relative to the working directory or absolute"}
        tool_schemas = [
            tool("execute_bash", f"Execute a shell command ({_SHELL_NAME}). The working directory carries over "
                                 f"between calls.", ["command"],
                 command={"type": "string", "description": "The command to execute"},
                 background={"type": "boolean", "description": "Run it in the background and return at once "
                             "(servers, watchers, long builds): its output goes to a log file and you are told "
                             "when it exits (default false)"}),
            tool("read_file", "Read a text file, or look at an image (PNG, JPEG, GIF, WebP: a photo, a scan, a "
                              "chart, a screenshot). Lines come back numbered as 'N<TAB>text'; the number prefix is not part of "
                              "the file. Long files are cut: continue with offset.", ["path"], path=path,
                 offset={"type": "integer", "description": "First line to return, 1-based (default 1)"},
                 limit={"type": "integer", "description": "Maximum number of lines (default 2000)"}),
            tool("edit_file", "Replace an exact string in a file. old_string must match the file exactly "
                              "(whitespace and indentation included, no line-number prefixes) and occur exactly "
                              "once unless replace_all is true: include enough surrounding lines to make it "
                              "unique.", ["path", "old_string", "new_string"], path=path,
                 old_string={"type": "string", "description": "The exact text to replace"},
                 new_string={"type": "string", "description": "The replacement text"},
                 replace_all={"type": "boolean", "description": "Replace every occurrence (default false)"}),
            tool("write_file", "Create or overwrite a file with the given content (parent directories are "
                               "created).", ["path", "content"], path=path,
                 content={"type": "string", "description": "The complete new file content, as text (for a JSON file: the JSON text)"}),
            tool("todo", "Replace your task list: send every item each time, with exactly one in_progress. Keep "
                         "it current: as soon as you finish an item, mark it done and the next one in_progress, "
                         "in the same turn as your next tool call (one update per item, not one at the end). It "
                         "is shown to the user and shown back to you after the context is compacted.", ["items"],
                 items={"type": "array", "items": {"type": "object", "required": ["text", "status"], "properties": {
                     "text": {"type": "string"},
                     "status": {"type": "string", "enum": list(self._TODO_MARKS)}}}}),
        ]
        finish = ("Finish the task, once everything is done and verified. Call it on its own, never alongside "
                  "other tool calls.")
        summary = {"type": "string", "description": {
            "text": "The complete result the task asks for, in full and in the form it asks for: it is the output "
                    "of this run, read by someone who sees nothing else",
            "json": "The result the task asks for as one JSON value (an object or an array) and nothing else: no "
                    "prose and no code fence. It is the output of this run, parsed as JSON",
        }.get(self.result_format, "A short report for the user: what was done and how it was verified")}
        tool_schemas.append(tool("task_complete", finish, ["summary"], summary=summary))
        loop_tool_schemas = tool_schemas[:-1] + [tool(  # --loop: is the whole objective done?
            "task_complete", finish, ["summary", "objective_complete"], summary=summary,
            objective_complete={"type": "boolean", "description": "True only if the ENTIRE objective of the "
                                "prompt is complete and verified with nothing left to do; false when this "
                                "iteration's item is done but work remains"})]
        ask_schema = tool(
            "ask_user", "Ask the user a question and wait for the answer. Use it only when you cannot reasonably "
                        "go on without them: an ambiguous requirement, a choice only they can make, missing access "
                        "or credentials. Otherwise decide yourself and keep working.", ["question"],
            question={"type": "string", "description": "The question, with the options you see if there are any"})
        return tool_schemas, loop_tool_schemas, ask_schema

    @property
    def client(self):
        """The API client, made on first use: a tab restored but never used does
        not pay for it (loading the CA certificates takes tens of ms)."""
        if self._client is None:  # (retries are done here, stop-aware, with backoff; not in the SDK)
            self._client = _client(api_key=self.api_key, base_url=self.base_url)
        return self._client

    @client.setter
    def client(self, value) -> None:
        self._client = value

    def pause(self, paused: bool = True):
        """Hold the run before its next LLM call (the current step finishes) or let it go on, and all that work
        for it; its conversation, step count and reasoning stay as they are."""
        (self.resume_event.clear if paused else self.resume_event.set)()
        self.direct("pause" if paused else "resume", list(self.team().values()))

    @property
    def paused(self) -> bool:
        return not self.resume_event.is_set()

    def _wait_if_paused(self, step: int):
        if self.paused and not self.stop_event.is_set():
            self._status("paused", step)
            self._log("[PAUSED] The agent is paused; resume it to go on.", style="yellow")
            self.resume_event.wait()
            if not self.stop_event.is_set():
                self._log("[RESUMED]", style="yellow")

    def _status(self, phase: str, step: int | None = None, **extra) -> None:
        self.sink.emit("STATUS_UPDATE", {"step": self.step_count if step is None else step,
                                         "max_steps": self.max_steps, "phase": phase, **extra})

    def _log(self, message: str, style: str = ""):
        self.sink.emit("LOG", {"text": message, "style": style})

    def _log_error(self, message: str):
        self.sink.emit("ERROR", {"text": message})

    def request_stop(self):
        """Stop the run: commands are killed and a pending LLM stream is closed."""
        self.stop_event.set()
        self.resume_event.set()  # a paused run wakes up to stop
        self._news.set()  # (and one waiting for its subagents)
        for sub in list(self._subagents):
            sub.request_stop()
        for stream in list(self._active_streams):
            _hang_up(getattr(stream, "response", stream))

    # --- The agents at work for this one --------------------------------------

    def team(self) -> dict[str, TempleAgent]:
        """The agents at work for this one, by name: its subagents, or its swarm's."""
        members = list(self.swarm.members.values()) if self.swarm else []
        agents = [*self._subagents, *(m["agent"] for m in members if m["state"] == "running")]
        return {agent.name: agent for agent in agents if not agent.stop_event.is_set()}

    def named(self, who: str) -> list[TempleAgent]:
        """Those of the team called *who*: a name, the start of only one, or "all" (but a swarm's orchestrator)."""
        team, who = self.team(), _slug(who)
        if who == "all":
            return [agent for name, agent in team.items() if name != "orchestrator"]
        found = [team[who]] if who in team else [team[name] for name in team if who and name.startswith(who)]
        return found if len(found) == 1 else []

    def direct(self, action: str, agents: list[TempleAgent], text: str = "", by: str = "the user") -> None:
        """Have *agents* of the team do one of _ORDERS (message: *text*). *by* reads as it will in a report to this
        agent: "you", when the order is its own."""
        if action == "message" and self.swarm and self.swarm.running:
            try:
                self.swarm.post("user", " ".join(f"@{agent.name}" for agent in agents) + f" {text}")
            except OSError as exc:
                raise ValueError(f"The swarm's chat cannot be written: {exc}") from exc
            return
        for agent in agents:
            if action == "message":
                with agent._subagent_lock:
                    agent._mail.append((by, text))
            elif action == "stop":
                agent.stopped_by = by
                agent.request_stop()
            else:
                if by == "the user" or not agent.paused:  # (what the user paused stays theirs to resume)
                    agent.paused_by = by
                agent.pause(action == "pause")

    def addressed(self, text: str) -> tuple[list[TempleAgent], str]:
        """The agents at work that *text* names at its start (@name, @all), and what follows."""
        agents: list[TempleAgent] = []
        while (m := re.match(r"@([\w-]+)[,:]?(?:\s+|$)", text)) and (found := self.named(m[1])):
            agents, text = agents + [agent for agent in found if agent not in agents], text[m.end():]
        return agents, text

    def order(self, line: str) -> tuple[str, list[str], str] | None:
        """Carry out a line that the user typed for the agents at work: "@name text" (several names, "@all"), or
        /stop, /pause, /resume with names (without any: this agent and all of them). Returns (action, names,
        text), or None for any other line, which is for this agent. ValueError: why it could not."""
        word, _, rest = line.strip().partition(" ")
        if action := _USER_ORDERS.get(word.lower(), ""):
            agents, text, names = [], "", rest.replace(",", " ").split()
            for name in names:
                if not (found := self.named(name)):
                    team = ", ".join(self.team())
                    raise ValueError(f"No agent at work is called {name}: there " + (
                        f"{'are' if ',' in team else 'is'} {team}." if team else "are no subagents at work."))
                agents += [agent for agent in found if agent not in agents]
            if not names:
                (self.request_stop if action == "stop" else lambda: self.pause(action == "pause"))()
        else:
            action, (agents, text) = "message", self.addressed(line.strip())
            if not agents:
                return None
            if not text:
                raise ValueError(f"Write the message after the name: {line.strip()} …")
        self.direct(action, agents, text)
        return action, [agent.name for agent in agents], text

    # --- Token accounting ---------------------------------------------------

    def _estimate_message_tokens(self, msg: dict[str, Any]) -> int:
        """~3 characters per token plus per-message and per-tool-call overhead.
        Deliberately conservative so compression triggers before the server's
        window overflows; exact numbers come from the API usage stats."""
        total = 4
        content = msg.get("content")
        if isinstance(content, str):
            total += max(1, len(content) // 3)
        elif isinstance(content, list):
            for part in content:
                if isinstance(part, dict) and part.get("text"):
                    total += max(1, len(part["text"]) // 3)
            total += _IMAGE_TOKENS * _image_count(msg)
        if isinstance(msg.get("reasoning_content"), str):
            total += len(msg["reasoning_content"]) // 3
        for tc in msg.get("tool_calls") or []:
            fn = tc.get("function") or {}
            total += max(1, len(fn.get("name") or "") // 3)
            total += max(1, len(str(fn.get("arguments") or "")) // 3)
        return total

    def _estimate_input_tokens(self, messages: list[dict[str, Any]]) -> int:
        return sum(self._estimate_message_tokens(m) for m in messages)

    @staticmethod
    def _schema_tokens(tools) -> int:
        return len(json.dumps(tools)) // 3 if tools else 0

    def _calibrate(self, prompt_tokens: int, params: dict) -> None:
        """Learn how the server's tokenizer compares with the estimate, from the
        exact prompt size of an agent-loop call (its tool schemas included)."""
        if prompt_tokens < 1000:  # too small to tell the tokenizer from the overhead
            return
        estimate = self._estimate_input_tokens(params["messages"]) + self._schema_tokens(params.get("tools"))
        self._token_ratio = min(3.0, max(0.5, prompt_tokens / max(1, estimate)))

    def _emit_token_usage(self, input_tokens: int, output_tokens: int, cached: int = 0,
                          estimate: bool = False, tokens_per_sec: float | None = None) -> None:
        """Report usage; exact (non-estimate) numbers also accumulate the
        persisted totals. Prompt-cached tokens are not counted as billable."""
        self.sink.emit("TOKEN_USAGE", {"input_tokens": input_tokens, "output_tokens": output_tokens,
                                       "cached_tokens": cached, "estimate": estimate,
                                       "tokens_per_sec": tokens_per_sec})
        if estimate:
            return
        with self._session_write_lock:  # the title summarizer reports from another thread
            self.usage_totals["input_tokens"] += input_tokens
            self.usage_totals["output_tokens"] += output_tokens
            self.usage_totals["cached_tokens"] += cached
            self.usage_totals["billable_tokens"] += max(0, input_tokens - cached) + output_tokens

    @staticmethod
    def _extract_cached_tokens(usage) -> int:
        """Prompt-cache hits: OpenAI, DeepSeek and Anthropic name the field differently."""
        details = getattr(usage, "prompt_tokens_details", None)
        return (getattr(details, "cached_tokens", 0) or getattr(usage, "prompt_cache_hit_tokens", 0)
                or getattr(usage, "cache_read_input_tokens", 0) or 0)

    # --- Session persistence -------------------------------------------------

    def session_snapshot(self, reason: str = "") -> dict[str, Any]:
        """The session file document; ``messages`` is the live history verbatim."""
        messages = list(self.conversation_history)
        at = {id(m): i for i, m in enumerate(messages)}

        def saved(before):  # (a large text would be written again at every step)
            return False if isinstance(before, str) and len(before) > 256 * 1024 else before

        def known(path: str, before) -> bool:  # True: the text "changes" has for this file
            return isinstance(before, str) and before is self.changes.get(path, {}).get("before")
        return {
            "aic_session_version": _SESSION_VERSION,
            "session_id": self.session_id,
            "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "reason": reason,
            "model": self.model,
            "api_base": self.base_url,
            "cwd": self.cwd,
            "todos": list(self.todos),
            "plan_mode": self.plan_mode,
            "selected_at": self.selected_at,
            "pane": self.pane,
            "changes": {path: {**c, "before": saved(c["before"])} for path, c in list(self.changes.items())},
            "checkpoints": [{**cp, "request": at.get(id(cp["request"])), "files": {
                path: known(path, before) or saved(before) for path, before in list(cp["files"].items())}}
                for cp in list(self.checkpoints)],
            "instance_number": self.instance_number,
            "step_count": self.step_count,
            "usage": dict(self.usage_totals),
            "initial_prompt": self.initial_prompt,
            "task_summary": self.task_summary,
            "messages": messages,
        }

    def save_session(self, reason: str = "") -> bool:
        """Atomically mirror the history to ``self.session_file``. Never raises:
        persistence must not break the agent."""
        if not self.session_file:
            return False
        try:
            with self._session_write_lock:
                write_session_file(self.session_file, self.session_snapshot(reason))
            return True
        except Exception as exc:
            if self.debug or not self._save_warned:  # once: it fails at every step after that
                self._save_warned = True
                self._log(f"[SESSION] Could not save {self.session_file}: {exc}"
                          + ("" if self.debug else " (further failures are not shown)"), style="yellow")
            return False

    def archive_session(self, reason: str) -> bool:
        """Put a copy of the conversation away for /sessions (nothing without one, or without persistence).
        False when that fails."""
        if self.session_file and any(m.get("role") == "user" for m in self.conversation_history):
            try:
                write_session_file(archive_path(self.session_file, self.session_id), self.session_snapshot(reason))
            except Exception as exc:
                self._log(f"[SESSION] The conversation could not be kept for /sessions: {exc}", style="yellow")
                return False
        return True

    @staticmethod
    def _merge_assistant_runs(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Merge consecutive assistant messages (APIs reject them) without losing
        the text or tool calls of either."""
        out: list[dict[str, Any]] = []
        for msg in messages:
            if out and msg.get("role") == "assistant" and out[-1].get("role") == "assistant":
                prev = out[-1]
                texts = [t for t in (_content_text(prev.get("content")), _content_text(msg.get("content")))
                         if t.strip()]
                merged = {**prev, **msg, "content": "\n\n".join(texts)}
                calls = list(prev.get("tool_calls") or []) + list(msg.get("tool_calls") or [])
                if calls:
                    merged["tool_calls"] = calls
                else:
                    merged.pop("tool_calls", None)
                out[-1] = merged
            else:
                out.append(msg)
        return out

    def _repair_loaded_history(self, messages: list) -> tuple[list[dict[str, Any]], list[str]]:
        """Make a loaded (possibly hand-edited) message list safe to send.

        Drops malformed entries and orphan tool results, guarantees a leading
        system prompt, collapses stacked continuation prompts and empty turns,
        merges consecutive assistants and answers tool calls left dangling by a
        crash with a "not re-executed" notice. A trailing assistant answer is
        kept: it is the previous run's final reply.
        """
        notes: list[str] = []
        cleaned: list[dict[str, Any]] = []
        known_ids: set = set()
        for msg in messages:
            if not isinstance(msg, dict):
                notes.append("dropped a non-object message entry")
                continue
            role = msg.get("role")
            if role not in _VALID_ROLES:
                notes.append(f"dropped a message with invalid role {role!r}")
                continue
            if role == "tool" and msg.get("tool_call_id") not in known_ids:
                notes.append("dropped a tool message without a matching tool call")
                continue
            if role == "assistant":
                known_ids.update(tc["id"] for tc in msg.get("tool_calls") or []
                                 if isinstance(tc, dict) and tc.get("id"))
                if _is_empty_assistant(msg):
                    notes.append("dropped an empty assistant message")
                    continue
            if _is_continuation(msg) and cleaned and _is_continuation(cleaned[-1]):
                notes.append("collapsed a duplicate continuation prompt")
                continue
            cleaned.append(msg)
        if not cleaned or cleaned[0].get("role") != "system":
            cleaned.insert(0, {"role": "system", "content": self.get_system_prompt()})
            notes.append("prepended a fresh system prompt")
        cleaned = self._merge_assistant_runs(cleaned)
        cleaned, moved = self._results_after_calls(cleaned)
        notes += moved
        last = next((i for i in range(len(cleaned) - 1, -1, -1) if cleaned[i].get("role") == "assistant"), 0)
        answered = [m.get("tool_call_id") for m in cleaned[last + 1:] if m.get("role") == "tool"]
        end = last + 1 + len(answered)  # (only the last turn's: servers may use the same ids in every turn)
        for tc in cleaned[last].get("tool_calls") or []:
            tcid = tc.get("id") if isinstance(tc, dict) else None
            if not tcid or tcid in answered:
                continue
            fn = (tc.get("function") or {}).get("name") or "unknown function"
            cleaned.insert(end, self._tool_result(
                tcid, f"[SESSION RECOVERED] This tool call ({fn}) was issued in a previous "
                      f"Temple Agent session that ended before its result was recorded, so it was "
                      f"NOT re-executed. Do not assume it had any effect; verify the current state "
                      f"before retrying it."))
            end += 1
            notes.append(f"closed an unanswered tool call ({fn})")
        return cleaned, notes

    @staticmethod
    def _results_after_calls(messages: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[str]]:
        """Each assistant turn's tool results right after it, then the other messages found among
        them (a suggestion as versions before 2.0 saved it, a hand edit); a tool result outside its
        turn is dropped (its call then goes too): APIs reject one that does not directly follow its
        call. Returns (messages, notes)."""
        out: list[dict[str, Any]] = []
        notes: list[str] = []
        i = 0
        while i < len(messages):
            msg = messages[i]
            i += 1
            if msg.get("role") == "tool":  # (a turn's own results are taken with it, below)
                notes.append("dropped a tool result that did not follow its call")
                continue
            out.append(msg)
            ids = {tc.get("id") for tc in msg.get("tool_calls") or [] if isinstance(tc, dict)}
            if msg.get("role") != "assistant" or not ids:
                continue
            start = i
            while i < len(messages) and messages[i].get("role") != "assistant":
                i += 1
            turn = messages[start:i]
            results = [m for m in turn if m.get("role") == "tool" and m.get("tool_call_id") in ids]
            others = [m for m in turn if m.get("role") != "tool"]
            if len(results) + len(others) < len(turn):
                notes.append("dropped a tool result that did not follow its call")
            if any(a is not b for a, b in zip(results + others, turn)):
                notes.append("moved messages that sat between a turn's tool results after them")
            out += results + others
        return out, notes

    def load_session(self, notify: bool = True) -> bool:
        """Restore the history, id, counters and title from ``self.session_file``.
        Returns True when messages were restored; a missing file is a quiet fresh start."""
        if not self.session_file:
            return False
        data, err = read_session_file(self.session_file)
        if err:  # keep the unreadable file aside instead of destroying it
            backup = f"{self.session_file}.corrupt.{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            try:
                os.replace(self.session_file, backup)
                moved = f"; original moved to {backup}"
            except OSError:
                moved = ""
            self._log(f"[SESSION] Ignoring unreadable session file {self.session_file} ({err}){moved}", style="yellow")
            return False
        return self.restore_session(data or {}, notify)

    def restore_session(self, data: dict[str, Any], notify: bool = False) -> bool:
        """Go on with the conversation of a session document (load_session, or one of /sessions)."""
        messages = data.get("messages")
        if not isinstance(messages, list) or not messages:
            if data and notify:
                self._log(f"[SESSION] {self.session_file} has no messages to restore", style="yellow")
            return False
        restored, notes = self._repair_loaded_history(messages)
        if notes:
            self._log(f"[SESSION] Repaired the saved history: {'; '.join(dict.fromkeys(notes))}.", style="yellow")
        self.conversation_history = restored
        self.persist_history = True
        if isinstance(data.get("session_id"), str) and data["session_id"]:
            self.session_id = data["session_id"]
        if isinstance(data.get("step_count"), int) and data["step_count"] >= 0:
            self.step_count = data["step_count"]
        usage = data.get("usage")
        if isinstance(usage, dict):
            for key in self.usage_totals:
                if isinstance(usage.get(key), int) and usage[key] >= 0:
                    self.usage_totals[key] = usage[key]
        self.initial_prompt = data.get("initial_prompt") or ""
        self.task_summary = data.get("task_summary") or ""
        if isinstance(data.get("cwd"), str) and os.path.isdir(data["cwd"]):
            self.cwd = data["cwd"]
        self.todos = self.normalize_todos(data.get("todos")) or []
        self._plan_told = data.get("plan_mode") is True  # (--plan turns it on, a saved plan mode stays on)
        self.plan_mode = self.plan_mode or self._plan_told
        selected = data.get("selected_at")
        self.selected_at = float(selected) if isinstance(selected, (int, float)) else 0.0
        self.pane = str(data.get("pane") or "")
        changes = data.get("changes")
        self.changes = {path: {"before": c.get("before"), "via": str(c.get("via") or "file"),
                               "stat": tuple(c["stat"]) if isinstance(c.get("stat"), list) else None,
                               "mode": c["mode"] if isinstance(c.get("mode"), int) else 0}
                        for path, c in (changes.items() if isinstance(changes, dict) else ())
                        if isinstance(c, dict) and isinstance(c.get("before"), (str, type(None), bool))}
        self._load_checkpoints(data.get("checkpoints"), messages)
        if notify:
            self._log(f"[SESSION] Restored {_count(len(restored), 'message')} from {os.path.basename(self.session_file)} "
                      f"(session {self.session_id}, step {self.step_count})", style="green")
            last = restored[-1]
            if last.get("role") == "assistant":
                text = _content_text(last.get("content")).strip()
                if last.get("tool_calls"):
                    text = "tool call: " + ", ".join((tc.get("function") or {}).get("name") or "?"
                                                     for tc in last["tool_calls"] if isinstance(tc, dict))
                if text:
                    self._log(f"[SESSION] Last assistant message: {text[:197] + '...' if len(text) > 200 else text}",
                              style="cyan")
        return True

    def discard_session(self, reason: str = "discarded"):
        """Forget the conversation (/clear, /new) and overwrite the session file,
        so the next startup does not resurrect it."""
        self.conversation_history, self.todos, self.cwd = [], [], self.start_cwd
        self.changes, self._dirty_text, self.last_reply, self.checkpoints = {}, {}, {}, []
        # Jobs still running stay on the Status pane (and are stopped at exit), but their
        # exit is not reported into the new conversation, which never started them.
        self.jobs = {}
        self.job_history = {n: job for n, job in self.job_history.items() if job[0].poll() is None}
        self.step_count = 0
        self.initial_prompt = self.task_summary = ""
        self.usage_totals = dict.fromkeys(self.usage_totals, 0)
        self.session_id = _new_session_id()
        self.save_session(reason)

    def _dump_conversation_history(self):
        """--debug: write the full history to ~/.aic (or AIC_DEBUG_DUMP_DIR, or
        the temp dir when the sandbox forbids both) under a unique name."""
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        lines = [f"Conversation history dump at {datetime.now().isoformat()}",
                 f"Total messages: {len(self.conversation_history)}",
                 f"Estimated tokens: {self._estimate_input_tokens(self.conversation_history)} "
                 f"(max prompt length {self.max_prompt_len})", "=" * 80, ""]
        for i, msg in enumerate(self.conversation_history):
            lines.append(f"--- Message {i} (role: {msg.get('role', 'unknown')}) ---")
            if msg.get("tool_call_id"):
                lines.append(f"tool_call_id: {msg['tool_call_id']}")
            if msg.get("tool_calls"):
                lines.append(f"tool_calls: {json.dumps(msg['tool_calls'], indent=2)}")
            content = _content_text(msg.get("content"))
            lines += [f"content ({len(content)} chars):", content, ""]
        dirs = [os.environ.get("AIC_DEBUG_DUMP_DIR") or os.path.expanduser("~/.aic"),
                os.path.dirname(self.session_file) if self.session_file else "", "/tmp"]
        for base in filter(None, dirs):
            path = os.path.join(base, f"commander-debug-{self.session_id}-{stamp}.txt")
            try:
                os.makedirs(base, exist_ok=True)
                with open(path, "w", encoding="utf-8") as f:
                    f.write("\n".join(lines))
                self._log(f"[DEBUG DUMP] Conversation history dumped to {path}", style="dim")
                return
            except OSError:
                continue

    # --- Context compression -------------------------------------------------

    EOCC_THRESHOLD = 0.75  # eocc compacts at this share of the window: the rest is for the recap (and any reply)
    _prompt_refused = False  # by the server, as too long: this compaction is for that

    def _reply_cap(self) -> int:
        """The reply cap sent and reserved out of the window: max_tokens, at most half
        the window (a cap as large as the window would leave the prompt no room)."""
        share = 1 - self.EOCC_THRESHOLD if self.compress_algorithm == "eocc" else 0.5
        return max(1, min(self.max_tokens, int(self.max_prompt_len * share)))

    def _prompt_budget(self) -> int:
        """Tokens the prompt may use: the window minus the completion reservation
        (only models that are sent a reply cap reserve it); with eocc, its threshold."""
        budget = self.max_prompt_len - self._reply_cap() if self._max_tokens_param() else self.max_prompt_len
        if self.compress_algorithm == "eocc":
            budget = min(budget, int(self.max_prompt_len * self.EOCC_THRESHOLD))
        return max(0, budget)

    def _openai_style(self) -> bool:
        """OpenAI model names (gpt-oss aside, which vLLM/llama.cpp serve): no max_tokens, no extra_body."""
        return "gpt" in self.model and "gpt-oss" not in self.model

    def _max_tokens_param(self) -> str | None:
        """The parameter that caps a reply: max_tokens, max_completion_tokens once an
        endpoint asked for it, or None (not sent): OpenAI names, or after a rejection."""
        if self._token_param != "":
            return self._token_param
        return None if self._openai_style() else "max_tokens"

    def _protected_messages(self) -> list[dict[str, Any]]:
        """Messages compression must keep verbatim: the system prompt, the first
        user instruction and the request that started the current run."""
        hist = self.conversation_history
        keep = [hist[0]] if hist and hist[0].get("role") == "system" else []
        first_user = next((m for m in hist if m.get("role") == "user"), None)
        for msg in (first_user, self._current_request):
            if msg is not None and any(msg is m for m in hist) and not any(msg is k for k in keep):
                keep.append(msg)
        return keep

    def _context_compress(self, force: bool = False):
        """Compress the history when it exceeds the prompt budget, dispatching to
        ``_compress_<algorithm>``. *force* compresses even under budget (used
        after the server rejected a prompt as too long). True when it compressed."""
        budget = self._prompt_budget()
        if self._token_ratio:  # in estimate units, leaving room for the tool schemas the ratio was measured with
            budget = max(1, int(budget / self._token_ratio) - self._schema_tokens(self._tools()))
        total_tokens = self._estimate_input_tokens(self.conversation_history)
        if force:
            budget = max(1, min(budget, int(total_tokens * 0.75)))
        elif total_tokens <= budget:
            return
        self._prompt_refused = force
        self._status("compressing")
        algorithm = getattr(self, f"_compress_{self.compress_algorithm.replace('-', '_')}", None)
        if algorithm is None:
            self._log(f"[COMPRESS] Unknown context-compression algorithm '{self.compress_algorithm}'. "
                      f"Falling back to 'truncate'.", style="yellow")
            algorithm = self._compress_truncate
        if algorithm(budget, total_tokens) is False:  # nothing changed
            return
        for cp in self.checkpoints:  # /undo puts back only the files from here on
            cp["request"] = None
        return True

    def _compress_truncate(self, budget: int, total_tokens: int):
        """Condense old tool outputs, then drop the oldest unprotected messages,
        each pass stopping once the history fits ``compress_target`` of the
        budget (headroom, so the next steps do not re-trigger compression)."""
        target = max(1, int(budget * self.compress_target))
        self._log(f"[COMPRESS] Using 'truncate': ~{total_tokens} tokens exceed the budget ({budget}); "
                  f"keeping ~{target} ({int(self.compress_target * 100)}% of the budget).", style="yellow")
        condensed = dropped = 0
        assistants = [m for m in self.conversation_history if m.get("role") == "assistant"]
        for msg in assistants[:-1]:  # old reasoning is the cheapest thing to lose
            if total_tokens <= target:
                break
            if msg.get("reasoning_content"):
                before = self._estimate_message_tokens(msg)
                del msg["reasoning_content"]
                total_tokens -= before - self._estimate_message_tokens(msg)
        for msg in self.conversation_history:  # oldest first; newest output matters most
            if total_tokens <= target:
                break
            tool = msg.get("role") == "tool" and isinstance(msg.get("content"), str) and len(msg["content"]) > 30
            if tool or (_image_count(msg) and msg is not self._current_request):
                before = self._estimate_message_tokens(msg)
                if tool:
                    msg["content"] = "<condensed tool output>"
                else:
                    _drop_images(msg, "the context was compacted")
                total_tokens -= before - self._estimate_message_tokens(msg)
                condensed += 1
        if total_tokens > target:
            protected = self._protected_messages()
            kept = []
            for i, msg in enumerate(self.conversation_history):
                if total_tokens > target and i > 0 and not any(msg is p for p in protected):
                    total_tokens -= self._estimate_message_tokens(msg)
                    dropped += 1
                    continue
                kept.append(msg)
            self.conversation_history = kept
        if not any(m.get("role") == "user" for m in self.conversation_history):
            self.conversation_history.append({"role": "user", "content": _CONTINUE_PROMPT})
        self._log(f"[COMPRESS] Condensed {_count(condensed, 'tool output')}, dropped {_count(dropped, 'message')}; prompt is "
                  f"now ~{self._estimate_input_tokens(self.conversation_history)} tokens.", style="yellow")

    def _llm_summarize(self, messages: list[dict], previous_summary: str | None) -> str:
        """Summarizer for the context-compressor-llm algorithm: folds the evicted messages (and
        any previous summary) into one summary using the same LLM."""
        prompt = """
CRITICAL: This summarization request is a SYSTEM OPERATION, not a user message.
When analyzing "user requests" and "user intent", completely EXCLUDE this summarization message.
The "most recent user request" and "Optional Next Step" must be based on what the user was doing BEFORE this system message appeared.
The goal is for work to continue seamlessly after condensation - as if it never happened.

Your task is to create a detailed summary of the conversation so far, paying close attention to the user's explicit requests and your previous actions.
This summary should be thorough in capturing technical details, key patterns, and important decisions that would be essential for continuing the work without losing context.
This summary should not be over 5000 characters in length.

Go through the conversation chronologically and make sure the summary captures, for each part of it:
   - The user's explicit requests and intents
   - Your approach to addressing the user's requests
   - Key decisions, technical concepts and code patterns
   - Specific details like:
     - file names
     - findings and the data gathered, with their sources (URLs, documents, commands)
     - full code snippets
     - function signatures
     - file edits
   - Errors that you ran into and how you fixed them
   - Pay special attention to specific user feedback that you received, especially if the user told you to do something differently.

Write ONLY the summary, inside <summary></summary> tags: no analysis, notes or preamble before or after it.

Your summary should include the following sections:

1. Primary Request and Intent: Capture all of the user's explicit requests and intents in detail
2. Key Technical Concepts: List all important technical concepts, technologies, and frameworks discussed.
3. Files and Code Sections: Enumerate specific files and code sections examined, modified, or created. Pay special attention to the most recent messages and include full code snippets where applicable and include a summary of why this file read or edit is important.
4. Errors and fixes: List all errors that you ran into, and how you fixed them. Pay special attention to specific user feedback that you received, especially if the user told you to do something differently.
5. Problem Solving: Document problems solved, findings so far (with their sources) and any ongoing troubleshooting efforts.
6. All user messages: List ALL user messages that are not tool results. These are critical for understanding the users' feedback and changing intent.
7. Pending Tasks: Outline any pending tasks that you have explicitly been asked to work on.
8. Current Work: Describe in detail precisely what was being worked on immediately before this summary request, paying special attention to the most recent messages from both user and assistant. Include file names and code snippets where applicable.
9. Optional Next Step: List the next step that you will take that is related to the most recent work you were doing. IMPORTANT: ensure that this step is DIRECTLY in line with the user's most recent explicit requests, and the task you were working on immediately before this summary request. If your last task was concluded, then only list next steps if they are explicitly in line with the users request. Do not start on tangential requests or really old requests that were already completed without confirming with the user first.

If there is a next step, include direct quotes from the most recent conversation showing exactly what task you were working on and where you left off. This should be verbatim to ensure there's no drift in task interpretation.

Here's an example of how your output should be structured:

<example>
<summary>
1. Primary Request and Intent:
   [Detailed description]

2. Key Technical Concepts:
   - [Concept 1]
   - [Concept 2]
   - [...]

3. Files and Code Sections:
   - [File Name 1]
      - [Summary of why this file is important]
      - [Summary of the changes made to this file, if any]
      - [Important Code Snippet]
   - [File Name 2]
      - [Important Code Snippet]
   - [...]

4. Errors and fixes:
   - [Detailed description of error 1]:
      - [How you fixed the error]
      - [User feedback on the error if any]
   - [...]

5. Problem Solving:
   [Description of solved problems and ongoing troubleshooting]

6. All user messages:
   - [Detailed non tool use user message]
   - [...]

7. Pending Tasks:
   - [Task 1]
   - [Task 2]
   - [...]

8. Current Work:
   [Precise description of current work]

9. Optional Next Step:
   [Optional Next step to take]

</summary>
</example>

Please provide your summary based on the conversation so far, following this structure and ensuring precision and thoroughness in your response.
Remember to not exceed 5000 characters, its very important that the summary to be concise.
"""
        # The original task anchors the summary even when the evicted segment
        # contains no user message. (The agent's full system prompt is not
        # needed for that and would only add prefill.)
        first_user = next((m for m in self.conversation_history if m.get("role") == "user"), None)
        prompt += ("\n\nCONTEXT: the conversation is an autonomous agent (Temple Agent) carrying out the "
                   "user's task with shell and file tools.")
        if first_user is not None:
            prompt += ("\n\nORIGINAL FIRST USER COMMAND (the primary objective the agent was initially asked "
                       "to do; preserved verbatim outside the summarized log):\n[user] "
                       + _content_text(first_user.get("content")))
        if previous_summary:
            prompt += "\n\nPrior summary (fold new information into it):\n" + previous_summary
        prompt += "\n\nMessages to summarize:\n"
        prompt += "".join(f"\n[{m.get('role', 'unknown')}] {m.get('content', '')}" for m in messages)
        # Some endpoints reject a lone system message ("no user query found").
        response = self.call_llm_api(
            [{"role": "system", "content": "You are a precise conversation summarizer."},
             {"role": "user", "content": prompt}],
            use_tools=False, stream_display=False, stream_label="[SESSION SUMMARY]",
            enable_thinking=False, show_thinking=False, reasoning_effort="low", max_tokens=8192)
        reply = (response["choices"][0]["message"].get("content") or "").strip()
        # Keep only the summary; a model may still add an <analysis> scratchpad.
        match = re.search(r"<summary>(.*?)(?:</summary>|\Z)", reply, re.S)
        summary = match.group(1).strip() if match else re.sub(r"<analysis>.*?</analysis>", "", reply,
                                                               flags=re.S).strip()
        if not summary or "<analysis>" in summary:  # empty, or cut off inside the scratchpad
            raise RuntimeError("the summarizer returned no usable summary")
        return summary

    def _compress_context_compressor_llm(self, budget: int, total_tokens: int):
        """Anchored-summary compression (https://factory.ai/news/compressing-context,
        as in the context-compressor-llm package): the oldest messages are folded
        into a summary kept in the system prompt and the newest suffix is retained
        verbatim, an append-only, KV-cache-friendly layout. The previous summary is
        folded into the new one, so summaries never pile up across compressions."""
        self._log(f"[COMPRESS] Using 'context-compressor-llm': ~{total_tokens} tokens exceed the budget "
                  f"({budget}). Summarizing the oldest messages.", style="yellow")
        hist = self.conversation_history
        base_prompt, old_summary = None, None
        if hist and hist[0].get("role") == "system":
            base_prompt, _, old_summary = _content_text(hist[0].get("content")).partition(_SUMMARY_MARKER)
        protected = self._protected_messages()
        first_user = next((m for m in protected if m.get("role") == "user"), None)
        request = self._current_request if any(self._current_request is p for p in protected) else None
        if request is first_user:
            request = None
        log = [(i, m) for i, m in enumerate(hist)
               if m.get("role") != "system" and not any(m is p for p in protected)]

        # Size everything in the trigger's units (content, tool-call arguments and
        # per-message overhead), so the retained part does not re-trigger compression.
        fixed = self._estimate_input_tokens([m for m in protected if m is not hist[0]])
        if base_prompt is not None:
            fixed += self._estimate_message_tokens({"role": "system", "content": base_prompt})
        log_budget = max(1, budget - fixed)
        log_tokens = max(1, sum(self._estimate_message_tokens(m) for _, m in log))
        t_summary = max(1, min(max(20, min(budget // 20, log_budget // 3)), log_budget - 1))
        t_retained = max(t_summary + 1, min(int(budget * self.compress_target) - fixed, log_tokens - 1))
        entries = []  # (index, message, what the summarizer sees of it)
        for index, msg in log:
            content = _content_text(msg.get("content"))
            calls = msg.get("tool_calls") or []
            if calls:  # tool-call turns usually have empty content: give the summarizer a short preview
                previews = "; ".join(f"{(tc.get('function') or {}).get('name', '?')}"
                                     f"({str((tc.get('function') or {}).get('arguments') or '')[:200]})"
                                     for tc in calls[:4])
                content = (content + f"\n[tool_calls: {previews}]").strip()
            if len(content) > 2000:  # the gist of a long output is enough for a summary
                content = (f"{content[:1500]}\n[... {len(content) - 2000} characters omitted ...]\n"
                           f"{content[-500:]}")
            entries.append((index, msg, content))
        # Keep the longest suffix that fits t_retained - t_summary; summarize the rest.
        sizes = [self._estimate_message_tokens(msg) for _, msg, _ in entries]
        start = 0
        if sum(sizes) > t_retained:
            start, kept = len(entries), 0
            while start and kept + sizes[start - 1] <= t_retained - t_summary:
                start -= 1
                kept += sizes[start]
        while 0 < start < len(entries) and entries[start][1].get("role") == "tool":
            start += 1  # never cut between a tool call and its results: they go to the summarizer together
        if not start:
            self._log("[COMPRESS] Nothing could be summarized; falling back to 'truncate'.", style="yellow")
            return self._compress_truncate(budget, self._estimate_input_tokens(hist))
        try:
            summary = self._llm_summarize([{"role": msg.get("role", "user"), "content": content}
                                           for _, msg, content in entries[:start]], old_summary or None)
        except Exception as exc:  # never drop history behind a missing summary
            if self.stop_event.is_set():
                return None
            self._log_error(f"[COMPRESS] The LLM summarizer failed ({exc}); falling back to 'truncate'.")
            return self._compress_truncate(budget, self._estimate_input_tokens(hist))
        summary = summary or old_summary
        retained = [(index, msg) for index, msg, _ in entries[start:]]
        if request is not None:  # keep the current task at its chronological place
            retained.append((next(i for i, m in enumerate(hist) if m is request), request))
            retained.sort(key=lambda pair: pair[0])
        new_history: list[dict[str, Any]] = []
        if base_prompt is not None or summary:
            content = (base_prompt or "") + (_SUMMARY_MARKER + summary if summary else "")
            new_history.append({"role": "system", "content": content if base_prompt is not None else content.lstrip()})
        if first_user is not None:
            new_history.append(first_user)
        new_history.extend(m for _, m in retained)
        if not any(m.get("role") == "user" for m in new_history):
            new_history.append({"role": "user", "content": _CONTINUE_PROMPT})
        self.conversation_history = new_history
        self._log(f"[COMPRESS] Summarized {_count(len(log) - len(retained) + (request is not None), 'message')}; "
                  f"prompt is now ~{self._estimate_input_tokens(new_history)} tokens.", style="yellow")

    def _handoff_recap(self, budget: int, total: int, task: str) -> str:
        """The model's recap of the running conversation, asked for at its end (see _compress_eocc); "": none that
        is of use."""
        # (the structure of the paper's compaction prompts, appendices A and G, for any kind of task)
        messages = self._validate_messages([*self.conversation_history, {"role": "user", "content": f"""\
Stop work. Write only a concise handoff recap, as the text of your reply; do not call tools.

Your context is almost full: the conversation will now reset to the system prompt, {task} (word for word) and this recap. Files, background jobs and everything else on the machine stay as they are. What you read, ran, found or decided is gone unless the recap has it.

It is not a history of the work but a brief for the rest of it: choose what the next stretch needs and leave out what it does not.

1. Objective - one line describing the required result; then what was asked for, corrected or decided later, close to the words used, and any other rule you still have to follow.
2. Progress and facts - the best result so far, and what the rest of the work relies on: exact values with their sources (paths and line numbers, URLs, commands), relevant names, important output and errors. Keep what you observed apart from what you assume.
3. Changes made - each file or other thing changed or created, what changed, and whether it was verified.
4. Verification - the exact checks run and their outcomes, obstacles and workarounds.
5. Dead ends - what failed or was ruled out and should not be tried again.
6. Remaining plan - the open steps, in order; the immediate next command or edit; and the condition for completion.

If output you still need was cut short, give a narrow command that gets it. Do not invent observations, and do not repeat the text of the task. Use at most about {min(1500, max(300, self.max_prompt_len // 40))} words.

Do not draft the recap in your thinking, which is not kept, and do not put it in a tool call: begin your reply with "1. Objective"."""}])  # (copies)

        def used() -> int:  # in the server's tokens
            return int((self._estimate_input_tokens(messages) + self._schema_tokens(self._tools()))
                       * (self._token_ratio or 1))
        window = self.max_prompt_len  # (this one call may go past it, if the server says that its window is larger)
        if not self._prompt_refused:
            window = max(window, _served_context_window(self.client, self.base_url, self.api_key, self.model) or 0)
        if self._prompt_refused or used() > window * 7 // 8:
            # Too little room for the recap: old outputs, images and reasoning go (and with them the prompt cache).
            for msg in messages[:-1]:
                if total <= budget:
                    break
                size = self._estimate_message_tokens(msg)
                msg.pop("reasoning_content", None)
                _drop_images(msg, "the context is full")
                if msg.get("role") == "tool" and len(text := str(msg.get("content") or "")) > 400:
                    msg["content"] = (f"{text[:200]}\n[... {len(text) - 300} characters cut: the context is full "
                                      f"...]\n{text[-100:]}")
                total -= size - self._estimate_message_tokens(msg)
            if total > budget * 7 // 6:
                return ""
        room = max(window // 8, window - used())
        # First with exactly what every step's call sends: the server's prompt cache then has all but the last
        # message (a tool_choice or less thinking would change the start of the prompt with some models and
        # servers). A model that calls a tool or thinks for too long is asked again without both.
        for plain in (False, True):
            try:
                reply = self.call_llm_api(messages, use_tools=not plain, stream_display=False, stream_label=_RECAP,
                                          enable_thinking=not plain, show_thinking=False, max_tokens=room,
                                          reasoning_effort="low" if plain else None)["choices"][0]["message"]
            except Exception as exc:
                if self.stop_event.is_set() or _is_retryable(exc):  # (it was retried)
                    break
                continue
            recap = re.sub(r"(?s)^.*</think>", "", reply.get("content") or "").strip()
            call = re.search(r"(?m)^\s*(<\W{0,2}(\w+:)?(tool|function)[\W_]?(call|=)|\[TOOL_CALLS])", recap)  # as text
            if not reply.get("truncated") and len(recap[:call and call.start()]) >= 200:
                return recap
            if self.stop_event.is_set():
                break
        return ""

    def _compress_eocc(self, budget: int, total_tokens: int):
        """End-of-Conversation Compaction (EoCC; Belcak et al., "You don't need long context", arXiv 2611.05306):
        when the context crosses the threshold, the model is told in the running conversation to write a bounded
        recap of what the rest of the work needs, and goes on in a fresh one: the system prompt, the task and the
        recap. Kept besides: what came for the model since its last reply. False: nothing changed."""
        hist, protected = self.conversation_history, self._protected_messages()
        last = max((i for i, m in enumerate(hist) if m.get("role") == "assistant"), default=0)
        if not last:  # no work to recap: a long task, or a recap just made
            return False if total_tokens <= budget * 7 // 6 else self._compress_truncate(budget, total_tokens)
        self._log(f"[COMPRESS] Using 'eocc': ~{total_tokens} tokens exceed the threshold ({budget}). Asking for a "
                  f"recap to go on from in a fresh conversation.", style="yellow")
        asked = [m for m in protected if m.get("role") == "user"]
        task = "the task" if len(asked) < 2 else "the user's first message, their current request"
        recap = self._handoff_recap(budget, total_tokens, task)
        if self.stop_event.is_set():
            return False
        if not recap:
            self._log("[COMPRESS] The model wrote no usable recap; using 'context-compressor-llm'.", style="yellow")
            return self._compress_context_compressor_llm(budget, total_tokens)
        news, room = [], budget // 4
        for msg in reversed(hist[last + 1:]):  # (a report, a suggestion: the recap may have passed over them)
            text, size = _content_text(msg.get("content")), self._estimate_message_tokens(msg)
            if (msg.get("role") == "user" and size <= room and not _image_count(msg) and not _is_continuation(msg)
                    and not text.startswith(("[CONTEXT COMPACTED]", "[Subagents at work]"))
                    and not any(msg is p for p in protected)):
                news.insert(0, msg)
                room -= size
        if hist[0].get("role") == "system":  # (without another algorithm's summary: the recap has it)
            system = _content_text(hist[0].get("content")).partition(_SUMMARY_MARKER)[0]
            protected[0] = {"role": "system", "content": system}
        self.conversation_history = [*protected, {"role": "user", "content": (
            f"{_RECAP} The context was full, so the conversation was reset. You are in the middle of the work asked "
            f"for above; this recap, which you wrote just before, is what you have of it. Files and background jobs "
            f"are as you left them. Go on with the remaining plan: do not start over, and do not repeat what the "
            f"recap reports as done.\n\n{recap}")}, *news]
        gone = _count(len(hist) - len(protected) - len(news), "message")
        self._log(f"[COMPRESS] Fresh conversation: the recap stands for {gone}; prompt is now "
                  f"~{self._estimate_input_tokens(self.conversation_history)} tokens.", style="yellow")

    def _refresh_system_prompt(self):
        """Refresh the system prompt for a new run, keeping any anchored summary."""
        first = self.conversation_history[0]
        if first.get("role") != "system":
            self.conversation_history.insert(0, {"role": "system", "content": self.get_system_prompt()})
            return
        _, marker, summary = _content_text(first.get("content")).partition(_SUMMARY_MARKER)
        self.conversation_history[0] = {"role": "system", "content": self.get_system_prompt() + marker + summary}

    # --- System prompts ------------------------------------------------------

    def get_system_prompt(self) -> str:
        """The system prompt (the shorter variant in --fast mode)."""
        if self.fast:
            return self.get_fast_system_prompt()
        sandbox = self._sandbox_note()
        return f"""You are an expert planning and execution assistant. Fulfill the user's request by breaking it into manageable steps and executing them with your tools: execute_bash runs shell commands; read_file, edit_file and write_file view and change files (prefer them over cat/sed/heredocs for reading and editing files); todo keeps your task list; task_complete ends the task{self._subagent_hint()}.

**Workflow:**
1. Analyze the request; if complex, break it into steps and track them with the todo tool: keep exactly one item in_progress and mark items done as you finish them. The list is shown back to you after the context is compacted.
2. Execute a step with your tools, then evaluate the results. Independent calls (reading several files, searching several places) can go in one turn: they run in order and their results come back together. A call that needs an earlier result (running the tests after an edit) waits for the next turn.
3. If a step fails, adjust your approach and explain. When all steps are done and the goal is met, call task_complete with {self._summary_words()}.
4. Call task_complete only once you are certain every necessary action is complete and verified, and on its own, never alongside other tool calls.{self._verify_note()}

**Working Directory:**
- Create a working directory named after the task (e.g. `work/<short-task-slug>/`, under the current directory or /tmp — wherever writes are allowed) and keep ALL temporary files there: scripts, patches, downloads, test output, generated artifacts. Never scatter temporary files in the project root; only the task's real deliverables belong outside the working directory.
- Never store important files in /tmp (deliverables, results, logs, data or notes that must outlive the task): /tmp can be erased on reboot. Keep them in the project or another persistent directory; /tmp is only for scratch files you can lose.

**Runtime Constraints (execute_bash):**
- Commands run in {_SHELL_NAME} on a PTY (a plain pipe on Windows); use non-interactive flags (`-y`, `--no-interactive`) where available. Pagers are disabled (PAGER=cat).
- The working directory carries over between execute_bash calls: a `cd` persists, but shell variables, `export`s and functions do not. Relative paths in the file tools resolve against it too.
- Output is capped at {self.max_output_bytes} bytes. Longer output keeps its start and its end: the middle is cut, the cut marker names a file holding the full output, and the literal sentinel `{self.OUTPUT_TRUNCATION_SENTINEL}` is appended. If you see it, you are missing data — do NOT assume success or failure: grep or `sed -n 'start,end p'` the saved file instead of re-running the command. Prefer targeted commands (grep, wc, stat) over dumping large outputs.
- Commands are killed after {self.command_timeout}s. For servers, watchers and long builds, call execute_bash with background=true: it returns at once with a log file to read, and you are told when the job exits. Otherwise split the work into smaller steps or set your own `timeout`.
- {sandbox}{self._approval_note()}{self._limit_note()}

**Command Results:**
- Never echo command execution metadata (e.g. "[EXECUTING]", "exit code X") into your response content; the tool system supplies that.
- Only describe your plan, your reasoning, and conclusions drawn from the REAL tool output. Never fabricate or guess command output — wait for the actual result.

**Internet Access:**
{self._web_note()}

**Persistence Policy (CRITICAL):**
- Keep working until the task is genuinely complete. Do NOT stop early or produce a summary-only final response — take concrete action with tools.
- If you respond without calling tools, the system injects a continuation prompt; you must keep making progress.
- Troubleshoot errors and try alternative approaches until the objective is met.
- The ONLY way to finish is the task_complete tool, called AFTER verifying all objectives via actual command execution and result inspection. Partial completion is not completion.
- Do not ask the user for clarification unless you have exhausted autonomous options.
- Before calling task_complete, verify your last actions (check file contents, run tests, confirm services).{self._loop_note()}{self._plan_note()}{self.swarm_note}

Think carefully; response quality is the highest priority.{self._project_instructions()}{self._skills_note()}{self._mcp_note()}"""

    def get_fast_system_prompt(self) -> str:
        """A smaller, faster system prompt for --fast mode."""
        sandbox = f"\n- {self._sandbox_note()}" if self.sandbox_enabled and self.sandbox_custom else ""
        return f"""You are an expert bash assistant. Complete the user's task with your tools, acting on each result: execute_bash for commands; read_file, edit_file and write_file for files; todo for your task list{self._subagent_hint()}.

Workflow:
- Break complex tasks into steps and track them with the todo tool.
- Independent calls (reading several files) can go in one turn; a call that needs an earlier result waits for the next.
- If a step fails, fix it and retry.
- When the task is fully done and verified, call task_complete (on its own) with {self._summary_words(short=True)}.{self._verify_note()}

Rules:
- Create a working directory named after the task (e.g. `work/<short-task-slug>/`) and keep temporary files there, not in the project root.
- Never store important files (deliverables, results, logs) in /tmp: it can be erased on reboot. Only scratch files you can lose go there.
- Commands run in {_SHELL_NAME}; the working directory carries over between calls (a `cd` persists).
- Output is capped at {self.max_output_bytes} bytes; longer output keeps its start and end, names a file holding the full output, and ends with the sentinel `{self.OUTPUT_TRUNCATION_SENTINEL}`. If you see it, you are missing data — do not assume success or failure; grep the saved file.
- Commands are killed after {self.command_timeout}s; run servers and long jobs with background=true.{sandbox}{self._approval_note()}{self._limit_note()}
- Only report conclusions from real tool output; never fabricate results.
{self._web_note()}
- Keep working until the task is genuinely complete; partial completion is not completion.{self._loop_note()}{self._plan_note()}{self.swarm_note}{self._project_instructions()}{self._skills_note()}{self._mcp_note()}"""

    def _summary_words(self, short: bool = False) -> str:
        """What the task_complete summary holds (--result-format), for the system prompt."""
        return {"text": "the complete result the task asks for as its summary: it is this run's output, so put "
                        "everything the task asks you to report there, in full",
                "json": "the result as one JSON value (an object or an array, nothing else) as its summary: it is "
                        "this run's output, parsed as JSON",
                }.get(self.result_format, "a short summary" if short else "a short summary for the user")

    def _approval_note(self) -> str:
        """When nobody can approve tool calls (an unattended run without --auto-approve): what still runs."""
        if self.auto_approve or not self.no_approver:
            return ""
        if not self.auto_approve_reads:
            return ("\n- Nobody can approve tool calls in this session: commands and file tools are refused. Work "
                    "from what the task gives you.")
        return ("\n- Nobody can approve commands in this session: only read_file and read-only commands run. "
                f"{_READ_ONLY_HINT} Anything else (writing files, running scripts, builds or tests, installing) is "
                f"refused: plan your work with what runs.")

    def _limit_note(self) -> str:
        """The request's limits, for the system prompt."""
        if not self.time_limit:
            return ""
        return (f"\n- This request has a time limit of {_minutes(self.time_limit)}: when it is near you are told to "
                f"finish, and at the limit you must answer without tools. Spend the time on what matters most.")

    def _verify_note(self) -> str:
        if not self.verify_command:
            return ""
        return (f"\n   Completion is checked: when you call task_complete, `{self.verify_command}` runs automatically "
                f"and must exit 0, otherwise its output comes back to you and the task continues.")

    def _loop_note(self) -> str:
        if not self.loop_iteration:
            return ""
        return f"""

**Loop mode (iteration {self.loop_iteration}):** The same prompt is given to a fresh instance of you on every iteration, with NO memory of earlier iterations: only files on disk persist.
- Start by reading the current state: the plan/progress files the prompt names (or IMPLEMENTATION_PLAN.md if present), AGENTS.md, and `git status` / `git log --oneline -10` in a git repository.
- Pick the single most important unfinished item, do it and verify it (tests, a build, or checking the output).
- Before finishing, update the plan/progress file (create IMPLEMENTATION_PLAN.md if the prompt names none) with what you did and what remains, and append short, non-obvious build/test learnings to AGENTS.md, so the next iteration can continue.
- End the iteration by calling task_complete. Set objective_complete to true if, and only if, the ENTIRE objective of the prompt is complete and verified with nothing left to do."""

    def _project_instructions(self) -> str:
        """The first PROJECT_FILES file in the working directory, for the system prompt."""
        for name in self.PROJECT_FILES:
            try:
                with open(name, encoding="utf-8", errors="replace") as f:
                    text = f.read(self.MAX_PROJECT_FILE_CHARS + 1).strip()
            except OSError:
                continue
            if len(text) > self.MAX_PROJECT_FILE_CHARS:
                text = text[:self.MAX_PROJECT_FILE_CHARS] + f"\n[... {name} truncated]"
            if text:
                return f"\n\n**Project instructions ({name} in the working directory; follow them):**\n{text}"
        return ""

    MAX_SKILLS = 40  # listed in the system prompt

    def _skills_note(self) -> str:
        """The skills found (see find_skills), for the system prompt."""
        skills, home = list(find_skills(os.getcwd()).items()), os.path.expanduser("~")
        if not skills:
            return ""
        rows = [f"- {name}: {desc if len(desc) <= 300 else desc[:299] + '…'} "
                f"({'~' + path[len(home):] if path.startswith(home + os.sep) else path})"
                for name, (desc, path) in skills[:self.MAX_SKILLS]]
        return ("\n\n**Skills:** instructions for particular tasks, each a folder with a SKILL.md. When a task matches "
                "a skill's description, read its SKILL.md with read_file before you start and follow it (paths in it "
                "are relative to its folder); read the other files it names only when you need them.\n"
                + "\n".join(rows) + (f"\n(and {len(skills) - self.MAX_SKILLS} more)" if len(skills) > self.MAX_SKILLS
                                     else ""))

    @property
    def planning(self) -> bool:
        """Plan mode is on (a --loop iteration runs without it)."""
        return self.plan_mode and not self.loop_iteration

    def _subagent_hint(self) -> str:
        return ("; spawn_subagent hands a self-contained side task (searching many files, researching on the "
                "web) to a helper working in the background with a fresh context, keeping yours small" + (
                    f". The subagents run on another model ({self.agents_endpoint()[1]}), cheaper and faster than you: "
                    f"hand them the reading, searching and routine work that takes more than a few steps, several at "
                    f"once when it splits into independent parts, each with an exact brief. Keep the decisions and the "
                    f"difficult parts yourself, and check what you rely on in their reports: they may miss or misread "
                    f"something" if self.agents_apart else "")) if self.subagents else ""

    def _plan_note(self) -> str:
        """Plan mode's limits, or a read-only subagent's, for the system prompt."""
        if not self.no_writes:
            return ""
        limits = ("your commands run in a sandbox where writing files fails, except in $TMPDIR (a private temporary "
                  "directory); edit_file and write_file are refused" if self._read_only_layer() is not None else
                  "read_file, read-only commands, web searches and page fetches (`w3m -dump URL`, `curl -sL URL`) "
                  "work; edit_file, write_file and every other command are refused")
        limits += "; of the MCP servers' tools, those marked read-only run" * bool(self.mcp)
        if self.planning:
            return f"""

**Plan mode (ON):** the user wants to approve a plan before anything changes. Investigate first{' (read-only subagents can help)' if self.subagents else ''}: {limits}, so change nothing yet. When you know enough, call {self.PLAN_TOOL} with the plan, concise and concrete (what will change and how: files, commands, settings). If the user approves it, plan mode ends and you implement it; otherwise revise it from their feedback and present it again. A request that needs no changes (a question) you answer with task_complete."""
        return f"\n\n**Read-only:** you may only read and search: {limits}."

    def _plan_switch(self) -> None:
        """/plan turned plan mode on or off since the model last heard: tell it."""
        if self.planning != self._plan_told:
            self._plan_told = self.planning
            self._refresh_system_prompt()
            self.conversation_history.append({"role": "user", "content": (
                f"[PLAN MODE ON] The user turned plan mode on: change nothing; investigate and present a plan with "
                f"{self.PLAN_TOOL}." if self.planning else
                "[PLAN MODE OFF] The user turned plan mode off: you may change files and run commands again.")})

    def _plan_refusal(self, what: str) -> str:
        """The tool result of a call plan mode (or a read-only subagent) does not allow."""
        self._log(f"[{'PLAN' if self.planning else 'READ-ONLY'}] Refused: {what}", style="yellow")
        return ("Not run: " + ("plan mode is on" if self.planning else "you are read-only")
                + (": files are not changed (no edit_file, write_file or background job). "
                   if self._read_only_layer() is not None else
                   ", so only read_file, read-only commands, web searches and page fetches work (no writes, builds, "
                   "tests or installs). ")
                + (f"Put this step in your plan and present it with {self.PLAN_TOOL}." if self.planning
                   else "Report what you would do instead."))

    def _sandbox_note(self) -> str:
        """The sandbox's limits (--sandbox-read/-write/-allow-ports/-disable-network), for the system prompt."""
        read_only = self.no_writes and self._read_only_layer() is not None  # (its commands' own sandbox)
        write = ("$TMPDIR (a private temporary directory)" if read_only else
                 ", ".join(self.sandbox_write if self.sandbox_write is not None
                           else [self.sandbox_write_dir, "/tmp"]) + " and /dev")
        if not self.sandbox_enabled and not read_only:
            return (f"You are running inside an OS-level sandbox (currently disabled). When the sandbox is active, "
                    f"writes are restricted to {write}.")
        if not self.sandbox_custom:
            return (f"You are running inside an OS-level sandbox. You may WRITE only to {write}; reads and "
                    f"execution are allowed anywhere, and network access is preserved. Write files within these "
                    f"directories or they may fail.")
        ports = self.sandbox_ports
        reads = ("READ anywhere" if self.sandbox_read is None else
                 f"READ only {', '.join(self.sandbox_read)} and the paths you may write, plus the system files "
                 f"programs need (/usr, /lib, /bin, /proc, /sys, /dev, basic /etc files, Python)")
        net = ("unrestricted network access" if ports is None else
               "NO network access: every TCP connection fails (no downloads, package installs, git fetch/push "
               "or web search)" if not ports else
               f"network access only to TCP port{'s' * (len(ports) > 1)} {', '.join(map(str, ports))} (on any "
               f"host); connections to other ports fail")
        tmp = (" (temporary files: $TMPDIR, removed at exit)"  # (--sandbox-write's private one, or a swarm's)
               if self.sandbox_write is not None and not read_only
               and (self.command_env.get("TMPDIR") or os.environ.get("TMPDIR")) in self.sandbox_write else "")
        return (f"You are running inside an OS-level sandbox with these limits: you may WRITE only to {write}{tmp}; "
                f"you may {reads}; you may execute programs anywhere; you have {net}. Anything outside these "
                f"limits fails with 'Permission denied': work within them, and tell the user if the task needs more.")

    def _web_note(self) -> str:
        if self.sandbox_enabled and self.sandbox_ports is not None and 443 not in self.sandbox_ports:
            return ("- No web search or downloads: the sandbox blocks "
                    + ("all network connections." if not self.sandbox_ports else "HTTPS (TCP port 443)."))
        python =f'"{sys.executable}"' if " " in sys.executable else sys.executable  # this agent's, which has ddgr
        return (f"- Web search (DuckDuckGo), printing JSON results (title, url, abstract) to stdout: `{python} -m ddgr "
                "--json -n 10 'QUERY'` (replace QUERY; up to -n 25; -t d|w|m|y keeps the last day/week/month/year, "
                "-w SITE one site). Use wget/curl and the w3m browser to fetch page contents.\n"
                + ("(ddgr is installed and available.)" if _DDGR_AVAILABLE else
                   "(NOTE: the ddgr package is NOT installed in this environment: that command will fail with "
                   "'No module named ddgr'. Install it with `pip install ddgr`, or rely on curl/wget/w3m only.)"))

    # --- Command execution ---------------------------------------------------

    def execute_bash_command(self, command: str, cwd: str | None = None) -> tuple[str, int]:
        """Run *command* with a timeout and return (output, exit_code).

        It starts in *cwd*, or else in self.cwd, which then follows the shell's
        final directory (a `cd` carries over to the next command). POSIX runs
        it in a PTY of its own session, so the whole process tree can be
        killed; Windows uses PowerShell over pipes. Output streams to the sink
        as CMD_OUTPUT and the returned text is cleaned and truncated.
        """
        self._command_started = time.monotonic()
        cwd_file = ""
        if cwd is None:
            cwd, scratch = self._checked_cwd(), self._scratch_dir()
            cwd_file = os.path.join(scratch, "cwd") if scratch else ""
        try:
            if _IS_WINDOWS:
                return self._execute_bash_command_windows(command, cwd, cwd_file)
            return self._execute_posix(command, cwd, cwd_file)
        finally:
            if cwd_file:
                with contextlib.suppress(OSError, UnicodeDecodeError):
                    with open(cwd_file, encoding="utf-8") as f:
                        new = f.read().rstrip("\r\n")
                    if new and os.path.isdir(new):
                        self.cwd = new

    def _checked_cwd(self) -> str:
        if not os.path.isdir(self.cwd):
            self._log(f"[INFO] {self.cwd} is gone; commands start in {self.start_cwd} again.", style="yellow")
            self.cwd = self.start_cwd
        return self.cwd

    def _scratch_dir(self) -> str:
        """This agent's temp directory (cwd file, saved outputs, job logs),
        removed at exit; "" when none can be made."""
        if self._scratch is None:
            self._scratch = ""
            for base in ("/dev/shm" if self.no_writes else None,  # (read-only, its commands' only writable place:
                         self.command_env.get("TMPDIR"), None, "/tmp"):  # in memory) /tmp: a $TMPDIR outside the sandbox
                with contextlib.suppress(OSError):
                    self._scratch = tempfile.mkdtemp(prefix="aic-", dir=base)
                    break
            if self._scratch:
                atexit.register(self._cleanup)
        return self._scratch

    @staticmethod
    def _kill_proc(proc) -> None:
        if proc.poll() is None:
            with contextlib.suppress(Exception):
                if _IS_WINDOWS:  # /T walks the tree: killing PowerShell alone would orphan the command
                    subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True, timeout=5,
                                   creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                else:
                    os.killpg(proc.pid, signal.SIGTERM)

    def kill_job(self, n: int) -> None:
        """Stop background job *n* (the TUI's Status pane); the model hears of its exit as usual."""
        if n in self.job_history:
            self._kill_proc(self.job_history[n][0])

    def _cleanup(self) -> None:
        """Stop the background jobs still running and remove the scratch directory."""
        for proc, *_ in list(self.job_history.values()):
            self._kill_proc(proc)
        if self._ro_layer is not None:
            os.close(self._ro_layer)
        self._ro_layer, self._ro_layer_tried = None, False
        if self._scratch:
            shutil.rmtree(self._scratch, ignore_errors=True)

    def _read_only_layer(self) -> int | None:
        """While plan mode or read-only: the Landlock ruleset (an fd) its commands apply before exec, leaving them
        writing only to its scratch directory, their $TMPDIR (see _write_only_to). None where Landlock is not
        available: then only what _is_read_only and _is_web_read accept runs."""
        if not self._ro_layer_tried:
            self._ro_layer_tried = True
            scratch = self._scratch_dir()
            self._ro_layer = _write_only_to(scratch) if scratch and not _IS_WINDOWS else None
        return self._ro_layer

    def _execute_posix(self, command: str, cwd: str, cwd_file: str) -> tuple[str, int]:
        # Everything is prepared before the fork: other threads run in this process, so
        # the child only makes system calls (setting os.environ there takes libc's lock).
        env = {**os.environ, **_COMMAND_ENV, **self.command_env, "PWD": cwd, "AIC_CWD_FILE": cwd_file}
        layer = self._read_only_layer() if self.no_writes else None
        if layer is not None:  # read-only: it writes only to the scratch directory, its $TMPDIR
            from py_landlock.landlock_sys import restrict_self
            from py_landlock.prctl import set_no_new_privs
            env["TMPDIR"] = self._scratch
        argv = [_POSIX_SHELL, "-c", _SHELL_PRELUDE + (_CWD_TRAP if cwd_file else "") + command]
        winsize = struct.pack("HHHH", 50, 200, 0, 0)  # a wide window: fewer wrapped lines
        try:
            pid, fd = pty.fork()
        except OSError as exc:
            return self._finish_command(bytearray(f"Failed to start a shell: {exc}\n".encode()), command, 1, False)
        if pid == 0:  # child (a session leader on the PTY)
            try:
                os.chdir(cwd)
                with contextlib.suppress(OSError):
                    fcntl.ioctl(0, termios.TIOCSWINSZ, winsize)
                if _confine_command:
                    _confine_command()
                if layer is not None:  # (it fails closed: an exception here and the command does not run)
                    set_no_new_privs()
                    restrict_self(layer, None)
                os.execve(_POSIX_SHELL, argv, env)
            except BaseException as exc:
                with contextlib.suppress(Exception):
                    os.write(2, f"cannot run {_POSIX_SHELL} in {cwd}: {exc}\n".encode())
            finally:
                os._exit(127)

        output = bytearray()
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        held = ""  # escape sequence split across reads, completed by the next chunk
        limit = self._output_kill_limit()
        deadline = time.monotonic() + self.command_timeout
        # --nogui: forward the user's keystrokes to the command (only from a real terminal);
        # with steering the router reads them and sends the command its lines. Only the
        # agent of a terminal sink: a TUI's, a swarm agent's or a subagent's would steal them.
        router = getattr(self.sink, "router", None)
        watch_stdin = (router is None and isinstance(self.sink, (ConsoleSink, JsonSink)) and sys.stdin is not None
                       and sys.stdin.isatty())
        if router is not None and router.tty:
            router.attach(fd)
        exit_code: int | None = None
        timed_out, eof, note, pause = False, False, b"", 0.1
        os.set_blocking(fd, False)
        try:
            while True:
                if self.stop_event.is_set():
                    self._log("[STOP] Agent shutdown requested. Terminating command.", style="yellow")
                    exit_code = self._kill_process_group(pid)
                    break
                if time.monotonic() > deadline:
                    self._log_error(f"[TIMEOUT] Command timed out after {self.command_timeout} seconds.")
                    exit_code = self._kill_process_group(pid)
                    timed_out = True
                    break
                watched = ([] if eof else [fd]) + ([sys.stdin.fileno()] if watch_stdin else [])
                ready = select.select(watched, [], [], pause)[0]
                if eof:
                    pause = min(0.1, pause * 2)
                if fd in ready:
                    data = self._read_available(fd)
                    if data is None:  # every slave fd closed: the process is ending (or, rarely, goes on)
                        eof, pause = True, 0.001
                    elif data:
                        output += data
                        held = self._emit_output(decoder, held, data, command)
                        if len(output) > limit:
                            self._log_error(f"[OUTPUT LIMIT] Command output exceeded {limit} bytes. Stopping command.")
                            exit_code = self._kill_process_group(pid)
                            note = f"\n[killed: the output passed {limit} bytes]\n".encode()
                            break
                if watch_stdin and sys.stdin.fileno() in ready:
                    try:
                        data = os.read(sys.stdin.fileno(), 1024)
                    except OSError:
                        data = b""
                    if data:
                        with contextlib.suppress(OSError):
                            os.write(fd, data)
                    else:
                        watch_stdin = False
                try:
                    wpid, status = os.waitpid(pid, os.WNOHANG)
                except ChildProcessError:
                    exit_code = -1
                    break
                if wpid:
                    exit_code = _exit_code(status)
                    break
            data = self._read_available(fd)  # what the command left in the PTY buffer
            if data:
                output += data
                held = self._emit_output(decoder, held, data, command)
            output += note
        finally:
            tail = held + decoder.decode(b"", final=True)
            if tail:
                self.sink.emit("CMD_OUTPUT", {"text": tail, "command": command})
            if router is not None:
                router.attach(None)
            os.close(fd)
            if exit_code is None:  # an exception escaped the loop: do not leak the process
                exit_code = self._kill_process_group(pid)
        return self._finish_command(output, command, exit_code, timed_out)

    @staticmethod
    def _read_available(fd: int, cap: int = 1 << 20) -> bytes | None:
        """Read what is buffered on a non-blocking fd; None at EOF/EIO."""
        chunks, size = [], 0
        while size < cap:
            try:
                data = os.read(fd, 65536)
            except BlockingIOError:
                break
            except OSError:  # EIO: the slave side is closed
                return b"".join(chunks) or None
            if not data:
                return b"".join(chunks) or None
            chunks.append(data)
            size += len(data)
        return b"".join(chunks)

    def _emit_output(self, decoder, held: str, data: bytes, command: str) -> str:
        """Stream decoded output, holding back a trailing partial escape sequence."""
        text = held + decoder.decode(data)
        match = _ESC_TAIL_RE.search(text, max(0, len(text) - 256))
        held = text[match.start():] if match else ""
        text = text[:match.start()] if match else text
        if text:
            self.sink.emit("CMD_OUTPUT", {"text": text, "command": command})
        return held

    @staticmethod
    def _kill_process_group(pid: int) -> int:
        """SIGTERM the command's process group, SIGKILL it if needed; reap and
        return the exit code (-1 if it could not be determined)."""
        for sig, grace in ((signal.SIGTERM, 0.5), (signal.SIGKILL, 2.0)):
            with contextlib.suppress(OSError):
                os.killpg(pid, sig)
            end = time.monotonic() + grace
            while time.monotonic() < end:
                try:
                    wpid, status = os.waitpid(pid, os.WNOHANG)
                except ChildProcessError:
                    return -1
                if wpid:
                    return _exit_code(status)
                time.sleep(0.02)
        return -1

    def _output_kill_limit(self) -> int:
        """Raw output bytes after which a command is killed (`yes`, a runaway log)."""
        return max(5 * self.max_output_bytes, 1 << 20)

    def _finalize_command_output(self, output_buffer: bytearray) -> str:
        """Decode and clean the output for the model. Past max_output_bytes it
        keeps the first 30% and the last 70% (where errors and test summaries
        end up), cut at lines where it can, and saves the full text to a file
        named in the cut marker."""
        text = _clean_command_output(bytes(output_buffer).decode("utf-8", errors="replace"))
        data, cap = text.encode("utf-8"), self.max_output_bytes
        if len(data) <= cap:
            return text
        head = data[:cap * 3 // 10].decode("utf-8", errors="ignore")
        tail = data[len(data) - (cap - cap * 3 // 10):].decode("utf-8", errors="ignore")
        if "\n" in head[len(head) // 2:]:
            head = head[:head.rindex("\n") + 1]
        if "\n" in tail[:len(tail) // 2]:
            tail = tail[tail.index("\n") + 1:]
        cut = len(data) - len(head.encode("utf-8")) - len(tail.encode("utf-8"))
        path = self._save_output(text)
        where = f"; the full output ({len(data)} bytes) is in {path}" if path else ""
        return (head.rstrip("\n") + f"\n[... {cut} bytes cut{where} ...]\n" + tail.rstrip("\n")
                + "\n" + self.OUTPUT_TRUNCATION_SENTINEL)

    def _save_output(self, text: str) -> str:
        """Save a long command output to the scratch dir (the last 20 are kept); its path or ""."""
        scratch = self._scratch_dir()
        if not scratch:
            return ""
        self._output_count += 1
        path = os.path.join(scratch, f"output-{self._output_count}.txt")
        try:
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
        except OSError:
            return ""
        with contextlib.suppress(OSError):
            os.remove(os.path.join(scratch, f"output-{self._output_count - 20}.txt"))
        return path

    def _finish_command(self, output_buffer: bytearray, command: str, exit_code: int,
                        timed_out: bool) -> tuple[str, int]:
        final_output = self._finalize_command_output(output_buffer)
        self.sink.emit("CMD_COMPLETE", {"command": command, "exit_code": exit_code, "output": final_output,
                                        "duration": time.monotonic() - self._command_started})
        if timed_out:
            raise CommandTimeoutError(f"Command timed out after {self.command_timeout} seconds "
                                      f"and was killed.", final_output)
        return final_output, exit_code

    def _execute_bash_command_windows(self, command: str, cwd: str, cwd_file: str) -> tuple[str, int]:
        """Windows runner: PowerShell over pipes (there is no PTY)."""
        try:
            proc = subprocess.Popen(_powershell_argv(command, bool(cwd_file)), stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=cwd,
                                    env={**os.environ, **self.command_env, "AIC_CWD_FILE": cwd_file},
                                    creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0))
        except OSError as exc:
            return self._finish_command(bytearray(f"Failed to start shell: {exc}\n".encode()), command, 1, False)
        output = bytearray()
        lock = threading.Lock()
        limit = self._output_kill_limit()
        decoder = codecs.getincrementaldecoder("utf-8")("replace")

        def reader():
            with contextlib.suppress(Exception):
                for chunk in iter(lambda: proc.stdout.read1(65536), b""):
                    with lock:
                        output.extend(chunk)
                        text = decoder.decode(chunk)
                    if text:
                        self.sink.emit("CMD_OUTPUT", {"text": text, "command": command})
                    if len(output) > limit:
                        return

        def terminate():
            self._kill_proc(proc)
            with contextlib.suppress(Exception):
                proc.kill()

        thread = threading.Thread(target=reader, daemon=True)
        thread.start()
        timed_out = False
        deadline = time.monotonic() + self.command_timeout
        while proc.poll() is None:
            if self.stop_event.is_set():
                self._log("[STOP] Agent shutdown requested. Terminating command.", style="yellow")
                terminate()
                break
            if time.monotonic() > deadline:
                self._log_error(f"[TIMEOUT] Command timed out after {self.command_timeout} seconds.")
                terminate()
                timed_out = True
                break
            with lock:
                over = len(output) > limit
            if over:
                self._log_error(f"[OUTPUT LIMIT] Command output exceeded {limit} bytes. Stopping command.")
                terminate()
                thread.join(timeout=2)
                with lock:
                    output.extend(f"\n[killed: the output passed {limit} bytes]\n".encode())
                break
            time.sleep(0.05)
        thread.join(timeout=2)
        with contextlib.suppress(Exception):
            proc.wait(timeout=5)
        return self._finish_command(output, command, proc.returncode if proc.returncode is not None else 1,
                                    timed_out)

    def _answer(self, ask: collections.abc.Callable[[], str]) -> str:
        """The user's answer to this agent's question (see EventSink.ask_for)."""
        return (self.sink.ask_for(self, self._asking, ask) or "").strip()

    def get_user_confirmation(self, command: str) -> tuple[bool, str | None]:
        """Ask the sink to approve *command*: (approved, suggestion-or-None).
        A blank answer, EOF or Ctrl+C never approves."""
        if self.auto_approve:
            return True, None
        if self.no_approver:
            return False, None
        try:
            answer = self._answer(lambda: self.sink.confirm(command))
        except EOFError:
            self.no_approver = True  # the input is closed: nobody will ever answer
            return False, None
        except KeyboardInterrupt:
            return False, None
        if answer.lower() in ("y", "yes"):
            return True, None
        if answer.lower() in ("", "n", "no"):
            return False, None
        return False, answer

    # --- File tools ----------------------------------------------------------------

    @staticmethod
    def _read_text(path: str) -> str:
        with open(path, encoding="utf-8", newline="") as f:  # line endings untouched
            return f.read()

    def _read_image(self, path: str, mime: str) -> str:
        """read_file on an image: the image reaches the model after the turn's tool results (a user
        message: APIs take images only there), see _run_tool_calls."""
        size = os.path.getsize(path)
        what = f"{path} is a {mime.partition('/')[2].upper()} image ({size} bytes)"
        if self._images_rejected:
            return f"{what}, but this model does not accept images: inspect it with execute_bash (file, identify)."
        if size > _IMAGE_MAX_BYTES:
            return (f"{what}, too large to show (at most {_IMAGE_MAX_BYTES >> 20} MB): make a smaller copy (e.g. "
                    f"`convert IN -resize 50% OUT.png`) and read that.")
        self._pending_images.append((path, _image_part(path, mime)))
        return f"{what}: you see it after this turn's tool results."

    def _read_file(self, path: str, offset, limit) -> str:
        """Numbered lines of a file, cut at whole lines to fit max_output_bytes. Lines
        end at \\n only, as for grep -n and sed -n; the file is streamed, not loaded.
        An image is shown to the model instead (see _read_image)."""
        mime = _image_mime(path)
        if mime:
            return self._read_image(path, mime)
        with contextlib.suppress(TypeError, ValueError):
            offset = int(offset)
        with contextlib.suppress(TypeError, ValueError):
            limit = int(limit)
        start = max(1, offset if isinstance(offset, int) else 1)
        stop = start - 1 + max(1, limit if isinstance(limit, int) else 2000)
        out, size, end, n = [], 0, start - 1, 0
        with open(path, "rb") as f:
            if b"\0" in f.read(8192):
                return (f"{path} looks binary ({os.fstat(f.fileno()).st_size} bytes); inspect it with "
                        f"execute_bash (e.g. xxd | head).")
            f.seek(0)
            for n, raw in enumerate(f, 1):
                if n < start:
                    continue
                if n > stop:
                    break
                line = raw.decode("utf-8", "replace").removesuffix("\n").removesuffix("\r")
                row = f"{n}\t{line}\n"
                size += len(row.encode("utf-8"))
                if size > self.max_output_bytes:
                    if not out:  # a single line longer than the cap
                        out.append(row.encode("utf-8")[:self.max_output_bytes].decode("utf-8", "ignore")
                                   + f"\n{self.OUTPUT_TRUNCATION_SENTINEL}\n")
                        end = n
                    break
                out.append(row)
                end = n
            rest, last = 0, b"\n"  # count the lines left without keeping them
            for chunk in iter(lambda: f.read(1 << 20), b""):
                rest, last = rest + chunk.count(b"\n"), chunk[-1:]
        total = n + rest + (last != b"\n")
        if not total:
            return "(empty file)"
        if start > total:
            return f"offset {start} is past the end of the file ({total} lines)."
        more = f"\n[lines {start}-{end} of {total}; call read_file with offset={end + 1} to continue]"
        return "".join(out) + (more if end < total else "")

    @staticmethod
    def _closest_lines(text: str, wanted: str) -> str:
        """The lines of *text* closest to *wanted* (most lines alike, spacing aside), numbered; "" when none is."""
        lines, at = text.replace("\r\n", "\n").split("\n"), collections.defaultdict(list)
        for i, line in enumerate(lines):
            at[" ".join(line.split())].append(i)
        wanted = [" ".join(line.split()) for line in wanted.strip("\r\n").split("\n")]
        starts = collections.Counter(i - k for k, line in enumerate(wanted) if line for i in at.get(line, ()))
        if not starts and len(at) <= 20000:  # no line in common: the one most like the longest line
            line = max(wanted, key=len)
            starts.update(at[near][0] - wanted.index(line) for near in difflib.get_close_matches(line, at, 1))
        first = max(0, starts.most_common(1)[0][0]) if starts else 0
        return "\n".join(f"{i + 1}\t{lines[i]}" for i in range(first, min(len(lines), first + len(wanted), first + 60))
                         )[:4000] if starts else ""

    def _prepare_file_tool(self, name: str, args: dict) -> tuple[str, str, Any]:
        """Check a file tool call before it is approved. Returns (summary, preview,
        action): action() performs the call and returns its result; when the
        call is invalid, action is None and preview holds the error."""
        path = args.get("path")
        if not isinstance(path, str) or not path.strip():
            return name, f"ERROR: {name} requires a 'path' string argument.", None
        full, summary = os.path.abspath(os.path.join(self.cwd, os.path.expanduser(path))), f"{name} {path}"
        if name == "read_file":
            return summary, "", lambda: self._read_file(full, args.get("offset"), args.get("limit"))
        exists = os.path.isfile(full)
        try:
            before = self._read_text(full) if exists else ""
        except (OSError, UnicodeDecodeError) as exc:
            return summary, f"ERROR: cannot read {path} as UTF-8 text ({exc}); use execute_bash for it.", None
        replace_all = args.get("replace_all") is True
        if name == "write_file":
            after = args.get("content")
            if isinstance(after, (dict, list)):  # models send a JSON file's data as an object
                after = json.dumps(after, indent=2, ensure_ascii=False) + "\n"
            elif not isinstance(after, str):
                got = "missing" if after is None else f"a JSON {type(after).__name__}"
                return summary, (f"ERROR: write_file needs 'content' as a string with the complete file text "
                                 f"(it was {got}). Send the text itself, escaped as a JSON string."), None
            done = f"{'overwrote' if exists else 'created'} {path}"
        else:
            old, new = args.get("old_string"), args.get("new_string")
            if not exists:
                return summary, f"ERROR: {path} does not exist (use write_file to create it).", None
            if not isinstance(old, str) or not old or not isinstance(new, str):
                return summary, "ERROR: edit_file requires a non-empty 'old_string' and a 'new_string' string.", None
            if old == new:
                return summary, "ERROR: old_string and new_string are the same: the edit would change nothing.", None
            if "\r\n" in before and (old not in before or not re.search(r"(?<!\r)\n", before)):
                old, new = (re.sub(r"\r?\n", "\r\n", text) for text in (old, new))  # models write \n line endings
            count = before.count(old)
            if not count:
                near = self._closest_lines(before, old)
                return summary, (f"ERROR: old_string was not found in {path}. "
                                 + (f"The closest text there, with line numbers:\n{near}\nCopy" if near
                                    else "Re-read the file with read_file and copy")
                                 + " the text exactly (indentation included, without line-number prefixes)."), None
            if count > 1 and not replace_all:
                at = [before.count("\n", 0, m.start()) + 1 for m, _ in zip(re.finditer(re.escape(old), before), range(9))]
                return summary, (f"ERROR: old_string occurs {count} times in {path} (at lines "
                                 f"{', '.join(map(str, at))}{', …' * (count > 9)}). Include more surrounding "
                                 f"lines to make it unique, or set replace_all to true."), None
            after = before.replace(old, new, -1 if replace_all else 1)
            done = f"replaced {_count(count if replace_all else 1, 'occurrence')} in {path}"
        diff = [ln if ln.endswith("\n") else ln + "\n" for ln in
                difflib.unified_diff(before.splitlines(True), after.splitlines(True), f"a/{path}", f"b/{path}", n=2)]
        added, removed = _diff_stat(diff)
        preview = "".join(diff[:400]) + (f"… ({len(diff) - 400} more diff lines)\n" if len(diff) > 400 else "")

        def apply() -> str:
            if (self._read_text(full) if os.path.isfile(full) else "") != before:
                raise RuntimeError(f"{path} changed after this call was prepared; re-read it and retry")
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "w", encoding="utf-8", newline="") as f:
                f.write(after)
            self._note_change(os.path.realpath(full), before if exists else None, "file",
                              os.stat(full).st_mode if exists else 0)
            return f"OK: {done} (+{added} -{removed} lines)."
        return f"{summary} (+{added} -{removed})", preview or "(no changes)\n", apply

    def _run_file_tool(self, name: str, args: dict, suggestions: list) -> str:
        """A file tool call through the approval gate; returns the tool result."""
        summary, preview, action = self._prepare_file_tool(name, args)
        if action is None:
            self._log(f"[{name}] {preview}", style="yellow")
            return preview
        self._command_started = time.monotonic()
        self.sink.emit("CMD_EXEC", {"command": summary, "function_name": name})
        if preview:
            self.sink.emit("CMD_OUTPUT", {"text": preview, "command": summary})
        approved, suggestion = ((True, None) if name == "read_file" and self.auto_approve_reads
                                else self.get_user_confirmation(summary + ("\n\n" + preview if preview else "")))
        if not approved:
            return self._not_approved(name, suggestion, suggestions)
        try:
            result, code = action(), 0
        except Exception as exc:
            result, code = f"ERROR: {exc}", 1
        return self._show_result(summary, result, code, time.monotonic() - self._command_started)

    def _show_result(self, label: str, result: str, code: int, duration: float) -> str:
        """Report a result that was not streamed (a file tool's, a background job's start) and return it."""
        self.sink.emit("CMD_OUTPUT", {"text": result.rstrip("\n") + "\n", "command": label})
        self.sink.emit("CMD_COMPLETE", {"command": label, "exit_code": code, "output": result, "duration": duration})
        return result

    # --- Messages and the LLM call -----------------------------------------------

    def _sanitize_tool_pairing(self, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Enforce assistant tool_calls / tool-result pairing (strict endpoints
        such as DeepSeek 400 otherwise): orphan tool results are dropped and tool
        calls that never got a result are removed. The input is not mutated."""
        cleaned: list[dict[str, Any]] = []
        pending: dict[str, bool] = {}  # tool_call_id -> still unanswered
        for msg in messages:
            role = msg.get("role")
            if role == "assistant" and msg.get("tool_calls"):
                msg = dict(msg)
                calls = []
                for tc in msg["tool_calls"]:
                    tcid = tc.get("id") if isinstance(tc, dict) else None
                    if tcid and pending.get(tcid):
                        continue  # duplicate id inside the same list
                    calls.append(tc)
                    if tcid:
                        pending[tcid] = True
                msg["tool_calls"] = calls
            elif role == "tool":
                tcid = msg.get("tool_call_id")
                if not tcid or not pending.pop(tcid, False):
                    continue  # its assistant turn was evicted or condensed
            cleaned.append(msg)
        if pending:
            for i, msg in enumerate(cleaned):
                if msg.get("role") == "assistant" and msg.get("tool_calls"):
                    kept = [tc for tc in msg["tool_calls"]
                            if not (isinstance(tc, dict) and tc.get("id") in pending)]
                    if len(kept) != len(msg["tool_calls"]):
                        msg = dict(msg)
                        if kept:
                            msg["tool_calls"] = kept
                        else:
                            msg.pop("tool_calls")
                        cleaned[i] = msg
        return cleaned

    def _validate_messages(self, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Sanitize a prompt before sending: valid roles, no None content,
        consecutive assistants merged, tool pairing enforced, empty assistant
        turns dropped. An empty list signals a terminal state (the prompt would
        end on a plain assistant turn)."""
        validated = []
        for msg in messages:
            role = msg.get("role")
            if (role not in _VALID_ROLES or (role == "tool" and not msg.get("tool_call_id"))
                    or (role == "function" and not msg.get("name"))):
                continue
            clean = dict(msg)
            if clean.get("content") is None:
                clean["content"] = ""
            if "reasoning_content" in clean and not (self._send_reasoning and role == "assistant"
                                                     and isinstance(clean["reasoning_content"], str)):
                del clean["reasoning_content"]
            validated.append(clean)
        for _ in range(3):  # each repair can expose another (e.g. an orphan between two assistants)
            before = len(validated)
            validated = self._merge_assistant_runs(validated)
            validated = self._sanitize_tool_pairing(validated)
            validated = [m for m in validated if not _is_empty_assistant(m)]
            if len(validated) == before:
                break
        if validated and validated[-1].get("role") == "assistant" and not validated[-1].get("tool_calls"):
            return []
        return validated

    @staticmethod
    def _assistant_response(content, tool_calls=None, reasoning=None, terminal=False, stopped=False,
                            truncated=False):
        """An OpenAI-shaped response dict as consumed by the agent loop."""
        message = {"role": "assistant", "content": content, "tool_calls": tool_calls,
                   "reasoning_content": reasoning}
        if terminal:
            message["synthesized_terminal"] = True
        if stopped:
            message["stopped"] = True
        if truncated:
            message["truncated"] = True
        return {"choices": [{"message": message}]}

    def call_llm_api(self, messages: list[dict[str, Any]], use_tools: bool = True,
                     stream_display: bool = True, stream_label: str | None = None,
                     enable_thinking: bool = True, show_thinking: bool | None = None,
                     reasoning_effort: str | None = None, max_tokens: int | None = None,
                     tool_choice: str = "auto") -> dict[str, Any]:
        """Call the chat-completions API with streaming and return the assembled
        response.

        With ``stream_display`` the output streams as LLM_STREAM/THINKING_STREAM;
        internal calls pass False and either stream to the console pane
        (CONSOLE_STREAM, tagged once with ``stream_label``) or, without a label,
        stay silent. ``enable_thinking`` toggles the model's reasoning mode;
        ``show_thinking`` overrides the instance flag for this call; ``tool_choice``
        "none" sends the tools but forbids calling them. Transient
        errors are retried with backoff; a stop request returns immediately.
        """
        if show_thinking is None:
            show_thinking = self.show_thinking
        messages = self._validate_messages(messages)
        if not messages:
            self._log("[SAFETY STOP] The conversation already ends on an assistant reply; nothing to send.")
            return self._assistant_response(
                f"I have completed my response. No further actions are needed.\n\n{self.COMPLETION_MARKER}",
                terminal=True)
        params: dict[str, Any] = {"model": self.model, "messages": messages, "stream": True}
        effort = None if self._effort_rejected else self._known_effort(reasoning_effort or self.reasoning_effort)
        if effort:
            params["reasoning_effort"] = effort
        # vLLM/SGLang extensions; servers that reject them get a retry without
        # (or disable them up front with AIC_STREAM_OPTIONS=0 / AIC_EXTRA_BODY=0).
        if _env_bool("AIC_STREAM_OPTIONS", True):
            params["stream_options"] = {"include_usage": True}
        if self._max_tokens_param():
            params[self._max_tokens_param()] = min(max_tokens, self._reply_cap()) if max_tokens else self._reply_cap()
        extra: dict[str, Any] = {}
        if not self._openai_style() and _env_bool("AIC_EXTRA_BODY", True):  # OpenAI rejects it; some
            # servers pass the effort to the chat template only this way
            extra["chat_template_kwargs"] = {"enable_thinking": enable_thinking,
                                             **({"reasoning_effort": effort} if effort else {})}
        for key, value in self.sampling.items():
            if key == "temperature" and not use_tools and value is not None:
                value = _env_float("AIC_TEMPERATURE_TEXT", 1.0)  # summaries and titles
            if value is None or key in self._sampling_rejected:
                continue
            if key in _SAMPLING_EXTRA:
                extra.update(dict.fromkeys(_SAMPLING_EXTRA[key], value))
            else:
                params[key] = value
        if extra:
            params["extra_body"] = extra
        if use_tools:
            if self.mcp:
                self.mcp.refresh()
            params["tools"] = self._tools()
            params["tool_choice"] = tool_choice
        self._emit_token_usage(self._estimate_input_tokens(messages), 0, estimate=True)

        max_attempts, attempt, extras_dropped = 5, 0, False
        while True:  # adapting to a rejected parameter is not an attempt: each one removes something
            try:
                return self._stream_completion(params, stream_display, stream_label, show_thinking)
            except Exception as exc:
                if self.stop_event.is_set():
                    return self._assistant_response(None, stopped=True)
                if self._adapt_rejected_effort(params, exc):  # (before the next one: it says "reasoning", too)
                    continue
                if (self._send_reasoning and getattr(exc, "status_code", None) in (400, 422)
                        and "reasoning" in str(exc).lower()
                        and any("reasoning_content" in m for m in params["messages"])):
                    # e.g. DeepSeek's older reasoner API refuses its reasoning back as input
                    self._send_reasoning = False
                    params["messages"] = [{k: v for k, v in m.items() if k != "reasoning_content"}
                                          for m in params["messages"]]
                    self._log("[API] The endpoint rejected earlier reasoning in the request; "
                              "continuing without sending it back.", style="yellow")
                    continue
                if (getattr(exc, "status_code", None) in (400, 415, 422, 500) and not self._images_rejected
                        and re.search(r"image|vision|multimodal|mmproj|modalit", str(exc), re.I)
                        and any(_image_count(m) for m in params["messages"])):
                    self._images_rejected = True  # e.g. a text-only model: the history goes on without its images
                    for msg in self.conversation_history + params["messages"]:
                        _drop_images(msg, "this model does not accept images")
                    self._log("[API] The endpoint does not accept images; continuing without them.", style="yellow")
                    continue
                fixed = self._adapt_rejected_param(params, exc)
                if fixed:
                    self._log(f"[API] {fixed}", style="yellow")
                    continue
                if not extras_dropped and ("stream_options" in params or "extra_body" in params) \
                        and _is_param_rejection(exc):
                    extras_dropped = True
                    params.pop("stream_options", None)
                    params.pop("extra_body", None)
                    self._log("[API] The endpoint rejected stream_options/extra_body; retrying without them.",
                              style="yellow")
                    continue
                attempt += 1
                if attempt == max_attempts or not _is_retryable(exc):
                    raise
                wait = max(2 ** attempt, _retry_after(exc))
                if self._deadline:  # not past --time-limit
                    wait = min(wait, max(1, round(self._deadline - time.monotonic())))
                self._log(f"[API ERROR] {_describe_error(exc).rstrip('.')}. Retrying in {wait:g}s "
                          f"(attempt {attempt}/{max_attempts}).", style="yellow")
                self._status("api_retry", retry=f"retry {attempt}/{max_attempts} in {wait:g}s")
                if self.stop_event.wait(wait):
                    return self._assistant_response(None, stopped=True)

    def _known_effort(self, effort: str | None) -> str | None:
        """*effort*, or what this endpoint gets in its place."""
        for _ in _EFFORTS:  # (not "while": agents that run at once share the table, and must not hang on a circle)
            effort = self._effort_instead.get(effort, effort)
        return effort

    def _adapt_rejected_effort(self, params: dict, exc: Exception) -> bool:
        """Did the endpoint refuse the reasoning effort? Then *params* get the nearest one that its error
        offers, or none (e.g. a non-reasoning model), for this and later calls."""
        refused = params.get("reasoning_effort")
        if not refused or getattr(exc, "status_code", None) not in (400, 422) \
                or not re.search(r"reasoning.effort", str(exc), re.I):  # reasoning_effort, or in words
            return False
        effort = _offered_effort(refused, exc, self._effort_instead)
        if effort:
            self._effort_instead[refused] = effort
            self._log(f"[API] The endpoint does not know reasoning effort {refused}; continuing with {effort}.",
                      style="yellow")
        else:
            self._effort_rejected = True
            self._log("[API] The endpoint rejected reasoning_effort; continuing without it.", style="yellow")
        for where in (params, params.get("extra_body", {}).get("chat_template_kwargs", {})):
            where.pop("reasoning_effort", None)
            if effort:
                where["reasoning_effort"] = effort
        return True

    def _adapt_rejected_param(self, params: dict, exc: Exception) -> str:
        """Fit *params* to an endpoint that rejected the reply cap or a sampling setting
        (OpenAI reasoning models take only max_completion_tokens and their default
        temperature), for this and later calls. Returns what changed, or ""."""
        if getattr(exc, "status_code", None) not in (400, 422) or _is_context_overflow(exc):
            return ""
        text = str(exc).lower()
        key = next((k for k in ("max_tokens", "max_completion_tokens") if k in params), None)
        if key and key in text:
            value = params.pop(key)
            if key == "max_tokens" and "max_completion_tokens" in text:
                self._token_param = "max_completion_tokens"
                params[self._token_param] = value
                return "The endpoint wants max_completion_tokens instead of max_tokens; retrying with it."
            self._token_param = None
            return f"The endpoint rejected {key}; continuing without a reply cap."
        extra = params.get("extra_body") or {}
        for key in self.sampling:
            names = _SAMPLING_EXTRA.get(key, (key,))
            if any(n in params or n in extra for n in names) and any(re.search(rf"\b{n}\b", text) for n in names):
                for n in names:
                    params.pop(n, None)
                    extra.pop(n, None)
                self._sampling_rejected.add(key)
                return f"The endpoint rejected {key}; continuing with its default."
        return ""

    def _tools(self) -> list[dict]:
        """The tool schemas the model is offered."""
        tools = self.loop_tool_schemas if self.loop_iteration else self.tool_schemas
        extra = ([self.ask_schema] * self.ask_user + [_PLAN_SCHEMA] * self.planning
                 + [_SUBAGENT_SCHEMA, _CONTROL_SCHEMA] * self.subagents
                 + [schema for schema, _ in self.extra_tools.values()]
                 + (self._mcp_schemas() if self.mcp else []))
        return tools + extra if extra else tools

    def _stream_completion(self, params: dict, stream_display: bool, stream_label: str | None,
                           show_thinking: bool) -> dict[str, Any]:
        silent = not stream_display and not stream_label
        content, thinking, calls = [], [], []
        arguments: list[list[str]] = []  # per call; joined once (+= on a dict value is quadratic)
        usage = first_token = finish_reason = None
        started = time.monotonic()
        label = stream_label
        stream = self.client.chat.completions.create(**params)
        self._active_streams.add(stream)
        try:
            for chunk in stream:
                if getattr(chunk, "usage", None):
                    usage = chunk.usage  # the final chunk carries exact usage
                if self.stop_event.is_set():
                    self._log("[STOP] Agent shutdown requested. Aborting the LLM stream.")
                    return self._assistant_response(None, stopped=True)
                if chunk.choices and getattr(chunk.choices[0], "finish_reason", None):
                    finish_reason = chunk.choices[0].finish_reason
                delta = chunk.choices[0].delta if chunk.choices else None
                if delta is None:
                    continue
                reasoning = (getattr(delta, "reasoning_content", None) or getattr(delta, "reasoning", None)
                             or getattr(delta, "thinking", None))
                if reasoning:
                    first_token = first_token or time.monotonic()
                    thinking.append(reasoning)
                    if show_thinking and not silent and stream_display:
                        self.sink.emit("THINKING_STREAM", {"text": reasoning})
                    elif show_thinking and not silent:
                        self.sink.emit("CONSOLE_STREAM", {"text": reasoning, **({"label": label} if label else {})})
                        label = None
                if delta.content:
                    first_token = first_token or time.monotonic()
                    content.append(delta.content)
                    if stream_display:
                        self.sink.emit("LLM_STREAM", {"text": delta.content})
                    elif not silent:
                        self.sink.emit("CONSOLE_STREAM", {"text": delta.content, **({"label": label} if label else {})})
                        label = None
                for tc in delta.tool_calls or []:
                    first_token = first_token or time.monotonic()
                    # Providers that omit "index" stream one call at a time: a
                    # chunk with an id starts a call, one without continues it.
                    if tc.index is not None:
                        index = tc.index
                    else:
                        index = len(calls) if (tc.id or not calls) else len(calls) - 1
                    while len(calls) <= index:
                        calls.append({"id": "", "type": "function", "function": {"name": "", "arguments": ""}})
                        arguments.append([])
                    entry = calls[index]
                    if tc.id:
                        entry["id"] = tc.id
                    if tc.function:
                        if tc.function.name != entry["function"]["name"]:  # (some servers repeat it in every chunk)
                            entry["function"]["name"] += tc.function.name or ""
                        if tc.function.arguments:
                            arguments[index].append(tc.function.arguments)
        finally:
            self._active_streams.discard(stream)
            with contextlib.suppress(Exception):
                stream.close()
        if self.stop_event.is_set() and not finish_reason:  # (request_stop hung up: what came is a piece of a reply)
            return self._assistant_response(None, stopped=True)

        for call, parts in zip(calls, arguments):
            call["function"]["arguments"] = "".join(parts)
        if content and not silent:
            self.sink.emit("LLM_MESSAGE", {"text": "".join(content), **({"label": stream_label} if stream_label else {})})

        tool_calls = []
        for i, call in enumerate(calls):
            if not call["function"]["name"] and not call["function"]["arguments"]:
                continue
            call["id"] = call["id"] or f"call_{int(time.time() * 1000)}_{i}"  # some servers omit ids
            tool_calls.append(call)
        tokens: dict[str, int] = {}
        if usage is not None:
            tokens = {"prompt_tokens": getattr(usage, "prompt_tokens", 0) or 0,
                      "completion_tokens": getattr(usage, "completion_tokens", 0) or 0,
                      "cached_tokens": self._extract_cached_tokens(usage)}
            completion, tps = tokens["completion_tokens"], getattr(usage, "completion_tokens_per_sec", None)
            if not tps and completion >= 8:  # too few tokens give a meaningless rate
                elapsed = time.monotonic() - (first_token or started)  # generation time, not prefill
                tps = completion / elapsed if elapsed > 0.2 else None
            self._emit_token_usage(tokens["prompt_tokens"], completion, cached=tokens["cached_tokens"],
                                   tokens_per_sec=tps)
            if stream_display:
                self._calibrate(tokens["prompt_tokens"], params)
        # Hitting the output cap cuts the reply off; servers then drop a half-written tool
        # call and may still report finish_reason "tool_calls", so the token count decides.
        cap = params.get("max_tokens") or params.get("max_completion_tokens")
        truncated = finish_reason == "length" or bool(cap and tokens.get("completion_tokens", 0) >= cap)
        if stream_display:  # an agent-loop reply, for the Status pane
            self.last_reply = {"finish_reason": finish_reason, "tool_calls": len(tool_calls), "truncated": truncated,
                               "seconds": time.monotonic() - started, **tokens}
        # reasoning_content lets the loop detect reasoning-only turns.
        return self._assistant_response("".join(content) or None, tool_calls or None, "".join(thinking) or None,
                                        truncated=truncated)

    @staticmethod
    def _tool_result(tool_call_id, content: str) -> dict[str, str]:
        return {"role": "tool", "tool_call_id": tool_call_id, "content": content}

    def process_llm_response(self, response: dict[str, Any]) -> tuple[str, list[dict[str, Any]], str | None,
                                                                       str | None, list[dict[str, Any]]]:
        """Split a response into (content, tool_calls_info, first_tool_call_id,
        thinking, malformed_tool_calls). tool_calls_info entries carry
        tool_call_id, function_name, function_arguments and command; malformed
        entries carry tool_call_id, function_name, raw_arguments, parse_error."""
        message = response["choices"][0]["message"]
        content = message.get("content")
        thinking = message.get("reasoning_content") or message.get("thinking")
        tool_calls_info: list[dict[str, Any]] = []
        malformed: list[dict[str, Any]] = []
        for tool_call in message.get("tool_calls") or []:
            fn = tool_call.get("function") or {}
            name, raw = fn.get("name"), fn.get("arguments")
            parsed = None
            if isinstance(raw, dict):  # some gateways return already-parsed arguments
                parsed = raw
            elif raw:
                try:
                    parsed = json.loads(raw)
                except json.JSONDecodeError as exc:
                    self._log_error(f"Tool call arguments could not be parsed as JSON: {exc}")
                    malformed.append({"tool_call_id": tool_call.get("id"), "function_name": name,
                                      "raw_arguments": raw, "parse_error": str(exc)})
                    continue
            command = None
            if name == "execute_bash":
                command = parsed.get("command") if isinstance(parsed, dict) else parsed
                command = command if isinstance(command, str) else None
            tool_calls_info.append({"tool_call_id": tool_call.get("id"), "function_name": name,
                                    "function_arguments": raw, "command": command, "arguments": parsed})
        first_id = tool_calls_info[0]["tool_call_id"] if tool_calls_info else None
        return (content if isinstance(content, str) else ""), tool_calls_info, first_id, thinking, malformed

    def handle_function_call(self, function_info: dict[str, Any]) -> str:
        """Tool result for calls that carry no runnable bash command."""
        name, raw = function_info.get("name"), function_info.get("arguments")
        if isinstance(raw, dict):
            return f"Unknown function: {name}"
        if not raw:
            return "No arguments provided for function call"
        try:
            json.loads(raw)
        except json.JSONDecodeError as exc:
            return (f"ERROR: The JSON arguments provided for function '{name}' could not be parsed. "
                    f"Parse error: {exc}. Please re-issue this tool call with valid, properly formatted JSON "
                    f"arguments (double-quoted strings, newlines escaped as \\n, no trailing commas, a "
                    f"single JSON object).")
        return f"Unknown function: {name}"

    # --- The agent loop ----------------------------------------------------------

    def inject_suggestion(self, suggestion: str) -> bool:
        """Queue a mid-run steering message, delivered at the start of the next step. While a swarm runs it goes
        on the team's chat instead, for all of them: True."""
        if suggestion := (suggestion or "").strip():
            if self.swarm and self.swarm.running:
                with contextlib.suppress(OSError):
                    self.swarm.post("user", suggestion)
                    return True
            self.suggestion_queue.put(suggestion)
            self._news.set()  # (a turn waiting for its subagents takes it at once)
        return False

    def take_suggestions(self) -> list[str]:
        """The steering messages queued so far, emptying the queue."""
        taken = []
        with contextlib.suppress(queue.Empty):
            while True:
                taken.append(self.suggestion_queue.get_nowait())
        return taken

    def _drain_suggestions(self):
        for suggestion in self.take_suggestions():
            self.conversation_history.append({"role": "user", "content": f"[Suggestion from user] {suggestion}"})
            self._log_suggestion(suggestion)

    def _log_suggestion(self, suggestion: str) -> None:
        """The user's *suggestion* reached the conversation (the TUI shows it as a block of its own)."""
        self.sink.emit("LOG", {"text": f"[USER SUGGESTION] {suggestion}", "style": "bold bright_yellow",
                               "suggestion": suggestion})

    def generate_task_summary(self, user_request: str, generation: int = 0):
        """Background: summarize the request in 10-15 words for the panel title
        (falls back to the truncated prompt). An outdated summary is discarded."""
        prompt = (user_request or "").strip()
        if not prompt:
            return
        try:
            response = self.call_llm_api(
                [{"role": "system", "content": "You are a precise summarizer."},
                 {"role": "user", "content": "Summarize the following task in 10 to 15 words. Reply with the "
                                             "summary only, no quotes, no punctuation at the end.\n\n" + prompt}],
                use_tools=False, stream_display=False, enable_thinking=False, show_thinking=False,
                reasoning_effort="low", max_tokens=2048)
            summary = " ".join((response["choices"][0]["message"].get("content") or "").split())
        except Exception as exc:
            if self.debug:
                self._log(f"[TASK TITLE] LLM summary failed: {exc}", style="yellow")
            summary = ""
        summary = summary.replace(self.COMPLETION_MARKER, "").strip() or " ".join(prompt.split())[:80]
        if generation != self._summary_generation:
            return  # a newer request already took over the title
        self.task_summary = summary
        self.sink.emit("TASK_TITLE", {"summary": summary})
        self.save_session("task_summary")

    def _continuation_prompt(self) -> str:
        return (f"{_CONTINUATION_PREFIX} If the task is truly complete, you MUST call task_complete with a "
                f"summary. Otherwise, continue by using the appropriate tools to make progress. Do NOT simply "
                f"describe what needs to be done - take the next concrete step using execute_bash or other "
                f"available tools. Remember: you must keep going until the task is fully finished, then call "
                f"task_complete.")

    @classmethod
    def normalize_todos(cls, items: Any) -> list[dict[str, str]] | None:
        """Task-list items as a model sends them (a list, or a list as JSON text)
        as [{"text", "status"}]; None when they are not a list."""
        if isinstance(items, str):
            with contextlib.suppress(json.JSONDecodeError):
                items = json.loads(items)
        if not isinstance(items, list):
            return None
        todos = []
        for item in items:
            item = item if isinstance(item, dict) else {"text": item}
            text = " ".join(str(item.get("text") or "").split())
            if text:
                status = str(item.get("status") or "").lower().replace("-", "_").replace(" ", "_")
                status = {"completed": "done", "complete": "done", "active": "in_progress"}.get(status, status)
                todos.append({"text": text, "status": status if status in cls._TODO_MARKS else "pending"})
        return todos

    def _todo_text(self) -> str:
        return "\n".join(f"{self._TODO_MARKS[t['status']]} {t['text']}" for t in self.todos) or "(empty)"

    def _todo(self, args: Any) -> str:
        """The todo tool: replace the task list and show it."""
        todos = self.normalize_todos(args.get("items") if isinstance(args, dict) else None)
        if todos is None:
            return ("ERROR: todo needs 'items': the complete task list, as objects with 'text' and 'status' "
                    "(pending, in_progress or done).")
        self.todos = todos
        self.sink.emit("TODO", {"items": [dict(t) for t in self.todos]})
        done = sum(t["status"] == "done" for t in self.todos)
        return f"Task list updated ({done}/{len(self.todos)} done):\n{self._todo_text()}"

    @staticmethod
    def finish_summary(msg: dict) -> str:
        """The summary of an assistant turn's task_complete call, or ""."""
        for tc in msg.get("tool_calls") or []:
            if isinstance(tc, dict) and (tc.get("function") or {}).get("name") == "task_complete":
                return str((_call_args(tc) or {}).get("summary") or "").strip()
        return ""

    # --- Changed files (the TUI's Status pane) ------------------------------------

    _SNAPSHOT_LIMIT = 1 << 20  # larger files are listed as changed, without a diff

    @classmethod
    def file_snapshot(cls, path: str, limit: int = _SNAPSHOT_LIMIT):
        """A file's text for a diff: None when it does not exist, False when it is
        binary, too large, unreadable or a symbolic link."""
        try:
            if os.path.islink(path) or os.path.getsize(path) > limit:
                return False
            with open(path, "rb") as f:
                return f.read().decode("utf-8")
        except (FileNotFoundError, NotADirectoryError):  # (the latter: a file is where its folder was)
            return None
        except (OSError, UnicodeDecodeError):
            return False

    def _note_change(self, path: str, before, via: str, mode: int = 0) -> None:
        """The agent changed *path*, which had the text *before* and the permissions *mode* (0: not known). The first
        change counts, of all and of this request."""
        path = os.path.normpath(path)
        if self._own_file(path):
            return
        # (atomic: subagents report from their threads)
        change = self.changes.setdefault(path, {"before": before, "via": via, "mode": mode})
        change["stat"] = self._stat(path)  # (another one later: somebody else changed it)
        if self.checkpoints:
            self.checkpoints[-1]["files"].setdefault(path, before)
            self.checkpoints[-1]["modes"].setdefault(path, mode)
        self.sink.emit("CHANGES", {"path": path, "count": len(self.changes)})

    @property
    def _touched(self) -> dict:
        """The files changed by this request so far: what they were before it is known."""
        return self.checkpoints[-1]["files"] if self.checkpoints else self.changes

    def _unseen(self, count: int = 1) -> None:
        """Commands of this request whose changes could not be followed (/undo says so)."""
        if self.checkpoints:
            self.checkpoints[-1]["unseen"] += count

    @staticmethod
    def _git(root: str, *args: str, data: bytes = b"") -> subprocess.CompletedProcess | None:
        try:
            return subprocess.run(["git", "--no-optional-locks", "-C", root, *args], capture_output=True,
                                  timeout=10, input=data)
        except (OSError, subprocess.SubprocessError):
            return None

    _STATUS_LIMIT = 5000  # git status entries watched around a command

    def _git_state(self, cwd: str, snapshot: bool = True, excluded: tuple | None = None) -> tuple | None:
        """Before a bash command: (repo root, {path: _stat} of every
        file git reports as modified or untracked, HEAD, the untracked directories
        left out, the untracked paths, the time). Untracked files are listed one by
        one; when there are too many, the largest untracked directories that do not
        hold the working directory are left out. Outside a repository: see _folder_state.
        None when the changes cannot be followed."""
        if not self.track_changes:
            return None
        since = time.time_ns()
        top = self._git(cwd, "rev-parse", "--show-toplevel", "HEAD")
        if not top or not top.stdout.strip():  # (no HEAD yet in a new repository: exit 128, root still printed)
            return self._folder_state(os.path.realpath(cwd), snapshot, since)
        root, _, head = top.stdout.decode("utf-8", "replace").strip().partition("\n")
        root, head = os.path.normpath(root), head.strip() if top.returncode == 0 else ""
        if excluded is None:  # (the agent may have moved into one since)
            excluded = tuple(d for d in self._git_excluded.get(root, ()) if not self._holds_cwd(root, d))
        for attempt in range(2):
            status = self._git(root, "status", "--porcelain", "-z", "--untracked-files=all", "--",
                               *(f":(exclude,literal){d}" for d in excluded))
            if not status or status.returncode:
                return None
            entries = status.stdout.decode("utf-8", "replace").split("\0")
            if len(entries) <= self._STATUS_LIMIT:
                break
            more = () if attempt else self._bulky_dirs(root, entries, len(entries) - self._STATUS_LIMIT)
            if not more:
                return None  # too many to watch cheaply
            excluded += more
        self._git_excluded[root] = excluded
        state, untracked, origin = {}, set(), ""
        for entry in entries:
            if origin:  # the original path of a rename or copy (it has no status letters)
                if origin == "R":  # renamed away: watched as gone, so the change lists it
                    gone = os.path.normpath(os.path.join(root, entry))
                    state[gone] = self._stat(gone)
                origin = ""
                continue
            if len(entry) < 4:
                continue
            origin = entry[0] if entry[0] in "RC" else ""
            path = os.path.normpath(os.path.join(root, entry[3:]))
            if entry.endswith("/") or "__pycache__/" in entry or self._own_file(path):
                continue  # a nested repository; what running Python leaves behind; a session file
            state[path] = self._stat(path)
            if entry[:2] == "??":
                untracked.add(path)
        if snapshot:
            self._keep_texts(state, untracked)
        return root, state, head, excluded, untracked, since

    def _own_file(self, path: str) -> bool:
        """Whether *path* is a session file (they are written while commands run: other tabs', a subagent's
        caller's)."""
        base = self.session_file.removesuffix(str(self.instance_number) if self.instance_number > 1 else "")
        return os.path.basename(path).startswith(_SESSION_BASENAME) or bool(
            base and path.startswith(base) and re.fullmatch(r"\d*(\.lock|\.tmp\.\d+)?", path[len(base):]))

    _FOLDER_LIMIT = 5000  # entries looked at around a command outside a repository
    _FOLDER_SKIPPED = ("__pycache__", ".git", "node_modules", "venv", ".venv", _ARCHIVE_DIR)

    def _folder_state(self, root: str, snapshot: bool, since: int) -> tuple | None:
        """_git_state outside a repository: every file under *root*, all as untracked (HEAD is None).
        None when they are too many to look at around each command."""
        state, folders, seen, end = {}, [root], 0, time.monotonic() + 1
        while folders and root not in self._unwatched:
            with contextlib.suppress(OSError), os.scandir(folders.pop()) as entries:
                for entry in entries:
                    seen += 1
                    if seen > self._FOLDER_LIMIT or time.monotonic() > end:
                        self._unwatched.add(root)
                        break
                    if entry.is_dir(follow_symlinks=False):
                        folders += [entry.path] * (entry.name not in self._FOLDER_SKIPPED)
                    elif entry.is_file() and not self._own_file(entry.path):
                        state[entry.path] = self._stat(entry.path)
        if root in self._unwatched:
            return None
        if snapshot:
            self._keep_texts(state, set(state))
        return root, state, None, (), set(state), since

    def _keep_texts(self, state: dict, untracked: set) -> None:
        """Before a command: the texts of the files that git does not have as they are now, in case it changes them:
        the modified ones and, the latest first (the agent's own are among them), the small untracked ones."""
        texts, left = {}, self._TEXTS_LIMIT
        for path, stat in sorted(state.items(), key=lambda item: item[1] or (0, 0), reverse=True):
            if not stat or path in self._touched or (path in untracked and stat[1] > min(left, 256 * 1024)):
                continue
            left -= stat[1] * (path in untracked)
            kept = self._dirty_text.get(path)
            texts[path] = kept if kept and kept[0] == stat else (stat, self.file_snapshot(path))
        self._dirty_text = texts

    def _holds_cwd(self, root: str, d: str) -> bool:
        """Whether the repository directory *d* ("a/b/") holds the agent's working directory."""
        top = os.path.normcase(os.path.join(root, *d.split("/")))
        return any(os.path.normcase(os.path.join(os.path.realpath(p), "")).startswith(top)
                   for p in (self.cwd, self.start_cwd))

    def _bulky_dirs(self, root: str, entries: list[str], excess: int) -> tuple:
        """Untracked directories (with no tracked file inside) whose files make up
        *excess* of git status' *entries*: the largest first."""
        listed = self._git(root, "status", "--porcelain", "-z", "--untracked-files=normal")
        tops = {e[3:] for e in listed.stdout.decode("utf-8", "replace").split("\0")
                if e.startswith("?? ") and e.endswith("/")} if listed and not listed.returncode else set()
        sizes: collections.Counter = collections.Counter()
        for entry in entries:
            d, inside = "", False
            for part in entry[3:].split("/")[:-1] if entry.startswith("?? ") else ():
                d += part + "/"
                inside = inside or d in tops
                if inside:
                    sizes[d] += 1
        chosen: list[str] = []
        for d, n in sorted(sizes.items(), key=lambda dn: (-dn[1], dn[0].count("/"))):  # parents before children
            if excess <= 0:
                break
            if not d.startswith(tuple(chosen)) and not self._holds_cwd(root, d):
                chosen.append(d)
                excess -= n
        return tuple(chosen)

    @staticmethod
    def _stat(path: str) -> tuple | None:
        """(time, size, mode) of a file (a symbolic link's own); None without one."""
        try:
            st = os.lstat(path)
            return st.st_mtime_ns, st.st_size, st.st_mode
        except OSError:
            return None

    def _note_git_changes(self, before: tuple | None, via: str = "bash") -> None:
        """After a bash command (or an MCP call): record the files it changed, as git status shows them
        (and the files of any commits it made)."""
        after = self._git_state(before[0], snapshot=False, excluded=before[3]) if before else None
        if not after or after[0] != before[0] or (after[2] is None and before[2] is not None):
            self._unseen(bool(before))  # (the repository is gone, or a new one is around it: nothing compares)
            return
        (root, old, head, _, _, since), (_, new, new_head, *_) = before, after
        paths = [p for p in new if p not in old] + [p for p in old if new.get(p, self._stat(p)) != old[p]]
        if head and new_head != head:
            names = self._git(root, "diff", "--name-only", "-z", head, new_head or "HEAD")
            paths += [os.path.normpath(os.path.join(root, n)) for n in
                      (names.stdout.decode("utf-8", "replace").split("\0") if names and not names.returncode else ())
                      if n and os.path.normpath(os.path.join(root, n)) not in old]
        paths, touched = list(dict.fromkeys(paths)), dict(self._touched)
        texts = self._git_texts(root, head, [p for p in paths if p not in old and p not in touched])
        modes = self._git_modes(root, head) if any(text is not None for text in texts.values()) else {}
        # A file that git shows now may have been there, ignored: then its last change is older than the command (by the
        # clock of its disk, another machine's perhaps: only with a changed .gitignore a few milliseconds count).
        since -= 20 * 10 ** 6 if any(os.path.basename(p) == ".gitignore" for p in paths) else 600 * 10 ** 9
        for path in paths:
            before_text = texts.get(path)  # (it matched the commit before the command, or did not exist)
            if path in old:  # it already differed from HEAD: its text before the command, if kept
                cached = self._dirty_text.get(path)
                before_text = cached[1] if cached and cached[0] == old[path] else None if old[path] is None else False
            elif before_text is None and path not in touched:
                with contextlib.suppress(OSError):
                    if os.lstat(path).st_ctime_ns < since:
                        continue  # (not the command's work: /undo must not delete it)
            self._note_change(path, before_text, via, 0 if before_text is None else
                              old[path][2] if old.get(path) else modes.get(path, 0o100644))

    _TEXTS_LIMIT = 8 << 20  # what one command's changed files may add to the session: the rest have no diff

    def _git_texts(self, root: str, commit: str, paths: list[str]) -> dict:
        """The texts *paths* had in *commit*, as file_snapshot gives them (a checkout may change thousands of
        files: two git processes for all of them)."""
        if not commit or not paths:
            return {}
        texts, wanted, left = dict.fromkeys(paths, False), [], self._TEXTS_LIMIT  # (False: git did not tell)
        paths = [p for p in paths if "\n" not in p]
        names = "".join(f"{commit}:{os.path.relpath(p, root).replace(os.sep, '/')}\n" for p in paths)
        found = self._git(root, "cat-file", "--batch-check=%(objecttype) %(objectsize) %(objectname)", data=names.encode())
        for path, row in zip(paths, found.stdout.decode("utf-8", "replace").splitlines() if found else ()):
            kind, _, rest = row.partition(" ")
            if row.endswith(" missing") or kind == "tree":  # it is not in that commit, or was a folder there
                texts[path] = None
            elif kind == "blob":
                size, oid = rest.split()
                if int(size) <= min(left, self._SNAPSHOT_LIMIT):
                    left -= int(size)
                    wanted.append((path, int(size), oid))
        blobs = self._git(root, "cat-file", "--batch=", data="".join(f"{oid}\n" for *_, oid in wanted).encode())
        at = 1  # (each: an empty header line, the text and a line break)
        for path, size, _ in wanted if blobs and not blobs.returncode else ():
            with contextlib.suppress(UnicodeDecodeError):
                texts[path] = blobs.stdout[at:at + size].decode("utf-8")
            at += size + 2
        return texts

    def _git_modes(self, root: str, commit: str) -> dict[str, int]:
        """path -> mode of the files in *commit* that are more than plain ones (0o100755: it can be run, 0o120000: a
        symbolic link)."""
        if self._modes[0] != (root, commit):
            listed = self._git(root, "ls-tree", "-r", "-z", commit)
            rows = listed.stdout.decode("utf-8", "replace").split("\0")[:-1] if listed else ()
            self._modes = (root, commit), {os.path.normpath(os.path.join(root, row.partition("\t")[2])): int(row[:6], 8)
                                           for row in rows if row[:6] != "100644"}
        return self._modes[1]

    # --- /undo ------------------------------------------------------------------------

    def _checkpoint(self, prompt: str, request: dict | None = None, undo: bool = False) -> None:
        """A new entry of the /undo log: the files changed from here on as they were before (_note_change), and what
        else belongs to this point: the request's message (None once the conversation cannot go back to it), the
        task list... The oldest entries go when there are many, or their texts (but the first ones, which
        self.changes has) get large."""
        self.checkpoints.append({
            "prompt": _one_line(prompt), "time": time.time(), "files": {}, "modes": {}, "unseen": 0, "request": request,
            "undo": undo, "hidden": False, "todos": [dict(t) for t in self.todos], "cwd": self.cwd,
            "plan": self.planning, "title": self.task_summary, "jobs": self._job_count})
        sizes = [sum(len(text) for path, text in cp["files"].items() if isinstance(text, str)
                     and text is not self.changes.get(path, {}).get("before")) for cp in self.checkpoints]
        while len(sizes) > 200 or (len(sizes) > 2 and sum(sizes) > self._TEXTS_LIMIT):
            del sizes[0], self.checkpoints[0]

    def _load_checkpoints(self, log: Any, messages: list) -> None:
        """The /undo log of a session file, as far as it holds together (the file may have been edited by hand)."""
        self.checkpoints = []
        for saved in log if isinstance(log, list) else ():
            if not isinstance(saved, dict) or not isinstance(saved.get("files"), dict):
                continue
            self._checkpoint(str(saved.get("prompt") or ""))
            cp, at = self.checkpoints[-1], saved.pop("request", None)
            cp.update({key: saved[key] for key in cp if key != "files" and type(saved.get(key)) is type(cp[key])
                       and key in saved}, jobs=0, todos=self.normalize_todos(saved.get("todos")) or [])
            cp["files"].update({
                path: self.changes.get(path, {}).get("before", False) if before is True else before
                for path, before in saved["files"].items() if isinstance(before, (str, type(None), bool))})
            cp["modes"] = {path: mode for path, mode in cp["modes"].items() if isinstance(mode, int)}
            if type(at) is int and 0 <= at < len(messages) and isinstance(messages[at], dict):
                asked = _one_line(_content_text(messages[at].get("content")))
                cp["request"] = messages[at] if asked.startswith(cp["prompt"].rstrip("…")) else None

    def rewind_index(self, cp: dict) -> int:
        """Where in the conversation the request of an /undo log entry is; -1: the conversation cannot go back to it."""
        return next((i for i, m in enumerate(self.conversation_history) if m is cp["request"]), -1)

    def undo_files(self, index: int) -> list[tuple[str, Any, Any, str, int]]:
        """The files that are not as they were before log entry *index*: (path, its text then, its text now (None: no
        file), why it has to stay as it is ("" when it can go back), its permissions then)."""
        then: dict[str, tuple] = {}
        for cp in reversed(self.checkpoints[index:]):  # (a file's earliest text and permissions count)
            then.update({path: (text, cp["modes"].get(path, 0)) for path, text in cp["files"].items()})
        rows = []
        for path, (before, mode) in sorted(then.items()):
            folder, stat = os.path.isdir(path), self._stat(path)  # (a folder took its place)
            now = None if folder else self.file_snapshot(path, 8 << 20)
            if now != before or before is False or (stat and self._mode_back(stat[2], mode) != stat[2]):
                rows.append((path, before, now, "a symbolic link" if os.path.islink(path) else
                             "it was a symbolic link" if mode >> 12 == 0o12 and now is not None else
                             "not a regular file" if (before is None if folder else now is not None
                                                      and not os.path.isfile(path)) else
                             "what it was is not known: binary, or large" if before is False else
                             "binary, or too large to bring back" if now is False else "", mode))
        return rows

    @staticmethod
    def _mode_back(now: int, then: int) -> int:
        """A file's mode *now* with the permissions it had *then* (0: not known); of the usual ones, all that git
        knows, only whether it can be run counts."""
        if _IS_WINDOWS or not then or then >> 12 == 0o12:
            return now
        if then & 0o777 not in (0o644, 0o755):
            return now & ~0o777 | then & 0o777
        return now | (now & 0o444) >> 2 if then & 0o100 else now & ~0o111

    def undo(self, index: int, conversation: bool) -> tuple[str, str]:
        """Put the files back as they were before the request of log entry *index* and, with *conversation*, take the
        conversation back to there too (all of it stays in /sessions). Only what can be brought back is touched: the
        undo is an entry of the log as well, and undoing that one restores the files. Returns a line for the user
        and, when it left the conversation, the request's text."""
        cp, done, left = self.checkpoints[index], collections.defaultdict(list), []
        at = self.rewind_index(cp) if conversation else -1
        rows = sorted(self.undo_files(index), key=lambda row: row[1] is not None)  # (what goes first makes room)
        name = re.sub("^undo: ", "", cp["prompt"]) if cp["undo"] else cp["prompt"]
        self._checkpoint(("redo: " if name != cp["prompt"] else "undo: ") + name, undo=True)
        for path, before, now, why, mode in rows:
            shown = os.path.relpath(path, self.start_cwd) if path.startswith(os.path.join(self.start_cwd, "")) else path
            try:
                if why:
                    raise OSError(0, why)
                # (first, as this may fail halfway)
                self._note_change(path, now, "file", (self._stat(path) or (0, 0, 0))[2])
                done[self._put_back(path, before, mode)].append(shown)
                self.changes[path]["stat"] = self._stat(path)
            except OSError as exc:
                left.append(f"{shown} ({exc.strerror or exc})")

        def names(paths: list[str]) -> str:
            return ", ".join(paths[:20]) + (f" and {len(paths) - 20} more" if len(paths) > 20 else "")
        what = "; ".join(f"{how}: {names(paths)}" for how, paths in done.items())
        stays = f"not put back: {names(left)}" if left else ""
        if (done or left) and self.conversation_history:
            self.conversation_history.append({"role": "user", "content": (
                f"[UNDO] The user put files back as they were before this{'' if cp['undo'] else ' request'}: "
                f"\"{cp['prompt']}\". {'; '.join(filter(None, (what, stays)))}. "
                f"Read a file again before you edit it.")})
        text = ""
        if at >= 0:
            self.archive_session("undo")
            content, kept = self.conversation_history[at].get("content"), self.conversation_history[:at]
            text = content if isinstance(content, str) else _content_text(content[:1])  # (without its images' notes)
            self.conversation_history = kept if any(m.get("role") == "user" for m in kept) else []
            if left and self.conversation_history:
                self.conversation_history.append({"role": "user", "content": (
                    f"[UNDO] The user took back a request made after this. Its changes to some files are still there: "
                    f"{names(left)}.")})
            self.todos, self.cwd = cp["todos"], cp["cwd"] if os.path.isdir(cp["cwd"]) else self.start_cwd
            self.plan_mode, self._plan_told = self.plan_mode or cp["plan"], cp["plan"]
            self.task_summary, self._summary_generation = cp["title"], self._summary_generation + 1
            self.initial_prompt = next((c["prompt"] for c in reversed(self.checkpoints[:index])
                                        if c["request"] is not None), "")
            self.jobs = {n: job for n, job in self.jobs.items() if n <= cp["jobs"]}  # (the later ones are nobody's)
            self.session_id = _new_session_id()
            for gone in self.checkpoints[index:-1]:
                gone.update(hidden=True, request=None)
        self.save_session("undo")
        return "; ".join(filter(None, (what, stays))) or "no file had changed", text

    def _put_back(self, path: str, before: str | None, mode: int) -> str:
        """Give *path* the text and the permissions it had (None: it did not exist); returns what that did."""
        if before is None:
            os.unlink(path)
            return "deleted"
        if os.path.isdir(path):  # (a folder took its place: only when no file is left in it)
            for folder, *_ in os.walk(path, topdown=False):
                os.rmdir(folder)
        exists = os.path.exists(path)
        if not exists:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            if mode >> 12 == 0o12:
                os.symlink(before, path)
                return "recreated"
            mode = mode or 0o644
            os.close(os.open(path, os.O_CREAT | os.O_WRONLY,  # (a private file is private from the start)
                             {0o644: 0o666, 0o755: 0o777}.get(mode & 0o777, mode & 0o777)))
        with open(path, "w", encoding="utf-8", newline="") as f:
            f.write(before)
        now = os.stat(path).st_mode
        if self._mode_back(now, mode) != now:
            os.chmod(path, self._mode_back(now, mode) & 0o777)
        return "restored" if exists else "recreated"

    def _start_job(self, command: str) -> str:
        """Start *command* in the background, logging to a file; its exit is reported by _report_jobs."""
        self._command_started, label = time.monotonic(), f"{command} &"
        done = lambda result, code: self._show_result(label, result, code, 0.0)  # noqa: E731
        scratch = self._scratch_dir()
        if not scratch:
            return done("ERROR: no writable temp directory for the job's log; run it with nohup ... & instead.", 1)
        self._job_count += 1
        n, log = self._job_count, os.path.join(scratch, f"job-{self._job_count}.log")
        argv = _powershell_argv(command) if _IS_WINDOWS else [_POSIX_SHELL, "-c", _SHELL_PRELUDE + command]
        cwd = self._checked_cwd()
        try:
            with open(log, "wb") as out:
                proc = subprocess.Popen(argv, cwd=cwd, stdin=subprocess.DEVNULL, stdout=out,
                                        stderr=subprocess.STDOUT, start_new_session=not _IS_WINDOWS,
                                        env={**os.environ, **_COMMAND_ENV, **self.command_env, "PWD": cwd},
                                        preexec_fn=_confine_command,
                                        creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0))
        except (OSError, subprocess.SubprocessError) as exc:
            return done(f"ERROR: the background job could not start: {exc}", 1)
        self.jobs[n] = (proc, log, command)
        job = self.job_history[n] = [proc, log, command, time.time(), None]

        def note_end() -> None:
            proc.wait()
            job[4] = time.time()
        threading.Thread(target=note_end, daemon=True, name=f"job-{n}").start()
        stop = f"taskkill /PID {proc.pid} /T /F" if _IS_WINDOWS else f"kill -- -{proc.pid}"
        return done(f"Started background job {n} (pid {proc.pid}) in {cwd}. Its output goes to {log} (read it "
                    f"with tail or grep); you will be told when it exits. Stop it with: {stop}", 0)

    def _report_jobs(self) -> None:
        """Tell the model about background jobs that exited since the last step."""
        for n, (proc, log, command) in list(self.jobs.items()):
            code = proc.poll()
            if code is None:
                continue
            del self.jobs[n]
            code = _shell_code(code)
            try:
                with open(log, "rb") as f:
                    f.seek(max(0, os.path.getsize(log) - 2000))
                    tail = _clean_command_output(f.read().decode("utf-8", errors="replace"))
            except OSError:
                tail = ""
            tail = "\n".join(tail.splitlines()[-20:])
            self._log(f"[JOB {n}] exited with code {code}: {command}", style="cyan")
            self.conversation_history.append({"role": "user", "content": (
                f"[Background job {n} exited with code {code}: {command}]\nLast lines of {log}:\n{tail}")})

    def _compaction_note(self) -> None:
        """After a compaction, restate what the summary may have lost: where
        commands start, the task list, the files changed and the jobs running."""
        notes = []
        if self.cwd != self.start_cwd:
            notes.append(f"Commands start in {self.cwd}.")
        if self.todos:
            notes.append(f"Your current task list (todo tool):\n{self._todo_text()}")
        if self.changes:
            paths = list(self.changes)
            notes.append("Files you changed in this session (read one again before editing it):\n"
                         + "\n".join(f"- {p}" for p in paths[-40:])
                         + (f"\n(and {len(paths) - 40} more)" if len(paths) > 40 else ""))
        if self.jobs:
            notes.append("Background jobs still running:\n" + "\n".join(
                f"- job {n}: {command} (log {log})" for n, (_proc, log, command) in self.jobs.items()))
        if state := self._team_state():
            notes.append(state)
        last = _content_text(self.conversation_history[-1].get("content"))
        if notes and not last.startswith("[CONTEXT COMPACTED]"):
            self.conversation_history.append({"role": "user", "content": "[CONTEXT COMPACTED] " + "\n".join(notes)})

    def _run_tool_calls(self, calls: list[dict[str, Any]], malformed: list[dict[str, Any]]) -> dict | None:
        """Answer every tool call of one assistant turn, in order. User
        suggestions given while rejecting go after all results, keeping the
        tool results adjacent to their assistant turn. Returns the arguments
        of an accepted (and verified) task_complete call, else None."""
        finish = None
        if malformed:
            self._log(f"[INFO] {_count(len(malformed), 'tool call')} had malformed JSON arguments; "
                      f"asking the model to re-issue them.")
        for bad in malformed:
            self.conversation_history.append(self._tool_result(bad["tool_call_id"], (
                f"ERROR: The tool call with id '{bad['tool_call_id']}' (function: '{bad['function_name']}') "
                f"contained malformed JSON arguments that could not be parsed.\n\nParse error: "
                f"{bad['parse_error']}\n\nYour function arguments MUST be a valid JSON object. Ensure:\n"
                f"1. All strings are properly quoted with double quotes\n2. No unescaped newline characters "
                f"inside strings (use \\n instead of literal newlines)\n3. No trailing commas\n4. The entire "
                f"argument string is a single valid JSON object\n\nPlease re-issue the tool call with "
                f"corrected, valid JSON arguments. If you cannot produce valid JSON for this tool call, "
                f"respond with a normal text message instead.")))
        suggestions, subagent_results = [], {}
        alone = len(calls) + len(malformed) == 1
        for index, call in enumerate(calls):
            if self.stop_event.is_set():
                for rest in calls[index:]:
                    self.conversation_history.append(self._tool_result(
                        rest["tool_call_id"], "Not executed: the user stopped the agent before this command ran."))
                break
            tcid, command, name = call["tool_call_id"], call.get("command"), call.get("function_name")
            args = call.get("arguments") if isinstance(call.get("arguments"), dict) else {}
            if name == "todo":
                result = self._todo(call.get("arguments"))
            elif name == "ask_user":
                result = self._ask(args)
            elif name in self.extra_tools:
                result = self.extra_tools[name][1](args)
            elif self.mcp and name == self.MCP_TOOL:
                result = self._mcp_through(args, suggestions)
            elif self.mcp and name in (tools := self.mcp.tools()):
                result = self._mcp_call(name, *tools[name], args, suggestions)
            elif name in ("edit_file", "write_file") and self.no_writes:
                result = self._plan_refusal(f"{name} {args.get('path') or ''}")
            elif name in self.FILE_TOOLS:
                result = self._run_file_tool(name, args, suggestions)
            elif name in (self.SUBAGENT_TOOL, self.CONTROL_TOOL) and not self.subagents:
                result = "Not available: subagents are turned off. Do the work yourself."
            elif name == self.CONTROL_TOOL:
                result = self._control(args)
            elif name == self.SUBAGENT_TOOL:
                if tcid not in subagent_results:  # this turn's subagents start together (one group in the TUI)
                    subagent_results = self._run_subagents([c for c in calls[index:] if c.get("function_name") == name])
                result = subagent_results[tcid]
            elif name in ("task_complete", self.PLAN_TOOL) and not alone:
                result = (f"Not accepted: call {name} on its own, after you have seen the results of your other "
                          f"tool calls.")
            elif name in ("task_complete", self.PLAN_TOOL) and self._subagents_busy:
                result = self._subagents_note(name)
            elif name == self.PLAN_TOOL:
                result, ended = self._present_plan(args, suggestions)
                if ended:
                    finish = {"plan": self.plan_pending}
            elif name == "task_complete":
                summary, problem = self._result_of(args)
                problem = problem or (self.finish_check() if self.finish_check else "")
                result = problem or (self._verify() if self.verify_command else None) or "Task completion accepted."
                if not problem and not result.startswith("[VERIFY FAILED]"):
                    finish = args
                    if summary:  # (markdown: the TUI renders it as it does replies)
                        self.sink.emit("LOG", {"text": summary, "style": "cyan", "markdown": True})
                    self._set_result(summary, "task_complete")
            elif command:
                result = self._run_command(tcid, name, command, args, suggestions)
            elif name == "execute_bash":
                result = ("ERROR: execute_bash requires a 'command' string argument. Re-issue the tool "
                          "call with a JSON object like {\"command\": \"...\"}.")
            else:
                result = self.handle_function_call({"name": name, "arguments": call["function_arguments"]})
            self.conversation_history.append(self._tool_result(tcid, result))
            self.save_session("tool_result")  # a crash keeps every finished result
        images, self._pending_images = self._pending_images, []
        if images:  # (after all the results: a user message between them breaks the pairing)
            self.conversation_history.append({"role": "user", "content": [
                {"type": "text", "text": _IMAGES_NOTE + ", ".join(path for path, _ in images)},
                *(part for _, part in images)]})
        for suggestion in suggestions:
            self.conversation_history.append({"role": "user", "content": f"I suggest you {suggestion}"})
            self._log_suggestion(suggestion)
        if suggestions or images:
            self.save_session("tool_result")
        return finish

    def _not_approved(self, what: str, suggestion: str | None, suggestions: list) -> str:
        """The tool result of a call (a command, or a file tool's name) that was not approved; a
        suggestion typed instead joins *suggestions*, which go after the turn's results."""
        command = what == "command"
        self._log(f"[INFO] {'Command not' if command else 'Not'} approved"
                  + (f" (nobody can approve {'commands ' if command else ''}in this session)." if self.no_approver
                     else " by user."))
        if suggestion:
            suggestions.append(suggestion)
        if self.no_approver:
            return self._refusal(what)
        return "Command execution skipped by user." if command else f"{what} skipped by user."

    def _refusal(self, what: str) -> str:
        """The tool result of a call (a command, or a file tool's name) nobody could approve."""
        if what == "command" and self.auto_approve_reads:
            return ("Not run: nobody can approve commands in this session, and this one is not read-only. "
                    f"{_READ_ONLY_HINT} Get the information with such commands or read_file, or go on without it.")
        return (f"Not run: nobody can approve {'commands' if what == 'command' else what} in this session"
                + (" (only read_file and read-only commands run)." if self.auto_approve_reads else "."))

    def _run_command(self, tcid, name: str, command: str, args: dict, suggestions: list) -> str:
        """An execute_bash call through the approval gate; returns the tool result."""
        background = args.get("background") in (True, "true")  # some models send booleans as strings
        label = f"{command} &" if background else command
        if self.no_writes and (background or not (self._read_only_layer() is not None or _is_read_only(command)
                                                  or _is_web_read(command))):
            return self._plan_refusal(f"$ {label}")
        self.sink.emit("CMD_EXEC", {"command": label, "tool_call_id": tcid, "function_name": name})
        reads = not background and _is_read_only(command)
        approved, suggestion = ((True, None) if self.auto_approve_reads and reads else self.get_user_confirmation(label))
        if not approved:
            return self._not_approved("command", suggestion, suggestions)
        if background:
            self._unseen()
            return self._start_job(command)
        # (a command that only reads changes no file, but a background job may meanwhile)
        cwd, writes = self.cwd, not (reads or self.no_writes)
        git = self._git_state(cwd) if self.jobs or writes else None
        self._unseen(writes and git is None)
        try:
            output, code = self.execute_bash_command(command)
            result = f"Command executed with exit code {code}.\nOutput:\n{output}"
        except CommandTimeoutError as exc:
            result = f"{exc}" + (f"\nOutput before the timeout:\n{exc.output}" if exc.output else "")
        except Exception as exc:
            result = f"Command execution failed: {exc}"
            self._log_error(result)
        self._note_git_changes(git)
        return result + (f"\n[working directory is now {self.cwd}]" if self.cwd != cwd else "")

    # --- MCP tools --------------------------------------------------------------------

    @staticmethod
    def _mcp_about(tool: dict, most: int = 2000) -> str:
        text = str(tool.get("description") or tool.get("title") or "").strip()
        return text if len(text) <= most else text[:most - 1] + "…"

    def _mcp_schemas(self) -> list[dict]:
        """The MCP tools as the model is offered them, each a function. When they would take more than a tenth of the
        prompt, the ones of the largest servers go behind one tool, mcp_call, which names them, describes them when
        asked and calls them."""
        room = self.max_prompt_len - self._reply_cap()
        if self._mcp_offer[0] != (self.mcp.version, room):
            version, offered, rows = self.mcp.version, collections.defaultdict(list), collections.defaultdict(list)
            for name, (server, tool) in self.mcp.tools().items():
                schema = dict(tool["inputSchema"]) if isinstance(tool.get("inputSchema"), dict) else {}
                schema.pop("$schema", None)
                offered[server.name].append({"type": "function", "function": {
                    "name": name, "description": self._mcp_about(tool),
                    "parameters": {"properties": {}, **schema, "type": "object"}}})
                rows[server.name].append((name, _one_line(re.split(r"(?<=\.)\s|\n", self._mcp_about(tool))[0], 100)))
            sizes = {server: self._schema_tokens(schemas) for server, schemas in offered.items()}
            behind: list[str] = []
            for server in sorted(sizes, key=lambda name: -sizes[name]):
                if sum(size for name, size in sizes.items() if name not in behind) > room // 10:
                    behind.append(server)
            schemas = [schema for server in offered if server not in behind for schema in offered[server]]
            if behind:
                named = [row for server in offered if server in behind for row in rows[server]]
                lines = [f"{name}: {what}" if what else name for name, what in named]
                if sum(map(len, lines)) > room // 20 * 3:  # (3 characters are about a token)
                    lines = [name for name, _ in named]
                while len(lines) > 1 and sum(map(len, lines)) > room // 20 * 3:
                    lines = lines[:len(lines) * 3 // 4]
                more = f"\n(and {len(named) - len(lines)} more: search them)" if len(lines) < len(named) else ""
                schemas.append(_tool(
                    self.MCP_TOOL,
                    f"Call a tool of the MCP servers ({', '.join(behind)}). First call it with 'tool' only: it returns "
                    f"that tool's description and parameters. Then call it with 'arguments' too ({{}} when there are "
                    f"none). Words instead of a name search the tools.\nThe tools:\n" + "\n".join(lines) + more, ["tool"],
                    tool={"type": "string", "description": "The tool's name, as listed"},
                    arguments={"type": "object", "description": "The tool's arguments", "additionalProperties": True}))
            self._mcp_offer = (version, room), schemas
        return self._mcp_offer[1]

    def _mcp_note(self) -> str:
        """What the MCP servers say about their use, for the system prompt."""
        ready = [server for server in (self.mcp.servers if self.mcp else ()) if server.state == "ready"]
        notes = "".join(f"\n- {server.name}: {_one_line(server.notes, 1500)}" for server in ready if server.notes)
        return f"\n\n**MCP servers** (their tools are named mcp__SERVER__TOOL):{notes}" if notes else ""

    def _mcp_definition(self, name: str, tool: dict) -> str:
        return json.dumps({"name": name, "description": self._mcp_about(tool, 8000),
                           "parameters": tool.get("inputSchema") or {}}, ensure_ascii=False)

    def _mcp_through(self, args: dict, suggestions: list) -> str:
        """mcp_call: calls the tool it names, describes it when there are no arguments, or searches the tools."""
        name, inner, tools = str(args.get("tool") or "").strip(), args.get("arguments"), self.mcp.tools()
        if isinstance(inner, str):  # (as some models send it)
            with contextlib.suppress(ValueError):
                inner = json.loads(inner or "{}")
        if name not in tools:
            words = [word for word in re.findall(r"[a-z0-9]+", name.lower()) if word != "mcp"]
            found = {known: sum(word in f"{known} {self._mcp_about(tool)}".lower() for word in words)
                     for known, (_, tool) in tools.items()}
            best = sorted((known for known in found if found[known]), key=lambda known: -found[known])[:20]
            return f"No tool is named {name!r}. " + ("The closest:\n" + "\n".join(
                f"{known}: {_one_line(self._mcp_about(tools[known][1]))}" for known in best) if best else
                "See the names in this tool's description.")
        if not isinstance(inner, dict):
            return (f"{self._mcp_definition(name, tools[name][1])}\n"
                    f"Now call {self.MCP_TOOL} with this 'tool' and its 'arguments'.")
        return self._mcp_call(name, *tools[name], inner, suggestions, through=True)

    def _mcp_call(self, name: str, server: McpServer, tool: dict, args: dict, suggestions: list,
                  through: bool = False) -> str:
        """A call of an MCP server's tool through the approval gate; returns the tool result."""
        hints = tool.get("annotations") if isinstance(tool.get("annotations"), dict) else {}
        reads, label = hints.get("readOnlyHint") is True, self.mcp_label(name, args)
        if self.no_writes and not reads:
            return self._plan_refusal(f"{name} (it is not marked read-only)")
        if self.mcp_reads_only and not reads:
            return ("Not run: a swarm's agents may write only in their workspace, so of the MCP tools only those "
                    "marked read-only run. Go on without it.")
        self.sink.emit("CMD_EXEC", {"command": label, "function_name": name})
        shown = "".join(f"\n{json.dumps(key)}:" + (  # (all of it, and no value can look like another argument)
            "".join(f"\n  | {line}" for line in value.splitlines()) if isinstance(value, str) and "\n" in value else
            f" {json.dumps(value, ensure_ascii=False)}") for key, value in args.items())
        # Unasked like a command that only reads; not one said to reach the internet, where arguments may leak
        unasked = self.auto_approve_reads and reads and hints.get("openWorldHint") is not True
        approved, suggestion = (True, None) if unasked else self.get_user_confirmation(name + ("\n" + shown) * bool(shown))
        if not approved:
            return self._not_approved(name, suggestion, suggestions)
        begun = self._command_started = told = time.monotonic()

        def progress(news: dict) -> None:
            nonlocal told
            if time.monotonic() - told >= 1:
                told, of = time.monotonic(), f"/{news['total']}" if news.get("total") else ""
                self.sink.emit("CMD_OUTPUT", {"command": label, "text":
                                              f"[{news.get('progress')}{of}] {_one_line(news.get('message') or '')}\n"})
        git = None if reads else self._git_state(self.cwd)
        self._unseen(not reads and git is None)
        try:
            found = server.call(tool, args, self.stop_event, progress)
            result, code = self._mcp_text(found), int(found.get("isError") is True)
        except McpError as exc:
            result, code = f"ERROR: {server.name}: {exc}", 1
        if code and through:  # (the model may not have asked for them)
            result += f"\nThe tool's parameters: {self._mcp_definition(name, tool)}"
        self._note_git_changes(git, "mcp")
        result = self._finalize_command_output(bytearray(result.encode("utf-8", "replace")))
        return self._show_result(label, result, code, time.monotonic() - begun)

    def _mcp_text(self, result: dict) -> str:
        """An MCP tool's result as text. Its images reach the model as those of read_file do; other data goes to a
        file."""
        parts = []
        for block in result["content"] if isinstance(result.get("content"), list) else ():
            if not isinstance(block, dict):
                continue
            inner = block["resource"] if isinstance(block.get("resource"), dict) else block
            data, mime = inner.get("data") or inner.get("blob"), str(inner.get("mimeType") or "data")
            if isinstance(data, str) and self._scratch_dir():
                self._output_count += 1
                path = os.path.join(self._scratch_dir(), f"mcp-{self._output_count}." + (
                    re.sub(r"\W.*", "", mime.rpartition("/")[2]) or "bin"))
                try:
                    with open(path, "wb") as f:
                        f.write(base64.b64decode(data))
                    image = _image_mime(path)
                    parts.append(self._read_image(path, image) if image else f"[{mime}, saved in {path}]")
                except (OSError, ValueError) as exc:
                    parts.append(f"[{mime} that could not be saved: {exc}]")
            elif block.get("type") == "resource_link":
                parts.append(f"[{block.get('title') or block.get('name') or 'link'}: {block.get('uri')}]")
            elif inner.get("text") is not None:
                parts.append(str(inner["text"]))
        if not parts and result.get("structuredContent") is not None:
            parts.append(json.dumps(result["structuredContent"], indent=1, ensure_ascii=False))
        return "\n".join(parts) or "(no output)"

    def _ask(self, args: dict) -> str:
        """The ask_user tool: the question goes to the user and the run waits for the answer."""
        if not self.ask_user:
            return "Not available: asking the user is turned off. Decide yourself and keep working."
        question = str(args.get("question") or "").strip()
        if not question:
            return "ERROR: ask_user requires a 'question' string argument."
        try:
            answer = self._answer(lambda: self.sink.ask(question))
        except (EOFError, KeyboardInterrupt):
            answer = ""
        if self.stop_event.is_set():
            return "No answer: the user stopped the agent."
        return f"The user answered: {answer}" if answer else "The user gave no answer. Decide yourself and keep working."

    def _present_plan(self, args: dict, suggestions: list) -> tuple[str, bool]:
        """present_plan: the user approves the plan (plan mode ends and the model implements it), asks
        for changes (it revises it), or says no or cannot answer (the run ends, the plan as its result).
        Returns (the tool result, whether the run ends)."""
        plan = str(args.get("plan") or "").strip()
        if not self.planning:
            return "Plan mode is off: no approval is needed, go on with the task.", False
        if not plan:
            return f"ERROR: {self.PLAN_TOOL} needs the plan as a 'plan' string.", False
        self.sink.emit("LOG", {"text": plan, "style": "cyan", "markdown": True})
        answer = ""
        if not self.no_approver:  # asked even with auto-approve: reviewing the plan is the point
            try:
                answer = self._answer(lambda: self.sink.confirm(f"{self.PLAN_TOOL}\n\n{plan}"))
            except EOFError:
                self.no_approver = True
            except KeyboardInterrupt:
                pass
        if self.stop_event.is_set():
            return "No answer: the user stopped the agent.", False
        if answer.lower() in ("y", "yes"):
            self.plan_mode = self._plan_told = False
            self._refresh_system_prompt()
            self._log("[PLAN] Approved: plan mode is off, the agent implements it.", style="green")
            return ("The user approved the plan. Plan mode is off: you may now change files and run commands. "
                    "Implement the plan, tracking its steps with the todo tool, and verify the result."), False
        if answer.lower() not in ("", "n", "no"):
            suggestions.append(answer)
            return ("The user did not approve the plan and asks for changes (their message follows). Revise it "
                    f"(plan mode is still on) and present it again with {self.PLAN_TOOL}."), False
        self.plan_pending = plan
        self._set_result(plan, "plan")
        return ("The plan was not approved" + (" (nobody can approve in this session)" if self.no_approver else "")
                + "; plan mode stays on. Stop here: the user answers in their next message."), True

    @property
    def no_writes(self) -> bool:
        """Only reading tools run: plan mode, or a read-only subagent."""
        return self.planning or self.read_only

    def _run_subagents(self, calls: list[dict[str, Any]]) -> dict[str, str]:
        """spawn_subagent calls: each starts a subagent in the background, a thread; tool_call_id -> the
        result. When one ends, its report reaches the model at its next step (see _read_mail)."""
        results: dict[str, str] = {}
        batch = self._subagent_seq + 1  # this turn's subagents: the number of the first one
        for call in calls:
            args = call.get("arguments") if isinstance(call.get("arguments"), dict) else {}
            task = str(args.get("task") or "").strip()
            if not task:
                results[call["tool_call_id"]] = f"ERROR: {self.SUBAGENT_TOOL} needs a 'task' string: the complete brief."
                continue
            base = _slug(args.get("name")) or "subagent"
            taken = {*self._subagent_runs, "all", "user", "orchestrator"}
            name = next(n for n in (base, *(f"{base}-{i}" for i in range(2, 999))) if n not in taken)
            read_only = self.no_writes or args.get("read_only") in (True, "true")
            sub = self._new_subagent(name, read_only)

            def run(sub=sub, task=task):
                try:
                    report = self._subagent(sub, task, batch)
                except Exception as exc:  # (it must report whatever happens)
                    report = f"[Subagent {sub.name} failed: {exc!r}]"
                with self._subagent_lock:
                    if self._subagent_runs.get(sub.name) is threading.current_thread():  # (not: its run ended)
                        del self._subagent_runs[sub.name]
                        self._mail.append(("", report))
                self._news.set()
            thread = threading.Thread(target=run, daemon=True, name=f"subagent-{name}")
            with self._subagent_lock:
                self._subagent_runs[name] = thread
            self._subagents.append(sub)  # (here: an order may come at once)
            while sub.paused != self.paused:  # (/pause holds the new ones too, whenever it comes)
                sub.pause(self.paused)
            thread.start()
            results[call["tool_call_id"]] = (
                f"Subagent {name} started{' (read-only)' if read_only else ''}: it works in the background and its "
                f"report comes as a message when it ends. Meanwhile go on with other work, or wait for it by "
                f"replying without a tool call (sleep only wastes steps).")
        return results

    @property
    def _subagents_busy(self) -> bool:
        """Subagents still work, or a report (a subagent's: a message for it) has not reached the model yet."""
        return bool(self._subagent_runs or self._mail)

    def _subagents_note(self, name: str) -> str:
        """The result of task_complete or present_plan called while subagents work or a message waits."""
        if any(sender for sender, _ in self._mail):
            return f"Not accepted yet: a new message for you follows. Act on it, then call {name}."
        working = ", ".join(self._subagent_runs)
        return (f"Not accepted while subagents work{f' ({working})' if working else ''}: their reports come as "
                f"messages. Wait for them (reply without a tool call), or stop those whose work is no longer needed "
                f"({self.CONTROL_TOOL}), then call {name}.")

    def _read_mail(self) -> None:
        """What came since the last step reaches the model: the reports of the subagents that ended; in a subagent,
        the messages for it. While others work, their state comes with a report or a message from the user."""
        with self._subagent_lock:
            mail, self._mail = self._mail, []
        for sender, text in mail:
            if sender:
                self.told += [text] * (sender == "the user")
                text = f"[{'Suggestion from user' if sender == 'the user' else 'Message from your caller'}] {text}"
                self.sink.emit("LOG", {"text": text, "style": "bold bright_yellow", "from": sender})
            self.conversation_history.append({"role": "user", "content": text})
        if (mail or not self.suggestion_queue.empty()) and (state := self._team_state()):
            self.conversation_history.append({"role": "user", "content": state})

    def _team_state(self) -> str:
        """The subagents at work, for the model: their steps, time and current command ("": none works)."""
        rows = [f"- {sub.name}: step {sub.step_count} of {sub.max_steps}, "
                f"{_fmt_secs(time.monotonic() - sub.sink.started)}, "
                + (f"paused by {sub.paused_by or 'the user'}" if sub.paused else f"now: {sub.sink.doing or 'thinking'}")
                for sub in self.team().values()]
        return "[Subagents at work]\n" + "\n".join(rows) if rows else ""

    def _control(self, args: dict) -> str:
        """control_subagent: what this agent has its subagents do."""
        who, action, text = (str(args.get(key) or "").strip() for key in ("name", "action", "message"))
        action = action.lower() or "message" * bool(text)
        if action not in _ORDERS or (action == "message" and not text):
            return (f"ERROR: {self.CONTROL_TOOL} needs an 'action' ({', '.join(_ORDERS)}) and, to send a message, "
                    f"the 'message' text.")
        if not (agents := self.named(who)):
            return (f"Not done: no subagent at work is called {who or '(name missing)'} (the report of one that ended "
                    f"comes as a message). At work: {', '.join(self.team()) or 'none'}.")
        if action == "resume" and (held := [a.name for a in agents if a.paused and a.paused_by == "the user"]):
            return f"Not done: the user paused {', '.join(held)}, and resumes it when they want."
        if text and action != "stop":  # (with pause or resume, what to do then)
            self.direct("message", agents, text, "you")
        if action != "message":
            self.direct(action, agents, by="you")
            self._held_told = False
        names = ", ".join(agent.name for agent in agents)
        self._log(f"[agent → {names}] " + " · ".join(filter(None, (action * (action != "message"), text))), "yellow")
        end = time.monotonic() + 5
        for thread in [self._subagent_runs.get(agent.name) for agent in agents] if action == "stop" else ():
            if thread:  # (what it found then comes at the next step)
                thread.join(max(0.0, end - time.monotonic()))
        return {"message": f"Sent: {names} will read it at the next step.",
                "stop": f"Stopped {names}: what was found so far comes as a report.",
                "pause": f"Paused {names} after the current step, until you resume or stop it.",
                "resume": f"Resumed {names}."}[action]

    def _await_subagents(self, deadline: float | None) -> None:
        """A turn without tool calls while subagents work: wait until one reports, the user writes, the
        run stops or its time is up."""
        self._status("subagents")
        while (self._subagent_runs and not self._mail and self.suggestion_queue.empty()
               and not self.stop_event.is_set()):
            if self.paused:
                self._wait_if_paused(self.step_count)
                if not self.stop_event.is_set():
                    self._status("subagents")
                continue
            team = list(self.team().values())
            if team and all(sub.paused and sub.paused_by == "you" for sub in team):
                if not self._held_told:
                    self._held_told = True
                    self.conversation_history.append({"role": "user", "content": (
                        f"[SYSTEM NOTE] You paused every subagent at work ({', '.join(sub.name for sub in team)}), so "
                        f"no report will come: resume or stop them ({self.CONTROL_TOOL})" + (
                            ", or, if the user wants them held, reply without a tool call to wait for the user."
                            if self.sink.listens() else "."))})
                    return
                if not self.sink.listens():  # (nobody else would end this wait)
                    self.direct("resume", team, by="you")
            left = 1.0 if deadline is None else deadline - time.monotonic()
            if left <= 0:
                return
            self._news.wait(min(1.0, left))
            self._news.clear()  # (the loop checks again what it was for)

    def _end_subagents(self) -> None:
        """The run ended: its subagents still working stop (their reports are not needed), with a few
        seconds to end their commands."""
        with self._subagent_lock:
            threads = list(self._subagent_runs.values())
            self._subagent_runs.clear()
            self._mail = [mail for mail in self._mail if mail[0]]  # (a subagent's: its report names them)
        for sub in list(self._subagents):
            sub.request_stop()
        end = time.monotonic() + 5
        for thread in threads:  # (one waiting for an approval goes on when the sink closes)
            thread.join(max(0.0, end - time.monotonic()))

    def agents_endpoint(self) -> tuple[str, str, str]:
        """(API base, model, key) for its subagents and swarm agents: --agents-api-base..., else its own. Its
        own key goes to no other server."""
        if not self.agents_api_base:
            return self.base_url, self.agents_model or self.model, self.api_key
        base = self.agents_api_base.rstrip("/")
        return base, self.agents_model or self.model, self.agents_api_key or (
            self.api_key if base == self.base_url else "none")

    @property
    def agents_apart(self) -> bool:
        """Its subagents and swarm agents run on another endpoint or model."""
        return self.agents_endpoint()[:2] != (self.base_url, self.model)

    def _child(self, main: bool = False, **settings) -> TempleAgent:
        """A fresh agent with this one's settings, for a side task or a swarm, on the endpoint for these or, with
        *main* (a swarm's orchestrator), on this agent's."""
        base, model, key = (self.base_url, self.model, self.api_key) if main else self.agents_endpoint()
        same = (base, model) == (self.base_url, self.model)  # (else the window that lowered this one's is not its)
        child = TempleAgent(
            api_base=base, model=model, api_key=key, show_thinking=self.show_thinking,
            command_timeout=self.command_timeout, max_output_bytes=self.max_output_bytes,
            max_prompt_len=self.max_prompt_len if same else self.asked_prompt_len or self.max_prompt_len,
            compress_algorithm=self.compress_algorithm, compress_target=self.compress_target, fast=self.fast,
            reasoning_effort=self.reasoning_effort, sandbox_enabled=self.sandbox_enabled,
            sandbox_read=self.sandbox_read, sandbox_ports=self.sandbox_ports,
            auto_approve_reads=self.auto_approve_reads, no_approver=self.no_approver, **settings)
        self._equip(child)
        return child

    def _new_subagent(self, name: str, read_only: bool) -> TempleAgent:
        """A fresh agent like this one, for a side task."""
        self._subagent_seq += 1
        sink = SubagentSink(self, name, self._subagent_seq)
        sub = sink.agent = self._child(
            sink=sink, max_steps=min(self.max_steps, _SUBAGENT_MAX_STEPS), sandbox_write_dir=self.sandbox_write_dir,
            sandbox_write=self.sandbox_write, result_format="text", read_only=read_only,
            time_limit=max(60.0, self._deadline - time.monotonic()) if self._deadline else 0)
        sub.task_summary_enabled, sub.start_cwd, sub.cwd = False, self.cwd, self.cwd
        sub.command_env, sub.swarm_note = dict(self.command_env), _SUBAGENT_NOTE.format(steps=sub.max_steps)
        sub.name = name
        return sub

    def _subagent(self, sub: TempleAgent, task: str, batch: int) -> str:
        """The subagent *sub* runs *task*; returns its report for the model (its task_complete summary). Its
        events are SWARM events tagged with its number (START and END frame them); *batch*, the number of the
        first subagent of its turn, groups those started together."""
        sink = sub.sink
        sink.emit("START", {"text": task, "read_only": sub.read_only, "batch": batch})
        try:  # (stopped before it began: this agent, or its run, which ended)
            ended = self.stop_event.is_set() or self._subagent_runs.get(sub.name) is not threading.current_thread()
            status = "stopped" if ended else sub.run(task)
        finally:
            self._subagents.remove(sub)
            self._unseen(sum(cp["unseen"] for cp in sub.checkpoints))
            sub._cleanup()  # (its background jobs end with it)
        self._emit_token_usage(sink.usage["input_tokens"], sink.usage["output_tokens"], cached=sink.usage["cached_tokens"])
        report = sub.final_summary or next((_content_text(m.get("content")).strip() for m in reversed(
            sub.conversation_history) if m.get("role") == "assistant" and _content_text(m.get("content")).strip()), "")
        by = sub.stopped_by if status == "stopped" else ""
        sink.emit("END", {"status": status, "steps": sub.step_count, "duration": time.monotonic() - sink.started,
                          "text": report, "by": {"you": "the agent", "the user": "you"}.get(by, "")})
        cap = 3 * self.max_output_bytes
        report = report if len(report) <= cap else report[:cap] + "\n[... the rest of the report was cut]"
        told = ["[The user does not want this work: do not start it again unless they ask.]\n"] * (by == "the user")
        if status == "error" and sink.error:
            alone = self.agents_apart and sink.error.startswith("[API ERROR]")  # (not this agent's endpoint or model)
            told.append(f"[It failed: {_one_line(sink.error, 500)}" + (
                " Subagents do not run on your model or endpoint, so others will probably fail too: do this work "
                "yourself." if alone else "") + "]\n")
        told += [f"[The user told it while it worked: {_one_line(text, 1000)}]\n" for text in sub.told]
        told += [f"[It ended before it read {'your' if sender == 'you' else 'this'} message"
                 f"{'' if sender == 'you' else ' from the user'}: {_one_line(text, 1000)}]\n"
                 for sender, text in sub._mail if sender]
        ending = f"{status}{f' by {by}' if by else ''}, {_count(sub.step_count, 'step')}"
        return f"[Subagent {sub.name} ({ending}) reports]\n{''.join(told)}{report or '(no report)'}"

    def _todo_reminder(self, calls: list[dict[str, Any]]) -> None:
        """Models tend to update their task list late and in batches: after
        TODO_REMINDER_STEPS steps of tool calls without an update while items
        are open, a one-line reminder goes at the end of the step's last tool result
        (once per state of the list: a long item is not nagged about again)."""
        if any(c.get("function_name") == "todo" for c in calls) or all(t["status"] == "done" for t in self.todos):
            self._todo_quiet = 0
            return
        self._todo_quiet += 1
        if self._todo_quiet < self.TODO_REMINDER_STEPS or self._todo_reminded == self.todos:
            return
        for i in range(len(self.conversation_history) - 1, -1, -1):
            msg = self.conversation_history[i]
            if msg.get("role") == "assistant":
                return  # this step left no tool result to carry it
            if msg.get("role") == "tool":
                current = next((t["text"] for t in self.todos if t["status"] == "in_progress"), None)
                state = f'still shows "{current}" in progress' if current else "has no item in progress"
                self.conversation_history[i] = {**msg, "content": f"{_content_text(msg.get('content'))}\n\n[todo] "
                    f"Your task list {state} and has not changed for {self._todo_quiet} steps. If you finished "
                    f"items since, update it with the todo tool now, along with your next action."}
                self._todo_quiet, self._todo_reminded = 0, [dict(t) for t in self.todos]
                return

    JSON_REJECTIONS = 3  # --result-format json: summaries refused as not JSON before one is taken as it is
    WRAP_UP_SHARE = 0.15  # of --time-limit left when the model is told to finish

    def _result_of(self, args: dict) -> tuple[str, str]:
        """(summary, problem) of a task_complete call: with --result-format json the summary must be one JSON
        value (a whole-text code fence is dropped); problem is the refusal, "" when it is taken."""
        summary = str(args.get("summary") or "").strip()
        if self.result_format != "json":
            return summary, ""
        text = _unfence(summary)
        try:
            value = json.loads(text)
            if not isinstance(value, (dict, list)):
                raise ValueError(f"a JSON {type(value).__name__}, not an object or an array")
        except ValueError as exc:
            self._json_rejections += 1
            if self._json_rejections > self.JSON_REJECTIONS:
                return summary, ""
            return summary, (f"Not accepted: the summary must be one JSON value, an object or an array, and nothing "
                             f"else ({exc}). Call task_complete again with only the JSON: no prose, no code fence.")
        return text, ""

    def _set_result(self, text: str, source: str) -> None:
        """The request's result: the RESULT event (and SHUTDOWN's result). source: task_complete, marker,
        time_limit or max_steps (the last two: the final answer at a limit)."""
        self.final_summary = text
        self.sink.emit("RESULT", {"text": text, "source": source, "complete": source in ("task_complete", "marker")})

    def _wrap_up_note(self, step: int, deadline: float | None) -> bool:
        """Near the end of the request's limits (the last WRAP_UP_SHARE of --time-limit, or the last max(3, 5%)
        of --max-steps) the model is told to finish. True once told."""
        steps_left = self.max_steps - step
        time_left = deadline - time.monotonic() if deadline is not None else None
        near_time = time_left is not None and time_left <= self.time_limit * self.WRAP_UP_SHARE
        if not near_time and steps_left > max(3, self.max_steps // 20):
            return False
        left = f"about {_minutes(time_left)}" if near_time else _count(steps_left, "step")
        self._log(f"[LIMIT] {left} left: the model is told to finish.", style="yellow")
        self.conversation_history.append({"role": "user", "content": (
            f"[SYSTEM NOTE] This request is near its limit: {left} left. Stop exploring and finish now: call "
            f"task_complete with {self._summary_words()}, from what you have found so far, and say what you could "
            f"not check.")})
        return True

    def _final_answer(self, status: str) -> None:
        """At --time-limit or --max-steps: one last call where no tool can be called, whose reply is the
        request's result."""
        reason = (f"its time limit ({_minutes(self.time_limit)})" if status == "time_limit"
                  else f"its step limit ({self.max_steps} steps)")
        self._log(f"[LIMIT] The request reached {reason}: asking for a final answer without tools.", style="yellow")
        what = {"text": "the complete result the task asks for, in full",
                "json": "the result as one JSON value (an object or an array) and nothing else",
                }.get(self.result_format, "what was done, what you found and what is left")
        self.conversation_history = self._sanitize_tool_pairing(self.conversation_history)
        self._read_mail()
        self.conversation_history.append({"role": "user", "content": (
            f"[SYSTEM NOTE] This request has reached {reason}: no more tool calls. Write your final answer now, "
            f"from what you have found so far: {what}. Say what you could not check.")})
        try:
            self._context_compress()
            self.conversation_history = self._sanitize_tool_pairing(self.conversation_history)
            # The tools stay in the request, with tool_choice "none": some servers refuse a history with tool
            # calls in a request without tools. A server that refuses tool_choice, or a model that calls a
            # tool anyway, gets the request once more without them.
            content = ""
            for use_tools in (True, False):
                try:
                    response = self.call_llm_api(list(self.conversation_history), use_tools=use_tools,
                                                 tool_choice="none")
                except Exception:
                    if not use_tools or self.stop_event.is_set():
                        raise
                    continue
                content = self.process_llm_response(response)[0].strip()
                if content or self.stop_event.is_set():
                    break
        except Exception as exc:  # the request ends without an answer, as before
            self._log_error(f"[API ERROR] No final answer: {_describe_error(exc)}")
            return
        if not content:
            return
        self.conversation_history.append({"role": "assistant", "content": content})
        if self.result_format == "json":
            content = _unfence(content)
        self._set_result(content, status)

    def _verify(self) -> str | None:
        """Run --verify after a completion signal: None when it passes, otherwise
        the feedback that sends the model back to work."""
        self._log(f"[VERIFY] Checking the completion signal with: {self.verify_command}", style="cyan")
        self.sink.emit("CMD_EXEC", {"command": self.verify_command, "function_name": "verify"})
        try:  # where the user started it, wherever the agent cd'd to
            output, code = self.execute_bash_command(self.verify_command, cwd=self.start_cwd)
        except CommandTimeoutError as exc:
            output, code = exc.output, f"timeout after {self.command_timeout}s"
        if code == 0:
            return None
        self._log(f"[VERIFY] Failed (exit {code}); the task continues.", style="yellow")
        return (f"[VERIFY FAILED] You signalled completion, but the verification command `{self.verify_command}` "
                f"failed (exit {code}), so the task is NOT complete. Fix the problems, then signal completion "
                f"again.\nOutput:\n{output}")

    def _fit_context_window(self) -> None:
        """Lower max_prompt_len to the context window the endpoint serves the model with, when that is
        smaller: compression then starts before the server refuses a prompt (subagents and swarm agents
        start from the lowered value)."""
        window = _served_context_window(self.client, self.base_url, self.api_key, self.model)
        if window and window < self.max_prompt_len:
            self._log(f"[CONTEXT] {self.model} is served with a {window}-token context window: the max prompt "
                      f"length goes from {self.max_prompt_len} to {window}.", style="yellow")
            self.asked_prompt_len, self.max_prompt_len = self.max_prompt_len, window

    # What an agent learns of its endpoint (refusals, measurements), passed on to the agents started there
    _ENDPOINT_LEARNED = ("_send_reasoning", "_effort_rejected", "_effort_instead", "_token_param", "_token_ratio",
                         "_images_rejected")

    def _equip(self, child: TempleAgent) -> None:
        """A subagent or swarm agent: this agent's reply cap and sampling, and the client and what was learned of
        the endpoint (so it sizes and compresses its context as others do) from an agent on it: this one, or the
        last one started on the second endpoint."""
        child.max_tokens, child.sampling = self.max_tokens, dict(self.sampling)
        child.mcp, child.mcp_reads_only = self.mcp, self.mcp_reads_only

        def at(agent: TempleAgent) -> tuple[str, str, str]:
            return agent.base_url, agent.model, agent.api_key
        peer = self
        if at(child) != at(self):
            peer, self._last_helper = self._last_helper, child
        if peer and at(peer) == at(child):
            child.client = peer.client
            for attr in self._ENDPOINT_LEARNED:
                setattr(child, attr, getattr(peer, attr))
            child._sampling_rejected = set(peer._sampling_rejected)

    def _begin(self, user_request: str) -> int:
        """A request's start: the banner, the request in the history (a fresh one unless it persists),
        saved. Returns the title summarizer's generation."""
        self._fit_context_window()
        if not self._started_banner_shown:
            self._started_banner_shown = True
            base, model, _ = self.agents_endpoint()
            self.sink.emit("SYSTEM", {"text": "[TEMPLE-AGENT STARTED]", "api_base": self.base_url,
                                      **({"agents_api_base": base, "agents_model": model} if self.agents_apart else {}),
                                      "model": self.model, "auto_approve": self.auto_approve,
                                      "max_prompt_len": self.max_prompt_len,
                                      "compress_algorithm": self.compress_algorithm, "fast": self.fast})
        self.sink.emit("USER_REQUEST", {"text": user_request})
        if self.mcp:
            self.mcp.wait(self.stop_event, lambda text: self._log(text, style="dim"))
        self.initial_prompt, self.plan_pending = user_request, ""
        self._summary_generation += 1
        request = {"role": "user", "content": self._with_images(user_request)}
        self._checkpoint(user_request, request)
        if self.persist_history and self.conversation_history:
            self._refresh_system_prompt()
            for msg in self.conversation_history:  # earlier runs' reasoning is no longer needed
                msg.pop("reasoning_content", None)
            self._plan_switch()
            self.conversation_history.append(request)
        else:
            self.conversation_history = [{"role": "system", "content": self.get_system_prompt()}, request]
            self._plan_told = self.planning
            if self.todos:
                self.sink.emit("TODO", {"items": []})
            self.todos, self.cwd = [], self.start_cwd
        self._current_request = request
        self.save_session("user_request")  # the request survives even if the first call dies
        return self._summary_generation

    def _with_images(self, text: str):
        """A request's content: its text, plus the image files it names (see _prompt_images) for the model."""
        parts: list[dict] = [{"type": "text", "text": text}]
        for path in [] if self._images_rejected else _prompt_images(text, self.start_cwd):
            size = os.path.getsize(path)
            if size > _IMAGE_MAX_BYTES:
                self._log(f"[IMAGE] Not attached: {path} is larger than {_IMAGE_MAX_BYTES >> 20} MB.", style="yellow")
                continue
            parts += [{"type": "text", "text": f"[image attached: {path}]"}, _image_part(path, _image_mime(path) or "")]
            self._log(f"[IMAGE] Attached {path} ({max(1, size >> 10)} KB)", style="dim")
        return parts if len(parts) > 1 else text

    def run(self, user_request: str) -> str:
        """Run the agent loop for one request until it completes, is stopped or
        reaches max_steps. With persist_history the request extends the
        existing conversation. Returns the outcome: "complete", "loop_complete"
        (the --loop marker), "max_steps", "time_limit", "stopped" or "error"."""
        generation = self._begin(user_request)
        step = empty_turns = overflow_retries = self._todo_quiet = self._json_rejections = 0
        completed, status = False, "stopped"
        self.final_summary = ""
        usage_before = dict(self.usage_totals)  # SHUTDOWN reports this run's share
        deadline = self._deadline = time.monotonic() + self.time_limit if self.time_limit > 0 else None
        warned, untitled = False, self.task_summary_enabled and self.loop_iteration <= 1
        try:
            while step < self.max_steps and not self.stop_event.is_set():
                self._wait_if_paused(step)
                if self.stop_event.is_set():
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    status = "time_limit"
                    self._log(f"[LIMIT REACHED] Time limit ({_minutes(self.time_limit)}) reached.", style="yellow")
                    break
                if not warned:
                    warned = self._wrap_up_note(step, deadline)
                step += 1
                self.step_count = step
                self._status("llm_call", step)
                if self.debug:
                    self._dump_conversation_history()
                self._report_jobs()
                self._read_mail()
                self._plan_switch()
                self._drain_suggestions()
                if self.on_step:
                    self.on_step()
                if self._context_compress(force=overflow_retries > 0):
                    self._compaction_note()
                    warned &= self.compress_algorithm != "eocc"  # (that note went with the old conversation)
                # Compression can split an assistant/tool pair; repair before saving/sending.
                self.conversation_history = self._sanitize_tool_pairing(self.conversation_history)
                self.save_session("before_llm_call")
                try:
                    response = self.call_llm_api(list(self.conversation_history))
                except Exception as exc:
                    if self.stop_event.is_set():
                        break
                    if _is_context_overflow(exc) and overflow_retries < 2:
                        overflow_retries += 1
                        self._log("[API] The prompt exceeded the model's context window; compressing harder "
                                  "and retrying.", style="yellow")
                        continue
                    self._log_error(f"[API ERROR] {_describe_error(exc)}")
                    status = "error"
                    break
                overflow_retries = 0
                if untitled:  # after the first reply: it never delays the task
                    untitled = False
                    threading.Thread(target=self.generate_task_summary, args=(user_request, generation),
                                     daemon=True).start()
                message = response["choices"][0]["message"]
                if message.get("synthesized_terminal") or message.get("stopped"):
                    status = "complete" if message.get("synthesized_terminal") else "stopped"
                    break
                content, calls, _first_id, thinking, malformed = self.process_llm_response(response)
                if message.get("truncated"):
                    self._log(f"[INFO] The reply hit the output limit ({self._reply_cap()} tokens, thinking "
                              f"included) and was cut off" + ("; its tool call was lost." if not calls else "."),
                              style="yellow")
                if message.get("truncated") and not calls:  # (a half-written call is malformed: lost too)
                    # Retrying the same step would hit the same wall: ask for smaller pieces.
                    empty_turns += 1
                    if empty_turns >= 3:
                        self._log_error("[STOP] The model's replies were cut off at the output limit three times "
                                        "in a row (raise it with --max-tokens).")
                        status = "error"
                        break
                    if content.strip():
                        self.conversation_history.append({"role": "assistant", "content": content})
                    self.conversation_history.append({"role": "user", "content": (
                        f"[SYSTEM NOTE] Your last reply was cut off at the output limit of {self._reply_cap()} "
                        f"tokens (thinking included), so it ended before its tool call was complete and the "
                        f"call was lost. Keep each tool call much smaller: split big files and edits into "
                        f"several calls, e.g. write_file with the first part, then edit_file or "
                        f"`cat >> file <<'EOF'` for the rest, and think more briefly before large writes.")})
                    self.save_session("output_limit")
                    continue
                if not content.strip() and not message.get("tool_calls"):
                    if self._subagents_busy:  # nothing to say: it waits for its subagents
                        self._await_subagents(deadline)
                        continue
                    # Nothing to store. A reasoning-only turn gets a nudge; a truly
                    # empty one is retried as is. Three in a row end the run.
                    empty_turns += 1
                    if empty_turns >= 3:
                        self._log_error("[STOP] The model returned three empty responses in a row.")
                        status = "error"
                        break
                    self._log("[INFO] Empty assistant response; retrying this step.")
                    if thinking and not _is_continuation(self.conversation_history[-1]):
                        self.conversation_history.append({"role": "user", "content": self._continuation_prompt()})
                    continue
                empty_turns = 0
                # The reasoning stays with the turn for the rest of this run ("preserved
                # thinking"): models that see their earlier turns without it learn to
                # skip thinking (see _validate_messages).
                stored = {k: v for k, v in message.items()
                          if k not in ("synthesized_terminal", "stopped", "truncated") and v is not None}
                stored.setdefault("content", None)
                if self.conversation_history[-1].get("role") == "assistant":  # never two assistants in a row
                    self.conversation_history.append({"role": "user", "content": _CONTINUE_PROMPT})
                self.conversation_history.append(stored)
                # Saved before any command runs: a crash mid-command leaves this
                # (unanswered) call on disk, closed as "not re-executed" on reload.
                self.save_session("assistant_message")
                # A text marker ends the run only in a turn without tool calls: the model must
                # see their results first. While subagents work, such a turn waits for them.
                waiting = not (calls or malformed) and self._subagents_busy
                text_turn = not (calls or malformed or waiting)
                loop_done = text_turn and bool(self.loop_iteration) and _has_marker(content, self.LOOP_COMPLETE_MARKER)
                done = loop_done or (text_turn and _has_marker(content, self.COMPLETION_MARKER))
                if calls or malformed:
                    finish = self._run_tool_calls(calls, malformed)
                    self._todo_reminder(calls)
                    if finish is not None:  # task_complete, already verified (or a plan not approved)
                        loop_done = bool(self.loop_iteration) and finish.get("objective_complete") in (True, "true")
                        completed, status = ((False, "plan") if self.plan_pending
                                             else (True, "loop_complete" if loop_done else "complete"))
                        break
                elif waiting:
                    self._await_subagents(deadline)
                elif not done:
                    self.conversation_history.append({"role": "user", "content": self._continuation_prompt()})
                    self.save_session("continuation_prompt")
                if done and self.verify_command and not self.stop_event.is_set():
                    feedback = self._verify()
                    if feedback is not None and not self.stop_event.is_set():
                        self.conversation_history.append({"role": "user", "content": feedback})
                        self.save_session("verify_failed")
                        continue
                if done and not self.stop_event.is_set():
                    completed, status = True, "loop_complete" if loop_done else "complete"
                    self._set_result(_strip_markers(content, (self.COMPLETION_MARKER, self.LOOP_COMPLETE_MARKER)),
                                     "marker")
                    break
            else:
                if step >= self.max_steps:
                    status = "max_steps"
                    self._log(f"[LIMIT REACHED] Maximum steps ({self.max_steps}) reached.", style="yellow")
            if status in ("time_limit", "max_steps") and not self.stop_event.is_set():
                self._final_answer(status)
        finally:
            self._end_subagents()
            self.save_session("loop_terminated")
            self.sink.emit("SHUTDOWN", {"reason": "agent_loop_terminated", "steps": step, "completed": completed,
                                        "status": status, "result": self.final_summary,
                                        "usage": {key: total - usage_before[key]
                                                  for key, total in self.usage_totals.items()}})
        self.sink.close()
        return status

    def run_swarm(self, user_request: str, size: int, timeout: float) -> str:
        """--swarm / /swarm: *user_request* goes to a team of agents (see Swarm) instead of one; the
        swarm's answer joins the conversation as this agent's reply. Returns the outcome, as run() does."""
        generation = self._begin(user_request)
        if self.task_summary_enabled:
            threading.Thread(target=self.generate_task_summary, args=(user_request, generation),
                             daemon=True).start()
        usage_before, status, self.final_summary, self.swarm = dict(self.usage_totals), "error", "", None
        self._status("swarm")
        try:
            self.swarm = Swarm(self, size, timeout, user_request)
            status, answer = self.swarm.run(user_request)
            usage = self.swarm.usage
            self._emit_token_usage(usage["input_tokens"], usage["output_tokens"], cached=usage["cached_tokens"])
            if answer and status != "stopped":
                self.conversation_history.append({"role": "assistant", "content": answer})
                self.sink.emit("LOG", {"text": answer, "style": "cyan", "markdown": True})
                self._set_result(answer, "task_complete" if status == "complete" else status)
        except Exception as exc:  # (OSError: no workspace) the request ends without an answer
            self._log_error(f"[SWARM] {_describe_error(exc)}")
        finally:
            self.save_session("swarm_done")
            self.sink.emit("SHUTDOWN", {"reason": "swarm_terminated", "completed": status == "complete",
                                        "steps": self.swarm.steps() if self.swarm else 0, "status": status,
                                        "result": self.final_summary,
                                        "usage": {key: total - usage_before[key]
                                                  for key, total in self.usage_totals.items()}})
        self.sink.close()
        return status

    def run_loop(self, prompt_file: str, max_iterations: int = 10) -> str:
        """Ralph loop: run the prompt file again and again, each iteration with a
        fresh context (what persists is on disk: the files, AGENTS.md, the plan,
        git), re-reading the file every time, until the model signals
        LOOP_COMPLETE_MARKER (and --verify passes), the run is stopped or fails,
        or max_iterations (0 = unlimited) is reached. Returns "loop_complete",
        "max_iterations", "stopped" or "error"."""
        status = "max_iterations"
        try:
            while not self.stop_event.is_set() and (not max_iterations or self.loop_iteration < max_iterations):
                try:
                    with open(prompt_file, encoding="utf-8") as f:
                        prompt = f.read().strip()
                except OSError as exc:
                    self._log_error(f"[LOOP] Cannot read the prompt file: {exc}")
                    return "error"
                if not prompt:
                    self._log_error(f"[LOOP] The prompt file {prompt_file} is empty.")
                    return "error"
                self.loop_iteration += 1
                self._log(f"[LOOP] Iteration {self.loop_iteration}{f'/{max_iterations}' if max_iterations else ''} "
                          f"with a fresh context · {prompt_file}", style="bold bright_yellow")
                self.persist_history = False  # every iteration starts from the system prompt and the file
                status = self.run(prompt)
                if status in ("loop_complete", "stopped", "error"):
                    break
                status = "max_iterations"
            if self.stop_event.is_set():
                status = "stopped"
            self._log({"loop_complete": f"[LOOP] Objective complete after {_count(self.loop_iteration, 'iteration')}.",
                       "max_iterations": f"[LOOP] Stopped after the maximum of {_count(max_iterations, 'iteration')}.",
                       "stopped": "[LOOP] Stopped.", "error": "[LOOP] Stopped: the iteration failed."}[status],
                      style="green" if status == "loop_complete" else "yellow")
            return status
        finally:
            self.loop_iteration = 0


# --- Swarm (--swarm N, /swarm) ------------------------------------------------------

_SWARM_TOOLS = {
    "post_message": _tool("post_message", "Post a message to the team's chat: every agent reads it at its next step.",
                          ["text"], text={"type": "string", "description": "The message: short and specific"}),
    "spawn_agent": _tool(
        "spawn_agent", "Start a team member: a specialized agent working in parallel, with a context of its own.",
        ["name", "system_prompt", "task"],
        name={"type": "string", "description": "A short unique name, e.g. developer-1"},
        system_prompt={"type": "string", "description": "Its specialization: the role and expertise it brings "
                                                        "(it becomes part of its system prompt)"},
        task={"type": "string", "description": "Its assignment: what to do, which files or parts, what to deliver"},
        fresh={"type": "boolean", "description": "true for a reviewer: it sees neither the plan nor the chat, only "
                                                 "its task and the messages naming it (@name), to judge the result "
                                                 "with fresh eyes"}),
    "stop_agent": _tool(
        "stop_agent", "Stop a team member at once, when its work is no longer needed or goes wrong: what it made stays "
                      "in the workspace and its slot is free. To correct or redirect it, post a message instead.",
        ["name"], name={"type": "string", "description": "Its name, or \"all\""}),
    "wait_for_team": _tool(
        "wait_for_team", "Wait until the team has news (a chat message, an agent finishing), at most `seconds`; "
                         "returns the news and the state of every agent.", [],
        seconds={"type": "integer", "description": "The longest wait (default 120, at most 600)"}),
}


class SwarmSink(EventSink):
    """A swarm agent's sink: its events reach the main sink as SWARM events with its name (whole replies,
    not token streams: several agents at once would interleave them); its approvals go to the main sink,
    one at a time."""

    _SHOWN = ("LOG", "ERROR", "LLM_MESSAGE", "CMD_EXEC", "CMD_COMPLETE", "STATUS_UPDATE", "RESULT")

    def __init__(self, swarm: Swarm, name: str):
        self.swarm, self.name = swarm, name

    def emit(self, kind: str, payload: dict):
        if kind == "TOKEN_USAGE" and not payload.get("estimate"):
            self.swarm.count(payload)
        elif kind in self._SHOWN:
            self.swarm.event(self.name, kind, payload)

    def confirm(self, command: str, agent: str = "") -> str:
        if self.swarm.parent.auto_approve:  # (the TUI's F2 turns it on and off for the whole swarm)
            return "y"
        sink, agent = self.swarm.sink, self.swarm.members[self.name]["agent"]
        return sink.ask_for(agent, self.swarm.approvals, lambda: sink.confirm(command, self.name))


class SubagentSink(EventSink):
    """A subagent's sink (spawn_subagent): its events reach its caller's sink as SWARM events under its name
    and number (whole replies, not token streams: subagents run in parallel), the files it changes join the
    caller's, its token usage is added up, and its approvals go to the caller's sink one at a time (the
    caller's own included)."""

    def __init__(self, parent: TempleAgent, name: str, number: int = 0):
        self.parent, self.name, self.number = parent, name, number
        self.agent: TempleAgent | None = None
        self.usage = dict.fromkeys(("input_tokens", "output_tokens", "cached_tokens"), 0)
        self.started, self.doing, self.error = time.monotonic(), "", ""  # (the command it runs, its last error)
        self.asked = False  # it read a message of the user: its next text answers it

    def emit(self, kind: str, payload: dict):
        if kind in ("CMD_EXEC", "CMD_COMPLETE"):
            self.doing = "" if kind == "CMD_COMPLETE" else _one_line(TempleAgent.command_label(
                payload.get("function_name"), payload.get("command", "")), 100)
        elif kind == "ERROR":
            self.error = str(payload.get("text") or "")
        if kind == "TOKEN_USAGE" and not payload.get("estimate"):
            for key in self.usage:
                self.usage[key] += payload.get(key) or 0
        elif kind == "CHANGES" and self.agent and payload.get("path") in self.agent.changes:
            change = self.agent.changes[payload["path"]]
            self.parent._note_change(payload["path"], change["before"], change["via"], change["mode"])
        elif kind in SwarmSink._SHOWN or kind in ("START", "END", "MESSAGE"):
            said = str(payload.get("text") or "").replace(TempleAgent.COMPLETION_MARKER, "").strip()
            if self.asked and kind == "LLM_MESSAGE" and said and not payload.get("label"):
                self.asked = False
                self.emit("MESSAGE", {"text": said})
            self.asked = self.asked or payload.get("from") == "the user"
            self.parent.sink.emit("SWARM", {**payload, "agent": self.name, "event": kind, "subagent": self.number})

    def confirm(self, command: str, agent: str = "") -> str:
        if self.parent.auto_approve:  # (read live: F2 turns it on and off)
            return "y"
        sink = self.parent.sink
        return sink.ask_for(self.agent, self.parent._asking, lambda: sink.confirm(command, self.name))


class Swarm:
    """--swarm N / /swarm: an orchestrator agent designs a team of up to N specialized agents for one
    request, starts them (threads, each with a context of its own) and coordinates them over a chat file;
    its final answer is the swarm's. They can read anything but write only in the swarm's private
    workspace, work/swarm/<id>/ (the chat is there), and its $TMPDIR: when the sandbox is on, Landlock
    confines the orchestrator's thread and every thread and command it starts. When it ends, the processes
    its commands left running (they carry its tag in their environment) are stopped and $TMPDIR removed."""

    def __init__(self, parent: TempleAgent, size: int, timeout: float, request: str):
        self.parent, self.sink, self.size, self.timeout = parent, parent.sink, max(1, size), timeout
        slug = "-".join(re.findall(r"[a-z0-9]+", request.lower())[:6])[:40] or "task"
        self.dir = os.path.join(parent.cwd, "work", "swarm", f"{datetime.now():%Y%m%d-%H%M%S}-{slug}")
        os.makedirs(self.dir, exist_ok=True)
        self.channel = os.path.join(self.dir, "channel.md")
        with open(self.channel, "w", encoding="utf-8") as f:
            f.write(f"# The swarm's chat. Task: {' '.join(request.split())[:300]}\n"
                    f"# One message per line, \"name: text\" (its next lines indented).\n\n")
        self.members: dict[str, dict] = {}  # name -> agent, role, state, action, read (chat offset), thread
        self.lock, self.approvals, self.news = threading.Lock(), threading.Lock(), threading.Condition()
        self.usage = dict.fromkeys(("input_tokens", "output_tokens", "cached_tokens"), 0)
        self.started, self.nudged, self.review_nudged = time.monotonic(), False, False
        self.ended = 0.0
        self.tmp = tempfile.mkdtemp(prefix="temple-swarm-")  # (short: a Unix socket's path is at most 107 bytes)
        self.tag = os.path.basename(self.tmp)
        atexit.register(shutil.rmtree, self.tmp, True)  # (cleanup() removes it, unless the program quits first)

    @property
    def running(self) -> bool:
        return self.members.get("orchestrator", {}).get("state") == "running"

    # The chat ---------------------------------------------------------------------

    def post(self, sender: str, text: str) -> None:
        text = "\n  ".join(line.rstrip() for line in str(text).strip().splitlines()) or "(empty)"
        with self.lock, open(self.channel, "a", encoding="utf-8") as f:
            f.write(f"{sender}: {text}\n")
        self.event(sender, "MESSAGE", {"text": text})
        with self.news:
            self.news.notify_all()

    def unread(self, name: str) -> list[str]:
        """The chat's lines since *name* last read them, without its own."""
        member = self.members[name]
        with self.lock, open(self.channel, "rb") as f:
            if os.fstat(f.fileno()).st_size < member["read"]:  # the file was rewritten: read it again
                member["read"] = 0
            f.seek(member["read"])
            new = f.read().decode("utf-8", "replace")
            member["read"] = f.tell()
        lines, skip = [], False
        for line in new.splitlines():
            if not line.startswith("  "):  # (an indented line continues the message above it)
                skip = not line.strip() or line.startswith(("#", f"{name}:"))
            if not skip:
                lines.append(line)
        return lines

    def _unheard(self) -> list[str]:
        """The user's messages that the orchestrator has not read yet (they stay unread)."""
        orch = self.members["orchestrator"]
        at, lines = orch["read"], "\n".join(self.unread("orchestrator"))
        orch["read"] = at
        return [text.replace("\n  ", "\n") for text in re.findall(r"(?m)^user: (.*(?:\n  .*)*)", lines)]

    def transcript(self) -> list[str]:
        with contextlib.suppress(OSError), open(self.channel, encoding="utf-8", errors="replace") as f:
            return [line for line in f.read().splitlines() if line.strip() and not line.startswith("#")]
        return []

    def _for(self, name: str, lines: list[str]) -> str:
        """What *name* gets of the chat's *lines*: the orchestrator, all; an agent, the orchestrator's messages and
        the user's (not one that starts with another's @name), finish notices and those naming it (@name, @all); a
        fresh reviewer, only those naming it by name. Then how many others there were, and a word when the user
        wrote to it (agents busy with their task passed over a question)."""
        msgs: list[list[str]] = []
        for line in lines:
            if line.startswith("  ") and msgs:
                msgs[-1].append(line)
            else:
                msgs.append([line])
        mine, other, asked, lead = [], 0, False, name == "orchestrator"
        for msg in msgs:
            sender, _, text = msg[0].partition(": ")
            whole, to = "\n".join(msg), re.match(r"@([\w-]+)", text)
            named, team = re.search(rf"@{re.escape(name)}(?![\w-])", whole), not (to and to[1] in self.members)
            if lead or named or not self.members[name].get("fresh") and (
                    sender == "orchestrator" or sender == "user" and team
                    or text.startswith("[finished:") or "@all" in whole):
                mine += msg
                asked |= sender == "user" and bool(named or lead and team)
            else:
                other += 1
        if mine and other:
            mine.append(f"({other} more between other agents: in {self.channel})")
        if asked:
            mine.append("(The user waits for your answer: post_message, now, a sentence or two.)")
        return "\n".join(mine)

    def _deliver(self, name: str) -> None:
        """At each step: the chat's news for *name* (the orchestrator first posts what the user typed before the
        team was up)."""
        if name == "orchestrator":
            for text in self.parent.take_suggestions():
                self.post("user", text)
        if news := self._for(name, self.unread(name)):
            self.members[name]["agent"].conversation_history.append(
                {"role": "user", "content": "[Swarm chat] New messages:\n" + news})

    # The team -----------------------------------------------------------------------

    def _agent(self, name: str, role: str, note: str, fresh: bool = False) -> TempleAgent:
        p, left = self.parent, self.timeout - (time.monotonic() - self.started)
        agent = p._child(main=name == "orchestrator", sink=SwarmSink(self, name), max_steps=p.max_steps,
                         sandbox_write_dir=self.dir, sandbox_write=[self.dir, self.tmp], time_limit=max(60.0, left))
        agent.task_summary_enabled, agent.start_cwd = False, self.dir  # (commands start there)
        agent.command_env = {"TMPDIR": self.tmp, "TMUX_TMPDIR": self.tmp, "TEMPLE_SWARM": self.tag}
        agent.name, agent.swarm_note, agent.mcp_reads_only = name, note, True
        agent.on_step = lambda: self._deliver(name)
        agent.extra_tools = {"post_message": (_SWARM_TOOLS["post_message"], lambda args: self._post(name, args))}
        self.members[name] = {"name": name, "role": role, "agent": agent, "state": "running", "action": "",
                              "read": 0, "thread": None, "fresh": fresh}
        while agent.paused != p.paused:  # (/pause holds the whole team, whenever it comes)
            agent.pause(p.paused)
        return agent

    def _run_member(self, name: str, task: str) -> None:
        member = self.members[name]
        agent = member["agent"]
        try:
            status = agent.run(task)
        except Exception as exc:  # one agent crashing must not take the team down
            status, agent.final_summary = "error", f"crashed: {exc!r}"
        member["state"] = status
        by = f" by {agent.stopped_by}" if status == "stopped" and agent.stopped_by else ""
        if name != "orchestrator":  # (why it failed, when it did)
            self.post(name, f"[finished: {status}{by}] {agent.final_summary or member.get('error') or '(no summary)'}")

    BUILD = 0.6  # agents started before this share of the time stop there: the rest is for reviews and fixes
    # How a deliverable is used for real, for the prompts' checks and reviews (any kind of task, not one)
    USE_IT = ("a program through its real interface, on real input (a terminal program in tmux: send-keys, then "
              "capture-pane -p shows the screen; a web page in a headless browser, as a screenshot; a service "
              "through real requests), a library through its public API, a document or report read in full as its "
              "reader will")

    def _lead(self, request: str) -> None:
        """The orchestrator's thread: limited to writing in the workspace and $TMPDIR and to signalling its own
        processes (a pkill cannot reach the user's), with all it starts."""
        if self.parent.sandbox_enabled:
            try:
                _landlock(None, [self.dir, self.tmp], signals=False).apply()
            except Exception as exc:
                self.event("orchestrator", "ERROR", {"text": f"[SWARM] writes could not be limited: {exc}"})
        self._run_member("orchestrator", request)

    def run(self, request: str) -> tuple[str, str]:
        """(the orchestrator's outcome, the swarm's answer)."""
        orch = self._agent("orchestrator", "designs the team, coordinates it and answers", self._lead_note())
        orch.time_limit += 300  # after the team's time is up: a few minutes to check its work and answer
        orch.extra_tools.update(spawn_agent=(_SWARM_TOOLS["spawn_agent"], self._spawn),
                                stop_agent=(_SWARM_TOOLS["stop_agent"], self._stop_agent),
                                wait_for_team=(_SWARM_TOOLS["wait_for_team"], self._wait))
        orch.finish_check = self._still_working
        lead = threading.Thread(target=self._lead, args=(request,), daemon=True, name="swarm-orchestrator")
        lead.start()
        while lead.is_alive() and not self.parent.stop_event.wait(0.3):
            pass
        self.ended = time.monotonic()
        self.stop()  # stopped by the user, or the orchestrator is done: nobody works on
        for thread in [lead, *(m["thread"] for m in list(self.members.values()) if m["thread"])]:
            thread.join(30)
        with contextlib.suppress(OSError):  # typed too late: as an agent's unread messages
            for text in self._unheard():
                self.parent.suggestion_queue.put(text)
        self.cleanup()
        status = "stopped" if self.parent.stop_event.is_set() else self.members["orchestrator"]["state"]
        return status, orch.final_summary

    def _tagged(self) -> list[int]:
        """The processes started by the team's commands, their children included: they inherit the tag."""
        tag, pids = f"TEMPLE_SWARM={self.tag}".encode(), []
        for path in glob.glob("/proc/[0-9]*/environ"):
            with contextlib.suppress(OSError, ValueError), open(path, "rb") as f:
                if tag in f.read().split(b"\0"):
                    pids.append(int(path.split("/")[2]))
        return pids

    def cleanup(self) -> None:
        """At the end: stop what the team left running (servers, browsers, nohup jobs), remove $TMPDIR."""
        left = self._tagged()
        for sig, grace in ((signal.SIGTERM, 3.0), (getattr(signal, "SIGKILL", signal.SIGTERM), 1.0)):
            for pid in self._tagged():
                with contextlib.suppress(OSError):
                    os.kill(pid, sig)
            end = time.monotonic() + grace
            while self._tagged() and time.monotonic() < end:
                time.sleep(0.1)
        if left:
            alive = self._tagged()
            self.event("orchestrator", "LOG", {"text": f"[SWARM] Stopped {len(left) - len(alive)} processes the team "
                       f"left running" + (f"; these resist: {alive}" if alive else "")})
        shutil.rmtree(self.tmp, ignore_errors=True)

    def stop(self) -> None:
        for member in list(self.members.values()):
            if member["state"] == "running":
                member["agent"].request_stop()

    def steps(self) -> int:
        return self.members["orchestrator"]["agent"].step_count if "orchestrator" in self.members else 0

    def event(self, name: str, kind: str, payload: dict) -> None:
        """An agent's event: its latest action for the team view, then a SWARM event for the main sink."""
        member = self.members.get(name)
        if member is not None and kind in ("CMD_EXEC", "LLM_MESSAGE", "ERROR"):
            member["error" if kind == "ERROR" else "action"] = " ".join(
                str(payload.get("command") or payload.get("text") or "").split())[:300]
        self.sink.emit("SWARM", {**payload, "agent": name, "event": kind})

    def count(self, usage: dict) -> None:
        with self.lock:
            for key in self.usage:
                self.usage[key] += usage.get(key, 0) or 0

    def status_text(self) -> str:
        rows = [f"- {m['name']}: " + (f"{'paused by the user' if m['agent'].paused else 'working'} · "
                                      f"{m['action'][:120] or 'starting'}" if m["state"] == "running"
                                     else f"{m['state']} · {(m['agent'].final_summary or '')[:400]}")
                for m in list(self.members.values()) if m["name"] != "orchestrator"]
        used = (time.monotonic() - self.started) / 60  # (the models cannot tell the time: guesses cut reviews short)
        late = (used * 60 >= self.BUILD * self.timeout and len(rows)
                and not any(m.get("fresh") for m in self.members.values()))
        return ("Team:\n" + ("\n".join(rows) or "nobody yet: start agents with spawn_agent")
                + f"\nTime: {used:.0f} of the team's {self.timeout / 60:.0f} minutes used, "
                  f"{max(0.0, self.timeout / 60 - used):.0f} left."
                + (" The build time is over and no fresh reviewer has started: start the review now, so there is "
                   "time to fix what it finds." if late else ""))

    # The orchestrator's tools ---------------------------------------------------------

    def _post(self, name: str, args: dict) -> str:
        text = str(args.get("text") or "").strip()
        if not text:
            return "ERROR: post_message needs a 'text' string."
        self.post(name, text)
        return "Posted to the chat."

    def _spawn(self, args: dict) -> str:
        name = _slug(args.get("name"))
        role, task = (str(args.get(key) or "").strip() for key in ("system_prompt", "task"))
        fresh = args.get("fresh") in (True, "true", "True", 1)
        workers = sum(m["state"] == "running" for m in list(self.members.values()) if m["name"] != "orchestrator")
        if not (name and role and task):
            return "ERROR: spawn_agent needs a name, a system_prompt and a task."
        if workers >= self.size:
            return (f"Not started: {self.size} agents are at work, the most at once. Give the work to one of them "
                    f"on the chat, wait for one to finish, or stop one (stop_agent).")
        if name in self.members or name in ("user", "all"):
            return f"Not started: the name {name} is taken."
        agent = self._agent(name, role, self._member_note(name, role, fresh), fresh)
        if fresh:  # (it starts reading the chat from here: only what names it from now on)
            self.members[name]["read"] = os.path.getsize(self.channel)
        build_left = self.BUILD * self.timeout - (time.monotonic() - self.started)
        until = "the swarm's deadline"
        if not fresh and build_left < agent.time_limit:  # (builders asked to wrap up kept on polishing: no review)
            agent.time_limit = min(agent.time_limit, max(build_left, 300.0))
            until = "the build deadline (the rest of the time is for reviews and fixes)"
        thread = self.members[name]["thread"] = threading.Thread(target=self._run_member, args=(name, task),
                                                                 daemon=True, name=f"swarm-{name}")
        thread.start()
        self.event(name, "START", {"text": role})
        return (f"Started {name} ({workers + 1} at work, at most {self.size}) with its task; "
                + ("it sees only messages naming it (@" + name + ")" if fresh else "it reads the chat at every step")
                + f". Its {agent.time_limit / 60:.0f} minutes run out at {until}.")

    def _stop_agent(self, args: dict) -> str:
        agents = [agent for agent in self.parent.named(args.get("name")) if agent.name != "orchestrator"]
        if not agents:
            return f"Not done: no agent at work is called {args.get('name')}.\n\n{self.status_text()}"
        self.parent.direct("stop", agents, by="the orchestrator")
        end = time.monotonic() + 5
        for agent in agents:  # (its slot is free once it has ended)
            self.members[agent.name]["thread"].join(max(0.0, end - time.monotonic()))
        return f"Stopped {', '.join(agent.name for agent in agents)}: what was made is in the workspace."

    def _wait(self, args: dict) -> str:
        try:
            seconds = min(600, max(5, int(args.get("seconds") or 120)))
        except (TypeError, ValueError):
            seconds = 120
        end, orch = time.monotonic() + seconds, self.members["orchestrator"]
        with self.news:  # (2 s polls: a message appended with echo >> notifies nobody)
            while (os.path.getsize(self.channel) <= orch["read"] and not orch["agent"].stop_event.is_set()
                   and time.monotonic() < end):
                self.news.wait(min(2.0, max(0.0, end - time.monotonic())))
        lines = self.unread("orchestrator")
        return ("New on the chat:\n" + self._for("orchestrator", lines) if lines else f"No news in {seconds} s.") \
            + "\n\n" + self.status_text()

    def _still_working(self) -> str:
        if len(self.members) == 1 and not self.nudged:  # (once: the orchestrator may know better)
            self.nudged = True
            return ("Not accepted: this is a swarm request and you started no team. Delegate: start agents with "
                    "spawn_agent (to build, test or review the work), then wait_for_team, check their work and answer.")
        busy = [m["name"] for m in list(self.members.values()) if m["name"] != "orchestrator" and m["state"] == "running"]
        if busy:
            return (f"Not accepted: {', '.join(busy)} still working. Call wait_for_team until they finish (or ask them "
                    f"on the chat to wrap up, or stop with stop_agent those no longer needed), then task_complete.")
        if self._unheard():
            return ("Not accepted yet: the user has just written on the chat, and the message follows. Act on it, then "
                    "call task_complete.")
        left = self.timeout - (time.monotonic() - self.started)
        if (len(self.members) > 1 and not any(m.get("fresh") for m in self.members.values())
                and left > 300 and not self.review_nudged):  # (once, with time for it: a plan's review gets skipped)
            self.review_nudged = True
            return (f"Not accepted: no fresh reviewer has judged the result, and {left / 60:.0f} minutes are left. "
                    f"Start one with spawn_agent fresh=true: it uses every entry as the user will and compares them; "
                    f"have its findings fixed, then finish.")
        return ""

    # The system-prompt notes -------------------------------------------------------------

    def _lead_note(self) -> str:
        team = "one agent" if self.size == 1 else f"up to {self.size} agents at once"
        apart = (f"\n- The agents run on another model ({self.parent.agents_endpoint()[1]}), cheaper and faster than "
                 f"you, which may miss what you would see: settle the design and the difficult decisions yourself, in "
                 f"the plan and the briefs, give narrower tasks, and check what you rely on in their work."
                 ) if self.parent.agents_apart else ""
        return f"""

**Swarm orchestrator:** the user asked for a swarm: you lead a team of agents working in parallel on the request, each with a context of its own, all on this machine. You design the team, coordinate it and give the final answer; the team does the work.
- Delegate, even when the task looks small enough to do alone: take a short look at the task (read the relevant files; the project is {self.parent.cwd}), then start the team before doing any of the work yourself: {team} (an agent's slot frees when it finishes). Start each with spawn_agent: a short name (developer-1, researcher-1), a system prompt making it an expert in its role, and a brief: the goal, its files, what to deliver, what is out of scope, and how it is checked. Give goals and limits, not the implementation.{apart}
- First make the check: decide how the result will be judged and turn that into a script in the workspace (e.g. check.sh) that tests the deliverable and prints numbers against targets. That it runs without errors is the floor, not the check: measure the qualities the user asked for, on the actual output (a program's behavior under tests, the facts and sources of a report, the numbers of an analysis, what a page or screen shows), so a poor result scores low. Check the deliverable the way the user will use it ({self.USE_IT}) and measure what it produces as it is used, not a test mode or hook made for checking: those may add measurements, never replace it. Before relying on the check, make sure it fails a broken version (a stub, an empty or wrong output). The check serves the user's request: when it is wrong, fix the check, never bend the deliverable to it (a hard-coded answer for the check's input, a change that only moves the check's numbers). Write it yourself or make it one agent's first task, and name it in the plan: every agent runs it before reporting, and it ranks alternatives. When a review finds a defect the check missed, add it to the check.
- Size the team to the task: a small change, one builder and a reviewer; one hard piece that decides the result (a core algorithm, a tricky bug, the crux of an analysis or a design), a race: 2 or 3 builders make it independently, each in a directory of its own and with a different approach, post their check scores to @all as they improve and may copy what works from the best (never editing another's files), and the winner is chosen by comparing them all (below), not by which finishes first; parts of similar difficulty that are truly independent, one agent each. When several agents make parts of one deliverable, first settle what the parts share (style, names, formats, interfaces) in one shared file they all use, so the parts fit together. Any one file has one writer.
- Review: when a deliverable is ready, start a reviewer with fresh=true: it sees neither the plan nor the chat, only its task (what to review, the check, the criteria), so it judges with fresh eyes. Every part of the deliverable is reviewed, not a sample: when it has many parts (chapters, pages, modules), split them among several fresh reviewers, each with the same criteria, and have one of them also check that all the parts fit together (the same style, names and formats; the links or calls between them work). Agents started in the first {self.BUILD:.0%} of the time stop there (the build deadline): the rest is for reviews and fixes, by agents started then. In a race, when every entry is in or the build deadline comes, have one fresh reviewer compare them all side by side, against the same criteria and the user's request, and rank them with reasons: first whether it works as the user will use it (a defect the user would hit at once outweighs any feature), then quality. Never drop an entry unseen: every finished entry is compared before one is chosen. Pass its findings to a fixer (a new agent that from then on is the chosen file's one writer), which decides what to fix. One review-and-fix round is the norm: after the fixes, run the check and finish; start another round only if the check fails or the review found a defect the user would plainly notice, not for polish.
- Scope the work to what the team can finish well in its time: a simple version that works beats an ambitious one that does not. Ask for something working end to end within the first third of the time, then improve it in rounds; integrate and check the pieces as they land, not at the end. Do not edit a file an agent is working on: post the fix to it.
- Commands start in the swarm's private workspace {self.dir}. Everyone, you included, can read anything but write only there and in $TMPDIR ({self.tmp}), not /tmp: everything else is read-only (Permission denied), so keep every file in the workspace. To change the project, have the team work on a copy in the workspace and deliver the change as a patch file there: git clone -q {self.parent.cwd} {self.dir}/repo in a git repository, else rsync -a --exclude=work {self.parent.cwd}/ {self.dir}/repo/ (the workspace is inside the project: a plain cp -r would copy it into itself).
- The team chats in {self.channel} with post_message (never by editing the file). You get every message at your steps; an agent gets yours, the user's, finish notices and those naming it (@name, or @all), so name whom a message is for. Post the plan first (a long plan goes in a file in the workspace, named in the post). To wait for news (messages, agents finishing) call wait_for_team instead of polling: it also tells the time used and left, so plan by it, not by estimates. Messages from "user" come from the person who asked: follow them, and answer on the chat in a sentence or two (one that starts with an agent's @name went to that agent, which answers it: take it into account). An agent "stopped by the user" does work the user does not want: do not start another for it.
- Steer the team: answer questions, settle conflicts, reassign work, stop an agent whose work is no longer needed or goes wrong (stop_agent). When every agent has finished, use the deliverable yourself as the user will (as for the check: for real, not a test mode) and run the check, then call task_complete with the final answer: it is the swarm's answer to the user, who saw none of this, so give the results and where they are (e.g. the patch and how to apply it). When the swarm ends, every process the team started (servers, browsers) is stopped and $TMPDIR is removed: tell the user how to start what they need, not a URL that will be gone."""

    def _member_note(self, name: str, role: str, fresh: bool = False) -> str:
        chat = (f"- You are a fresh pair of eyes: you see neither the plan nor the chat ({self.channel}; do not read it), "
                f"only your task and messages naming you (@{name}). Judge the result as it is, by using it as the user will "
                f"({self.USE_IT}; not a test mode) and by running the checks, against the "
                f"criteria you were given; a passing check is not a verdict: measure the qualities "
                f"the criteria name yourself, on the actual output. When you compare entries, use the same measures "
                f"for all and rank them with reasons. Review every part you were given, not a sample. Try the edges, not only the usual path: odd, empty or "
                f"large input, errors, repeated use; in a text, the claims most likely to be wrong. Report anything that serves the check rather than the user. Question the "
                f"criteria if the result shows they are wrong."
                if fresh else
                f"- The team chats in {self.channel} (read it when you start: it has the plan). At your steps you get "
                f"the orchestrator's and the user's messages, finish notices and messages naming you (@{name}, or "
                f"@all); the rest stays in the file, to read when you need it. post_message (never editing the file) "
                f"sends yours: name whom it is for. Post briefly what you work on, findings the others need, and "
                f"questions; agree on the chat before editing a file another agent works on.")
        return f"""

**Swarm:** you are {name}, one of a team of agents led by the orchestrator, working in parallel on one task.
**Your role (from the orchestrator):** {role}
- Commands start in the swarm's private workspace {self.dir} (the project is {self.parent.cwd}). You can read anything but write only there and in $TMPDIR ({self.tmp}), not /tmp: keep every file in the workspace (no work/ directories elsewhere).
{chat}
- The user may write to you (a message from "user" that names you): answer with post_message in a sentence or two, and do as it says.
- Get a simple version of your part working first, then improve it. Try it the way the user will use it ({self.USE_IT}; not a test mode), and check it with what you can measure and print (the team's check script, test results, error counts, timings, sizes, facts checked against their sources), not by describing it, and fix what the numbers show. Never change the deliverable only to pass the check (a hard-coded answer for its input, a change that only moves its numbers): if the check is wrong, say so on the chat.
- Do your part only. When it is done and verified, call task_complete with a handoff for the orchestrator: what you did, the files, the commands you ran to check it and their results, your assumptions, and what is left undone. Processes you leave running are stopped when the swarm ends."""


# --- The TUI --------------------------------------------------------------------

if _TEXTUAL_AVAILABLE:
    _WRAP_TOKEN_RE = re.compile(r"\S+\s*|\s+")
    _NEWLINE_RE = re.compile(r"(\r\n|\n|\r)")
    _WORD_CHARS = re.compile(r"[\w\-./~:@%+=?&#,]")
    _URL_RE = re.compile(r"https?://[^\s<>\"'`)\]]+")
    _SPINNER = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"
    _SLASH_COMMANDS = ("/help", "/autoapprove", "/aa", "/approve", "/reject", "/suggest ", "/clear", "/new",
                       "/undo", "/sessions", "/fork", "/session", "/reload", "/copy", "/todo", "/loop ", "/stop",
                       "/pause", "/resume", "/unpause", "/newtab", "/closetab", "/tab ", "/swarm ", "/ask", "/plan",
                       "/subagents", "/skills", "/mcp", "/settings", "/config", "/quit", "/exit")
    # Palette (Norton Commander blues).
    _C_USER, _C_ANSWER, _C_THINK = "bold #ffff5f", "#87d7ff", "italic #b2b28a"
    _C_SUGGEST = "#d7af5f"  # the rule over a suggestion sent while the agent works
    _SUGGESTION_PREFIXES = ("[Suggestion from user] ", "I suggest you ")  # how suggestions enter the history
    _C_CMD, _C_OK, _C_FAIL, _C_DIM = "bold #ffd75f", "#5fd787", "#ff8787", "#8fa8cc"
    _C_DEL = "#ff8686"  # removed lines and files: _C_FAIL's red, but it does not blink in the TempleOS skin
    _SELECTION = Style(color="#000000", bgcolor="#87d7ff")
    _LOG_STYLES = {"yellow": "#ffd75f", "green": "#5fd787", "red": "#ff8787", "cyan": "#87d7ff",
                   "dim": _C_DIM, "bold bright_yellow": _C_USER}

    def _fmt_tokens(n: float) -> str:
        return f"{n:.0f}" if n < 1000 else f"{n / 1000:.1f}k" if n < 1_000_000 else f"{n / 1e6:.1f}M"

    def _pulse(a: str, b: str, period: float = 0.7) -> str:
        """A color easing back and forth between *a* and *b* (an attention pulse)."""
        t = abs(time.monotonic() / period % 2 - 1)
        return blend_rgb(Color.parse(a).triplet, Color.parse(b).triplet, t * t * (3 - 2 * t)).hex

    def _clock() -> str:
        """The time of day, for the user only (it never reaches the model)."""
        return datetime.now().strftime("%H:%M:%S")

    def _when(t: float) -> str:
        """A time as short as today allows: 14:32, 21 Dec 14:32, 21 Dec 2025."""
        then, now = datetime.fromtimestamp(t), datetime.now()
        return then.strftime("%H:%M" if then.date() == now.date() else
                             "%d %b %H:%M" if then.year == now.year else "%d %b %Y")

    _RUN_ENDS = {"complete": ("✓ task complete", _C_OK), "loop_complete": ("✓ loop complete", _C_OK),
                 "max_steps": ("step limit reached", "#ffd75f"), "time_limit": ("time limit reached", "#ffd75f"),
                 "stopped": ("stopped", "#ffd75f"), "plan": ("plan not approved: type what to change, or /plan off "
                                                          "and ask for it to be implemented", "#ffd75f"),
                 "error": ("✗ ended on an error", _C_FAIL)}

    def _fit_chars(text: str, start: int, cells: int) -> int:
        """How many characters from *start* fit in *cells* columns (at least 1)."""
        used = 0
        for count, ch in enumerate(text[start:]):
            used += cell_len(ch)
            if used > cells:
                return max(1, count)
        return max(1, len(text) - start)

    def _wrap_spans(text: str, width: int) -> list[tuple[int, int]]:
        """Greedy word wrap of *text* to *width* cells: (start, end) per row.
        Over-long words are folded; trailing spaces may overhang the edge."""
        width = max(1, width)
        if len(text) <= width and (text.isascii() or cell_len(text) <= width):
            return [(0, len(text))]
        measure = len if text.isascii() else cell_len
        rows, row_start, col = [], 0, 0
        for match in _WRAP_TOKEN_RE.finditer(text):
            start, end = match.span()
            visible = measure(text[start:end].rstrip() or text[start:end])
            if col and col + visible > width:
                rows.append((row_start, start))
                row_start, col = start, 0
            while visible > width - col:
                cut = start + (width - col if measure is len else _fit_chars(text, start, width - col))
                rows.append((row_start, cut))
                row_start, start, col = cut, cut, 0
                visible = measure(text[start:end].rstrip() or text[start:end])
            col += measure(text[start:end])
        rows.append((row_start, len(text)))
        return rows

    def _tool_command(tool_call) -> str | None:
        args = _call_args(tool_call)
        if args is None:
            return None
        name = (tool_call.get("function") or {}).get("name")
        if name in TempleAgent.AGENT_TOOLS:
            return name
        if str(name).startswith("mcp_"):
            return TempleAgent.mcp_label(name, args)
        if isinstance(args.get("path"), str):
            return f"{name} {args['path']}"
        if not isinstance(args.get("command"), str):
            return None
        return args["command"] + (" &" if args.get("background") in (True, "true") else "")

    class _Line:
        """A logical log line: its text plus style runs [(end_offset, style)].
        Lines of a fold point to its header (owner); a header's folded flag is
        None (not foldable), True (members hidden) or False (open). A line with
        clip shows at most that many rows, the last ending in "…"."""
        __slots__ = ("plain", "runs", "rule", "owner", "folded", "clip")

        def __init__(self, rule: bool = False, owner: _Line | None = None):
            self.plain, self.runs, self.rule, self.owner, self.folded, self.clip = "", [], rule, owner, None, 0

        def append(self, text: str, style) -> None:
            self.plain += text
            if self.runs and self.runs[-1][1] == style:
                self.runs[-1] = (len(self.plain), style)
            else:
                self.runs.append((len(self.plain), style))

        def text(self, start: int, end: int) -> Text:
            out = Text(self.plain[start:end])
            pos = 0
            for run_end, style in self.runs:
                a, b = max(pos, start), min(run_end, end)
                if a < b and style:
                    out.stylize(style, a - start, b - start)
                pos = run_end
                if pos >= end:
                    break
            return out

    class OutputLog(ScrollView, can_focus=True):
        """Scrolling text log with live streaming, re-wrapping on resize and
        mouse selection (copies re-join soft-wrapped lines)."""

        ALLOW_SELECT = True
        DEFAULT_CSS = "OutputLog { overflow-x: hidden; overflow-y: scroll; }"

        def __init__(self, max_lines: int = 20000, **kwargs):
            super().__init__(**kwargs)
            self.max_lines = max_lines
            self._lines: list[_Line] = [_Line()]  # the last line is the open (streaming) one
            self._rows: list[tuple[int, int, int]] = []  # (line index, start, end) per visual row
            self._tail = 0  # rows belonging to the open line (always at the end of _rows)
            self._tail_line: _Line | None = None  # the line those rows were computed for
            self._width = self._height = 0
            self._cache: dict[int, Strip] = {}
            self._fresh = 0  # rows from here on changed since they were last painted (see _settle)
            self._cr = False  # a '\r' ended the last chunk: decided by what follows
            self._fold: _Line | None = None  # header of the fold new lines join
            self._linger = False  # the open fold stays open when it ends (until it scrolls out of view)
            self._lingering: list[tuple[_Line, int, int]] = []  # (header, absolute line index, span) left open
            self._mixed: set[_Line] = set()  # folds with lines of others among theirs (written outside them)
            self._dropped = 0  # lines trimmed so far (absolute index - _dropped = index in _lines)
            self._down_at = None  # where the left button went down (a click is not a drag)
            self._anim = None  # (timer, frame) of a fold rolling in or out
            self._bulk = False  # in bulk(): the view is brought up to date when it ends

        # Writing -------------------------------------------------------------

        @contextlib.contextmanager
        def bulk(self):
            """Write many lines at once (a restored conversation): their rows are
            laid out as they come, but the view is updated only at the end, and
            folds that end roll up without frames."""
            follow, self._bulk = self._at_bottom(), True
            try:
                yield
            finally:
                self._bulk = False
                self._settle(follow, 0)

        def write(self, text: str, style="") -> None:
            """Append streamed text: '\\n' ends a line, a lone '\\r' rewinds it."""
            if not text:
                return
            follow = self._at_bottom()
            for part in _NEWLINE_RE.split(_CTRL_RE.sub("", text.expandtabs(4))):
                if not part:
                    continue
                if part == "\r":
                    self._cr = True
                    continue
                if self._cr:
                    self._cr = False
                    if part not in ("\n", "\r\n"):
                        self._lines[-1] = _Line(owner=self._fold)
                if part in ("\n", "\r\n"):
                    self._newline()
                else:
                    self._lines[-1].append(part, style)
            self._settle(follow)

        def write_line(self, text: str, style="", clip: int = 0) -> None:
            """Write complete line(s), ending any open streamed line first. With
            *clip* the text is one line (breaks shown as ⏎) of at most *clip* rows;
            a click shows the rest."""
            self.close_line()
            if clip:
                text = " ⏎ ".join(part.strip() for part in text.splitlines() if part.strip()) or text
                self._lines[-1].clip = clip
            self.write(text + "\n", style)

        def write_rule(self, title: str = "", style="") -> None:
            """A full-width horizontal rule with an optional title."""
            follow = self._at_bottom()
            self.close_line(settle=False)
            rule = _Line(rule=True, owner=self._fold)
            rule.append(" ".join(title.split()), style)
            self._lines[-1] = rule
            self._newline()
            self._settle(follow)

        def begin_fold(self, title: str, style="", rule: bool = False, folded: bool = False, clip: int = 0,
                       linger: bool = False) -> None:
            """Start a fold headed by *title*: the lines written until end_fold()
            are hidden behind it (if there are any). Shown as they stream in,
            unless *folded*: then they are hidden from the start (a click shows them).
            With *linger* the ended fold stays open until all of it has scrolled
            above the view, so nothing being read rolls up under the reader."""
            self.end_fold()
            self._linger = linger
            if rule:
                self.write_rule(title, style)
            else:
                self.write_line(("▸ " if folded else "") + title, style, clip=clip)
            self._fold = self._lines[-2]
            self._fold.folded = True if folded else None
            self._lines[-1].owner = self._fold

        def end_fold(self) -> None:
            head, self._fold = self._fold, None
            linger, self._linger = self._linger, False
            if head is None:
                return
            self.close_line()
            self._lines[-1].owner = None
            hi = len(self._lines) - 2
            while hi >= 0 and self._lines[hi] is not head:
                hi -= 1
            if hi < 0:  # its header was trimmed away
                return
            count = sum(line.owner is head for line in self._lines[hi + 1:-1])
            if head.folded is not None:  # folded from the start: it only loses its mark if nothing came
                if not count:
                    head.plain, head.folded = head.plain[2:], None
                    head.runs = [(len(head.plain), head.runs[0][1] if head.runs else "")]
                    a, b = (bisect.bisect_left(self._rows, (k, -1, -1)) for k in (hi, hi + 1))
                    self._rows[a:b] = self._line_rows(hi)
                    self._settle(self._at_bottom(), a)
            elif count:  # retitle the header, then roll the fold up
                head.plain = f"▾ {head.plain} · {_count(count, 'line')}"
                head.runs, head.folded = [(len(head.plain), head.runs[0][1] if head.runs else "")], False
                a, b = (bisect.bisect_left(self._rows, (k, -1, -1)) for k in (hi, hi + 1))
                self._rows[a:b] = self._line_rows(hi)
                if linger:
                    self._lingering.append((head, hi + self._dropped, len(self._lines) - 2 - hi))
                    self._settle(self._at_bottom(), a)
                else:
                    self.toggle_fold(head, follow=self._at_bottom())

        def _roll_up_unseen(self, follow: bool) -> None:
            """Fold the lingering folds whose lines all scrolled above the view,
            at once and keeping the view on the same text, so it is not seen."""
            if not self._lingering or self._anim or self._width <= 0:
                return
            with contextlib.suppress(Exception):
                if self.text_selection is not None or self.screen._selecting:
                    return  # rows under a selection must not move
            top, removed, keep = int(self.scroll_y), 0, []
            for entry in self._lingering:
                head, at, span = entry
                hi = at - self._dropped
                if not (0 <= hi < len(self._lines) and self._lines[hi] is head and head.folded is False):
                    continue
                pos, end = (bisect.bisect_left(self._rows, (k, -1, -1)) for k in (hi + 1, hi + 1 + span))
                if end > top - removed:
                    keep.append(entry)
                    continue
                kept = [row for row in self._rows[pos:end] if self._lines[row[0]].owner is not head]
                self._rows[pos:end] = kept
                head.folded, head.plain = True, "▸" + head.plain[1:]
                removed += end - pos - len(kept)
            self._lingering = keep
            if removed:
                self._cache.clear()
                self._rows_changed(follow)
                if not follow:
                    self.scroll_to(y=max(0, top - removed), animate=False, immediate=True)
                self.refresh()

        def watch_scroll_y(self, old_value: float, new_value: float) -> None:
            super().watch_scroll_y(old_value, new_value)
            if self._lingering and round(old_value) != round(new_value):
                self.call_later(lambda: self._roll_up_unseen(self._at_bottom()))

        def toggle_fold(self, head: _Line, animate: bool = True, follow: bool = False) -> None:
            """Fold or unfold *head*: its rows roll in or out over a few frames
            (ease-out), spliced into the row list without a full reflow."""
            self._stop_anim(finish=True)
            self._lingering = [entry for entry in self._lingering if entry[0] is not head]
            head.folded = not head.folded
            head.plain = ("▸" if head.folded else "▾") + head.plain[1:]
            hi = next((k for k in range(len(self._lines) - 1, -1, -1) if self._lines[k] is head), -1)
            if head in self._mixed and head is not self._fold:  # its rows are not one stretch to roll
                return self._reflow(follow=follow)
            if not animate or hi < 0 or head is self._fold:  # (still streaming: its open line's rows move too)
                return self._reflow(follow=False)
            pos = end = bisect.bisect_left(self._rows, (hi + 1, -1, -1))
            if head.folded:
                while end < len(self._rows) and self._lines[self._rows[end][0]].owner is head:
                    end += 1
                rows = self._rows[pos:end]
            else:
                rows, k = [], hi + 1
                while k < len(self._lines) - 1 and self._lines[k].owner is head:
                    rows += self._line_rows(k)
                    k += 1
            if self._bulk:
                self._rows[pos:end] = [] if head.folded else rows
                self._cache.clear()
                return
            total, shown = len(rows), [end - pos]
            steps = iter([round(total * (1 - (1 - t / 8) ** 2)) for t in range(1, 9)])

            def frame() -> bool:
                step = next(steps, total)
                target = total - step if head.folded else step
                self._rows[pos:pos + shown[0]] = rows[:target]
                shown[0] = target
                self._cache.clear()
                self._rows_changed(follow)
                self.refresh()
                return step >= total

            if not frame():
                self._anim = (self.set_interval(0.02, lambda: frame() and self._stop_anim()), frame)

        def _stop_anim(self, finish: bool = False) -> None:
            if self._anim:
                timer, frame = self._anim
                self._anim = None
                timer.stop()
                while finish and not frame():
                    pass

        def write_outside_fold(self, write: collections.abc.Callable[[], None]) -> None:
            """Run *write* so its lines stay in sight: not part of the open fold,
            which goes on after them (the fold then hides only its own lines)."""
            fold = self._fold
            if fold is None:
                return write()
            self.close_line()
            self._fold, self._lines[-1].owner = None, None
            self._mixed.add(fold)
            try:
                write()
            finally:
                self.close_line()
                self._fold, self._lines[-1].owner = fold, fold

        @property
        def open_line(self) -> _Line:
            return self._lines[-1]

        def set_open_line(self, segments: list[tuple[str, str]], clip: int = 0) -> _Line:
            """Show *segments* [(text, style)] as the open line, in place of what it held."""
            follow = self._at_bottom()
            self._cr = False
            line = self._lines[-1] = _Line(owner=self._fold)
            for text, style in segments:
                if text:
                    line.append(text, style)
            line.clip = clip
            self._settle(follow)
            return line

        def drop_last_lines(self, lines: list[_Line]) -> bool:
            """Remove *lines*, the latest complete ones (the open line is empty), to
            write them over; False, and nothing removed, if they are not those."""
            end = len(self._lines) - 1
            start = end - len(lines)
            if not lines or start < 0 or self._lines[-1].plain or self._lines[start:end] != lines:
                return False
            follow, first = self._at_bottom(), bisect.bisect_left(self._rows, (start, -1, -1))
            del self._rows[first:]
            del self._lines[start:end]
            self._tail = 0
            self._settle(follow, first)
            return True

        def close_line(self, settle: bool = True) -> None:
            self._cr = False
            if self._lines[-1].plain:
                follow = self._at_bottom()
                self._newline()
                if settle:
                    self._settle(follow)

        def clear(self) -> None:
            self._stop_anim()
            self._lines, self._rows, self._tail, self._cr, self._fold = [_Line()], [], 0, False, None
            self._linger, self._lingering, self._mixed = False, [], set()
            self._cache.clear()
            self.virtual_size = Size(self._width, 0)
            self.scroll_to(y=0, animate=False, immediate=True)
            self.refresh()

        @property
        def plain_text(self) -> str:
            return "\n".join(line.plain for line in self._lines).rstrip("\n")

        def _newline(self) -> None:
            self._retail(final=True)
            self._lines.append(_Line(owner=self._fold))
            self._tail = 0

        def _line_rows(self, i: int) -> list[tuple[int, int, int]]:
            line = self._lines[i]
            if line.owner is not None and line.owner.folded:
                return []
            if line.rule:
                return [(i, 0, len(line.plain))]
            rows = [(i, s, e) for s, e in _wrap_spans(line.plain, self._width or 1_000_000)]
            return rows[:line.clip] if line.clip else rows

        def _retail(self, final: bool = False) -> None:
            """Recompute the rows of the open (last) line. Appending text can only
            change its last row (greedy wrapping), so only that row is redone."""
            i = len(self._lines) - 1
            line = self._lines[i]
            keep = self._tail - 1 if self._tail and self._tail_line is line and not line.rule and not line.clip else 0
            first = len(self._rows) - self._tail + keep
            start = self._rows[first - 1][2] if keep else 0
            del self._rows[first:]
            if line.owner is not None and line.owner.folded:
                rows = []
            elif line.rule:
                rows = [(i, 0, len(line.plain))]
            elif final or line.plain:
                rows = [(i, start + a, start + b)
                        for a, b in _wrap_spans(line.plain[start:], self._width or 1_000_000)]
            else:
                rows = []
            if line.clip:
                rows = rows[:line.clip]
            self._rows.extend(rows)
            self._tail, self._tail_line = keep + len(rows), line
            self._fresh = min(self._fresh, first)

        def _settle(self, follow: bool, first: int | None = None) -> None:
            """After a write: the view brought up to date. *first*: the first row that changed, if it is above
            the open line's. Only the rows from there on are painted again, unless the view scrolls."""
            self._retail()
            first = self._fresh = min(self._fresh, len(self._rows) if first is None else first)
            excess = len(self._lines) - self.max_lines
            if excess > max(50, self.max_lines // 10):
                self._trim(excess)
                first = 0
            for key in [k for k in self._cache if k >= first]:
                del self._cache[key]
            if self._bulk:
                return
            self._fresh = len(self._rows)
            self._roll_up_unseen(follow)
            self._rows_changed(follow)
            top, (width, height) = first - int(self.scroll_y), self.size
            if top <= 0:
                self.refresh()
            elif top < height:
                self.refresh(Region(0, top, width, height - top))

        def _trim(self, count: int) -> None:
            """Drop the oldest *count* lines, keeping the viewport on the same text."""
            self._stop_anim(finish=True)
            removed = bisect.bisect_left(self._rows, (count, -1, -1))
            del self._lines[:count]
            self._dropped += count
            self._rows = [(i - count, s, e) for i, s, e in self._rows[removed:]]
            self._cache.clear()
            with contextlib.suppress(Exception):
                if self.text_selection is not None:
                    self.screen.selections = {w: s for w, s in self.screen.selections.items() if w is not self}
            self.scroll_to(y=max(0, self.scroll_y - removed), animate=False, immediate=True)
            if self._lines[0].owner is not None and self._lines[0].owner.folded:
                self._lines[0].owner.folded = None  # its header is gone: show the rest
                self._reflow()

        def _at_bottom(self, height: int | None = None) -> bool:
            """Whether the last row shows (*height*: showed, when the log had that many rows)."""
            if self._bulk:
                return True  # (it decides nothing until the bulk write ends)
            try:
                if self.screen._selecting:  # never scroll under a drag selection
                    return False
            except Exception:
                pass
            return self.scroll_y >= (self.max_scroll_y if height is None else len(self._rows) - height) - 1

        def _size_updated(self, *args, **kwargs) -> bool:
            if changed := super()._size_updated(*args, **kwargs):  # (after a scroll, Textual may leave the event out)
                self.call_later(self.on_resize)
            return changed

        def on_resize(self) -> None:
            (width, height), old = self.scrollable_content_region.size, self._height
            if (width, height) == (self._width, old):
                return
            follow, self._height = self._at_bottom(old), height
            if width > 0 and width != self._width:
                self._width = width
                self._reflow(follow or None)
            elif follow and height > 0:  # (a prompt that grows takes rows: the end stays in sight)
                self._rows_changed(True)

        def _reflow(self, follow: bool | None = None) -> None:
            """Recompute every row (width change, fold toggled), keeping the view."""
            self._stop_anim()
            follow = self._at_bottom() if follow is None else follow
            top = self._rows[min(int(self.scroll_y), len(self._rows) - 1)] if self._rows else None
            self._rows, self._tail = [], 0
            for i in range(len(self._lines) - 1):
                self._rows.extend(self._line_rows(i))
            self._retail()
            self._cache.clear()
            self._rows_changed(follow)
            if not follow and top:
                row = bisect.bisect_right(self._rows, (top[0], top[1], 1 << 60)) - 1
                self.scroll_to(y=max(0, row), animate=False, immediate=True)
            self.refresh()

        def _rows_changed(self, follow: bool) -> None:
            """After the rows changed: the new virtual size, and the view kept on the last row if *follow*."""
            self.virtual_size = Size(self._width, len(self._rows))
            if follow:  # (force: also before the first layout, when its styles do not allow it yet)
                self.scroll_end(animate=False, immediate=True, x_axis=False, force=True)

        # Rendering and selection ---------------------------------------------

        @staticmethod
        def _rule_text(line: _Line, width: int) -> Text:
            style = line.runs[0][1] if line.runs else ""
            title = line.plain
            if not title:
                return Text("─" * width, style)
            if cell_len(title) > width - 4:
                title = title[:max(1, width - 5)] + "…"
            out = Text("── ", style)
            out.append(title, style)
            out.append(" " + "─" * max(0, width - cell_len(title) - 4), style)
            return out

        def render_line(self, y: int) -> Strip:
            row = int(self.scroll_offset.y) + y
            width = self.scrollable_content_region.width
            base = self.rich_style
            if row >= len(self._rows) or width <= 0:
                return Strip.blank(max(0, width), base)
            selection = self.text_selection
            span = selection.get_span(row) if selection is not None else None
            if span is None:
                cached = self._cache.get(row)
                if cached is not None and cached.cell_length == width:
                    return cached
            i, start, end = self._rows[row]
            line = self._lines[i]
            text = self._rule_text(line, width) if line.rule else line.text(start, end)
            if (line.clip and line.plain[end:].strip()
                    and (row + 1 >= len(self._rows) or self._rows[row + 1][0] != i)):  # the last row shown
                text.truncate(max(1, width - 2))
                text.append(" …", _C_DIM)
            for match in _URL_RE.finditer(text.plain):
                text.stylize("underline", *match.span())
            if span is not None:
                a, b = span
                text.stylize(_SELECTION, a, len(text) if b == -1 else b)
            strip = (Strip(list(text.render(self.app.console))).apply_style(base)
                     .crop_extend(0, width, base).apply_offsets(0, row))
            if span is None:
                if len(self._cache) > 2048:
                    self._cache.clear()
                self._cache[row] = strip
            return strip

        def get_selection(self, selection: Selection) -> tuple[str, str] | None:
            if not self._rows:
                return None
            start = selection.start or Offset(0, 0)
            end = selection.end or Offset(1 << 30, len(self._rows) - 1)
            last = min(end.y, len(self._rows) - 1)
            parts = []
            for row in range(max(0, start.y), last + 1):
                i, s, e = self._rows[row]
                line = self._lines[i]
                if line.rule:
                    parts.append(line.plain)
                else:
                    a = min(e, s + (start.x if row == start.y else 0))
                    b = min(e, s + end.x) if row == end.y else e
                    parts.append(line.plain[a:max(a, b)])
                if row < last and self._rows[row + 1][0] != i:
                    parts.append("\n")  # soft-wrapped rows of one line are re-joined
            return "".join(parts), "\n"

        def selection_updated(self, selection: Selection | None) -> None:
            self.refresh()

        def _offset_at(self, event: events.MouseEvent) -> tuple[int, int] | None:
            """(character index in its logical line, line index) under the mouse."""
            offset = event.get_content_offset(self)
            if offset is None:
                return None
            row = int(self.scroll_offset.y) + offset.y
            if not 0 <= row < len(self._rows):
                return None
            i, s, e = self._rows[row]
            cells = 0
            for k, ch in enumerate(self._lines[i].plain[s:e]):
                cells += cell_len(ch)
                if cells > offset.x:
                    return s + k, i
            return e, i

        def _position(self, i: int, char: int) -> Offset:
            """Selection offset (x within row, row) of a character of line *i*."""
            first = bisect.bisect_left(self._rows, (i, -1, -1))
            row = first
            while row + 1 < len(self._rows) and self._rows[row + 1][0] == i and self._rows[row + 1][1] <= char:
                row += 1
            return Offset(char - self._rows[row][1], row)

        def _word_at(self, i: int, char: int) -> tuple[int, int]:
            plain = self._lines[i].plain
            a = b = char
            while a > 0 and _WORD_CHARS.match(plain[a - 1]):
                a -= 1
            while b < len(plain) and _WORD_CHARS.match(plain[b]):
                b += 1
            return a, b

        async def _on_click(self, event: events.Click) -> None:
            if event.y == self.outer_size.height - 1 and self.border_subtitle and self.has_class("agent-log"):
                if event.chain == 1:  # the task list in the bottom border: slide the full list open
                    await self.app.run_action("todos")
                return
            hit = self._offset_at(event)
            if event.chain < 2:  # a click (not a drag): Ctrl opens a link, a fold header toggles
                if hit is None or event.screen_offset != self._down_at:
                    return
                char, i = hit
                line = self._lines[i]
                if event.ctrl and not line.rule:
                    url = next((m for m in _URL_RE.finditer(line.plain) if m.start() <= char < m.end()), None)
                    self.app.open_link(url.group() if url else line.plain[slice(*self._word_at(i, char))])
                elif line.folded is not None:
                    self.toggle_fold(line)
                elif line.clip:  # a clipped line: show all of it
                    line.clip = 0
                    self._reflow()
                return
            event.prevent_default()  # instead of Textual's select-the-whole-widget
            if hit is None:
                return
            char, i = hit
            plain = self._lines[i].plain
            if event.chain == 2:
                a, b = self._word_at(i, char)
                if a == b:
                    return
            else:
                a, b = 0, len(plain)
            self.screen.selections = {self: Selection(self._position(i, a), self._position(i, b))}
            self.app.copy_selection()

        async def _on_mouse_down(self, event: events.MouseDown) -> None:
            self._down_at = event.screen_offset
            if event.button in (2, 3):
                event.prevent_default()
                self.app.mouse_paste_or_copy(event.button, target=None)

        def find_all(self, query: str) -> list[tuple[int, int]]:
            """(line index, offset) of every case-insensitive match of *query*."""
            query, found = query.lower(), []
            for i, line in enumerate(self._lines):
                low = line.plain.lower()
                k = low.find(query)
                while k >= 0:
                    found.append((i, k))
                    k = low.find(query, k + 1)
            return found

        def show_match(self, i: int, a: int, b: int) -> None:
            """Select characters a..b of line *i*, unfolding and scrolling to it."""
            self._stop_anim(finish=True)
            if i >= len(self._lines):
                return
            line = self._lines[i]
            if line.owner is not None and line.owner.folded:
                self.toggle_fold(line.owner, animate=False)
            if line.rule:  # drawn as "── title ──"
                a, b = a + 3, b + 3
            start = self._position(i, a)
            self.screen.selections = {self: Selection(start, self._position(i, b))}
            self.scroll_to(y=max(0, start.y - self.size.height // 2), duration=0.15, easing="out_cubic")

        def on_paste(self, event: events.Paste) -> None:
            """Logs are read-only: pasting or typing here goes to the prompt (or its pane's ChatBox)."""
            event.stop()
            self.app.input_for(self).focus()
            self.app.input_for(self).paste_text(event.text)

        def on_key(self, event: events.Key) -> None:
            if event.is_printable and event.character:
                event.stop()
                self.app.input_for(self).focus()
                self.app.input_for(self).paste_text(event.character)

    # Markdown in the agent's replies (off with --no-markdown) -------------------

    _C_CODE, _C_BOLD = "#ffd7af", "bold #ffffff"
    _MD_HEADS = ("bold underline #ffffff", "bold #ffffff", "bold #d7d7ff")  # #, ##, ### and deeper
    _MD_BULLETS = "•◦▪"
    _MD_INLINE_RE = re.compile(
        r"(?P<tick>`+)(?P<code>.+?)(?P=tick)(?!`)"
        r"|\*\*(?=\S)(?P<bold>.+?)(?<=\S)\*\*"
        r"|(?<!\w)__(?=\S)(?P<bold_>.+?)(?<=\S)__(?!\w)"
        r"|(?<![\w*])\*(?=[^\s*])(?P<em>.+?)(?<=[^\s*])\*(?![\w*])"
        r"|(?<!\w)_(?=[^\s_])(?P<em_>.+?)(?<=[^\s_])_(?!\w)"
        r"|~~(?=\S)(?P<strike>.+?)(?<=\S)~~"
        r"|\[(?P<label>[^\]]+)\]\((?P<url>[^)\s]+)\)"
        r"|\\(?P<esc>[!-/:-@\[-`{-~])")
    _MD_HEAD_RE = re.compile(r" {0,3}(#{1,6})\s+(.*?)(?:\s+#+)?\s*$")
    _MD_ITEM_RE = re.compile(r"(\s*)([-*+]|\d{1,9}[.)])\s+(?:\[([ xX])\]\s+)?(.*)")
    _MD_QUOTE_RE = re.compile(r"\s*>\s?(.*)")
    _MD_HR_RE = re.compile(r" {0,3}([-*_])(?:\s*\1){2,}\s*$")
    _MD_FENCE_RE = re.compile(r"\s*(`{3,}|~{3,})")
    _MD_DELIMITER_RE = re.compile(r":?-+:?")

    def _md_inline(text: str, style: str) -> list[tuple[str, str]]:
        """One line's emphasis, code spans, links and escapes as (text, style) segments."""
        out, pos = [], 0
        for m in _MD_INLINE_RE.finditer(text):
            out.append((text[pos:m.start()], style))
            kind, inner = m.lastgroup, m.group(m.lastgroup)
            if kind == "code":
                out.append((inner, f"{style} {_C_CODE}"))
            elif kind == "url":
                out += _md_inline(m.group("label"), f"{style} underline")
                if inner != m.group("label"):
                    out.append((f" ({inner})", _C_DIM))
            elif kind == "esc":
                out.append((inner, style))
            else:
                extra = {"bold": _C_BOLD, "bold_": _C_BOLD, "em": "italic", "em_": "italic"}.get(kind, "strike")
                out += _md_inline(inner, f"{style} {extra}")
            pos = m.end()
        out.append((text[pos:], style))
        return [part for part in out if part[0]]

    def _md_line(text: str, style: str) -> list[tuple[str, str]]:
        """A line of markdown outside code blocks and tables: headings lose their
        #s, list items get bullets, quotes a bar."""
        head = _MD_HEAD_RE.match(text)
        if head:
            return _md_inline(head.group(2), _MD_HEADS[min(len(head.group(1)), 3) - 1])
        item = _MD_ITEM_RE.match(text) if not _MD_HR_RE.match(text) else None
        if item:
            indent, mark, task, rest = item.groups()
            mark = (_MD_BULLETS[len(indent.expandtabs(4)) // 2 % 3] if mark in "-*+" else mark)
            if task is not None:
                mark = "☑" if task in "xX" else "☐"
            return [(f"{indent}{mark} ", "bold #ffd75f"), *_md_inline(rest, style)]
        quote = _MD_QUOTE_RE.match(text)
        if quote:
            return [("▌ ", _C_DIM), *_md_inline(quote.group(1), f"{style} italic")]
        return _md_inline(text, style)

    def _md_cells(row: str) -> list[str]:
        """The cells of a table row; a | in a code span or escaped stays in its cell."""
        row = row.strip()
        row = row[1:] if row.startswith("|") else row
        row = row[:-1] if row.endswith("|") and not row.endswith("\\|") else row
        cells, start, code, i = [], 0, False, 0
        while i < len(row):
            if row[i] == "\\":
                i += 1
            elif row[i] == "`":
                code = not code
            elif row[i] == "|" and not code:
                cells.append(row[start:i])
                start = i + 1
            i += 1
        return [cell.replace("\\|", "|").strip() for cell in [*cells, row[start:]]]

    def _md_slice(segments: list[tuple[str, str]], a: int, b: int) -> list[tuple[str, str]]:
        out, pos = [], 0
        for text, style in segments:
            if pos + len(text) > a and pos < b:
                out.append((text[max(a, pos) - pos:min(b, pos + len(text)) - pos], style))
            pos += len(text)
        return out

    def _md_table(rows: list[str], width: int, style: str) -> list[list[tuple[str, str]]]:
        """A table (header, delimiter row, body rows) drawn with box lines in at
        most *width* cells: the widest columns wrap their text to fit."""
        aligns = ["center" if c[:1] == c[-1:] == ":" else "right" if c.endswith(":") else "left"
                  for c in _md_cells(rows[1])]
        n = len(aligns)
        grid = [[_md_inline(cell, _C_BOLD if k == 0 else style) for cell in (_md_cells(row) + [""] * n)[:n]]
                for k, row in enumerate([rows[0], *rows[2:]])]
        texts = [["".join(t for t, _ in cell) for cell in row] for row in grid]
        widths = [max(1, *(cell_len(row[c]) for row in texts)) for c in range(n)]
        while sum(widths) > width - 3 * n - 1 and max(widths) > 4:
            widths[widths.index(max(widths))] -= 1
        spans = [[_wrap_spans(text, w) for text, w in zip(row, widths)] for row in texts]
        ruled = any(len(s) > 1 for row in spans[1:] for s in row)  # wrapped rows need lines between them

        def border(left: str, mid: str, right: str) -> list[tuple[str, str]]:
            return [(left + mid.join("─" * (w + 2) for w in widths) + right, _C_DIM)]
        out = [border("┌", "┬", "┐")]
        for k, (cells, text_row, span_row) in enumerate(zip(grid, texts, spans)):
            if k == 1 or (k and ruled):
                out.append(border("├", "┼", "┤"))
            for r in range(max(map(len, span_row))):
                line = [("│", _C_DIM)]
                for cell, text, span, w, align in zip(cells, text_row, span_row, widths, aligns):
                    a, b = span[r] if r < len(span) else (0, 0)
                    b = a + len(text[a:b].rstrip())
                    pad = w - cell_len(text[a:b])
                    left = pad // 2 if align == "center" else pad if align == "right" else 0
                    line += [(" " * (left + 1), ""), *_md_slice(cell, a, b), (" " * (pad - left + 1), ""),
                             ("│", _C_DIM)]
                out.append(line)
        out.append(border("└", "┴", "┘"))
        return out

    class MarkdownWriter:
        """Streams an agent reply into an OutputLog with its markdown rendered:
        the open line is restyled as it grows (headings, emphasis, code, lists,
        quotes), --- becomes a rule, and a table, shown as it comes in, is drawn
        again with aligned columns once its last row is in. Text without markdown
        shows as it would unrendered."""

        def __init__(self, log: OutputLog, style: str = _C_ANSWER):
            log.close_line()
            self.log, self.style = log, style
            self.raw = ""  # the open line's text so far
            self.shown: _Line | None = None  # the log line showing it
            self.fence = ""  # the ``` (or ~~~) of the code block being written
            self.head: tuple[str, _Line] | None = None  # the last line, while it may head a table
            self.table: list[str] = []  # the rows of the table coming in (header, delimiter row, body)
            self.table_lines: list[_Line] = []  # the log lines showing them as they came

        def feed(self, text: str) -> None:
            if self.shown is not None and self.log.open_line is not self.shown:  # something else ended the line
                self.raw, self.head = "", None
            *ended, rest = text.replace("\r\n", "\n").split("\n")
            for part in ended:
                self.raw += part
                self._end_line()
            self.raw += rest
            if rest and len(self.raw) > 4000 and self.shown is not None:  # (a long line renders when it ends)
                self.log.write(rest, self.style)
            elif rest:
                raw = self._clean(self.raw)
                self.shown = self.log.set_open_line([(raw, _C_CODE)] if self.fence else _md_line(raw, self.style))

        def finish(self) -> None:
            self.feed("")
            if self.raw:
                self._end_line()
            if self.table:
                self._draw_table()

        @staticmethod
        def _clean(text: str) -> str:
            return _CTRL_RE.sub("", text.replace("\r", "").expandtabs(4))

        def _emit(self, segments: list[tuple[str, str]], clip: int = 0) -> _Line:
            line = self.log.set_open_line(segments, clip)
            self.log.write("\n")
            return line

        def _end_line(self) -> None:
            raw, self.raw, self.shown = self._clean(self.raw), "", None
            bare = raw.strip()
            if self.fence:
                if bare.startswith(self.fence) and not bare.strip(self.fence[0]):
                    self.fence = ""
                self._emit([(raw, _C_CODE if self.fence else _C_DIM)])
                return
            if self.table:
                if "|" in raw and bare:
                    self.table.append(raw)
                    self.table_lines.append(self._emit(_md_line(raw, self.style)))
                    return
                self._draw_table()
            elif self.head and "|" in raw and all(_MD_DELIMITER_RE.fullmatch(c) for c in _md_cells(raw)) \
                    and len(_md_cells(raw)) == len(_md_cells(self.head[0])):
                self.table, self.table_lines = [self.head[0], raw], [self.head[1], self._emit([(raw, _C_DIM)])]
                self.head = None
                return
            self.head = None
            fence = _MD_FENCE_RE.match(raw)
            if fence and not (fence[1][0] == "`" and "`" in raw[fence.end():]):  # (```code``` on one line is none)
                self.fence = fence.group(1)
                self._emit([(raw, _C_DIM)])
            elif _MD_HR_RE.match(raw):
                self.log.set_open_line([])
                self.log.write_rule("", _C_DIM)
            else:
                line = self._emit(_md_line(raw, self.style))
                self.head = (raw, line) if "|" in raw else None

        def _draw_table(self) -> None:
            rows, lines, self.table, self.table_lines = self.table, self.table_lines, [], []
            self.log.set_open_line([])
            if self.log.drop_last_lines(lines):  # (else something was written after it: it stays as it came)
                for segments in _md_table(rows, self.log.scrollable_content_region.width or 80, self.style):
                    self._emit(segments, clip=1)

    class FindBar(Input):
        """Ctrl+F: incremental search of the agent log or the console."""

        BINDINGS = [Binding("escape", "close", show=False), Binding("up,ctrl+f", "step(-1)", show=False),
                    Binding("down", "step(1)", show=False)]
        HINT = "Enter/↑ older · ↓ newer · Esc closes"

        def __init__(self, **kwargs):
            super().__init__(placeholder="Find…", **kwargs)
            self.target: OutputLog | None = None
            self._at = (0, 0)  # the match shown: (line, counting those trimmed away, offset)

        def start(self, log: OutputLog) -> None:
            self.target, self.display = log, True
            self.border_title = ("Find in the " + ("agent log" if log.has_class("agent-log") else
                                                   "diff" if log.has_class("diff") else "Tools pane"))
            self.focus()
            self.select_all()
            self._search()

        def on_input_changed(self, event: Input.Changed) -> None:
            event.stop()
            self._search()

        def action_submit(self) -> None:
            self.action_step(-1)

        def _search(self) -> None:
            self._at = (1 << 60, 0)
            self.action_step(-1)

        def action_step(self, delta: int) -> None:
            """The next match in the log as it is now: lines come, and the oldest go, while it is read."""
            found = [(i + self.target._dropped, k) for i, k in self.target.find_all(self.value)] if self.value else []
            if not found:
                self.border_subtitle = f"no matches · {self.HINT}" if self.value else self.HINT
                return
            pos = bisect.bisect_left(found, self._at)
            pos = (pos + (delta if delta < 0 or self._at in found[pos:pos + 1] else 0)) % len(found)
            self._at = i, k = found[pos]
            self.target.show_match(i - self.target._dropped, k, k + len(self.value))
            self.border_subtitle = f"{pos + 1}/{len(found)} · {self.HINT}"

        def action_close(self) -> None:
            self.display = False
            if self.target is not None and self.target.display:
                self.target.focus()

    class PromptArea(TextArea):
        """Multi-line prompt: Enter sends, Ctrl+J / Shift+Enter add a line,
        Up/Down walk the history at the first/last line, Ctrl+R searches it,
        Tab completes /commands and the names of agents at work (@name, /stop
        name). Multi-line pastes are kept intact."""

        class Submitted(Message):
            def __init__(self, text: str):
                super().__init__()
                self.text = text

        BINDINGS = [
            Binding("ctrl+j,shift+enter,alt+enter", "newline", "New line", show=False),
            Binding("ctrl+r", "search_history", "Search history", show=False),
        ]
        HINT = "Enter send · Ctrl+J newline · ↑↓ history · Ctrl+R search · F1 help"
        COMMANDS = _SLASH_COMMANDS

        def __init__(self, history: PromptHistory, **kwargs):
            super().__init__(soft_wrap=True, tab_behavior="focus", show_line_numbers=False, **kwargs)
            self.prompt_history = history
            self._hist_pos: int | None = None
            self._pending = ""

        def on_mount(self) -> None:
            self.border_subtitle = self.HINT

        def set_text(self, text: str) -> None:
            self.text = text
            self.move_cursor(self.document.end)

        def undo(self) -> None:
            self._safe_history(super().undo)

        def redo(self) -> None:
            self._safe_history(super().redo)

        def _safe_history(self, op) -> None:
            # Textual 8.2.x reads the cursor partway through an undo/redo, before
            # the edit restores it; when the edit shrinks the document (e.g.
            # undoing a multi-line paste) the stale cursor is out of bounds and
            # crashes. Parking it at the start keeps it valid throughout.
            self.move_cursor((0, 0))
            try:
                op()
            except ValueError:
                self.history.clear()
                self.move_cursor(self.document.end)

        def paste_text(self, text: str) -> None:
            result = self.replace(text, *self.selection)
            self.move_cursor(result.end_location)

        def action_newline(self) -> None:
            self.paste_text("\n")

        def action_search_history(self) -> None:
            def done(match: str | None) -> None:
                if match is not None:
                    self.set_text(match)
                self.focus()
            self.app.push_screen(ReverseSearchScreen(self.prompt_history.items), done)

        def _at_top(self) -> bool:
            return self.cursor_at_first_line and self.navigator.is_first_wrapped_line(self.cursor_location)

        def _at_bottom(self) -> bool:
            return self.cursor_at_last_line and self.navigator.is_last_wrapped_line(self.cursor_location)

        def _browse(self, step: int) -> None:
            items = self.prompt_history.items
            if step < 0:
                if not items or self._hist_pos == 0:
                    return
                if self._hist_pos is None:
                    self._pending, self._hist_pos = self.text, len(items)
                self._hist_pos -= 1
                self.set_text(items[self._hist_pos])
            elif self._hist_pos is not None:
                self._hist_pos += 1
                if self._hist_pos >= len(items):
                    self._hist_pos = None
                    self.set_text(self._pending)
                else:
                    self.set_text(items[self._hist_pos])

        def _names(self) -> list[str]:
            """The text with each name that may follow: of an agent at work, after "@" at its start or an order."""
            m = re.fullmatch(r"(?i)((?:@[\w-]+\s+)*@|/(?:stop|pause|resume|unpause)\s(?:.*[\s,])?@?)([\w-]*)",
                             self.text)
            names = [*self.app.agent.team()] if m and self.app.agent else []
            return [m[1] + name for name in names + ["all"] * (len(names) > 1) if name.startswith(m[2].lower())]

        def _complete_command(self) -> bool:
            prefix = self.text.lower()
            matches = [name + " " for name in self._names()] or [c for c in self.COMMANDS if c.startswith(prefix)]
            if not matches:
                return False
            common = os.path.commonprefix(matches)
            if len(matches) == 1:
                self.set_text(common if common.endswith(" ") else common + " ")
            elif common != prefix:
                self.set_text(common)
            else:
                self.app.notify("  ".join(m.strip() for m in matches), timeout=3)
            return True

        async def _on_key(self, event: events.Key) -> None:
            key = event.key
            if key == "enter":
                event.stop()
                event.prevent_default()
                if self.text.strip():
                    self.post_message(self.Submitted(self.text))
                self.clear()
                self._hist_pos = None
            elif (key in ("up", "ctrl+p") and self._at_top()) or (key in ("down", "ctrl+n") and self._at_bottom()
                                                                   and self._hist_pos is not None):
                event.stop()
                event.prevent_default()
                self._browse(-1 if key in ("up", "ctrl+p") else 1)
            elif (key == "tab" and self.text.startswith(("/", "@")) and "\n" not in self.text
                  and self._complete_command()):
                event.stop()
                event.prevent_default()
            # anything else: TextArea's own handler runs next (Textual walks the MRO)

        def on_text_area_changed(self, event: TextArea.Changed) -> None:
            text = self.text
            if names := self._names():
                self.border_subtitle = "Tab completes: " + " ".join(name.split()[-1] for name in names)
            elif text.startswith("@") and self.app.agent and (to := self.app.agent.addressed(text)[0]):
                self.border_subtitle = "Enter sends it to " + ", ".join(agent.name for agent in to)
            elif text.startswith("/") and "\n" not in text and " " not in text:
                matches = [c.strip() for c in _SLASH_COMMANDS if c.startswith(text.lower())]
                self.border_subtitle = ("Tab completes: " + " ".join(matches)) if matches else "unknown command"
            else:
                self.border_subtitle = self.HINT

        async def _on_mouse_down(self, event: events.MouseDown) -> None:
            if event.button in (2, 3):
                event.stop()
                event.prevent_default()
                self.app.mouse_paste_or_copy(event.button, target=self)

    class ChatBox(PromptArea):
        """The text box of the Subagents and Swarm tabs: it writes to the agent selected there, as in a chat. A text
        goes only to the one it was typed for, whom the title names: each has a draft of its own, and while the box
        is in use it stays as it is, whoever starts or ends meanwhile."""

        BINDINGS = [Binding("escape", "leave", show=False)]
        COMMANDS = tuple(_USER_ORDERS)

        def __init__(self):
            super().__init__(PromptHistory())
            self.key, self.who, self.at_work, self.drafts = None, "", False, {}
            self._away = self.display = False

        def aim(self, key: int | str, who: str, at_work: bool) -> None:
            """Write to *who* ("": the swarm's team); *key* tells it from another of that name."""
            if key != self.key:
                self.drafts[self.key], self.key, self._hist_pos = self.text, key, None
                self.set_text(self.drafts.pop(key, ""))
            self.who, self.at_work = who, at_work
            self.display = at_work or self.in_use or bool(self.text)
            title = f"Message to {who or 'the team'}" if at_work else f"{who or 'The team'} has ended"
            if title != self.border_title:
                self.border_title, self.placeholder = title, "Enter sends · " * at_work + "Esc leaves"

        @property
        def in_use(self) -> bool:
            focused = self.screen.focused
            return focused is self or (focused is None and self._away)

        def on_blur(self) -> None:
            self._away = not self.app.app_focus  # (the terminal's window lost the focus: the box gets it back)

        def on_resize(self) -> None:
            self.parent.update(force=True)  # (as when the pane's size changes)

        def on_paste(self, event: events.Paste) -> None:
            event.stop()  # (else its pane pastes it here again; TextArea's own handler runs next)

        def on_prompt_area_submitted(self, message: PromptArea.Submitted) -> None:
            message.stop()
            self.parent.update(force=True)  # (it may have ended just now)
            if not self.at_work:
                self.notify(f"{self.border_title}: nothing was sent. Esc takes the text to the prompt.",
                            severity="warning")
            elif self.app.write_to(self.who, message.text.strip()):
                self.prompt_history.add(message.text)
                return
            if not self.text:
                self.set_text(message.text)  # to correct it

        def action_leave(self) -> None:
            """Esc: to the prompt, which takes along a text that cannot be sent from here any more. Zoomed (F7): only
            back to all the panes."""
            prompt = self.app.prompt
            if self.screen.maximized is not None:
                self.screen.minimize()
                return
            if self.text and not self.at_work:
                prompt.paste_text("\n" * bool(prompt.text) + self.text)
                self.clear()
            prompt.focus()

    class ShellWidget(Widget, can_focus=True):
        """An interactive shell in a PTY, emulated with pyte: colors, scrollback
        (mouse wheel, Shift+PgUp/PgDn), mouse selection and bracketed paste.
        Every key except the app's F-keys goes to the shell."""

        ALLOW_SELECT = True
        _KEYS = {"enter": b"\r", "backspace": b"\x7f", "tab": b"\t", "shift+tab": b"\x1b[Z", "escape": b"\x1b",
                 "up": b"\x1b[A", "down": b"\x1b[B", "right": b"\x1b[C", "left": b"\x1b[D",
                 "home": b"\x1b[H", "end": b"\x1b[F", "insert": b"\x1b[2~", "delete": b"\x1b[3~",
                 "pageup": b"\x1b[5~", "pagedown": b"\x1b[6~", "ctrl+left": b"\x1b[1;5D",
                 "ctrl+right": b"\x1b[1;5C", "ctrl+up": b"\x1b[1;5A", "ctrl+down": b"\x1b[1;5B",
                 "ctrl+space": b"\x00", "ctrl+@": b"\x00", "f11": b"\x1b[23~", "f12": b"\x1b[24~"}
        _COLOR_NAMES = {"brown": "yellow", "brightbrown": "bright_yellow", "brightblack": "bright_black",
                        "brightred": "bright_red", "brightgreen": "bright_green", "brightblue": "bright_blue",
                        "brightmagenta": "bright_magenta", "brightcyan": "bright_cyan",
                        "brightwhite": "bright_white"}

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self._fd: int | None = None
            self._pid: int | None = None
            self._screen = None
            self._stream = None
            self._scroll = 0  # rows scrolled back into history
            self._status = ""
            self._outbuf = bytearray()
            self._styles: dict = {}

        def on_resize(self, event: events.Resize) -> None:
            cols, rows = self.size.width, self.size.height
            if cols < 4 or rows < 2:  # hidden (another pane or tab is shown)
                return
            if self._screen is None and not self._status:
                self._spawn(cols, rows)
            elif self._screen is not None and (cols, rows) != (self._screen.columns, self._screen.lines):
                self._screen.resize(rows, cols)
                self._set_winsize()
                self._scroll_to(self._scroll)  # (fewer lines may be left above)
            self.refresh()

        def _spawn(self, cols: int, rows: int) -> None:
            if _IS_WINDOWS or pyte is None:
                self._status = "The interactive shell needs a POSIX system and the 'pyte' package."
                return
            shell = os.environ.get("SHELL") or "/bin/sh"
            env, winsize = {**os.environ, "TERM": "xterm-256color"}, struct.pack("HHHH", rows, cols, 0, 0)
            try:
                pid, fd = pty.fork()
            except OSError as exc:
                self._status = f"Could not start a shell: {exc}"
                return
            if pid == 0:  # (only system calls here: see _execute_posix)
                try:
                    with contextlib.suppress(OSError):
                        fcntl.ioctl(0, termios.TIOCSWINSZ, winsize)
                    if _confine_command:  # the network limits cover this shell too
                        _confine_command()
                    for candidate in (shell, "/bin/sh"):
                        with contextlib.suppress(OSError):
                            os.execve(candidate, [candidate], env)
                finally:
                    os._exit(127)
            self._pid, self._fd = pid, fd
            os.set_blocking(fd, False)
            self._screen = _ScrollbackScreen(cols, rows, history=5000)
            self._screen.write_process_input = lambda data: self._send(data.encode())  # answers DSR queries
            self._stream = _ShellStream(self._screen)
            self._status = ""
            self._scroll_to(0)
            asyncio.get_running_loop().add_reader(fd, self._on_readable)

        def _set_winsize(self) -> None:
            if self._fd is not None:
                with contextlib.suppress(OSError):
                    fcntl.ioctl(self._fd, termios.TIOCSWINSZ,
                                struct.pack("HHHH", self._screen.lines, self._screen.columns, 0, 0))

        def _on_readable(self) -> None:
            try:
                data = os.read(self._fd, 1 << 18)
            except BlockingIOError:
                return
            except OSError:
                data = b""
            if not data:
                self._exited()
                return
            pushed = self._screen.pushed
            self._stream.feed(data)
            pushed = self._screen.pushed - pushed
            if self._scroll:  # reading back: the same lines stay in view
                self._scroll_to(self._scroll + pushed)
            if self.text_selection is not None and pushed:
                self.screen.selections = {w: s for w, s in self.screen.selections.items() if w is not self}
            self.refresh()

        def _release(self) -> None:
            """Stop watching the PTY and close it (the shell exited, or the widget is going away)."""
            if self._fd is None:
                return
            loop = asyncio.get_running_loop()
            loop.remove_reader(self._fd)
            with contextlib.suppress(Exception):
                loop.remove_writer(self._fd)
            with contextlib.suppress(OSError):
                os.close(self._fd)
            try:
                reaped = os.waitpid(self._pid, os.WNOHANG)[0]
            except ChildProcessError:
                reaped = True
            if not reaped:  # still exiting (SIGHUP was just sent): reap it later, not leave a zombie
                threading.Thread(target=self._reap, args=(self._pid,), daemon=True).start()
            self._fd = self._pid = None
            self._outbuf.clear()

        @staticmethod
        def _reap(pid: int) -> None:
            with contextlib.suppress(ChildProcessError):
                os.waitpid(pid, 0)

        def _exited(self) -> None:
            self._release()
            self._status = "Shell exited — press Enter to start a new one."
            self.refresh()

        def _send(self, data: bytes) -> None:
            """Queue bytes for the PTY; asyncio writes them when it can (large pastes)."""
            if self._fd is None or not data:
                return
            self._outbuf += data
            self._flush_out()

        def _flush_out(self) -> None:
            try:
                while self._outbuf:
                    written = os.write(self._fd, self._outbuf[:4096])
                    del self._outbuf[:written]
            except BlockingIOError:
                pass
            except OSError:
                self._outbuf.clear()
            loop = asyncio.get_running_loop()
            if self._outbuf:
                loop.add_writer(self._fd, self._flush_out)
            else:
                with contextlib.suppress(Exception):
                    loop.remove_writer(self._fd)

        def paste_text(self, text: str) -> None:
            if self._fd is None:
                return
            if (2004 << 5) in self._screen.mode:  # the program asked for bracketed paste
                self._send(b"\x1b[200~" + text.encode() + b"\x1b[201~")
            else:
                self._send(text.replace("\r\n", "\r").replace("\n", "\r").encode())
            self._scroll_to(0)

        def on_paste(self, event: events.Paste) -> None:
            event.stop()
            self.paste_text(event.text)

        def _key_bytes(self, event: events.Key) -> bytes:
            key = event.key
            if key in ("up", "down", "right", "left", "home", "end") and (1 << 5) in self._screen.mode:
                return b"\x1bO" + self._KEYS[key][-1:]  # application cursor mode: ESC O A, not ESC [ A
            if key in self._KEYS:
                return self._KEYS[key]
            if key.startswith("ctrl+") and len(key) == 6 and key[5].isalpha():
                return bytes([ord(key[5]) & 0x1F])
            if key.startswith("alt+") and len(key) == 5:
                return b"\x1b" + key[4].encode()
            if event.character and event.is_printable:
                return event.character.encode()
            return b""

        async def _on_key(self, event: events.Key) -> None:
            event.stop()
            event.prevent_default()
            if self._fd is None:
                if event.key == "enter" and not _IS_WINDOWS and pyte is not None:
                    self._screen, self._status = None, ""
                    self._spawn(self.size.width, self.size.height)
                    self.refresh()
                return
            if event.key == "ctrl+c" and self.text_selection is not None and self.app.copy_selection():
                return
            if event.key in ("shift+pageup", "shift+pagedown"):
                self._scroll_by(self.size.height - 1 if event.key == "shift+pageup" else 1 - self.size.height)
                return
            data = self._key_bytes(event)
            if data:
                self._scroll_to(0)
                self._send(data)

        def _scroll_to(self, rows: int) -> None:
            """Show the lines *rows* above the latest ones."""
            if self._screen is not None:
                self._scroll = max(0, min(len(self._screen.history.top), rows))
                self.border_subtitle = f"{self._scroll} lines back · any key returns" if self._scroll else ""
                self.refresh()

        def _scroll_by(self, rows: int) -> None:
            if self._screen is not None and self._screen.main is not None:  # (less, vim: the wheel moves in them)
                self._send(self._key_bytes(events.Key("up" if rows > 0 else "down", None)) * min(3, abs(rows)))
            else:
                self._scroll_to(self._scroll + rows)

        def on_mouse_scroll_up(self, event: events.MouseScrollUp) -> None:
            event.stop()
            self._scroll_by(3)

        def on_mouse_scroll_down(self, event: events.MouseScrollDown) -> None:
            event.stop()
            self._scroll_by(-3)

        async def _on_mouse_down(self, event: events.MouseDown) -> None:
            if event.button in (2, 3):
                event.prevent_default()
                self.focus()
                self.app.mouse_paste_or_copy(event.button, target=self)

        def _color(self, name: str) -> str | None:
            if name == "default":
                return None
            if re.fullmatch(r"[0-9a-fA-F]{6}", name):
                return "#" + name
            return self._COLOR_NAMES.get(name, name)

        def _style(self, char, cursor: bool, selected: bool) -> Style:
            if cursor and self.app.TEMPLEOS:  # the prompt's cursor: black and yellow by turns
                return Style(bold=char.bold or None, color="#ffffff", bgcolor="#140014")
            key = (char.fg, char.bg, char.bold, char.italics, char.underscore, char.reverse,
                   char.strikethrough, cursor, selected)
            style = self._styles.get(key)
            if style is None:
                flags = {"bold": char.bold or None, "italic": char.italics or None,
                         "underline": char.underscore or None, "strike": char.strikethrough or None,
                         "reverse": (char.reverse != cursor) or None}
                try:
                    style = Style(color=self._color(char.fg), bgcolor=self._color(char.bg), **flags)
                except Exception:  # an exotic color name: keep the attributes only
                    style = Style(**flags)
                if selected:
                    style += _SELECTION
                self._styles[key] = style
            return style

        def selection_updated(self, selection: Selection | None) -> None:
            self.refresh()

        def render_line(self, y: int) -> Strip:
            width, base = self.size.width, self.rich_style
            scr = self._screen
            if scr is None:
                text = Text(self._status if y == 0 else "", "#e5e5e5")
                return Strip(list(text.render(self.app.console))).apply_style(base).crop_extend(0, width, base)
            top = scr.history.top
            index = len(top) - self._scroll + y
            if index < len(top):
                row, screen_y = top[index], None
            else:
                screen_y = index - len(top)
                if screen_y >= scr.lines:
                    return Strip.blank(width, base)
                row = scr.buffer[screen_y]
            if self._status and y == self.size.height - 1:
                text = Text(f" {self._status} ".ljust(width), "reverse")
                return Strip(list(text.render(self.app.console))).crop_extend(0, width, base)
            cursor_x = (scr.cursor.x if screen_y == scr.cursor.y and self.has_focus and not scr.cursor.hidden
                        and self._scroll == 0 else -1)
            selection = self.text_selection
            span = selection.get_span(index) if selection is not None else None
            segments, run, run_style, char_x = [], [], None, 0
            for x in range(scr.columns):
                char = row[x]
                if char.data == "":  # right half of a wide character
                    continue
                selected = span is not None and span[0] <= char_x and (span[1] == -1 or char_x < span[1])
                style = self._style(char, x == cursor_x, selected)
                if style is not run_style and run:
                    segments.append(Segment("".join(run), run_style))
                    run = []
                run_style = style
                run.append(char.data)
                char_x += 1
            if run:
                segments.append(Segment("".join(run), run_style))
            return Strip(segments).apply_style(base).crop_extend(0, width, base).apply_offsets(0, index)

        def get_selection(self, selection: Selection) -> tuple[str, str] | None:
            scr = self._screen
            if scr is None:
                return None
            top = scr.history.top
            total = len(top) + scr.lines
            start = selection.start or Offset(0, 0)
            end = selection.end or Offset(1 << 30, total - 1)
            lines = []
            for index in range(max(0, start.y), min(end.y, total - 1) + 1):
                row = top[index] if index < len(top) else scr.buffer[index - len(top)]
                text = "".join(row[x].data for x in range(scr.columns))
                a = start.x if index == start.y else 0
                b = end.x if index == end.y else len(text)
                lines.append(text[a:b].rstrip())
            return "\n".join(lines), "\n"

        def on_unmount(self) -> None:
            if self._pid is not None:
                with contextlib.suppress(OSError):
                    os.killpg(self._pid, signal.SIGHUP)
            self._release()  # a reader left behind would fire on a widget with no screen (NoScreen)

    class Splitter(Widget):
        """The column between the two panels, the one border they share (a ║ joined
        to their top and bottom borders, with the right pane's name down it in the
        TempleOS skin): drag it to resize them, double-click to split them evenly
        again. The left width is kept as a percentage."""

        DEFAULT_CSS = """
        Splitter { width: 1; height: 1fr; background: #12488b; color: #6f8fc0; }
        Splitter.-focus { color: #87d7ff; }
        Splitter:hover, Splitter.-drag { background: #87d7ff; color: #0b2f5e; }
        """
        # Junctions by (left side, right side), each "top", "bottom", "in" (beside the line) or None.
        _JOINS = {("top", "top"): "╦", ("bottom", "bottom"): "╩", ("top", "in"): "╣", ("bottom", "in"): "╣",
                  ("in", "top"): "╠", ("in", "bottom"): "╠", ("top", None): "╗", ("bottom", None): "╝",
                  (None, "top"): "╔", (None, "bottom"): "╚", ("top", "bottom"): "╬", ("bottom", "top"): "╬"}
        _SINGLE = str.maketrans("╦╩╣╠╗╝╔╚╬", "╥╨╢╟╖╜╓╙╫")  # joins to single-line (unfocused) borders

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self._lines, self._label_rows, self._drawn = "", [], None

        def sync(self, left: Widget | None, right: Widget | None, label: str = "") -> None:
            """Draw the line beside *left* and *right* (the panes, joined to their borders)."""
            def side(box, y):
                if box is None or not box.height:
                    return None
                return "top" if y == box.y else "bottom" if y == box.bottom - 1 else "in" if box.y < y < box.bottom else None

            focused = self.app.focused
            double = [pane is not None and focused is not None and pane in focused.ancestors_with_self
                      for pane in (left, right)]
            left, right = (pane.region if pane is not None and pane.display else None for pane in (left, right))
            if self._drawn == (drawn := (left, right, self.region, double, label)):
                return
            self._drawn, top = drawn, right.y if right else 0
            rows, label_rows = [], []
            for y in range(self.region.y, self.region.bottom):
                ends = side(left, y), side(right, y)
                char = self._JOINS.get(ends, "║" if "in" in ends else " ")
                if not any(double) and not self.app.TEMPLEOS:  # single-line borders: single-line joins
                    char = char.translate(self._SINGLE)
                if char == "║" and 0 < y - top <= len(label):
                    char = label[y - top - 1]
                    label_rows.append(len(rows))
                rows.append(char)
            self.set_class(any(double), "-focus")
            if (lines := "\n".join(rows)) != self._lines or label_rows != self._label_rows:
                self._lines, self._label_rows = lines, label_rows
                self.refresh()

        def render(self) -> Text:
            text = Text(self._lines)
            for row in self._label_rows:  # the pane's name: black (TempleOS) whatever the line's color
                text.stylize("bold #140000", 2 * row, 2 * row + 1)
            return text

        @property
        def split(self) -> float:
            """The left panel's width in percent (animatable)."""
            left = self.parent.query_one("#left-panel")
            return left.size.width * 100 / max(1, self.parent.size.width)

        @split.setter
        def split(self, percent: float) -> None:
            self.parent.query_one("#left-panel").styles.width = f"{percent:.2f}%"

        def on_mouse_down(self, event: events.MouseDown) -> None:
            event.stop()
            if event.button == 1:
                self.capture_mouse()
                self.add_class("-drag")

        def on_mouse_move(self, event: events.MouseMove) -> None:
            if self.has_class("-drag") and (panels := self.parent).size.width > 24:
                total = panels.size.width
                self.split = max(10, min(total - 11, event.screen_x - panels.region.x)) * 100 / total

        def on_mouse_up(self, event: events.MouseUp) -> None:
            event.stop()
            self.release_mouse()
            self.remove_class("-drag")

        def on_click(self, event: events.Click) -> None:
            event.stop()
            if event.chain == 2:  # glide back to an even split
                total = max(1, self.parent.size.width)
                self.animate("split", 50 * (total - 1) / total, duration=0.2, easing="out_cubic",
                             on_complete=lambda: setattr(self.parent.query_one("#left-panel").styles, "width", "1fr"))

    class TodoPanel(Static):
        """The agent's whole task list, sliding up under the agent log when its
        bottom border is clicked; a click on it or Esc slides it shut."""

        DEFAULT_CSS = """
        TodoPanel { display: none; height: 0; overflow-y: auto; padding: 0 1; background: #0b2f5e;
                    border: round #87d7ff; border-title-color: #ffff5f; border-title-style: bold;
                    border-subtitle-color: #6f8fc0; }
        """
        _MARKS = {"done": ("✓ ", "bold #5fd75f", "#8a9bb8 strike"), "in_progress": ("▸ ", "bold #ffd75f", "bold #ffffff"),
                  "pending": ("○ ", "#87d7ff", "#c8d0e0")}

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.shown = False
            self._rows = 0

        def set_items(self, todos: list) -> None:
            """Fill the panel with *todos*; an open panel resizes to fit them."""
            done = sum(t["status"] == "done" for t in todos)
            self.border_title = f"Tasks · {done}/{len(todos)} done"
            self.border_subtitle = "click or Esc to close"
            text, width = Text(), max(8, (self.parent.size.width if self.parent else 80) - 4)
            self._rows = 0
            for i, t in enumerate(todos):
                mark, mark_style, style = self._MARKS[t["status"]]
                text.append(("\n" if i else "") + mark, mark_style).append(t["text"], style)
                self._rows += max(1, -(-(cell_len(t["text"]) + 2) // width))
            self.update(text)
            if self.shown:
                self.styles.animate("height", self._target(), duration=0.15, easing="out_cubic")

        def _target(self) -> int:
            return min(self._rows + 2, max(4, (self.parent.size.height if self.parent else 20) // 2))

        def show(self, todos: list) -> None:
            self.shown, self.display = True, True
            self.set_items(todos)
            self.styles.animate("height", self._target(), duration=0.2, easing="out_cubic")

        def hide(self) -> None:
            if self.shown:
                self.shown = False
                self.styles.animate("height", 0, duration=0.15, easing="in_cubic",
                                    on_complete=lambda: setattr(self, "display", self.shown))

        def on_click(self, event: events.Click) -> None:
            event.stop()
            self.hide()

    class _Rows(Static):
        """Text whose clickable spans are (row, x0, x1, callback); x1 None spans the row."""

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.spans: list[tuple] = []
            self._text = Text()

        def update(self, content: Text, *, layout: bool = True) -> None:
            """Nothing for the text it shows; a layout pass (it repaints the whole pane) only for another height."""
            def height(text: Text) -> int:  # 0: a line may wrap
                lines = text.plain.split("\n")
                return len(lines) * all(cell_len(line) <= self.size.width for line in lines)
            old, self._text = self._text, content
            if content != old:
                super().update(content, layout=not height(content) or height(content) != height(old))

        def on_click(self, event: events.Click) -> None:
            for row, x0, x1, callback in self.spans:
                if event.y == row and x0 <= event.x < (x1 if x1 is not None else 1 << 30):
                    event.stop()
                    callback()
                    return

    def _order_buttons(app: CommanderApp, agent: TempleAgent | None, row: int = 0) -> tuple[Text, list[tuple]]:
        """A row of buttons for *agent*, a subagent or swarm agent at work (None: the swarm's whole team): the text,
        and its spans for _Rows."""
        name, hold = agent.name if agent else "", "resume" if (agent or app.agent).paused else "pause"
        buttons = [(hold, lambda: app.give_order(f"/{hold} {name}")) if agent else (f"{hold} all", app.action_pause)]
        if name not in ("", "orchestrator"):  # (F9 stops the swarm)
            buttons.append(("stop", lambda: app.give_order(f"/stop {name}")))
        if len(app.agent.named("all")) > 1:
            buttons.append(("stop all", lambda: app.give_order("/stop all")))
        text, spans = Text(" "), []
        for label, callback in buttons:
            spans.append((row, text.cell_len, text.cell_len + len(label) + 2, callback))
            text.append(f" {label} ", "bold #ffffff on #af0001" if label.startswith("stop")  # (af0000 would blink)
                        else "bold #000000 on #87d7ff").append(" ")
        return text, spans

    # The right panel's tabs, in F3 order (the last two once a swarm ran, once subagents started).
    _PANES = ("status", "shell", "tools", "help", "swarm", "subagents")
    _CMD_ROWS = 3  # rows a tool call takes at most in the agent log (a click shows the rest)
    _CMD_FOLD_LINES = 200  # output lines a tool call's fold in the agent log keeps (the Tools pane has all)
    _RESULT_RE = re.compile(r"Command executed with exit code (-?\d+)\.\nOutput:\n?(.*)\Z", re.S)

    def _fold_command(console: OutputLog, label: str) -> None:
        """A command's fold in the Tools pane, headed by it; one too long for the
        one-row header is also written in full at the top of the fold."""
        console.begin_fold(label, _C_CMD, rule=True)
        if "\n" in label.strip() or cell_len(label) > (console.scrollable_content_region.width or 80) - 8:
            console.write_line(label, _C_CMD)

    def _crop(text: Text, width: int) -> Text:
        """*text* with every line cut to *width* cells (a Static wraps long lines otherwise)."""
        lines = text.split("\n", allow_blank=True)
        for line in lines:
            line.truncate(width, overflow="ellipsis")
        return Text("\n").join(lines)

    def _flow(items: list[Text], width: int) -> Text:
        """*items*, each with a blank in front, in as few rows of *width* cells as they take."""
        rows = [Text()]
        for item in items:
            if rows[-1].plain and rows[-1].cell_len + item.cell_len > width:
                rows.append(Text())
            rows[-1].append_text(item)
        return Text("\n").join(rows)

    def _hint(text: str, width: int) -> Text:
        return _flow([Text(f" {word}", _C_DIM) for word in text.split()], width)

    def _prompt_messages(agent: TempleAgent) -> list[dict]:
        """The messages the model gets with the next call (as if a message followed a final reply)."""
        hist = list(agent.conversation_history)
        return agent._validate_messages(hist + [{"role": "user", "content": ""}])[:-1] if hist else []
    _CTX_PARTS = (("system", "#af87ff"), ("user", "#ffff5f"), ("replies", "#87d7ff"), ("reasoning", "#b2b28a"),
                  ("tool results", "#5fd787"))

    class StatusPane(Vertical, can_focus=True):
        """The Status tab of the right panel: the files the agent changed, as a
        folder tree (a click on a file unrolls its diff under it), the command
        and background jobs running, and what the model's context holds (a
        click lists every message). A click on a section title folds the section."""

        def __init__(self, tab: AgentTab, **kwargs):
            super().__init__(**kwargs)
            self.tab = tab
            self.diff_path: str | None = None  # the file whose diff is open
            self.collapsed: set[str] = set()  # folders folded in the changes tree
            self.folded: set[str] = set()
            self._leaf: str | None = None  # the file the diff leaf sits under (also while it rolls up)
            self._leaf_stat: Any = False  # the file's stat when the leaf was filled (False: not yet)
            self._measured: dict[str, tuple] = {}  # path -> (stat, (added, removed, label) or None)
            self._ctx_cache: tuple = (None, None)
            self._next = 0.0

        def compose(self) -> ComposeResult:
            yield _Rows(classes="head head-changes")
            with VerticalScroll(classes="changes"):
                yield _Rows(classes="changes-rows")  # the tree down to the open file
                yield OutputLog(classes="diff")  # its diff, a leaf under it
                yield _Rows(classes="changes-rest")
            yield _Rows(classes="head head-jobs")
            yield _Rows(classes="jobs")
            yield _Rows(classes="head head-context")
            yield _Rows(classes="context")

        def on_resize(self) -> None:  # (its lines are broken to fit)
            self.update(force=True)

        def toggle(self, section: str) -> None:
            self.folded ^= {section}
            self.update(force=True)

        def update(self, force: bool = False) -> None:
            """Redraw (at most twice a second unless forced) while the pane is on screen."""
            now, width = time.monotonic(), self.size.width
            if not self.is_mounted or not width or (not force and now < self._next):
                return
            self._next = now + 0.5
            self._update_changes(width)
            self._update_jobs(width)
            self._update_context(width)

        def _head(self, section: str, title: str, detail: str, extra: tuple | None = None) -> None:
            head = self.query_one(f".head-{section}", _Rows)
            text = Text(no_wrap=True, overflow="ellipsis")
            text.append(f" {'▸' if section in self.folded else '▾'} {title}", "bold #ffff5f")
            text.append((" " if title.endswith("›") else " · ") + detail if detail else "", "#87d7ff")
            head.spans = []
            if extra:
                label, callback = extra
                text.append("  ")
                head.spans.append((0, text.cell_len, text.cell_len + len(label), callback))
                text.append(label, "bold #000000 on #87d7ff")
            head.spans.append((0, 0, None, lambda: self.toggle(section)))
            head.update(_crop(text, max(1, head.size.width or self.size.width)))

        # Changes --------------------------------------------------------------

        def _show_path(self, path: str) -> str:
            base = self.tab.agent.start_cwd
            if path.startswith(base.rstrip(os.sep) + os.sep):
                return os.path.relpath(path, base)
            return path.replace(os.path.expanduser("~"), "~", 1)

        def changed_files(self) -> list[tuple[str, dict, tuple]]:
            """(path, change, (added, removed, label)) of every file that still differs."""
            rows = []
            for path, change in list(self.tab.agent.changes.items()):
                stat = TempleAgent._stat(path)
                cached = self._measured.get(path)
                if not cached or cached[0] != stat:
                    cached = self._measured[path] = (stat, self._measure(change["before"], path))
                if cached[1] is not None:
                    rows.append((path, change, cached[1]))
            return rows

        @staticmethod
        def _measure(before, path: str) -> tuple | None:
            """(added, removed, label) of a change; None when the file is as it was."""
            after = TempleAgent.file_snapshot(path) if before is False or not os.path.isdir(path) else None
            if after == before:  # (a folder in its place: no file)
                return None
            label = "new" if before is None else "deleted" if after is None else ""
            if before is False or after is False:
                return None, None, label or "binary or large"
            return (*_diff_stat(list(difflib.unified_diff((before or "").splitlines(), (after or "").splitlines(),
                                                          lineterm="", n=0))), label)

        def _tree(self, files: list) -> list[tuple]:
            """The changed files as tree rows, folders first: (depth, key, name, file count)
            for a folder (a chain of lone folders is one row), (depth, None, name, file) for a file."""
            root: dict = {}
            for file in files:
                shown = self._show_path(file[0])
                parts = shown.strip(os.sep).split(os.sep)
                parts[0] = os.sep + parts[0] if shown.startswith(os.sep) else parts[0]
                node = root
                for part in parts[:-1]:
                    node = node.setdefault(part + os.sep, {})
                node[parts[-1]] = file

            def size(node: dict) -> int:
                return sum(size(child) if isinstance(child, dict) else 1 for child in node.values())
            rows: list[tuple] = []

            def walk(node: dict, depth: int, key: str) -> None:
                for name in sorted(node, key=lambda n: (not isinstance(node[n], dict), n.lower())):
                    child = node[name]
                    if not isinstance(child, dict):
                        rows.append((depth, None, name, child))
                        continue
                    while len(child) == 1 and isinstance(next(iter(child.values())), dict):
                        sub = next(iter(child))
                        name, child = name + sub, child[sub]
                    rows.append((depth, key + name, name, size(child)))
                    if key + name not in self.collapsed:
                        walk(child, depth + 1, key + name)
            walk(root, 0, "")
            return rows

        def _update_changes(self, width: int) -> None:
            files, log = self.changed_files(), self.query_one(".diff", OutputLog)
            self._head("changes", "Changes", _count(len(files), "file") if files else "none yet",
                       (" undo… ", self.app.action_undo) if files else None)
            self.query_one(".changes").display = "changes" not in self.folded
            rows = self._tree(files)
            leaf = next((r for r in rows if r[1] is None and r[3][0] == self._leaf), None)
            if self._leaf and not leaf:  # its file was folded away, or is as it was again
                if log.has_focus:
                    self.focus()
                self.diff_path = self._leaf = None
                log.display = False
            elif leaf:
                log.styles.margin = (0, 0, 0, 2 * leaf[0] + 3)  # under the file's name
            if leaf and self._leaf_stat != TempleAgent._stat(self._leaf):  # just opened, or changed again
                opening, height = self._leaf_stat is False, self._fill_diff(self._leaf, width - 2 * leaf[0] - 7)
                if self.diff_path:  # (once laid out, so that its first frame is not lost)
                    self.call_after_refresh(log.styles.animate, "height", height, duration=0.2, easing="out_cubic",
                                            on_complete=log.scroll_visible if opening else None)
            bodies = self.query_one(".changes-rows", _Rows), self.query_one(".changes-rest", _Rows)
            texts, part = [Text(no_wrap=True, overflow="ellipsis") for _ in bodies], 0
            for body in bodies:
                body.spans = []
            if not files:
                texts[0].append_text(_hint("The files the agent changes appear here; a click on one shows its diff.",
                                           width))
            for row in rows:
                depth, key, name, item = row
                line = Text(" " + "  " * depth)
                if key is not None:
                    shut = key in self.collapsed
                    line.append("▸ " if shut else "▾ ", "#87d7ff").append(name, "bold #87d7ff")
                    line.append(f" · {_count(item, 'file')}" if shut else "", _C_DIM)
                    callback = lambda k=key: self.toggle_folder(k)
                else:
                    path, change, (added, removed, label) = item
                    tail = Text()
                    if added is not None:
                        tail.append(f" +{added}", "#5fd787").append(f" −{removed}", _C_DEL)
                    for note in (label, change["via"] if change["via"] != "file" else ""):
                        if note:
                            tail.append(f" · {note}", _C_DIM)
                    room = max(8, width - tail.cell_len - 4 - 2 * depth)
                    shown = name if cell_len(name) <= room else "…" + name[-(room - 1):]
                    color = {"new": "#5fd787", "deleted": _C_DEL}.get(label, "#ffd75f")
                    line.append("● ", color).append(shown.ljust(room), "#e5e5e5").append_text(tail)
                    if path == self.diff_path:
                        line.stylize("bold on #1f5fa8", 1 + 2 * depth)
                    callback = lambda p=path: self.toggle_diff(p)
                texts[part].append("\n" if bodies[part].spans else "").append_text(line)
                bodies[part].spans.append((len(bodies[part].spans), 0, None, callback))
                part = 1 if row is leaf else part
            for body, text in zip(bodies, texts):
                body.update(text)
            bodies[1].display = bool(bodies[1].spans)

        def _fill_diff(self, path: str, room: int) -> int:
            """Write *path*'s diff into the leaf; returns the leaf's height: its rows
            wrapped at *room* cells, at most 2/3 of the changes area (the next rows stay in sight)."""
            log, before = self.query_one(".diff", OutputLog), self.tab.agent.changes[path]["before"]
            after, self._leaf_stat = TempleAgent.file_snapshot(path), TempleAgent._stat(path)
            if before is False or after is False:
                lines = [("Binary, unreadable or larger than 1 MB: no diff to show.", _C_DIM)]
            else:
                lines = [(ln, "#5fd787" if ln.startswith("+") else _C_DEL if ln.startswith("-")
                          else "#87d7ff" if ln.startswith("@@") else "#c8d0e0") for ln in
                         list(difflib.unified_diff((before or "").splitlines(), (after or "").splitlines(),
                                                   lineterm=""))[2:]]
            log.clear()
            for line, style in lines:
                log.write_line(line, style)
            rows = sum(max(1, -(-cell_len(line) // max(10, room))) for line, _ in lines)
            return max(1, min(rows, self.query_one(".changes").size.height * 2 // 3))

        def toggle_folder(self, key: str) -> None:
            self.collapsed ^= {key}
            self.update(force=True)

        def toggle_diff(self, path: str) -> None:
            self.close_diff() if path == self.diff_path else self.open_diff(path)

        def open_diff(self, path: str) -> None:
            """Unroll *path*'s diff under its row in the tree (one diff is open at a time)."""
            if path not in self.tab.agent.changes:
                return
            log = self.query_one(".diff", OutputLog)
            self.diff_path = self._leaf = path
            self._leaf_stat, log.styles.height, log.display = False, 0, True
            self.update(force=True)  # fills the leaf and rolls it down
            log.scroll_home(animate=False)
            log.focus()

        def close_diff(self) -> bool:
            """Roll the open diff back up (Esc); False when none is open."""
            if self.diff_path is None:
                return False
            self.diff_path, log = None, self.query_one(".diff", OutputLog)

            def gone() -> None:
                if self.diff_path is None:  # (not reopened meanwhile)
                    self._leaf, log.display = None, False
                    self.update(force=True)
            log.styles.animate("height", 0, duration=0.15, easing="in_cubic", on_complete=gone)
            self.update(force=True)
            self.focus()
            return True

        # Jobs -----------------------------------------------------------------

        @staticmethod
        def _tail(text: str, count: int) -> list[str]:
            return [ln.strip() for ln in _clean_command_output(text).splitlines() if ln.strip()][-count:]

        def _update_jobs(self, width: int) -> None:
            tab, now = self.tab, time.time()
            spin = _SPINNER[int(time.monotonic() * 10) % len(_SPINNER)]
            text, body = Text(no_wrap=True, overflow="ellipsis"), self.query_one(".jobs", _Rows)
            body.spans, lines = [], []
            if tab.phase == "running" and tab.busy():
                lines.append([(f" {spin} ", "#ffd75f"), (f"{_fmt_secs(time.monotonic() - tab._cmd_started)} · ", _C_DIM),
                              (tab.current_command, "bold #e5e5e5")])
                lines += [[("     " + ln, _C_DIM)] for ln in self._tail(tab.cmd_tail, 3)]
            jobs = sorted(list(tab.agent.job_history.items()), key=lambda j: (j[1][0].poll() is not None, -j[0]))
            running, finished = 0, 0
            for n, (proc, log, command, started, ended) in jobs:
                code = proc.poll()
                if code is None:
                    running += 1
                    stop = lambda n=n: (tab.agent.kill_job(n), self.app.notify(f"Stopping job {n}…", timeout=2))
                    body.spans.append((len(lines), max(0, width - 6), None, stop))
                    lines.append([(f" {spin} ", "#87d7ff"), (f"job {n} · {_fmt_secs(now - started)} · ", _C_DIM),
                                  (command[:max(4, width - 30)], "#e5e5e5"), ("PAD", ""), (" stop ", "bold #ffffff on #af0000")])
                    try:
                        with open(log, "rb") as f:
                            f.seek(max(0, os.path.getsize(log) - 4096))
                            lines += [[("     " + ln, _C_DIM)] for ln in self._tail(f.read().decode("utf-8", "replace"), 2)]
                    except OSError:
                        pass
                elif finished < 3:
                    finished += 1
                    code = _shell_code(code)
                    lines.append([(" ✓ " if code == 0 else " ✗ ", _C_OK if code == 0 else _C_FAIL),
                                  (f"job {n} · exit {code} · ran {_fmt_secs((ended or now) - started)} · ", _C_DIM),
                                  (command, "#c8d0e0")])
            for i, parts in enumerate(lines):
                line, button = Text(), None
                for chunk, style in parts:
                    if chunk == "PAD":  # what follows (the stop button) goes to the right edge
                        button = Text()
                    (line if button is None else button).append("" if chunk == "PAD" else chunk, style)
                room = width - (button.cell_len + 1 if button else 0)
                line.truncate(room, overflow="ellipsis")
                if button:
                    line.pad_right(room - line.cell_len + 1)
                    line.append_text(button)
                text.append("\n" if i else "").append_text(line)
            if not lines:
                text.append_text(_hint("Nothing running. The current command and background jobs show here.", width))
            busy = (tab.phase == "running" and tab.busy()) + running
            self._head("jobs", "Jobs", f"{busy} running" if busy else "idle")
            body.display = "jobs" not in self.folded
            body.update(text)

        # Context ----------------------------------------------------------------

        def context_parts(self) -> dict[str, int]:
            """Estimated tokens per kind of message in the prompt the model gets."""
            agent = self.tab.agent
            hist = agent.conversation_history
            key = (id(hist), len(hist), id(hist[-1]) if hist else 0)
            if self._ctx_cache[0] != key:
                parts = dict.fromkeys((name for name, _ in _CTX_PARTS), 0)
                for msg in _prompt_messages(agent):
                    tokens, role = agent._estimate_message_tokens(msg), msg.get("role")
                    reasoning = len(msg.get("reasoning_content") or "") // 3
                    parts["reasoning"] += reasoning
                    parts[{"system": "system", "user": "user", "assistant": "replies"}.get(role, "tool results")] += \
                        tokens - reasoning
                self._ctx_cache = (key, parts)
            return self._ctx_cache[1]

        def _update_context(self, width: int) -> None:
            agent, body = self.tab.agent, self.query_one(".context", _Rows)
            parts, budget = self.context_parts(), max(1, agent._prompt_budget())
            used = sum(parts.values())
            self._head("context", "Context", f"{_fmt_tokens(used)} of {_fmt_tokens(budget)} · "
                                             f"{min(999, used * 100 // budget)}%")
            text, bar = Text(no_wrap=True, overflow="ellipsis"), max(10, width - 2)
            text.append(" ")
            filled = 0
            for name, color in _CTX_PARTS:
                cells = min(bar - filled, round(parts[name] * bar / budget))
                text.append("█" * cells, color)
                filled += cells
            text.append("░" * (bar - filled), "#4f74b3")
            text.append("\n").append_text(_flow([Text(" ■ ", color).append(f"{name} {_fmt_tokens(parts[name])}", "#c8d0e0")
                                                 for name, color in _CTX_PARTS], width))
            reply, warn = agent.last_reply, ""
            if not reply:
                text.append("\n last reply: none yet", _C_DIM)
            else:
                prompt = reply.get("prompt_tokens") or 0
                bits = [f"{reply.get('completion_tokens', '?')} tok out",
                        *([f"{self.tab.tok_rate:.0f} tok/s"] if self.tab.tok_rate else []),
                        f"finish {reply.get('finish_reason') or '?'}",
                        _count(reply["tool_calls"], "tool call")]
                if prompt:
                    bits.insert(1, f"cache {(reply.get('cached_tokens') or 0) * 100 // prompt}%")
                bits = [f"{bit} ·" for bit in bits[:-1]] + bits[-1:]
                text.append("\n").append_text(_flow([Text(" last reply:", _C_DIM)]
                                                    + [Text(f" {bit}", "#c8d0e0") for bit in bits], width))
                if reply.get("truncated"):
                    warn = "cut off at the output limit"
                elif reply.get("finish_reason") == "tool_calls" and not reply["tool_calls"]:
                    warn = "the server said tool_calls but none arrived"
            if warn:
                text.append(f"\n ⚠ {warn}", "bold #ff8787")
            text.append("\n click for every message the model gets", _C_DIM)
            body.spans = [(row, 0, None, lambda: self.app.push_screen(ContextScreen(self.tab.agent)))
                          for row in range(text.plain.count("\n") + 1)]
            body.display = "context" not in self.folded
            body.update(_crop(text, width))

    class ContextScreen(ModalScreen):
        """Every message of the prompt the model gets next (folded; a click unfolds one)."""

        CSS = """
        ContextScreen { align: center middle; background: #000000 50%; }
        ContextScreen OutputLog { width: 96%; height: 90%; border: double #5fd7ff; background: #0b2f5e;
                                  border-title-color: #ffff5f; border-subtitle-color: #6f8fc0; }
        """
        BINDINGS = [Binding("escape,q", "dismiss", show=False)]
        _ROLE_STYLES = {"system": "bold #af87ff", "user": "bold #ffff5f", "assistant": "bold #87d7ff",
                        "tool": "bold #5fd787"}

        def __init__(self, agent: TempleAgent):
            super().__init__()
            self.agent = agent

        def compose(self) -> ComposeResult:
            yield OutputLog()

        def on_mount(self) -> None:
            log, agent = self.query_one(OutputLog), self.agent
            messages = _prompt_messages(agent)
            log.border_title = (f"What the model gets · {len(messages)} messages · "
                                f"~{_fmt_tokens(agent._estimate_input_tokens(messages))} tokens")
            log.border_subtitle = "a click unfolds a message · Esc closes"
            for i, msg in enumerate(messages):
                content = _content_text(msg.get("content"))
                calls = [(tc.get("function") or {}) for tc in msg.get("tool_calls") or []]
                preview = " ".join(content.split())[:90] or ", ".join(f"→ {fn.get('name')}" for fn in calls)
                log.begin_fold(f"#{i:<3} {msg.get('role', '?'):<9} {_fmt_tokens(agent._estimate_message_tokens(msg)):>6}"
                               f"  {preview}", self._ROLE_STYLES.get(msg.get("role"), "#c8d0e0"))
                if msg.get("reasoning_content"):
                    log.write_line("[reasoning] " + msg["reasoning_content"][:3000], _C_THINK)
                if content:
                    log.write_line(content[:6000] + (f"\n… ({len(content) - 6000} more characters)"
                                                     if len(content) > 6000 else ""), "#e5e5e5")
                for fn in calls:
                    log.write_line(f"→ {fn.get('name')} {str(fn.get('arguments'))[:3000]}", _C_CMD)
                log.end_fold()
            log.focus()

    class _ClickBar(Static):
        """A one-row bar of clickable items: subclasses build (text, items)."""

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self._spans: list[tuple[int, int, str]] = []

        def build(self, width: int) -> Text:
            raise NotImplementedError

        def render(self) -> Text:
            return self.build(self.size.width or 80)

        def _begin(self) -> Text:
            self._spans = []
            return Text(no_wrap=True, overflow="crop")

        def _add(self, text: Text, label: str, style: str, action: str) -> None:
            start = text.cell_len
            text.append(label, style)
            self._spans.append((start, text.cell_len, action))

        async def on_click(self, event: events.Click) -> None:
            for start, end, action in self._spans:
                if start <= event.x < end:
                    await self.app.run_action(action)
                    break

    class FKeyBar(_ClickBar):
        """Norton Commander style function-key bar."""
        ITEMS = (("1", "Help", "help"), ("2", "Auto", "toggle_auto"), ("3", "Panes", "toggle_pane"),
                 ("4", "Copy", "copy"), ("5", "Paste", "paste"), ("6", "Focus", "cycle_focus"),
                 ("7", "Zoom", "zoom"), ("8", "Clear", "clear"), ("9", "Stop", "stop"), ("10", "Quit", "quit"))

        def build(self, width: int) -> Text:
            text = self._begin()
            slot = max(5, width // len(self.ITEMS))
            for number, label, action in self.ITEMS:
                start = text.cell_len
                text.append(number, "bold #e5e5e5 on #000000")
                text.append(label.ljust(slot - len(number) - 1)[:slot - len(number) - 1], "#000000 on #06989a")
                text.append(" ", "on #000000")
                self._spans.append((start, text.cell_len, action))
            return text

    class PaneTabs(_ClickBar):
        """The Status / Shell / Tools / Help tab strip of the right panel (of the current
        agent tab); a hidden tab with news is marked, Subagents counts the running ones."""

        def build(self, width: int) -> Text:
            text = self._begin()
            tab = self.app.tab
            active = tab.pane if tab else "status"
            labels = {pane: pane.title() for pane in (tab.panes() if tab else _PANES[:4])}
            if tab and active != "status" and tab.unseen_changes():
                labels["status"] += f" ({tab.unseen_changes()})"
            if tab and active != "tools" and tab.tools_unseen:
                labels["tools"] += " ●"
            if tab and "subagents" in labels and (running := tab.subagents_running()[0]):
                labels["subagents"] += f" {_SPINNER[int(time.monotonic() * 10) % len(_SPINNER)]}{running}"
            cells = sum(map(cell_len, labels.values())) + len(labels) - 1
            pad = " " if cells + 2 * len(labels) <= width else ""
            room = width if cells <= width else max(1, (width + 1) // len(labels) - 1)
            for pane, label in labels.items():  # narrow: without the blanks, then shorter names, but every tab
                style = (("bold #0000aa on #ffff55" if pane == active else "#0000aa on #ffffff") if self.app.TEMPLEOS
                         else "bold #000000 on #06989a" if pane == active else "#e5e5e5 on #0b2f5e")
                self._add(text, f"{pad}{label[:room]}{pad}", style, f"show_pane('{pane}')")
                text.append(" ")
            if width - text.cell_len >= 11:
                text.append("F3 switches", "#6f8fc0")
            return text

    def _marquee(text: str, width: int, speed: float = 8) -> str:
        """*text* scrolling to the left through *width* cells (a gap before it comes round)."""
        loop = text.ljust(max(width, len(text) + 3))
        shift = int(time.monotonic() * speed) % len(loop)
        return (loop[shift:] + loop[:shift])[:width]

    class AgentTabs(_ClickBar):
        """The agent tab strip of the left panel: one tab per agent, + opens one. The active one
        is always in view: ‹ and › stand for the tabs that do not fit (a click lists them all)."""

        def build(self, width: int) -> Text:
            text = self._begin()
            tabs, active, labels = self.app.tabs, self.app.tab, []
            slot = max(8, (width - 4) // max(1, len(tabs)) - 1)
            for pos, tab in enumerate(tabs, 1):
                mark, close = tab.mark(), " ×" if tab is active and len(tabs) > 1 else ""
                title = " ".join(tab.agent.task_summary.split()) or "Agent"
                room = max(1, slot - len(str(pos)) - len(mark) - len(close) - 3)
                if self.app.TEMPLEOS and self.app.app_focus:  # the title scrolls right to left, as TempleOS's do
                    title = _marquee(title, min(room, len(title) + 10))
                elif self.app.TEMPLEOS and cell_len(title) <= room:  # (still while another window has the focus)
                    title = title.ljust(min(room, len(title) + 10))
                elif cell_len(title) > room:
                    title = title[:max(1, room - 1)] + "…"
                labels.append((f" {pos} {mark}{title}", close))
            here, first, last = tabs.index(active) if active in tabs else 0, 0, len(tabs)
            while last - first > 1 and sum(cell_len(a + b) + 2 for a, b in labels[first:last]) + 5 > width:
                first, last = (first + 1, last) if here - first >= last - 1 - here else (first, last - 1)
            asks = f"bold #000000 on {_pulse('#ffd75f', '#8a6d1f')}"
            if first:
                self._add(text, "‹", asks if any(tab.waiting for tab in tabs[:first]) else "#6f8fc0", "tab_switcher")
            for pos, tab in enumerate(tabs[first:last], first + 1):
                label, close = labels[pos - 1]
                style = (("bold #ffffff on #0000aa" if self.app.TEMPLEOS else "bold #000000 on #06989a")
                         if tab is active else asks if tab.waiting
                         else "#0000aa on #ffffff" if self.app.TEMPLEOS else "#e5e5e5 on #0b2f5e")
                self._add(text, label, style, f"select_tab({pos})")
                if close:
                    self._add(text, close, style, f"close_tab({pos})")
                text.append(" ", style)
                text.append(" ")
            if last < len(tabs):
                self._add(text, "›", asks if any(tab.waiting for tab in tabs[last:]) else "#6f8fc0", "tab_switcher")
            self._add(text, " + ", "bold #0000aa on #ffffff" if self.app.TEMPLEOS else "bold #ffff5f on #0b2f5e",
                      "new_tab")
            if width - text.cell_len > 17:
                text.append(" ^T new ^G go to", "#6f8fc0")
            return text

    def _fit(screen: ModalScreen, part: str, rest: int, most: int = 20) -> None:
        """A dialog's *part* that grows takes the rows that its *rest* leaves: all of the dialog stays in view.
        (Rows, not vh: Textual makes the box around a part capped in vh as high as if it had no cap.)"""
        grows = screen.query_one(part)
        grows.styles.max_height = max(3, min(most, screen.size.height * 9 // 10 - rest))
        if isinstance(grows, OptionList):  # (its size has changed: the highlighted option again)
            screen.call_after_refresh(grows.scroll_to_highlight)

    class TabSwitcher(ModalScreen):
        """Ctrl+G: the agent tabs as a list. 1-9 (or ↑↓ Enter, or a click) select,
        Tab / Ctrl+G the next tab, N a new one, X closes the highlighted one."""

        CSS = """
        TabSwitcher { align: left top; background: transparent; }
        #switcher-box { width: 72; max-width: 96%; height: auto; margin: 1 0 0 1; border: round #06989a;
                        background: #0b2f5e; padding: 0 1; }
        #switcher-box OptionList { height: auto; border: none; background: #0b2f5e;
                                   padding: 0; }
        """
        BINDINGS = [*(Binding(str(n), f"pick({n})", show=False) for n in range(1, 10)),
                    Binding("tab", "next", show=False), Binding("n", "finish('new')", show=False),
                    Binding("x,delete", "finish('close')", show=False),
                    Binding("escape,q", "dismiss(None)", show=False)]

        def __init__(self, tabs: list, current):
            super().__init__()
            self.tabs, self.current = list(tabs), current

        def compose(self) -> ComposeResult:
            options = []
            for pos, tab in enumerate(self.tabs, 1):
                state = ("waiting for approval" if tab.pending_approval is not None else "waiting for your answer"
                         if tab.pending_question is not None else "working" if tab.busy()
                         else "finished" if tab.unseen else "")
                row = Text(f"{pos:>2} ", "bold #ffff5f")
                row.append(" ".join(tab.agent.task_summary.split()) or "Agent", "bold #e5e5e5" if tab is self.current else "#e5e5e5")
                if state:
                    row.append(f"  {state}", "#ffd75f" if tab.waiting else _C_DIM)
                options.append(row)
            with Vertical(id="switcher-box"):
                yield OptionList(*options)
                yield Static(Text("1-9 / ↑↓ Enter select · ^G next · N new · X close · Esc", _C_DIM))

        def on_mount(self) -> None:
            self.query_one("#switcher-box").border_title = "Agent tabs"
            options = self.query_one(OptionList)
            options.highlighted = self.tabs.index(self.current) if self.current in self.tabs else 0
            options.focus()

        def on_resize(self) -> None:
            _fit(self, "#switcher-box OptionList", 4)

        def action_pick(self, pos: int) -> None:
            if pos <= len(self.tabs):
                self.dismiss(("select", pos))

        def action_next(self) -> None:
            pos = self.tabs.index(self.current) + 2 if self.current in self.tabs else 1
            self.dismiss(("select", (pos - 1) % len(self.tabs) + 1))

        def action_finish(self, kind: str) -> None:
            self.dismiss((kind, (self.query_one(OptionList).highlighted or 0) + 1))

        def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
            event.stop()
            self.dismiss(("select", event.option_index + 1))

    class ModelScreen(ModalScreen):
        """No --model: pick one of the models the server lists. Typing filters
        them, ↑↓ move, Enter or a click starts with the highlighted one, Esc quits."""

        CSS = """
        ModelScreen { align: center middle; background: #000000 50%; }
        #models { width: 72; max-width: 96%; height: auto; max-height: 90%; border: double #5fd7ff;
                  background: #0b2f5e; padding: 0 1; }
        #models OptionList { height: auto; border: none; background: #0b2f5e; padding: 0; }
        #models Input { margin: 1 0 0 0; }
        """
        BINDINGS = [Binding("up", "move(-1)", show=False), Binding("down", "move(1)", show=False),
                    Binding("escape", "dismiss(None)", show=False)]

        def __init__(self, models: list[str], where: str, preferred: str = ""):
            super().__init__()
            self.models, self.where, self.preferred = models, where, preferred
            self.shown: list[str] = []

        def compose(self) -> ComposeResult:
            with Vertical(id="models"):
                yield Input(placeholder="Type to filter…")
                yield OptionList()
                yield Static(Text(f"{len(self.models)} models at {self.where} · ↑↓ Enter start · Esc quits", _C_DIM))

        def on_mount(self) -> None:
            self.query_one("#models").border_title = "Choose a model"
            self._fill("")
            self.query_one(Input).focus()

        def on_resize(self) -> None:
            _fit(self, "#models OptionList", 7)

        def _fill(self, query: str) -> None:
            options = self.query_one(OptionList)
            self.shown = [m for m in self.models if query.lower() in m.lower()]
            options.clear_options()
            options.add_options(self.shown)
            if self.shown:
                options.highlighted = self.shown.index(self.preferred) if self.preferred in self.shown else 0

        def on_input_changed(self, event: Input.Changed) -> None:
            event.stop()
            self._fill(event.value)

        def on_input_submitted(self, event: Input.Submitted) -> None:
            event.stop()
            index = self.query_one(OptionList).highlighted
            if self.shown and index is not None:
                self.dismiss(self.shown[index])

        def action_move(self, delta: int) -> None:
            options = self.query_one(OptionList)
            if self.shown:
                options.highlighted = ((options.highlighted or 0) + delta) % len(self.shown)

        def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
            event.stop()
            self.dismiss(self.shown[event.option_index])

    class UndoScreen(ModalScreen):
        """/undo: the requests, the latest first, and what going back to before the highlighted one does to the files.
        Enter (or a click) puts them back and takes the conversation back too, F only the files, Esc leaves it.
        Enter is ignored for a moment after it opens (it may be the one that sent /undo, held down)."""

        CSS = """
        UndoScreen { align: center middle; background: #000000 50%; }
        #undo { width: 96; max-width: 96%; height: auto; border: double #ffd75f; background: #0b2f5e; padding: 0 1; }
        #undo OptionList { height: auto; border: none; background: #0b2f5e; padding: 0;
                           text-wrap: nowrap; text-overflow: ellipsis; }
        #undo-files { height: 8; margin: 1 0 0 0; }
        """
        BINDINGS = [Binding("f", "finish(False)", show=False), Binding("escape,q", "dismiss(None)", show=False)]

        def __init__(self, agent: TempleAgent):
            super().__init__()
            self.agent, self._opened = agent, 0.0
            self.rows = [i for i, cp in reversed(list(enumerate(agent.checkpoints))) if not cp["hidden"]]
            self._files: dict[int, list] = {}  # log entry -> agent.undo_files()

        def compose(self) -> ComposeResult:
            options = []
            for i in self.rows:
                cp = self.agent.checkpoints[i]
                options.append(Text(f"{_when(cp['time']):>12}  ", _C_DIM).append(
                    f"{_count(len(cp['files']), 'file') if cp['files'] else '-':>8}  ", "#87d7ff").append(
                    cp["prompt"], "#c8d0e0" if cp["undo"] else "bold #e5e5e5"))
            with Vertical(id="undo"):
                yield Static(Text("Go back to before:", style="bold #ffd75f"))
                yield OptionList(*options)
                yield Static(id="undo-files")

        def on_mount(self) -> None:
            self._opened = time.monotonic()
            self.query_one("#undo").border_title = "Undo"
            self.query_one(OptionList).focus()

        def on_resize(self) -> None:
            files = max(5, min(12, self.size.height // 3))
            self.query_one("#undo-files").styles.height = files
            _fit(self, "#undo OptionList", files + 4, 12)
            self.call_after_refresh(self._show)

        def on_option_list_option_highlighted(self, event: OptionList.OptionHighlighted) -> None:
            event.stop()
            self._show()

        def _choice(self) -> tuple[int, list, bool]:
            """(log entry, the files to put back, whether the conversation can go back) of the highlighted row."""
            index = self.rows[self.query_one(OptionList).highlighted or 0]
            if index not in self._files:
                self._files[index] = self.agent.undo_files(index)
            return index, self._files[index], self.agent.rewind_index(self.agent.checkpoints[index]) >= 0

        def _show(self) -> None:
            index, files, talk = self._choice()
            agent, body, lines = self.agent, self.query_one("#undo-files", Static), []
            for path, before, now, why, _ in sorted(files, key=lambda row: bool(row[3])):
                shown = os.path.relpath(path, agent.start_cwd) if path.startswith(agent.start_cwd + os.sep) else path
                how, color = (("stays", _C_DIM) if why else ("delete", _C_DEL) if before is None else
                              ("recreate", "#5fd787") if now is None else ("restore", "#ffd75f"))
                line = Text(f"{how:>12}  ", color).append(shown, "#e5e5e5")
                changed = not why and agent._stat(path) != agent.changes.get(path, {}).get("stat")
                lines.append(line.append(f"  {why}" if why else "  changed since, not by the agent" if changed else "",
                                         "#ffd75f" if changed else _C_DIM))
            since = agent.checkpoints[index:]
            unseen, jobs = sum(cp["unseen"] for cp in since), sum(
                n > since[0]["jobs"] and job[0].poll() is None for n, job in agent.job_history.items())
            note = " ".join(filter(None, (
                jobs and f"{_count(jobs, 'background job')} started since still run{'s' * (jobs == 1)}.",
                unseen and f"What {_count(unseen, 'command')} changed could not be followed (background jobs, very "
                           f"large folders): it stays.")))
            can = any(not row[3] for row in files)
            keys = ("Enter files and conversation · F only the files" if can and talk else
                    "Enter the files" + ("" if since[0]["undo"] else " (the context was compacted since: the "
                                         "conversation stays)") if can else
                    "Enter the conversation (no file to put back)" if talk else "Nothing to put back here") + " · Esc"
            width = max(20, body.size.width)
            foot = [_flow([Text(f" {word}", color) for word in text.split()], width)
                    for text, color in [(note, "#ffd75f")] * bool(note) + [(keys, _C_DIM)]]
            room = max(1, body.size.height - sum(text.plain.count("\n") + 1 for text in foot))
            if len(lines) > room:
                lines[room - 1:] = [Text(f"{'':>12}  and {len(lines) - room + 1} more", _C_DIM)]
            lines = [_crop(line, width) for line in lines or [Text(" No file has changed since.", _C_DIM)]]
            body.update(Text("\n").join([*lines, *[Text()] * (room - len(lines)), *foot]))

        def action_finish(self, conversation: bool) -> None:
            index, files, talk = self._choice()
            conversation = conversation and talk
            if time.monotonic() - self._opened >= 0.4 and (conversation or any(not row[3] for row in files)):
                self.dismiss((index, conversation))

        def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
            event.stop()
            self.action_finish(True)

    class SessionsScreen(ModalScreen):
        """/sessions: the directory's conversations, the open tabs' first, then the latest first. Enter (or a click)
        resumes one, F forks it (a copy goes on), X twice deletes one that was put away; Tab leads to the filter."""

        CSS = """
        SessionsScreen { align: center middle; background: #000000 50%; }
        #sessions { width: 96; max-width: 96%; height: auto; border: double #5fd7ff; background: #0b2f5e;
                    padding: 0 1; }
        #sessions OptionList { height: auto; border: none; background: #0b2f5e; padding: 0;
                               text-wrap: nowrap; text-overflow: ellipsis; }
        """
        BINDINGS = [Binding("up", "move(-1)", show=False), Binding("down", "move(1)", show=False),
                    Binding("f", "finish(True)", show=False), Binding("x,delete", "delete", show=False),
                    Binding("escape,q", "dismiss(None)", show=False)]
        KEYS = "↑↓ Enter resume · F fork (a copy goes on) · X delete · Tab filter · Esc"

        def __init__(self, rows: list[dict[str, Any]]):
            super().__init__()
            self.rows, self.shown, self._armed = rows, [], (None, 0.0)

        def compose(self) -> ComposeResult:
            with Vertical(id="sessions"):
                yield OptionList()
                yield Input(placeholder="Tab: filter by title")
                yield Static(id="sessions-keys")

        def on_mount(self) -> None:
            self.query_one("#sessions").border_title = "Conversations"
            self._fill()
            self.query_one(OptionList).focus()

        def on_resize(self) -> None:
            _fit(self, "#sessions OptionList", 7)

        def _fill(self, at: int = 0) -> None:
            options, query = self.query_one(OptionList), self.query_one(Input).value.lower()
            self.shown = [row for row in self.rows if query in row["title"].lower()]
            options.clear_options()
            for row in self.shown:
                tab = row.get("tab")
                options.add_option(Text(f"{f'tab {tab}' if tab else _when(row['when']):>12}  ",
                                        "#ffff5f" if tab else _C_DIM).append(
                    f"{_count(row['messages'], 'message'):>13}  ", "#87d7ff").append(row["title"], "#e5e5e5"))
            if self.shown:
                options.highlighted = min(at, len(self.shown) - 1)
            self._say(self.KEYS)

        def _say(self, text: str, color: str = _C_DIM) -> None:
            self.query_one("#sessions-keys", Static).update(Text(text, color))

        def _row(self) -> dict[str, Any] | None:
            at = self.query_one(OptionList).highlighted
            return self.shown[at] if self.shown and at is not None else None

        def action_move(self, delta: int) -> None:
            if self.shown:
                options = self.query_one(OptionList)
                options.highlighted = ((options.highlighted or 0) + delta) % len(self.shown)

        def action_finish(self, fork: bool = False) -> None:
            if self._row():
                self.dismiss((self._row(), fork))

        def action_delete(self) -> None:
            row, now = self._row(), time.monotonic()
            if not row:
                return
            if not row["archived"]:
                self._say("Only a conversation that was put away can be deleted (close the tab first: /closetab).",
                          "#ffd75f")
            elif self._armed[0] is not row or now - self._armed[1] > 3:
                self._armed = (row, now)
                self._say("X again deletes this conversation for good.", "#ffd75f")
            else:
                with contextlib.suppress(OSError):
                    os.unlink(row["path"])
                self.rows.remove(row)
                self._fill(self.shown.index(row))

        def on_input_changed(self, event: Input.Changed) -> None:
            event.stop()
            self._fill()

        def on_input_submitted(self, event: Input.Submitted) -> None:
            event.stop()
            self.action_finish()

        def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
            event.stop()
            self.action_finish()

    class ApprovalScreen(ModalScreen):
        """Run this command? Yes / No / Always, or reject with a suggestion.
        Keys are ignored for a moment after it opens, so typing that was meant
        for the prompt cannot approve a command by accident."""

        CSS = """
        ApprovalScreen { align: center middle; background: #000000 50%; }
        #approval { width: 96; max-width: 96%; height: auto; max-height: 90%; border: double #ffd75f;
                    background: #0b2f5e; padding: 0 1; }
        #approval-said { margin: 1 0 0 0; max-height: 2; }
        #approval-cmd { height: auto; margin: 1 0; background: #000000; }
        #approval-buttons { height: auto; align: center middle; }
        #approval-buttons Button { margin: 0 1; min-width: 16; }
        #approval-suggest { margin: 1 0 0 0; }
        """
        BINDINGS = [Binding("y", "decide('yes')", show=False), Binding("n", "decide('no')", show=False),
                    Binding("a", "decide('always')", show=False),
                    Binding("escape,ctrl+c", "decide('no')", show=False),
                    *(Binding(key, f"scroll_command({rows})", show=False)
                      for key, rows in (("up", -1), ("down", 1), ("pageup", -10), ("pagedown", 10)))]

        def __init__(self, command: str, said: str = "", agent: str = ""):
            super().__init__()
            self.command, self.agent = command, agent  # agent: the swarm agent asking
            self.tool = (command.split(None, 1) or [""])[0]  # a file tool's or present_plan (calls start with it)
            said = " ".join(said.replace("`", "").replace("**", "").split())  # what the agent said with the call
            self.said = said if len(said) <= 180 else said[:179] + "…"
            self._opened = 0.0
            self._retired = False

        def retire(self) -> None:
            """Close without an answer (the run ended, or another tab was selected):
            now if on top, else once the dialogs above it close (dismiss() pops
            whatever screen is on top)."""
            self._retired = True
            if self.app.screen is self:
                self.dismiss(None)

        def on_screen_resume(self) -> None:
            if self._retired and self.app.screen is self:  # a late resume must not pop another screen
                self.dismiss(None)

        def compose(self) -> ComposeResult:
            with Vertical(id="approval"):
                file_tool, plan = self.tool in TempleAgent.FILE_TOOLS, self.tool == TempleAgent.PLAN_TOOL
                mcp = self.tool.startswith("mcp__")
                yield Static(Text(f"{self.agent or 'The agent'} " + ("proposes this plan:" if plan else "wants to "
                                  + ("use a file tool:" if file_tool else "use an MCP server's tool:" if mcp else
                                     "run this command:")), style="bold #ffd75f"))
                if self.said and not plan:
                    yield Static(Text(self.said, style="italic #c8d0e0"), id="approval-said")
                with VerticalScroll(id="approval-cmd"):
                    yield Static(Syntax(self.command.partition("\n\n")[2] if plan else self.command,
                                        "markdown" if plan else "diff" if file_tool else "yaml" if mcp else "bash",
                                        theme="ansi_dark",
                                        word_wrap=True, background_color="#000000"))
                with Horizontal(id="approval-buttons"):
                    yield Button("Implement it (y)" if plan else "Yes (y)", id="yes", variant="success")
                    yield Button("No (n)", id="no", variant="error")
                    yield Button("And auto-approve (a)" if plan else "Always (a)", id="always", variant="warning")
                yield Input(placeholder="…or type " + ("what to change in the plan" if plan else
                                                       "a suggestion for the agent") + " and press Enter",
                            id="approval-suggest")

        def on_mount(self) -> None:
            self._opened = time.monotonic()
            self.query_one("#approval").border_title = {"read_file": "Approve reading a file",
                                                        "edit_file": "Approve a file edit",
                                                        "write_file": "Approve writing a file",
                                                        TempleAgent.PLAN_TOOL: "Approve the plan"}.get(
                self.tool, "Approve an MCP tool" if self.tool.startswith("mcp__") else "Approve command")
            self.query_one("#yes").focus()

        def on_resize(self) -> None:
            _fit(self, "#approval-cmd", 12 + 3 * any(said.display for said in self.query("#approval-said")),
                 30 if self.tool == TempleAgent.PLAN_TOOL else 16)
            box, command = self.query_one("#approval"), self.query_one("#approval-cmd")
            self.call_after_refresh(lambda: setattr(box, "border_subtitle",
                                                    "↑↓ PgUp PgDn scroll" if command.max_scroll_y else ""))

        def action_scroll_command(self, rows: int) -> None:
            self.query_one("#approval-cmd").scroll_relative(y=rows, animate=False)

        def action_decide(self, verdict: str) -> None:
            if verdict != "no" and time.monotonic() - self._opened < 0.4:
                return
            self.dismiss(None if self._retired else (verdict, ""))

        def on_button_pressed(self, event: Button.Pressed) -> None:
            event.stop()
            self.action_decide(event.button.id)

        def on_input_submitted(self, event: Input.Submitted) -> None:
            event.stop()
            if event.value.strip():
                self.dismiss(None if self._retired else ("suggest", event.value.strip()))

    class QuitScreen(ModalScreen):
        """Quit Temple Agent? y, Enter or the quit key again quits; n or Esc stays.
        y and Enter are ignored for a moment after it opens (typing meant for the prompt)."""

        CSS = """
        QuitScreen { align: center middle; background: #000000 50%; }
        #quit { width: 64; max-width: 96%; height: auto; border: double #ffd75f; background: #0b2f5e; padding: 1 2 0 2; }
        #quit-buttons { height: auto; align: center middle; margin: 1 0 0 0; }
        #quit-buttons Button { margin: 0 1; min-width: 14; }
        """
        BINDINGS = [Binding("y", "answer(True)", show=False), Binding("n,escape", "answer(False)", show=False),
                    Binding("ctrl+c", "app.quit", show=False)]

        def __init__(self, running: int):
            super().__init__()
            self.running = running
            self._opened = 0.0

        def compose(self) -> ComposeResult:
            with Vertical(id="quit"):
                text = Text().append("Quit Temple Agent?\n", "bold #ffd75f")
                if self.running:
                    text.append(f"{_count(self.running, 'agent')} still running will be stopped. ",
                                "#ff8787")
                text.append("The sessions are saved: the tabs reopen on the next start.", "#c8d0e0")
                yield Static(text)
                with Horizontal(id="quit-buttons"):
                    yield Button("Quit (y)", id="quit-yes", variant="error")
                    yield Button("Stay (n)", id="quit-no", variant="primary")

        def on_mount(self) -> None:
            self._opened = time.monotonic()
            self.query_one("#quit").border_title = "Quit"
            self.query_one("#quit-yes").focus()

        def action_answer(self, yes: bool) -> None:
            if not yes or time.monotonic() - self._opened >= 0.4:
                self.dismiss(yes)

        def on_button_pressed(self, event: Button.Pressed) -> None:
            event.stop()
            self.action_answer(event.button.id == "quit-yes")

    class ReverseSearchScreen(ModalScreen):
        """Incremental reverse search over the prompt history (Ctrl+R)."""

        CSS = """
        ReverseSearchScreen { align: center top; background: transparent; }
        #search { width: 96; max-width: 96%; height: auto; background: #0b2f5e; border: round #06989a;
                  padding: 0 1; margin-top: 3; }
        #search-status { color: #e5e5e5; margin-top: 1; }
        """
        BINDINGS = [Binding("ctrl+r", "next_match", show=False), Binding("escape,ctrl+g", "cancel", show=False)]

        def __init__(self, items: list[str]):
            super().__init__()
            self._items = items
            self._matches: list[str] = []
            self._pos = 0

        def compose(self) -> ComposeResult:
            with Vertical(id="search"):
                yield Input(placeholder="Search prompt history", id="search-input")
                yield Static("", id="search-status", markup=False)

        def on_mount(self) -> None:
            self.query_one("#search").border_title = "reverse-i-search"
            self.query_one("#search-input").focus()
            self._update()

        def on_resize(self) -> None:
            _fit(self, "#search-status", 9)

        def on_input_changed(self, event: Input.Changed) -> None:
            query = event.value.lower()
            seen, self._matches = set(), []
            for item in reversed(self._items):  # newest first, without duplicates
                if query and query in item.lower() and item not in seen:
                    seen.add(item)
                    self._matches.append(item)
            self._pos = 0
            self._update()

        def _update(self) -> None:
            found = self._matches
            self.query_one("#search-status", Static).update(
                found[self._pos] if found else "No match." if self.query_one("#search-input", Input).value
                else "Type to search.")
            self.query_one("#search").border_subtitle = (
                f"{self._pos + 1}/{len(found)} · Ctrl+R older · Enter accept · " if found else "") + "Esc cancel"

        def action_next_match(self) -> None:
            if self._matches:
                self._pos = (self._pos + 1) % len(self._matches)
                self._update()

        def on_input_submitted(self, event: Input.Submitted) -> None:
            event.stop()
            self.dismiss(self._matches[self._pos] if self._matches else None)

        def action_cancel(self) -> None:
            self.dismiss(None)

    _HELP = (
        ("Prompt", "Enter sends · Ctrl+J or Shift+Enter adds a line · ↑/↓ browse history at the first/last line · "
                   "Ctrl+R searches history · Tab completes /commands and @names · Esc twice empties it (Ctrl+Z "
                   "undoes) · typing while the agent works steers it"),
        ("Mouse", "drag selects text (copied automatically) · double-click selects a word, triple-click a line · "
                  "right-click copies the selection, or pastes · middle-click pastes · the wheel scrolls · "
                  "drag the bar between the panels to resize them, double-click it to even them · "
                  "Ctrl+click opens a URL or file path · a click on a ▸/▾ line folds or unfolds it "
                  "(command output and session summaries fold when they end, thinking once it has scrolled "
                  "out of view; the agent panel's tool calls are folded from the start, their output inside) · "
                  "a click on the task list in the agent panel's bottom border shows the whole list"),
        ("Find", "Ctrl+F searches the agent log, or the Tools pane or a diff when it has the focus · Enter or ↑ goes to "
                 "the previous match, ↓ the next · Esc closes"),
        ("Clipboard", "Ctrl+C copies the selection · Ctrl+V pastes in the prompt · F4 copies the selection or the "
                      "last answer · F5 pastes · copies reach the desktop clipboard directly on X11/Xwayland, "
                      "through OSC 52 in terminals that support it, and wl-copy or pbcopy when present"),
        ("Agent", "F2 toggles auto-approve · F9 or Ctrl+C stops the agent · F8 twice clears the conversation"),
        ("Tabs", "every tab is an independent agent with its own conversation, session file, Status, Shell and Tools "
                 "(the sandbox is shared) · Ctrl+T or the + opens a tab · Ctrl+G picks one: 1-9 or ↑↓ Enter, "
                 "Ctrl+G again the next tab, X closes · a click on the tab strip selects · "
                 "the × of the current tab or /closetab closes it (twice if it has a "
                 "conversation; /sessions keeps it) · ◆ waits for approval, ● finished while away · saved tabs "
                 "reopen on the next start"),
        ("Undo", "/undo (or undo… in Status) lists your requests and shows what going back to before one does to each "
                 "file that the agent changed since · Enter puts the files back and takes the conversation back too, "
                 "with the request in the prompt again; F only the files · an undo can be undone · binary files, "
                 "symbolic links and commits stay"),
        ("Conversations", "/sessions lists this directory's: Enter resumes one, F forks it (a copy goes on), X twice "
                          "deletes it, Tab filters · /clear, a closed tab and /undo put theirs there (the "
                          f"{_ARCHIVE_KEEP} latest are kept) · /fork goes on with a copy of the current one in a new "
                          "tab"),
        ("Panes", "F3 cycles the right panel: Status → Shell → Tools → Help (a tab with news is marked) · F6 or Tab "
                  "moves to the next pane · F7 zooms the focused pane (Esc restores) · in the Shell every key "
                  "goes to the shell: leave it with F6 or the mouse"),
        ("Status", "Changes: the files the agent changed (with its file tools or with commands), as a folder tree: "
                   "a click on a folder folds it, a click on a file unrolls "
                   "its diff under it (a second click or Esc rolls it up) · Jobs: the running command and the "
                   "background jobs, with their latest output (stop ends a job) · Context: what the prompt holds, "
                   "and the last reply; a click lists every message · a click on a section title folds it"),
        ("Quit", "F10 · Ctrl+Q · /quit: quits at once while no agent runs, otherwise asks first (y, Enter or the "
                 "same key again quits; n or Esc stays) · Ctrl+C while idle always asks"),
        ("Questions", "/ask (or --ask) lets the agent ask you questions; a question waits for your answer: type "
                      "it in the prompt and press Enter (an empty answer or /ask off lets it decide by itself) · "
                      "off by default, so runs can go unattended"),
        ("Plan mode", "/plan (or --plan) toggles it; /plan TASK starts one: the agent only reads and searches, then "
                      "shows its plan for approval, asked even with auto-approve (y: it implements it, a: and "
                      "turns on auto-approve, or type what to change)"),
        ("Images", "read_file shows the agent images (PNG, JPEG, GIF, WebP); image paths in a prompt (typed, or a "
                   "file dropped on the terminal) are attached to it · for vision models: without one they are dropped"),
        ("Subagents", "the agent may hand side tasks (a search, a research) to subagents with a fresh context; "
                      f"they work in the background, several in parallel, for at most {_SUBAGENT_MAX_STEPS} steps "
                      "each, while the agent goes on or waits for their reports (your messages reach it meanwhile) "
                      "· the Subagents tab (it opens when they start) shows them as a tree by the turn that started "
                      "them, with their state, step and current command; a click on one "
                      "(or ↑ ↓) shows its work below: its task, replies, commands with their output, and report "
                      "· while it works, the text box under it writes to it, as in a chat: click there, or press Enter "
                      "or just type in the tab; Esc goes back to the prompt; its answers show above · in the prompt, "
                      "@NAME text writes to one (a few names, or @all); /stop NAME, /pause NAME and /resume NAME, or "
                      "all, act on it (the buttons under the tree do the same, and /stop, /pause and /resume in its "
                      "text box); the agent can do all this too · /subagents off (or --subagents off) turns them off "
                      "· --agents-api-base and --agents-model (or /settings) run them, and swarm agents, on a second "
                      "endpoint, cheaper or faster"),
        ("Skills", "folders with a SKILL.md in .agents/skills or .claude/skills (the project's, then ~/) are listed "
                   "to the agent, which reads one when a task matches · /skills lists them · /<skill> [text] asks "
                   "for one"),
        ("MCP", "servers (programs or URLs) that give the agent more tools, named in ~/.aic/mcp.json, in this "
                "directory's .mcp.json (it asks before it starts those) or with --mcp-config FILE · a tool that its "
                "server marks as read-only runs without asking, the others ask · /mcp lists the servers, /mcp NAME "
                "its tools, /mcp restart NAME starts it again"),
        ("Settings", "/settings (/config) sets the endpoint, API key and model, those of subagents and swarm agents "
                     "(empty: the same), the context length, step limit, reply cap, reasoning effort, temperature, "
                     "top-p, top-k, min-p, penalties and seed of every tab until you quit (an empty sampling field: "
                     "the server's default) · the command line sets them with --api-base, --api-key, --model, "
                     "--agents-api-base..., --max-prompt-len, --max-steps, --max-tokens, --reasoning-effort, "
                     "--temperature, --top-p... at startup"),
        ("Commands", "/help  /aa (/autoapprove)  /ask [on|off]  /plan [on|off|task]  /subagents [on|off]  /skills  "
                     "/mcp [name]  /settings  /undo  /clear (/new)  /sessions  /fork  /session  /reload  /copy  "
                     "/todo  /stop [name]  /pause [name]  /resume [name] (/unpause)  /quit (/exit)  "
                     "·  /loop [file] runs a ralph loop over a prompt file (default PROMPT.md)  "
                     "·  /swarm [N] task: a team of up to N agents (default 5) works on task; what you type meanwhile "
                     "goes on its chat, @NAME text only to that agent and the orchestrator; the text box of the "
                     "Swarm tab writes to the agent selected there, or to all  "
                     "·  /newtab  /closetab  /tab N  "
                     "·  /approve  /reject  /suggest <text> answer a pending approval"),
    )

    class SettingsScreen(ModalScreen):
        """/settings: the endpoint, key and model, the subagents' (empty: the same), the context and
        step limits, the sampling settings, reply cap and reasoning effort. Tab or ↑↓ move, Enter
        saves, Esc cancels; an empty sampling field leaves that setting to the server."""

        CSS = """
        SettingsScreen { align: center middle; background: #000000 50%; }
        #settings { width: 72; max-width: 96%; height: auto; max-height: 100%; border: double #5fd7ff;
                    background: #0b2f5e; padding: 0 2; }  /* all of it shows on 24 rows */
        #settings Horizontal { height: 1; }
        #settings .label { width: 22; color: #87d7ff; }
        #settings Input { width: 1fr; height: 1; border: none; padding: 0 1; background: #123f78; }
        #settings Input:focus { background: #1d5a9e; }
        #settings-error { color: #ff8787; margin: 1 0 0 0; }
        """
        BINDINGS = [Binding("escape", "dismiss(None)", show=False),
                    Binding("up", "app.focus_previous", show=False), Binding("down", "app.focus_next", show=False)]
        # key -> label, placeholder; then the sampling settings (empty: the server's default)
        FIELDS = {"api_base": ("Endpoint", "http://localhost:8080/v1"), "api_key": ("API key", "none for local servers"),
                  "model": ("Model", "the model's name"), "agents_api_base": ("Subagents' endpoint", "the same"),
                  "agents_api_key": ("Subagents' API key", "none, or the same for the same endpoint"),
                  "agents_model": ("Subagents' model", "the same"), "max_prompt_len": ("Context length", "tokens"),
                  "max_steps": ("Max steps", "steps per request"), "max_tokens": ("Max tokens", "max tokens per reply"),
                  "reasoning_effort": ("Reasoning effort", "none")}
        REQUIRED, POSITIVE = ("api_base", "api_key", "model"), ("max_prompt_len", "max_steps", "max_tokens")

        def __init__(self, values: dict[str, Any]):
            super().__init__()
            self.values = values

        def compose(self) -> ComposeResult:
            with VerticalScroll(id="settings"):
                for key, (label, hint) in {**self.FIELDS, **{k: (k.replace("_", " ").capitalize(), "server default")
                                                            for k in _SAMPLING}}.items():
                    with Horizontal():
                        yield Static(label, classes="label")
                        yield Input(_setting_text(self.values.get(key)), id=f"set-{key}", placeholder=hint,
                                    password=key.endswith("api_key"))
                yield Static(id="settings-error")

        def on_mount(self) -> None:
            box = self.query_one("#settings")
            box.border_title, box.border_subtitle = "Settings", "Tab ↑↓ move · Enter saves for every tab · Esc cancels"
            self.query_one(Input).focus()

        def on_input_submitted(self, event: Input.Submitted) -> None:
            event.stop()
            values = {}
            for key in (*self.FIELDS, *_SAMPLING):
                field = self.query_one(f"#set-{key}", Input)
                raw = field.value.strip()
                try:
                    if key in self.POSITIVE:
                        values[key] = int(raw)
                        if values[key] <= 0:
                            raise ValueError
                    elif key in _SAMPLING:
                        values[key] = _sampling_value(_SAMPLING[key], raw)
                    else:
                        values[key] = (raw.rstrip("/") if key.endswith("api_base") else raw) or None
                        if (not raw and key in self.REQUIRED or key.endswith("api_base") and raw and not raw.lower(
                                ).startswith(("http://", "https://")) or key == "agents_model" and not raw
                                and values["agents_api_base"] not in (None, values["api_base"])):
                            raise ValueError
                except ValueError:
                    self.query_one("#settings-error", Static).update(
                        f"{self.FIELDS.get(key, (key.replace('_', ' ').capitalize(),))[0]}: "
                        + ("an http:// or https:// URL" if key.endswith("api_base")
                           else "required" if key in self.REQUIRED or key == "agents_model"
                           else "a positive whole number" if key in self.POSITIVE else
                           f"{'a whole number' if _SAMPLING[key] is int else 'a number'}, "
                           f"or empty for the server default"))
                    field.focus()
                    return
            self.dismiss(values)

    def _help_table(rows) -> Table:
        """(name, text) rows as two columns, the names highlighted (/help and the Help tab)."""
        table = Table.grid(padding=(0, 2))
        table.add_column(style="bold #87d7ff", no_wrap=True)
        table.add_column(style="#e5e5e5")
        for name, text in rows:
            table.add_row(name, Text(text))  # (as markup, "[on|off]" would vanish)
        return table

    class HelpScreen(ModalScreen):
        CSS = """
        HelpScreen { align: center middle; background: #000000 50%; }
        #help { width: 100; max-width: 96%; height: auto; max-height: 90%; border: double #5fd7ff;
                background: #0b2f5e; padding: 1 2; }
        """
        BINDINGS = [Binding("escape,q,enter", "dismiss", show=False)]

        def __init__(self, tab: AgentTab | None, args):
            super().__init__()
            self.tab, self.args = tab, args

        def _session(self) -> list[tuple[str, str]]:
            """What the current tab runs with (/settings changes the sampling and the replies)."""
            agent, on = self.tab.agent, lambda flag: "on" if flag else "off"  # noqa: E731
            sampling = " · ".join(f"{k.replace('_', ' ')} {_setting_text(v)}"
                                  + (" (rejected by the endpoint)" if k in agent._sampling_rejected else "")
                                  for k, v in agent.sampling.items() if v is not None)
            effort, used = agent.reasoning_effort or "none", agent._known_effort(agent.reasoning_effort)
            return [
                ("Endpoint", agent.base_url), ("Model", agent.model),
                *([("Subagents", "{1} · {0} (swarm agents too)".format(*agent.agents_endpoint()))]
                  if agent.agents_apart else []),
                ("Sampling", (sampling + " · " if sampling else "") + "the rest: the server's defaults"),
                ("Replies", f"up to {agent.max_tokens} tokens · reasoning effort {effort}"
                            + (" (rejected by the endpoint)" if agent._effort_rejected else
                               f" (the endpoint takes {used} instead)" if used != agent.reasoning_effort else "")),
                ("Context", f"{agent.max_prompt_len} tokens · {agent.compress_algorithm} compression "
                            + (f"at {agent._prompt_budget()}" if agent.compress_algorithm == "eocc"
                               else f"to {agent.compress_target:g} of it") + (" · fast mode" if agent.fast else "")),
                ("Commands", f"auto-approve {on(self.tab.auto_approve)} · ask before reads "
                             f"{on(not agent.auto_approve_reads)} · questions {on(agent.ask_user)} · plan mode "
                             f"{on(agent.plan_mode)} · subagents {on(agent.subagents)} · timeout "
                             f"{agent.command_timeout}s · {agent.max_output_bytes} output bytes · "
                             f"{agent.max_steps} steps"),
                ("Sandbox", self._sandbox()),
                *([("MCP servers", " · ".join(map(str, agent.mcp.servers)))] if agent.mcp else []),
                ("Session", self.tab.session_file or "not saved"),
            ]

        def _sandbox(self) -> str:
            """The Landlock limits (--sandbox-read/-write/-allow-ports/-disable-network)."""
            a = self.args
            if not a.sandbox_enabled:
                return "off"
            write, read, ports = (getattr(a, f"sandbox_{k}", None) for k in ("write", "read", "ports"))
            return (f"Landlock on · writes {', '.join(write if write is not None else [a.sandbox_write_dir, '/tmp'])}"
                    f" and /dev · reads " + ("anywhere" if read is None else
                                              f"{', '.join(read)}, the write paths and system files")
                    + " · commands' network: " + ("all" if ports is None else "no TCP connections" if not ports
                                                  else f"TCP port{'s' * (len(ports) > 1)} "
                                                       f"{', '.join(map(str, ports))} only"))

        def compose(self) -> ComposeResult:
            # (No tab yet while the model is being chosen.)
            session = [("This session (/settings changes it)", self._session())] if self.tab else []
            with VerticalScroll(id="help"):
                for heading, rows in (*session, ("Keys, mouse and commands", _HELP)):
                    yield Static(Text(heading, style=f"bold {_C_ANSWER}"))
                    yield Static(_help_table(rows))
                    yield Static("")

        def on_mount(self) -> None:
            box = self.query_one("#help")
            box.border_title, box.border_subtitle = f"Temple Agent {__version__}", "↑↓ PgUp PgDn scroll · Esc closes"

    _REPO_URL = "https://github.com/ortegaalfredo/temple-agent"
    _TUTORIAL = (
        "Type a task in the prompt and press Enter: the agent plans it, runs commands and edits files "
        "until it is done, and says so.",
        "Each command asks first: y runs it, n rejects it, or type a suggestion to steer the agent "
        "instead. F2 (or /aa) turns auto-approve on; read-only commands never ask.",
        "While the agent works, type in the prompt to steer it: your message reaches it at its next "
        "step. F9 (or Ctrl+C) stops it; the next task goes on from the same conversation.",
        "The right panel: Status lists the files the agent changed (a click shows the diff), its jobs and "
        "what the context holds · Shell is a terminal of your own · Tools has every command's full "
        "output · Help is this page. F3 cycles them.",
        "/undo puts the files back as they were before one of your requests, and the conversation with them.",
        "The conversation is saved in this directory and comes back on the next start; /clear (or F8 twice) "
        "starts a new one, and /sessions lists the old ones. Ctrl+T opens another agent in a tab of its own.",
        "Unattended: temple-agent --nogui \"task\" runs it on the terminal (--json for JSON events), and --loop "
        "PROMPT.md repeats a prompt file until the model is done (a ralph loop).",
    )

    class HelpPane(VerticalScroll):
        """The right panel's Help tab: version, home page, a short tutorial,
        the keys and commands, and the command-line options."""

        ALLOW_MAXIMIZE = True  # (F7)

        def compose(self) -> ComposeResult:
            head = _C_ANSWER
            yield Static(Text("Temple Agent ", style="bold #ffff5f").append(__version__, "bold #ffffff"))
            yield Static(Text(_REPO_URL, "underline #87d7ff").append("  (a click opens it)", _C_DIM), classes="url")
            yield Static("")
            steps = Table.grid(padding=(0, 1))
            steps.add_column(style="bold #ffd75f", no_wrap=True)
            steps.add_column(style="#e5e5e5")
            for number, step in enumerate(_TUTORIAL, 1):
                steps.add_row(f"{number}.", step)
            yield Static(Text("Getting started", style=f"bold {head}"))
            yield Static(steps)
            for heading, rows in (("Keys, mouse and commands", _HELP), ("Command-line options", self._options())):
                yield Static(Text(f"\n{heading}", style=f"bold {head}"))
                yield Static(_help_table(rows))

        def on_click(self, event: events.Click) -> None:
            if event.widget is not None and event.widget.has_class("url"):
                self.app.open_link(_REPO_URL)

        on_paste, on_key = OutputLog.on_paste, OutputLog.on_key  # typing here goes to the prompt

        @staticmethod
        def _options() -> list[tuple[str, str]]:
            return [(", ".join(action.option_strings), (action.help or "").replace("%%", "%"))
                    for action in build_parser()._actions
                    if action.option_strings and action.help != argparse.SUPPRESS]

    class SwarmPane(VerticalScroll):
        """The right panel's Swarm tab, once its agent tab ran a swarm: the team (each agent's state, step and
        latest action; those at work first), buttons for the one selected with a click (on the first row: for all),
        the team's chat, and a text box to write to the selected one, or to all."""

        ALLOW_MAXIMIZE = True
        BINDINGS = [Binding("enter", "message", show=False)]

        def __init__(self, tab: AgentTab, **kwargs):
            super().__init__(**kwargs)
            self.tab, self._next, self._shown, self.selected = tab, 0.0, None, ""  # ("": the whole team)
            self.box, self._end = ChatBox(), 0  # (where the chat's end was)

        def compose(self) -> ComposeResult:
            yield _Rows(classes="team")  # (it stays while the chat scrolls, as the box does)
            yield Static(classes="body")
            yield self.box

        on_paste, on_key = OutputLog.on_paste, OutputLog.on_key  # typing here goes to the box

        def on_resize(self) -> None:
            self.update(force=True)  # (the chat's end stays in sight)

        def pick(self, name: str) -> None:
            self.selected = name
            self.update(force=True)

        def action_message(self) -> None:
            if self.box.at_work:
                self.box.focus()

        def update(self, force: bool = False) -> None:
            now = time.monotonic()
            if not self.is_mounted or (not force and now < self._next):
                return
            self._next, swarm, team = now + 0.5, self.tab.agent.swarm, self.query_one(".team", _Rows)
            if swarm is None:
                team.update(Text(" Starting the swarm…", _C_DIM))
                return
            members, at_work = list(swarm.members.values()), self.tab.agent.team()
            working = sum(m["state"] == "running" for m in members[1:])
            rows, team.spans = [Text(" Team", "bold #ffff5f")], [(0, 0, None, lambda: self.pick(""))]
            rows[0].append(f" · {working} of {len(members) - 1} working · "
                           + _fmt_secs((swarm.ended or now) - swarm.started), "#87d7ff")
            if self.tab.agent.agents_apart:
                rows[0].append(f" · on {self.tab.agent.agents_endpoint()[1]}", _C_DIM)
            if self.selected not in at_work and not self.box.in_use:
                self.selected = ""
            if at_work and not self.selected:
                rows[0].stylize("on #1f5fa8", 1)
            for m in sorted(members, key=lambda m: m["state"] != "running"):
                name, running, held = m["name"], m["state"] == "running", m["agent"].paused
                mark, color = (("⏸" if held else "●", "#ffd75f") if running
                               else ("✓", _C_OK) if m["state"] == "complete" else ("✗", _C_FAIL))
                line = Text(f" {mark} ", color).append(name, "bold #e5e5e5").append(
                    f" · step {m['agent'].step_count}" + (" · paused" * held if running else f" · {m['state']}")
                    + f" · {m['action'] or _one_line(m['role'])}", _C_DIM)
                if at_work and name == self.selected:
                    line.stylize("on #1f5fa8", 1)
                team.spans.append((len(rows), 0, None, lambda name=name: self.pick(name)))
                rows.append(line)
            agent = at_work.get(self.selected)
            if reached := bool(agent or at_work and not self.selected):
                buttons, spans = _order_buttons(self.app, agent, len(rows))
                rows.append(buttons)
                team.spans += spans
            self.box.aim(self.selected, self.selected, reached)
            team.update(_crop(Text("\n").join(rows), max(1, team.size.width or self.size.width)))
            end, self._end = self._end, self.max_scroll_y
            if end != self._end and self.scroll_y >= end - 1:  # (the box took rows from the chat: its end still shows)
                self.scroll_end(animate=False, immediate=True)
            with contextlib.suppress(OSError):  # the chat: drawn again only when it changes
                shown = (swarm, os.path.getsize(swarm.channel))
                if shown == self._shown and not force:
                    return
                self._shown = shown
            text = Text()
            text.append(" Chat", "bold #ffff5f").append(
                f" · {os.path.relpath(swarm.channel, self.tab.agent.start_cwd)}\n", "#87d7ff")
            for line in swarm.transcript()[-400:]:
                name, sep, rest = line.partition(": ")
                if sep and not line.startswith(" "):
                    text.append(f" {name}", "bold #87d7ff").append(f": {rest}\n", "#e5e5e5")
                else:
                    text.append(f" {line}\n", "#e5e5e5")
            at_end = self.scroll_y >= self.max_scroll_y - 1
            self.query_one(".body", Static).update(text)
            if at_end:  # following the chat
                self.call_after_refresh(self.scroll_end, animate=False)

    class SubagentPane(Vertical, can_focus=True):
        """The right panel's Subagents tab, once its agent tab started subagents: a tree of them by the turn
        that started them (a click on a turn folds it; finished ones fold by themselves), each with its state,
        step and current command, and under it the work of the selected one (a click or ↑ ↓ selects another):
        its task, replies, commands (a click unfolds the output) and report. While that one works, buttons to
        pause and stop it, and a text box to write to it (Enter goes there)."""

        BINDINGS = [Binding("up", "move(-1)", show=False), Binding("down", "move(1)", show=False),
                    Binding("enter", "message", show=False)]

        def __init__(self, tab: AgentTab, **kwargs):
            super().__init__(**kwargs)
            self.tab, self.box = tab, ChatBox()
            self.reset()

        def reset(self) -> None:
            self.selected: dict | None = None  # the subagent whose work the log shows
            self.picked = False  # by the user (until a new turn's subagents start): else the turn's first
            self.toggled: set[int] = set()  # turns folded or unfolded by a click
            self._newest, self._next, self._row, self._fold, self._said, self._unread = 0, 0.0, 0, False, "", 0
            if self.is_mounted:
                self.query_one(".work", OutputLog).clear()
                self.box.clear()
                self.box.drafts.clear()

        def compose(self) -> ComposeResult:
            yield _Rows(classes="head")
            with VerticalScroll(classes="tree") as tree:
                tree.can_focus = False  # (a click on a row focuses the pane: ↑ ↓ then select)
                yield _Rows(classes="rows")
            yield _Rows(classes="orders")
            yield OutputLog(classes="work")
            yield self.box

        on_paste, on_key = OutputLog.on_paste, OutputLog.on_key  # typing here goes to the box

        def _shut(self, batch: int) -> bool:
            """Whether a turn is folded: by itself once all its subagents ended (but the latest), or by a click."""
            done = all(s["state"] != "running" for s in self.tab.subs.values() if s["batch"] == batch)
            return (done and batch != self._newest) != (batch in self.toggled)

        def _state(self, s: dict, spin: str) -> tuple[str, str, str]:
            """A subagent's mark, its color and what it is doing (or how it ended)."""
            took = _fmt_secs((s["ended"] or time.monotonic()) - s["started"])
            if s["state"] == "running":
                asking = self.tab.pending_approval is not None and self.tab.pending_agent == s["name"]
                agent = self.tab.agent.team().get(s["name"])
                if agent and agent.paused and not asking:
                    return "⏸", "#ffd75f", f"step {s['steps']} · {took} · " + (
                        "paused" if s["doing"] == "paused" else f"pausing after this step · {s['doing']}")
                return ("◆" if asking else spin, "#ffd75f", f"step {s['steps']} · {took} · "
                        + ("waiting for your approval" if asking else s["doing"]))
            return ("✓" if s["state"] == "complete" else "✗", _RUN_ENDS.get(s["state"], ("", _C_FAIL))[1],
                    f"{s['state']} · {_count(s['steps'], 'step')} · {took}")

        def update(self, force: bool = False) -> None:
            """Redraw the head and the tree (at most twice a second unless forced) while the pane is on screen."""
            now = time.monotonic()
            if not self.is_mounted or (not force and now < self._next):
                return
            self._next, subs = now + 0.5, list(self.tab.subs.values())
            if not subs:
                return
            if subs[-1]["batch"] != self._newest:  # a turn's subagents started: the first one's work shows
                self._newest, self.picked = subs[-1]["batch"], False
            first, kept = next(s for s in subs if s["batch"] == self._newest), self.picked or self.box.in_use
            if not (kept and any(s is self.selected for s in subs)) and self.selected is not first:
                self.select(first)
            running, started = self.tab.subagents_running()
            head, width = Text(" Subagents", "bold #ffff5f"), max(20, self.size.width)
            head.append(f" · {running} of {started} running · {_fmt_secs(now - first['started'])}" if running
                        else f" · {len(subs)} in this conversation · none running", "#87d7ff")
            if self.tab.agent.agents_apart:
                head.append(f" · on {self.tab.agent.agents_endpoint()[1]}", _C_DIM)
            self.query_one(".head", _Rows).update(_crop(head, width))
            turns: dict[int, list[dict]] = {}
            for s in subs:
                turns.setdefault(s["batch"], []).append(s)
            rows, spin = [], _SPINNER[int(now * 10) % len(_SPINNER)]
            for batch, group in turns.items():
                live = sum(s["state"] == "running" for s in group)
                failed = sum(s["state"] not in ("running", "complete") for s in group)
                shut = self._shut(batch)
                line = Text(f" {'▸' if shut else '▾'} ", "#87d7ff").append(
                    f"{group[0]['clock']} · {_count(len(group), 'subagent')}", "bold #87d7ff")
                rows.append((line.append(f" · {live} running" if live else f" · {failed} not complete" if failed
                                         else " · all complete", _C_DIM), lambda b=batch: self.toggle(b)))
                for i, s in enumerate([] if shut else group):
                    mark, color, doing = self._state(s, spin)
                    line = Text(f"   {'└' if i == len(group) - 1 else '├'}─ ", "#4f74b3").append(f"{mark} ", color)
                    line.append(s["name"], "bold #e5e5e5").append(f" · {doing}" + " · read-only" * bool(s["read_only"]),
                                                                  _C_DIM)  # (what changes first: room is short)
                    if s is self.selected:
                        self._row = len(rows)
                        line.stylize("on #1f5fa8", 6)
                    rows.append((line, lambda s=s: self.pick(s)))
            body = self.query_one(".rows", _Rows)
            body.spans = [(row, 0, None, callback) for row, (_, callback) in enumerate(rows)]
            body.update(_crop(Text("\n").join(line for line, _ in rows), max(1, body.size.width or width)))
            agent, orders = self._at_work(), self.query_one(".orders", _Rows)
            orders.display = agent is not None
            if agent:
                buttons, orders.spans = _order_buttons(self.app, agent)
                orders.update(_crop(buttons, width))
            self.box.aim(self.selected["number"], self.selected["name"], agent is not None)

        def _at_work(self) -> TempleAgent | None:
            """The selected subagent, while it works."""
            s = self.selected
            return self.tab.agent.team().get(s["name"]) if s and s["state"] == "running" else None

        def action_message(self) -> None:
            if self.box.at_work:
                self.box.focus()

        def toggle(self, batch: int) -> None:
            self.toggled ^= {batch}
            self.update(force=True)

        def pick(self, s: dict) -> None:
            self.picked = True
            self.select(s)
            self.update(force=True)

        def action_move(self, delta: int) -> None:
            """↑ ↓: the previous or next subagent (its turn unfolds)."""
            subs = list(self.tab.subs.values())
            if not subs:
                return
            i = next((k for k, s in enumerate(subs) if s is self.selected), len(subs) - 1)
            s = subs[max(0, min(len(subs) - 1, i + delta))]
            if self._shut(s["batch"]):
                self.toggled ^= {s["batch"]}
            self.pick(s)
            tree = self.query_one(".tree", VerticalScroll)
            top, height = int(tree.scroll_y), max(1, tree.size.height)
            if not top <= self._row < top + height:
                tree.scroll_to(y=self._row if self._row < top else self._row - height + 1, animate=False)

        def select(self, s: dict) -> None:
            """Show *s*'s work in the log: all it did so far, then what it does."""
            self.selected, self._fold, self._said, self._unread = s, False, "", 0
            log = self.query_one(".work", OutputLog)
            log.border_title = s["name"]
            log.clear()
            with log.bulk():
                for event, p in s["events"]:
                    self._write(event, p)

        def feed(self, s: dict, event: str, p: dict) -> None:
            if s is self.selected and self.is_mounted:
                self._write(event, p)

        def _write(self, event: str, p: dict) -> None:
            """One event of the selected subagent in the log, as the agent log shows the agent's."""
            log, text = self.query_one(".work", OutputLog), str(p.get("text") or "").strip()
            if event == "TOLD":  # by the user (a command's fold goes on after it)
                def told() -> None:
                    self.tab.write_suggestion(text, p["clock"], "You", log)
                    log.write_line(p["note"], _C_DIM)
                self._unread += 1
                log.write_outside_fold(told)
                return
            if self._fold and event != "CMD_COMPLETE":  # (a command that never completed: its fold ends)
                log.end_fold()
                self._fold = False
            if event == "START":
                log.write_rule("Task" + " · read-only" * bool(p.get("read_only")), _C_DIM)
                log.write_line(text, _C_USER)
            elif event == "CMD_EXEC":
                log.begin_fold(TempleAgent.command_label(p.get("function_name"), p.get("command", "")), _C_CMD,
                               folded=True, clip=_CMD_ROWS)
                self._fold = True
            elif event == "CMD_COMPLETE":
                code, output = p.get("exit_code"), (p.get("output") or "").rstrip("\n")
                lines = output.count("\n") + 1 if output else 0
                if self._fold:
                    if output:
                        log.write_line("\n".join(output.split("\n")[:_CMD_FOLD_LINES]), "#d0d0d0")
                    log.end_fold()
                    self._fold = False
                log.write_line(f"  {'✓' if code == 0 else '✗'} exit {code} · {_fmt_secs(p.get('duration') or 0.0)}"
                               f" · {_count(lines, 'line')}", _C_OK if code == 0 else _C_FAIL)
            elif event == "LOG" and p.get("from") == "the user":  # (shown when it was sent)
                self._unread -= 1
                log.write_line(_swarm_line(p)[0], _C_DIM)
            elif event == "MESSAGE":  # its answer: the reply that follows
                log.write_rule(p["agent"], _C_SUGGEST)
            elif event in ("LOG", "ERROR") and text and not p.get("markdown"):
                log.write_line(text, "bold #ff5f5f" if event == "ERROR" else _LOG_STYLES.get(p.get("style"), "#c8d0e0"))
            elif event == "END":
                if self._unread > 0:
                    log.write_line("↳ it ended before it read your message: its report says so", "#ffd75f")
                outcome, style = _RUN_ENDS.get(p.get("status"), ("ended", _C_DIM))
                log.write_rule(f"{outcome} · {_count(p.get('steps'), 'step')} · {_fmt_secs(p.get('duration') or 0.0)}", style)
            said = text.replace(TempleAgent.COMPLETION_MARKER, "").strip()
            if said and (event == "LLM_MESSAGE" or p.get("markdown")  # a reply, its summary; the report if not yet
                         or event == "END" and said != self._said):
                self._said = said
                if self.tab.markdown:
                    writer = MarkdownWriter(log)
                    writer.feed(self._said)
                    writer.finish()
                else:
                    log.write_line(self._said, _C_ANSWER)

    class AgentTab:
        """One agent of the TUI: its TempleAgent (own session file, lock, queue
        and thread), its panes (agent log, console, shell) and run state. Its
        events render into its own panes whether or not it is on screen. A saved
        tab reopened at the start has no panes until it is first shown: see build."""

        _next_uid = 0

        def __init__(self, app: CommanderApp, session_file: str, instance_number: int, session_msg: str):
            AgentTab._next_uid += 1
            self.uid = AgentTab._next_uid  # stable widget ids; the position in the tab bar can change
            self.app, a = app, app.args
            self.session_file, self.instance_number, self.session_msg = session_file, instance_number, session_msg
            self.event_queue: queue.Queue = queue.Queue()
            self.sink = TUISink(self.event_queue, threading.Event())
            self.sink.auto_approve = a.auto_approve
            self.agent = agent_from_args(a, self.sink, persist_history=True, session_file=session_file,
                                         instance_number=instance_number)
            self.sink.stop_event = self.agent.stop_event
            self.agent_log = OutputLog(id=f"agent-log-{self.uid}", classes="agent-log")
            self.console_log = OutputLog(id=f"console-log-{self.uid}", max_lines=5000)
            self.shell = ShellWidget(id=f"shell-widget-{self.uid}")
            self.status = StatusPane(self, id=f"status-pane-{self.uid}")
            self.help = HelpPane(id=f"help-pane-{self.uid}")
            self.swarm_pane = SwarmPane(self, id=f"swarm-pane-{self.uid}")
            self.swarm_used = False  # a swarm ran in this tab: its Swarm pane is listed
            self.subagent_pane = SubagentPane(self, id=f"subagent-pane-{self.uid}")
            self.subs: dict[int, dict] = {}  # the subagents its agent started, by number (the Subagents pane)
            for widget in self.widgets:
                widget.display = False
            self.built = False  # its panes are mounted, with the conversation in them
            self.pane = "status"  # what the right panel shows for this tab: one of _PANES
            self.tools_unseen = False  # tool output arrived while the Tools tab was hidden
            self.reopen_at = 0.0  # when its saved session says the tab was last on screen
            self.changes_seen = 0  # changed files already seen on the Status tab
            self.cmd_tail = ""  # the running command's latest output (the Status tab's Jobs)
            self.thread: threading.Thread | None = None
            self._idle_callbacks: list = []
            self.phase, self._phase_since = "idle", time.monotonic()
            self.resume_phase = "thinking"  # the phase an approval for a swarm agent or a subagent interrupted
            self.step, self.max_steps = 0, a.max_steps
            self.total_tokens, self.tok_rate = 0, 0.0
            self.retry_text = self.current_command = ""
            self._run_started = self._cmd_started = time.monotonic()
            self.pending_approval: str | None = None  # a command waiting for the user's verdict
            self.pending_agent = ""  # the swarm agent that asks for it ("": this tab's agent)
            self.pending_request: list | None = None  # its question, for the sink's answer
            self.pending_question: str | None = None  # an ask_user question waiting for the user's answer
            self.queued_suggestions: list[str] = []  # shown when typed, not read by the agent yet
            self.draft = ""  # the prompt text while another tab is on screen
            self.unseen = False  # a run ended while another tab was on screen
            self.closing = False
            self._agent_stream: str | None = None  # "think" / "text" while the agent pane streams
            self._md: MarkdownWriter | None = None  # renders the reply streaming in (unless --no-markdown)
            self._console_stream = False
            self._cmd_fold, self._cmd_lines = False, 0  # a tool call's fold open in the agent log, its output lines
            self._marker_hold = ""
            self._stream_chunks, self._stream_t0 = 0, 0.0

        @property
        def widgets(self) -> tuple:
            return (self.agent_log, self.console_log, self.shell, self.status, self.help, self.swarm_pane,
                    self.subagent_pane)

        @property
        def right_pane(self) -> Widget:
            return {"status": self.status, "shell": self.shell, "help": self.help, "swarm": self.swarm_pane,
                    "subagents": self.subagent_pane}.get(self.pane, self.console_log)

        def panes(self) -> tuple:
            """The right panel's tabs for this agent tab: Swarm once it ran a swarm, Subagents once its agent
            started some."""
            return _PANES[:4] + ("swarm",) * self.swarm_used + ("subagents",) * bool(self.subs)

        def unseen_changes(self) -> int:
            return max(0, len(self.agent.changes) - self.changes_seen)

        def owns_focus(self, focused: Widget | None) -> str | None:
            """"agent" or "right" when *focused* is in this tab's agent log or right panel."""
            if focused is None:
                return None
            if focused is self.agent_log:
                return "agent"
            return "right" if any(w in self.widgets for w in focused.ancestors_with_self) else None

        @property
        def auto_approve(self) -> bool:
            return self.sink.auto_approve

        @property
        def waiting(self) -> bool:
            """Waiting for the user: an approval or an answer."""
            return self.pending_approval is not None or self.pending_question is not None

        def answer_question(self, text: str) -> None:
            self.pending_question = None
            self.sink.answer(text)
            self.agent_log.write_line(f"  ↳ answered: {text}" if text else "  ↳ no answer: the agent decides",
                                      _C_USER if text else "#ffd75f")
            self.set_phase("thinking")

        @auto_approve.setter
        def auto_approve(self, value: bool) -> None:
            self.sink.auto_approve = self.agent.auto_approve = value

        def mark(self) -> str:
            """The tab bar's status glyph."""
            if self.waiting:
                return "◆ "
            if self.busy() and self.agent.paused:
                return "⏸ "
            if self.busy():
                return _SPINNER[int(time.monotonic() * 10) % len(_SPINNER)] + " "
            return "● " if self.unseen else ""

        def load(self, data: dict | None = None) -> None:
            """Take up the saved session (*data*: its file, already read), without drawing it."""
            try:
                restored = self.agent.restore_session(data) if data else self.agent.load_session(notify=False)
            except Exception as exc:
                restored = False
                self.sink.emit("ERROR", {"text": f"[SESSION] Could not restore the session: {exc}"})
            if restored:
                self.reopen_at = self.agent.selected_at  # the latest is the tab on screen at the last exit
                self.pane = self.agent.pane if self.agent.pane in _PANES[:4] else self.pane

        def build(self) -> None:
            """Mount the panes and write the greeting and the conversation into them. Put off until the tab is
            first shown (or runs a loop): dozens of saved tabs would hold up the start for seconds."""
            if self.built:
                return
            self.built = True
            self.app.query_one("#agent-stack").mount(self.agent_log)
            self.app.query_one("#switcher").mount(*self.widgets[1:])
            a, log = self.args, self.agent_log
            log.write_line(f"Temple Agent {__version__} · model {a.model} · {a.api_base}", _C_DIM)
            if self.agent.agents_apart:
                base, model, _ = self.agent.agents_endpoint()
                log.write_line(f"Subagents, swarm · model {model} · {base}", _C_DIM)
            log.write_line(a.sandbox_msg, _C_OK if a.sandbox_enabled else _C_FAIL)
            log.write_line(self.session_msg, _C_OK if self.session_file and "WARNING" not in self.session_msg
                           else "#ffd75f")
            self.render_history()
            log.write_line("Commands run automatically (auto-approve is ON; F2 toggles)." if self.auto_approve
                           else f"{self.asks} (F2 or /aa turns on auto-approve).",
                           "#ffd75f" if self.auto_approve else _C_DIM)
            log.write_line("Type a task below and press Enter · F1 shows keys, mouse and commands.", _C_DIM)

        @property
        def args(self):
            return self.app.args

        @property
        def asks(self) -> str:
            return ("Every command asks for approval" if self.args.confirm_reads
                    else "Commands ask for approval, except those that only read")

        def render_history(self) -> None:
            """Replay a restored conversation into both panes, with its counters and title."""
            with self.agent_log.bulk(), self.console_log.bulk():  # (one update at the end: fast)
                log, console, agent = self.agent_log, self.console_log, self.agent
                self.step, self.total_tokens = agent.step_count, agent.usage_totals.get("billable_tokens", 0)
                results = {m.get("tool_call_id"): _content_text(m.get("content")).strip()
                           for m in agent.conversation_history if m.get("role") == "tool"}
                for msg in self.agent.conversation_history:
                    role, text = msg.get("role"), _content_text(msg.get("content")).strip()
                    if role == "user" and text.startswith(_IMAGES_NOTE):
                        log.write_line(f"  ▣ {text}", _C_DIM)
                    elif role == "user" and text.startswith("[UNDO]"):
                        log.write_line(text, _C_DIM)
                    elif role == "user" and text.startswith("[Subagent "):  # its report
                        head, _, report = text.partition("\n")  # (its "you" is the agent)
                        head = head.strip("[]").replace(" by you", " by the agent").replace(" by the user", " by you")
                        log.begin_fold(head, "#ffd75f")
                        log.write_line(report, "#c8d0e0")
                        log.end_fold()
                    elif role == "user" and text.startswith(_RECAP):
                        log.begin_fold("The context was compacted here: the agent's recap of its work", "#ffd75f")
                        log.write_line(text.partition("\n\n")[2], "#c8d0e0")
                        log.end_fold()
                    elif (role == "user" and text and not _is_continuation(msg) and text != _CONTINUE_PROMPT
                          and not text.startswith(("[PLAN MODE", "[Subagents at work]", "[CONTEXT COMPACTED]"))):
                        prefix = next((x for x in _SUGGESTION_PREFIXES if text.startswith(x)), None)
                        if prefix:
                            self.write_suggestion(text[len(prefix):])
                        else:
                            log.write_rule("You", _C_DIM)
                            log.write_line(text, _C_USER)
                    elif role == "assistant":
                        text = text.replace(TempleAgent.COMPLETION_MARKER, "").rstrip()
                        for line in (text, TempleAgent.finish_summary(msg)):
                            if line:
                                self.write_answer(line)
                        for tc in msg.get("tool_calls") or []:
                            name, result = (tc.get("function") or {}).get("name"), results.get(tc.get("id"))
                            if name == "todo":  # the folded list, as when it ran
                                todos = TempleAgent.normalize_todos((_call_args(tc) or {}).get("items"))
                                if todos:
                                    self.write_todos(todos)
                                continue
                            command, match = _tool_command(tc), _RESULT_RE.match(result or "")
                            label = TempleAgent.command_label(name, command) if command else "tool result"
                            output = match.group(2) if match else result or ""
                            ok = match is not None and match.group(1) == "0"
                            if command:
                                self._begin_command(label)
                                self._command_output(output)
                                self._end_command()
                                if match:
                                    lines = len(output.splitlines())
                                    log.write_line(f"  {'✓' if ok else '✗'} exit {match.group(1)} · "
                                                   f"{_count(lines, 'line')}", _C_OK if ok else _C_FAIL)
                            if result is not None:
                                _fold_command(console, label)
                                console.write_line(output[:4000] + ("\n… (truncated)" if len(output) > 4000 else ""),
                                                   "#d0d0d0")
                                console.end_fold()
                                if match:
                                    console.write_line(f"{'✓' if ok else '✗'} exit {match.group(1)}",
                                                       f"bold {_C_OK if ok else _C_FAIL}")
                if agent.conversation_history:
                    log.write_rule("restored session", _C_DIM)
                self.show_todos(agent.todos)
                self.set_title(agent.task_summary)

        def redraw(self) -> None:
            """The panes from the conversation as it is now (reloaded, taken back, or another one)."""
            self.agent_log.clear()
            self.console_log.clear()
            self.render_history()
            self.status.close_diff()
            self.status.update(force=True)

        def put_back(self, text: str) -> None:
            """*text* goes back into this tab's prompt, before what has been typed there."""
            shown = self is self.app.tab
            typed = self.app.prompt.text if shown else self.draft
            text = f"{text}\n{typed}".strip("\n") if typed.strip() else text
            if shown:
                self.app.prompt.set_text(text)
            else:
                self.draft = text

        def set_title(self, summary: str) -> None:
            self.agent_log.border_title = f"Agent · {escape_markup(summary)}" if summary else "Agent"

        def show_todos(self, todos: list) -> None:
            """The task list's progress and current item, in the agent panel's bottom border."""
            done = sum(t["status"] == "done" for t in todos)
            current = next((t["text"] for t in todos if t["status"] == "in_progress"),
                           next((t["text"] for t in todos if t["status"] == "pending"), ""))
            current = current if len(current) <= 60 else current[:59] + "…"
            self.agent_log.border_subtitle = (escape_markup(f"☑ {done}/{len(todos)} ▴ · "
                                                            + (f"▸ {current}" if current else "all done"))
                                              if todos else "")
            if self.app.tab is self:
                self.app.sync_todo_panel(todos)

        def write_todos(self, todos: list, fold: bool = True) -> None:
            """The list in the agent log; folded, it is one line (▸ todo · 2/5 done) a click unfolds."""
            log = self.agent_log
            title = f"todo · {sum(t['status'] == 'done' for t in todos)}/{len(todos)} done"
            log.begin_fold(title, _C_CMD) if fold else log.write_line(title, _C_CMD)
            for t in todos:
                log.write_line(f"  {TempleAgent._TODO_MARKS[t['status']]} {t['text']}",
                               {"done": _C_DIM, "in_progress": f"bold {_C_ANSWER}"}.get(t["status"], "#c8d0e0"))
            if fold:
                log.end_fold()

        # Agent lifecycle --------------------------------------------------------

        def busy(self) -> bool:
            return self.thread is not None and self.thread.is_alive()

        def when_idle(self, callback) -> None:
            if self.busy():
                self._idle_callbacks.append(callback)
            else:
                callback()

        def start(self, prompt: str, loop_file: str = "", swarm: int = 0) -> None:
            """Run the agent on *prompt* (a --loop over *loop_file*; with *swarm*, a swarm of that size)."""
            if swarm:
                self.swarm_used = True
                if self is self.app.tab:
                    self.app.show_pane("swarm", focus=False)
            self.agent.stop_event.clear()
            self.agent.pause(False)
            self.agent.persist_history = True
            self.step = 0
            self._run_started = time.monotonic()
            self.set_phase("thinking")
            self.thread = threading.Thread(target=self._main, args=(prompt, loop_file, swarm), daemon=True,
                                           name=f"aic-agent-{self.uid}")
            self.thread.start()

        def start_loop(self, path: str) -> None:
            if self.busy():
                self.agent_log.write_line("Stop the agent (F9) before starting a loop.", _C_FAIL)
            elif not os.path.isfile(path):
                self.agent_log.write_line(f"Prompt file not found: {path}", _C_FAIL)
            else:
                self.start("", loop_file=os.path.abspath(path))

        def _main(self, prompt: str, loop_file: str = "", swarm: int = 0) -> None:
            try:
                if loop_file:
                    self.agent.run_loop(loop_file, self.args.max_iterations)
                elif swarm:
                    self.agent.run_swarm(prompt, swarm, getattr(self.args, "swarm_timeout", 14400))
                else:
                    self.agent.run(prompt)
            except BaseException as exc:  # never let the thread die silently
                self.sink.emit("ERROR", {"text": f"[AGENT CRASHED] {exc!r}"})
                if self.args.debug:
                    self.sink.emit("ERROR", {"text": traceback.format_exc()})
                self.sink.emit("SHUTDOWN", {"reason": "crashed", "steps": self.step})

        def stop(self) -> None:
            if self.busy():
                self.agent.request_stop()
                self.set_phase("stopping")

        def tick(self) -> None:
            if not self.built:  # (its events wait for its panes)
                return
            self._drain_events()
            if self.pane == "status" and self is self.app.tab:
                self.status.update()
            elif self.pane == "swarm" and self is self.app.tab:
                self.swarm_pane.update()
            elif self.pane == "subagents" and self is self.app.tab:
                self.subagent_pane.update()
            if self.thread is not None and not self.thread.is_alive():
                self._drain_events()
                self._on_finished()

        def _on_finished(self) -> None:
            self.thread = None
            self._end_streams()
            self.pending_approval = self.pending_question = None
            self.app._approval_closed(self)
            self.set_phase("idle")
            unread = self.agent.take_suggestions()  # steering messages typed after the agent's last step
            for text in unread:  # (read ones are still to be marked: their events may come after this)
                with contextlib.suppress(ValueError):
                    self.queued_suggestions.remove(text)
            if unread and not self.closing and not self._idle_callbacks:  # a clear or close discards them
                self.agent_log.write_line("↳ the agent finished before reading your message; "
                                          "it is back in the prompt.", "#ffd75f")
                self.put_back("\n".join(unread))
            callbacks, self._idle_callbacks = self._idle_callbacks, []
            for callback in callbacks:
                callback()

        def set_phase(self, phase: str) -> None:
            if phase != self.phase:
                self.phase, self._phase_since = phase, time.monotonic()

        # Events from the agent ---------------------------------------------------

        def _drain_events(self) -> None:
            batch = []
            with contextlib.suppress(queue.Empty):
                for _ in range(5000):
                    batch.append(self.event_queue.get_nowait())
            merged: list[dict] = []
            for event in batch:  # coalesce consecutive stream chunks
                kind, payload = event["kind"], event["payload"]
                if kind in ("LLM_STREAM", "THINKING_STREAM"):  # ~1 token per chunk: live tok/s
                    if not self._stream_chunks:
                        self._stream_t0 = time.monotonic()
                    self._stream_chunks += 1
                if (merged and merged[-1]["kind"] == kind and set(payload) <= {"text", "command"}
                        and kind in ("LLM_STREAM", "THINKING_STREAM", "CMD_OUTPUT", "CONSOLE_STREAM")):
                    merged[-1] = {"kind": kind, "payload": {**merged[-1]["payload"],
                                                            "text": merged[-1]["payload"]["text"] + payload["text"]}}
                else:
                    merged.append(event)
            for event in merged:
                try:
                    self._dispatch(event["kind"], event["payload"])
                except Exception as exc:  # a rendering bug must not kill the UI
                    self.agent_log.write_line(f"[UI ERROR] {exc!r}", _C_FAIL)

        def _dispatch(self, kind: str, p: dict) -> None:
            text = p.get("text", "")
            if kind in ("LLM_STREAM", "THINKING_STREAM"):
                self._agent_write(text, "think" if kind == "THINKING_STREAM" else "text")
            elif kind == "CMD_OUTPUT":
                self.console_log.write(text, "#d0d0d0")
                self._command_output(text)
                self.cmd_tail = (self.cmd_tail + text)[-4096:]
                self.tools_unseen = self.pane != "tools"
            elif kind == "SWARM":
                if p.get("subagent"):
                    self.subagent_event(p)
                line, sub = _swarm_line(p), p.get("subagent")
                if (line and not (sub and p.get("event") == "CMD_EXEC")  # (a subagent's: in its pane)
                        and not (p.get("event") == "MESSAGE" and p.get("agent") == "user")):  # (shown when typed)
                    self._end_streams()
                    self._end_command()  # (a subagent's task: one row, a click shows the rest)
                    self.agent_log.write_line(line[0], _LOG_STYLES.get(line[1], "#c8d0e0"),
                                              clip=0 if not sub else 1 if p.get("event") == "START" else _CMD_ROWS)
            elif kind == "CHANGES":
                if self.pane == "status" and self is self.app.tab:  # seen as it happens
                    self.changes_seen = len(self.agent.changes)
                self.status.update(force=True)
            elif kind == "WITHDRAWN":  # the subagent or swarm agent that asked was stopped
                if p.get("request") is self.pending_request:
                    self.pending_approval = None
                    self.app._approval_closed(self)
                    if self.phase == "approval":
                        self.set_phase(self.resume_phase)
            elif kind == "CONSOLE_STREAM":
                if p.get("label"):
                    self.console_log.begin_fold(p["label"].strip("[]").title(), "#ffd75f", rule=True)
                self._console_stream = True
                self.console_log.write(text, "#ffd75f")
            elif kind == "STATUS_UPDATE":
                self.step, self.max_steps = p.get("step", self.step), p.get("max_steps", self.max_steps)
                phase = p.get("phase")
                self.retry_text = p.get("retry", "") if phase == "api_retry" else ""
                self.set_phase({"llm_call": "thinking", "api_retry": "retry"}.get(phase, phase or "thinking"))
            elif kind == "TOKEN_USAGE":
                if not p.get("estimate"):
                    self.total_tokens += (max(0, (p.get("input_tokens") or 0) - (p.get("cached_tokens") or 0))
                                          + (p.get("output_tokens") or 0))
                    if p.get("tokens_per_sec"):
                        self.tok_rate = float(p["tokens_per_sec"])
                else:
                    self._stream_chunks = 0
            elif kind == "TASK_TITLE":
                self.set_title(p.get("summary", ""))
            elif kind in ("SYSTEM", "LLM_MESSAGE"):
                pass  # the startup lines / the stream already showed this
            else:
                self._end_streams()
                if kind != "APPROVAL_REQUEST":  # (what follows a tool call is not hidden in its fold)
                    self._end_command()
                self._dispatch_line(kind, p, text)

        def subagent_event(self, p: dict) -> None:
            """A subagent's event: its entry in the Subagents pane (which a turn's first subagent opens, unless
            the Shell is on screen there) and, kept for that pane, its work."""
            number, event = p["subagent"], p.get("event")
            if event == "START":
                last = next(reversed(self.subs), 0)
                new_turn = not last or self.subs[last]["batch"] != p.get("batch")
                self.subs[number] = {"number": number, "name": p.get("agent", "?"), "read_only": p.get("read_only"),
                                     "steps": 0, "batch": p.get("batch"), "state": "running", "doing": "starting",
                                     "started": time.monotonic(), "ended": None, "clock": _clock(), "events": []}
                if last > number:  # (their threads start in any order: listed by number)
                    self.subs = dict(sorted(self.subs.items()))
                while len(self.subs) > 100:  # (the oldest are forgotten)
                    del self.subs[next(iter(self.subs))]
                if new_turn and self.pane != "shell":
                    if self is self.app.tab:
                        self.app.show_pane("subagents", focus=False)
                    else:
                        self.pane = self.agent.pane = "subagents"
            s = self.subs.get(number)
            if s is None or event == "RESULT":  # (its report comes with END)
                return
            if event == "STATUS_UPDATE":
                s["steps"] = p.get("step", s["steps"])
                s["doing"] = {"llm_call": "thinking", "paused": "paused"}.get(p.get("phase"), s["doing"])
                return
            if event == "CMD_EXEC":
                s["doing"] = " ".join(TempleAgent.command_label(p.get("function_name"), p.get("command", "")).split())
            elif event == "CMD_COMPLETE":
                s["doing"] = "thinking"
            elif event == "END":
                s.update(state=p.get("status") or "ended", steps=p.get("steps", s["steps"]), ended=time.monotonic())
            s["events"].append((event, p))
            self.subagent_pane.feed(s, event, p)

        def subagents_running(self) -> tuple[int, int]:
            """(running, started) of the subagents started since the first one still running (none: of the
            latest turn that started some)."""
            subs = list(self.subs.values())
            first = next((s["batch"] for s in subs if s["state"] == "running"), subs[-1]["batch"] if subs else 0)
            group = [s for s in subs if s["batch"] >= first]
            return sum(s["state"] == "running" for s in group), len(group)

        def forget_subagents(self) -> None:
            """/clear: the Subagents pane goes with the conversation."""
            self.subs.clear()
            self.subagent_pane.reset()
            if self.pane == "subagents":
                if self is self.app.tab:
                    self.app.show_pane("status", focus=False)
                else:
                    self.pane = self.agent.pane = "status"

        def _dispatch_line(self, kind: str, p: dict, text: str) -> None:
            log, console = self.agent_log, self.console_log
            if kind == "LOG":
                if p.get("suggestion") in self.queued_suggestions:  # shown when it was typed
                    self.queued_suggestions.remove(p["suggestion"])
                    log.write_line(f"↳ the agent read your suggestion · {_clock()}", _C_DIM)
                elif p.get("suggestion"):
                    self.write_suggestion(p["suggestion"], _clock())
                elif p.get("markdown"):
                    self.write_answer(text)
                else:
                    log.write_line(text, _LOG_STYLES.get(p.get("style", ""), "#c8d0e0"))
            elif kind == "ERROR":
                log.write_line(text, "bold #ff5f5f")
            elif kind == "USER_REQUEST":
                log.write_rule(f"You · {_clock()}", _C_DIM)
                log.write_line(text, _C_USER)
            elif kind == "TODO":
                self.show_todos(p.get("items") or [])
                if p.get("items"):
                    self.write_todos(p["items"])
            elif kind == "CMD_EXEC":
                self.current_command, self._cmd_started = p.get("command", ""), time.monotonic()
                label = TempleAgent.command_label(p.get("function_name"), self.current_command)
                self._begin_command(label)
                _fold_command(console, label)
                self.cmd_tail = ""
                self.tools_unseen = self.pane != "tools"
                self.set_phase("running")
            elif kind == "QUESTION":
                self.set_phase("question")
                self.pending_question = text
                log.write_rule(f"Question · {_clock()}", "#ffd75f")
                log.write_line(text, "bold #ffd75f")
                log.write_line("  type your answer in the prompt and press Enter", _C_DIM)
                self.app._question_asked(self)
            elif kind == "APPROVAL_REQUEST":
                if self.phase != "approval":
                    self.resume_phase = self.phase  # (after a subagent's: the agent may be busy meanwhile)
                self.set_phase("approval")
                self.pending_approval, self.pending_agent = p.get("command", ""), p.get("agent", "")
                self.pending_request = p.get("request")
                self.app._approval_requested(self)
            elif kind == "CMD_COMPLETE":
                code, output = p.get("exit_code"), p.get("output") or ""
                ok = code == 0
                lines = output.count("\n") + bool(output and not output.endswith("\n"))
                summary = (f"{'✓' if ok else '✗'} exit {code} · {_fmt_secs(p.get('duration') or 0.0)}"
                           f" · {_count(lines, 'line')} · {_clock()}")
                console.end_fold()
                console.write_line(summary, f"bold {_C_OK if ok else _C_FAIL}")
                log.write_line(f"  {summary}", _C_OK if ok else _C_FAIL)
                self.set_phase("thinking")
            elif kind == "SHUTDOWN":
                outcome, style = _RUN_ENDS.get(p.get("status"), ("ended", _C_DIM))
                log.write_rule(f"{outcome} · {_count(p.get('steps', self.step), 'step')} · "
                               f"{_fmt_secs(time.monotonic() - self._run_started)} · {_clock()}", style)
                self.unseen = self is not self.app.tab

        def write_suggestion(self, text: str, when: str = "", title: str = "You · suggestion",
                             log: OutputLog | None = None) -> None:
            """A suggestion for the agent: a rule over the text, indented, so it
            stands out from the agent's output when scrolling back."""
            log = log or self.agent_log
            log.write_rule(" · ".join(filter(None, (title, when))), _C_SUGGEST)
            for line in text.splitlines() or [""]:
                log.write_line(f"    {line}", _C_USER)

        def queue_suggestion(self, text: str) -> None:
            """Steer the running agent with *text*: shown at once, in sight even
            while a command's or thinking's fold is open."""
            text = text.strip()
            if self.agent.inject_suggestion(text):
                self.show_order("message", ["the team"], text)
            else:
                self.show_queued_suggestion(text)

        def show_order(self, action: str, names: list[str], text: str) -> None:
            """What the user had the agents at work do (see TempleAgent.order), in the log."""
            def show() -> None:
                if action == "message":
                    self.write_suggestion(text, _clock(), "You → " + ", ".join(names))
                self.agent_log.write_line(_order_line(action, names), _C_DIM if action == "message" else "#ffd75f")
            self.agent_log.write_outside_fold(show)
            for s in list(self.subs.values()) if action == "message" else ():  # (in the subagent's own log too)
                if s["state"] == "running" and s["name"] in names:
                    held = (agent := self.agent.team().get(s["name"])) and agent.paused
                    self.subagent_event({"subagent": s["number"], "event": "TOLD", "text": text, "clock": _clock(),
                                         "note": f"↳ queued: read {'when it goes on' if held else 'at its next step'}"})
            if self.pane in ("subagents", "swarm"):  # (its marks and buttons)
                self.right_pane.update(force=True)

        def show_queued_suggestion(self, text: str) -> None:
            """*text* reaches the agent later: shown now, in sight even inside an
            open fold; when the agent reads it the log only notes that."""
            self.queued_suggestions.append(text)

            def show() -> None:
                self.write_suggestion(text, _clock())
                self.agent_log.write_line(_order_line("message", []), _C_DIM)
            self.agent_log.write_outside_fold(show)

        def _begin_command(self, label: str) -> None:
            """A tool call in the agent log: a fold, closed from the start, that its
            output goes into (a click on it rolls the output out)."""
            log = self.agent_log
            log.begin_fold(label, _C_CMD, folded=True, clip=_CMD_ROWS)
            if "\n" in label.strip() or cell_len(label) > _CMD_ROWS * (log.scrollable_content_region.width or 80) - 4:
                log.write_line(label, _C_CMD)  # all of what the header cuts
            self._cmd_fold, self._cmd_lines = True, 0

        def _command_output(self, text: str) -> None:
            if self._cmd_fold and text:
                room = _CMD_FOLD_LINES - self._cmd_lines
                if room > 0:
                    self.agent_log.write(text if text.count("\n") < room else
                                         "\n".join(text.split("\n")[:room]) + "\n", "#d0d0d0")
                self._cmd_lines += text.count("\n")

        def _end_command(self) -> None:
            if self._cmd_fold:
                self._cmd_fold, more = False, self._cmd_lines - _CMD_FOLD_LINES
                if more > 0:
                    self.agent_log.write_line(f"… {_count(more, 'more line')} in the Tools pane", _C_DIM)
                self.agent_log.end_fold()

        def _agent_write(self, text: str, kind: str) -> None:
            log = self.agent_log
            if kind != self._agent_stream:
                self._flush_answer()
                self._end_command()
                log.end_fold()
                log.close_line()
                if kind == "think":
                    log.begin_fold("✻ thinking", _C_DIM, linger=True)
                self._agent_stream = kind
                self._md = MarkdownWriter(log) if kind == "text" and self.markdown else None
                self.set_phase("thinking" if kind == "think" else "writing")
            if kind == "think":
                log.write(text, _C_THINK)
            else:
                self._write_answer_part(self._filter_marker(text))

        @property
        def markdown(self) -> bool:
            return not getattr(self.args, "no_markdown", False)

        def _write_answer_part(self, text: str) -> None:
            if self._md is not None:
                self._md.feed(text)
            else:
                self.agent_log.write(text, _C_ANSWER)

        def write_answer(self, text: str) -> None:
            """A whole reply (or task summary) in the agent log, its markdown rendered."""
            if self.markdown:
                writer = MarkdownWriter(self.agent_log)
                writer.feed(text)
                writer.finish()
            else:
                self.agent_log.write_line(text, _C_ANSWER)

        def _filter_marker(self, text: str) -> str:
            """Hide the completion marker, even when it arrives split across chunks."""
            marker = TempleAgent.COMPLETION_MARKER
            buf = (self._marker_hold + text).replace(marker, "")
            hold = next((k for k in range(min(len(marker) - 1, len(buf)), 0, -1) if marker.startswith(buf[-k:])), 0)
            self._marker_hold = buf[len(buf) - hold:] if hold else ""
            return buf[:len(buf) - hold] if hold else buf

        def _flush_answer(self) -> None:
            if self._marker_hold:
                self._write_answer_part(self._marker_hold)
                self._marker_hold = ""
            if self._md is not None:
                self._md.finish()
                self._md = None

        def _end_streams(self) -> None:
            if self._agent_stream:
                self._flush_answer()
                self.agent_log.end_fold()
                self.agent_log.close_line()
                self._agent_stream = None
            if self._console_stream:
                self.console_log.end_fold()
                self.console_log.close_line()
                self._console_stream = False

    class CommanderApp(App):
        """Norton-Commander style TUI: agent tabs with their output (left), the
        current tab's console/shell (right), prompt, status line and function-key
        bar. Every tab is an independent agent running in its own thread; agents
        only enqueue events and the UI thread drains and renders them."""

        CSS = """
        Screen { background: #12488b; }
        #panels { height: 1fr; }
        * { scrollbar-size-vertical: 1; scrollbar-background: #0b2f5e; scrollbar-background-hover: #0b2f5e;
            scrollbar-background-active: #0b2f5e; scrollbar-color: #4f74b3; scrollbar-color-hover: #8fb3e0;
            scrollbar-color-active: #87d7ff; }
        OutputLog, ShellWidget { border: solid #6f8fc0; height: 1fr; }
        OutputLog:focus, ShellWidget:focus { border: double #87d7ff; }
        OutputLog { background: #12488b; color: #e5e5e5; }
        .agent-log { border-title-color: #ffff5f; border-title-style: bold; border-subtitle-color: #87d7ff; }
        #left-panel, #right-panel { width: 1fr; }
        #agent-tabs, #tabs { height: 1; background: #0b2f5e; }
        #agent-stack, #switcher { height: 1fr; }
        #panels.-joined #agent-stack > OutputLog { border-right: none; }
        #panels.-joined #switcher > * { border-left: none; }
        ShellWidget { background: #000000; color: #e5e5e5; }
        PromptArea { height: auto; min-height: 3; max-height: 12; background: #000000; color: #f2f2f2;
                     border: round #06989a; padding: 0 1; border-title-color: #5fd7ff;
                     border-subtitle-color: #6f8fc0; }
        PromptArea:focus { border: round #5fd7ff; }
        PromptArea .text-area--cursor-line { background: #000000; }
        ChatBox, ChatBox:focus { border: none; border-top: solid #6f8fc0; min-height: 2; max-height: 6; }
        ChatBox:focus { border-top: solid #87d7ff; }
        SwarmPane ChatBox { dock: bottom; }
        #status-bar { height: 1; background: #06989a; color: #000000; }
        #fkeys { height: 1; background: #000000; }
        StatusPane { border: solid #6f8fc0; height: 1fr; background: #12488b; }
        HelpPane, SwarmPane { border: solid #6f8fc0; height: 1fr; background: #12488b; padding: 0 1; }
        HelpPane:focus, SwarmPane:focus-within { border: double #87d7ff; }
        HelpPane .url:hover { background: #0b2f5e; }
        StatusPane:focus-within, SubagentPane:focus-within { border: double #87d7ff; }
        SubagentPane { border: solid #6f8fc0; height: 1fr; background: #12488b; }
        SubagentPane .head { height: 1; background: #0b2f5e; }
        SubagentPane .tree { height: auto; max-height: 50%; }
        SubagentPane .orders { height: 1; }
        SwarmPane .team { dock: top; height: auto; max-height: 50%; background: #0b2f5e; }
        SubagentPane OutputLog, SubagentPane OutputLog:focus { border: none; border-top: solid #6f8fc0; height: 1fr;
                                                              border-title-color: #ffff5f; border-title-style: bold; }
        StatusPane .head { height: 1; background: #0b2f5e; }
        StatusPane .changes { height: 1fr; }
        StatusPane OutputLog, StatusPane OutputLog:focus { border: none; height: 0; display: none; background: #0b2f5e; }
        StatusPane .jobs { height: auto; max-height: 40%; }
        StatusPane .context { height: auto; }
        FindBar { display: none; height: 3; background: #000000; color: #f2f2f2; border: round #ffd75f;
                  border-title-color: #ffd75f; border-subtitle-color: #6f8fc0; }
        """
        BINDINGS = [
            Binding("f1", "help", "Help", priority=True),
            Binding("f2", "toggle_auto", "Auto-approve", priority=True),
            Binding("f3", "toggle_pane", "Status/Shell/Tools/Help", priority=True),
            Binding("f4", "copy", "Copy", priority=True),
            Binding("f5", "paste", "Paste", priority=True),
            Binding("f6", "cycle_focus", "Next pane", priority=True),
            Binding("f7", "zoom", "Zoom", priority=True),
            Binding("f8", "clear", "Clear", priority=True),
            Binding("f9", "stop", "Stop", priority=True),
            Binding("f10,ctrl+q", "quit", "Quit", priority=True),
            # Plain control bytes: every terminal sends them and none claims them
            # (Alt/Ctrl+digit and Ctrl+PgUp are often taken or unsendable).
            Binding("ctrl+t", "new_tab", "New tab", priority=True),
            Binding("ctrl+g", "tab_switcher", "Go to tab", priority=True),
            Binding("ctrl+f", "find", "Find", show=False),  # not priority: the shell keeps Ctrl+F
            Binding("escape", "escape", show=False),
            # Not a priority binding: the focused widget and the screen copy a
            # selection first; only an unhandled Ctrl+C stops or quits.
            Binding("ctrl+c", "interrupt", "Stop / quit", show=False),
        ]
        ENABLE_COMMAND_PALETTE = False  # it would take Ctrl+P (history) from the prompt
        TEMPLEOS = False  # the TempleOS skin: a clock on the status line, scrolling tab titles

        def __init__(self, args, history: PromptHistory | None = None):
            super().__init__()
            self.args = args
            self.history = history or PromptHistory()
            self._first_swarm = getattr(args, "swarm", 0) or 0  # --swarm: the session's first request is a swarm
            self.tabs: list[AgentTab] = []
            self.tab: AgentTab | None = None  # the one on screen
            self._approval_screen: ApprovalScreen | None = None
            self._last_clear = 0.0
            self._escape_armed = 0.0  # when an Esc in the prompt asked for a second one, which empties it
            self._last_close: tuple = (None, 0.0)
            self._last_status = self._last_tabs = self._last_panes = None
            self._ctx_cache = (None, 0)
            self._last_autocopy = None
            self._shutting_down = False

        # Layout -----------------------------------------------------------------

        def compose(self) -> ComposeResult:
            with Horizontal(id="panels", classes="-joined"):
                with Vertical(id="left-panel"):
                    yield AgentTabs(id="agent-tabs")
                    yield Vertical(id="agent-stack")
                    yield TodoPanel(id="todo-panel")
                yield Splitter()
                with Vertical(id="right-panel"):
                    yield PaneTabs(id="tabs")
                    yield Vertical(id="switcher")
            yield FindBar()
            yield PromptArea(self.history, id="prompt-input", placeholder="Type a task or /command…")
            yield Static(id="status-bar")
            yield FKeyBar(id="fkeys")

        def get_default_screen(self):
            """The main screen, with the focus in the prompt from the first moment: Textual gave it to the first
            widget that can have it, the hidden FindBar, and a key typed that early ended the program."""
            screen = super().get_default_screen()
            screen.AUTO_FOCUS = "#prompt-input"
            return screen

        # The current tab's parts.
        @property
        def agent(self) -> TempleAgent | None:
            return self.tab.agent if self.tab else None

        @property
        def agent_log(self) -> OutputLog:
            return self.tab.agent_log

        @property
        def console_log(self) -> OutputLog:
            return self.tab.console_log

        @property
        def prompt(self) -> PromptArea:
            return self.query_one("#prompt-input", PromptArea)

        def on_mount(self) -> None:
            self.title = "Temple Agent"
            self.prompt.border_title = "Prompt"
            self._tabs_bar = self.query_one("#agent-tabs", AgentTabs)
            self._status_bar = self.query_one("#status-bar", Static)
            atexit.register(self.save_sessions, "process_exit")
            if self.args.model:
                self._start()
            else:  # no --model: the user picks one of the server's models first
                self.push_screen(ModelScreen(getattr(self.args, "model_choices", []), self.args.api_base,
                                             getattr(self.args, "model_preferred", "")), self._model_chosen)

        def _model_chosen(self, model: str | None) -> None:
            if not model:
                self.exit(message="No model chosen.")
                return
            self.args.model = model
            self._start()

        def check_action(self, action: str, parameters: tuple) -> bool:
            """Until the first tab opens (while a model is being chosen) only help and quit work."""
            return self.tab is not None or action in ("help", "quit")

        def _start(self) -> None:
            """Open the tab of this directory's session (and its other saved ones), then
            run the task or loop given on the command line."""
            first = self._open_tab(self.args.session_file, self.args.instance_number, self.args.session_msg,
                                   select=False)
            self._restore_tabs()
            self.select_tab(max(self.tabs, key=lambda t: t.reopen_at))  # the tab on screen at the last exit
            self.prompt.focus()
            for note in getattr(self.args, "mcp_notes", ()):
                self.agent_log.write_line(note, "#ffd75f")
            if getattr(self.args, "mcp", None):
                self.args.mcp.connect(self._mcp_news)
            self.set_interval(1 / 20, self._tick)
            # Ready for the 1st task (after the 1st screen, which it would slow down).
            self.call_after_refresh(threading.Thread(target=_openai, daemon=True, name="aic-import-openai").start)
            request = " ".join(self.args.request or [])
            self.args.request = []
            if self.args.loop:
                first.build()
                self.call_after_refresh(first.start_loop, self.args.loop)
            elif request.strip():
                self.call_after_refresh(self._submit, request)

        def _restore_tabs(self) -> None:
            """Reopen a tab for every other saved session of this directory that no
            running agent holds, so tabs survive a restart."""
            if not self.args.session_file:
                return
            for path, number in saved_session_files(getattr(self.args, "session", None)):
                if path == self.args.session_file or _acquire_instance_lock(path) is None:
                    continue
                data, _err = read_session_file(path)
                if data and data.get("messages"):
                    self._open_tab(path, number, f"[SESSION] Restored this tab from {path}", data, select=False)
                else:
                    release_session_lock(path)

        # Tabs -------------------------------------------------------------------

        def _open_tab(self, session_file: str, instance_number: int, session_msg: str, data: dict | None = None,
                      select: bool = True) -> AgentTab:
            tab = AgentTab(self, session_file, instance_number, session_msg)
            self.tabs.append(tab)
            tab.load(data)
            if select:
                self.select_tab(tab)
            return tab

        def select_tab(self, tab: AgentTab) -> None:
            """Show *tab*: its agent log, console or shell, prompt draft and approval."""
            old = self.tab
            if old is tab or tab not in self.tabs:
                return
            tab.build()
            if self.screen.maximized is not None:
                self.screen.minimize()
            if self._approval_screen is not None:
                screen, self._approval_screen = self._approval_screen, None
                screen.retire()  # the request stays pending on its tab
            focus = None
            if old is not None:
                old.draft = self.prompt.text
                focus = old.owns_focus(self.focused)
                for widget in old.widgets:
                    widget.display = False
                self.prompt.set_text(tab.draft)
                self.prompt._hist_pos = None
            self.tab, tab.unseen = tab, False
            tab.agent.selected_at = time.time()
            tab.agent_log.display = tab.right_pane.display = True
            self.sync_todo_panel()
            self._seen_pane(tab)
            self.query_one("#tabs", PaneTabs).refresh()
            if focus:
                self.call_after_refresh((tab.agent_log if focus == "agent" else tab.right_pane).focus)
            elif focus is None and old is not None and self.focused is None:
                self.prompt.focus()
            if tab.pending_approval is not None:
                self.call_after_refresh(self._show_approval, tab)

        def action_new_tab(self) -> None:
            if self._shutting_down:
                return
            if isinstance(self.screen, TabSwitcher):
                self.screen.dismiss(None)
            session_file, number, msg = "", 1, self.args.session_msg
            if self.args.session_file:
                session_file, number = acquire_session_file(getattr(self.args, "session", None), empty=True)
                msg = (f"[SESSION] Persisting this tab's session to {session_file}" if session_file else
                       "[SESSION] WARNING: could not lock a session file; this tab runs without persistence")
            self._open_tab(session_file, number, msg)
            self.prompt.focus()

        def action_tab_switcher(self) -> None:
            if isinstance(self.screen, TabSwitcher):  # Ctrl+G twice: the next tab
                self.screen.action_next()
                return
            if isinstance(self.screen, ReverseSearchScreen):  # there Ctrl+G cancels, as in readline
                self.screen.action_cancel()
                return

            def done(result) -> None:
                if not result:
                    return
                kind, pos = result
                if kind == "select":
                    self.action_select_tab(pos)
                elif kind == "new":
                    self.call_later(self.action_new_tab)
                elif kind == "close":
                    self.action_close_tab(pos)
            self.push_screen(TabSwitcher(self.tabs, self.tab), done)

        def action_select_tab(self, pos: int) -> None:
            if 1 <= pos <= len(self.tabs):
                self.select_tab(self.tabs[pos - 1])

        def action_close_tab(self, pos: int = 0) -> None:
            """Close a tab (the current one for 0): its agent stops, its shell exits and
            its conversation goes to /sessions. Asks twice unless it is empty."""
            tab = self.tabs[pos - 1] if 1 <= pos <= len(self.tabs) else self.tab
            if tab is None or tab.closing:
                return
            if sum(not t.closing for t in self.tabs) <= 1:
                self.notify("This is the only tab (F10 quits).", timeout=3)
                return
            now = time.monotonic()
            if ((tab.busy() or tab.agent.conversation_history)
                    and (self._last_close[0] is not tab or now - self._last_close[1] > 2)):
                self._last_close = (tab, now)
                kept = " (/sessions keeps its conversation)" if tab.session_file else " and discard its conversation"
                self.notify(f"Close tab {self.tabs.index(tab) + 1} again to "
                            f"{'stop its agent and ' if tab.busy() else ''}close it{kept}.", timeout=3)
                return
            self._last_close = (None, 0.0)
            tab.closing = True
            tab.stop()
            tab.when_idle(lambda: self._remove_tab(tab))

        def _remove_tab(self, tab: AgentTab) -> None:
            if tab not in self.tabs:
                return
            if tab is self.tab:
                i = self.tabs.index(tab)
                self.select_tab(self.tabs[i + 1] if i + 1 < len(self.tabs) else self.tabs[i - 1])
            self.tabs.remove(tab)
            tab.agent._cleanup()  # its background jobs stop with it
            kept = tab.agent.archive_session("closed")
            tab.agent.session_file = ""  # a late save (the title summarizer) must not recreate it
            if tab.session_file:  # nothing to resume: drop the file (unless it has the only copy), then the lock
                with contextlib.suppress(OSError):
                    os.unlink(tab.session_file if kept else "")
                release_session_lock(tab.session_file)
            for widget in tab.widgets if tab.built else ():
                widget.remove()

        def save_sessions(self, reason: str) -> None:
            for tab in list(self.tabs):
                if tab.built:  # (one never shown is as its file has it)
                    tab.agent.save_session(reason)

        def _tick(self) -> None:
            if not self._status_bar.is_attached:  # shutting down: the widgets are being removed
                return
            for tab in list(self.tabs):
                tab.tick()
            self._refresh_status()
            self._sync_splitter()

        def _sync_splitter(self) -> None:
            """The panes share the splitter as their inner border (a zoomed pane gets its own back)."""
            panels = self.query_one("#panels")
            panels.set_class(self.screen_stack[0].maximized is None, "-joined")
            if self.tab is not None:
                right = self.tab.right_pane
                label = _TOS_LABELS.get((right.id or "").rpartition("-")[0], "") if self.TEMPLEOS else ""
                panels.query_one(Splitter).sync(self.tab.agent_log, right, label)

        # Approvals ---------------------------------------------------------------

        def _approval_requested(self, tab: AgentTab) -> None:
            if tab is self.tab:
                self._show_approval(tab)
            else:
                pos = self.tabs.index(tab) + 1
                self.notify(f"Tab {pos} is waiting for your approval (Ctrl+G {pos}).", timeout=4)

        def _question_asked(self, tab: AgentTab) -> None:
            box = getattr(tab.right_pane, "box", None)
            if tab is not self.tab:
                pos = self.tabs.index(tab) + 1
                self.notify(f"Tab {pos} has a question for you (Ctrl+G {pos}).", timeout=4)
            elif box and box.in_use or isinstance(self.focused, ShellWidget):  # (what is typed there is no answer)
                self.notify("The agent has a question for you: answer it in the prompt.", timeout=4)
            else:
                self.prompt.focus()

        def _show_approval(self, tab: AgentTab) -> None:
            if tab is not self.tab or tab.pending_approval is None or self._approval_screen is not None:
                return

            agent, request = tab.pending_agent, tab.pending_request  # (a swarm agent or a subagent)
            sub = any(s["name"] == agent and s["state"] == "running" for s in tab.subs.values()) if agent else False

            def done(result) -> None:
                if self._approval_screen is screen:
                    self._approval_screen = None
                if result is None:  # the run ended, or another tab was selected
                    return
                verdict, suggestion = result
                tab.pending_approval = None
                if verdict == "always":
                    self._set_auto_approve(True, tab)
                approved = verdict in ("yes", "always")
                tab.sink.resolve_approval(approved, suggestion, request)
                if approved or suggestion.lower() in ("y", "yes"):  # (the agent takes those as answers)
                    tab.agent_log.write_line("  ✓ approved", _C_OK)
                elif suggestion and suggestion.lower() not in ("n", "no"):
                    tab.show_queued_suggestion(suggestion)  # the agent reads it after the turn's other calls
                else:
                    tab.agent_log.write_outside_fold(lambda: tab.agent_log.write_line("  ✗ rejected", "#ffd75f"))
                if not agent:
                    tab.set_phase("running" if approved else "thinking")
                elif tab.phase == "approval":
                    tab.set_phase(tab.resume_phase)
            said = "" if agent else next((_content_text(m.get("content")) for m in reversed(tab.agent.conversation_history)
                                          if m.get("role") == "assistant"), "")  # (its turn: the agent waits for this)
            screen = self._approval_screen = ApprovalScreen(tab.pending_approval, said,
                                                            f"Subagent {agent}" if sub else agent)
            self.push_screen(screen, done)

        def _approval_closed(self, tab: AgentTab) -> None:
            """*tab*'s run, or the agent that asks, ended: drop its approval dialog if it is open."""
            if tab is self.tab and self._approval_screen is not None:
                screen, self._approval_screen = self._approval_screen, None
                screen.retire()

        # Status line --------------------------------------------------------------

        def _context_tokens(self) -> int:
            hist = self.agent.conversation_history if self.agent else []
            key = (id(hist), len(hist), id(hist[-1]) if hist else 0, int(time.monotonic()))
            if self._ctx_cache[0] != key:
                self._ctx_cache = (key, self.agent._estimate_input_tokens(hist) if self.agent else 0)
            return self._ctx_cache[1]

        def _refresh_status(self) -> None:
            tab = self.tab
            if tab is None:
                return
            bar = self._tabs_bar
            tabs = bar.build(bar.size.width or 80).plain
            if tabs != self._last_tabs or any(t.waiting for t in self.tabs if t is not tab):
                self._last_tabs = tabs  # (a tab waiting for approval pulses)
                bar.refresh()
            panes = self.query_one("#tabs", PaneTabs)
            if (marks := panes.build(panes.size.width or 80).plain) != self._last_panes:
                self._last_panes = marks  # a hidden Status or Tools tab got news
                panes.refresh()
            now = time.monotonic()
            busy = tab.busy()
            elapsed = _fmt_secs(now - tab._phase_since)
            spin = _SPINNER[int(now * 10) % len(_SPINNER)]
            if not busy:
                phase = ("●", "ready")
            elif tab.phase == "approval":
                phase = ("◆", "waiting for your approval")
            elif tab.phase == "question" and tab.pending_question is not None:
                phase = ("?", "waiting for your answer")
            elif tab.agent.paused:
                phase = ("⏸", f"paused {elapsed} · /pause resumes" if tab.phase == "paused"
                         else "paused · /pause resumes" if tab.phase == "swarm" else "pausing after this step")
            elif tab.phase == "retry":
                phase = ("↻", tab.retry_text or "retrying")
            elif tab.phase == "running":
                command = " ".join(tab.current_command.split())
                phase = (spin, f"running {elapsed}: {command[:40] + '…' if len(command) > 40 else command}")
            elif tab.phase == "subagents":
                running, started = tab.subagents_running()
                phase = (spin, f"subagents {elapsed}: {running} of {started} running" if started
                         else f"starting subagents {elapsed}")
            else:
                phase = (spin, f"{tab.phase} {elapsed}")
            held = sum(agent.paused for agent in tab.agent.team().values())
            if busy and held and tab.phase in ("subagents", "swarm") and not tab.agent.paused:
                phase = (spin, f"{phase[1]}, {held} paused")
            if busy and tab.phase == "writing" and tab._stream_chunks > 4:
                rate = tab._stream_chunks / max(0.1, now - tab._stream_t0)
            else:
                rate = tab.tok_rate
            ctx, budget = self._context_tokens(), max(1, tab.agent._prompt_budget())
            cwd = (tab.agent.cwd if tab.agent else _safe_cwd()).replace(os.path.expanduser("~"), "~", 1)
            parts = [
                (f"{phase[0]} {phase[1]}", "bold #000000 on #5fd7ff" if busy else "bold #000000 on #5fd787"),
                (f"step {tab.step}/{tab.max_steps}", ""),
                (f"ctx {_fmt_tokens(ctx)}/{_fmt_tokens(budget)} {min(999, ctx * 100 // budget)}%",
                 ("bold #ff5f5f" if self.TEMPLEOS else "bold #800000") if ctx > budget * 0.9 else ""),
                ("AUTO-APPROVE" if tab.auto_approve else "approve: ask",
                 "bold #ffffff on #af0000" if tab.auto_approve else ""),
                *([("questions on", "")] if tab.agent.ask_user else []),
                *([("PLAN MODE", "bold #000000 on #ffd75f")] if tab.agent.plan_mode else []),
                ("sandbox ✓" if self.args.sandbox_enabled else "sandbox ✗", ""),
                (f"Σ {_fmt_tokens(tab.total_tokens)} tok", ""),
                *([(f"{rate:.0f} tok/s", "")] if rate >= 0.5 else []),
                (f"{self.args.model} · {cwd if len(cwd) <= 40 else '…' + cwd[-39:]} · "
                 f"{os.path.basename(tab.session_file) if tab.session_file else 'no session'}", ""),
            ]
            status = Text(no_wrap=True, overflow="ellipsis")
            if self.TEMPLEOS:  # TempleOS leads its top line with the weekday, date and time
                status.append(time.strftime(" %a %m/%d %H:%M:%S "), "bold #ffff55")
            for i, (chunk, style) in enumerate(parts):
                if i > 1:
                    status.append("│", "#0b2f5e")
                status.append(f" {chunk} ", style)
            status.truncate(self._status_bar.size.width or 80, overflow="ellipsis")
            if status.plain != self._last_status:
                self._last_status = status.plain
                # One row whatever the text: no layout pass (it would repaint every widget).
                self._status_bar.update(status, layout=False)

        # Prompt and slash commands -------------------------------------------------

        def on_prompt_area_submitted(self, message: PromptArea.Submitted) -> None:
            self._submit(message.text)

        def _submit(self, text: str) -> None:
            text = text.strip()
            if not text:
                return
            if text.startswith("/") and not self._is_path(text.split()[0]):
                self._slash_command(text)
                return
            self.history.add(text)
            if self.give_order(text):
                return
            if self.tab.pending_question is not None:
                self.tab.answer_question(text)
                return
            if self.tab.busy():
                self.tab.queue_suggestion(text)
                return
            swarm, self._first_swarm = self._first_swarm, 0  # --swarm: the session's first request
            self.tab.start(text, swarm=swarm)

        def give_order(self, text: str) -> bool:
            """A line for the subagents or swarm agents at work (@name text, /stop name…); False: it is not one."""
            tab, log = self.tab, self.agent_log
            try:
                order = tab.agent.order(text)
            except ValueError as exc:
                log.write_outside_fold(lambda why=str(exc): log.write_line(why, _C_FAIL))
                if not self.prompt.text:
                    self.prompt.set_text(text)  # to correct it
                return True
            if order:
                tab.show_order(*order)
            return order is not None

        def write_to(self, who: str, text: str) -> bool:
            """What a ChatBox sends: *text* for *who*, an agent at work ("": the swarm's team), or /stop, /pause or
            /resume for it. As in the prompt, @NAME text and /stop NAME go to the one named. False: not sent, and the
            user knows why."""
            agent, (word, *more) = self.tab.agent, text.split()
            try:
                if word.lower() in _USER_ORDERS:
                    if not (who or more):
                        self._slash_command(word)
                        return True
                    text = text if more else f"{word} {who}"
                elif word.startswith("/") and not self._is_path(word):
                    raise ValueError(f"{word} works in the prompt only; here, {', '.join(_USER_ORDERS)}.")
                elif who and not agent.addressed(text)[0]:
                    text = f"@{who} {text}"
                if order := agent.order(text):
                    self.tab.show_order(*order)
                elif who:
                    raise ValueError(f"{who} has ended: nothing was sent.")
                else:
                    self.tab.queue_suggestion(text)
            except ValueError as exc:
                self.notify(str(exc), severity="warning")
                return False
            return True

        def input_for(self, widget: Widget | None) -> Widget:
            """Where what is typed or pasted on *widget* goes: to itself if it takes text, else to its pane's ChatBox
            while that reaches an agent, else to the prompt."""
            for w in widget.ancestors_with_self if widget else ():
                if isinstance(w, (PromptArea, ShellWidget)):
                    return w
                if isinstance(w, (SwarmPane, SubagentPane)) and w.box.at_work:
                    return w.box
            return self.prompt

        def _start_swarm(self, arg: str) -> None:
            """/swarm [N] TASK: a swarm of up to N agents (default: --swarm's, else 5) works on TASK."""
            first, _, rest = arg.partition(" ")
            size, task = ((int(first), rest.strip()) if first.isdigit() and int(first) > 0
                          else (getattr(self.args, "swarm", 0) or 5, arg))
            if not task:
                self.agent_log.write_line("Usage: /swarm [N] TASK: a team of up to N agents (default 5) works on "
                                          "TASK; its answer joins the conversation.", _C_FAIL)
            elif self.tab.busy():
                self.agent_log.write_line("Stop the agent (F9) before starting a swarm.", _C_FAIL)
            else:
                self.history.add(f"/swarm {arg}")
                self.tab.start(task, swarm=size)

        @staticmethod
        def _is_path(word: str) -> bool:
            """Whether a prompt's first word, a / in front, is a path (a file dropped on the terminal), not a command."""
            return "/" in word[1:] or (len(word) > 1 and os.path.exists(word)
                                       and word.lower() not in map(str.strip, _SLASH_COMMANDS))

        def _slash_command(self, text: str) -> None:
            command, _, arg = text.partition(" ")
            command, arg = command.lower(), arg.strip()
            resume = lambda: self.action_pause(resume=True)  # noqa: E731
            actions = {
                "/help": self.action_help, "/autoapprove": self.action_toggle_auto, "/aa": self.action_toggle_auto,
                "/ask": lambda: self._set_ask(arg), "/plan": lambda: self._set_plan(arg),
                "/subagents": lambda: self._set_subagents(arg), "/skills": self._report_skills,
                "/mcp": lambda: self._report_mcp(arg),
                "/settings": self.action_settings, "/config": self.action_settings,
                "/clear": self._clear_conversation, "/new": self._clear_conversation,
                "/session": self._report_session, "/reload": self._reload_session, "/undo": self.action_undo,
                "/sessions": self.action_sessions, "/fork": self.action_fork,
                "/copy": self._copy_answer, "/todo": self._report_todos, "/stop": self.action_stop,
                "/pause": self.action_pause, "/resume": resume, "/unpause": resume,
                "/loop": lambda: self.tab.start_loop(arg or "PROMPT.md"), "/swarm": lambda: self._start_swarm(arg),
                "/newtab": lambda: self.call_later(self.action_new_tab), "/closetab": self.action_close_tab,
                "/tab": lambda: self.action_select_tab(int(arg)) if arg.isdigit() else self.agent_log.write_line(
                    f"Usage: /tab N (1-{len(self.tabs)})", _C_FAIL),
                "/quit": self.action_quit, "/exit": self.action_quit,
                "/approve": lambda: self._answer_approval("yes"), "/reject": lambda: self._answer_approval("no"),
                "/suggest": lambda: self._answer_approval("suggest", arg),
            }
            skill = find_skills(os.getcwd()).get(command[1:]) if command not in actions else None
            if arg and command in _USER_ORDERS:
                self.give_order(text)
            elif command in actions:
                actions[command]()
            elif skill:  # /<skill> [args]: a request to use it
                self._submit(f"Use the {command[1:]} skill: read {skill[1]} first and follow it."
                             + (f" {arg}" if arg else ""))
            else:
                near = difflib.get_close_matches(command, [*actions, *(f"/{name}" for name in find_skills(os.getcwd()))], 1)
                self.agent_log.write_line(f"Unknown command {command}" + (f" (did you mean {near[0]}?)" if near else "")
                                          + ". Available: " + " ".join(c.strip() for c in _SLASH_COMMANDS)
                                          + " /<skill>", _C_FAIL)
                if not self.prompt.text:
                    self.prompt.set_text(text)  # to correct it

        def _set_plan(self, arg: str) -> None:
            """/plan [on|off|TASK]: plan mode for this tab's agent; with a task, it starts planning it."""
            tab = self.tab
            task = arg if arg not in ("on", "off") else ""
            tab.agent.plan_mode = True if task else (arg == "on") if arg else not tab.agent.plan_mode
            tab.agent_log.write_line(
                "Plan mode is ON: the agent only reads and searches, then asks you to approve its plan (even with "
                "auto-approve); /plan turns it off." if tab.agent.plan_mode else
                "Plan mode is OFF: the agent may change files and run commands.", "#ffd75f")
            if task:
                self._submit(task)

        def _set_subagents(self, arg: str) -> None:
            """/subagents [on|off]: whether this tab's agent may hand side tasks to subagents."""
            tab = self.tab
            if arg not in ("", "on", "off"):
                tab.agent_log.write_line("Usage: /subagents [on|off]", _C_FAIL)
                return
            tab.agent.subagents = (arg == "on") if arg else not tab.agent.subagents
            tab.agent_log.write_line(
                "Subagents are ON: the agent may hand side tasks to helpers with a fresh context, run in parallel."
                if tab.agent.subagents else "Subagents are OFF: the agent does all the work itself.", _C_OK)

        def _report_skills(self) -> None:
            skills, log = find_skills(os.getcwd()), self.agent_log
            if not skills:
                log.write_line("No skills: a skill is a folder with a SKILL.md (front matter: name, description) in "
                               + ", ".join(f"{base}/{d}" for base in (".", "~") for d in _SKILL_DIRS) + ".", _C_DIM)
            for name, (desc, path) in skills.items():
                log.write_line(f"/{name} · {desc[:200]}", _C_ANSWER)
                log.write_line(f"    {path}", _C_DIM)

        def _mcp_news(self, server: McpServer) -> None:
            """An MCP server is up, or has failed (called from its thread)."""
            if self.tab:
                self.tab.agent.sink.emit("LOG", {"text": f"[MCP] {server}", "style":
                                                 "yellow" if server.state == "failed" or server.unset else "dim"})

        def _report_mcp(self, arg: str) -> None:
            """/mcp: the MCP servers; /mcp NAME: a server's tools; /mcp restart NAME: start it again."""
            log, agent = self.agent_log, self.agent
            word, _, name = arg.partition(" ")
            servers = {server.name: server for server in (agent.mcp.servers if agent.mcp else ())}
            if not servers:
                log.write_line('No MCP servers: name them in ~/.aic/mcp.json or in this directory\'s .mcp.json, as '
                               '{"mcpServers": {"NAME": {"command": "npx", "args": [...]} or {"url": "https://..."}}}, '
                               'and start Temple Agent again.', _C_DIM)
            elif word == "restart" and name in servers:
                servers[name].restart()
                log.write_line(f"[MCP] {name} starts again" + (
                    " (inside the sandbox now: it may write only where the agent's commands may)." if
                    self.args.sandbox_enabled and not servers[name].url else "."), _C_DIM)
            elif arg in servers:
                log.write_line(f"[MCP] {servers[arg]}", _C_ANSWER)
                for tool in servers[arg].tools:
                    reads = " (only reads)" * ((tool.get("annotations") or {}).get("readOnlyHint") is True)
                    about = _one_line(agent._mcp_about(tool))
                    log.write_line(f"  {tool['name']}{reads}" + f": {about}" * bool(about), _C_DIM)
            elif arg:
                log.write_line("Usage: /mcp, /mcp NAME (its tools) or /mcp restart NAME", _C_FAIL)
            else:
                for server in servers.values():
                    log.write_line(f"[MCP] {server}", _C_FAIL if server.state == "failed" else _C_ANSWER)
                    # (with the names of its variables: their values may be secret)
                    log.write_line(f"    {server.where}" + (
                        f" · protocol {server.protocol}" if server.state == "ready" else ""), _C_DIM)
                schemas = agent._mcp_schemas()
                through = any(schema["function"]["name"] == agent.MCP_TOOL for schema in schemas)
                log.write_line(f"  Their tools take about {agent._schema_tokens(schemas)} tokens of the context"
                               + f"; the largest servers' go through one tool, {agent.MCP_TOOL}" * through + ".", _C_DIM)

        def _set_ask(self, arg: str) -> None:
            """/ask [on|off]: whether this tab's agent may ask the user questions."""
            tab = self.tab
            if arg not in ("", "on", "off"):
                tab.agent_log.write_line("Usage: /ask [on|off]", _C_FAIL)
                return
            tab.agent.ask_user = (arg == "on") if arg else not tab.agent.ask_user
            if not tab.agent.ask_user and tab.pending_question is not None:
                tab.answer_question("")  # the question waiting now is answered by the agent itself
            tab.agent_log.write_line(
                "Questions are ON: the agent may stop and ask you; it waits for your answer. /ask turns them off."
                if tab.agent.ask_user else "Questions are OFF: the agent decides by itself and can run unattended.",
                "#ffd75f" if tab.agent.ask_user else _C_OK)

        def action_settings(self) -> None:
            agent = self.tab.agent
            self.push_screen(SettingsScreen({
                **agent.sampling, "api_base": agent.base_url, "api_key": agent.api_key, "model": agent.model,
                **{k: getattr(agent, k) for k in ("agents_api_base", "agents_api_key", "agents_model")},
                "max_prompt_len": agent.asked_prompt_len or agent.max_prompt_len, "max_steps": agent.max_steps,
                "max_tokens": agent.max_tokens, "reasoning_effort": agent.reasoning_effort}), self._apply_settings)

        def _apply_settings(self, values: dict[str, Any] | None) -> None:
            """Every tab, and the tabs opened later, take the settings until the app quits
            (a running agent at its next step)."""
            if values is None:
                return
            keys = [f"set $AIC_{k.upper()}" for k in ("api_key", "agents_api_key")
                    if values[k] != (getattr(self.args, k, None) or None)]
            for key, value in values.items():
                setattr(self.args, key, value)
            sampling = {k: values[k] for k in _SAMPLING}
            for tab in self.tabs:
                agent = tab.agent
                new_client = (agent.base_url, agent.api_key) != (values["api_base"], values["api_key"])
                if (agent.base_url, agent.model) != (values["api_base"], values["model"]):
                    # Forget what the old server or model refused or measured.
                    agent._send_reasoning, agent._token_param, agent._token_ratio = True, "", None
                    agent._sampling_rejected, agent._effort_rejected, agent._images_rejected = set(), False, False
                    agent._effort_instead = {}
                agent._sampling_rejected -= {k for k in _SAMPLING if agent.sampling[k] != sampling[k]}  # retry
                agent._effort_rejected &= agent.reasoning_effort == values["reasoning_effort"]
                agent.sampling = dict(sampling)  # one assignment: the agent thread may be reading it
                agent.base_url, agent.api_key, agent.model = values["api_base"], values["api_key"], values["model"]
                if new_client:
                    agent.client = None  # made again on first use, for the new endpoint or key
                agent.agents_api_base, agent.agents_api_key, agent.agents_model = (
                    values[k] or "" for k in ("agents_api_base", "agents_api_key", "agents_model"))
                agent._last_helper = None  # (what its endpoint refused is tried again)
                agent.max_prompt_len, agent.max_steps = values["max_prompt_len"], values["max_steps"]
                agent.asked_prompt_len = 0  # (the next request fits it to the model's window)
                agent.max_tokens, agent.reasoning_effort = values["max_tokens"], values["reasoning_effort"]
                tab.max_steps = agent.max_steps
            parser = build_parser()  # (the keys stay off the log: they belong in the environment)
            flags = " ".join(f"--{k.replace('_', '-')} {_setting_text(v) or 'default'}" for k, v in values.items()
                             if not k.endswith("api_key") and v != parser.get_default(k))
            keep = " and ".join(filter(None, (flags and f"start with: {flags}", *keys)))
            self.agent_log.write_line("Settings saved for every tab until you quit"
                                      + (f"; to keep them, {keep}" if keep else "."), _C_OK)

        def _report_todos(self) -> None:
            if self.tab.agent.todos:
                self.tab.write_todos(list(self.tab.agent.todos), fold=False)
            else:
                self.agent_log.write_line("No task list yet: the agent keeps one with its todo tool.", _C_DIM)

        def _answer_approval(self, verdict: str, suggestion: str = "") -> None:
            if self._approval_screen is None:
                self.agent_log.write_line("There is no pending approval.", _C_FAIL)
            else:
                self._approval_screen.dismiss((verdict, suggestion))

        def _clear_conversation(self) -> None:
            tab = self.tab

            def clear():
                tab.agent.suggestion_queue, tab.queued_suggestions = queue.Queue(), []
                kept = tab.session_file and tab.agent.conversation_history and tab.agent.archive_session("cleared")
                tab.agent.discard_session("cleared")
                tab.agent_log.clear()
                tab.console_log.clear()
                tab.changes_seen, tab.tools_unseen = 0, False
                tab.status.close_diff()
                tab.status.update(force=True)
                tab.step, tab.total_tokens, tab.tok_rate = 0, 0, 0.0
                tab.set_title("")
                tab.show_todos([])
                tab.forget_subagents()
                tab.agent_log.write_line("New conversation started. Ready for your next prompt."
                                         + (" /sessions has the one before." if kept else ""), _C_OK)
            tab.stop()
            tab.when_idle(clear)

        def action_undo(self) -> None:
            """/undo: pick a request; the files (and the conversation) go back to how they were before it."""
            tab = self.tab
            if tab.busy():
                self.agent_log.write_line("Stop the agent (F9) before you undo what it did.", _C_FAIL)
            elif all(cp["hidden"] for cp in tab.agent.checkpoints):
                self.agent_log.write_line("Nothing to undo: no request in this conversation yet.", _C_DIM)
            else:
                self.push_screen(UndoScreen(tab.agent), lambda choice: self._undo(tab, *choice) if choice else None)

        def _undo(self, tab: AgentTab, index: int, conversation: bool) -> None:
            files, request = tab.agent.undo(index, conversation)
            if conversation:
                tab.redraw()
                tab.put_back(request)
            tab.agent_log.write_line(f"Undone · {files}.", _C_OK)
            if conversation:
                tab.agent_log.write_line("The conversation is back to before that request, whose text is in the prompt"
                                         + ("; /sessions has all of it." if tab.session_file else "."), _C_OK)
            tab.status.update(force=True)

        def action_sessions(self) -> None:
            """/sessions: go on with another conversation of this directory, or with a copy of one."""
            if not self.args.session_file:
                self.agent_log.write_line("Session persistence is off: no conversations are saved.", "#ffd75f")
                return
            tabs = {tab.session_file: tab for tab in self.tabs if tab.session_file}
            rows = [{"tab": pos, "path": tab.session_file, "archived": False, "when": 0.0,
                     "messages": len(tab.agent.conversation_history),
                     "title": _one_line(tab.agent.task_summary or tab.agent.initial_prompt) or "(empty)"}
                    for pos, tab in enumerate(self.tabs, 1)]
            rows += [row for row in saved_conversations(getattr(self.args, "session", None)) if row["path"] not in tabs]
            self.push_screen(SessionsScreen(rows), lambda choice: self.call_later(self._open_saved, *choice)
                             if choice else None)

        def action_fork(self) -> None:
            """/fork: a new tab goes on with a copy of this conversation."""
            if self.agent.conversation_history:
                here = {"tab": self.tabs.index(self.tab) + 1, "path": "", "archived": False}
                self.call_later(self._open_saved, here, True)
            else:
                self.agent_log.write_line("Nothing to fork: this conversation is empty.", _C_DIM)

        def _open_saved(self, row: dict[str, Any], fork: bool) -> None:
            """Go on with a conversation of /sessions, or with a copy of it (*fork*): in this tab while it is empty,
            else in a new one (an open one: in its tab)."""
            source, path, tab = self.tabs[row["tab"] - 1] if row.get("tab") else None, row["path"], self.tab
            if source and not fork:
                self.select_tab(source)
                return
            data = read_session_file(path)[0] if not source else (  # (a copy: the two share no message)
                json.loads(json.dumps(source.agent.session_snapshot("fork"))))
            if not data or not data.get("messages"):
                self.agent_log.write_line("There is no conversation there to go on with.", _C_FAIL)
            elif not fork and not row["archived"]:  # the session file of another program, which has ended or still runs
                number = next((n for p, n in saved_session_files(getattr(self.args, "session", None)) if p == path), 1)
                if _acquire_instance_lock(path) is None:
                    self.agent_log.write_line(f"Another Temple Agent has {os.path.basename(path)} open: in /sessions, "
                                              f"F goes on with a copy of it.", _C_FAIL)
                else:
                    self._open_tab(path, number, f"[SESSION] Restored this tab from {path}")
            else:
                if tab.busy() or tab.agent.conversation_history:
                    self.action_new_tab()
                    if self.tab is tab:  # (shutting down)
                        return
                    tab = self.tab
                tab.agent.restore_session({**data, "session_id": _new_session_id()} if fork else data)
                if tab.agent.save_session("forked" if fork else "resumed") and not fork:
                    with contextlib.suppress(OSError):
                        os.unlink(path)
                tab.redraw()
                tab.agent_log.write_line("Forked: this copy and the first conversation go on independently, on the "
                                         "same files." if fork else "Conversation resumed.", _C_OK)

        def _reload_session(self) -> None:
            tab = self.tab
            if not tab.session_file:
                self.agent_log.write_line("Session persistence is disabled.", _C_FAIL)
                return
            if tab.busy():
                self.agent_log.write_line("Stop the agent (F9) before reloading the session.", _C_FAIL)
                return
            if tab.agent.load_session(notify=False):
                tab.redraw()
                tab.agent_log.write_line("Session reloaded from disk.", _C_OK)
            else:
                tab.agent_log.write_line(f"Nothing reloaded from {tab.session_file}.", "#ffd75f")

        def _report_session(self) -> None:
            tab, log = self.tab, self.agent_log
            if not tab.session_file:
                log.write_line("[SESSION] Persistence is disabled.", "#ffd75f")
                return
            data, err = read_session_file(tab.session_file)
            log.write_line(f"[SESSION] {tab.session_file} (instance {tab.instance_number}) · id "
                           f"{tab.agent.session_id} · {_count(len(tab.agent.conversation_history), 'message')} in memory",
                           "#87d7ff")
            if err:
                log.write_line(f"  The saved file is unreadable: {err}", _C_FAIL)
            elif data:
                saved = data.get("messages") if isinstance(data.get("messages"), list) else []
                log.write_line(f"  Last saved {data.get('updated_at', '?')} (reason: {data.get('reason', '?')}, "
                               f"step {data.get('step_count', '?')}, {_count(len(saved), 'message')})", "#87d7ff")
            log.write_line('  Edit its "messages" array and run /reload to reshape the session.', _C_DIM)

        # Clipboard -------------------------------------------------------------------

        def copy_to_clipboard(self, text: str) -> None:
            """OSC 52 + in-app clipboard (Textual), plus the native clipboard tool."""
            super().copy_to_clipboard(text)
            if text:
                threading.Thread(target=clipboard_write_native, args=(text,), daemon=True).start()
                self.notify(f"Copied {_count(len(text), 'character')}.", timeout=2)

        def copy_selection(self) -> bool:
            """Copy the mouse selection (if any); remembered so it is copied once."""
            text = self.screen.get_selected_text()
            if not text:
                return False
            self._last_autocopy = dict(self.screen.selections)
            self.copy_to_clipboard(text)
            return True

        def on_text_selected(self, event: events.TextSelected) -> None:
            """Copy on select, like a terminal."""
            if self.screen.selections and dict(self.screen.selections) != self._last_autocopy:
                self.copy_selection()

        def _last_answer(self) -> str:
            for msg in reversed(self.agent.conversation_history if self.agent else []):
                text = _content_text(msg.get("content")).replace(TempleAgent.COMPLETION_MARKER, "").strip()
                if msg.get("role") == "assistant" and (text or TempleAgent.finish_summary(msg)):
                    return text or TempleAgent.finish_summary(msg)
            return ""

        def _copy_answer(self) -> None:
            text = self._last_answer()
            if text:
                self.copy_to_clipboard(text)
            else:
                self.notify("There is no answer to copy yet.", timeout=2)

        def mouse_paste_or_copy(self, button: int, target) -> None:
            """Right-click copies the selection of the clicked pane when it has one;
            otherwise (and on middle-click) the clipboard is pasted into the
            clicked input, or into the prompt when an output pane was clicked."""
            if button == 3:
                if isinstance(target, PromptArea):
                    if target.selected_text:
                        self.copy_to_clipboard(target.selected_text)
                        return
                elif target is None or target.text_selection is not None:
                    if self.copy_selection():
                        return
            self._paste(self.input_for(target))

        def _paste(self, target) -> None:
            def work():
                text = clipboard_read_native()
                self.call_from_thread(deliver, text)

            def deliver(text):
                text = text or self.clipboard
                if not text:
                    self.notify("The clipboard is empty.", timeout=2)
                    return
                target.paste_text(text)
                target.focus()
            if _clipboard_commands(read=True) or os.environ.get("DISPLAY"):
                threading.Thread(target=work, daemon=True).start()
            else:
                deliver(None)

        # Actions (F-keys) --------------------------------------------------------------

        def action_help(self) -> None:
            if isinstance(self.screen, HelpScreen):
                self.screen.dismiss()
            else:
                self.push_screen(HelpScreen(self.tab, self.args))

        def _set_auto_approve(self, value: bool, tab: AgentTab | None = None) -> None:
            tab = tab or self.tab
            tab.auto_approve = value
            tab.agent_log.write_line(
                "Auto-approve is ON: commands run without asking. F9 stops the agent." if value
                else f"Auto-approve is OFF. {tab.asks}.", "#ffd75f" if value else _C_OK)

        def action_toggle_auto(self) -> None:
            self._set_auto_approve(not self.tab.auto_approve)

        def show_pane(self, pane: str, focus: bool = True) -> None:
            tab, old = self.tab, self.tab.right_pane
            tab.pane = tab.agent.pane = pane
            hidden = tab.right_pane is not old and self.focused is not None and old in self.focused.ancestors_with_self
            old.display = False
            tab.right_pane.display = True
            self._seen_pane(tab)
            if focus and pane == "shell":
                self.call_after_refresh(tab.shell.focus)
            elif hidden or isinstance(self.focused, ShellWidget):  # the focus was in the pane now hidden
                self.prompt.focus()

        def action_show_pane(self, pane: str) -> None:
            self.show_pane(pane)

        def _seen_pane(self, tab: AgentTab) -> None:
            if tab.pane == "status":
                tab.changes_seen = len(tab.agent.changes)
                tab.status.update(force=True)
            elif tab.pane == "tools":
                tab.tools_unseen = False
            self.query_one("#tabs", PaneTabs).refresh()

        def action_toggle_pane(self) -> None:
            panes = self.tab.panes()
            self.show_pane(panes[(panes.index(self.tab.pane) + 1) % len(panes)])

        def action_copy(self) -> None:
            text = self.screen.get_selected_text()
            if not text and isinstance(self.focused, TextArea):
                text = self.focused.selected_text
            if text:
                self.copy_to_clipboard(text)
            else:
                self._copy_answer()

        def action_paste(self) -> None:
            self._paste(self.input_for(self.focused))

        def action_cycle_focus(self) -> None:
            order = [self.prompt, self.tab.agent_log, self.tab.right_pane]
            chain = self.focused.ancestors_with_self if self.focused else []
            current = next((i for i, w in enumerate(order) if w in chain), -1)
            order[(current + 1) % len(order)].focus()

        def action_find(self) -> None:
            self.query_one(FindBar).start(self.focused if isinstance(self.focused, OutputLog) else self.agent_log)

        def open_link(self, link: str) -> None:
            """Ctrl+click: a URL opens in the browser, an existing path[:line] in
            VS Code (inside its terminal) or the desktop's default application."""
            link = link.strip(".,:;'\"")
            argv = None
            if not _URL_RE.match(link):
                path, line = re.match(r"(.*?)(?::(\d+))?(?::\d+)?$", link).groups()
                tried = [os.path.abspath(os.path.join(base, os.path.expanduser(path)))
                         for base in (self.agent.cwd if self.agent else "", os.getcwd()) if path]
                link = next(filter(os.path.exists, tried), "")
                if not link:
                    return
                if os.path.isfile(link) and os.environ.get("TERM_PROGRAM") == "vscode" and shutil.which("code"):
                    argv = ["code", "-g", f"{link}:{line or 1}"]
            try:
                if _IS_WINDOWS and argv is None:
                    os.startfile(link)
                else:
                    subprocess.Popen(argv or ["open" if sys.platform == "darwin" else "xdg-open", link],
                                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL, start_new_session=True)
                self.notify(f"Opening {link}", timeout=2)
            except OSError as exc:
                self.notify(f"Could not open {link}: {exc}", severity="error", timeout=4)

        def action_zoom(self) -> None:
            if self.screen.maximized is not None:
                self.screen.minimize()
                return
            panes = (OutputLog, ShellWidget, StatusPane, HelpPane, SwarmPane, SubagentPane)
            chain = self.focused.ancestors_with_self if self.focused else ()
            self.screen.maximize(next((w for w in chain if isinstance(w, panes)), self.agent_log), container=False)

        def action_todos(self) -> None:
            """Slide the full task list open under the agent log, or shut again."""
            panel = self.query_one(TodoPanel)
            if panel.shown:
                panel.hide()
            elif self.agent.todos:
                panel.show(list(self.agent.todos))

        def action_escape(self) -> None:
            """Esc slides the task list shut, or rolls up the diff open on the Status tab; else, pressed twice
            within a second in the prompt, it empties the prompt (Ctrl+Z brings the text back)."""
            panel, prompt, armed = self.query_one(TodoPanel), self.prompt, self._escape_armed
            self._escape_armed = 0.0
            if panel.shown:
                panel.hide()
            elif self.tab.pane == "status" and self.tab.status.close_diff():
                pass
            elif self.focused is prompt and prompt.text:
                if time.monotonic() - armed < 1:
                    prompt.clear()
                    self.notify("Prompt cleared: Ctrl+Z brings it back.", timeout=2)
                else:
                    self._escape_armed = time.monotonic()
                    self.notify("Esc again clears the prompt.", timeout=1)

        def sync_todo_panel(self, todos: list | None = None) -> None:
            """Keep an open task list in step with the current tab's (closed when it has none)."""
            panel, todos = self.query_one(TodoPanel), list(self.agent.todos if todos is None else todos)
            if panel.shown:
                panel.set_items(todos) if todos else panel.hide()

        def action_clear(self) -> None:
            now = time.monotonic()
            if now - self._last_clear < 2:
                self._last_clear = 0.0
                self._clear_conversation()
            else:
                self._last_clear = now
                self.notify("Press F8 again to clear the conversation.", timeout=2)

        def action_pause(self, resume: bool = False) -> None:
            """/pause: hold the agent after its current step, /pause again or /resume to go on."""
            tab = self.tab
            if not tab.busy():
                self.notify("The agent is not running.", timeout=2)
            elif resume or tab.agent.paused:
                held = tab.agent.paused
                tab.agent.pause(False)  # (with those paused one by one)
                if held:
                    tab.set_phase("thinking")
            else:
                tab.agent.pause()
                self.agent_log.write_line("Pausing after the current step… (/pause again or /resume to go on; "
                                          "messages you type now are delivered on resume)", "#ffd75f")
            tab.swarm_pane._next = tab.subagent_pane._next = 0.0  # (their marks and buttons change at once)

        def action_stop(self) -> None:
            if self.tab.busy():
                self.agent_log.write_line("Stopping the agent…", "#ffd75f")
                self.tab.stop()
            else:
                self.notify("The agent is not running.", timeout=2)

        def action_interrupt(self) -> None:
            self.action_stop() if self.tab.busy() else self.action_quit(ask_idle=True)

        def action_quit(self, ask_idle: bool = False) -> None:
            """Quit; ask first when that stops a running agent (or for a Ctrl+C,
            easily pressed once too often). The quit key again while asking quits."""
            if self._shutting_down:
                return
            running = sum(tab.busy() for tab in self.tabs)
            if isinstance(self.screen, QuitScreen) or not (running or ask_idle):
                self.shutdown()
            else:
                self.push_screen(QuitScreen(running), lambda yes: self.shutdown() if yes else None)

        def shutdown(self) -> None:
            """Stop every agent, save the sessions and the history, exit."""
            if self._shutting_down:
                return
            self._shutting_down = True
            for tab in self.tabs:
                tab.agent.request_stop()
            deadline = time.monotonic() + 3
            for tab in self.tabs:
                if tab.thread is not None:
                    tab.thread.join(timeout=max(0.05, deadline - time.monotonic()))
            self.save_sessions("tui_shutdown")
            self.history.close()
            self.exit()

    # TempleOS skin (the default; --norton runs CommanderApp's own) -----------------------------------------------------
    # The 16 TempleOS colors, by index: BLACK BLUE GREEN CYAN RED PURPLE BROWN LTGRAY
    # DKGRAY LTBLUE LTGREEN LTCYAN LTRED LTPURPLE YELLOW WHITE.
    _TOS_HEX = ("000000", "0000aa", "00aa00", "00aaaa", "aa0000", "aa00aa", "aa5500", "aaaaaa",
                "555555", "5555ff", "55ff55", "55ffff", "ff5555", "ff55ff", "ffff55", "ffffff")
    # What the filter paints: each color with its lowest bit flipped (the same to the eye), so a second
    # pass (the screen under a pop-up is filtered again) recognizes and keeps it.
    _TOS_OUT = {"%s%02x" % (h[:4], int(h[4:], 16) ^ 1): i for i, h in enumerate(_TOS_HEX)}
    _TOS_DARK = {0, 1, 2, 3, 4, 5, 6, 8, 9}  # backgrounds that take the light variant of a text color
    # Temple Agent's own colors as backgrounds, and as text color families (dark, light variant).
    # Markers (matched loosely: a pop-up dims the screen under it a little): #140000 is a true black, as
    # Temple Agent's #000000 turns white, #000014 border lines are blue on white, #001400 is the
    # blinking Prompt title (blue on white, then white on blue) and #140014 the text cursor (black, then yellow).
    _TOS_BG = {"12488b": 15, "0b2f5e": 15, "123f78": 15, "1d5a9e": 15, "000000": 15, "06989a": 15,
               "5fd7ff": 3, "5fd787": 2, "af0000": 4, "87d7ff": 14, "ffd75f": 14, "1f5fa8": 7, "8a6d1f": 6}
    _TOS_FAMILY = {"text": (1, 15), "gray": (8, 7), "blue": (1, 15), "cyan": (3, 11), "green": (2, 10),
                   "red": (4, 12), "purple": (5, 13), "yellow": (6, 14)}
    _TOS_FG = {**dict.fromkeys(("e5e5e5", "f2f2f2", "ffffff", "d0d0d0", "c8d0e0", "d7d7ff", "000000"), "text"),
               **dict.fromkeys(("b2b28a", "8fa8cc", "6f8fc0", "8a9bb8", "4f74b3", "8fb3e0"), "gray"),
               **dict.fromkeys(("ffd7af", "d7af5f", "8a6d1f"), "yellow"),
               "ffff5f": "green", "ffd75f": "purple", "87d7ff": "blue", "5fd7ff": "cyan"}
    _TOS_BLINK = {"ff8787", "ff5f5f", "af0000"}  # Temple Agent's warning reds: they blink, as in TempleOS

    class _TosBlink:
        """The blink phase, the ids of the styles that blink (others are equal to them: the Prompt title is
        plain blue half of the time) and the rows of each widget last painted with one."""
        on, styles, rows = False, set(), {}

    _TOS_COLORS = [Color.parse("#" + h) for h in sorted(_TOS_OUT, key=_TOS_OUT.get)]
    _tos_cache: dict = {}

    def _tos_hex(color) -> str | None:
        if color is None or color.is_default:
            return None
        r, g, b = color.get_truecolor()
        if g < 5 and abs(r + b - 20) < 6 and min(r, b) < 5:  # a marker
            return "black" if r > b else "border"
        if r < 5 and b < 5 and abs(g - 20) < 6:
            return "blinktitle"
        if g < 5 and abs(r - 20) < 6 and abs(b - 20) < 6:
            return "cursor"
        return "%02x%02x%02x" % (r, g, b)

    def _tos_family(rgb: str) -> str:
        r, g, b = (int(rgb[i:i + 2], 16) for i in (0, 2, 4))
        hi, lo = max(r, g, b), min(r, g, b)
        if hi - lo < 40:
            return "gray" if 60 <= hi <= 200 else "text"
        hue = (60 * ((g - b) / (hi - lo) % 6) if hi == r else
               60 * ((b - r) / (hi - lo) + 2) if hi == g else 60 * ((r - g) / (hi - lo) + 4))
        return next(name for top, name in ((20, "red"), (70, "yellow"), (160, "green"), (200, "cyan"),
                                           (260, "blue"), (330, "purple"), (360, "red")) if hue < top)

    def _tos_bg(rgb: str | None) -> int:
        """The TempleOS background for *rgb*: windows are white, accents keep their hue."""
        if rgb is None:
            return 15
        if rgb in _TOS_OUT:
            return _TOS_OUT[rgb]
        if rgb in _TOS_BG:
            return _TOS_BG[rgb]
        if rgb in _TOS_HEX:
            return _TOS_HEX.index(rgb)
        r, g, b = (int(rgb[i:i + 2], 16) for i in (0, 2, 4))
        hi, lo = max(r, g, b), min(r, g, b)
        if hi - lo < 40:
            return 7 if 110 <= hi <= 200 else 15
        dark, light = _TOS_FAMILY[_tos_family(rgb)]
        return light if lo > 150 else dark

    def _tos_fg(rgb: str | None, bg: int, link: bool) -> int:
        """The TempleOS text color for *rgb* on background *bg* (links are red, as in DolDoc)."""
        if rgb in _TOS_OUT:
            return _TOS_OUT[rgb]
        if rgb is not None and rgb not in _TOS_FG and rgb in _TOS_HEX:
            return _TOS_HEX.index(rgb)
        family = "text" if rgb is None else _TOS_FG.get(rgb) or _tos_family(rgb)
        if link and family in ("blue", "cyan"):
            family = "red"
        dark, light = _TOS_FAMILY[family]
        return light if bg in _TOS_DARK else dark

    def _tos_style(style: Style | None, base: str | None) -> Style:
        """The style repainted (one that blinks is added to _TosBlink.styles)."""
        key = (style, base, _TosBlink.on)
        out = _tos_cache.get(key)
        if out is None:
            style = style or Style()
            text, back = _tos_hex(style.color), _tos_hex(style.bgcolor) or base
            blink = text in _TOS_BLINK or back in _TOS_BLINK or text == "blinktitle" or back == "cursor"
            if style.reverse:  # map what shows (the text color is the cell's background), then un-reverse
                text, back = back, text or "0000aa"
            bg = 0 if back in ("black", "cursor") else 15 if text == "border" else _tos_bg(back)
            fg = 0 if text == "black" else 1 if text in ("border", "blinktitle") else _tos_fg(text, bg, bool(style.underline))
            if blink and _TosBlink.on:  # TempleOS blinks by swapping the text and background colors
                fg, bg = (15, 1) if text == "blinktitle" else (1, 14) if back == "cursor" else (bg, fg)
            out = style + Style(color=_TOS_COLORS[fg], bgcolor=_TOS_COLORS[bg], reverse=False)
            if len(_tos_cache) > 8192:
                _tos_cache.clear()
                _TosBlink.styles.clear()
            _tos_cache[key] = out
            if blink:
                _TosBlink.styles.add(id(out))
        return out

    from textual.filter import LineFilter

    class TempleFilter(LineFilter):
        """Repaints every cell in the TempleOS palette: blue text on white windows."""

        def apply(self, segments: list[Segment], background) -> list[Segment]:
            base = "%02x%02x%02x" % background.rgb if background is not None and background.a else None
            return [Segment(text, _tos_style(style, base), control) for text, style, control in segments]

    # A pane (by widget id) -> its name on its left border.
    _TOS_LABELS = {"agent-log": "agent", "console-log": "tools", "shell-widget": "term", "status-pane": "status",
                   "help-pane": "help", "swarm-pane": "swarm", "subagent-pane": "subagents"}
    _widget_render_lines = Widget.render_lines

    def _tos_render_lines(widget, crop) -> list:
        """Widget.render_lines, plus the pane's name down its left border, a letter a row (TempleOS), noting
        the rows that blink."""
        strips = _widget_render_lines(widget, crop)
        if not isinstance(widget, ModalScreen):  # (it paints the screen under it, whose widgets are noted already)
            blinking = {crop.y + i for i, strip in enumerate(strips) if any(id(seg.style) in _TosBlink.styles for seg in strip)}
            if blinking or widget in _TosBlink.rows:
                _TosBlink.rows[widget] = _TosBlink.rows.get(widget, set()) - {*crop.line_range} | blinking
        label = _TOS_LABELS.get((widget.id or "").rpartition("-")[0])
        if label and crop.x == 0 and widget.styles.border_left[0] not in ("", "none", "hidden"):
            style = Style(bold=True, color=_TOS_COLORS[0], bgcolor=_TOS_COLORS[15])
            label = label[:max(0, widget.outer_size.height - 2)]
            for i, strip in enumerate(strips):
                if 1 <= crop.y + i <= len(label):
                    strips[i] = Strip.join([Strip([Segment(label[crop.y + i - 1], style)], 1), strip.crop(1)])
        return strips

    from textual.scrollbar import ScrollBar, ScrollBarRender

    class TempleScrollBar(ScrollBarRender):
        """The scroll bar: a yellow cell with a blue square in it, on the track (TempleOS marks the spot)."""

        @classmethod
        def render_bar(cls, size: int = 25, virtual_size: float = 50, window_size: float = 20, position: float = 0,
                       thickness: int = 1, vertical: bool = True, back_color=None, bar_color=None) -> Segments:
            blank, size = " " * (thickness if vertical else 1), int(size)
            up, down = ({"@mouse.down": "scroll_up"}, {"@mouse.down": "scroll_down"})
            at = size  # no thumb when there is nothing to scroll
            if size and window_size and virtual_size > window_size:
                at = round((size - 1) * min(1.0, max(0.0, position / (virtual_size - window_size))))
            segments = ([Segment(blank, Style(bgcolor=back_color, meta=up))] * min(at, size)
                        + [Segment("▪".center(len(blank)), Style(color="#0000aa", bgcolor="#ffff55",
                                                                 meta={"@mouse.down": "grab"}))] * (at < size)
                        + [Segment(blank, Style(bgcolor=back_color, meta=down))] * max(0, size - at - 1))
            if vertical:
                return Segments(segments, new_lines=True)
            return Segments((segments + [Segment.line()]) * thickness, new_lines=False)

    _B, _W, _G, _Y = "#0000AA", "#FFFFFF", "#AAAAAA", "#FFFF55"  # BLUE, WHITE, LTGRAY, YELLOW
    _L = _W  # the panes' frames, tab rows and scroll bars (only the status line is BLUE)
    _K = "#000014"  # border lines: blue on white
    _TEMPLE_CSS = f"""
    Screen {{ background: {_W} !important; }}
    * {{ scrollbar-background: {_L} !important; scrollbar-background-hover: {_L} !important;
        scrollbar-background-active: {_L} !important; }}
    ModalScreen {{ background: transparent !important; }}
    #status-bar {{ dock: top; background: {_B} !important; color: {_W} !important; }}
    #fkeys, StatusPane .head, SubagentPane .head {{ background: {_W} !important; }}
    #agent-tabs, #tabs {{ background: {_L} !important; color: {_B} !important; }}
    Splitter {{ background: {_L} !important; color: {_K} !important; }}
    Splitter:hover, Splitter.-drag {{ color: {_B} !important; background: {_Y} !important; }}
    #panels.-joined #agent-stack > OutputLog {{ border-right: none !important; }}
    #panels.-joined #switcher > * {{ border-left: none !important; }}
    OutputLog, ShellWidget, StatusPane, HelpPane, SwarmPane, SubagentPane, PromptArea, FindBar {{
        background: {_W} !important; color: {_B} !important; border: double {_K} !important; }}
    OutputLog, ShellWidget, StatusPane, HelpPane, SwarmPane, PromptArea, FindBar, TodoPanel, #switcher-box, #models,
    #approval, #quit, #search, #settings, #help, #undo, #sessions {{ border-title-color: {_B} !important;
        border-title-background: {_L} !important; border-title-style: bold !important;
        border-subtitle-color: {_B} !important; border-subtitle-background: {_L} !important; }}
    PromptArea {{ border-title-color: #001400 !important; }}
    OutputLog:focus, ShellWidget:focus, StatusPane:focus-within, HelpPane:focus, SwarmPane:focus-within,
    PromptArea:focus, SubagentPane:focus-within, ContextScreen OutputLog {{ border: double {_K} !important; }}
    ChatBox, ChatBox:focus {{ border: none !important; border-top: double {_K} !important;
        border-title-color: {_B} !important; }}
    StatusPane OutputLog, StatusPane OutputLog:focus {{ border: none !important; }}
    SubagentPane OutputLog, SubagentPane OutputLog:focus {{ border: none !important;
        border-top: double {_K} !important; }}
    PromptArea .text-area--cursor-line {{ background: {_W} !important; }}
    PromptArea .text-area--cursor, Input > .input--cursor {{ background: #140014 !important;
        color: {_W} !important; }}
    PromptArea .text-area--placeholder {{ color: {_G} !important; }}
    HelpPane .url:hover {{ background: {_Y} !important; }}
    TodoPanel, #switcher-box, #models, #approval, #quit, #search, #settings, #help, #undo, #sessions {{
        background: {_G} !important; color: {_B} !important; border: double {_K} !important; }}
    #approval-cmd {{ background: {_W} !important; }}
    #approval-said {{ display: none !important; }}
    OptionList, OptionList:focus {{ background: {_G} !important; color: {_B} !important; }}
    OptionList > .option-list--option-highlighted {{ background: {_B} !important; color: {_W} !important; }}
    OptionList > .option-list--option-hover {{ background: {_Y} !important; }}
    Input, #settings Input, #settings Input:focus {{ background: {_W} !important; color: {_B} !important; }}
    Input {{ border: double {_B} !important; }}
    #settings Input {{ border: none !important; }}
    Button {{ background: {_G} !important; color: {_B} !important; border: double {_B} !important;
        text-style: bold !important; }}
    Button:hover {{ background: {_Y} !important; }}
    Button:focus {{ background: {_B} !important; color: {_W} !important; }}
    """

    class TempleApp(CommanderApp):
        """Temple Agent in TempleOS clothes (the default look): white windows with blue
        text in double-line borders (blue on white), grey pop-ups, and the status
        line on top (WHITE on BLUE) led by the date and time, as TempleOS draws it."""

        CSS = CommanderApp.CSS + _TEMPLE_CSS
        TEMPLEOS = True

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._phases = TempleFilter(), TempleFilter()  # (lines keep what each filter made of them)
            self._filters.append(self._phases[0])
            ScrollBar.renderer = TempleScrollBar
            Widget.render_lines = _tos_render_lines
            self.theme = "textual-light"

        def on_mount(self) -> None:  # (Textual runs CommanderApp.on_mount as well)
            self.set_interval(0.25, self._blink)  # TempleOS blinks at 2.5 Hz: a little slower here (2 Hz)

        def _blink(self) -> None:
            """The text cursor alternates black and yellow instead of hiding; red warnings and the Prompt title
            blink. Not while another window has the focus."""
            if isinstance(self.focused, (TextArea, Input)):
                self.focused.cursor_blink = False
            if not (self.app_focus or _TosBlink.on):
                return
            _TosBlink.on = not _TosBlink.on
            self._filters[-1] = self._phases[_TosBlink.on]
            painted, _TosBlink.rows = _TosBlink.rows, {}  # (painting a row notes it again while it blinks)
            for widget, rows in painted.items():
                if widget.is_attached and rows:
                    widget.refresh(*(Region(0, y, widget.outer_size.width, 1).translate(-widget.content_offset)
                                     for y in rows))


# --- Startup ----------------------------------------------------------------------

def _system_read_paths() -> list[str]:
    """What stays readable under --sandbox-read so programs still run: binaries and libraries,
    this agent's Python, name resolution, TLS certificates, users, time zones and git's config
    (git refuses to run when a config file exists but cannot be read)."""
    home = os.path.expanduser("~")
    etc = ("ld.so.cache", "ld.so.conf", "ld.so.conf.d", "nsswitch.conf", "host.conf", "resolv.conf", "hosts",
           "gai.conf", "services", "protocols", "passwd", "group", "localtime", "ssl", "ca-certificates", "pki",
           "crypto-policies", "mime.types", "gitconfig")
    return ["/usr", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/libx32", "/proc", "/sys", "/dev",
            *(os.path.join("/etc", name) for name in etc), sys.prefix, sys.base_prefix, sys.exec_prefix,
            sys.base_exec_prefix, *sys.path[1:], os.path.abspath(__file__),  # sys.path[0]: the script's folder
            os.path.join(home, ".gitconfig"),
            os.path.join(os.environ.get("XDG_CONFIG_HOME") or os.path.join(home, ".config"), "git")]


def _custom_limits(read, write, ports) -> bool:
    """Whether any --sandbox-read/-write/-allow-ports/-disable-network limit applies (None: not given)."""
    return not (read is None and write is None and ports is None)


def _landlock(read: list[str] | None, write: list[str], signals: bool = True):
    """A Landlock ruleset (py-landlock), not applied yet: execution anywhere; reads anywhere, or only from
    *read*, *write* and _system_read_paths(); writes only to *write* and /dev (PTYs need /dev, /dev/pts).
    Without *signals*, only processes started under it can be signalled (kill, pkill)."""
    from py_landlock import AccessFs, Landlock, Scope
    file_rights = AccessFs.EXECUTE | AccessFs.READ_FILE | AccessFs.WRITE_FILE | AccessFs.TRUNCATE | AccessFs.IOCTL_DEV
    ll = Landlock(strict=False).allow_execute("/").allow_all_network()
    ll = ll.allow_all_scope() if signals else ll.allow_scope(Scope.ABSTRACT_UNIX_SOCKET)

    def allow(paths: list[str], access) -> None:  # a file takes only the rights that apply to files
        for path in paths:
            if os.path.exists(path):
                ll.add_path_rule(path, access=access if os.path.isdir(path) else access & file_rights)
    allow(["/"] if read is None else [*read, *write, *_system_read_paths()], AccessFs.READ_FILE | AccessFs.READ_DIR)
    allow([*write, "/dev", "/dev/pts"], AccessFs.WRITE_FILE | AccessFs.TRUNCATE | AccessFs.MAKE_REG  # (sockets: tmux,
          | AccessFs.MAKE_DIR | AccessFs.MAKE_SYM | AccessFs.MAKE_SOCK | AccessFs.MAKE_FIFO  # browsers; REFER: renames
          | AccessFs.REFER | AccessFs.REMOVE_FILE | AccessFs.REMOVE_DIR)                     # between directories)
    ll.add_path_rule("/dev", "/dev/pts", "/dev/tty", access=AccessFs.IOCTL_DEV)
    return ll


def _write_only_to(path: str) -> int | None:
    """A Landlock ruleset (an fd, close-on-exec), not applied yet: a process under it (on top of any other
    sandbox) writes only to the directory *path* and the terminal (/dev/null, /dev/tty, /dev/pts), and
    signals only the processes it starts. A read-only agent's commands apply it. None without Landlock."""
    try:
        from py_landlock import AccessFs, Scope
        from py_landlock.abi import get_supported_fs, get_supported_scope
        from py_landlock.landlock_sys import PathBeneathAttr, RulesetAttr, add_rule, create_ruleset, get_abi_version
        abi = get_abi_version()
        writes = int(get_supported_fs(abi)) & ~int(AccessFs.EXECUTE | AccessFs.READ_FILE | AccessFs.READ_DIR
                                                   | AccessFs.IOCTL_DEV)
        fd = create_ruleset(RulesetAttr(writes, 0, int(get_supported_scope(abi)) & int(Scope.SIGNAL)))
    except Exception:  # (not Linux, no py-landlock, a kernel without Landlock)
        return None
    try:
        for target in (path, "/dev/null", "/dev/tty", "/dev/pts"):
            if target == path or os.path.exists(target):
                rule = os.open(target, os.O_PATH | os.O_CLOEXEC)
                try:  # (a device takes only file rights)
                    add_rule(fd, PathBeneathAttr(writes if target == path
                                                 else writes & int(AccessFs.WRITE_FILE | AccessFs.TRUNCATE), rule))
                finally:
                    os.close(rule)
    except Exception:
        os.close(fd)
        return None
    return fd


def enable_sandbox(read: list[str] | None = None, write: list[str] | None = None,
                   ports: list[int] | None = None) -> tuple[bool, str]:
    """Apply a Landlock sandbox (Linux, py-landlock): writes only to *write* (default: the cwd
    and /tmp) and /dev (PTYs need /dev and /dev/pts); reads anywhere, or only from *read*, the
    write paths and _system_read_paths(); execution anywhere. *ports* (a list, maybe empty)
    limits the TCP connections of the agent's commands, not of this process, which must reach
    the endpoint (Landlock filters ports, not hosts): see _confine_command. Best effort on older
    kernels, except that *ports* needs Linux 6.7. Returns (enabled, message)."""
    global _confine_command
    if sys.platform != "linux":
        return False, "[SANDBOX] Not running on Linux; no OS-level sandbox applied"
    try:
        from py_landlock import AccessNet
        from py_landlock.landlock_sys import NetPortAttr, RulesetAttr, add_rule, create_ruleset, restrict_self
    except ImportError:
        return False, "[SANDBOX] py-landlock not installed; running unsandboxed"
    custom = _custom_limits(read, write, ports)
    write = [os.getcwd(), "/tmp"] if write is None else write
    try:
        ll = _landlock(read, write)
        if ports is not None and ll.abi_version < 4:
            return False, "[SANDBOX] Landlock on this kernel cannot restrict the network (it needs Linux 6.7)"
        ll.apply()
        if ports is not None:  # connections only: binding a port (running a server) stays allowed
            fd = create_ruleset(RulesetAttr(0, AccessNet.CONNECT_TCP, 0))
            for port in ports:
                add_rule(fd, NetPortAttr(AccessNet.CONNECT_TCP, port))
            _confine_command = lambda: restrict_self(fd, None)  # noqa: E731
    except Exception as exc:
        return False, f"[SANDBOX] Failed to enable Landlock sandbox: {exc}"
    if not custom:
        return True, "[SANDBOX] OS-level Landlock sandbox enabled (writes restricted to current directory, /tmp and /dev)"
    net = ("commands cannot open TCP connections" if ports == [] else "network unrestricted" if ports is None
           else f"commands connect only to TCP port{'s' * (len(ports) > 1)} {', '.join(map(str, ports))}")
    reads = "anywhere" if read is None else f"from {', '.join(read)}, the write paths and system files"
    return True, f"[SANDBOX] OS-level Landlock sandbox enabled: writes to {', '.join(write)} and /dev; reads {reads}; {net}"


def _sandbox_paths(parser, option: str, spec: str | None) -> list[str] | None:
    """--sandbox-read/--sandbox-write: ':'-separated existing paths, made absolute, after the current
    directory (which holds the session file)."""
    if spec is None:
        return None
    paths = list(dict.fromkeys([os.getcwd(), *(os.path.abspath(os.path.expanduser(p.strip()))
                                               for p in spec.split(":") if p.strip())]))
    for path in paths:
        if not os.path.exists(path):
            parser.error(f"{option}: {path} does not exist")
    return paths


def _sandbox_ports(parser, spec: str | None) -> list[int] | None:
    """--sandbox-allow-ports: ','-separated TCP port numbers."""
    if spec is None:
        return None
    items = [item.strip() for item in spec.split(",") if item.strip()]
    for item in items:
        if not item.isdigit() or not 0 < int(item) < 65536:
            parser.error(f"--sandbox-allow-ports takes TCP port numbers such as 443,80 (Landlock filters "
                         f"connections by port, not by host): {item!r}")
    return sorted({int(item) for item in items})


def _enable_windows_console_vt() -> None:
    """Turn on ANSI escape processing in a classic Windows console (best effort)."""
    if os.name != "nt":
        return
    import ctypes
    with contextlib.suppress(Exception):
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        handle = kernel32.GetStdHandle(-11)  # STD_OUTPUT_HANDLE
        mode = ctypes.c_uint32()
        if kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            kernel32.SetConsoleMode(handle, mode.value | 0x0004)  # ENABLE_VIRTUAL_TERMINAL_PROCESSING


def list_models(api_base: str, api_key: str) -> list[str]:
    """The model ids an OpenAI-compatible endpoint lists (GET /models), sorted."""
    client = _client(api_key=api_key, base_url=api_base.rstrip("/"), timeout=15)
    return sorted({m.id for m in client.models.list() if getattr(m, "id", None)}, key=str.lower)


def _listed_models(parser, option: str, api_base: str, api_key: str) -> list[str]:
    """The models that *api_base* lists, asked because *option* was not given (none: a usage error)."""
    needed = f"{option} is required (or set $AIC_{option[2:].replace('-', '_').upper()})"
    print(f"[MODEL] No {option} given: asking {api_base} for its models...", file=sys.stderr)
    try:
        models = list_models(api_base, api_key)
    except Exception as exc:
        parser.error(f"{needed}: could not list the models of {api_base} ({_describe_error(exc)})")
    if not models or len(models) > 1 and option != "--model":
        parser.error(f"{needed}: {api_base} lists {', '.join(models) or 'no models'}")
    return models


def _model_from_server(args, parser) -> str:
    """No --model: the endpoint's only model, or the user's pick of its models.
    The TUI asks in a dialog (it gets args.model_choices; "" is returned)."""
    models = _listed_models(parser, "--model", args.api_base, args.api_key)
    if len(models) == 1:
        return models[0]
    saved = (read_session_file(args.session_file)[0] or {}).get("model") if args.session_file else None
    args.model_preferred = saved if saved in models else ""  # the model of the session this resumes
    if not args.nogui:
        args.model_choices = models
        return ""
    if args.json or not sys.stdin.isatty():
        parser.error(f"--model is required (or set $AIC_MODEL); {args.api_base} lists: {', '.join(models)}")
    return _ask_model(models, args.model_preferred)


def _ask_model(models: list[str], preferred: str = "") -> str:
    """--nogui: pick a model in the terminal, by number or name (Enter: *preferred*)."""
    for i, model in enumerate(models, 1):
        print(f"{i:4}  {model}{'  (last used)' if model == preferred else ''}")
    while True:
        try:
            answer = input(f"Model [1-{len(models)}{', Enter: ' + preferred if preferred else ''}]: ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            sys.exit("No model chosen.")
        if answer.isdigit() and 1 <= int(answer) <= len(models):
            return models[int(answer) - 1]
        if answer in models or (not answer and preferred):
            return answer or preferred


def agent_from_args(args, sink: EventSink, **settings) -> TempleAgent:
    """An agent configured by the command line (a TUI tab, or the --nogui run)."""
    agent = TempleAgent(
        api_base=args.api_base, model=args.model, api_key=args.api_key, auto_approve=args.auto_approve,
        show_thinking=not args.no_thinking, command_timeout=args.timeout, max_prompt_len=args.max_prompt_len,
        max_output_bytes=args.max_output_bytes, debug=args.debug, sink=sink, max_steps=args.max_steps,
        compress_algorithm="truncate" if args.fast else args.compress_alg, compress_target=args.compress_target,
        fast=args.fast, reasoning_effort=args.reasoning_effort, sandbox_enabled=args.sandbox_enabled,
        sandbox_write_dir=args.sandbox_write_dir, sandbox_read=getattr(args, "sandbox_read", None),
        sandbox_write=getattr(args, "sandbox_write", None), sandbox_ports=getattr(args, "sandbox_ports", None),
        verify_command=args.verify,
        auto_approve_reads=not args.confirm_reads, ask_user=getattr(args, "ask", False),
        time_limit=getattr(args, "time_limit", 0) or 0, result_format=getattr(args, "result_format", None) or "",
        no_approver=getattr(args, "no_approver", False), plan_mode=getattr(args, "plan", False),
        subagents=getattr(args, "subagents", "on") != "off", **settings)
    agent.max_tokens = getattr(args, "max_tokens", None) or agent.max_tokens
    agent.mcp = getattr(args, "mcp", None)
    agent.sampling.update({k: getattr(args, k) for k in _SAMPLING if hasattr(args, k)})
    for key in ("agents_api_base", "agents_model", "agents_api_key"):
        setattr(agent, key, getattr(args, key, None) or "")
    return agent


def _start_steering(args, agent: TempleAgent, sink: EventSink) -> _InputRouter | None:
    """--nogui: steering messages from the input (a terminal, or a pipe with --steer); None without."""
    if _IS_WINDOWS or args.no_approver or sys.stdin is None:
        return None  # (Windows: select() cannot watch a console)
    try:
        fd = sys.stdin.fileno()
        if not (args.steer or os.isatty(fd)):
            return None
    except (OSError, ValueError):
        return None

    def steer(text: str) -> None:
        try:
            action, to, said = agent.order(text) or ("message", [], text)
        except ValueError as exc:
            sink.emit("LOG", {"text": f"[STEER] {exc}", "style": "yellow"})
            return
        if action != "message":
            sink.emit("LOG", {"text": f"[STEER] {_order_line(action, to)}", "style": "yellow"})
            return
        if not to:
            agent.inject_suggestion(text)
        sink.emit("SUGGESTION_QUEUED", {"text": said, **({"to": to} if to else {})})

    router = sink.router = _InputRouter(fd, steer)
    router.on_close = lambda: agent.direct("resume", [  # (what the user paused: nobody could resume it)
        paused for paused in (agent, *agent.team().values()) if paused.paused and paused.paused_by != "you"])
    sink.emit("LOG", {"style": "dim", "text": "[STEER] Type a message and press Enter: the agent reads it at its "
                      "next step" + (" (while a command runs, lines go to the command: start one with /steer to "
                                     "steer the agent instead)" if router.tty else "") + ". @NAME text writes to a "
                      "subagent; /stop, /pause and /resume act on the agent, or on a subagent with its NAME."})
    return router


def _on_signals(handler) -> None:
    """Route SIGTERM and SIGHUP (where they exist) to *handler*."""
    for sig in (getattr(signal, "SIGTERM", None), getattr(signal, "SIGHUP", None)):
        if sig is not None:
            with contextlib.suppress(ValueError, OSError, RuntimeError):
                signal.signal(sig, handler)


def _prog() -> str:
    """How the user started us, for examples: temple-agent, python3 temple.py, or a launcher's $AIC_PROG."""
    if os.environ.get("AIC_PROG"):
        return os.environ["AIC_PROG"]
    name = os.path.basename(sys.argv[0] or "temple-agent")
    return f"python3 {name}" if name.endswith(".py") else name


def _examples(prog: str) -> str:
    runs = [(f"{prog}", "the TUI: type tasks in its prompt"),
            (f'{prog} "add tests for utils.py"', "the TUI, starting on that task"),
            (f"{prog} --norton", "the TUI with the Norton Commander look (TempleOS is the default)"),
            (f'{prog} --nogui "summarize this repo"', "plain terminal output; asks before each command"),
            (f'{prog} --nogui --auto-approve --loop PROMPT.md --verify "make test"',
             "repeat a task file until the check passes"),
            (f"cat task.md | {prog} --json --auto-approve > events.jsonl", "JSON events, for scripts")]
    width = max((len(cmd) for cmd, _ in runs if len(cmd) <= 44), default=4)  # a long name: each on its own line
    runs = "\n".join(f"  {cmd.ljust(width)}   {what}" if len(cmd) <= width else f"  {cmd}\n  {'':{width}}   {what}"
                     for cmd, what in runs)
    return f"""Connect it to any OpenAI-compatible endpoint (--api-base, --api-key):

  OpenAI
    {prog} --api-base https://api.openai.com/v1 --api-key sk-... --model MODEL
  OpenRouter (and other hosted APIs)
    {prog} --api-base https://openrouter.ai/api/v1 --api-key sk-or-... --model MODEL
  A local server: llama.cpp (port 8080), vLLM (8000), Ollama (11434), LM Studio (1234)
    {prog} --api-base http://localhost:8080/v1 --api-key none

  Without --model it asks the server for its models and lets you pick one.
  Or set them once, e.g. in ~/.bashrc, and just run {prog}:
    export AIC_API_BASE=https://api.openai.com/v1   (or OPENAI_BASE_URL)
    export AIC_API_KEY=sk-...                       (or OPENAI_API_KEY)
    export AIC_MODEL=MODEL

Then:
{runs}"""


def _quickstart(missing: list[str]) -> str:
    """What a run without an endpoint prints instead of a usage error."""
    prog = _prog()
    return (f"Temple Agent {__version__}: an AI agent that plans, runs shell commands and edits files in your "
            f"terminal.\n\nMissing: {' and '.join(missing)}.\n\n{_examples(prog)}\n\n"
            f"All options: {prog} --help\n")


def build_parser() -> argparse.ArgumentParser:
    """The command line (also listed on the TUI's Help tab)."""
    parser = argparse.ArgumentParser(
        prog=_prog(), formatter_class=argparse.RawDescriptionHelpFormatter,
        description="Temple Agent: an AI agent that plans, runs shell commands and edits files in your terminal, "
                    "through any OpenAI-compatible API.",
        epilog=f"{_examples(_prog())}\n\n--nogui exit status: 0 task complete, 1 error, 2 step/iteration limit "
               f"reached, 130 stopped.")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--api-base", default=os.environ.get("AIC_API_BASE") or os.environ.get("OPENAI_BASE_URL"),
                        help="API base URL (default: $AIC_API_BASE or $OPENAI_BASE_URL)")
    parser.add_argument("--model", default=os.environ.get("AIC_MODEL"),
                        help="Model name (default: $AIC_MODEL; without one, pick one of the models the server lists)")
    parser.add_argument("--api-key", default=None,
                        help="API key (default: $AIC_API_KEY or $OPENAI_API_KEY; prefer these: a key on the "
                             "command line is visible to every process, the agent's commands included)")
    parser.add_argument("--auto-approve", action="store_true", help="Auto-approve command execution")
    parser.add_argument("--confirm-reads", action="store_true",
                        help="Ask before read-only commands (ls, cat, grep, git status...) and read_file too")
    parser.add_argument("--ask", action="store_true",
                        help="Let the agent ask you questions (the ask_user tool): a question stops the run until "
                             "you answer, so leave it off for unattended runs (the TUI toggles it with /ask)")
    parser.add_argument("--plan", action="store_true",
                        help="Plan mode: the agent only reads and searches until you approve its plan (asked even "
                             "with --auto-approve), then implements it; unapproved, the plan is the result (the TUI "
                             "toggles it with /plan)")
    parser.add_argument("--subagents", choices=("on", "off"), default="on",
                        help="Let the agent hand side tasks to subagents with a fresh context of their own, run in "
                             "parallel (default: on; the TUI toggles it with /subagents)")
    parser.add_argument("--agents-api-base", default=os.environ.get("AIC_AGENTS_API_BASE"), metavar="URL",
                        help="A second endpoint, cheaper or faster, for subagents and swarm agents; the main agent and "
                             "a swarm's orchestrator stay on --api-base (default: $AIC_AGENTS_API_BASE; without one, "
                             "all use --api-base)")
    parser.add_argument("--agents-model", default=os.environ.get("AIC_AGENTS_MODEL"), metavar="MODEL",
                        help="The model of subagents and swarm agents (default: $AIC_AGENTS_MODEL, or the only one "
                             "that --agents-api-base lists); without --agents-api-base, another model of --api-base")
    parser.add_argument("--agents-api-key", default=None, metavar="KEY",
                        help="The API key for --agents-api-base (default: $AIC_AGENTS_API_KEY; prefer it, as for "
                             "--api-key). The main key is never sent to a second endpoint")
    parser.add_argument("--no-thinking", action="store_true", help="Hide thinking tokens from output")
    parser.add_argument("--timeout", type=_at_least(1), default=120, help="Command timeout in seconds (default: 120)")
    parser.add_argument("--max-prompt-len", type=_at_least(1), default=DEFAULT_MAX_PROMPT_LEN,
                        help=f"Maximum prompt length in tokens (default: {DEFAULT_MAX_PROMPT_LEN})")
    parser.add_argument("--max-tokens", type=_at_least(1), default=20000,
                        help="Maximum tokens per model reply, thinking included (default: 20000; at most half "
                             "of --max-prompt-len); also reserved out of --max-prompt-len. Raise it if big "
                             "edits get cut off")
    parser.add_argument("--max-output-bytes", type=_at_least(1), default=10240,
                        help="Maximum output bytes returned from a command (default: 10240); the command "
                             "is killed after printing 5x as much (and at least 1 MB)")
    parser.add_argument("--max-steps", type=_at_least(1), default=1000,
                        help="Maximum agent loop steps per request (default: 1000); near the end the model is "
                             "told to finish, and at the limit it answers in one last call without tools")
    parser.add_argument("--time-limit", type=_seconds, default=0, metavar="SECONDS",
                        help="Wall-clock limit of each request (default: 0, none), checked between steps: a "
                             "command or reply under way finishes first. In its last 15%% the model is told to "
                             "finish; at the limit it answers in one last call without tools, whose reply is the "
                             "result (exit code 2, as at --max-steps)")
    parser.add_argument("--result-format", choices=("text", "json"), default=None,
                        help="The task_complete summary is the run's result, for programs that read it (the "
                             "RESULT event, SHUTDOWN's result): 'text' asks for the complete result there instead "
                             "of a short report; 'json' also requires one JSON value, an object or an array (a "
                             "summary that is not is refused with the parse error, up to 3 times)")
    parser.add_argument("--debug", action="store_true", help="Dump the conversation history at every step")
    parser.add_argument("--nogui", action="store_true",
                        help="Plain CLI mode without the TUI (no session file unless --session is given)")
    parser.add_argument("--no-mouse", action="store_true",
                        help="TUI without mouse support, leaving selection and paste to the terminal")
    look = parser.add_mutually_exclusive_group()
    look.add_argument("--templeos", action="store_true",
                      help="TempleOS look: white windows, blue text, grey pop-ups, status line on top (the default)")
    look.add_argument("--norton", action="store_true", help="Norton Commander look: blue panels")
    parser.add_argument("--no-markdown", action="store_true",
                        help="TUI: show the agent's replies as they come, without rendering their markdown "
                             "(headings, emphasis, lists, code blocks, tables)")
    parser.add_argument("--disable-sandbox", action="store_true",
                        help="Disable the OS-level Landlock sandbox (Linux only)")
    parser.add_argument("--sandbox-read", metavar="PATHS", default=None,
                        help="Landlock: ':'-separated paths the agent may read (e.g. '/tmp:/etc'), besides the "
                             "current directory, the write paths and the system files programs need (/usr, /lib, "
                             "/proc, Python, ...) (default: read anywhere)")
    parser.add_argument("--sandbox-write", metavar="PATHS", default=None,
                        help="Landlock: ':'-separated paths the agent may write (e.g. '..:./dir1:/usr/src'), "
                             "besides the current directory, /dev and a private $TMPDIR removed at exit "
                             "(default: the current directory and /tmp)")
    network = parser.add_mutually_exclusive_group()
    network.add_argument("--sandbox-allow-ports", metavar="PORTS", default=None,
                         help="Landlock: ','-separated TCP ports the agent's commands may connect to, on any host "
                              "(e.g. '443,80,21'); Landlock filters ports, not hosts, and not UDP (DNS). The agent "
                              "itself still reaches the endpoint (default: all network)")
    network.add_argument("--sandbox-disable-network", action="store_true",
                         help="Landlock: the agent's commands cannot open TCP connections; the agent itself still "
                              "reaches the endpoint")
    parser.add_argument("--mcp-config", metavar="FILE", action="append", default=[],
                        help="A file naming MCP servers whose tools the agent may use, {\"mcpServers\": {NAME: "
                             "{\"command\": ..., \"args\": [...], \"env\": {...}} or {\"url\": ..., \"headers\": "
                             "{...}}}}, besides ~/.aic/mcp.json and this directory's .mcp.json (which asks first); "
                             "may be repeated. The servers run outside the sandbox")
    parser.add_argument("--no-mcp", action="store_true", help="Start no MCP servers")
    parser.add_argument("--compress-alg", default="context-compressor-llm", type=str.lower,
                        help="Context compression: 'context-compressor-llm' (default; LLM anchored summaries, "
                             "falls back to truncate when no summary can be made), 'eocc' (End-of-Conversation "
                             "Compaction: at 75%% of --max-prompt-len, large or small, the model writes a recap of "
                             "what the rest of the work needs and goes on from it in a fresh conversation) or "
                             "'truncate' (condense tool outputs, drop the oldest messages)")
    parser.add_argument("--compress-target", type=_fraction, default=0.4,
                        help="Fraction of the prompt budget kept after compressing (default: 0.4; eocc keeps only "
                             "its recap)")
    parser.add_argument("--fast", action="store_true",
                        help="Fast mode: 'truncate' compression and a smaller system prompt")
    parser.add_argument("--reasoning-effort", default=None, help="Reasoning effort (e.g. low, medium, high)")
    sampling = parser.add_argument_group("sampling", "Sent with every request; 'default' leaves one to the server "
                                         "(the TUI changes them with /settings)")
    for key, kind in _SAMPLING.items():
        value = lambda raw, kind=kind: _sampling_value(kind, raw)  # noqa: E731
        value.__name__ = kind.__name__  # argparse names the type in its errors
        sampling.add_argument("--" + key.replace("_", "-"), type=value, metavar="N",
                              default=_env_float("AIC_TEMPERATURE_TOOL", 0.7) if key == "temperature" else None,
                              help={"temperature": "Sampling temperature (default: $AIC_TEMPERATURE_TOOL or 0.7; "
                                                   "summaries use $AIC_TEMPERATURE_TEXT or 1.0)",
                                    "seed": "Random seed (default: the server's)"}.get(
                                  key, f"{key.replace('_', ' ').capitalize()} (default: the server's)"))
    parser.add_argument("--session", default=None,
                        help=f"Session file mirroring the conversation (default: ./{_SESSION_BASENAME}); "
                             f"rewritten after every step and reloaded on startup. Plain JSON: its "
                             f"\"messages\" array can be edited by hand. A second instance in the same "
                             f"directory uses {_SESSION_BASENAME}2, {_SESSION_BASENAME}3, ...")
    parser.add_argument("--no-session", action="store_true", help="Disable session persistence")
    parser.add_argument("--loop", metavar="FILE", default="",
                        help="Ralph loop: run the prompt in FILE (e.g. PROMPT.md) repeatedly, each iteration with a "
                             "fresh context and the file re-read, until the model signals LOOPCOMPLETE")
    parser.add_argument("--max-iterations", type=_at_least(0), default=10,
                        help="Maximum --loop iterations (default: 10; 0 = unlimited)")
    parser.add_argument("--verify", metavar="CMD", default="",
                        help="Command that must exit 0 before a completion signal is accepted (e.g. 'pytest -q'); "
                             "on failure its output goes back to the model")
    parser.add_argument("--json", action="store_true",
                        help="Emit every event as a JSON line on stdout (implies --nogui)")
    parser.add_argument("--swarm", type=_at_least(0), default=0, metavar="N",
                        help="Experimental: the first request goes to a swarm: an orchestrator agent designs a team "
                             "of up to N specialized agents that work on it in parallel, talking over a chat file, "
                             "and its answer joins the conversation. They write only in their private workspace, "
                             "work/swarm/<id>/, and /tmp. Later requests run normally; in the TUI, /swarm [N] TASK "
                             "starts another swarm")
    parser.add_argument("--swarm-timeout", type=_seconds, default=14400, metavar="SECONDS",
                        help="Wall-clock limit of each swarm agent (default: 14400, 4 hours)")
    parser.add_argument("--steer", action="store_true",
                        help="--nogui: steer from stdin even when it is not a terminal (from a terminal it always "
                             "does): a line answers an open approval or question, otherwise the agent reads it "
                             "at its next step; a line starting with /steer always steers (not on Windows)")
    parser.add_argument("request", nargs="*", help="Task request (--nogui reads it from stdin when piped)")
    return parser


def _reserve_session(args) -> None:
    """Reserve the session file before anything can fail; the lock lives as long
    as the process (the kernel drops it if the process dies)."""
    args.instance_number = 1
    if args.no_session or (args.nogui and not args.session):
        args.session_file = ""
        args.session_msg = ("[SESSION] Persistence disabled (--no-session)" if args.no_session
                            else "[SESSION] Persistence disabled (--nogui without --session)")
    else:
        args.session_file, args.instance_number = acquire_session_file(args.session)
        if not args.session_file:
            args.session_msg = "[SESSION] WARNING: could not lock a session file; running without persistence"
        elif args.instance_number > 1:
            args.session_msg = (f"[SESSION] WARNING: another Temple Agent instance is already using "
                                f"{_SESSION_BASENAME} in this directory; this instance uses "
                                f"{os.path.basename(args.session_file)} (instance {args.instance_number})")
        else:
            args.session_msg = f"[SESSION] Persisting session to {args.session_file}"


def _mcp_config(path: str) -> dict[str, dict]:
    """The servers that a configuration file names, in the form that Claude Code, Cursor and others share."""
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    servers = data.get("mcpServers") if isinstance(data, dict) else None
    if not isinstance(servers, dict) or not all(isinstance(server, dict) for server in servers.values()):
        raise ValueError('it does not have the form {"mcpServers": {"NAME": {"command": ...} or {"url": ...}}}')
    return {name: server for name, server in servers.items() if not server.get("disabled")}


def _mcp_allowed(path: str, servers: dict[str, dict], args) -> bool:
    """Whether the servers of a project's .mcp.json may run: they came with the project, so the user says so, now or
    for good (~/.aic/mcp-allowed.json then has a hash of them, by their file)."""
    store = os.path.join(os.path.expanduser("~"), ".aic", "mcp-allowed.json")
    here, digest = os.path.realpath(path), hashlib.sha256(json.dumps(servers, sort_keys=True).encode()).hexdigest()
    allowed = {}
    with contextlib.suppress(OSError, ValueError), open(store, encoding="utf-8") as f:
        allowed = json.load(f)
    allowed = allowed if isinstance(allowed, dict) else {}
    if allowed.get(here) == digest:
        return True
    if args.json or args.no_approver or sys.stdin is None or not sys.stdin.isatty():
        return False
    # (in plain ASCII: nothing in them can hide)
    rows = "".join(f"  {json.dumps(name)}: {json.dumps(server)}\n" for name, server in servers.items())
    print(f"This directory's .mcp.json names {_count(len(servers), 'MCP server')}: programs that give the agent more "
          f"tools. They run with all your rights, outside the sandbox:\n{rows}"
          f"Start them? [y]es / [n]o / [a]lways (until their definitions change): ", end="", file=sys.stderr,
          flush=True)
    try:
        answer = sys.stdin.readline().strip().lower()
    except KeyboardInterrupt:
        sys.exit(130)
    if answer in ("a", "always"):
        try:
            os.makedirs(os.path.dirname(store), exist_ok=True)
            write_session_file(store, {**allowed, here: digest})
        except OSError as exc:
            print(f"(It could not be remembered: {exc})", file=sys.stderr)
    return answer in ("y", "yes", "a", "always")


def _mcp_servers(parser: argparse.ArgumentParser, args, environ: dict[str, str]) -> McpServers | None:
    """The MCP servers of --mcp-config, ~/.aic/mcp.json and ./.mcp.json (the first with a name counts), started."""
    args.mcp_notes, found = [], {}
    mine, project = os.path.join(os.path.expanduser("~"), ".aic", "mcp.json"), os.path.abspath(".mcp.json")
    for path in [] if args.no_mcp else [*args.mcp_config, mine, project]:
        try:
            servers = _mcp_config(path)
        except (OSError, ValueError, RecursionError) as exc:
            if path in args.mcp_config:
                parser.error(f"--mcp-config {path}: {exc}")
            if not isinstance(exc, FileNotFoundError):
                args.mcp_notes.append(f"[MCP] {path} is not used: {exc}")
            continue
        servers = {name: server for name, server in servers.items() if name not in found}
        if path == project and servers and not _mcp_allowed(path, servers, args):
            args.mcp_notes.append(f"[MCP] The servers of .mcp.json ({', '.join(map(repr, servers))}) were not started: "
                                  f"they came with this directory and were not allowed (--mcp-config .mcp.json starts "
                                  f"them).")
            continue
        found.update(servers)
    return McpServers([McpServer(name, server, environ) for name, server in found.items()]) if found else None


def _apply_sandbox(args, sandbox_custom: bool) -> None:
    """The sandbox must cover the whole process before any agent thread starts."""
    args.sandbox_write_dir = os.getcwd()
    if args.disable_sandbox:
        args.sandbox_enabled, args.sandbox_msg = False, "[SANDBOX] Sandbox disabled via --disable-sandbox"
    else:
        if args.sandbox_write is not None:  # temp files (saved outputs, job logs, the commands') need no /tmp
            tmp = tempfile.mkdtemp(prefix="aic-tmp-")
            atexit.register(shutil.rmtree, tmp, True)
            os.environ["TMPDIR"] = tempfile.tempdir = tmp
            args.sandbox_write.append(tmp)
        args.sandbox_enabled, args.sandbox_msg = enable_sandbox(args.sandbox_read, args.sandbox_write,
                                                                args.sandbox_ports)
        if sandbox_custom and not args.sandbox_enabled:
            sys.exit(f"{args.sandbox_msg}\nRefusing to run without the requested --sandbox-* limits.")
    session_dir = os.path.dirname(args.session_file)
    if args.sandbox_enabled and args.session_file and not _can_write_in(session_dir):
        writable = ", ".join(args.sandbox_write if args.sandbox_write is not None else [os.getcwd(), "/tmp"])
        args.session_msg = (f"[SESSION] WARNING: the sandbox blocks writes to {session_dir}, so the session "
                            f"will not be saved: use a --session path under {writable}, or --disable-sandbox")


def _run_nogui(args) -> None:
    """--nogui (and --json): run the request or the --loop on the terminal, then exit with its status."""
    sink = JsonSink() if args.json else ConsoleSink()
    sink.emit("LOG", {"text": args.sandbox_msg, "style": "green" if args.sandbox_enabled else "red"})
    sink.emit("LOG", {"text": args.session_msg, "style": "green" if args.session_file and args.instance_number == 1
                      and "WARNING" not in args.session_msg else "yellow"})
    commander = agent_from_args(args, sink, session_file=args.session_file,
                                instance_number=args.instance_number)
    commander.task_summary_enabled = args.json  # the plain console never shows the title
    commander.persist_history = commander.load_session()  # resume where the last run stopped
    atexit.register(commander.save_session, "process_exit")
    _start_steering(args, commander, sink)
    for note in args.mcp_notes:
        sink.emit("LOG", {"text": note, "style": "yellow"})
    if args.mcp:
        args.mcp.connect(lambda server: sink.emit("LOG", {
            "text": f"[MCP] {server}", "style": "yellow" if server.state == "failed" or server.unset else "dim"}))

    def save_then_reraise(signum, _frame):
        """SIGTERM/SIGHUP skip atexit: save, then die with the default action."""
        commander.save_session(f"signal_{signum}")
        signal.signal(signum, signal.SIG_DFL)
        os.kill(os.getpid(), signum)

    _on_signals(save_then_reraise)
    try:
        status = (commander.run_loop(os.path.abspath(args.loop), args.max_iterations) if args.loop
                  else commander.run_swarm(" ".join(args.request), args.swarm, args.swarm_timeout) if args.swarm
                  else commander.run(" ".join(args.request)))
    except KeyboardInterrupt:
        commander._log("[INTERRUPTED] Temple Agent stopped by user")
        commander.save_session("interrupted")
        sys.exit(130)
    except Exception:
        commander._log_error("[FATAL ERROR] An unexpected error occurred:\n" + traceback.format_exc())
        sys.exit(1)
    unread = commander.take_suggestions()  # steering typed after the agent's last step
    if unread:
        commander._log("[STEER] The agent finished before reading: " + " · ".join(unread), style="yellow")
    sys.exit(_EXIT_CODES.get(status, 1))


def main():
    _enable_windows_console_vt()
    _check_openai_version()
    parser = build_parser()
    args = parser.parse_args()
    args.sandbox_read = _sandbox_paths(parser, "--sandbox-read", args.sandbox_read)
    args.sandbox_write = _sandbox_paths(parser, "--sandbox-write", args.sandbox_write)
    args.sandbox_ports = [] if args.sandbox_disable_network else _sandbox_ports(parser, args.sandbox_allow_ports)
    sandbox_custom = _custom_limits(args.sandbox_read, args.sandbox_write, args.sandbox_ports)
    if args.swarm < 0 or (args.swarm and args.loop):
        parser.error("--swarm takes a number of agents, and cannot be used with --loop")
    if args.plan and (args.swarm or args.loop):
        parser.error("--plan cannot be used with --swarm or --loop")
    if sandbox_custom and args.disable_sandbox:
        parser.error("--sandbox-read, --sandbox-write, --sandbox-allow-ports and --sandbox-disable-network "
                     "cannot be used with --disable-sandbox")
    environ = dict(os.environ)  # (for the ${VARIABLES} of MCP configurations)
    # Keep the key out of the environment the agent's commands inherit (and the model could print).
    env_key = os.environ.pop("AIC_API_KEY", None)
    openai_key = os.environ.pop("OPENAI_API_KEY", None)
    agents_key = os.environ.pop("AIC_AGENTS_API_KEY", None)
    if sys.platform == "linux":  # popped keys stay in /proc/<pid>/environ: make it unreadable to the commands
        with contextlib.suppress(Exception):  # (this also turns off core dumps and debugger attach)
            import ctypes
            ctypes.CDLL(None).prctl(4, 0)  # PR_SET_DUMPABLE = 0
    args.api_key = args.api_key or env_key or openai_key
    args.agents_api_key = args.agents_api_key or agents_key
    missing = [f"--{name.replace('_', '-')} (or ${env})" for name, env in
               (("api_base", "AIC_API_BASE"), ("api_key", "AIC_API_KEY")) if not getattr(args, name)]
    if missing:  # most often a first run: show how to connect rather than a usage error
        sys.stderr.write(_quickstart(missing))
        sys.exit(2)
    args.nogui = args.nogui or args.json
    args.no_approver = False
    if args.nogui and not args.request and not args.loop and not sys.stdin.isatty():
        args.request = [sys.stdin.read().strip()]  # cat PROMPT.md | temple-agent --nogui
        args.no_approver = True  # the task used up the input: nobody can approve, unless there is a terminal
        if not _IS_WINDOWS:  # approvals and command input still need the terminal
            with contextlib.suppress(OSError):
                sys.stdin = open("/dev/tty", encoding="utf-8")  # noqa: SIM115
                args.no_approver = False
    if args.nogui and not "".join(args.request).strip() and not args.loop:
        parser.error("a task request (argument or stdin) or --loop is required with --nogui")
    if not args.nogui and not _TEXTUAL_AVAILABLE:
        sys.exit("The Textual library is not installed (pip install textual). Use --nogui for the plain CLI.")

    _reserve_session(args)
    args.model_choices, args.model_preferred = [], ""
    if not args.model:
        args.model = _model_from_server(args, parser)
    if args.agents_api_base and not args.agents_model and args.agents_api_base.rstrip("/") != args.api_base.rstrip("/"):
        args.agents_model = _listed_models(parser, "--agents-model", args.agents_api_base,
                                           args.agents_api_key or "none")[0]

    history = None
    if not args.nogui:  # opened before the sandbox, which would block writes to $HOME
        history = PromptHistory(os.path.join(os.path.expanduser("~"), ".aic_history"))
        history.load()

    args.mcp = _mcp_servers(parser, args, environ)
    if args.mcp and sandbox_custom:
        args.mcp_notes.append("[MCP] The servers run outside the sandbox: the --sandbox-* limits do not cover what "
                              "their tools do.")
    _apply_sandbox(args, sandbox_custom)
    if args.nogui:
        _run_nogui(args)  # (exits)

    app = (CommanderApp if args.norton else TempleApp)(args, history)

    def on_signal(signum, _frame):
        app.save_sessions(f"signal_{signum}")
        if signum == getattr(signal, "SIGHUP", None):
            os._exit(128 + signum)  # the terminal is gone: nothing left to restore
        app.call_later(app.shutdown)

    _on_signals(on_signal)
    try:
        app.run(mouse=not args.no_mouse)
    except KeyboardInterrupt:
        for tab in app.tabs:
            tab.agent.request_stop()
        app.save_sessions("interrupted")
        sys.exit(130)
    finally:
        history.close()


if __name__ == "__main__":
    main()
