# Temple Agent

**PyPI package:** [`temple-agent`](https://pypi.org/project/temple-agent/) — install with `pip install temple-agent` (the command is `temple-agent`; the package was called `aic-agent` up to 3.0.0).

Temple Agent is a **ralph-loop AI agent** that provides shell access and task
planning capabilities to Large Language Models through function calling. It
runs a tight agent loop: it plans, executes shell commands, observes the
results, and iterates until the requested task is complete — all while you stay
in control through an approval gate.

It supports two presentation modes:

- **Default (TUI)** — a [Textual](https://textual.textualize.io/)-based,
  TempleOS-style terminal UI (`--norton` for a Norton Commander one): an agent pane and a Status/Shell/Tools pane, a
  multi-line prompt, a status line and a function-key bar, with full mouse
  support (select to copy, right/middle-click to paste, resizable panes,
  foldable output, clickable links) and `Ctrl+F` search.
- **`--nogui`** — the original direct-CLI behaviour (stdout/stderr, no TUI).

![Temple Agent in the default TempleOS skin: it adds a /health endpoint, tests it and draws the request flow](aic-templeos.gif)

A similar session in the Norton Commander skin (`--norton`):

![Temple Agent TUI in the Norton Commander skin](aic.png)

---

## Table of Contents

- [Features](#features)
- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [Command-line options](#command-line-options)
- [How it works](#how-it-works)
- [The TUI](#the-tui)
  - [Layout](#layout)
  - [Slash commands](#slash-commands)
  - [Undo](#undo)
  - [Keyboard shortcuts](#keyboard-shortcuts)
  - [Mouse, copy and paste](#mouse-copy-and-paste)
  - [Prompt history](#prompt-history)
- [The approval gate](#the-approval-gate)
- [Questions from the agent](#questions-from-the-agent)
- [Plan mode](#plan-mode)
- [Images](#images)
- [Subagents](#subagents)
  - [A second endpoint for subagents](#a-second-endpoint-for-subagents)
- [Skills](#skills)
- [MCP servers](#mcp-servers)
- [Ralph loop mode](#ralph-loop-mode)
  - [Project instructions (`AGENTS.md`)](#project-instructions-agentsmd)
  - [The verification gate](#the-verification-gate)
- [Context compression](#context-compression)
  - [How the budget works](#how-the-budget-works)
  - [The `truncate` algorithm](#the-truncate-algorithm)
  - [The `context-compressor-llm` algorithm](#the-context-compressor-llm-algorithm)
  - [The `eocc` algorithm](#the-eocc-algorithm)
  - [Choosing an algorithm](#choosing-an-algorithm)
- [Session persistence](#session-persistence)
  - [Saved conversations](#saved-conversations)
  - [The session file format](#the-session-file-format)
  - [Editing a session by hand](#editing-a-session-by-hand)
  - [Multiple instances in one directory](#multiple-instances-in-one-directory)
  - [Crash recovery semantics](#crash-recovery-semantics)
- [Sandboxing (Linux)](#sandboxing-linux)
- [Fast mode](#fast-mode)
- [Environment variables](#environment-variables)
- [Debugging](#debugging)
- [Project structure](#project-structure)
- [License](#license)

---

## Features

- **Ralph-loop agent** — repeatedly plans, executes, and observes until the
  task is done.
- **Shell access** — runs arbitrary commands and captures their output.
- **File tools** — `read_file`, `edit_file` and `write_file`, with edits shown
  as a diff in the approval gate.
- **Ralph loop mode** — `--loop PROMPT.md` re-runs a prompt file with a fresh
  context per iteration; `AGENTS.md` is loaded into the system prompt and
  `--verify "pytest -q"` gates every completion on your tests.
- **Headless use** — exit codes, a prompt on stdin, configuration through
  environment variables and JSON-lines events (`--json`).
- **Plan mode** — `--plan` or `/plan`: the agent only reads and searches,
  then shows you its plan; it changes nothing until you approve it.
- **Images** — `read_file` shows vision models images (screenshots,
  pictures), and image paths in a prompt are attached to it.
- **Subagents** — the agent hands side tasks (a search through a large
  codebase, a web research) to helpers with a fresh context, which work in
  the background, several in parallel, while it goes on; it gets back only
  their reports (`--subagents off` turns them off). While one works you can
  chat with it in a text box under its log, and you and the agent can pause
  it and stop it.
- **Skills** — folders with a `SKILL.md` in `.agents/skills` or
  `.claude/skills` (the format Claude Code, Codex and OpenCode share) are
  listed to the agent, which follows one when a task matches.
- **MCP servers** — the agent can use the tools of
  [Model Context Protocol](https://modelcontextprotocol.io) servers, programs
  or URLs, through the same approval gate; a project's `.mcp.json` works as it
  is.
- **Web search** — DuckDuckGo through the dependency-free `ddgr` package (installed via requirements.txt; GPLv3, run as a separate command).
- **Approval gate** — review each command before it runs, or auto-approve.
  Read-only commands (`ls`, `cat`, `grep`, `git status`, ...) and `read_file`
  run without asking unless `--confirm-reads` is given.
- **Command timeouts** — prevent runaway commands (configurable).
- **Output limits** — command output is capped so the model never receives
  unbounded text: the start and the end are kept (that is where errors and test
  summaries are), and the full output is saved to a file the model can grep.
- **Background jobs** — servers, watchers and long builds run in the
  background; the agent is told when they exit.
- **Context compression** — three pluggable algorithms keep the conversation
  history within the model's prompt budget.
- **OS-level sandbox** — optional [Landlock](https://landlock.io/) sandbox on
  Linux to restrict writes to the working directory, `/tmp`, `/dev`, and
  `/dev/pts`.
- **Two presentation modes** — full TUI or plain CLI (`--nogui`).
- **Agent tabs** — the TUI runs any number of independent agents side by
  side, each with its own conversation, session file, Status, Shell and Tools
  panes (`Ctrl+T` opens one, `Ctrl+G` or a click switches). After a restart the
  tab that was on screen is shown again.
- **Status pane** — the files the agent changed (click one for its diff), the
  running command and background jobs with their latest output, and what the
  model's context holds.
- **Undo** — `/undo` puts the files back as they were before one of your
  requests, and takes the conversation back too.
- **Mouse copy & paste** — drag to select text in any pane (copied
  automatically, re-joining soft-wrapped lines), double-click a word,
  triple-click a line, right/middle-click to paste.
- **Find, folding and links** — `Ctrl+F` searches the agent log, the Tools pane or a diff;
  thinking, command output and session summaries fold to one clickable line; `Ctrl+click`
  opens URLs and file paths.
- **Multi-line prompt with history** — Enter sends, Ctrl+J/Shift+Enter adds a
  line, Up/Down and Ctrl+R search persistent history; multi-line pastes stay
  intact.
- **Embedded shell** — a colored interactive shell tab with scrollback whose
  `cd` is followed by the agent.
- **Session persistence** — the complete conversation history is mirrored to a
  hand-editable JSON file (`.aicsession`) after every step and reloaded on every
  startup, so a crash or Ctrl+C loses nothing already produced. `/sessions`
  goes back to older conversations, or goes on with a copy of one.

---

## Requirements

- Python 3.10+
- An OpenAI-compatible API endpoint (any provider that exposes the
  `/chat/completions` interface).

---

## Installation

### From PyPI (or from source)

```bash
pip install temple-agent
```

This installs the `temple-agent` command plus every runtime dependency, including the
Textual TUI, so the TUI and LLM-based context compression work out of the box. (`py-landlock` is installed
only on Linux; elsewhere the agent simply runs unsandboxed.)

Upgrade with:

```bash
pip install --upgrade temple-agent
```

### From a checkout of this repository

```bash
git clone https://github.com/ortegaalfredo/temple-agent
cd temple-agent
python3 -m venv venv
source venv/bin/activate
pip install .
```

Or, to install in editable mode while hacking on the code:

```bash
pip install -e .
```

Alternatively, install only the dependencies and run the script directly:

```bash
pip install -r requirements.txt
python3 temple.py ...
```
> **Note:** The `py-landlock` package is only used on Linux and
> is optional — the agent runs unsandboxed if it is not installed.

---

## Usage

Temple Agent is a single-file script. Run it from the repository root with
`python3 temple.py`, or use the `temple-agent` command installed by the
[`temple-agent`](https://pypi.org/project/temple-agent/) package:

```bash
# Installed via pip (package: temple-agent)
temple-agent \
  --api-base https://api.example.com/v1 \
  --model your-model-name \
  --api-key YOUR_API_KEY \
  "your task request"

# From a repository checkout
python3 temple.py \
  --api-base https://api.example.com/v1 \
  --model your-model-name \
  --api-key YOUR_API_KEY \
  "your task request"
```

The TUI starts with no request and waits for you to type one in the prompt
panel. In `--nogui` mode a request is required on the command line.

### Command-line options

| Option | Description |
| ------ | ----------- |
| `--api-base` | API base URL (required; default `$AIC_API_BASE` or `$OPENAI_BASE_URL`). |
| `--model` | Model name (default `$AIC_MODEL`). Without one, Temple Agent asks the server for its models (`GET /models`): it uses the only one, or lets you pick — in a dialog that filters as you type (the model of the session it resumes is preselected), or by number with `--nogui`. |
| `--api-key` | API key (required; default `$AIC_API_KEY` or `$OPENAI_API_KEY`). Prefer the variables: a key on the command line is visible to every process, the agent's own commands included. |
| `--auto-approve` | Auto-approve command execution (for testing). |
| `--confirm-reads` | Ask before read-only commands and `read_file` too (by default they run without asking). |
| `--ask` | Let the agent [ask you questions](#questions-from-the-agent) with its `ask_user` tool. A question stops the run until you answer, so it is off by default and best left off for unattended runs (the TUI toggles it with `/ask`). |
| `--plan` | Start in [plan mode](#plan-mode): the agent only reads and searches until you approve its plan (asked even with `--auto-approve`). Not with `--loop` or `--swarm`. |
| `--subagents on\|off` | Whether the agent may hand side tasks to [subagents](#subagents) (default: `on`; the TUI toggles it with `/subagents`). |
| `--agents-api-base URL` | [A second endpoint](#a-second-endpoint-for-subagents), cheaper or faster, for subagents and swarm agents. The main agent and a swarm's orchestrator stay on `--api-base` (default: `$AIC_AGENTS_API_BASE`; without one, all use `--api-base`). |
| `--agents-model MODEL` | The model of subagents and swarm agents (default: `$AIC_AGENTS_MODEL`, or the only one that `--agents-api-base` lists). Without `--agents-api-base`: another model of `--api-base`. |
| `--agents-api-key KEY` | The API key for `--agents-api-base` (default: `$AIC_AGENTS_API_KEY`; prefer it, as for `--api-key`). |
| `--mcp-config FILE` | A file naming [MCP servers](#mcp-servers) whose tools the agent may use, besides `~/.aic/mcp.json` and the current directory's `.mcp.json` (may be repeated). |
| `--no-mcp` | Start no MCP servers. |
| `--no-thinking` | Hide thinking tokens from output. |
| `--timeout` | Command timeout in seconds (default: `120`). |
| `--max-prompt-len` | Maximum prompt length in tokens (default: `100000`). Lowered to the model's context window when the server reports a smaller one. |
| `--max-tokens` | Maximum tokens per model reply, thinking included (default: `20000`, and at most half of `--max-prompt-len`); also reserved out of `--max-prompt-len`. Raise it if big edits get cut off. |
| `--max-output-bytes` | Maximum output bytes returned from commands (default: `10240`). |
| `--max-steps` | Maximum number of agent loop steps before stopping (default: `1000`). Near the end the model is told to finish; at the limit it answers in one last call without tools, and that reply is the run's result. [Subagents](#subagents) have at most 80. |
| `--time-limit SECONDS` | Wall-clock limit of each request (default: none), checked between steps: a command or reply under way finishes first. In its last 15% the model is told to finish; at the limit it answers in one last call without tools, whose reply is the result (exit status `2`). The system prompt names the limit. |
| `--result-format text\|json` | The `task_complete` summary is the run's result, for programs that read it (the `RESULT` event, `SHUTDOWN`'s `result`). `text` asks for the complete result there instead of a short report; `json` also requires one JSON value, an object or an array: a summary that is not is refused with the parse error (up to 3 times), and a code fence around it is dropped. |
| `--debug` | Dump the full conversation history before every LLM call (see [Debugging](#debugging)). |
| `--nogui` | Run in direct CLI mode without TUI (original behaviour). No session file is read or written unless `--session` is given. |
| `--no-mouse` | TUI without mouse capture, leaving selection and paste to the terminal itself. |
| `--no-markdown` | Show the agent's replies raw in the TUI, without rendering their markdown (headings, emphasis, lists, code blocks, tables). |
| `--templeos` | TempleOS look for the TUI (the default): white windows with blue text in double-line borders, grey pop-ups, the status line on top (WHITE on BLUE, led by the date and time), a black/yellow blinking cursor, blinking red warnings, scrolling tab titles and each pane's name down its left border. |
| `--norton` | Norton Commander look for the TUI: blue panels, status line at the bottom. Only the look changes. |
| `--session` | Session file mirroring the conversation history (default: `./.aicsession`). |
| `--no-session` | Disable session persistence (nothing is written or loaded). |
| `--disable-sandbox` | Disable the OS-level Landlock sandbox (Linux only). |
| `--sandbox-read PATHS` | `:`-separated paths the agent may read, besides the current directory, the write paths and the system files programs need (default: read anywhere). See [Custom limits](#custom-limits). |
| `--sandbox-write PATHS` | `:`-separated paths the agent may write, besides the current directory, `/dev` and a private `$TMPDIR` (default: the current directory and `/tmp`). |
| `--sandbox-allow-ports PORTS` | `,`-separated TCP ports the agent's commands may connect to, on any host (e.g. `443,80`; default: all network). |
| `--sandbox-disable-network` | The agent's commands cannot open TCP connections (the agent still reaches the endpoint). |
| `--compress-alg` | Context-compression algorithm: `context-compressor-llm` (default), [`eocc`](#the-eocc-algorithm) or `truncate`. |
| `--compress-target` | Fraction of the prompt budget kept after compressing (default: `0.4`; `eocc` keeps only its recap). |
| `--fast` | Fast mode: force `truncate` compression and a smaller system prompt, for slow inference systems. |
| `--reasoning-effort` | Reasoning effort for the LLM (e.g. `low`, `medium`, `high`). One that the endpoint does not know is replaced by the nearest one that it offers. |
| `--temperature N` | Sampling temperature for the agent's turns (default `$AIC_TEMPERATURE_TOOL` or `0.7`; summaries keep `$AIC_TEMPERATURE_TEXT` or `1.0`). `default` leaves it to the server. |
| `--top-p`, `--top-k`, `--min-p` | Nucleus, top-k and min-p sampling (default: the server's). `--top-k` and `--min-p` are not OpenAI parameters, so they are sent in the request's extra fields, which llama.cpp, vLLM and SGLang read. |
| `--presence-penalty`, `--frequency-penalty` | OpenAI's repetition penalties (default: the server's). |
| `--repetition-penalty` | The local servers' multiplicative repetition penalty, sent as `repetition_penalty` (vLLM, SGLang) and `repeat_penalty` (llama.cpp) (default: the server's). |
| `--seed` | Random seed (default: the server's). |
| `--loop FILE` | Ralph loop over a prompt file (see [Ralph loop mode](#ralph-loop-mode)). |
| `--max-iterations` | Maximum `--loop` iterations (default: `10`; `0` = unlimited). |
| `--verify CMD` | A command (e.g. `pytest -q`) that must exit 0 before a completion signal is accepted (see [The verification gate](#the-verification-gate)). |
| `--json` | Emit every event as one JSON object per line on stdout (implies `--nogui`). Replies come as one `LLM_MESSAGE` event with the whole text, not token by token; there are no `TOKEN_USAGE` events, the run's token totals come in the final `SHUTDOWN` event (`usage`). The run's result comes as a `RESULT` event (`text`; `source`: `task_complete`, `marker`, or `time_limit`/`max_steps` for the final answer at a limit; `complete`) and again in `SHUTDOWN` (`result`, empty without one). |
| `--steer` | `--nogui`: steer from stdin even when it is not a terminal (from a terminal it always does; see [Steering in `--nogui` mode](#steering-in---nogui-mode)). With `--json` a program writes its steering lines to stdin and gets a `SUGGESTION_QUEUED` event for each. Not on Windows. |
| `--swarm N` | Experimental: the first request goes to a team of up to N agents (see [Swarm mode](#swarm-mode-experimental)); in the TUI, `/swarm [N] TASK` starts another. |
| `--swarm-timeout SECONDS` | Wall-clock limit of each swarm agent (default: `14400`, 4 hours). |
| `request` | The task request (positional). In `--nogui` mode it is required unless `--loop` is given; when stdin is piped it is read from there. |

In `--nogui` mode the exit status tells scripts how the run ended: `0` task
complete, `1` error, `2` step, time or iteration limit reached, `130` stopped.

### Example

```bash
# Run in the TUI (default)
python3 temple.py --api-base https://api.example.com/v1 \
  --model gpt-4o --api-key sk-... "List all files in this directory"

# Run in plain CLI mode
python3 temple.py --nogui --api-base https://api.example.com/v1 \
  --model gpt-4o --api-key sk-... "Summarize the contents of temple.py"

# Auto-approve all commands (useful for testing / scripting)
python3 temple.py --auto-approve --api-base https://api.example.com/v1 \
  --model gpt-4o --api-key sk-... "Set up a new Python project"

# Use the truncation algorithm and a smaller, faster prompt
python3 temple.py --fast --api-base https://api.example.com/v1 \
  --model gpt-4o --api-key sk-... "List all files"

# Headless: configuration from the environment, prompt on stdin, JSON events
export AIC_API_BASE=https://api.example.com/v1 AIC_MODEL=gpt-4o AIC_API_KEY=sk-...
cat task.md | temple-agent --json --auto-approve --verify "pytest -q" > events.jsonl

# Ralph loop: PROMPT.md re-run with a fresh context until the objective is done
temple-agent --nogui --auto-approve --loop PROMPT.md --max-iterations 20 --verify "make test"
```

---

## How it works

1. The agent receives your task request.
2. It plans the next step and may emit *thinking* tokens.
3. It proposes shell commands, which you approve or auto-approve.
4. Commands run (optionally sandboxed and time-limited), and their output is
   fed back to the model.
5. The loop repeats until the task is considered complete.

All I/O is routed through the `EventSink` abstraction, so the same agent logic
runs unchanged in both the TUI and `--nogui` modes.

The model's thinking (`reasoning_content`) is sent back with its turns for the
rest of the current task ("preserved thinking"), as interleaved-thinking models
such as GLM and DeepSeek expect; without it they see their earlier turns with
empty thinking and progressively stop thinking. It is cleared when you send a
new request, and if an endpoint refuses it, Temple Agent retries without it
and stops sending it for the session.

The agent has six tools. `read_file`, `edit_file` (exact string
replacement) and `write_file` view and change files without shell quoting, so
weaker models stop breaking files with `sed` and heredocs; each goes through
the approval gate, which shows edits as a diff. `todo` keeps the agent's task
list (shown back to it after the context is compacted, and saved in the
session), and `task_complete(summary)` ends the task. With `--ask` (or `/ask`
in the TUI) a seventh, `ask_user(question)`, lets it
[ask you questions](#questions-from-the-agent). `spawn_subagent(task)` starts
a [subagent](#subagents) (unless `--subagents off`), and in
[plan mode](#plan-mode) `present_plan(plan)` asks you to approve its plan.
`read_file` also shows the model [images](#images). The tools of
[MCP servers](#mcp-servers) join them as `mcp__SERVER__TOOL`.

Independent calls (reading several files, searching several places) may share
one turn: they run in order and their results go back together, which saves
round trips; a call that needs an earlier result waits for the next turn.

`execute_bash(command)` runs everything else with `bash` (`/bin/sh` if bash
is missing; PowerShell on Windows) in a pseudo-terminal (PTY). The PTY gives
the command a real terminal environment (so interactive tools and
`tput`-style programs work) and lets the agent capture output, enforce a
timeout, and kill the whole process group when needed. The working directory
carries over between calls: a `cd` persists (shell variables and `export`s do
not), relative paths in the file tools resolve against it, and it is saved in
the session. `--verify` always runs where Temple Agent was started.

Output is streamed live to the console panel. Past `--max-output-bytes` the
result keeps the first 30% and the last 70%, cut at whole lines, with a marker
naming a temporary file that holds the full output, and the literal sentinel
`output too long: truncated` appended. A command whose output passes 1 MiB
(or 5x `--max-output-bytes`, whichever is larger) is killed.

With `background: true`, `execute_bash` starts the command in the background
and returns at once with its pid and log file; when the job exits, its exit
code and last lines are reported to the agent at its next step. Jobs still
running when Temple Agent exits are killed, and the temporary files (saved
outputs, job logs) are removed.

---

## The TUI

### Layout

The default Textual interface is a split screen in TempleOS colors (`--norton`
gives it Norton Commander's):

- **Agent tabs**: the strip above the left pane has one tab per agent; `+`
  (or `Ctrl+T`) opens another. Every tab is an independent agent with its own
  conversation, session file and lock, approval mode, Status, Shell and Tools panes, and
  agents in background tabs keep working. Selecting a tab (a click, or
  `Ctrl+G` then its number) switches the agent pane, the right pane and
  the status line to it; the prompt keeps a draft per tab. A tab shows `◆` when
  its agent waits for approval (the dialog opens when you select it) and `●`
  when a run finished while you were elsewhere (a background tab waiting for
  approval pulses). When they do not all fit, `‹` and `›` stand for the hidden
  ones (a click lists them all). The `×` of the current tab (or
  `/closetab`) closes it: its agent stops, its shell exits and its conversation
  is put away for [`/sessions`](#saved-conversations) (asked twice if there is
  one). After a restart the tab
  that was on screen is selected again, each on the right-pane tab it showed.
  The sandbox is shared: it is applied once, to the whole process, at startup.
- **Left pane — Agent**: the model's streamed answer (live, word-wrapped and
  re-wrapped when the terminal is resized; its markdown is rendered as it
  streams: headings without their `#`s, bold, italics, code, bullets, quotes
  and rules, and a table is redrawn with aligned columns, wrapped to the pane,
  once its last row is in; text without markdown shows as written, and
  `--no-markdown` shows every reply raw), its thinking in dim italics
  (it stays open after it ends, so it doesn't roll up while you read it, and
  folds to `▸ ✻ thinking · N lines` once all of it has scrolled out of view;
  click to unfold), each
  command it runs as a folded `▸ $ command` line (at most 3 rows: a longer one
  ends in `…`) with an exit/duration summary under it; a click rolls out its
  output (the whole command first when it was cut, then up to 200 lines; the
  Tools pane always has all of it), and status
  messages. The pane title shows an LLM-generated summary of the task, and its
  bottom border the agent's task list (from its `todo` tool): progress and the
  current item, e.g. `☑ 2/5 · ▸ Run the tests`. Each update of the list is a
  single folded `▸ todo · 2/5 done` line in the pane (click to unfold).
  A click on the bottom border slides the whole list open under the pane
  (done, current and pending items; a click or `Esc` closes it); `/todo`
  prints it in the pane.
- **Right pane — Status / Shell / Tools / Help** of the current agent tab: four tabs
  (click them or press `F3` to cycle; each agent tab remembers its choice),
  then Swarm and Subagents once used. A
  hidden tab with news is marked: `Tools ●` for new output, `Status (2)` for
  files changed out of sight.
  *Status* (the default) has three sections; a click on a title folds one:
  **Changes** lists the files the agent changed in this conversation with
  their `+added −removed` lines — made with its file tools, or with commands
  (found by comparing `git status` and `HEAD` around each command that may
  write, or outside a repository the files of the directory it runs in, up to
  5,000; without Python's `__pycache__`; `AIC_TRACK_CHANGES=0` turns that
  off), as a folder tree: a click on a folder
  folds it, and a click on a file unrolls its diff against the file before the
  agent first touched it right under it (a second click or `Esc` rolls it up).
  The list is saved with the session and `/clear` empties it; `undo…` in its
  title opens [`/undo`](#undo).
  **Jobs** shows the running command with its last lines of output, and the
  background jobs with their latest output and a `stop` button (finished ones
  with their exit code).
  **Context** shows how the prompt splits into system prompt, user messages,
  replies, reasoning and tool results against the budget, and the last reply
  (tokens, cache hits, speed, finish reason, tool calls), warning when it was
  cut off or announced tool calls that never arrived. A click lists every
  message the model gets.
  *Tools* shows every command the agent runs with its live output and exit
  code; the output folds to its `▸ $ command · N lines` header once the
  command completes, and so does a session summary (click to unfold).
  *Shell* is an embedded, colored interactive shell with scrollback; `vim`,
  `less` or `htop` have the pane to themselves and leave it as it was. It
  is independent of the agent: a `cd` there never changes the directory the
  agent works in, which stays the one Temple Agent was started in.
  *Help* shows the version and the project's home page, a short tutorial,
  the keys, mouse and commands (as `F1` does) and the command-line options;
  it scrolls.
  *Subagents* joins the tabs, and opens, when the agent starts
  [subagents](#subagents) (not over the Shell); see there.
- **Divider**: the bar between the two panes can be dragged to resize them;
  a double-click splits them evenly again.
- **Prompt**: a multi-line input box (it grows with its content).
- **Status line**: what the agent is doing (thinking, writing, running a
  command, waiting for approval, retrying) with elapsed time, step count,
  context usage against the prompt budget, the approval mode, sandbox state,
  cumulative tokens, tokens/second (while a reply arrives), model, working
  directory and session file; what does not fit is cut at the right.
- **Function-key bar**: `1 Help · 2 Auto · 3 Panes · 4 Copy · 5 Paste ·
  6 Focus · 7 Zoom · 8 Clear · 9 Stop · 10 Quit`; the labels are clickable.

The agent runs in a background thread and communicates with the UI through a
queue; the UI never blocks on the agent. Typing while the agent works queues a
steering message that is delivered at its next step. It shows at once in the
agent pane, even while a command runs or the model thinks, under its own
`── You · suggestion · 14:02:31 ──` rule, indented, so it is easy to find when
scrolling back; `↳ the agent read your suggestion` follows when the agent gets
it. A suggestion typed when rejecting a command shows the same way.

### Slash commands

Type any of the following in the prompt (Tab completes them). They are UI
controls, so they are **not** added to prompt history:

| Command | Aliases | Description |
| ------- | ------- | ----------- |
| `/help` | — | Show what the current tab runs with (endpoint, model, sampling, limits, approvals, sandbox, session file), then the keys, mouse actions and commands (same as `F1`). |
| `/autoapprove` | `/aa` | Toggle auto-approve on/off (same as `F2`). When ON, commands run without asking. |
| `/undo` | — | Put the files back as they were before one of your requests, and take the conversation back too (see [Undo](#undo)). |
| `/clear` | `/new` | Start a fresh conversation (resets tokens, step count, and session id). The one before is put away for `/sessions`; the session file is emptied, so it does not come back on the next startup. A running agent is stopped first. |
| `/sessions` | — | List this directory's conversations, to resume, fork or delete one (see [Saved conversations](#saved-conversations)). |
| `/fork` | — | Go on with a copy of the current conversation in a new tab. |
| `/session` | — | Show the session file, session id, instance number, and what is currently saved on disk. |
| `/reload` | — | Re-read the session file, picking up edits made to its `messages` array outside Temple Agent (requires a stopped agent). |
| `/copy` | — | Copy the agent's last answer to the clipboard. |
| `/todo` | — | Print the agent's task list (its progress is always in the agent pane's bottom border). |
| `/loop [file]` | — | Start a [ralph loop](#ralph-loop-mode) over a prompt file (default `PROMPT.md`), up to `--max-iterations`. |
| `/stop [NAME]` | — | Stop the running agent (same as `F9`). With names, or `all`: only those [subagents](#directing-subagents) or [swarm agents](#swarm-mode-experimental). |
| `/pause [NAME]` | `/resume`, `/unpause` | Pause the agent after its current step without ending the run (the running command or reply finishes first); `/pause` again, `/resume` or `/unpause` goes on with the same conversation, step count and reasoning. Messages typed while paused are delivered on resume. With names, or `all`, `/pause` and `/resume` act only on those subagents or swarm agents; `/resume` alone lets them all go on. |
| `/newtab` | — | Open a new agent tab (same as `Ctrl+T`). |
| `/closetab` | — | Close the current agent tab (twice if it has a conversation, which `/sessions` keeps). |
| `/tab N` | — | Select agent tab N (same as `Ctrl+G`, then `N`'s number). |
| `/quit` | `/exit` | Exit the application; while an agent runs, after a confirmation (the agent is stopped). |
| `/approve`, `/reject`, `/suggest <text>` | — | Answer a pending approval (normally done in the approval dialog). |
| `/ask [on\|off]` | — | Toggle (or set) whether the current tab's agent may [ask you questions](#questions-from-the-agent). |
| `/plan [on\|off\|TASK]` | — | Toggle (or set) [plan mode](#plan-mode) for the current tab; with a task, turn it on and start planning that task. The status line shows **PLAN MODE** while it is on. |
| `/subagents [on\|off]` | — | Toggle (or set) whether the current tab's agent may start [subagents](#subagents). |
| `/skills` | — | List the [skills](#skills) the agent is offered. |
| `/<skill> [text]` | — | Ask the agent to use that skill, e.g. `/pdf fill form.pdf from data.json`. |
| `/mcp [NAME]` | — | List the [MCP servers](#mcp-servers) with their state and how much of the context their tools take; with a name, that server's tools. `/mcp restart NAME` starts one again. |
| `/settings` | `/config` | A dialog for the endpoint, API key (masked) and model, those of [subagents](#a-second-endpoint-for-subagents) (empty: the same), the context length, step limit, reply cap, reasoning effort and sampling settings (temperature, top-p, top-k, min-p, penalties, seed). They apply to every tab and to new ones until you quit (a running agent takes them at its next step); the log then prints the matching command-line flags (keys are never printed: keep them in `$AIC_API_KEY` and `$AIC_AGENTS_API_KEY`). An empty sampling field leaves that setting to the server. |

### Undo

`/undo`, or `undo…` in the Status pane, lists your requests in this
conversation, the latest first, with the number of files each changed. Under
the list you see what going back to before the highlighted one does to every
file that changed since: `restore` it, `recreate` it, `delete` it, or leave it
(`stays`, with the reason).

- **`Enter`** puts the files back and takes the conversation back too. The
  request is in the prompt again, to change and send; all of the conversation
  stays in [`/sessions`](#saved-conversations). Once the context was compacted,
  only the files go back.
- **`F`** puts back only the files. The agent is told which ones.
- An undo joins the list, so it can be undone as well.

It covers what the agent, its subagents and MCP tools changed, with the file
tools or with commands. A file that somebody else changed after the agent is
marked, as it loses those changes too. What stays as it is:

- binary files, symbolic links, and files over 1 MB (over 256 KB when git does
  not have them, or after a restart);
- commits, git's index and empty folders;
- what background jobs changed, or commands that ran in a directory with more
  than 5,000 files and no git repository (the dialog counts them), and changes
  outside the repository or directory a command ran in.

### Keyboard shortcuts

| Key | Action |
| --- | ------ |
| `Enter` | Send the prompt. In the Subagents and Swarm tabs, go to their text box, and send what it holds. |
| `Ctrl+J` / `Shift+Enter` | Insert a new line in the prompt. |
| `Up` / `Ctrl+P`, `Down` / `Ctrl+N` | Previous / next prompt in history (when the cursor is on the first / last line). |
| `Ctrl+R` | Reverse incremental search over prompt history. |
| `Esc` `Esc` | Empty the prompt (twice within a second; `Ctrl+Z` brings the text back). A single `Esc` still closes the task list or a diff first, and leaves the text box of the Subagents or Swarm tab for the prompt. |
| `Tab` | Complete a `/command`; otherwise move to the next pane. |
| `F1` | Help: the current endpoint, model and settings, then the keys and commands. |
| `F2` | Toggle auto-approve. |
| `F3` | Cycle the right pane: Status → Shell → Tools → Help (→ Swarm, Subagents once used). |
| `F4` / `F5` | Copy (the selection, or the last answer) / paste. |
| `F6` | Move the focus to the next pane (also the way out of the Shell). |
| `F7` | Zoom the pane with the focus (from the prompt, the agent log) to full screen; `F7` or `Escape` restores it. |
| `F8` (twice) | Clear the conversation. |
| `F9` | Stop the agent (a pending LLM response is cut off immediately). |
| `Ctrl+C` | Copy the selection; otherwise stop a running agent; while idle, ask to quit (press it again to quit). |
| `F10` / `Ctrl+Q` | Quit (every tab's session and the history are saved). While an agent runs it asks first: `y`, `Enter` or the same key again quits, `n` or `Esc` stays. |
| `Ctrl+F` | Find in the agent log, or in the Tools pane or a diff when it has the focus: incremental and case-insensitive; `Enter`/`↑` previous match, `↓` next, `Esc` closes. A match inside folded output unfolds it. |
| `Ctrl+T` | Open a new agent tab. |
| `Ctrl+G` | Go to an agent tab: a list opens; `1`…`9` or `↑`/`↓` `Enter` select, `Ctrl+G` again (or `Tab`) the next tab, `N` a new tab, `X` closes the highlighted one, `Esc` cancels. Plain control keys work in every terminal, unlike Alt/Ctrl+digit, which terminals such as Tilix and GNOME Terminal keep for themselves. |
| `Y` / `N` / `A` | In the approval dialog: approve / reject / always approve; `↑` `↓` `PgUp` `PgDn` scroll a long command or diff. |

While the **Shell** tab has the focus, every key except the function keys and
the agent-tab keys (`Ctrl+T`, `Ctrl+G`) goes
to the shell (so `Ctrl+C`, `Ctrl+F`, `Escape`, `Tab` and arrows work as in a terminal);
use `F6` or the mouse to leave it.

### Mouse, copy and paste

- **Select** text by dragging in any pane: the selection is copied to the
  clipboard as soon as you release the button (a notice confirms it). Lines
  that were only wrapped to fit the pane are copied as the original single
  line. Double-click selects a word (paths and URLs included), triple-click a
  whole line.
- **Right-click** copies the selection of the pane you click; with no
  selection it pastes. **Middle-click** pastes. Pasting into an output pane
  goes to the prompt (in the Subagents and Swarm tabs, to their text box);
  pasting into the shell honours bracketed-paste mode.
- **Keyboard**: `Ctrl+C` copies a selection, `Ctrl+V` pastes in the prompt,
  `F4` copies the selection or the last answer, `F5` pastes. Your terminal's
  own paste (e.g. `Ctrl+Shift+V`) works too, including multi-line text.
- Copies go to the desktop clipboard: on X11 (and Wayland desktops with
  Xwayland, such as GNOME) Temple Agent sets it directly through `libX11`, so
  no extra tools are needed — the text stays available after Temple Agent exits,
  until something else is copied, and middle-click pastes it in other apps too.
  `wl-copy`, `xclip`, `xsel`, `pbcopy` or `clip.exe` are used when installed,
  and OSC 52 covers terminals that support it (also over SSH and in tmux).
  Mouse pastes read the desktop clipboard the same way, falling back to
  Temple Agent's own clipboard.
- **Click** a `▸`/`▾` line to fold or unfold it (thinking, command output,
  session summaries). **Ctrl+click** a URL (shown underlined) to open it in the browser,
  or an existing file path (`path` or `path:line`, relative to the working
  directory) to open it: in VS Code at that line when running in VS Code's
  terminal, otherwise with the desktop's default application. Terminals that
  handle `Ctrl+click` themselves may open the link first.
- **Drag** the bar between the panes to resize them; double-click it to split
  them evenly.
- The mouse wheel scrolls every pane, including the shell's scrollback
  (`Shift+PgUp` / `Shift+PgDn` too), where the lines you are reading stay in
  place while the shell prints; any key returns to the end. Start with
  `--no-mouse` to leave the mouse entirely to your terminal.

### Prompt history

Prompt history is persisted to `~/.aic_history` (up to 1000 entries, one per
line with newlines escaped, so multi-line prompts survive) and loaded at
startup. The file is opened before the Landlock sandbox is applied, so new
prompts are saved even though the sandbox blocks other writes to `$HOME`.
Up/Down navigation preserves your in-progress text, and `Ctrl+R` opens a
reverse search that filters history newest-first; `Ctrl+R` cycles to the next
older match, `Enter` accepts a match back into the prompt, and
`Escape`/`Ctrl+G` cancels.

---

## The approval gate

By default every command the agent proposes must be approved before it runs,
except those that only read (see below). This keeps you in control of what
executes on your system. The TUI shows the command (syntax highlighted) in a
dialog:

- **Yes** (`Y`) — the command runs.
- **No** (`N`, `Escape`) — the command is skipped and the agent is told it was
  skipped.
- **Always** (`A`) — the command runs and auto-approve is switched on.
- **Suggestion** — type text in the dialog's input and press `Enter`: the
  command is skipped and your suggestion is fed back to the agent as a user
  message steering it.

The file tools go through the same gate: `edit_file` and `write_file` show
the change as a unified diff (in `--nogui` mode the diff is printed before the
question, and a subagent's command in full). An edit whose `old_string` is
missing or ambiguous is refused before you are asked, and the agent is shown
the closest lines of the file, or where the string occurs, to correct it.

Commands that only read run without asking: every command of the pipeline or
list must be one of `ls`, `cat`, `head`, `tail`, `wc`, `grep`, `rg`, `find`,
`cd`, `pwd`, `echo`, `stat`, `du`, `diff`, `sort`, `uniq`, `cut`, `jq`,
`sha256sum`, `date`, `git status/diff/log/show/blame/ls-files/grep`, `sed`
and `awk` when they only print (`sed -n '10,20p' FILE`,
`awk 'NR>1 {print $2}' FILE`), ... (extend the list with
`$AIC_READ_ONLY_COMMANDS`), with no `$` or backticks, no `{a,b}` (the shell
would expand them into words the check cannot see: `find . {-delete,}` is
`find . -delete`), no redirection other than to `/dev/null`, background `&`,
or writing option (`find -exec/-delete`, `sort -o`, ...). A pattern without
quotes is fine where no file's name can turn into such an option: `ls *.py`,
`grep --include=*.py` and `sort src/*` run, `sort *` asks. Whatever the check
cannot tell for sure asks. `read_file` runs without asking too, and so do the
tools that an [MCP server](#mcp-servers) marks as read-only.
`--confirm-reads` turns this off, so every call asks.

For a moment after the dialog opens its keys are ignored, so typing that was
meant for the prompt can never approve a command by accident. In `--nogui`
mode the same choices are asked on the terminal; a blank answer, end of input
or `Ctrl+C` never approves. When nobody can approve (the task came on stdin and
there is no terminal, or the input is closed), the model is told so in its
system prompt: only `read_file` and the read-only commands run, and a refused
call's result says why and what counts as read-only.

### Steering in `--nogui` mode

As in the TUI, you can steer the agent while it works: type a message and press
`Enter`, and it reads it at its next step (`↳ queued` confirms it, and
`[USER SUGGESTION]` shows when it is delivered). Each line goes to what is
waiting for input:

- an open approval or question takes it as the answer;
- a running command gets it, as typed keys always did (a password prompt, a
  `[y/N]` question);
- otherwise it is a steering message.

A line starting with `/steer` is always a steering message, even while a prompt
is open or a command runs. `/stop`, `/pause` and `/resume` always act too: on
the agent and all that work for it, or, with a name (`/stop dep-check`,
`/pause all`), only on that [subagent](#directing-subagents) or swarm agent;
`@dep-check ...` writes to it (`/steer @dep-check ...` while a prompt is open or
a command runs). A line typed before a prompt opens steers instead of
answering it, so typing ahead can never approve a command. A message the agent
had no step left to read is printed when the run ends.

From a terminal this is always on (a run started in the background with `&`
reads nothing until it is brought to the foreground). A pipe steers only with
`--steer`, so `yes | temple-agent --nogui ...` still answers every prompt. With
`--json --steer` a program writes steering lines to stdin and gets a
`SUGGESTION_QUEUED` event for each (`to`: the names it is for, when it starts
with `@name`); it should answer an approval only once the question is on
stderr, since a line sent earlier is a steering message. Not on Windows.

You can toggle auto-approve at any time with `F2` or `/autoapprove` (`/aa`), or
start with `--auto-approve`. When auto-approve is ON, all commands run without
asking (the status line shows **AUTO-APPROVE**) — useful for testing and
scripting, but be ready to stop the agent (`F9`) if a command misbehaves.

---

## Questions from the agent

By default the agent never waits for you: it decides by itself and keeps
working, so a run can go unattended. With `--ask`, or `/ask` in the TUI (per
tab; `/ask on`, `/ask off`), it is offered an `ask_user` tool for the cases
where it cannot reasonably go on without you: an ambiguous requirement, a
choice only you can make, missing access.

A question stops the run until you answer. In the TUI it shows in the agent
pane (the tab is marked ◆ and the status line says *waiting for your
answer*), and the next prompt you send is the answer; an empty answer, or
`/ask off`, tells the agent to decide by itself. With `--nogui` the question is
asked on the terminal (`--json`: a `QUESTION` event, the answer read from
stdin); end of input counts as no answer. Stopping the agent while it waits
ends the run as usual.

---

## Plan mode

With `--plan`, or `/plan` in the TUI (per tab; `/plan TASK` turns it on and
starts the task), the agent investigates before it changes anything:
`read_file`, commands and read-only subagents work, but on Linux its
commands run in a Landlock sandbox where they can write only to a private
temporary directory in memory (`$TMPDIR`, in `/dev/shm`, removed at the end)
and cannot signal other processes: any write elsewhere fails with
"Permission denied". They still ask for approval as usual (a command can
change things over the network). Without Landlock only the read-only
commands, web searches and pages fetched to stdout run (`curl -sL URL |
w3m -dump -T text/html | head`, ...). `edit_file`, `write_file`,
background jobs and the MCP tools not marked read-only are refused, even with
auto-approve on. When it knows enough it calls
`present_plan` with its plan (the goal, what will change and how, the steps, how
it will verify them), and you are asked to approve it, **even with
auto-approve on**, since reviewing the plan is the point:

- **Implement it** (`Y`) — plan mode ends and the agent carries the plan out
  in the same run.
- **And auto-approve** (`A`) — the same, with auto-approve switched on.
- **What to change** — type it in the dialog: the agent revises the plan and
  presents it again.
- **No** (`N`) — the run ends with the plan as its result (the TUI says
  *plan not approved*) and plan mode stays on: your next prompt refines the
  plan, or `/plan off` lets the agent implement it.

A question that needs no change is answered with `task_complete` as usual.
With `--nogui` the plan is printed and asked on the terminal
(`Approve the plan? [y]es / [n]o / or type what to change`). When nobody can
approve (`--json` with the task on stdin and no terminal), the plan is the
run's result: the `RESULT` event has `source` `plan`, `SHUTDOWN` has `status`
`plan`, and the exit status is `0`. Plan mode is saved with the session; a
`--loop` iteration runs without it.

---

## Images

For models that take images (vision models: GPT-4o, Claude, Gemini, Qwen-VL,
Qwen 3.5+, Gemma 3, llama.cpp with an `mmproj`, ...):

- `read_file` on a PNG, JPEG, GIF or WebP file (recognized by its bytes, up to
  8 MB) shows the image to the model: a screenshot it took, a picture in the
  project, a rendered page.
- Image paths in a prompt are attached to it: typed, or a file dropped on the
  terminal (which pastes its path: plain, quoted, with `\ ` escapes or as a
  `file://` URL). The log notes `[IMAGE] Attached ...`.

The images go to the model in a user message right after the turn's tool
results (the only place every OpenAI-compatible API accepts them) and are
saved in the session. Compression drops old images first. If the endpoint
refuses images (a text-only model), they are removed from the history, the
run goes on without them, and `read_file` then tells the model the image
cannot be shown.

---

## Subagents

The agent can hand a self-contained side task to a **subagent** with
`spawn_subagent(task, name, read_only)`: a fresh agent with the same tools and
settings but an empty context, on the same endpoint or on [a cheaper or faster
one](#a-second-endpoint-for-subagents). It keeps the agent's own context small:
searching or reading much of a large codebase, researching a question on the
web, a separate piece of work. Subagents work **in the background**, several in
parallel: the tool returns at once, and each subagent's final report reaches
the agent as a message when it ends. Meanwhile the agent goes on with other
work, or ends its turn (a reply without tool calls) to wait for the reports;
your messages reach it while it waits. It cannot finish (`task_complete`, or
`present_plan` in plan mode) before their reports are in.

- **In the TUI**, a **Subagents** tab opens in the right panel when they
  start: a tree of the subagents by the turn that started them (a click on a
  turn folds it; finished turns fold once a new one starts), each with its
  state, step, time and current command, and the running count (also on the
  tab, `Subagents ⠋2`, and in the status line, `subagents 45s: 2 of 3
  running`). Under the tree is the selected subagent's work: its task,
  replies, commands (a click unfolds the output) with their exit codes, and
  its report; while it works, there is a [text box](#directing-subagents) to
  write to it. A click on another subagent, or `↑` `↓`, selects it. The agent
  pane only notes when each one starts (its task on one row) and ends.
  `/clear` empties the tab.
- `--nogui` prints their starts, ends and commands as `[name] ...` lines;
  `--json` emits them as `SWARM` events with `agent` (its name), `subagent`
  (its number) and `event`: `START` (`text`: the task, `read_only`, `batch`:
  the number of the first subagent of its turn), its own events, `MESSAGE`
  (`text`: its answer to a message of yours) and `END` (`status`, `steps`,
  `duration`, `text`: its report, `by`: who stopped it).
- The files they change join the Status pane's Changes.
- Their approvals go through the same gate, one at a time, the dialog naming
  the subagent; auto-approve covers them too.
- `read_only: true` (forced in plan mode) limits one to reading and
  searching, as plan mode does: its commands run in the same sandbox, each
  subagent with its own `$TMPDIR`. Subagents cannot start subagents or ask
  you questions.
- A subagent has at most 80 steps (fewer under a lower `--max-steps`), and
  its prompt tells it to report before they run out: near the end it is told
  to finish, and at the limit it writes its report without tools, from what
  it has found. The agent knows the limit, to hand out tasks that fit.
- Stopping (`F9`) or pausing (`/pause`) the agent stops or pauses its
  subagents, and a run that ends otherwise (an error, the step or time limit)
  stops the ones still working; their background jobs end with them. Their
  tokens count in the tab's total.

`--subagents off`, or `/subagents off` in the TUI, turns them off.

### A second endpoint for subagents

Subagents and swarm agents can run on a second endpoint, meant for a cheaper or
faster model than the main one. The main agent stays on `--api-base`, and so
does the orchestrator of a [swarm](#swarm-mode-experimental):

```bash
export AIC_AGENTS_API_KEY=sk-...   # only if the second endpoint needs a key
temple-agent --api-base https://api.example.com/v1 --model big-model \
  --agents-api-base http://localhost:8000/v1 --agents-model small-model
```

- Without `--agents-model`, the second endpoint's only model is used. If it
  lists several, Temple Agent names them and asks you to choose one.
- `--agents-model` without `--agents-api-base` takes another model of the main
  endpoint, with the same key.
- The main API key is never sent to a second endpoint.
- Each agent keeps to the context window of the endpoint it runs on. The other
  settings (sampling, reasoning effort, `--max-prompt-len`, `--max-tokens`...)
  are the same for all.
- The main agent and the orchestrator are told that their agents run on a
  cheaper and faster model: to hand them reading, searching and routine work
  with an exact brief, to decide the difficult things themselves, and to check
  what they rely on.
- If the second endpoint is down or refuses the key, a subagent's report says
  so, and the agent does that work itself.
- `/settings` changes it for every tab. `F1` and the Subagents and Swarm tabs
  show it.

### Directing subagents

While subagents work, you can reach each of them, not only the agent that
started them. In the **Subagents** tab this works as in a chat:

- The text box at the bottom (`Message to auth-audit`) writes to the subagent
  selected in the tree. Click in it, or just type while the tab has the focus
  (`F6` gets there without the mouse), and send with `Enter`. The cursor stays
  there for your next message; `Esc` goes back to the prompt.
- Your message shows in the subagent's log at once. It reads the message at
  its next step, so after the command it is running, and answers in a sentence
  or two while it goes on with its work.
- A message goes only to the subagent you typed it for. Each has a draft of
  its own, and while the cursor is in the box it stays with that subagent,
  even if others start or end. If the subagent ends before you press `Enter`,
  nothing is sent, and `Esc` takes your text to the prompt.
- `/stop`, `/pause` and `/resume` typed there act on that subagent, as the
  buttons under the tree do: *pause* or *resume*, *stop* and *stop all*.

You can also direct them from the prompt:

- `@NAME text` writes to one: the log says when it has read the message, and
  shows its answer. Several names (`@auth-audit @dep-check ...`) or `@all`
  write to more. `Tab` completes the names, and the prompt's border says whom
  the line goes to. Any other line steers the agent, as always.
- `/stop NAME` ends one at once: what it found so far reaches the agent as its
  report, marked as stopped by you, and the agent goes on (it is told not to
  start that work again). `/pause NAME` holds one after its current step until
  `/resume NAME`. They take several names, or `all`.
- A name may be cut short as long as only one fits (`@auth ...`).
- A subagent that waits for your approval and is stopped takes its question
  back: the dialog closes.

The agent can do the same with `control_subagent(name, action, message)`:
`message`, `stop`, `pause` or `resume` for one subagent or `all`, for example
to stop the others once one of them has found the answer. With each report and
with each message of yours it is told what the others at work are doing, so
you can also just ask it to stop those it no longer needs. It cannot resume
what you paused. A subagent's report tells the agent what you told that
subagent meanwhile.

The same lines work for the agents of a [swarm](#swarm-mode-experimental) and
in [`--nogui` mode](#steering-in---nogui-mode).

---

## Skills

A skill is a folder of instructions (and any scripts or files they use) for a
particular kind of task, in the [Agent Skills](https://agentskills.io) format
shared by Claude Code, Codex, OpenCode and others: a `SKILL.md` whose front
matter names it and says when to use it.

```markdown
---
name: changelog
description: Write the changelog entry for a release. Use when asked to prepare a release.
---
1. Read the commits since the last tag (git log vX.Y.Z..HEAD).
2. ...
```

Temple Agent looks in `.agents/skills/*/SKILL.md` and `.claude/skills/*/SKILL.md`
of the directory it starts in, then of your home directory (a project's skill
hides a user's of the same name), and lists each skill's name, description
and path in the system prompt. When a task matches a description the agent
reads that `SKILL.md` with `read_file` and follows it; the files it names are
read only when needed, so many skills cost little context. In the TUI,
`/skills` lists them and `/<name> [text]` asks the agent to use one.

---

## MCP servers

[Model Context Protocol](https://modelcontextprotocol.io) servers give the
agent more tools: a browser, a database, an issue tracker. Name them in a JSON
file, in the form that Claude Code, Cursor and others share:

```json
{
  "mcpServers": {
    "files": {
      "command": "npx",
      "args": ["-y", "@modelcontextprotocol/server-filesystem", "/data"]
    },
    "tracker": {
      "url": "https://example.com/mcp",
      "headers": { "Authorization": "Bearer ${TRACKER_TOKEN}" }
    }
  }
}
```

Temple Agent reads three places; when two define the same name, the first
counts:

1. `--mcp-config FILE` (may be repeated);
2. `~/.aic/mcp.json`, yours for every project;
3. `.mcp.json` in the current directory, which came with the project. Its
   servers are programs that run with all your rights, so Temple Agent shows
   them and asks before it starts them: yes, no, or always (until their
   definitions change). When nobody can be asked (`--json`, or no terminal)
   they do not start, not even with `--auto-approve`; `--mcp-config .mcp.json`
   starts them.

| Key | Meaning |
| --- | ------- |
| `command`, `args`, `env`, `cwd` | A program that talks over its stdin and stdout. |
| `url`, `headers` | A server on the network (streamable HTTP). |
| `timeout` | The longest a call may take, in milliseconds. Without it a call ends after 5 minutes without an answer or a progress report. |
| `disabled` | `true` leaves the server out. |

`${NAME}` and `${NAME:-default}` stand for environment variables. A server gets
`AIC_API_KEY` or `OPENAI_API_KEY` only if its definition names them this way.

- **Approvals**: a tool that its server marks as read-only (`readOnlyHint`)
  runs without asking, like a read-only command, unless the server says that it
  reaches the outside world (`openWorldHint`) or `--confirm-reads` is given.
  Every other call asks, and the dialog shows all its arguments. In
  [plan mode](#plan-mode), in read-only subagents and in swarm agents only the
  tools marked read-only run. The marks are the server's word: use servers that
  you trust.
- **Many tools**: when the definitions would take more than a tenth of the
  prompt, those of the largest servers are not sent with every request. The
  agent gets one tool instead, `mcp_call`, which lists their names, describes
  one when asked, and calls it.
- **Results**: images reach vision models as those of `read_file` do, other
  data is saved to a file, and long texts are cut like command output. The
  files a tool changes in the project join the Status pane's Changes, and
  [`/undo`](#undo) puts them back.
- **`/mcp`** lists the servers and why one failed, `/mcp NAME` its tools, and
  `/mcp restart NAME` starts it again; one whose program ended starts again at
  the next call. The first request waits up to 30 seconds for servers still
  starting.
- **The sandbox does not cover them**: the programs start before it, and the
  `--sandbox-*` limits do not apply to what their tools do. One that is
  started again later runs inside it.

Only tools are supported: no resources, prompts, sampling or questions to the
user. A server that wants a login needs a token in `headers`, or a bridge that
logs in (`npx mcp-remote URL`), which also serves for the old HTTP+SSE
transport. Protocol revisions: 2026-07-28, and 2025-11-25 and older.

---

## Ralph loop mode

`--loop PROMPT.md` (or `/loop` in the TUI) runs the
[ralph loop](https://ghuntley.com/ralph/) pattern: the same prompt file is
given to the agent again and again, and **every iteration starts with a fresh
context**: the system prompt plus the file, re-read each time so you can edit
it while the loop runs. Nothing is remembered between iterations except what is
on disk, so the system prompt tells the agent to:

- read the current state first (the plan or progress file, `AGENTS.md`, `git log`);
- do the single most important unfinished item and verify it;
- record what it did and what remains in the plan file (`IMPLEMENTATION_PLAN.md`
  unless the prompt names one) and append build/test learnings to `AGENTS.md`;
- end the iteration with `task_complete`, setting `objective_complete` once
  the whole objective is done.

The loop stops on `objective_complete` (or a `LOOPCOMPLETE` line), when an iteration fails (API error), when you
stop it, or after `--max-iterations` (default 10, `0` = unlimited). An
iteration that hits `--max-steps` just ends, and the next one starts fresh.
Combine it with `--verify` so "done" has to pass your tests.

Because every iteration starts empty, `/loop` in the TUI replaces the current
conversation (and the session file mirrors only the running iteration).
Temple Agent does not commit for you: if you want a commit per iteration, say
so in `PROMPT.md`.

### Project instructions (`AGENTS.md`)

If the working directory has an `AGENTS.md` (or, failing that, a `CLAUDE.md`),
its contents (up to 16000 characters) are added to the system prompt of every
run, so project conventions and build/test commands reach the model without
being repeated in each request.

### The verification gate

The agent finishes by calling `task_complete` with a summary for you, on its
own: a `task_complete` sent alongside other tool calls is refused, so the
agent has seen their results before it finishes. For models that write it
instead, a `TASKCOMPLETE` line still ends the run; it only counts on a line of
its own or at the end of the reply, so "I'll say TASKCOMPLETE once the tests
pass" does not, and only in a reply without tool calls, so their results are
seen first. With `--verify CMD`, completion is checked by running `CMD`
(with the normal timeout and output limits, no approval needed): exit 0
accepts it; anything else sends the output back to the model as
`[VERIFY FAILED]` and the run continues.

---

## Swarm mode (experimental)

`--swarm N` sends the first request to a team of agents instead of one; in the
TUI, `/swarm [N] TASK` starts another swarm at any time (N defaults to
`--swarm`'s, else 5). Requests without them run exactly as before.

- **The orchestrator** reads the task, plans the work and starts a team
  with `spawn_agent`: up to N agents at once (a slot frees when one
  finishes), each with a specialization and a system prompt of its choosing.
  It first makes a check (a script that measures the result against
  targets by using it as the user will: the real program through its real
  interface, not a test mode), then sizes the team to the task: one builder
  and a reviewer for a small change, a race of 2 or 3 builders with different
  approaches for one hard piece, one agent per part for independent parts,
  after settling what the parts share (style, names, formats) in one shared
  file; any one file has one writer. When a deliverable is ready, **fresh
  reviewers** (they see neither the plan nor the chat) judge every part of it
  and that the parts fit together, or compare every race entry side by side
  and rank them; a fixer fixes what they found, usually in one round. The
  team does the work, even for a small task, and the orchestrator cannot
  finish while an agent still works, nor (once, with time left) before a
  fresh reviewer has judged the result.
- **The agents** work in parallel, each with a context of its own and the
  usual tools, and get a simple version working first. Their final report is
  a handoff: what they did, the files, the commands run and their results.
- **Their endpoint** can be [a second one](#a-second-endpoint-for-subagents),
  cheaper or faster; the orchestrator stays on the main one.
- **The chat** is a file, `work/swarm/<id>/channel.md`, one message per line
  (`developer-2: the patch is ready`), written with `post_message`. The
  orchestrator reads every message; an agent gets the orchestrator's, finish
  notices and those naming it (`@developer-2`, `@all`), and is told how many
  others it skipped; a fresh reviewer gets only those naming it.
- **You**: what you type while a swarm runs goes on the chat at once, as
  `user: ...`, and reaches everyone; the orchestrator cannot finish before it
  read it. A line that starts with an agent's name (`@developer-2 ...`) goes
  only to that agent and the orchestrator. `/stop NAME`, `/pause NAME` and
  `/resume NAME` (or `all`: every agent but the orchestrator) act as they do
  on [subagents](#directing-subagents). The orchestrator can stop an agent too
  (`stop_agent`), which frees its slot.
- **Writes**: swarm agents read anything but write only in their private
  workspace, `work/swarm/<id>/`, and a private `$TMPDIR`. With the sandbox
  on, Landlock enforces it on their threads and on every command they run
  (`/tmp` is read-only to them), and they can signal (`kill`, `pkill`) only
  processes they started. Of the [MCP](#mcp-servers) tools they get only those
  marked read-only. To change the project they work on a copy there
  and deliver a patch, which the agent (or you) can then apply.
- **Cleanup**: when the swarm ends, every process its agents started
  (servers, browsers, even `nohup`'d ones) is stopped and its `$TMPDIR` is
  removed; the answer says how to start what you need again.
- **Time**: the team has 4 hours (`--swarm-timeout`), and the orchestrator
  is told how much is used and left. Agents started in the first 60% of it
  stop there (the build deadline): the rest is for reviews and fixes. Near
  its end an agent is told to finish, and at the end it answers without
  tools, as with `--time-limit`.
- **The answer**: the orchestrator's final answer joins the conversation as
  the agent's reply to the request, so you can go on from it.
- **Approvals**: swarm agents' commands ask like any other, one at a time,
  naming the agent; `F2` and `--auto-approve` cover the whole swarm. `F9` or
  `Ctrl+C` stops the whole team.
- **In the TUI**, a **Swarm** tab in the right panel shows the team (each
  agent's state, step and latest action) and the chat, and the agent log tells
  who joined, said and ran what. The text box under the chat writes to the
  whole team, or to the agent you select with a click (a click on the first
  row selects the team again): that agent, or for the team the orchestrator,
  answers on the chat at its next step. The buttons pause and stop them. In
  `--nogui` mode the same lines go to the terminal; `--json` emits them as
  `SWARM` events.

## Context compression

Long agent sessions accumulate conversation history. When the estimated token
count of the history exceeds the prompt budget, Temple Agent compresses it so
the request fits inside the model's context window. Compression is triggered
automatically at the start of each agent step and is a no-op when the history
is under budget.

### How the budget works

The prompt budget is `--max-prompt-len` (default 100,000 tokens). When a
request starts, the agent asks the server once for the context window it serves
the model with (`max_model_len` in vLLM's and SGLang's `/v1/models`,
`context_length` in OpenRouter's and others', llama.cpp's `n_ctx` from
`/props`). If that window is smaller, `--max-prompt-len` is lowered to it, with
a `[CONTEXT]` note, so compression starts before the server refuses a prompt.
Subagents and swarm agents start from the lowered value and from what the
parent measured of the server's tokenizer, so they compress the same way. On
[a second endpoint](#a-second-endpoint-for-subagents) they go by its context
window instead.

For models that accept a `max_tokens` request parameter (all non-`gpt` models),
the budget is reduced by the output reservation (`--max-tokens`, 20,000) so the
prompt leaves room for the completion inside the context window:

```
prompt_budget = max_prompt_len - max_tokens   (models sent a reply cap)
prompt_budget = max_prompt_len                (OpenAI gpt-* names, which get none)
```

With `--compress-alg eocc` the budget is at most 75% of `--max-prompt-len`, and
the rest is for the recap and the replies.

Token counts are estimated locally with a conservative heuristic (~3 characters
per token plus per-message overhead). Exact numbers come from the API's usage
stats once each call finishes and are shown in the status bar. Each agent-loop
reply's exact prompt size (1000 tokens or more) calibrates the estimate: the
ratio of the server's count to the estimate (tool schemas included, clamped to
0.5–3) scales the budget, so compression follows the server's tokenizer. If the
server still rejects a prompt as too long (e.g. after a sudden switch to CJK
text), the history is compressed harder and the request retried.

### The `truncate` algorithm

`--compress-alg truncate` (or `--fast`) is the simpler, cheaper algorithm. It
always preserves the **system prompt**, the **first user instruction** and the
**request that started the current run**, so the agent never forgets either its
primary objective or what it is working on now. It works in two passes:

1. **Condense oversized tool outputs** in place (oldest first), replacing
   verbose command results with `<condensed tool output>`.
2. **Drop the oldest other messages** if condensation alone isn't enough.

Both passes stop once the retained history fits within
`--compress-target` (default 40%) of the budget, leaving headroom so several
new turns fit before the next compression. Truncating down to the *full*
budget would make every following prompt exceed the limit again and re-compress
on each step, slowly losing more history than necessary.

### The `context-compressor-llm` algorithm

`--compress-alg context-compressor-llm` (the default) is a Factory.ai-style
**anchored-summary incremental compressor**, the algorithm of the
[`context-compressor-llm`](https://pypi.org/project/context-compressor-llm/)
package, built into Temple Agent (no extra dependency). When the non-system
log exceeds the budget it:

1. **Evicts the oldest prefix** of the conversation.
2. **Folds it into a persistent `AnchoredSummary`** via an LLM call on the
   evicted segment only (so the summarizer call stays short on slow-prefill
   systems).
3. **Retains the newest suffix** — an append-only, KV-cache-friendly layout.

The system prompt is kept **byte-identical** at the front of the retained
context so unchanged prefixes are never re-prefilled (important on systems with
slow prompt processing / prefix caching); the summary is appended to it after a
`[Prior conversation summary]` marker. Each new compression folds the previous
summary into the new one, so summaries never pile up, and only the summary
itself is kept (not the model's `<analysis>` scratchpad). The first user
instruction and the current request are preserved verbatim, and a fallback user
message is appended if aggressive compression would leave no user query at all
(some endpoints reject that). When nothing can be summarized, the `truncate`
algorithm is applied instead, as it is when the summarizer call fails.

### The `eocc` algorithm

`--compress-alg eocc` is End-of-Conversation Compaction, from *You don't need
long context* (Belcak et al., NVIDIA, [arXiv 2611.05306](https://arxiv.org/abs/2611.05306)).
When the context crosses 75% of `--max-prompt-len`, Temple Agent:

1. **Asks the model for a recap, at the end of the running conversation**: not
   a history, but what the rest of the work needs (objective, facts with their
   sources, changes made, checks, dead ends, remaining plan), in at most 300 to
   1,500 words, depending on the context size.
2. **Goes on in a fresh conversation** made of the system prompt, your first
   message and current request word for word, and that recap. Messages that the
   model has not answered yet (a suggestion, a subagent's report), the task list
   and the list of changed files are carried over too.

The recap is written by the model that did the work, with everything in view, and
its request is that of a normal step plus one message. A server with prefix
caching (vLLM, SGLang, llama.cpp, many hosted APIs) has nearly all of it
already and starts to write at once. In a test with vLLM and a 36,000-token
conversation, the first word came after 1 second instead of 14, and the recap
was done in 8 seconds instead of 21. (With a model whose chat template drops
earlier reasoning when a new message arrives, more of it is read again.) If the
last outputs leave no room for the recap, the request may go past
`--max-prompt-len` when the server says that its window is larger; otherwise the
oldest outputs are cut in it.

If the model calls a tool instead, or its recap is cut off, it is asked once
more without tools and thinking; after that, `context-compressor-llm` takes over.

It works with any `--max-prompt-len`. With a large one it compacts rarely, so
there are fewer chances to lose a detail:

```bash
temple-agent --compress-alg eocc --max-prompt-len 120000
```

A short context is a choice, not a requirement. The paper keeps contexts short
because long ones are slow and expensive to serve: its settings are 48000, 32000,
24000 and 16000. The two frontier models it tested lost more than 2 points against
the full history in at most 5 of 22 settings each. The five open-weight models
vary more: some lost nothing at 48000, others several points, and at 16000 all of
them lost accuracy on SWE-bench Verified, one of them nearly all of it. If you
want a short context, start with 48000, and try your model before you go lower.

### Choosing an algorithm

| Algorithm | Cost | Context quality | Best for |
| --------- | ---- | --------------- | -------- |
| `truncate` | Cheap (no extra LLM calls) | Loses detail from old tool outputs and messages | Fast local inference, short tasks, `--fast` mode |
| `context-compressor-llm` | One LLM summarizer call per compression | Preserves a running summary of evicted history | Long tasks, slow-prefill systems, KV-cache-friendly setups |
| `eocc` | One reply per compression, from the server's prompt cache | Keeps a recap for the work ahead, nothing else | Long tasks in contexts of any size, servers with prefix caching |

The summary of `context-compressor-llm` comes from a separate call, which gets long
tool outputs cut short and not what the model thought about them. In a short
context that can cost facts. We had one open-weight model read 18 reports for a
table in a 24,000-token context, three times with each: with `eocc` every value
was right each time, with `context-compressor-llm` in one of the three runs. In a
120,000-token context, with reports four times as long and one run each, both got
every value right; the pause for the compaction was 16 seconds with `eocc` and 24
with `context-compressor-llm`.

Use `--compress-target` to control how much headroom is retained (default
`0.4` = 40%). A higher value keeps more history but triggers compression sooner;
a lower value compresses harder but loses more context. It does not apply to
`eocc`, which keeps only its recap.

---

## Session persistence

Temple Agent mirrors the **complete conversation history** to a JSON file and
reloads it on every startup, so nothing already produced is lost to a crash, a
`kill`, a closed terminal, or `Ctrl+C`.

- **Where** — `.aicsession` in the current working directory by default;
  override with `--session <path>` or turn persistence off with
  `--no-session`. Because the file lives in the working directory, it stays
  writable inside the Landlock sandbox; a `--session` path the sandbox does not
  let it write is reported at startup.
- **When it is written** — after the user request, before every LLM call, right
  after each assistant turn, after every tool result, and again on exit
  (`atexit` plus `SIGTERM`/`SIGHUP` handlers). Writes are atomic
  (temp file → `fsync` → `os.replace`), so the file is never half-written.
- **What is reloaded** — the message history verbatim, plus the session id,
  step count, and cumulative token usage. `--nogui` resumes the conversation
  where the previous run stopped; the TUI restores history at startup and shows
  the session file in the status bar.
- **A corrupt file is never destroyed** — unparseable JSON is moved to
  `.aicsession.corrupt.<timestamp>` and the run starts clean.

The status line at startup reports what happened, e.g.
`[SESSION] Persisting session to /project/.aicsession` or
`[SESSION] Restored 14 messages from .aicsession (session 20260828_134851, step 4)`.

### Saved conversations

`/clear`, closing a tab and `/undo` do not lose a conversation: it goes to
`.aicsessions/`, next to the session file, where the 50 latest are kept (git
ignores the folder). `/sessions` lists them, together with those of the open
tabs and of the directory's other session files:

- **`Enter`** resumes the highlighted one, in this tab if it is empty, else in
  a new one; an open tab's is selected.
- **`F`** forks it: a copy goes on in a tab of its own, and the two are
  independent, but work on the same files. `/fork` does that with the current
  conversation.
- **`X`** twice deletes one that was put away.
- **`Tab`** leads to a filter by title.

In `--nogui` mode `--session .aicsessions/ID.json` goes on with one.

### The session file format

Plain, indented, UTF-8 JSON — deliberately simple enough to read and edit:

```json
{
  "aic_session_version": 1,
  "session_id": "20260828_134851",
  "updated_at": "2026-08-28T13:52:58",
  "reason": "tool_result",
  "model": "gpt-4o",
  "api_base": "https://api.example.com/v1",
  "cwd": "/home/me/project",
  "instance_number": 1,
  "step_count": 4,
  "usage": {
    "input_tokens": 5321,
    "output_tokens": 812,
    "cached_tokens": 4096,
    "billable_tokens": 2037
  },
  "messages": [
    { "role": "system", "content": "You are an expert planning..." },
    { "role": "user", "content": "summarize this repo" },
    { "role": "assistant", "content": null, "tool_calls": [
      { "id": "call_1", "type": "function",
        "function": { "name": "execute_bash",
                      "arguments": "{\"command\": \"ls\"}" } } ] },
    { "role": "tool", "tool_call_id": "call_1", "content": "temple.py\nREADME.md" }
  ]
}
```

`messages` is the raw OpenAI message list, saved **exactly** as the agent holds
it (same roles, `tool_calls`, and `tool_call_id`s). The file also has the
original texts of the files the agent changed (`changes` and `checkpoints`), for
the diffs and [`/undo`](#undo). `reason` records which
checkpoint produced the file (`user_request`, `before_llm_call`,
`assistant_message`, `tool_result`, `loop_terminated`, `process_exit`,
`signal_15`, `interrupted`, `cleared`, …), which makes it easy to tell where a
crashed run stopped.

### Editing a session by hand

Because the `messages` array is stored verbatim, a session can be reshaped with
any text editor or JSON tool:

```bash
# drop the last 6 turns, then resume
python3 - <<'EOF'
import json
d = json.load(open(".aicsession"))
d["messages"] = d["messages"][:-6]
json.dump(d, open(".aicsession", "w"), indent=2)
EOF
python3 temple.py --api-base ... "continue from here"
```

- Change, insert, or delete turns; edits are picked up on the next startup, or
  immediately inside the TUI with `/reload`.
- A **bare JSON array** of messages is accepted in place of the full object, so
  you can paste a transcript straight into the file.
- Invalid content is repaired rather than rejected: a missing system prompt is
  prepended, orphan `tool` messages and empty assistant turns are dropped, and
  consecutive assistant turns are merged (keeping the text and tool calls of
  both). A trailing assistant answer is kept — it is the previous run's final
  reply. Each repair is reported so nothing changes silently.
- If the file ended on an assistant turn that **did** issue tool calls (the
  process died mid-command), the tool calls are answered with a
  `[SESSION RECOVERED]` notice stating the command was **not** re-executed — the
  agent is told not to assume it had any effect, rather than replaying it.

### Multiple instances in one directory

Each process claims its session file with an `flock` on a sidecar
`.aicsession.lock` (the data file itself is atomically replaced, so the lock
lives beside it). Launching a second Temple Agent in the same directory warns
and shifts to a numbered file instead of clobbering the first:

```
[SESSION] WARNING: another Temple Agent instance is already using .aicsession
          in this directory; this instance uses .aicsession2 instead (instance 2)
```

Third instance → `.aicsession3`, and so on. The lock is released by the kernel
when a process exits or dies, so a crashed run can never permanently squatter a
name. `--session <path>` participates in the same numbering
(`<path>2`, `<path>3`, …).

TUI agent tabs use the same scheme: every tab is an agent with its own lock,
so a new tab takes the first free name (`.aicsession2`, …). On startup the TUI
reopens a tab for every other saved session of the directory that no running
agent holds, so tabs survive a restart; closing a tab moves its conversation to
[`.aicsessions/`](#saved-conversations).

### Crash recovery semantics

| Failure | What the file holds | On restart |
| ------- | ------------------- | ---------- |
| `Ctrl+C` / unhandled exception | History through the last completed step, re-saved in `finally` | Resumed verbatim |
| `kill` / terminal closed | Same, via the `SIGTERM`/`SIGHUP` handlers | Resumed verbatim |
| `kill -9` / power loss / segfault | Everything up to the last completed assistant turn or tool result | Resumed; an in-flight tool call is closed with a "not re-executed" notice |
| Hand-broken JSON | Previous good file kept, bad copy saved as `.corrupt.*` | Starts clean |

At most the single in-flight turn — never earlier history — can be missing, and
the only thing never replayed automatically is a shell command that had not
finished when the process died.

---

## Sandboxing (Linux)

By default, on Linux, the agent attempts to enable an OS-level
[Landlock](https://landlock.io/) sandbox using `py-landlock`. When active,
writes are restricted to the current working directory, `/tmp`, `/dev`, and
`/dev/pts`. The status is shown in the agent output panel (green when active,
red when unsandboxed).

### What the sandbox restricts

- **Writes** are limited to the current working directory (recursively),
  `/tmp`, `/dev`, and `/dev/pts`.
- **Reads and execution** are allowed anywhere.
- **Network access** is preserved (so `curl`, `wget`, and the OpenAI client
  still work).
- `/dev` and `/dev/pts` (plus the `IOCTL_DEV` right, Landlock ABI v5) are
  required for PTY allocation.

The sandbox is applied **before** the agent thread starts, so the Landlock
domain covers the whole process — including every command the agent runs, but
not the [MCP servers](#mcp-servers), which start before it.

### Custom limits

Four options narrow the sandbox; without them it behaves as above. They need
Linux and Landlock (network limits need Linux 6.7 or later); if the limits
cannot be applied, the agent refuses to start. The system prompt tells the
model which limits apply.

```bash
temple-agent --sandbox-write "..:./dir1:/usr/src" --sandbox-read "/tmp:/etc" \
             --sandbox-allow-ports "443,80,21"
temple-agent --sandbox-disable-network
```

- **`--sandbox-write PATHS`** (`:`-separated, relative to the current
  directory, each must exist) replaces the writable paths. The current
  directory (it holds `.aicsession`) and `/dev` stay writable. `$TMPDIR` is
  set to a new private directory, removed at exit, so temporary files work
  even without `/tmp`.
- **`--sandbox-read PATHS`** limits reads to these paths, the current
  directory, the write paths and what programs need to run: `/usr`, `/bin`,
  `/sbin`, `/lib*`, `/proc`, `/sys`, `/dev`, basic `/etc` files (dynamic
  linker, name resolution, TLS certificates, users, time zone), the agent's
  own Python, and git's config files (git refuses to start if it cannot read
  them). Execution stays allowed anywhere.
- **`--sandbox-allow-ports PORTS`** (`,`-separated) lets the agent's
  commands open TCP connections only to these ports. **`--sandbox-disable-network`**
  lets them open none. Landlock filters by port, not by host: `443` allows
  HTTPS to any server. UDP (DNS included) is not covered, and binding a port
  (running a server) stays allowed. These limits apply to the commands the
  agent runs (including background jobs and the Shell pane), not to the agent
  process, so it keeps talking to the LLM endpoint whatever its port.

### Enabling / disabling

- The sandbox is attempted automatically on Linux unless `--disable-sandbox`
  is given.
- If `py-landlock` is not installed, the agent simply runs unsandboxed.
- The sandbox is **best-effort** (`strict=False`): on older kernels or unusual
  configurations it degrades gracefully rather than failing hard.

### When it is not applied

The sandbox is only applied on Linux. On other platforms (macOS, Windows) the
agent runs unsandboxed and reports that status at startup.

> **Tip:** The status bar and the startup banner show whether the sandbox is
> active. If you see `[red]Sandbox: off[/red]`, either you passed
> `--disable-sandbox`, `py-landlock` is missing, or you are not on Linux.

---

## Fast mode

`--fast` is designed for local inference and low-latency setups. It:

- Forces the `truncate` context-compression algorithm (no extra LLM
  summarizer calls).
- Uses a smaller, faster system prompt that drops the verbose persistence
  policy, internet-access recipe, PTY notes, and "think carefully" guidance.

This reduces prompt size and latency at the cost of less-detailed operating
instructions for the model.

---

## Environment variables

| Variable | Effect |
| -------- | ------ |
| `AIC_TEMPERATURE_TOOL` | Sampling temperature for agent turns (default `0.7`). |
| `AIC_TEMPERATURE_TEXT` | Temperature for internal text-only calls such as summaries (default `1.0`). |
| `AIC_STREAM_OPTIONS=0` | Do not send `stream_options` (usage reporting) to the endpoint. |
| `AIC_EXTRA_BODY=0` | Do not send `chat_template_kwargs.enable_thinking` to the endpoint. |
| `AIC_DEBUG_DUMP_DIR` | Directory for `--debug` dumps (default `~/.aic`). |
| `NO_COLOR` | Disable colors in `--nogui` mode (they are also off when output is piped). |
| `AIC_API_BASE`, `AIC_MODEL`, `AIC_API_KEY` | Defaults for `--api-base`, `--model` and `--api-key` (`OPENAI_BASE_URL` and `OPENAI_API_KEY` are also read). `AIC_API_KEY` and `OPENAI_API_KEY` are removed from the environment, so the agent's commands cannot see them (export the key again inside a task that needs it). On Linux the process is also made non-dumpable, so they cannot read it from `/proc/<pid>/environ` either; this turns off core dumps and attaching a debugger or `py-spy`. |
| `AIC_AGENTS_API_BASE`, `AIC_AGENTS_MODEL`, `AIC_AGENTS_API_KEY` | Defaults for `--agents-api-base`, `--agents-model` and `--agents-api-key`. The key is removed from the environment like the main one. |

Endpoints that reject `stream_options` or `extra_body` are detected and the
request is retried without them automatically; the variables just skip the
first attempt. The same goes for the reply cap and the temperature: an endpoint
that wants `max_completion_tokens` instead of `max_tokens` (OpenAI's reasoning
models) gets it, one that rejects the cap altogether gets none, and one that
accepts only its default temperature (GPT-5, o-series) is sent none. Each
adjustment is remembered for the rest of the session.

Agent commands run with `PAGER=cat` and `GIT_PAGER=cat` (a pager would wait for
a keypress forever), and the output returned to the model has escape codes
removed and progress-bar redraws collapsed to their final state.

---

## Debugging

- `--debug` dumps the full conversation history before every LLM call to
  `~/.aic/commander-debug-<session>-<timestamp>.txt` (or `AIC_DEBUG_DUMP_DIR`;
  next to the session file, or `/tmp`, when the sandbox forbids `~/.aic`),
  including per-message roles, tool calls, and estimated token counts. Useful
  for diagnosing context-compression or prompt-format issues. With `--debug`,
  a crash of the agent thread also shows its traceback in the agent pane.
- The status bar shows a live estimate of the current context window and the
  cumulative session token total (excluding prompt-cached tokens, which are
  typically not billed).
- The `tests/` directory contains a test suite for truncation, sessions, the
  agent loop and the TUI (driven headless with a fake LLM client). Run it with
  `python3 tests/test_truncation.py --skip-live`.

---

## Project structure

```
├── temple.py            # The entire agent (single-file implementation)
├── requirements.txt  # Python dependencies
├── README.md         # This file
├── changelog.txt     # Release notes, newest first
├── tests/            # Test suite (truncation + core helpers)
└── LICENSE           # Apache 2.0
```

---

## License

This project is licensed under the [Apache License 2.0](LICENSE).
