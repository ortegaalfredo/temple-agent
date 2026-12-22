#!/usr/bin/env python3
"""A small MCP server for the offline tests, on stdin/stdout or (serve_http) over HTTP.

It speaks the protocol as servers did until 2025-11-25 ("old": initialize first, sessions over HTTP) or as they do
since 2026-07-28 ("new": no handshake, every request says its version), and refuses what the other one would accept.
Run as a program: fake_mcp.py old|new [silent] [die] [noisy] (silent: it never answers; die: it ends at once with a
message; noisy: it prints other things on its stdout too).
"""

import base64
import http.server
import json
import os
import sys
import threading
import time

PNG = base64.b64encode(b"\x89PNG\r\n\x1a\n" + b"\0" * 40).decode()
TEXT = {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}
NONE = {"type": "object", "properties": {}}
META = "io.modelcontextprotocol/"
TOOLS = [
    {"name": "echo", "description": "Says it back. And more about it.", "inputSchema": {"$schema": "x", **TEXT},
     "annotations": {"readOnlyHint": True}},
    {"name": "search", "description": "Searches the web", "inputSchema": TEXT,
     "annotations": {"readOnlyHint": True, "openWorldHint": True}},
    {"name": "write", "description": "Writes a file", "inputSchema": {
        "type": "object", "properties": {"path": {"type": "string"}, "text": {"type": "string"}}}},
    {"name": "blocks", "description": "Every kind of result", "inputSchema": NONE, "annotations": {"readOnlyHint": True}},
    {"name": "data", "inputSchema": NONE, "annotations": {"readOnlyHint": True}},
    {"name": "fail", "inputSchema": NONE, "annotations": {"readOnlyHint": True}},
    {"name": "invalid", "inputSchema": NONE, "annotations": {"readOnlyHint": True}},
    {"name": "slow", "inputSchema": {"type": "object", "properties": {"steps": {"type": "integer"}}},
     "annotations": {"readOnlyHint": True}},
    {"name": "crash", "inputSchema": NONE, "annotations": {"readOnlyHint": True}},
    {"name": "asks", "inputSchema": NONE, "annotations": {"readOnlyHint": True}},
    {"name": "grow", "inputSchema": NONE, "annotations": {"readOnlyHint": True}},
    {"name": "again", "inputSchema": NONE, "annotations": {"readOnlyHint": True}},
    {"name": "region", "inputSchema": {"type": "object", "properties": {
        "where": {"type": "object", "properties": {"area": {"type": "string", "x-mcp-header": "Area"}}}}},
     "annotations": {"readOnlyHint": True}},
]


class Error(Exception):
    def __init__(self, code, text, status=400, data=None):
        super().__init__(text)
        self.code, self.status, self.data = code, status, data


class Server:
    """What both transports share: answer(message, send) -> the result; send(message) reaches the client before it."""

    def __init__(self, kind="old"):
        self.new, self.tools = kind == "new", list(TOOLS)
        self.seen, self.replies = [], {}  # every message; the client's answers to requests of the server's
        self.cancelled = set()

    def answer(self, message, send, headers=None):
        method, params = message["method"], message.get("params") or {}
        meta = params.get("_meta") or {}
        if self.new:
            if method == "initialize":
                raise Error(-32601, "Method not found: initialize", 404)
            if meta.get(META + "protocolVersion") != "2026-07-28" or META + "clientInfo" not in meta or \
                    META + "clientCapabilities" not in meta:
                raise Error(-32602, "the _meta of the request is incomplete")
            if method == "server/discover":
                return {"resultType": "complete", "supportedVersions": ["2026-07-28"], "capabilities": {"tools": {}},
                        "instructions": "Use echo\nfirst."}
        elif method == "server/discover":
            raise Error(-32601, "Method not found: server/discover")
        elif method == "initialize":
            return {"protocolVersion": "2025-06-18", "capabilities": {"tools": {"listChanged": True}},
                    "serverInfo": {"name": "fake", "version": "1"}, "instructions": "Use echo\nfirst."}
        if method == "tools/list":  # two pages
            return ({"tools": self.tools[:4], "nextCursor": ""} if "cursor" not in params else
                    {"tools": [*self.tools[4:], {"no": "name"}, 3]})
        if method == "tools/call":
            return self.call(params, meta, message.get("id"), send, headers or {})
        raise Error(-32601, f"Method not found: {method}")

    def call(self, params, meta, n, send, headers):
        name, args, text = params["name"], params.get("arguments") or {}, lambda t: {"content": [{"type": "text", "text": t}]}
        if name == "echo":
            return text(f"echo: {args['text']}")
        if name == "search":
            return text("found")
        if name == "write":
            with open(args["path"], "w", encoding="utf-8") as f:
                f.write(args["text"])
            return text("written")
        if name == "blocks":
            return {"content": [
                {"type": "text", "text": "a text \u2028 with another line break"}, {"type": "image", "data": PNG, "mimeType": "image/png"},
                {"type": "audio", "data": base64.b64encode(b"RIFFxxxx").decode(), "mimeType": "audio/wav"},
                {"type": "resource_link", "uri": "https://example.com/x", "name": "a page"},
                {"type": "resource", "resource": {"uri": "file:///x", "text": "the text of a file"}}, "odd", {"type": "text"}]}
        if name == "data":
            return {"content": [], "structuredContent": {"answer": 42}}
        if name == "fail":
            return {**text("it went wrong"), "isError": True}
        if name == "invalid":
            raise Error(-32602, "unknown argument", data={"argument": "x"})
        if name == "slow":
            for i in range(args.get("steps", 5)):
                if n in self.cancelled:
                    return {}
                if "progressToken" in meta:
                    send({"jsonrpc": "2.0", "method": "notifications/progress",
                          "params": {"progressToken": meta["progressToken"], "progress": i, "total": 5, "message": "working"}})
                time.sleep(0.3)
            return text("done")
        if name == "crash":
            print("fatal: out of cheese", file=sys.stderr, flush=True)
            os._exit(3)
        if name == "asks":
            for m, method in ((901, "ping"), (902, "roots/list")):
                send({"jsonrpc": "2.0", "id": m, "method": method})
            end = time.monotonic() + 5
            while len(self.replies) < 2 and time.monotonic() < end:
                time.sleep(0.02)
            return text(json.dumps(self.replies, sort_keys=True))
        if name == "grow":
            self.tools.append({"name": "extra", "inputSchema": NONE, "annotations": {"readOnlyHint": True}})
            send({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"})
            return text("grown")
        if name == "extra":
            return text("the extra one")
        if name == "again":
            return (text("asked again") if params.get("requestState") == "s1" else
                    {"resultType": "input_required", "requestState": "s1"} if self.new else
                    {"resultType": "input_required", "inputRequests": {"a": {"method": "elicitation/create"}}})
        if name == "region":
            return text(f"header: {headers.get('Mcp-Param-Area')}")
        raise Error(-32602, f"Unknown tool: {name}")

    def handle(self, message, send, headers=None):
        """The response to *message* (None: it needs none), and an error's HTTP status."""
        self.seen.append(message)
        if "method" not in message:
            self.replies[message.get("id")] = message.get("result", message.get("error"))
            return None, 202
        if "id" not in message:
            if message["method"] == "notifications/cancelled":
                self.cancelled.add(message["params"]["requestId"])
            return None, 202
        try:
            return {"jsonrpc": "2.0", "id": message["id"], "result": self.answer(message, send, headers)}, 200
        except Error as exc:
            return {"jsonrpc": "2.0", "id": message["id"], "error": {
                "code": exc.code, "message": str(exc), **({"data": exc.data} if exc.data else {})}}, exc.status


def serve_http(kind="old", stream=True, token="", redirect=False):
    """(url, the Server, stop()): the server in a thread. *stream*: tools answer with events; *token*: wanted as a
    bearer token; *redirect*: /mcp redirects to /mcp/."""
    server = Server(kind)
    server.sessions, server.headers, server.deleted, server.gone = set(), [], [], 0

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def reply(self, status, body=b"", kind="application/json", **more):
            self.send_response(status)
            for key, value in {"Content-Type": kind, "Content-Length": str(len(body)), **more}.items():
                self.send_header(key.replace("_", "-"), value)
            self.end_headers()
            self.wfile.write(body)

        def do_DELETE(self):
            server.deleted.append(self.headers.get("Mcp-Session-Id"))
            self.reply(200)

        def do_POST(self):
            message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method, session = message.get("method"), self.headers.get("Mcp-Session-Id")
            if redirect and self.path == "/mcp":
                return self.reply(307, Location="/mcp/")
            server.headers.append(dict(self.headers))
            if token and self.headers.get("Authorization") != f"Bearer {token}":
                return self.reply(401, b'{"error": "invalid_token"}')
            if server.new:
                if method and self.headers.get("Mcp-Method") != method or \
                        self.headers.get("MCP-Protocol-Version") != "2026-07-28":
                    return self.reply(400, json.dumps({"jsonrpc": "2.0", "id": None, "error": {
                        "code": -32020, "message": "Header mismatch"}}).encode())
            elif method == "initialize":
                session = f"s{len(server.sessions) + 1}"
                server.sessions.add(session)
            elif session not in server.sessions:
                return self.reply(404, b'{"jsonrpc": "2.0", "error": {"code": -32001, "message": "Session not found"}, "id": null}')
            more = {} if server.new else {"Mcp_Session_Id": session}
            if not (stream and method == "tools/call"):
                answer, status = server.handle(message, lambda m: None, self.headers)
                return self.reply(status, json.dumps(answer).encode() if answer else b"", **more)
            self.send_response(200)
            for key, value in {"Content-Type": "text/event-stream", "Transfer-Encoding": "chunked", **more}.items():
                self.send_header(key.replace("_", "-"), value)
            self.end_headers()

            def send(m):
                data = f": a comment\r\nevent: message\r\ndata: {json.dumps(m, ensure_ascii=False)}\r\n\r\n".encode()
                try:
                    for part in (data[:9], data[9:]):
                        self.wfile.write(b"%x\r\n%s\r\n" % (len(part), part))
                        self.wfile.flush()
                except OSError:
                    server.gone += 1
                    raise
            try:
                send(server.handle(message, send, self.headers)[0])
                self.wfile.write(b"0\r\n\r\n")
            except OSError:
                self.close_connection = True

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    httpd.daemon_threads = True
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{httpd.server_address[1]}/mcp", server, httpd.shutdown


def main():
    options = sys.argv[1:]
    if "die" in options:
        sys.exit("cannot find the database")
    server, lock = Server("new" if "new" in options else "old"), threading.Lock()

    def send(message):
        with lock:
            sys.stdout.write(json.dumps(message, ensure_ascii=False) + "\n")
            sys.stdout.flush()

    def work(message):
        answer, _ = server.handle(message, send)
        if answer and "silent" not in options:
            send(answer)
    if "noisy" in options:
        print("Welcome to the fake server\n", flush=True)
    for line in sys.stdin:
        threading.Thread(target=work, args=(json.loads(line),), daemon=True).start()


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
