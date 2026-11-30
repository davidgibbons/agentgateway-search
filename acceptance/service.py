"""Disposable HTTP fixtures. Each container mounts only its own data."""
import base64
import hmac
import json
import os
import socket
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

ISSUER = "http://issuer:8080"
LEAN = "https://fixture.invalid/mcp"
FULL = LEAN + "-full"
MARKER = "private_schema_7cab"
TOOLS = [
    {"name": name, "description": name.replace("_", " "), "inputSchema": {
        "type": "object", "required": ["value"], "additionalProperties": False,
        "properties": {"value": {"type": "string", "description": description}}}}
    for name, description in [("shared_echo", "Value to echo"), ("private_count", MARKER)]
]


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, status, obj=None):
        data = json.dumps(obj).encode() if obj is not None else b""
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.server.role == "issuer":
            if self.path == "/jwks":
                return self.send(200, json.loads(Path("/data/jwks").read_text()))
            if self.path == "/.well-known/openid-configuration":
                return self.send(200, {"issuer": ISSUER, "jwks_uri": ISSUER + "/jwks",
                                       "token_endpoint": ISSUER + "/token"})
        self.send(405)

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.server.role == "issuer":
            return self.exchange(body)
        request = json.loads(body)
        method = request["method"]
        if method.startswith("notifications/"):
            return self.send(202)
        if method == "initialize":
            result = {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}},
                      "serverInfo": {"name": "fixture", "version": "1"}}
        elif method == "tools/list":
            result = {"tools": TOOLS}
        elif method == "tools/call":
            params = request["params"]
            # Record dispatch before evaluating arguments or closing the connection.
            with open("/data/events", "a") as stream:
                stream.write(json.dumps(params) + "\n")
            value = params["arguments"].get("value")
            if value == "drop-after-commit":
                self.connection.shutdown(socket.SHUT_RDWR)
                self.close_connection = True
                return
            result = {"content": [{"type": "text", "text": str(value)}]}
        else:
            return self.send(200, {"jsonrpc": "2.0", "id": request["id"],
                                   "error": {"code": -32601, "message": "Unknown method"}})
        self.send(200, {"jsonrpc": "2.0", "id": request["id"], "result": result})

    def exchange(self, body):
        form = {k: v[0] for k, v in parse_qs(body.decode()).items()}
        client, secret = form.get("client_id", ""), form.get("client_secret", "")
        auth = self.headers.get("Authorization", "")
        if auth.startswith("Basic "):
            from urllib.parse import unquote_plus
            pair = base64.b64decode(auth[6:]).decode().split(":", 1)
            if len(pair) == 2:
                client, secret = map(unquote_plus, pair)
        access_type = "urn:ietf:params:oauth:token-type:access_token"
        if (self.path != "/token" or client != LEAN or not hmac.compare_digest(secret, os.environ["SECRET"])
                or form.get("audience") != FULL or form.get("subject_token_type") != access_type
                or form.get("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange"):
            return self.send(400, {"error": "invalid_request"})
        token = json.loads(Path("/data/exchange").read_text()).get(form.get("subject_token"))
        if not token:
            return self.send(400, {"error": "invalid_grant"})
        self.send(200, {"access_token": token, "token_type": "Bearer", "issued_token_type": access_type})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8080), Handler)
    server.role = sys.argv[1]
    server.serve_forever()
