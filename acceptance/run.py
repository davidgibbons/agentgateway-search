"""Black-box acceptance gates for an independently built broker image."""
import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from service import FULL, ISSUER, LEAN, MARKER, TOOLS

HERE = Path(__file__).resolve().parent
INIT = {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "acceptance", "version": "1"}}
CASES = ["group", "grant", "both", "neither"]


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def number(value):
    return encode(value.to_bytes((value.bit_length() + 7) // 8, "big"))


class Fixture:
    def __init__(self, root, image):
        self.root = root
        self.start = int(time.time())
        self.project = "broker-gate-" + secrets.token_hex(5)
        self.env = {**os.environ, "RUN_DIR": str(root), "EXCHANGE_SECRET": secrets.token_urlsafe(),
                    "BROKER_IMAGE": image or "broker-candidate:local"}
        for folder in ("issuer", "gateway", "effects", "clock"):
            (root / folder).mkdir()
        self.key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        nums = self.key.public_key().public_numbers()
        jwks = json.dumps({"keys": [{"kid": "test", "kty": "RSA", "alg": "RS256", "use": "sig",
                                     "n": number(nums.n), "e": number(nums.e)}]})
        for folder in ("issuer", "gateway"):
            (root / folder / "jwks").write_text(jwks)
        self.subjects = {case: secrets.token_hex(16) for case in CASES}
        granted = [self.subjects[c] for c in ("grant", "both")]
        rule = 'mcp.tool.name == "shared_echo" || "/readers" in jwt.groups || jwt.sub in ' + json.dumps(granted)
        cfg = {"mcp": {"port": 3000, "policies": {"jwtAuth": {
            "issuer": ISSUER, "audiences": [FULL], "jwks": {"file": "/fixture/jwks"}},
            "mcpAuthorization": {"rules": [rule]}},
            "targets": [{"name": "fixture", "mcp": {"host": "http://target:8080/mcp"}}]}}
        (root / "gateway/config.json").write_text(json.dumps(cfg))
        self.exchange = {}
        self.clock(self.start)

    def compose(self, *args, stdin=None):
        return subprocess.check_output(["docker", "compose", "-p", self.project, "-f", str(HERE / "compose.yaml"),
                                        *args], env=self.env, text=True, input=stdin, timeout=90).strip()

    def url(self, service, port):
        return "http://" + self.compose("port", service, str(port)) + "/mcp"

    def clock(self, instant):
        temp = self.root / "clock/temp"
        temp.write_text(str(instant))
        temp.replace(self.root / "clock/now")

    def credentials(self, case, *, lean_life=600, full_life=600, removed=False):
        def issue(aud, life):
            payload = {"aud": aud, "iss": ISSUER, "iat": self.start, "exp": self.start + life,
                       "sub": self.subjects[case], "scope": "fixture.read", "jti": secrets.token_hex(12),
                       "groups": ["/readers"] if case in ("group", "both") and not removed else []}
            header = {"alg": "RS256", "kid": "test", "typ": "JWT"}
            data = ".".join(encode(json.dumps(part).encode()) for part in [header, payload])
            return data + "." + encode(self.key.sign(data.encode(), padding.PKCS1v15(), hashes.SHA256()))
        lean, full = issue(LEAN, lean_life), issue(FULL, full_life)
        self.exchange[lean] = full
        temp = self.root / "issuer/temp"
        temp.write_text(json.dumps(self.exchange))
        temp.replace(self.root / "issuer/exchange")
        return lean, full

    def effects(self):
        file = self.root / "effects/events"
        return [json.loads(row) for row in file.read_text().splitlines()] if file.exists() else []

    def requests(self):
        return [line for line in self.compose("logs", "--no-color", "full").splitlines() if "request gateway=" in line]

    def calls(self):
        return [line for line in self.requests()
                if "mcp.method.name=tools/call" in line]


class Client:
    def __init__(self, url, token):
        self.url, self.token, self.session = url, token, None
        self.seq = 0
        hello = self.rpc("initialize", INIT)
        require(hello.get("result", {}).get("protocolVersion") == INIT["protocolVersion"], "initialize failed")
        self.rpc("notifications/initialized", {}, notify=True)

    def rpc(self, method, params, notify=False):
        self.seq += 1
        msg = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notify:
            msg["id"] = self.seq
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream",
                   "Authorization": "Bearer " + self.token, "MCP-Protocol-Version": INIT["protocolVersion"]}
        if self.session:
            headers["Mcp-Session-Id"] = self.session
        try:
            with urlopen(Request(self.url, json.dumps(msg).encode(), headers), timeout=12) as response:
                if method == "initialize":
                    self.session = response.headers.get("Mcp-Session-Id")
                if notify:
                    return {}
                if "text/event-stream" in response.headers.get("Content-Type", ""):
                    for line in response:
                        if line.startswith(b"data:"):
                            event = json.loads(line[5:])
                            if event.get("id") == self.seq:
                                return event
                    raise AssertionError("Stream ended before RPC result")
                reply = json.load(response)
                require(reply.get("id") == self.seq, "Mismatched response id")
                return reply
        except HTTPError as exc:
            return {"http": exc.code, "body": exc.read().decode()}

    def call(self, name, args):
        return self.rpc("tools/call", {"name": name, "arguments": args})

    def catalog(self):
        names = {}
        params = {}
        for _ in range(20):
            result = self.rpc("tools/list", params)["result"]
            for tool in result["tools"]:
                require(tool["name"] not in names, "Duplicate tool in catalog")
                names[tool["name"]] = tool
            if not result.get("nextCursor"):
                return names
            params = {"cursor": result["nextCursor"]}
        raise AssertionError("Unbounded tools/list")


def failed(reply):
    return bool(reply.get("http") or reply.get("error") or reply.get("result", {}).get("isError"))


def echoed(reply, value):
    return not failed(reply) and any(block.get("text") == value for block in reply["result"]["content"])


def wait_client(url, token):
    deadline = time.monotonic() + 25
    while True:
        try:
            return Client(url, token)
        except (URLError, ConnectionError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(.25)


def matches(reply):
    require(not failed(reply), "search_tools returned an error")
    result = reply["result"]
    value = result.get("structuredContent")
    if value is None:
        value = json.loads(result["content"][0]["text"])
    return value["matches"]


def invoke(client, name, args):
    return client.call("invoke_tool", {"name": name, "arguments": args})


def same_error(reply, tool):
    require(failed(reply), "Unavailable tool did not fail")
    stable = {k: v for k, v in reply.items() if k not in ("id", "jsonrpc")}
    return json.dumps(stable, sort_keys=True).replace(tool, "<requested>")


def dispatched_once(rows, subject, name, effects):
    require(len(rows) == 1 and "gen_ai.tool.name=" + name in rows[0].split()
            and "jwt.sub=" + subject in rows[0].split() and effects == 1,
            "Expected one gateway call under the original identity and one upstream effect")


def visible_hits(hits, oracle):
    require(all(hit["name"] in oracle and hit["inputSchema"] == oracle[hit["name"]]["inputSchema"]
                for hit in hits), "Unauthorized hit or incomplete schema")


def expired(reply):
    require(failed(reply) and MARKER not in json.dumps(reply), "Expired authority disclosed data")


def ambiguous(reply, effects, calls):
    detail = json.dumps(reply).lower().replace("_", " ").replace("-", " ")
    require(failed(reply) and ("unknown outcome" in detail or "outcome unknown" in detail),
            "Ambiguous outcome not reported")
    require(effects == calls == 1, "An ambiguous call must dispatch and take effect exactly once")


def has_schema(obj, expected):
    if obj == expected:
        return True
    if isinstance(obj, dict):
        return any(has_schema(value, expected) for value in obj.values())
    if isinstance(obj, list):
        return any(has_schema(value, expected) for value in obj)
    if isinstance(obj, str) and obj.lstrip().startswith(("{", "[")):
        try:
            return has_schema(json.loads(obj), expected)
        except ValueError:
            pass
    return False


def gate(fixture, full_url, candidate_url):
    clients = {}
    for case in CASES:
        lean, full = fixture.credentials(case)
        direct = Client(full_url, full)
        oracle = direct.catalog()
        expected = {"shared_echo"} if case == "neither" else {"shared_echo", "private_count"}
        require(set(oracle) == expected, f"{case}: full-route fixture policy mismatch")
        args = {"value": "fixture-ping"}
        for name in ("shared_echo", "private_count"):
            count = len(fixture.effects())
            log_offset = len(fixture.calls())
            result = direct.call(name, args)
            allowed = name in expected
            require(echoed(result, "fixture-ping") if allowed else failed(result), "Full oracle call mismatch")
            require(len(fixture.effects()) - count == int(allowed), "Full oracle effects mismatch")
            if allowed:
                dispatched_once(fixture.calls()[log_offset:], fixture.subjects[case], name, len(fixture.effects()) - count)
        if candidate_url:
            broker = wait_client(candidate_url, lean)
            clients[case] = broker
            discovery_tools = {"get_tool_schemas", "invoke_tool", "search_tools"}
            require(set(broker.catalog()) == discovery_tools, "Incorrect broker tool surface")
            # First invoke is intentionally before any search.
            for name in ("private_count", "shared_echo"):
                before, logs = len(fixture.effects()), len(fixture.calls())
                result = invoke(broker, name, args)
                allowed = name in expected
                require(echoed(result, "fixture-ping") if allowed else failed(result), f"{case}: invoke {name}")
                require(len(fixture.effects()) - before == int(allowed), "Unexpected upstream effects")
                if allowed:
                    rows = fixture.calls()[logs:]
                    dispatched_once(rows, fixture.subjects[case], name, len(fixture.effects()) - before)
                reply = broker.call("search_tools", {"query": name, "detail": "full"})
                hits = matches(reply)
                visible_hits(hits, oracle)
                lookup = broker.call("get_tool_schemas", {"names": [name]})
                if allowed:
                    require(hits and hits[0]["name"] == name, "Exact match missing from first position")
                    schemas = matches(lookup)
                    require([hit["name"] for hit in schemas] == [name], "Exact schema lookup returned the wrong tool")
                    visible_hits(schemas, oracle)
                else:
                    require(MARKER not in json.dumps(reply), "Restricted schema leaked in search")
                    missing = broker.call("get_tool_schemas", {"names": ["unknown_fixture_tool"]})
                    require(same_error(lookup, name) == same_error(missing, "unknown_fixture_tool")
                            and MARKER not in json.dumps(lookup), "Restricted schema leaked in lookup")
            require(set(broker.catalog()) == discovery_tools, "Discovery changed the tool list")
        print(case, "oracle + broker PASS" if candidate_url else "oracle PASS", flush=True)
    if not candidate_url:
        direct = Client(full_url, fixture.credentials("group")[1])
        before, logs = len(fixture.effects()), len(fixture.calls())
        dropped = direct.call("private_count", {"value": "drop-after-commit"})
        require(failed(dropped), "Fault fixture unexpectedly returned success")
        dispatched_once(fixture.calls()[logs:], fixture.subjects["group"], "private_count", len(fixture.effects()) - before)
        print("Post-commit transport fault observed through gateway", flush=True)
        return
    hidden = clients["neither"]
    a = invoke(hidden, "private_count", {})
    b = invoke(hidden, "unknown_fixture_tool", {})
    require(same_error(a, "private_count") == same_error(b, "unknown_fixture_tool")
            and MARKER not in json.dumps(a), "Hidden schema or distinguishable hidden-tool error")
    user = clients["group"]
    before, logs = len(fixture.effects()), len(fixture.calls())
    invalid = invoke(user, "private_count", {"value": 3})
    require(failed(invalid) and has_schema(invalid, TOOLS[1]["inputSchema"]), "Visible validation error missing complete schema")
    require(len(fixture.effects()) == before and len(fixture.calls()) == logs, "Invalid call dispatched")
    dropped = invoke(user, "private_count", {"value": "drop-after-commit"})
    ambiguous(dropped, len(fixture.effects()) - before, len(fixture.calls()) - logs)
    # Move time forward monotonically. Independent callers exercise both expiry orderings.
    for case, lean_life, full_life in (("group", 120, 300), ("grant", 300, 180)):
        token, _ = fixture.credentials(case, lean_life=lean_life, full_life=full_life)
        client = Client(candidate_url, token)
        expiry = fixture.start + min(lean_life, full_life)
        fixture.clock(expiry - 1)
        require(matches(client.call("search_tools", {"query": "private_count"}))[0]["name"] == "private_count",
                "Access lost before expiry")
        fixture.clock(expiry)
        before, logs = len(fixture.effects()), len(fixture.requests())
        for reply in (client.call("search_tools", {"query": "private_count"}),
                      client.call("get_tool_schemas", {"names": ["private_count"]}),
                      invoke(client, "private_count", {"value": "expired"})):
            expired(reply)
        require(len(fixture.effects()) == before and len(fixture.requests()) == logs, "Expired credential used on full route")
    renewed, full = fixture.credentials("group", removed=True)
    require(set(Client(full_url, full).catalog()) == {"shared_echo"}, "Renewed oracle mismatch")
    fresh = Client(candidate_url, renewed)
    require(all(hit["name"] == "shared_echo" for hit in matches(fresh.call("search_tools", {"query": "private_count"}))),
            "Prior catalog survived scope reduction")
    before = len(fixture.effects())
    require(failed(invoke(fresh, "private_count", {"value": "renewed"})) and len(fixture.effects()) == before,
            "Lost edge still callable")
    print("Four broker gates PASS", flush=True)


def verify_fixture(fixture, lean, token):
    # Probe from a front-only node, the same network placement as the candidate.
    probe = """
import json, os, socket, sys
from urllib.parse import urlencode
from urllib.request import urlopen
lean, client, audience, target_ip = json.load(sys.stdin)
try:
    socket.create_connection((target_ip, 8080), timeout=1).close()
except OSError:
    pass
else:
    raise RuntimeError("Upstream reachable from the candidate network")
form = dict(client_id=client, client_secret=os.environ["SECRET"], subject_token=lean,
            grant_type="urn:ietf:params:oauth:grant-type:token-exchange", audience=audience,
            subject_token_type="urn:ietf:params:oauth:token-type:access_token")
with urlopen("http://issuer:8080/token", urlencode(form).encode(), timeout=5) as r:
    print(json.load(r)["access_token"])
"""
    container = fixture.compose("ps", "-q", "target")
    network = json.loads(subprocess.check_output(["docker", "inspect", container]))[0]["NetworkSettings"]["Networks"]
    target_ip = network[fixture.project + "_upstream"]["IPAddress"]
    issued = fixture.compose("exec", "-T", "issuer", "python", "-c", probe,
                             stdin=json.dumps([lean, LEAN, FULL, target_ip]))
    require(issued == token, "Exchange did not issue the expected subject-bound token")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="mode", required=True)
    sub.add_parser("fixture")
    sub.add_parser("verify").add_argument("image")
    args = parser.parse_args()
    image = getattr(args, "image", None)
    if image:
        import sys
        subprocess.run([sys.executable, str(HERE / "test_controls.py")], check=True)
        subprocess.run(["docker", "image", "inspect", image], stdout=subprocess.DEVNULL, check=True)
    with tempfile.TemporaryDirectory() as path:
        fixture = Fixture(Path(path), image)
        try:
            fixture.compose("up", "-d", "--pull", "missing", "issuer", "target", "full", "ingress")
            full = fixture.url("ingress", 3000)
            lean, token = fixture.credentials("both")
            wait_client(full, token)
            verify_fixture(fixture, lean, token)
            url = None
            if image:
                fixture.compose("up", "-d", "--no-build", "--pull", "never", "candidate")
                url = fixture.url("ingress", 8080)
            gate(fixture, full, url)
        finally:
            fixture.compose("--profile", "candidate", "down", "--timeout", "1", "--volumes", "--remove-orphans")


if __name__ == "__main__":
    main()
