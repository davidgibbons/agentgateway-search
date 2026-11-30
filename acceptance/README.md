# Broker implementation handoff

Build a candidate image that passes the four broker gates in this directory. The harness owns the issuer, full gateway, upstream, clock, expected results and effect counter. It runs the image through its normal MCP HTTP interface. See the [broker README](../README.md) for search behavior and limits.

## Running the gates

Requires Python 3.9+, the Python `cryptography` package, Docker, and Docker Compose v2. The fixture pulls the pinned Python and agentgateway image tags on first use. Run from the project root.

```sh
python3 acceptance/test_controls.py
python3 acceptance/run.py fixture
python3 acceptance/run.py verify your-broker:local
```

The first command tries intentionally broken observations. The second proves the real gateway's identity matrix, network isolation, synthetic exchange, qualified tool logging and post-commit disconnect fixture. The third requires a locally built candidate image, runs the negative controls, and compares the candidate against the gateway. A successful candidate run prints `Four broker gates PASS` and exits zero. A missing image or failing assertion exits nonzero. Each run creates a unique Compose project and removes its containers and temporary credentials on exit.

Use the reviewed harness revision in an independent checkout for the required CI job. Give that job the candidate image by digest or immutable artifact. Keep the workflow, harness code, fixtures and expected values under owner review. This workspace has no configured repository or branch protection. Those settings belong to the eventual hosting repository.

## Candidate contract

Listen on `0.0.0.0:8080/mcp` using Streamable HTTP and the handshake profile `2025-06-18`. Accept the caller's bearer token per request. The harness connects directly to this broker ingress. The real full gateway performs JWT verification and MCP authorization, then calls the counted upstream. The fixture uses separate services to distinguish routes; the full gateway's internal path is `/mcp` and its OAuth resource audience ends in `/mcp-full`.

| Configuration from Compose | Meaning |
|---|---|
| `BROKER_PORT`, `BROKER_FULL_URL` | Broker listen port and fixed callback endpoint |
| `BROKER_ISSUER` | Synthetic issuer with OIDC discovery, JWKS and RFC 8693 token endpoint |
| `BROKER_LEAN_AUDIENCE`, `BROKER_FULL_AUDIENCE` | Expected incoming and delegated audiences |
| `BROKER_CLIENT_ID`, `BROKER_CLIENT_SECRET` | Confidential client credentials for exchange using Basic auth or form credentials |
| `BROKER_TEST_CLOCK_FILE` | Read-only file containing Unix seconds. In the test image's clock adapter, read it when checking JWT expiry, cached credentials and catalog freshness. Production uses wall time. |

The issuer accepts a subject token and the configured full audience. Each run generates an RSA signing key, opaque subjects and a client secret. The issuer returns the preassigned signed delegated token for a valid exchange. The test clock can therefore move past either expiry without sleeping or letting a new exchange silently extend the scenario. The fixture uses local HTTP and ephemeral grants.

## Observable requirements

1. The broker exposes exactly `search_tools` and `invoke_tool`. A valid bare invoke works before search. For every allowed call the target records one effect and the full gateway logs exactly one call under the subject and real tool name. A process on the candidate network cannot reach the target's IP.
2. Match the full gateway for group-only, grant-only, both and neither callers on the same running broker. All can call `shared_echo`. Eligible callers also see `private_count`. Exact name searches rank the visible tool first and return its complete schema. Hidden and nonexistent calls have the same client-facing error shape after normalizing the requested name and JSON-RPC ID. An invalid call to a hidden tool reveals no private schema.
3. At one second before the earlier credential expiry the tool remains searchable. At expiry the same session's search and invoke fail without using the full route or exposing private schema. This runs once with a shorter incoming token and once with a shorter delegated token. A replacement credential for the same subject after group removal sees the reduced catalog.
4. Invalid arguments for a visible tool return its full input schema with zero dispatches. For the ambiguous-outcome fixture, the upstream records the effect then closes the transport. Report an error identifying the outcome as unknown, for example `outcome_unknown`. The gateway and upstream each observe exactly one call.

The suite observes operations through the returned response. Retry queues and long-running background work require additional lifecycle testing if introduced. The two MVP tools, the first four guardrails, and fixed catalog membership are the scope of this handoff. Session cross-talk, exporter redaction, size limits and host approval remain separate pilot gates. Verify host-specific behavior separately before advertising client compatibility.
