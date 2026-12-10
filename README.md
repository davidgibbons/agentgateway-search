# Progressive tool discovery for agentgateway

When an agentgateway route exposes many MCP tools, their definitions can fill the agent’s context before it chooses a tool. This add-on runs a broker alongside agentgateway. The agent sees three tools, searches for relevant names, and loads schemas only when it needs them.

Use the broker when most tasks need a small part of a large catalog. Discovery adds round trips. Each search, schema lookup, and invocation still reads the caller’s complete authorized catalog from agentgateway. Concurrent requests in one session can share a refresh.

## Discover and call a tool

In the local acceptance fixture, every caller can use `shared_echo`. Here’s what an MCP client sends as the tool name and arguments at each step.

| Tool | Arguments | What the client gets |
| --- | --- | --- |
| `search_tools` | `{"query":"echo","detail":"brief"}` | A ranked match named `shared_echo`, labeled `default`, with the description `shared echo`. |
| `get_tool_schemas` | `{"names":["shared_echo"]}` | The input schema requires one string field, `value`, and rejects extra fields. |
| `invoke_tool` | `{"name":"shared_echo","arguments":{"value":"fixture-ping"}}` | The upstream tool echoes `fixture-ping`. |

To browse first, call `search_tools` with `{}`. Each service entry gives its target label (`server`), tool count, and up to three example names. Pass `server` to narrow the overview. If you already know the qualified tool name and arguments, call `invoke_tool` directly.

If an invocation returns `outcome_unknown`, the upstream tool may have completed the operation. Check its effect before trying again.

## How requests reach agentgateway

`MCP client → authenticated discovery route → broker → full agentgateway route → upstream tool`

The **discovery route** forwards Streamable HTTP requests to the broker at `/mcp`. The **full route** is the existing agentgateway endpoint serving the underlying tools. The broker exchanges the caller’s discovery-route bearer token for a token with the full-route audience. It builds search results from tools visible to that caller. The full route authorizes each invocation under the caller’s delegated identity.

Start a new MCP session when the caller’s bearer token changes. Sessions belong to the broker process that created them. Route all requests for a session to that replica.

## Test locally

From the repository root, use Docker with Compose v2 and Python 3.9+ with `cryptography` installed. The fixture starts a disposable issuer, agentgateway, and upstream service using synthetic credentials.

```sh
docker build -t tool-broker:local .
python3 acceptance/run.py verify tool-broker:local
```

Success prints `Four broker gates PASS`. The suite checks the three-tool interface, per-caller visibility, credential expiry, and dispatch behavior when an upstream response is lost. See [acceptance tests](acceptance/README.md) for diagnostics.

To run the same TypeScript checks and unit tests as GitHub Actions, use Node.js 24.

```sh
npm ci
npm run check
npm test
```

## Deploy alongside an existing gateway

1. Configure an authenticated discovery route and a full route with distinct OAuth audiences. Register a confidential client with the issuer for RFC 8693 token exchange to the full audience. Store its secret in a Kubernetes Secret in the release namespace.
2. Save the example below as `broker-values.yaml`. Replace the example URLs, audiences, client ID, Secret reference, Gateway name, and image tag. Use a published full commit SHA from `main` or a release tag from a `v*` build. Private images require registry read access.
3. Render and install the chart in the calling Gateway’s namespace. The chart creates a single-replica Deployment, a Service named for the release, and an ingress NetworkPolicy. The policy admits port 8080 from pods in that namespace labeled `gateway.networking.k8s.io/gateway-name` with the configured Gateway name.
4. In your gateway configuration, point the discovery HTTPRoute at Service `mcp-search` on port 8080 and forward the caller’s bearer token to the broker’s `/mcp` endpoint over a private connection. Your gateway configuration owns the HTTPRoute and OAuth policy. Set `BROKER_FULL_URL` to the endpoint serving the upstream tools.

```yaml
image: ghcr.io/davidgibbons/agentgateway-search:REPLACE_WITH_COMMIT_SHA
gatewayName: agentgateway
env:
  - name: BROKER_ISSUER
    value: https://issuer.example.com
  - name: BROKER_LEAN_AUDIENCE
    value: https://gateway.example.com/discovery
  - name: BROKER_FULL_AUDIENCE
    value: https://gateway.example.com/full
  - name: BROKER_FULL_URL
    value: https://gateway.example.com/full/mcp
  - name: BROKER_CLIENT_ID
    value: mcp-search
  - name: BROKER_CLIENT_SECRET
    valueFrom:
      secretKeyRef:
        name: mcp-search-exchange
        key: client-secret
```

```sh
helm template mcp-search ./chart -n agentgateway-system -f broker-values.yaml
helm upgrade --install mcp-search ./chart -n agentgateway-system -f broker-values.yaml --wait
```

**Verify the route.** Connect an MCP client to the discovery URL with a token for the discovery audience. Run `tools/list` and check for exactly `search_tools`, `get_tool_schemas`, and `invoke_tool`. Search for a known read-only tool the caller can use, fetch its schema, then invoke it with valid arguments. Check the result and confirm that the full gateway logged the qualified tool name under the caller’s identity.

### Choose how tools are grouped

The values above use one target label, `default`. Set `BROKER_SERVER_NAME` to give a single target a descriptive label. For multiple targets, choose one mapping mode.

- **Names follow `target_tool`.** Set `BROKER_TARGET_PREFIX` to the string `"true"`. The broker uses the part before the first underscore as the label. Target names must exclude underscores.
- **Custom names.** Set `BROKER_TOOL_SERVERS` to a JSON object mapping each qualified tool name to its target label. Include every tool the deployment may authorize. A visible tool missing from the map fails the caller’s refresh with `catalog_mapping_error`.

To check a custom map, install the Node dependencies, export the deployed `BROKER_TOOL_SERVERS` value, and save the gateway inventory in the same JSON format. The check exits nonzero for missing, mismatched, or extra entries.

```sh
node broker/tool-map.ts gateway-tool-inventory.json
```

### Broker configuration

| Variable | Value |
| --- | --- |
| `BROKER_ISSUER` | OIDC issuer URL. Its discovery document, JWKS, and token endpoint must share an origin. |
| `BROKER_FULL_ISSUER` | Issuer for the exchanged token and its signing keys. Defaults to `BROKER_ISSUER`. |
| `BROKER_EXCHANGE_SCOPE` | Space-separated scopes requested on exchange. Defaults to omitting the parameter. |
| `BROKER_FULL_URL` | Fixed HTTPS Streamable HTTP endpoint of the full gateway. |
| `BROKER_LEAN_AUDIENCE`, `BROKER_FULL_AUDIENCE` | Distinct JWT audiences for the discovery and full routes. |
| `BROKER_CLIENT_ID`, `BROKER_CLIENT_SECRET` | Confidential client authorized for token exchange. |
| `BROKER_PORT` | Optional listen port. Defaults to 8080. Keep 8080 with the supplied chart. |
| `BROKER_SERVER_NAME` | Target label for a single-target gateway. Defaults to `default`. |
| `BROKER_TARGET_PREFIX` | Set to `true` for `target_tool` naming. Mutually exclusive with `BROKER_TOOL_SERVERS`. |
| `BROKER_TOOL_SERVERS` | For a multiplexed gateway, a JSON object mapping each qualified tool name to its target label. Verify it against the gateway's naming configuration. |
| `BROKER_METRICS_PORT` | Optional port for the Prometheus listener. Use a private scrape network. |
| `BROKER_TEST_CLOCK_FILE` | Fixture-only file with Unix seconds. Setting it also permits HTTP for the issuer and full route. Leave it unset for wall time and HTTPS. |

## Protocol, limits, and errors

The broker negotiates MCP revision `2025-06-18` or `2025-11-25` independently on each hop. It relays progress and form elicitation on the originating call stream. URL elicitation and stream resumption are unsupported.

- **Search detail.** Keyword searches return brief results with descriptions up to 240 characters and available MCP risk hints. Exact names default to full detail. Use `detail: "brief"` (alias `"compact"`) or `detail: "full"` to select the response shape.
- **Schema lookup.** Request up to 10 names per call. Results include complete input schemas and any declared output schemas in request order. An unavailable name fails the batch with `tool_unavailable`. If the batch exceeds the 256 KiB response budget, request fewer names.
- **Catalog and result sizes.** Catalog reads allow 32 pages and 4 MiB decoded in total. Tool-call responses have a 1 MiB transport limit. The 256 KiB search budget includes structured results and their text copy. Check `omitted.oversizedSchemas` and `omitted.responseBudget` for excluded matches. An exact full-detail lookup with a schema over 96 KiB returns `schema_too_large`. An exact search with `limit: 1` drops the description if needed. If the match or a service overview still exceeds the budget, the broker returns `response_too_large`.
- **Validation.** If the catalog changes during validation, `catalog_changed` means the caller should fetch the current definition before invoking. Validation uses four workers with bounded schema caches. A deadline returns `validation_timeout`. OpenAPI’s `example` annotation is accepted. Unknown keywords return `unsupported_schema`.
- **Capacity and throttling.** The broker admits 16 pending exchanges within its 256-session capacity. An exchange rejection returns HTTP 403, an issuer outage HTTP 503, and issuer throttling HTTP 429 with a valid upstream `Retry-After` when present. Gateway throttling returns `rate_limited` with `retryAfter` in seconds for a valid delay or HTTP date. Past dates yield zero.

## Metrics

Scrape `GET /metrics` on `BROKER_METRICS_PORT`. Catalog metrics report refresh duration, decoded page and byte totals, and whether the index was reused or rebuilt. Search and invoke metrics report fixed outcome counts. Metrics carry no caller identifiers, search text, tool names, or arguments.

[Apache License, Version 2.0](LICENSE)
