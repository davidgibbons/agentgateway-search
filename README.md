# Tool broker

Licensed under the [Apache License, Version 2.0](LICENSE).

The broker exposes `search_tools`, `get_tool_schemas`, and `invoke_tool` at `/mcp` over Streamable HTTP. It exchanges the caller's bearer token for a full-route token and uses the full gateway's tool list and call decisions. A new bearer token requires a new MCP session.

## Build and verify

Requires Docker with Compose v2, Python 3.9+ with `cryptography`, and Node.js 24 for the TypeScript checks.

```sh
npm ci
npm run check
npm test
docker build -t tool-broker:local .
python3 acceptance/run.py fixture
python3 acceptance/run.py verify tool-broker:local
```

GitHub Actions tests pull requests and pushes. After tests pass on `main` or a `v*` tag, it publishes a Linux amd64/arm64 image to `ghcr.io/<owner>/<repository>`, tagged with the full commit SHA on `main` or the release tag. Pulling a private package requires registry read access.

Verification uses synthetic credentials and a disposable gateway. Success prints `Four broker gates PASS`.

## Run

Export the following values for your test gateway and issuer. Supply the client secret through the environment.

| Variable | Value |
| --- | --- |
| `BROKER_ISSUER` | OIDC issuer URL. Its discovery document, JWKS, and token endpoint must share an origin. |
| `BROKER_FULL_ISSUER` | Issuer for the exchanged token and its signing keys. Defaults to `BROKER_ISSUER`. |
| `BROKER_EXCHANGE_SCOPE` | Space-separated scopes requested on exchange. Defaults to omitting the parameter. |
| `BROKER_FULL_URL` | Fixed HTTPS Streamable HTTP endpoint of the full gateway. |
| `BROKER_LEAN_AUDIENCE`, `BROKER_FULL_AUDIENCE` | Distinct JWT audiences for the lean and full resources. |
| `BROKER_CLIENT_ID`, `BROKER_CLIENT_SECRET` | Confidential client authorized for token exchange. |
| `BROKER_PORT` | Optional listen port. Defaults to 8080. |
| `BROKER_SERVER_NAME` | Target label for a single-target gateway. Defaults to `default`. |
| `BROKER_TOOL_SERVERS` | For a multiplexed gateway, a JSON object mapping each qualified tool name to its target label. Verify it against the gateway's naming configuration. |
| `BROKER_METRICS_PORT` | Optional port for the Prometheus listener. Use a private scrape network. |
| `BROKER_TEST_CLOCK_FILE` | Fixture-only file with Unix seconds. Setting it also permits HTTP for the issuer and full route. Leave it unset for wall time and HTTPS. |

```sh
docker run --rm -p 127.0.0.1:8080:8080 \
  -e BROKER_ISSUER -e BROKER_FULL_URL \
  -e BROKER_LEAN_AUDIENCE -e BROKER_FULL_AUDIENCE \
  -e BROKER_CLIENT_ID -e BROKER_CLIENT_SECRET \
  -e BROKER_SERVER_NAME -e BROKER_TOOL_SERVERS tool-broker:local
```

Use a private connection from the authenticated lean gateway and route session traffic to the owning replica. The broker negotiates the 2025-06-18 or 2025-11-25 handshake revision independently on each hop. It relays progress and form elicitation on the originating call stream. URL elicitation and stream resumption are outside this profile.

Each search, schema lookup, or invoke reads the caller's complete authorized catalog. Concurrent requests in a session can share an in-flight refresh. Visibility reflects that list read, and the full gateway checks authorization again when it receives the call. If a refresh changes the catalog during argument validation, the broker returns `catalog_changed`. Look up the current definition before invoking. An `outcome_unknown` result means the operation may have completed. Check its effect before issuing another invocation.

The catalog budget is 4 MiB across all decoded `tools/list` results, with up to 32 pages. Tool-call responses have a separate 1 MiB transport limit. The 256 KiB search budget covers the serialized MCP result, including both the structured matches and their text copy. Search returns usable matches with `omitted.oversizedSchemas` or `omitted.responseBudget` when limits exclude ranked hits. An exact match whose schema exceeds 96 KiB returns `schema_too_large` in full detail. For an exact-name lookup with `limit: 1`, the broker drops the description if needed to fit the response budget. If the remaining match still exceeds the budget, it returns `response_too_large`. Validation uses four workers with a bounded schema cache per worker and returns `validation_timeout` if the deadline expires. Schemas may include the OpenAPI `example` annotation. Unknown schema keywords produce `unsupported_schema`.

The broker admits up to 16 pending exchanges within the 256-session capacity. An explicit exchange rejection returns HTTP 403. Issuer outages return HTTP 503, and throttling returns HTTP 429 with the issuer's valid `Retry-After` header when present. Gateway throttling returns `rate_limited` with `retryAfter` in seconds for a valid delay or HTTP date. Past dates yield zero.

## Progressive disclosure

Call `search_tools({})` to see which services the caller can use. Each entry in `services` contains the `server` label, its `toolCount`, and up to three qualified tool names in `examples`. Pass `server` to scope the overview to one service. An empty catalog returns `{"services":[]}`. An overview exceeding the 256 KiB search budget returns `response_too_large`.

The discovery flow follows [FastMCP Code Mode's staged discovery](https://gofastmcp.com/docs/servers/transforms/code-mode).

1. Use `search_tools` with a keyword query to get ranked qualified names, server labels, one-line descriptions capped at 240 characters, and available MCP risk hints. Use `detail: "brief"` to get that view even for an exact name. `"compact"` is an alias.
2. Pass the selected qualified names to `get_tool_schemas({ names: [...] })` to get their complete input schemas and any output schemas declared by the upstream tools, in request order. Send up to 10 names per call. If any name is unavailable, the lookup returns `tool_unavailable`. If any input or output schema exceeds 96 KiB, it returns `schema_too_large`. If the batch exceeds the 256 KiB response budget, retry with fewer names.
3. Call `invoke_tool` with the qualified name and arguments. If you already know both, call it directly.

Searches that exactly match a visible tool name still return full detail by default. Pass `detail: "full"` to include schemas in broader searches.

## Gateway tool map

For agentgateway routes that qualify every tool as `target_tool`, set `BROKER_TARGET_PREFIX=true`. Target names must exclude underscores. The broker discovers tools with the caller's token and derives the server label from each returned name.

For gateways with a custom naming scheme, export the gateway's complete configured inventory of qualified names and target labels as a JSON object. Include every tool the deployment may authorize, including restricted tools. Compare it with the broker's deployment environment.

```sh
node broker/tool-map.ts gateway-tool-inventory.json
```

The check exits nonzero for missing, mismatched, or extra entries. A visible tool without an ownership mapping fails the caller's refresh with `catalog_mapping_error`.

## Metrics

Scrape `GET /metrics` on `BROKER_METRICS_PORT`. Catalog metrics report refresh duration, decoded page and byte totals, and whether the index was reused or rebuilt. Search and invoke metrics report fixed outcome counts. Metrics carry no caller identifiers, search text, tool names, or arguments.

## Helm

Use the Git chart at `chart/` with the release name as the broker Service name. Set `image` to the broker image, `gatewayName` to the calling Gateway in the release namespace, and `env` to the broker environment entries listed above. Supply the exchange credential with a Kubernetes Secret reference. The consuming repository owns the HTTPRoute and OAuth policy.

```sh
helm upgrade --install mcp-search ./chart -n agentgateway-system -f home-values.yaml
```
