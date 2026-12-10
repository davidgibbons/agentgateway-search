# Broker acceptance tests

The suite compares the broker’s public MCP interface with a real agentgateway full route. A disposable issuer supplies caller credentials, and an upstream service records each tool call so the suite can detect duplicate effects.

## Run the suite

Follow the [local test instructions](../README.md#test-locally) to build the image and run all four checks. On first use, Compose pulls the pinned agentgateway and Python images. Each run uses a separate Compose project and removes its containers, volumes, and temporary credentials on exit. A missing local broker image or a failed check exits nonzero.

## Diagnose a failure

Run either command from the repository root.

```sh
python3 acceptance/test_controls.py
```

This checks that the harness rejects deliberately incorrect observations. The full verification run also executes these controls.

```sh
python3 acceptance/run.py fixture
```

This exercises the issuer, full gateway, network isolation, and upstream disconnect without starting the broker. A passing run prints `Post-commit transport fault observed through gateway`. If this passes and broker verification fails, compare the failed assertion against the checks below.

## What the suite checks

1. **Dispatch and identity.** The broker lists exactly the three discovery tools. A caller can invoke a known tool before searching. Each allowed invocation produces one gateway log entry under the caller’s identity and one upstream effect. The broker’s network cannot reach the upstream directly.
2. **Tool visibility.** Four callers have a group, a grant, both, or neither. Every caller can use `shared_echo`. Only eligible callers can use `private_count`. The suite compares search results and schemas with the full route and checks that hidden tools and unknown names give equivalent lookup and invocation errors.
3. **Credential expiry.** The fixture advances its clock to the earlier of the incoming and exchanged token expiries. From that instant, search, lookup, and invocation fail without contacting the full route. A new session after group removal sees the reduced catalog.
4. **Validation and lost responses.** Invalid arguments return the visible tool’s input schema without dispatch. When the upstream records an effect and then disconnects, the broker reports an unknown outcome. The suite checks for exactly one gateway call and one upstream effect.

The harness connects directly to the broker. Check the deployed discovery route and your MCP client separately using the [deployment smoke test](../README.md#deploy-alongside-an-existing-gateway).
