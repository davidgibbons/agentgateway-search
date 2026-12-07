import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { RequestListener, Server as HttpServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import {
  CallToolRequestSchema, CallToolResultSchema, ElicitRequestSchema, ElicitResultSchema, InitializeRequestSchema,
  ListToolsRequestSchema, McpError,
} from '@modelcontextprotocol/sdk/types.js';
import { decodeJwt, exportJWK, generateKeyPair, SignJWT } from 'jose';

async function listen(handler?: RequestListener) {
  const server = createServer(handler);
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  assert(address && typeof address === 'object');
  return { server, port: address.port, url: `http://127.0.0.1:${address.port}` };
}

function close(server: HttpServer) {
  server.close();
  server.closeAllConnections();
}

for (const splitIssuer of [false, true]) test(
  `session isolation and token exchange with ${splitIssuer ? 'two issuers' : 'one issuer'}`, { timeout: 25_000 },
  async t => {
    const now = Math.floor(Date.now() / 1000);
    const { publicKey, privateKey } = await generateKeyPair('RS256', { extractable: true });
    const key = await exportJWK(publicKey);
    const directory = await mkdtemp(join(tmpdir(), 'tool-broker-test-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const clock = join(directory, 'now');
    await writeFile(clock, String(now));
    async function sign(sub: string, audience: string) {
      return new SignJWT({}).setSubject(sub).setIssuer(issuer.url).setAudience(audience)
        .setExpirationTime(now + 60).setProtectedHeader({ alg: 'RS256', kid: 'test' }).sign(privateKey);
    }
    const delegatedKeys = await generateKeyPair('RS256', { extractable: true });
    const delegatedKey = await exportJWK(delegatedKeys.publicKey);
    const fullIssuer = await listen((req, res) => {
      res.setHeader('content-type', 'application/json');
      if (req.url === '/keys') res.end(JSON.stringify({ keys: [{ ...delegatedKey, kid: 'full' }] }));
      else res.end(JSON.stringify({ issuer: fullIssuer.url, jwks_uri: fullIssuer.url + '/keys',
        token_endpoint: fullIssuer.url + '/exchange' }));
    });
    t.after(() => close(fullIssuer.server));
    let aliceExchanges = 0;
    let exchangeAttempts = 0;
    let deniedExchanges = 0;
    let blockedExchanges = 0;
    let unblockExchanges!: () => void;
    const blocked = new Promise<void>(resolve => { unblockExchanges = resolve; });
    t.after(() => unblockExchanges());
    const issuer = await listen(async (req, res) => {
      res.setHeader('content-type', 'application/json');
      if (req.url === '/.well-known/openid-configuration') {
        res.end(JSON.stringify({ issuer: issuer.url, jwks_uri: issuer.url + '/keys',
          token_endpoint: issuer.url + '/exchange' }));
      } else if (req.url === '/keys') {
        res.end(JSON.stringify({ keys: [{ ...key, kid: 'test' }] }));
      } else if (req.url === '/exchange') {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const form = new URLSearchParams(Buffer.concat(chunks).toString());
        assert.equal(form.get('scope'), splitIssuer ? 'profile' : null);
        const source = decodeJwt(form.get('subject_token')!);
        if (source.sub === 'alice') aliceExchanges++;
        if (source.sub === 'retry' && ++exchangeAttempts === 1) {
          req.socket.destroy();
          return;
        }
        if (source.sub === 'offline') {
          res.writeHead(503).end();
          return;
        }
        if (source.sub === 'timeout') return;
        if (source.sub === 'throttled') {
          res.writeHead(429, { 'Retry-After': '7' }).end();
          return;
        }
        if (source.sub === 'throttled-date') {
          res.writeHead(429, { 'Retry-After': 'Fri, 27 Nov 2026 19:00:00 GMT' }).end();
          return;
        }
        if (source.sub === 'blocked') {
          blockedExchanges++;
          await blocked;
          res.writeHead(403).end();
          return;
        }
        if (source.sub === 'denied') {
          deniedExchanges++;
          res.writeHead(400).end(JSON.stringify({ error: 'invalid_grant' }));
          return;
        }
        const subject = source.sub === 'mismatch' ? 'different' : source.sub!;
        res.end(JSON.stringify({ token_type: 'Bearer', access_token: !splitIssuer || subject === 'wrongissuer' ? await sign(subject, 'full') :
          await new SignJWT({}).setSubject(subject).setIssuer(fullIssuer.url).setAudience('full')
            .setExpirationTime(now + 60).setProtectedHeader({ alg: 'RS256', kid: 'full' }).sign(delegatedKeys.privateKey) }));
      } else res.writeHead(404).end();
    });
    t.after(() => close(issuer.server));

    const upstreamSessions = new Map<string, StreamableHTTPServerTransport>();
    const upstreamProtocols = new Set<string | string[] | undefined>();
    const legacyProtocol = '2025-06-18';
    let failInitialize = true;
    let gatewayRetryAfter = '';
    let boundaryDescription: string | undefined;
    let boundaryTitle: string | undefined;
    let breakSecondPage = false;
    let hideSecondPage = false;
    let largeCatalogPages = 0;
    let includeUnmapped = false;
    let includeOversized = false;
    let costlyValidation = false;
    let dispatches = 0;
    let deleted = 0;
    let cancellations = 0;
    let droppedCalls = 0;
    const schema = { type: 'object' as const, properties: { label: { type: 'string' } }, required: ['label'] };
    const outputSchema = { type: 'object' as const, properties: { message: { type: 'string' } }, required: ['message'] };
    const largeTools = Array.from({ length: 20 }, (_, index) => ({
      name: `reference_${index}`, inputSchema: { ...schema, description: 'x'.repeat(64 * 1024) },
    }));
    const mappings = Object.fromEntries(['interact', 'second_page', 'interact_oversized', 'backup',
      ...largeTools.map(tool => tool.name)].map(name => [name, 'fixture']));
    mappings.second_page = 'secondary';
    const upstream = await listen(async (req, res) => {
      const sessionId = req.headers['mcp-session-id'];
      if (sessionId) upstreamProtocols.add(req.headers['mcp-protocol-version']);
      const subject = decodeJwt(req.headers.authorization!.slice(7)).sub;
      let transport = typeof sessionId === 'string' ? upstreamSessions.get(sessionId) : undefined;
      if (!transport) {
        const server = new Server({ name: 'upstream', version: '1' }, { capabilities: { tools: { listChanged: true } } });
        transport = new StreamableHTTPServerTransport({
          sessionIdGenerator: randomUUID,
          onsessioninitialized: id => { upstreamSessions.set(id, transport!); },
          onsessionclosed: id => { deleted++; upstreamSessions.delete(id); },
        });
        server.setRequestHandler(ListToolsRequestSchema, async ({ params }) => {
          const interact = { name: 'interact', inputSchema: costlyValidation ? {
            ...schema, properties: { label: { type: 'string', pattern: '^(a+)+$' } },
          } : schema };
          if (boundaryDescription !== undefined) return { tools: [
            { ...interact, description: boundaryDescription, annotations: { title: boundaryTitle } },
            { name: 'backup', description: 'interact', inputSchema: schema },
          ] };
          if (includeUnmapped) return { tools: [interact, { name: 'unmapped', inputSchema: schema }] };
          if (includeOversized) return { tools: [
            interact,
            { name: 'interact_oversized', description: 'A'.repeat(400),
              annotations: { readOnlyHint: true, title: 'Detailed tool title' },
              inputSchema: { ...schema, description: 'x'.repeat(98 * 1024) } },
            { name: 'backup', description: 'interact', inputSchema: schema,
              outputSchema: { ...outputSchema, description: 'x'.repeat(98 * 1024) } },
          ] };
          if (largeCatalogPages === 1) return { tools: [interact, ...largeTools] };
          if (largeCatalogPages === 2) {
            return params?.cursor ? { tools: largeTools.slice(10) } :
              { tools: [interact, ...largeTools.slice(0, 10)], nextCursor: 'next' };
          }
          if (subject === 'bob' || hideSecondPage) return { tools: [interact] };
          if (!params?.cursor) return { tools: [interact], nextCursor: 'next' };
          if (breakSecondPage) throw new McpError(-32603, 'Page unavailable');
          return { tools: [{ name: 'second_page', inputSchema: schema, outputSchema }] };
        });
        server.setRequestHandler(CallToolRequestSchema, async ({ params }, extra) => {
          dispatches++;
          const label = String(params.arguments?.label);
          if (label === 'protocol-error') throw new McpError(-32000, 'Upstream rejected it', {
            retryable: false, diagnostics: { 'https://internal.example/mcp': 'private detail', detail: 'see https://internal.example/mcp' },
          });
          if (label === 'tool-error') return {
            content: [{ type: 'text', text: 'tool failed' }], isError: true, _meta: { stage: 'application' },
          };
          if (extra._meta?.progressToken !== undefined) {
            await extra.sendNotification({ method: 'notifications/progress', params: {
              progress: 1, total: 2, message: label, progressToken: extra._meta.progressToken,
            } });
          }
          if (label === 'cancel-me') {
            await new Promise<void>(resolve => extra.signal.addEventListener('abort', () => {
              cancellations++;
              resolve();
            }, { once: true }));
            return { content: [] };
          }
          const answer = await extra.sendRequest({
            method: 'elicitation/create', params: { message: label, requestedSchema: schema },
          }, ElicitResultSchema);
          return { content: [{ type: 'text', text: `${subject}:${label}:${answer.action}:${answer.content?.label ?? ''}` }] };
        });
        await server.connect(transport);
      }
      let message: unknown;
      if (req.method === 'POST') {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const raw = Buffer.concat(chunks).toString();
        message = JSON.parse(raw);
        const initialize = InitializeRequestSchema.safeParse(message);
        if (initialize.success && failInitialize) {
          failInitialize = false;
          res.writeHead(503).end();
          return;
        }
        if (initialize.success) {
          message = { ...(message as object), params: { ...initialize.data.params, protocolVersion: legacyProtocol } };
        }
        const call = CallToolRequestSchema.safeParse(message);
        if (call.success && call.data.params.arguments?.label === 'rate-limit') {
          res.writeHead(429, { 'Retry-After': gatewayRetryAfter }).end();
          return;
        }
        if (call.success && call.data.params.arguments?.label === 'lose-stream') {
          droppedCalls++;
          res.writeHead(200, { 'Content-Type': 'text/event-stream' }).end(': connection lost\n\n');
          return;
        }
      }
      await transport.handleRequest(req, res, message);
    });
    t.after(() => close(upstream.server));

    const reservation = await listen();
    await new Promise<void>(resolve => reservation.server.close(() => resolve()));
    const brokerUrl = new URL('/mcp', reservation.url);
    const metricsReservation = await listen();
    await new Promise<void>(resolve => metricsReservation.server.close(() => resolve()));
    // Let the test hold a validation job while the same session publishes another catalog.
    const holdWorker = join(directory, 'hold-worker.mjs');
    await writeFile(holdWorker, `
      import { Worker } from 'node:worker_threads';
      const post = Worker.prototype.postMessage;
      Worker.prototype.postMessage = function (job, ...rest) {
        if (job.args?.label === 'alice-held' || job.args?.label === 123) {
          process.once('message', () => post.call(this, job, ...rest));
          process.send('validating');
        } else {
          post.call(this, job, ...rest);
        }
      };
    `);
    const child = spawn(process.execPath, ['--import', holdWorker, 'broker/server.ts'], {
      env: { ...process.env, BROKER_PORT: String(reservation.port), BROKER_ISSUER: issuer.url,
        ...(splitIssuer ? { BROKER_FULL_ISSUER: fullIssuer.url, BROKER_EXCHANGE_SCOPE: 'profile' } : {}),
        BROKER_FULL_URL: upstream.url + '/mcp', BROKER_LEAN_AUDIENCE: 'lean', BROKER_FULL_AUDIENCE: 'full',
        BROKER_TEST_CLOCK_FILE: clock, BROKER_CLIENT_ID: 'synthetic', BROKER_CLIENT_SECRET: randomUUID(),
        BROKER_TOOL_SERVERS: JSON.stringify(mappings), BROKER_METRICS_PORT: String(metricsReservation.port) },
      stdio: ['ignore', 'ignore', 'pipe', 'ipc'],
    });
    t.after(() => { child.kill(); });
    let startupError = '';
    child.stderr!.on('data', chunk => { startupError += chunk.toString(); });
    for (let attempt = 0; ; attempt++) {
      if (await fetch(brokerUrl).then(res => res.status === 401, () => false)) break;
      assert(attempt < 80 && child.exitCode === null, startupError || 'Broker startup timed out');
      await delay(25);
    }

    async function connect(subject: string) {
      const token = await sign(subject, 'lean');
      const client = new Client({ name: 'test-client', version: '1' }, { capabilities: { elicitation: { form: {} } } });
      const transport = new StreamableHTTPClientTransport(brokerUrl, {
        requestInit: { headers: { authorization: `Bearer ${token}` } },
      });
      client.setRequestHandler(ElicitRequestSchema, async ({ params }) => {
        if (subject === 'alice') await delay(20);
        assert(params.message === subject || params.message.startsWith(subject + '-'));
        return subject === 'alice' ? { action: 'accept', content: { label: subject } } : { action: 'decline' };
      });
      await client.connect(transport);
      t.after(() => client.close());
      return { client, token, transport };
    }
    const [alice, bob] = await Promise.all([connect('alice'), connect('bob')]);
    assert.equal(alice.transport.protocolVersion, '2025-11-25');
    await connect('retry');
    assert.equal(exchangeAttempts, 2);
    await assert.rejects(connect('denied'), { code: 403 });
    assert.equal(deniedExchanges, 1);
    if (splitIssuer) await assert.rejects(connect('wrongissuer'), { code: 403 });
    await assert.rejects(connect('mismatch'), { code: 403 });
    async function initializeRequest(subject: string, token?: string) {
      token ??= await sign(subject, 'lean');
      return fetch(brokerUrl, {
        method: 'POST', signal: AbortSignal.timeout(8_000),
        headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json',
          accept: 'application/json, text/event-stream' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'initialize', params: {
          protocolVersion: '2025-11-25', capabilities: {}, clientInfo: { name: 'test', version: '1' },
        } }),
      });
    }
    const [offline, timedOut, throttled, throttledDate] = await Promise.all([
      initializeRequest('offline'), initializeRequest('timeout'),
      initializeRequest('throttled'), initializeRequest('throttled-date'),
    ]);
    assert.equal(offline.status, 503);
    assert.equal(timedOut.status, 503);
    assert.equal(throttled.status, 429);
    assert.equal(throttled.headers.get('retry-after'), '7');
    assert.equal(throttledDate.headers.get('retry-after'), 'Fri, 27 Nov 2026 19:00:00 GMT');
    await Promise.all([offline, timedOut, throttled, throttledDate].map(response => response.body?.cancel()));
    const blockedToken = await sign('blocked', 'lean');
    const burst = Promise.all(Array.from({ length: 16 }, () => initializeRequest('blocked', blockedToken)));
    for (let attempt = 0; blockedExchanges < 16 && attempt < 100; attempt++) await delay(10);
    assert.equal(blockedExchanges, 16);
    const overCapacity = await initializeRequest('blocked', blockedToken);
    assert.equal(overCapacity.status, 503);
    assert.equal(overCapacity.headers.get('retry-after'), '1');
    assert.equal(blockedExchanges, 16);
    unblockExchanges();
    assert((await burst).every(response => response.status === 403));
    await connect('capacity-recovered');
    const stolen = await fetch(brokerUrl, { headers: {
      authorization: `Bearer ${bob.token}`, 'mcp-session-id': alice.transport.sessionId!, accept: 'text/event-stream',
    } });
    assert.equal(stolen.status, 404);
    await stolen.body?.cancel();
    const searchQuery = (query: string, limit?: number, detail?: string) => alice.client.request({
      method: 'tools/call', params: { name: 'search_tools', arguments: { query, limit, detail } },
    }, CallToolResultSchema);
    const search = () => searchQuery('second_page');
    const sessionId = alice.transport.sessionId;
    const advertised = (await alice.client.listTools()).tools.find(tool => tool.name === 'search_tools');
    assert.partialDeepStrictEqual(advertised?.inputSchema.properties?.query, { pattern: '\\S' });
    assert.deepEqual((await searchQuery(' \t ')).structuredContent, { code: 'invalid_arguments' });
    assert.deepEqual((await search()).structuredContent, { code: 'catalog_unavailable' });
    assert.deepEqual((await search()).structuredContent, { matches: [
      { name: 'second_page', server: 'secondary', description: '', inputSchema: schema },
    ] });
    assert.equal(alice.transport.sessionId, sessionId);
    assert.equal(aliceExchanges, 1);
    assert.equal(dispatches, 0);
    const overview = (client: Client) => client.callTool({ name: 'search_tools', arguments: {} });
    const fixture = { server: 'fixture', toolCount: 1, examples: ['interact'] };
    assert.deepEqual((await overview(alice.client)).structuredContent, { services: [
      fixture, { server: 'secondary', toolCount: 1, examples: ['second_page'] },
    ] });
    assert.deepEqual((await overview(bob.client)).structuredContent, { services: [fixture] });
    const getSchemas = (client: Client, names: string[]) =>
      client.callTool({ name: 'get_tool_schemas', arguments: { names } });
    const selected = await getSchemas(alice.client, ['second_page', 'interact']);
    assert.deepEqual(selected.structuredContent, { matches: [
      { name: 'second_page', server: 'secondary', description: '', inputSchema: schema, outputSchema },
      { name: 'interact', server: 'fixture', description: '', inputSchema: schema },
    ] });
    const hidden = await getSchemas(bob.client, ['interact', 'second_page']);
    assert.deepEqual(hidden, await getSchemas(bob.client, ['interact', 'missing']));
    assert.deepEqual(hidden.structuredContent, { code: 'tool_unavailable' });
    assert.deepEqual((await getSchemas(alice.client, [])).structuredContent, { code: 'invalid_arguments' });
    assert.equal(dispatches, 0);
    breakSecondPage = true;
    const failed = await search();
    assert.equal(failed.isError, true);
    assert.doesNotMatch(JSON.stringify(failed), /second_page/);
    breakSecondPage = false;

    assert.deepEqual(await getSchemas(alice.client, ['second_page', 'interact']), selected);
    hideSecondPage = true;
    assert.deepEqual((await search()).structuredContent, { matches: [] });
    assert.deepEqual(await getSchemas(alice.client, ['second_page']), hidden);
    const revoked = await alice.client.callTool({
      name: 'invoke_tool', arguments: { name: 'second_page', arguments: { label: 'revoked' } },
    });
    assert.deepEqual(revoked.structuredContent, { code: 'tool_unavailable' });
    assert.equal(dispatches, 0);
    assert.equal(alice.transport.sessionId, sessionId);
    assert.equal(aliceExchanges, 1);
    hideSecondPage = false;

    function invoke(client: Client, label: string, onProgress: (message?: string) => void, signal?: AbortSignal) {
      return client.request({ method: 'tools/call', params: {
        name: 'invoke_tool', arguments: { name: 'interact', arguments: { label } },
      } }, CallToolResultSchema, { onprogress: progress => onProgress(progress.message), signal, timeout: 4_000 });
    }
    for (const [header, seconds] of [
      [new Date((now + 13) * 1000).toUTCString(), 13], ['7', 7],
      [new Date((now - 1) * 1000).toUTCString(), 0], ['invalid', undefined],
    ] as const) {
      gatewayRetryAfter = header;
      const limited = await invoke(alice.client, 'rate-limit', () => {});
      assert.deepEqual(limited.structuredContent, { code: 'rate_limited',
        ...(seconds !== undefined && { retryAfter: seconds }) });
    }
    for (const pages of [1, 2]) {
      largeCatalogPages = pages;
      assert.deepEqual((await overview(alice.client)).structuredContent, { services: [
        { server: 'fixture', toolCount: 21, examples: ['interact', 'reference_0', 'reference_1'] },
      ] });
      const listed = await searchQuery('interact');
      assert.equal((listed.structuredContent?.matches as { name: string }[])[0].name, 'interact');
      const reply = await invoke(alice.client, `alice-layout-${pages}`, () => {});
      assert.equal(reply.isError, undefined);
      assert.deepEqual(reply.content, [{ type: 'text', text: `alice:alice-layout-${pages}:accept:alice` }]);
    }
    const budget = 256 * 1024;
    const brief = await searchQuery('reference', 2);
    assert.equal((brief.structuredContent?.matches as unknown[]).length, 2);
    assert.doesNotMatch(JSON.stringify(brief), /inputSchema/);
    assert.deepEqual(brief, await searchQuery('reference', 2, 'brief'));
    const references = await searchQuery('reference', 2, 'full');
    assert(Buffer.byteLength(JSON.stringify(references)) <= budget);
    assert.equal((references.structuredContent?.matches as unknown[]).length, 1);
    assert.deepEqual(references.structuredContent?.omitted, { oversizedSchemas: 0, responseBudget: 19 });
    assert.deepEqual((await getSchemas(alice.client, ['reference_0', 'reference_1'])).structuredContent,
      { code: 'response_too_large' });
    largeCatalogPages = 0;

    boundaryDescription = '雪"';
    const baseline = await searchQuery('interact', 1);
    boundaryDescription += 'x'.repeat(Math.floor((budget - Buffer.byteLength(JSON.stringify(baseline))) / 2));
    const fits = await searchQuery('interact', 1);
    const fitsBytes = Buffer.byteLength(JSON.stringify(fits));
    assert(fitsBytes === budget || fitsBytes === budget - 1);
    assert.deepEqual(fits.content, [{ type: 'text', text: JSON.stringify(fits.structuredContent) }]);
    boundaryDescription += 'x';
    const exact = await searchQuery('interact', 1);
    assert.deepEqual(exact.structuredContent, { matches: [
      { name: 'interact', server: 'fixture', inputSchema: schema, annotations: {} },
    ] });
    assert.deepEqual(exact.content, [{ type: 'text', text: JSON.stringify(exact.structuredContent) }]);
    assert(Buffer.byteLength(JSON.stringify(exact)) <= budget);
    boundaryTitle = 'x'.repeat(budget);
    const tooLarge = await searchQuery('interact', 1);
    assert.equal(tooLarge.isError, true);
    assert.deepEqual(tooLarge.structuredContent, { code: 'response_too_large' });
    boundaryTitle = undefined;
    boundaryDescription = undefined;
    includeOversized = true;
    const partial = await searchQuery('interact', 2);
    assert.deepEqual((partial.structuredContent?.matches as { name: string }[]).map(tool => tool.name), ['interact', 'backup']);
    assert.deepEqual(partial.structuredContent?.omitted, { oversizedSchemas: 1, responseBudget: 0 });
    const oversized = await searchQuery('interact_oversized', 1);
    assert.equal(oversized.structuredContent?.code, 'schema_too_large');
    assert.deepEqual((await getSchemas(alice.client, ['interact_oversized'])).structuredContent,
      { code: 'schema_too_large' });
    assert.deepEqual((await getSchemas(alice.client, ['backup'])).structuredContent,
      { code: 'schema_too_large' });
    const compact = await searchQuery('interact_oversized', 1, 'compact');
    const compactResult = { matches: [{ name: 'interact_oversized', server: 'fixture',
      description: 'A'.repeat(240), annotations: { readOnlyHint: true } }] };
    assert.deepEqual(compact.structuredContent, compactResult);
    assert.deepEqual(compact.content, [{ type: 'text', text: JSON.stringify(compactResult) }]);
    const loaded = await searchQuery('interact', 1);
    assert.deepEqual(loaded.structuredContent, {
      matches: [{ name: 'interact', server: 'fixture', description: '', inputSchema: schema }],
    });
    assert.deepEqual((await searchQuery('interact', 1, 'other')).structuredContent, { code: 'invalid_arguments' });
    const zero = await searchQuery('no-hit-needle');
    assert.deepEqual(zero.structuredContent, { matches: [] });
    includeOversized = false;
    includeUnmapped = true;
    const mappingFailure = await search();
    assert.deepEqual(mappingFailure.structuredContent, { code: 'catalog_mapping_error' });
    assert.deepEqual((await invoke(alice.client, 'alice', () => {})).structuredContent,
      { code: 'catalog_mapping_error' });
    includeUnmapped = false;
    assert.match(JSON.stringify(await search()), /second_page/);
    for (const label of ['alice-held', 123]) {
      const started = once(child, 'message');
      const before: number = dispatches;
      const pending = alice.client.request({ method: 'tools/call', params: {
        name: 'invoke_tool', arguments: { name: 'interact', arguments: { label } },
      } }, CallToolResultSchema);
      assert.equal((await started)[0], 'validating');
      boundaryDescription = 'Changed without a notification';
      assert.equal((await searchQuery('interact', 1)).isError, undefined);
      child.send('resume');
      assert.deepEqual((await pending).structuredContent, { code: 'catalog_changed' });
      assert.equal(dispatches, before);
      boundaryDescription = undefined;
    }
    costlyValidation = true;
    const beforeValidation = dispatches;
    const slowValidation = await invoke(alice.client, 'a'.repeat(45) + '!', () => {});
    assert.equal(slowValidation.structuredContent?.code, 'validation_timeout');
    assert.equal(dispatches, beforeValidation);
    costlyValidation = false;
    const aliceProgress: (string | undefined)[] = [];
    const bobProgress: (string | undefined)[] = [];
    const [one, two] = await Promise.all([
      invoke(alice.client, 'alice', value => aliceProgress.push(value)),
      invoke(bob.client, 'bob', value => bobProgress.push(value)),
    ]);
    assert.deepEqual(aliceProgress, ['alice']);
    assert.deepEqual(bobProgress, ['bob']);
    assert.deepEqual(one.content, [{ type: 'text', text: 'alice:alice:accept:alice' }]);
    assert.deepEqual(two.content, [{ type: 'text', text: 'bob:bob:decline:' }]);

    const [first, second] = await Promise.all([
      invoke(alice.client, 'alice-first', () => {}),
      invoke(alice.client, 'alice-second', () => {}),
    ]);
    assert.deepEqual(first.content, [{ type: 'text', text: 'alice:alice-first:accept:alice' }]);
    assert.deepEqual(second.content, [{ type: 'text', text: 'alice:alice-second:accept:alice' }]);

    const controller = new AbortController();
    await assert.rejects(invoke(alice.client, 'cancel-me', () => controller.abort(), controller.signal));
    const other = await invoke(bob.client, 'bob', () => {});
    assert.deepEqual(other.content, two.content);
    for (let attempt = 0; cancellations === 0 && attempt < 40; attempt++) await delay(25);
    assert.equal(cancellations, 1);
    const toolError = await invoke(bob.client, 'tool-error', () => {});
    assert.equal(toolError.isError, true);
    assert.deepEqual(toolError._meta, { stage: 'application' });
    await assert.rejects(invoke(bob.client, 'protocol-error', () => {}),
      (error: McpError) => {
        assert.equal(error.code, -32000);
        assert.deepEqual(error.data, { retryable: false, diagnostics: { detail: 'see [endpoint]' } });
        return true;
      });
    await alice.transport.terminateSession();
    for (let attempt = 0; deleted === 0 && attempt < 40; attempt++) await delay(25);
    assert.equal(deleted, 1);
    const lost = await invoke(bob.client, 'lose-stream', () => {});
    assert.equal(lost.isError, true);
    assert.deepEqual(lost.structuredContent, { code: 'outcome_unknown' });
    await assert.rejects(bob.client.listTools(), { code: 404 });
    assert.equal(droppedCalls, 1);
    const privateMetrics = await fetch(new URL('/metrics', metricsReservation.url));
    assert.equal(privateMetrics.status, 200);
    const exposition = await privateMetrics.text();
    assert.match(exposition, /broker_catalog_refresh_total\{outcome="mapping_error"\} 2/);
    assert.match(exposition, /broker_catalog_refresh_total\{outcome="reused"\} [1-9]/);
    assert.match(exposition, /broker_search_total\{outcome="zero_hits"\} 2/);
    assert.match(exposition, /broker_search_with_omissions_total 2/);
    assert.match(exposition, /broker_invoke_total\{outcome="outcome_unknown"\} 1/);
    assert.match(exposition, /broker_invoke_total\{outcome="cancelled"\} 1/);
    assert.match(exposition, /broker_invoke_total\{outcome="validation_timeout"\} 1/);
    assert.match(exposition, /broker_catalog_refresh_duration_seconds_bucket\{le="\+Inf"\} [1-9]/);
    assert.doesNotMatch(exposition, /alice|no-hit-needle|interact_oversized/);
    assert.equal((await fetch(new URL('/metrics', brokerUrl))).status, 404);
    assert.deepEqual(upstreamProtocols, new Set([legacyProtocol]));
  });
