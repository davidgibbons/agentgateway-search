import { AsyncLocalStorage } from 'node:async_hooks';
import { createHmac, randomBytes, randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StreamableHTTPClientTransport } from '@modelcontextprotocol/sdk/client/streamableHttp.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import {
  CallToolRequestSchema, CallToolResultSchema, ElicitRequestSchema, ElicitResultSchema, ErrorCode,
  isJSONRPCErrorResponse, isJSONRPCResultResponse, ListToolsRequestSchema, McpError, ResultSchema,
  ToolListChangedNotificationSchema, ToolSchema,
} from '@modelcontextprotocol/sdk/types.js';
import type { CallToolResult, JSONRPCErrorResponse, RequestId, Tool } from '@modelcontextprotocol/sdk/types.js';
import type { RequestHandlerExtra } from '@modelcontextprotocol/sdk/shared/protocol.js';
import type { ServerNotification, ServerRequest } from '@modelcontextprotocol/sdk/types.js';
import { createRemoteJWKSet, customFetch, errors as joseErrors, jwtVerify } from 'jose';
import { z } from 'zod';
import {
  buildCatalog, catalogDigest, checkDepth, compactHit, pageSchema, validateArguments,
  ValidationTimeout, ValidationUnavailable,
} from './catalog.ts';
import { recordInvoke, recordRefresh, recordSearch, serveMetrics } from './metrics.ts';
import type { InvokeOutcome } from './metrics.ts';
import { CatalogMappingError, parseToolMap, targetPrefix } from './tool-map.ts';

function env(name: string) {
  const value = process.env[name];
  if (!value) throw new Error(`Missing ${name}`);
  return value;
}

const clockFile = process.env.BROKER_TEST_CLOCK_FILE;
const now = clockFile
  ? () => {
      const seconds = Number(readFileSync(clockFile, 'utf8').trim());
      if (!Number.isSafeInteger(seconds) || seconds <= 0) throw new Error('Invalid clock');
      return seconds;
    }
  : () => Date.now() / 1000;
const issuer = env('BROKER_ISSUER');
const fullIssuer = process.env.BROKER_FULL_ISSUER ?? issuer;
const exchangeScope = process.env.BROKER_EXCHANGE_SCOPE;
const fullUrl = new URL(env('BROKER_FULL_URL'));
const leanAudience = env('BROKER_LEAN_AUDIENCE');
const fullAudience = env('BROKER_FULL_AUDIENCE');
const clientId = env('BROKER_CLIENT_ID');
const clientSecret = env('BROKER_CLIENT_SECRET');
if (leanAudience === fullAudience) throw new Error('The two resources require distinct audiences');

function checkEndpoint(url: URL, origin?: string) {
  if ((url.protocol !== 'https:' && !(clockFile && url.protocol === 'http:')) ||
      url.username || url.password || url.hash || (origin && url.origin !== origin)) {
    throw new Error('Invalid configured endpoint');
  }
  return url;
}

checkEndpoint(new URL(issuer));
checkEndpoint(new URL(fullIssuer));
checkEndpoint(fullUrl);
const targetMap = process.env.BROKER_TOOL_SERVERS === undefined
  ? undefined : parseToolMap(process.env.BROKER_TOOL_SERVERS);
const useTargetPrefix = process.env.BROKER_TARGET_PREFIX === 'true';
if (targetMap && useTargetPrefix) throw new Error('Choose one tool mapping mode');
function resolveServer(name: string) {
  if (useTargetPrefix) return targetPrefix(name);
  const server = targetMap ? targetMap.get(name) : process.env.BROKER_SERVER_NAME ?? 'default';
  if (!server) throw new CatalogMappingError();
  return server;
}

const profiles = new Set(['2025-06-18', '2025-11-25']);
const secret = randomBytes(32);
const requestLimit = 256 * 1024;
const outputLimit = 1024 * 1024;
const searchBudget = 256 * 1024;
const schemaLimit = 96 * 1024;
const catalogLimit = 4 * 1024 * 1024;
const catalogResponseLimit = catalogLimit + 64 * 1024; // Allow for the JSON-RPC and SSE envelopes.
const maxSessions = 256;
const maxPendingExchanges = 16;
const operations = new AsyncLocalStorage<{
  signal: AbortSignal;
  traceparent?: string;
}>();
type CallContext = {
  revision: number;
  signal: AbortSignal;
  extra: RequestHandlerExtra<ServerRequest, ServerNotification>;
  active: boolean;
  requestId?: RequestId;
  received: boolean;
  error?: JSONRPCErrorResponse['error'];
  lost: AbortController;
};
const calls = new AsyncLocalStorage<CallContext>();
const accessGrant = 'urn:ietf:params:oauth:token-type:access_token';
const service = { name: 'tool-broker', version: '1.0.0' };

const searchArgs = z.strictObject({
  query: z.string().min(1).max(512).regex(/\S/).optional(),
  server: z.string().min(1).optional(),
  limit: z.number().int().min(1).max(10).default(5),
  detail: z.enum(['brief', 'compact', 'full']).optional().describe(
    'Brief and compact omit schemas. Use full to include input schemas. If omitted, keyword queries are brief and exact visible name searches return full detail.',
  ),
});
const schemaArgs = z.strictObject({ names: z.array(z.string().min(1)).min(1).max(10) });
const invokeArgs = z.strictObject({
  name: z.string().min(1),
  arguments: z.record(z.string(), z.unknown()),
});
function inputSchema(schema: z.ZodObject): Tool['inputSchema'] {
  return ToolSchema.shape.inputSchema.parse(z.toJSONSchema(schema, { io: 'input' }));
}

const tools: Tool[] = [
  { name: 'search_tools', description: 'Find tools with a keyword query. Start with brief results, then use get_tool_schemas for selected names. Call with {} to browse available services.',
    inputSchema: inputSchema(searchArgs), annotations: { readOnlyHint: true } },
  { name: 'get_tool_schemas', description: 'Get the input schemas and any declared output schemas for up to 10 exact tool names.',
    inputSchema: inputSchema(schemaArgs), annotations: { readOnlyHint: true } },
  { name: 'invoke_tool', description: 'Call the named tool with its exact arguments. The call may change external state.',
    inputSchema: inputSchema(invokeArgs),
    annotations: { readOnlyHint: false, destructiveHint: true } },
];

function result(value: Record<string, unknown>, isError?: true): CallToolResult {
  return { structuredContent: value, content: [{ type: 'text', text: JSON.stringify(value) }], isError };
}

function failure(code: string, details?: Record<string, unknown>) {
  return result({ code, ...details }, true);
}

class HttpFailure extends Error {
  readonly status: number;
  readonly retryAfter: string | null;

  constructor(status: number, retryAfter: string | null) {
    super('Upstream HTTP error');
    this.status = status;
    this.retryAfter = retryAfter;
  }
}

class Expired extends Error {}
class CatalogChanged extends Error {}
class InvalidCredential extends Error {}

async function boundedFetch(url: string | URL, init: RequestInit | undefined, limit: number,
  onBodyEnd?: () => void) {
  const response = await fetch(url, { ...init, redirect: 'error' });
  if (!response.body) return response;
  const reader = response.body.getReader();
  let bytes = 0;
  const body = new ReadableStream<Uint8Array>({
    async pull(controller) {
      const next = await reader.read().catch(error => {
        onBodyEnd?.();
        throw error;
      });
      if (next.done) {
        controller.close();
        onBodyEnd?.();
        return;
      }
      bytes += next.value.byteLength;
      if (bytes > limit) {
        controller.error(new Error('Response size limit exceeded'));
        onBodyEnd?.();
        await reader.cancel();
        return;
      }
      controller.enqueue(next.value);
    },
    cancel: reason => reader.cancel(reason),
  });
  return new Response(body, { status: response.status, headers: response.headers });
}

async function discover(issuer: string) {
  const issuerUrl = new URL(issuer);
  const discovery = await boundedFetch(issuer.replace(/\/$/, '') + '/.well-known/openid-configuration',
    { signal: AbortSignal.timeout(5_000) }, requestLimit);
  if (!discovery.ok) {
    await discovery.body?.cancel();
    throw new HttpFailure(discovery.status, discovery.headers.get('retry-after'));
  }
  const metadata = z.object({ issuer: z.string(), jwks_uri: z.url(), token_endpoint: z.url() })
    .parse(await discovery.json());
  if (metadata.issuer !== issuer) throw new Error('Issuer mismatch');
  const keys = createRemoteJWKSet(checkEndpoint(new URL(metadata.jwks_uri), issuerUrl.origin), {
    [customFetch]: async (url, init) => {
      const reply = await boundedFetch(url, init, requestLimit);
      if (!reply.ok) {
        await reply.body?.cancel();
        throw new HttpFailure(reply.status, reply.headers.get('retry-after'));
      }
      return reply;
    },
  });
  return { keys, tokenUrl: checkEndpoint(new URL(metadata.token_endpoint), issuerUrl.origin) };
}

const identities = new Map<string, ReturnType<typeof discover>>();
function getIdentity(issuer: string) {
  let identity = identities.get(issuer);
  if (!identity) {
    identity = discover(issuer).catch(error => {
      identities.delete(issuer);
      throw error;
    });
    identities.set(issuer, identity);
  }
  return identity;
}

async function verify(token: string, audience: string, issuer: string) {
  const { keys } = await getIdentity(issuer);
  const { payload } = await jwtVerify(token, keys, {
    issuer, audience, requiredClaims: ['exp', 'sub'], currentDate: new Date(now() * 1000),
  }).catch(error => {
    if (error instanceof joseErrors.JWTClaimValidationFailed || error instanceof joseErrors.JWTExpired ||
        error instanceof joseErrors.JWTInvalid || error instanceof joseErrors.JWSInvalid ||
        error instanceof joseErrors.JWSSignatureVerificationFailed || error instanceof joseErrors.JWKSNoMatchingKey ||
        error instanceof joseErrors.JOSEAlgNotAllowed || error instanceof joseErrors.JOSENotSupported) {
      throw new InvalidCredential();
    }
    throw error;
  });
  if (typeof payload.sub !== 'string' || !payload.sub || payload.exp! <= now() ||
      !(payload.aud === audience || Array.isArray(payload.aud) && payload.aud.length === 1)) {
    throw new InvalidCredential();
  }
  return { subject: payload.sub, expiry: payload.exp! };
}

async function exchange(inbound: string, caller: Awaited<ReturnType<typeof verify>>) {
  const { tokenUrl } = await getIdentity(issuer);
  const signal = AbortSignal.timeout(5_000);
  const send = () => boundedFetch(tokenUrl, {
    method: 'POST', signal,
    body: new URLSearchParams({
      client_id: clientId, client_secret: clientSecret,
      grant_type: 'urn:ietf:params:oauth:grant-type:token-exchange',
      audience: fullAudience, subject_token: inbound, subject_token_type: accessGrant,
      requested_token_type: accessGrant, ...(exchangeScope ? { scope: exchangeScope } : {}),
    }),
  }, requestLimit);
  const response = await send().catch(async error => {
    const cause = error instanceof TypeError ? error.cause : undefined;
    if (!(cause instanceof Error) || !('code' in cause) ||
        (cause.code !== 'UND_ERR_SOCKET' && cause.code !== 'ECONNRESET')) throw error;
    await delay(100, undefined, { signal });
    if (now() >= caller.expiry) throw new Expired();
    return send();
  });
  if (!response.ok) {
    await response.body?.cancel();
    if (response.status === 400 || response.status === 401 || response.status === 403) {
      throw new InvalidCredential();
    }
    throw new HttpFailure(response.status, response.headers.get('retry-after'));
  }
  const authority = z.object({
    access_token: z.string().min(1).max(32_768),
    token_type: z.string().regex(/^bearer$/i),
    expires_in: z.number().positive().optional(),
    issued_token_type: z.literal(accessGrant).optional(),
  }).parse(await response.json());
  const delegated = await verify(authority.access_token, fullAudience, fullIssuer);
  if (delegated.subject !== caller.subject) throw new InvalidCredential();
  return {
    token: authority.access_token,
    expiry: Math.min(caller.expiry, delegated.expiry, now() + (authority.expires_in ?? 3600), now() + 3600),
  };
}

function cleanMessage(message: string, delegated: string) {
  return message.replaceAll(delegated, '[redacted]').replaceAll(clientSecret, '[redacted]')
    .replace(/https?:\/\/[^\s"'<>]+/gi, '[endpoint]')
    .replace(/\b[\w-]{16,}\.[\w-]{16,}\.[\w-]{16,}\b/g, '[redacted]').slice(0, 1024);
}

class RelayedError extends Error {
  readonly code: number;
  readonly data?: unknown;

  constructor(error: JSONRPCErrorResponse['error'], delegated: string) {
    const prefix = `MCP error ${error.code}: `;
    super(cleanMessage(error.message.startsWith(prefix) ? error.message.slice(prefix.length) : error.message, delegated));
    this.code = error.code;
    if (error.data !== undefined) {
      try {
        checkDepth(error.data);
        this.data = JSON.parse(JSON.stringify(error.data, (key, value) => {
          if (key !== cleanMessage(key, delegated)) return undefined;
          return typeof value === 'string' ? cleanMessage(value, delegated) : value;
        }));
      } catch {
        // An over-complex error payload must not escape the broker's JSON bounds.
      }
    }
  }
}

const sessions = new Map<string, Session>();
const snapshots = new Map<string, { digest: string; catalog: ReturnType<typeof buildCatalog>; expires: number }>();
let activeOperations = 0;
let pendingExchanges = 0;

class Session {
  readonly id = randomUUID();
  readonly server = new Server(service, { capabilities: { tools: {} } });
  readonly transport = new StreamableHTTPServerTransport({ sessionIdGenerator: () => this.id });
  readonly closed = new AbortController();
  lastUsed = Date.now();
  initialized = false;
  stopped = false;
  private upstream?: Promise<Client>;
  private upstreamTransport?: StreamableHTTPClientTransport;
  private loading?: Promise<{ catalog: ReturnType<typeof buildCatalog>; revision: number }>;
  private catalogDigest?: string;
  private revision = 0;

  readonly owner: string;
  readonly protocol: string;
  private readonly authority: Awaited<ReturnType<typeof exchange>>;

  constructor(owner: string, protocol: string, authority: Awaited<ReturnType<typeof exchange>>) {
    this.owner = owner;
    this.protocol = protocol;
    this.authority = authority;
    this.server.oninitialized = () => { this.initialized = true; };
    this.server.onclose = () => this.dispose();
    this.server.setRequestHandler(ListToolsRequestSchema, async () => {
      this.checkAuthority();
      if (!this.initialized) throw new McpError(-32000, 'Initialize the session first');
      return { tools };
    });
    this.server.setRequestHandler(CallToolRequestSchema, (request, extra) => this.handleTool(request.params, extra));
  }

  get expiry() { return this.authority.expiry; }

  checkAuthority() {
    if (this.stopped || now() >= this.expiry) throw new Expired();
  }

  private invalidate() {
    this.revision++;
    snapshots.delete(this.id);
  }

  private connectUpstream() {
    this.upstream ??= (async () => {
      this.checkAuthority();
      const hostElicitation = this.server.getClientCapabilities()?.elicitation;
      const form = hostElicitation !== undefined &&
        (Object.keys(hostElicitation).length === 0 || hostElicitation.form !== undefined);
      const client = new Client(service, { capabilities: form ? { elicitation: { form: {} } } : {} });
      client.setNotificationHandler(ToolListChangedNotificationSchema, () => {
        if (client.getServerCapabilities()?.tools?.listChanged) this.invalidate();
      });
      if (form) client.setRequestHandler(ElicitRequestSchema, async (request, extra) => {
        const call = calls.getStore();
        this.checkAuthority();
        if (!call?.active || request.params.mode === 'url') {
          throw new McpError(-32601, 'Elicitation requires a supported mode on the originating call stream');
        }
        const signal = AbortSignal.any([extra.signal, call.signal]);
        return call.extra.sendRequest({ method: 'elicitation/create', params: request.params },
          ElicitResultSchema, { signal, timeout: 25_000 });
      });
      const transport = this.upstreamTransport = new StreamableHTTPClientTransport(fullUrl, {
        reconnectionOptions: { maxRetries: 0, initialReconnectionDelay: 0,
          maxReconnectionDelay: 0, reconnectionDelayGrowFactor: 1 },
        fetch: async (url, init) => {
          this.checkAuthority();
          if (String(url) !== fullUrl.href) throw new Error('Unexpected MCP destination');
          const headers = new Headers(init?.headers);
          headers.set('authorization', `Bearer ${this.authority.token}`);
          const upstreamProtocol = headers.get('mcp-protocol-version');
          if (upstreamProtocol !== null && !profiles.has(upstreamProtocol)) {
            throw new Error('Incompatible full gateway protocol');
          }
          const traceparent = operations.getStore()?.traceparent;
          if (traceparent) headers.set('traceparent', traceparent);
          const message = typeof init?.body === 'string' ? JSON.parse(init.body) : undefined;
          const call = message?.method === 'tools/call' ? calls.getStore() : undefined;
          if (call) {
            if (call.revision !== this.revision) throw new CatalogChanged();
            call.requestId = message.id;
          }
          const onBodyEnd = call && (() => setImmediate(() => {
            if (call.active && !call.received && !call.signal.aborted) {
              this.stopped = true;
              call.lost.abort();
            }
          }));
          const deadline = init?.method !== 'GET' ? AbortSignal.timeout(call ? 30_000 : 5_000) : undefined;
          const signals = [init?.signal, call?.signal, deadline].filter((signal): signal is AbortSignal => !!signal);
          const response = await boundedFetch(fullUrl, {
            ...init, headers, signal: AbortSignal.any(signals),
          }, message?.method === 'tools/list' ? catalogResponseLimit :
            init?.method === 'GET' ? catalogLimit : outputLimit, onBodyEnd);
          if (response.status === 404) this.stopped = true;
          if (!response.ok && !(init?.method === 'GET' && response.status === 405)) {
            await response.body?.cancel();
            throw new HttpFailure(response.status, response.headers.get('retry-after'));
          }
          return response;
        },
      });
      await client.connect(transport, { timeout: 5_000 });
      const receive = transport.onmessage;
      transport.onmessage = message => {
        const call = calls.getStore();
        if (call?.active && (isJSONRPCResultResponse(message) || isJSONRPCErrorResponse(message)) &&
            message.id === call.requestId) {
          call.received = true;
          if (isJSONRPCErrorResponse(message)) call.error = message.error;
        }
        receive?.(message);
      };
      return client;
    })().catch(async error => {
      const transient = error instanceof HttpFailure
        ? error.status === 408 || error.status === 429 || error.status >= 500
        : error instanceof TypeError || (error instanceof DOMException && error.name === 'TimeoutError') ||
          (error instanceof McpError && error.code === ErrorCode.RequestTimeout);
      if (!transient) this.stopped = true;
      await this.upstreamTransport?.close();
      this.upstreamTransport = undefined;
      this.upstream = undefined;
      throw error;
    });
    return this.upstream;
  }

  private async refreshCatalog(client: Client) {
    this.loading ??= (async () => {
      const revision = this.revision;
      const definitions: z.infer<typeof pageSchema>['tools'] = [];
      const cursors = new Set<string>();
      const deadline = AbortSignal.any([this.closed.signal, AbortSignal.timeout(5_000)]);
      let bytes = 0;
      let pages = 0;
      let outcome: Parameters<typeof recordRefresh>[3] = 'failed';
      const start = performance.now();
      let cursor: string | undefined;
      try {
        while (pages < 32) {
          this.checkAuthority();
          const raw = await client.request({ method: 'tools/list', params: { cursor } },
            ResultSchema, { signal: deadline });
          pages++;
          bytes += Buffer.byteLength(JSON.stringify(raw));
          checkDepth(raw);
          const page = pageSchema.parse(raw);
          if (bytes > catalogLimit || definitions.length + page.tools.length > 2_000) {
            throw new Error('Catalog size limit exceeded');
          }
          definitions.push(...page.tools);
          cursor = page.nextCursor;
          if (!cursor) {
            this.checkAuthority();
            if (revision !== this.revision) throw new CatalogChanged();
            const digest = catalogDigest(definitions);
            const previous = snapshots.get(this.id);
            const current = now();
            const reuse = previous?.digest === digest && current < previous.expires;
            const catalog = reuse ? previous.catalog : buildCatalog(definitions, resolveServer);
            outcome = reuse ? 'reused' : 'rebuilt';
            snapshots.delete(this.id);
            if (snapshots.size >= 8) snapshots.delete(snapshots.keys().next().value!);
            snapshots.set(this.id, { digest, catalog, expires: Math.min(current + 30, this.expiry) });
            if (this.catalogDigest !== digest) this.revision++;
            this.catalogDigest = digest;
            return { catalog, revision: this.revision };
          }
          if (cursors.has(cursor)) throw new Error('Catalog pagination cycle');
          cursors.add(cursor);
        }
        throw new Error('Catalog page limit exceeded');
      } catch (error) {
        if (error instanceof CatalogMappingError) outcome = 'mapping_error';
        throw error;
      } finally {
        recordRefresh((performance.now() - start) / 1000, pages, bytes, outcome);
      }
    })().catch(error => {
      this.invalidate();
      throw error;
    }).finally(() => { this.loading = undefined; });
    return this.loading;
  }

  private async handleTool(params: z.infer<typeof CallToolRequestSchema>['params'],
    extra: RequestHandlerExtra<ServerRequest, ServerNotification>): Promise<CallToolResult> {
    let dispatch = false;
    let outcome: InvokeOutcome = 'catalog_unavailable';
    const fail = (code: InvokeOutcome, details?: Record<string, unknown>) => {
      outcome = code;
      return failure(code, details);
    };
    const isInvoke = params.name === 'invoke_tool';
    if (activeOperations >= 24) {
      if (isInvoke) recordInvoke('broker_busy');
      return fail('broker_busy');
    }
    const signal = AbortSignal.any([extra.signal, this.closed.signal,
      operations.getStore()?.signal ?? this.closed.signal]);
    activeOperations++;
    try {
      this.checkAuthority();
      if (!this.initialized) return fail('initialize_required');
      if (params.task !== undefined) throw new McpError(-32602, 'Task execution is unsupported');
      const search = params.name === 'search_tools' ? searchArgs.safeParse(params.arguments === undefined ? {} : params.arguments) : undefined;
      const schemas = params.name === 'get_tool_schemas' ? schemaArgs.safeParse(params.arguments) : undefined;
      const invoke = isInvoke ? invokeArgs.safeParse(params.arguments) : undefined;
      if (!search && !schemas && !invoke) return fail('tool_unavailable');
      if (search?.success === false || schemas?.success === false || invoke?.success === false) {
        return fail('invalid_arguments');
      }
      const client = await this.connectUpstream();
      const { catalog, revision } = await this.refreshCatalog(client);
      signal.throwIfAborted();
      this.checkAuthority();
      if (this.revision !== revision) return fail('catalog_changed');
      if (search?.success) {
        const { query, server, limit, detail } = search.data;
        if (query === undefined) {
          const services = catalog.overview(server);
          const overview = result({ services });
          if (Buffer.byteLength(JSON.stringify(overview)) > searchBudget) return failure('response_too_large');
          recordSearch(services.length, false);
          return overview;
        }
        const matches = [];
        const omitted = { oversizedSchemas: 0, responseBudget: 0 };
        let matchBytes = 0;
        // Leave room for both omission counters to grow while scanning lower-ranked hits.
        const maxCount = catalog.tools.size;
        const reservedBytes = Buffer.byteLength(JSON.stringify(result({
          matches: [], omitted: { oversizedSchemas: maxCount, responseBudget: maxCount },
        })));
        const trimmedQuery = query.trim();
        const exact = catalog.tools.get(trimmedQuery);
        const full = detail === 'full' || (detail === undefined && exact !== undefined &&
          (server === undefined || exact.server === server));
        for (const { outputSchema: _outputSchema, ...hit } of catalog.candidates(trimmedQuery, server, limit)) {
          if (full && Buffer.byteLength(JSON.stringify(hit.inputSchema)) > schemaLimit) {
            if (hit.name === trimmedQuery) return fail('schema_too_large');
            omitted.oversizedSchemas++;
            continue;
          }
          const match = full ? hit : compactHit(hit);
          const json = JSON.stringify(match);
          // The text copy escapes the hit JSON again. Exclude its two enclosing quotes.
          const size = Buffer.byteLength(json) + Buffer.byteLength(JSON.stringify(json)) - 2 +
            (matches.length ? 2 : 0);
          const hasOmissions = omitted.oversizedSchemas > 0 || omitted.responseBudget > 0;
          const overhead = matches.length + 1 === limit
            ? Buffer.byteLength(JSON.stringify(result({ matches: [], ...(hasOmissions && { omitted }) })))
            : reservedBytes;
          if (overhead + matchBytes + size > searchBudget) {
            if (limit === 1 && hit.name === trimmedQuery) {
              const exact = result({ matches: [{ ...match, description: undefined }] });
              if (Buffer.byteLength(JSON.stringify(exact)) > searchBudget) return failure('response_too_large');
              recordSearch(1, false);
              return exact;
            }
            omitted.responseBudget++;
            continue;
          }
          matchBytes += size;
          matches.push(match);
          if (matches.length === limit) break;
        }
        const hasOmissions = omitted.oversizedSchemas > 0 || omitted.responseBudget > 0;
        recordSearch(matches.length, hasOmissions);
        return result({ matches, ...(hasOmissions && { omitted }) });
      }
      if (schemas?.success) {
        const hits = Array.from(new Set(schemas.data.names), name => catalog.tools.get(name));
        if (!hits.every(hit => hit !== undefined)) return fail('tool_unavailable');
        const matches = [];
        for (const hit of hits) {
          if (Buffer.byteLength(JSON.stringify(hit.inputSchema)) > schemaLimit) return fail('schema_too_large');
          if (hit.outputSchema && Buffer.byteLength(JSON.stringify(hit.outputSchema)) > schemaLimit) {
            return fail('schema_too_large');
          }
          matches.push({ ...compactHit(hit), inputSchema: hit.inputSchema, outputSchema: hit.outputSchema });
        }
        const response = result({ matches });
        return Buffer.byteLength(JSON.stringify(response)) <= searchBudget
          ? response : failure('response_too_large');
      }
      if (!invoke?.success) return fail('invalid_arguments');
      const { name, arguments: args } = invoke.data;
      const tool = catalog.tools.get(name);
      if (!tool) return fail('tool_unavailable');
      if (Buffer.byteLength(JSON.stringify(tool.inputSchema)) > schemaLimit) return fail('schema_too_large');
      const validation = await validateArguments(tool.inputSchema, args, signal);
      signal.throwIfAborted();
      this.checkAuthority();
      if (this.revision !== revision) return fail('catalog_changed');
      if (!validation) return fail('unsupported_schema');
      if (!validation.valid) return fail('invalid_arguments', {
        errors: validation.errors, inputSchema: tool.inputSchema,
      });

      const outerToken = extra._meta?.progressToken;
      const lost = new AbortController();
      const context: CallContext = {
        signal: AbortSignal.any([signal, lost.signal, AbortSignal.timeout(30_000)]),
        extra, revision, active: true, lost, received: false,
      };
      dispatch = true;
      try {
        const response = await calls.run(context, () => client.request({
          method: 'tools/call', params: { name, arguments: args },
        }, CallToolResultSchema, {
          signal: context.signal, timeout: 30_000,
          onprogress: outerToken === undefined ? undefined : progress => {
            if (!context.active || signal.aborted || now() >= this.expiry) return;
            void extra.sendNotification({ method: 'notifications/progress',
              params: { ...progress, progressToken: outerToken } }).catch(() => {});
          },
        }));
        this.checkAuthority();
        outcome = response.isError ? 'tool_error' : 'success';
        return response;
      } catch (error) {
        if (context.error) {
          this.checkAuthority();
          throw new RelayedError(context.error, this.authority.token);
        }
        throw error;
      } finally {
        context.active = false;
      }
    } catch (error) {
      if (error instanceof HttpFailure) {
        if (error.status === 401 || error.status === 403) {
          this.stopped = true;
          return fail('access_denied');
        }
        if (error.status === 404) return fail('session_expired');
        if (error.status === 429) {
          const seconds = retryDelay(error.retryAfter);
          return fail('rate_limited', seconds === undefined ? undefined : { retryAfter: seconds });
        }
      }
      if (error instanceof Expired) return fail(dispatch ? 'outcome_unknown' : 'session_expired');
      if (error instanceof CatalogChanged) return fail('catalog_changed');
      if (error instanceof CatalogMappingError) return fail('catalog_mapping_error');
      if (error instanceof ValidationTimeout) return fail('validation_timeout');
      if (error instanceof ValidationUnavailable) return fail('validation_unavailable');
      if (error instanceof RelayedError) {
        outcome = 'protocol_error';
        throw error;
      }
      if (signal.aborted) {
        outcome = 'cancelled';
        return failure(dispatch ? 'outcome_unknown' : 'catalog_unavailable');
      }
      return fail(dispatch ? 'outcome_unknown' : 'catalog_unavailable');
    } finally {
      activeOperations--;
      if (isInvoke) recordInvoke(outcome);
    }
  }

  dispose() {
    if (this.closed.signal.aborted) return;
    const canTerminate = !this.stopped && now() < this.expiry;
    sessions.delete(this.id);
    this.invalidate();
    this.closed.abort();
    const upstream = this.upstreamTransport;
    if (upstream) {
      const deadline = setTimeout(() => void upstream.close(), 1_000);
      const terminate = canTerminate ? upstream.terminateSession() : Promise.resolve();
      void terminate.catch(() => {}).finally(() => {
        clearTimeout(deadline);
        void upstream.close();
      });
    }
    void this.server.close();
  }
}

function retryDelay(value?: string | null) {
  if (!value) return undefined;
  if (/^\d{1,9}$/.test(value)) return Number(value);
  if (/^[A-Za-z]{3}, \d{2} [A-Za-z]{3} \d{4} \d{2}:\d{2}:\d{2} GMT$/.test(value)) {
    const date = Date.parse(value);
    if (Number.isFinite(date)) return Math.max(0, Math.ceil(date / 1000 - now()));
  }
}

function respond(res: ServerResponse, status: number, message: string, retryAfter?: string | null) {
  res.writeHead(status, {
    'Content-Type': 'application/json',
    ...(retryDelay(retryAfter) !== undefined ? { 'Retry-After': retryAfter! } : {}),
    ...(status === 401 ? { 'WWW-Authenticate': 'Bearer error="invalid_token"' } : {}),
  }).end(JSON.stringify({ jsonrpc: '2.0', id: null, error: { code: -32000, message } }));
}

function respondIssuerFailure(res: ServerResponse, error: unknown) {
  const http = error instanceof HttpFailure ? error : undefined;
  if (http?.status === 429) return respond(res, 429, 'Issuer rate limited', http.retryAfter);
  return respond(res, 503, 'Issuer unavailable', http?.retryAfter);
}

async function readRequest(req: IncomingMessage): Promise<unknown> {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    bytes += chunk.length;
    if (bytes > requestLimit) throw new HttpFailure(413, null);
    chunks.push(chunk);
  }
  const body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  checkDepth(body);
  if (!body || typeof body !== 'object' || Array.isArray(body)) throw new Error('Invalid MCP message');
  return body;
}

const initialize = z.object({ method: z.literal('initialize'), id: z.union([z.string(), z.number()]),
  params: z.object({ protocolVersion: z.string(), capabilities: z.object({}).loose(),
    clientInfo: z.object({ name: z.string(), version: z.string() }) }) });

async function handleHttp(req: IncomingMessage, res: ServerResponse) {
  if (req.url !== '/mcp') return respond(res, 404, 'Endpoint unavailable');
  if (req.headers.origin) return respond(res, 403, 'Origin unavailable');
  const token = /^Bearer ([\w.-]+)$/i.exec(req.headers.authorization ?? '')?.[1];
  if (!token || token.length > 32_768) return respond(res, 401, 'Authentication required');
  let caller;
  try {
    caller = await verify(token, leanAudience, issuer);
  } catch (error) {
    if (error instanceof InvalidCredential) return respond(res, 401, 'Authentication required');
    return respondIssuerFailure(res, error);
  }
  const owner = createHmac('sha256', secret).update(JSON.stringify([caller.subject, token])).digest('hex');
  const sessionId = req.headers['mcp-session-id'];
  let session = typeof sessionId === 'string' ? sessions.get(sessionId) : undefined;
  if (sessionId && (!session || session.owner !== owner)) return respond(res, 404, 'Session unavailable');
  if (session?.stopped) {
    session.dispose();
    return respond(res, 404, 'Session unavailable');
  }
  if (session && now() >= session.expiry) {
    session.dispose();
    return respond(res, 401, 'Session authority expired');
  }
  let body: unknown;
  if (req.method === 'POST') {
    if (!/^application\/json(?:\s*;|$)/i.test(req.headers['content-type'] ?? '')) {
      return respond(res, 415, 'Expected application/json');
    }
    try {
      body = await readRequest(req);
    } catch (error) {
      return respond(res, error instanceof HttpFailure ? error.status : 400, 'Invalid MCP request body');
    }
  }
  const protocol = req.headers['mcp-protocol-version'];
  const hello = initialize.safeParse(body);
  if (!session) {
    if (!hello.success || !profiles.has(hello.data.params.protocolVersion) ||
        protocol !== undefined && protocol !== hello.data.params.protocolVersion) {
      return respond(res, 400, 'Initialize with a supported MCP protocol');
    }
    if (sessions.size + pendingExchanges >= maxSessions || pendingExchanges >= maxPendingExchanges) {
      return respond(res, 503, 'Session capacity reached', '1');
    }
    pendingExchanges++;
    let authority;
    try {
      authority = await exchange(token, caller);
      if (authority.expiry <= now()) throw new Expired();
    } catch (error) {
      if (error instanceof Expired) return respond(res, 401, 'Authentication required');
      if (error instanceof InvalidCredential) return respond(res, 403, 'Token exchange denied');
      return respondIssuerFailure(res, error);
    } finally {
      pendingExchanges--;
    }
    if (res.destroyed) return;
    session = new Session(owner, hello.data.params.protocolVersion, authority);
    sessions.set(session.id, session);
    try {
      await session.server.connect(session.transport);
    } catch (error) {
      session.dispose();
      throw error;
    }
  } else if (hello.success || (protocol !== undefined && protocol !== session.protocol)) {
    return respond(res, 400, 'Invalid session protocol');
  }

  session.lastUsed = Date.now();
  const controller = new AbortController();
  const owningSession = session;
  res.once('close', () => {
    if (!res.writableFinished) controller.abort();
    if (owningSession.stopped || owningSession.transport.sessionId === undefined) {
      owningSession.dispose();
    }
  });
  const traceparent = req.headers.traceparent;
  await operations.run({
    signal: controller.signal,
    traceparent: typeof traceparent === 'string' && /^[\da-f]{2}-[\da-f]{32}-[\da-f]{16}-[\da-f]{2}$/.test(traceparent)
      ? traceparent : undefined,
  }, () => owningSession.transport.handleRequest(req, res, body));
}

setInterval(() => {
  let current: number;
  try { current = now(); } catch { current = Infinity; }
  for (const [id, snapshot] of snapshots) {
    if (current >= snapshot.expires) snapshots.delete(id);
  }
  for (const session of sessions.values()) {
    if (current >= session.expiry || Date.now() - session.lastUsed > 300_000) {
      if (current >= session.expiry) session.stopped = true;
      session.dispose();
    }
  }
}, 1_000).unref();

createServer((req, res) => {
  void handleHttp(req, res).catch(() => {
    if (!res.headersSent) respond(res, 500, 'Broker request failed');
    else res.destroy();
  });
}).listen(Number(process.env.BROKER_PORT ?? 8080), '0.0.0.0');

if (process.env.BROKER_METRICS_PORT) serveMetrics(Number(process.env.BROKER_METRICS_PORT));
