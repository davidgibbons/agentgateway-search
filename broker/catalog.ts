import { createHash } from 'node:crypto';
import { EventEmitter, once } from 'node:events';
import { parentPort, Worker } from 'node:worker_threads';
import type { ValidateFunction } from 'ajv';
import Ajv from 'ajv/dist/ajv.js';
import Ajv2019 from 'ajv/dist/2019.js';
import Ajv2020 from 'ajv/dist/2020.js';
import formats from 'ajv-formats';
import { z } from 'zod';

const record = z.record(z.string(), z.unknown());
export const pageSchema = z.object({
  tools: z.array(z.object({
    name: z.string().min(1),
    description: z.string().optional(),
    inputSchema: record,
    outputSchema: record.optional(),
    annotations: record.optional(),
  })),
  nextCursor: z.string().optional(),
});
type Definition = z.infer<typeof pageSchema>['tools'][number];
type Hit = Definition & { server: string };
const weights = [5, 4, 2, 1, 2];
const riskHints = new Set(['readOnlyHint', 'destructiveHint', 'idempotentHint', 'openWorldHint']);

export function compactHit({ name, server, description, annotations }: Hit) {
  const hints = Object.entries(annotations ?? {})
    .filter(([hint, value]) => riskHints.has(hint) && typeof value === 'boolean');
  return {
    name, server, description: description?.slice(0, 240),
    ...(hints.length > 0 && { annotations: Object.fromEntries(hints) }),
  };
}

function words(value: string) {
  return value.replace(/(\p{Ll}|\d)(\p{Lu})/gu, '$1 $2')
    .replace(/(\p{Lu})(\p{Lu}\p{Ll})/gu, '$1 $2')
    .toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? [];
}

export function checkDepth(value: unknown) {
  const stack: [unknown, number][] = [[value, 0]];
  while (stack.length) {
    const [item, depth] = stack.pop()!;
    if (depth > 48) throw new Error('JSON nesting limit exceeded');
    if (item !== null && typeof item === 'object') {
      for (const child of Object.values(item)) stack.push([child, depth + 1]);
    }
  }
}

function propertyNames(value: unknown): string[] {
  if (!value || typeof value !== 'object') return [];
  const properties = (value as Record<string, unknown>).properties;
  return [
    ...(properties && typeof properties === 'object' ? Object.keys(properties) : []),
    ...Object.values(value).flatMap(propertyNames),
  ];
}

export function buildCatalog(definitions: Definition[], resolveServer: (name: string) => string) {
  const tools = new Map<string, Hit>();
  const entries = definitions.map(definition => {
    const hit = {
      ...definition,
      server: resolveServer(definition.name),
      description: definition.description?.split(/\r?\n/).map(line => line.trim()).find(Boolean) ?? '',
    };
    if (tools.has(hit.name)) throw new Error('Duplicate tool name');
    tools.set(hit.name, hit);
    return {
      hit,
      fields: [[hit.name.toLowerCase()], words(hit.name), words(definition.description ?? ''),
        propertyNames(hit.inputSchema).flatMap(words), words(hit.server)],
    };
  });
  const averageLengths = weights.map((_, field) =>
    entries.reduce((sum, entry) => sum + entry.fields[field].length, 0) / entries.length || 1);
  const frequency = new Map<string, number>();
  const documents = entries.map(({ hit, fields }) => {
    const terms = new Map<string, number>();
    fields.forEach((tokens, field) => {
      const weight = weights[field] / (0.25 + 0.75 * tokens.length / averageLengths[field]);
      for (const term of tokens) terms.set(term, (terms.get(term) ?? 0) + weight);
    });
    for (const term of terms.keys()) frequency.set(term, (frequency.get(term) ?? 0) + 1);
    return { hit, terms };
  });

  return {
    tools,
    overview(server?: string) {
      const services = new Map<string, { server: string; toolCount: number; examples: string[] }>();
      for (const hit of tools.values()) {
        if (server !== undefined && hit.server !== server) continue;
        let service = services.get(hit.server);
        if (!service) {
          service = { server: hit.server, toolCount: 0, examples: [] };
          services.set(hit.server, service);
        }
        service.toolCount++;
        if (service.examples.length < 3) service.examples.push(hit.name);
      }
      return Array.from(services.values());
    },
    *candidates(query: string, server: string | undefined, limit: number): Generator<Hit> {
      const exact = limit === 1 ? tools.get(query) : undefined;
      if (exact && (server === undefined || exact.server === server)) yield exact;
      for (const hit of this.search(query, server, tools.size)) {
        if (hit !== exact) yield hit;
      }
    },
    search(query: string, server: string | undefined, limit: number) {
      const terms = new Set([query.toLowerCase(), ...words(query)]);
      return documents.filter(({ hit }) => server === undefined || hit.server === server)
        .map(({ hit, terms: counts }) => {
          let score = 0;
          for (const term of terms) {
            const count = counts.get(term);
            if (!count) continue;
            const df = frequency.get(term)!;
            score += Math.log1p((documents.length - df + 0.5) / (df + 0.5)) *
              (2.2 * count) / (1.2 + count);
          }
          return { hit, score, exact: hit.name === query };
        })
        .filter(({ exact, score }) => exact || score > 0)
        .sort((a, b) => Number(b.exact) - Number(a.exact) || b.score - a.score ||
          (a.hit.name < b.hit.name ? -1 : 1))
        .slice(0, limit).map(({ hit }) => hit);
    },
  };
}

export function catalogDigest(definitions: Definition[]) {
  return createHash('sha256').update(JSON.stringify(definitions)).digest('hex');
}

type Validation =
  | { valid: true }
  | { valid: false; errors: { path: string; reason: string }[] };

function compileSchema(schema: Record<string, unknown>): ValidateFunction {
  const dialect = schema.$schema;
  const options = { strictTypes: false, strictTuples: false, addUsedSchema: false, ownProperties: true };
  const validator = dialect === 'http://json-schema.org/draft-07/schema#'
    ? new Ajv.Ajv(options)
    : dialect === 'https://json-schema.org/draft/2019-09/schema'
      ? new Ajv2019.Ajv2019(options)
      : dialect === undefined || dialect === 'https://json-schema.org/draft/2020-12/schema'
        ? new Ajv2020.Ajv2020(options)
        : undefined;
  if (!validator) throw new Error('Unsupported schema dialect');
  validator.addKeyword('example');
  formats.default(validator);
  const check = validator.compile(schema);
  if ('$async' in check && check.$async) throw new Error('Asynchronous schemas are unsupported');
  return check;
}

const schemas = new Map<string, ValidateFunction>();
function validate(schema: Record<string, unknown>, args: Record<string, unknown>): Validation {
  const key = JSON.stringify(schema);
  const check = schemas.get(key) ?? compileSchema(schema);
  schemas.delete(key);
  if (schemas.size >= 16) schemas.delete(schemas.keys().next().value!);
  schemas.set(key, check);
  if (check(args)) return { valid: true };
  return {
    valid: false,
    errors: (check.errors ?? []).slice(0, 5)
      .map(error => ({ path: error.instancePath, reason: error.message ?? error.keyword })),
  };
}

if (parentPort) {
  const port = parentPort;
  port.on('message', ({ schema, args }) => {
    try {
      port.postMessage(validate(schema, args));
    } catch {
      port.postMessage(null);
    }
  });
}

export class ValidationTimeout extends Error {}
export class ValidationUnavailable extends Error {}

const slots = Array.from({ length: 4 }, () => ({ busy: false, worker: undefined as Worker | undefined }));
const available = new EventEmitter().setMaxListeners(24);
let waiting = 0;

export async function validateArguments(
  schema: Record<string, unknown>, args: Record<string, unknown>, signal: AbortSignal, timeoutMs = 1_500,
): Promise<Validation | null> {
  const timeout = AbortSignal.timeout(timeoutMs);
  const deadline = AbortSignal.any([signal, timeout]);
  let slot: typeof slots[number] | undefined;
  let reusable = false;
  try {
    deadline.throwIfAborted();
    while (!(slot = slots.find(candidate => !candidate.busy))) {
      if (waiting >= 24) throw new ValidationUnavailable();
      waiting++;
      try {
        await once(available, 'slot', { signal: deadline });
      } finally {
        waiting--;
      }
      deadline.throwIfAborted();
    }
    slot.busy = true;
    if (!slot.worker || slot.worker.threadId === -1) {
      slot.worker = new Worker(new URL(import.meta.url), {
        resourceLimits: { maxOldGenerationSizeMb: 48, stackSizeMb: 4 },
      });
      slot.worker.on('error', () => {});
    }
    const worker = slot.worker;
    worker.ref();
    let cleanup = () => {};
    try {
      const result = await new Promise<Validation | null>((resolve, reject) => {
        const abort = () => reject(deadline.reason);
        const exit = () => reject(new ValidationUnavailable());
        cleanup = () => {
          deadline.removeEventListener('abort', abort);
          worker.off('message', resolve);
          worker.off('error', reject);
          worker.off('exit', exit);
        };
        deadline.addEventListener('abort', abort, { once: true });
        worker.once('message', resolve);
        worker.once('error', reject);
        worker.once('exit', exit);
        worker.postMessage({ schema, args });
      });
      reusable = true;
      return result;
    } finally {
      cleanup();
    }
  } catch (error) {
    signal.throwIfAborted();
    if (timeout.aborted) throw new ValidationTimeout();
    throw new ValidationUnavailable('Validation worker unavailable', { cause: error });
  } finally {
    if (slot) {
      if (reusable) slot.worker?.unref();
      else {
        await slot.worker?.terminate();
        slot.worker = undefined;
      }
      slot.busy = false;
      available.emit('slot');
    }
  }
}
