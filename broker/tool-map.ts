import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { z } from 'zod';

export class CatalogMappingError extends Error {}

export function targetPrefix(name: string) {
  const separator = name.indexOf('_');
  if (separator < 1 || separator === name.length - 1) throw new CatalogMappingError();
  return name.slice(0, separator);
}

export function parseToolMap(json: string) {
  return new Map(Object.entries(z.record(z.string().min(1), z.string().min(1)).parse(JSON.parse(json))));
}

export function compareToolMaps(
  gateway: ReadonlyMap<string, string>, configured: ReadonlyMap<string, string>,
) {
  return {
    missing: [...gateway.keys()].filter(name => !configured.has(name)).sort(),
    mismatched: [...gateway.keys()].filter(name => configured.has(name) &&
      configured.get(name) !== gateway.get(name)).sort(),
    extra: [...configured.keys()].filter(name => !gateway.has(name)).sort(),
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const path = process.argv[2];
    const mapping = process.env.BROKER_TOOL_SERVERS;
    if (!path || mapping === undefined) {
      throw new Error('Set BROKER_TOOL_SERVERS and pass the gateway tool inventory JSON file');
    }
    const diff = compareToolMaps(parseToolMap(readFileSync(path, 'utf8')), parseToolMap(mapping));
    if (Object.values(diff).some(names => names.length > 0)) {
      console.error(JSON.stringify({ code: 'catalog_mapping_error', ...diff }));
      process.exitCode = 1;
    } else {
      console.log('Gateway tool map matches the broker configuration');
    }
  } catch {
    console.error('Supply a gateway inventory file and BROKER_TOOL_SERVERS as JSON objects mapping tool names to targets');
    process.exitCode = 1;
  }
}
