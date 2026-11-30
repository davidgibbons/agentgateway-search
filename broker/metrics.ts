import { createServer } from 'node:http';

const durationBuckets = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5];
const bucketCounts = durationBuckets.map(() => 0);
let refreshSeconds = 0;
let refreshCount = 0;
let catalogPages = 0;
let catalogBytes = 0;
const refreshOutcomes = { reused: 0, rebuilt: 0, mapping_error: 0, failed: 0 };
const searchOutcomes = { hit: 0, zero_hits: 0 };
let searchesWithOmissions = 0;
const invokeOutcomes = {
  success: 0, tool_error: 0, protocol_error: 0, outcome_unknown: 0, cancelled: 0,
  access_denied: 0, tool_unavailable: 0, invalid_arguments: 0, session_expired: 0,
  catalog_unavailable: 0, catalog_mapping_error: 0, catalog_changed: 0,
  unsupported_schema: 0, schema_too_large: 0, validation_timeout: 0,
  validation_unavailable: 0, rate_limited: 0, broker_busy: 0, initialize_required: 0,
};
export type InvokeOutcome = keyof typeof invokeOutcomes;

export function recordRefresh(seconds: number, pages: number, bytes: number, outcome: keyof typeof refreshOutcomes) {
  refreshCount++;
  refreshSeconds += seconds;
  catalogPages += pages;
  catalogBytes += bytes;
  refreshOutcomes[outcome]++;
  durationBuckets.forEach((bound, index) => { if (seconds <= bound) bucketCounts[index]++; });
}

export function recordSearch(hits: number, omitted: boolean) {
  searchOutcomes[hits === 0 ? 'zero_hits' : 'hit']++;
  if (omitted) searchesWithOmissions++;
}

export function recordInvoke(outcome: InvokeOutcome) {
  invokeOutcomes[outcome]++;
}

function metrics() {
  const duration = 'broker_catalog_refresh_duration_seconds';
  function counts(name: string, values: Record<string, number>) {
    return [`# TYPE ${name} counter`, ...Object.entries(values)
      .map(([outcome, count]) => `${name}{outcome="${outcome}"} ${count}`)];
  }
  return [
    `# TYPE ${duration} histogram`,
    ...durationBuckets.map((bound, index) => `${duration}_bucket{le="${bound}"} ${bucketCounts[index]}`),
    `${duration}_bucket{le="+Inf"} ${refreshCount}`,
    `${duration}_sum ${refreshSeconds}`,
    `${duration}_count ${refreshCount}`,
    '# TYPE broker_catalog_pages_total counter',
    `broker_catalog_pages_total ${catalogPages}`,
    '# TYPE broker_catalog_bytes_total counter',
    `broker_catalog_bytes_total ${catalogBytes}`,
    ...counts('broker_catalog_refresh_total', refreshOutcomes),
    ...counts('broker_search_total', searchOutcomes),
    '# TYPE broker_search_with_omissions_total counter',
    `broker_search_with_omissions_total ${searchesWithOmissions}`,
    ...counts('broker_invoke_total', invokeOutcomes),
  ].join('\n') + '\n';
}

export function serveMetrics(port: number) {
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error('Invalid BROKER_METRICS_PORT');
  createServer((req, res) => {
    if (req.method !== 'GET' || req.url !== '/metrics') {
      res.writeHead(404).end();
      return;
    }
    res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4; charset=utf-8' }).end(metrics());
  }).listen(port, '0.0.0.0');
}
