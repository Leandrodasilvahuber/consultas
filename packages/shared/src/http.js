import http from 'node:http';
import { withIdempotency } from './idempotency.js';
import { runWithTrace, currentTrace } from './context.js';
import { injectFault } from './chaos.js';
import { metrics } from './metrics.js';
import { startRelay } from './outbox.js';
import { log } from './logger.js';

export class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

/** Filtra uma lista pelos parâmetros da query string (?customerId=..&status=..). */
export const filterBy = (items, query = {}) =>
  items.filter((i) => Object.entries(query).every(([k, v]) => String(i[k]) === v));

export const notFound = (v) => v || Promise.reject(new HttpError(404, 'not found'));

const MAX_BODY = 1024 * 1024;

export function compile(routes) {
  return Object.entries(routes).map(([key, handler]) => {
    const [method, pattern] = key.split(' ');
    const names = [];
    const re = new RegExp('^' + pattern.replace(/:(\w+)/g, (_, n) => (names.push(n), '([^/]+)')) + '/?$');
    return { method, re, names, handler };
  });
}

const decode = (v) => {
  try {
    return decodeURIComponent(v);
  } catch {
    throw new HttpError(400, 'URL malformada');
  }
};

export function match(compiled, method, path) {
  for (const r of compiled) {
    if (r.method !== method) continue;
    const found = path.match(r.re);
    if (found)
      return {
        handler: r.handler,
        params: Object.fromEntries(r.names.map((n, i) => [n, decode(found[i + 1])])),
      };
  }
}

/** Separa caminho e query sem lançar exceção fora do try (URL inválida derrubava o processo). */
export function parseUrl(url = '/') {
  const i = url.indexOf('?');
  const path = i < 0 ? url : url.slice(0, i);
  try {
    return { path, query: Object.fromEntries(new URLSearchParams(i < 0 ? '' : url.slice(i + 1))) };
  } catch {
    throw new HttpError(400, 'URL malformada');
  }
}

async function readJson(req) {
  let raw = '';
  for await (const chunk of req) {
    raw += chunk;
    if (raw.length > MAX_BODY) throw new HttpError(413, 'payload muito grande');
  }
  if (!raw) return {};
  try {
    return JSON.parse(raw);
  } catch {
    throw new HttpError(400, 'JSON inválido');
  }
}

/** Servidor HTTP mínimo: rotas, /health, /metrics, Idempotency-Key obrigatória em POST, graceful shutdown. */
/**
 * Ganchos opcionais:
 *  - `before({ method, path })`: antes de tudo, inclusive do registro de idempotência do POST (que grava
 *    no DynamoDB). Pode lançar HttpError para recusar na hora, ex.: o admin durante a "queda da AWS".
 *  - a rota recebe `after(fn)`: fn roda depois que a resposta saiu e o registro de idempotência foi
 *    gravado (ex.: pausar a LocalStack sem prender a própria resposta).
 */
export function serve(routes, { port = Number(process.env.PORT) || 3000, onShutdown, before } = {}) {
  const service = process.env.SERVICE;
  const compiled = compile(routes);
  let ready = true;
  const server = http.createServer((req, res) =>
    runWithTrace({ traceId: req.headers['x-trace-id'] }, () => handle(req, res)),
  );
  async function handle(req, res) {
    metrics.inc('http_requests');
    const send = (status, body) => {
      res.writeHead(status, {
        'content-type': 'application/json',
        'access-control-allow-origin': '*',
        'access-control-expose-headers': 'x-trace-id',
        'x-trace-id': currentTrace().traceId,
      });
      res.end(JSON.stringify(body));
    };
    if (req.method === 'OPTIONS') {
      res.writeHead(204, {
        'access-control-allow-origin': '*',
        'access-control-allow-headers': 'content-type,idempotency-key,x-trace-id',
        'access-control-allow-methods': 'GET,POST',
      });
      return res.end();
    }
    try {
      const { path, query } = parseUrl(req.url);
      if (path === '/health') return send(ready ? 200 : 503, { service, status: ready ? 'up' : 'draining' });
      if (path === '/metrics') return send(200, { service, ...metrics.snapshot() });
      const route = match(compiled, req.method, path);
      if (!route) return send(404, { error: 'not found' });
      await before?.({ method: req.method, path });
      await injectFault('http');
      const body = await readJson(req);
      const afters = [];
      const exec = async () => {
        const out = await route.handler({
          body,
          params: route.params,
          query,
          after: (fn) => afters.push(fn),
        });
        // handler pode devolver { $status, body } para escolher o código HTTP
        if (out?.$status) return { status: out.$status, body: out.body };
        return { status: req.method === 'POST' ? 201 : 200, body: out };
      };
      let result;
      if (req.method === 'POST') {
        const key = req.headers['idempotency-key'];
        if (!key) throw new HttpError(400, 'Idempotency-Key header required');
        const idemKey = `http#${service}#${req.url}#${key}`;
        // retry com a mesma chave gera os mesmos ids (pedido, eventos) que a primeira tentativa
        Object.assign(currentTrace(), { origin: idemKey, seq: {} });
        result = await withIdempotency(idemKey, exec);
      } else result = await exec();
      res.setHeader('idempotent-replayed', String(!!result.replayed));
      send(result.status, result.body);
      for (const fn of afters)
        Promise.resolve()
          .then(fn)
          .catch((err) => log.error('http.after.failed', { err: err.message }));
    } catch (err) {
      metrics.inc('http_errors');
      if (!err.status) log.error('http.error', { err: err.message });
      send(err.status || 500, { error: err.message });
    }
  }
  server.listen(port, () => log.info('http.listening', { port }));
  startRelay(); // publica o outbox deste serviço

  const shutdown = async () => {
    ready = false; // health 503 -> LB tira a réplica
    log.info('shutdown.start');
    await onShutdown?.();
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 5000).unref();
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
  return server;
}
