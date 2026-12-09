#!/usr/bin/env node
/**
 * Laboratório de caos estatístico: N compras em paralelo por cenário, com falhas injetadas.
 *
 *   node scripts/chaos-slo.mjs                       # todos os cenários, N=10
 *   node scripts/chaos-slo.mjs consumidor-40 --n 20  # um cenário
 *   API=http://localhost:9080/api node scripts/chaos-slo.mjs   # prod
 *
 * Duas classes de verificação:
 *  - INVARIANTES (pass/fail rígido), sobre o estado final de cada pedido:
 *      ENTREGUE  -> uma cobrança aprovada, uma NF, cada evento da compra publicado uma vez (nos cenários
 *                   com reenvio do reconciliador, ao menos uma vez: o reenvio tem eventId próprio);
 *      CANCELADO -> nenhuma cobrança aprovada (estornada se chegou a cobrar), nenhuma NF;
 *    e sobre o conjunto: estoque = antes - entregues, outbox vazio, nenhuma mensagem legítima na DLQ.
 *  - LATÊNCIA (medida contra um SLO declarado): p50/p95/p99/máx do trecho automático da saga
 *    (checkout -> pronto para expedição).
 *
 * O prazo máximo de espera não é um número escolhido no chute: é o orçamento de tentativas do
 * consumidor (15 tentativas, ~115s de backoff) mais margem. Passou disso, a mensagem já estaria na DLQ.
 *
 * O cliente HTTP refaz requisições com a MESMA Idempotency-Key (rede, 429, 5xx, 409 em andamento),
 * como um cliente real faria: isso também exercita a idempotência do HTTP.
 */
import { randomUUID } from 'node:crypto';

const API = process.env.API || `http://localhost:${process.env.GATEWAY_PORT || 8080}/api`;
const args = process.argv.slice(2);
const flag = (name, def) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? args[i + 1] : def;
};
const N = Number(flag('n', 10));
const RETRY_BUDGET_S = 115; // soma do backoff das 15 tentativas (packages/shared/src/events.js)
const DEADLINE_S = RETRY_BUDGET_S + 65;
const SAGA_TIMEOUT_S = Number(process.env.SAGA_STEP_TIMEOUT_S || 150);
const POLL_MS = 2000; // 2s: com N compras em paralelo fica abaixo do rate limit do gateway (50 req/s)
const SKU = 'AMOXI-500';
const QTY = 1; // unidades por compra

// ---------------------------------------------------------------- cenários e SLOs
// SLO: p95 e máximo do trecho checkout -> fim automático da saga (pronto p/ expedição ou compensado).
// Base: 1 réplica por serviço no dev (o NF leva 1,5s por nota, em série) -> os números crescem com N.
const kill = (service) => ({ path: '/chaos/container', body: { service, action: 'kill', durationSec: 20 } });
const NF_OUTAGE_S = RETRY_BUDGET_S + 55; // passa do orçamento de retry: mensagens vão para a DLQ
const NF_LONG_OUTAGE_S = SAGA_TIMEOUT_S * 2 + 30; // passa também do prazo de cancelamento
const SCENARIOS = {
  baseline: { desc: 'sem falhas', faults: [], slo: { p95: 15 + N * 1.5, max: 30 + N * 2 } },
  'consumidor-40': {
    desc: '40% dos eventos falham em todos os consumidores',
    faults: [{ target: '*', consumerErrorRate: 0.4 }],
    slo: { p95: 60 + N * 1.5, max: DEADLINE_S },
  },
  latencia: {
    desc: '+1s em toda requisição e todo evento',
    faults: [{ target: '*', latencyMs: 1000 }],
    slo: { p95: 30 + N * 2, max: DEADLINE_S },
  },
  'relay-crash': {
    desc: 'pedido, pagamento e NF morrem 30% das vezes entre o commit e o publish',
    faults: ['pedido', 'pagamento', 'nf-worker'].map((target) => ({ target, relayCrashRate: 0.3 })),
    slo: { p95: 90 + N * 1.5, max: DEADLINE_S },
  },
  'perda-replica': {
    desc: 'pedido, pagamento e NF mortos por 20s no meio das compras',
    faults: [],
    during: [kill('pedido'), kill('pagamento'), kill('nf-worker')],
    duringAfterS: 3,
    slo: { p95: 60 + N * 1.5, max: DEADLINE_S },
  },
  'nf-rejeitada': {
    desc: 'SEFAZ rejeita a NF: a saga compensa na hora (cancela, devolve estoque e cota, estorna)',
    faults: [],
    address: 'Rua Fake, 13 REJEITA-NF',
    expect: ['CANCELLED'],
    slo: { p95: 20 + N * 1.5, max: DEADLINE_S },
  },
  'nf-fora': {
    desc: `NF fora por ${NF_OUTAGE_S}s (além do orçamento de retry): DLQ + reconciliador, e tudo é entregue`,
    faults: [{ target: 'nf-worker', consumerErrorRate: 1 }],
    clearAfterS: NF_OUTAGE_S,
    redrives: true,
    deadlineS: NF_OUTAGE_S + SAGA_TIMEOUT_S + RETRY_BUDGET_S,
    slo: { p95: NF_OUTAGE_S + SAGA_TIMEOUT_S + 60, max: NF_OUTAGE_S + SAGA_TIMEOUT_S + RETRY_BUDGET_S },
  },
  'nf-fora-longa': {
    desc: `NF fora por ${NF_LONG_OUTAGE_S}s (além do prazo de cancelamento): cada pedido termina entregue OU compensado, nunca no meio`,
    faults: [{ target: 'nf-worker', consumerErrorRate: 1 }],
    clearAfterS: NF_LONG_OUTAGE_S,
    redrives: true,
    expect: ['DELIVERED', 'CANCELLED'],
    n: Math.min(N, 5),
    deadlineS: NF_LONG_OUTAGE_S + SAGA_TIMEOUT_S + RETRY_BUDGET_S,
    slo: {
      p95: NF_LONG_OUTAGE_S + SAGA_TIMEOUT_S + 60,
      max: NF_LONG_OUTAGE_S + SAGA_TIMEOUT_S + RETRY_BUDGET_S,
    },
  },
};
const FLOW_EVENTS = [
  'OrderPlaced',
  'StockReserved',
  'OrderCreated',
  'PaymentApproved',
  'OrderPaid',
  'InvoiceIssued',
  'ShipmentDispatched',
  'ShipmentDelivered',
];

// ---------------------------------------------------------------- HTTP com retry idempotente
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
class HttpFail extends Error {
  constructor(status, body) {
    super(`HTTP ${status}: ${JSON.stringify(body)}`);
    this.status = status;
    this.body = body;
  }
}
async function call(method, path, body, key = randomUUID(), tries = 40) {
  for (let i = 0; ; i++) {
    try {
      const r = await fetch(API + path, {
        method,
        headers: {
          'content-type': 'application/json',
          ...(method === 'POST' ? { 'idempotency-key': key } : {}),
        },
        body: body ? JSON.stringify(body) : undefined,
        signal: AbortSignal.timeout(30000),
      });
      const data = await r.json().catch(() => null);
      const retryable =
        r.status === 429 || r.status >= 500 || (r.status === 409 && /in progress/.test(data?.error));
      if (r.ok) return data;
      if (!retryable || i >= tries) throw new HttpFail(r.status, data);
    } catch (err) {
      if (err instanceof HttpFail || i >= tries) throw err;
    }
    await sleep(Math.min(500 * 2 ** i, 5000) * (0.5 + Math.random() / 2));
  }
}
const get = (path) => call('GET', path);
const post = (path, body, key) => call('POST', path, body, key);
async function until(fn, ok, deadlineS, what) {
  const end = Date.now() + deadlineS * 1000;
  for (;;) {
    const v = await fn().catch(() => undefined);
    if (v !== undefined && ok(v)) return v;
    if (Date.now() > end) throw new Error(`prazo de ${deadlineS}s estourado esperando ${what}`);
    await sleep(POLL_MS);
  }
}
const admin = (path, body) => post(`/admin${path}`, body ?? {});

// ---------------------------------------------------------------- uma compra
async function purchase(i, sc) {
  const deadline = sc.deadlineS || DEADLINE_S;
  const k = randomUUID();
  const c = await post(
    '/cadastro/customers',
    // CPF único por compra: o cadastro é deduplicado pelo CPF
    { name: `SLO ${i}`, document: `${Date.now()}${i}`, email: `slo${i}@caos.local` },
    `${k}c`,
  );
  const a = await post(
    '/agendamento/appointments',
    { customerId: c.id, customerName: c.name, slot: new Date().toISOString() },
    `${k}a`,
  );
  await until(
    () => get(`/consulta/consultations/${a.id}`),
    (x) => x.status === 'SCHEDULED',
    DEADLINE_S,
    'consulta confirmada',
  );
  await post(`/consulta/consultations/${a.id}/complete`, { items: [{ sku: SKU, maxQty: 1 }] }, `${k}x`);
  const rx = await until(
    () => get(`/receita/prescriptions/by-consultation/${a.id}`),
    (x) => x.pk,
    DEADLINE_S,
    'receita',
  );
  // a projeção da receita na venda: checkout fora da receita responde "não consta" quando ela chegou
  await until(
    () =>
      post('/venda/checkout', {
        customerId: c.id,
        prescriptionId: rx.pk,
        items: [{ sku: 'SALB-100', qty: 1 }],
      }).catch((e) => e.body),
    (x) => !/não encontrada/.test(x?.error),
    DEADLINE_S,
    'receita na venda',
  );
  const t0 = Date.now();
  const o = await post(
    '/venda/checkout',
    { customerId: c.id, prescriptionId: rx.pk, items: [{ sku: SKU, qty: QTY }], address: sc.address },
    `${k}o`,
  );
  const result = { i, orderId: o.orderId };
  // fim automático da saga: pronto para expedição (seguiu em frente) ou cancelado (compensou)
  const end = await until(
    async () => {
      const ord = await get(`/pedido/orders/${o.orderId}`).catch(() => null);
      if (ord?.status === 'CANCELLED') return 'CANCELLED';
      const s = await get(`/entrega/shipments/${o.orderId}`).catch(() => null);
      return s?.status === 'READY_TO_SHIP' ? 'READY' : undefined;
    },
    (x) => !!x,
    deadline,
    'fim automático da saga (pronto p/ expedição ou compensado)',
  );
  const sagaS = (Date.now() - t0) / 1000;
  if (end === 'CANCELLED') {
    // a compensação é assíncrona: o estorno chega depois do CANCELLED (OrderCancelled -> pagamento ->
    // PaymentRefunded -> pedido). Se houve cobrança aprovada, espera o estorno antes de checar.
    const done = await until(
      async () => {
        const ord = await get(`/pedido/orders/${o.orderId}`);
        const pays = (await get(`/pagamento/payments?referenceId=${o.orderId}`)) || [];
        const charged = pays.some((p) => p.status === 'APPROVED' || p.status === 'REFUNDED');
        return !charged || ord.refund ? ord : undefined;
      },
      (x) => !!x,
      DEADLINE_S,
      'estorno da compensação',
    ).catch(() => get(`/pedido/orders/${o.orderId}`));
    return { ...result, sagaS, order: done };
  }
  await post(`/entrega/shipments/${o.orderId}/dispatch`, {}, `${k}d`);
  const fin = await until(
    () => get(`/pedido/orders/${o.orderId}`),
    (x) => x.status === 'DELIVERED' || x.status === 'CANCELLED',
    deadline,
    'entrega',
  );
  return { ...result, sagaS, totalS: (Date.now() - t0) / 1000, order: fin };
}

// ---------------------------------------------------------------- invariantes
async function checkOrder(r, sc) {
  const errs = [];
  const o = r.order;
  const allowed = sc.expect || ['DELIVERED'];
  if (!allowed.includes(o.status))
    errs.push(
      `status ${o.status} (esperado ${allowed.join(' ou ')}${o.cancelReason ? `; ${o.cancelReason}` : ''})`,
    );
  // estoque, pelo razão do próprio pedido (não pelo saldo total, que outra compra no mesmo produto ou
  // um reset no meio mudariam): entregue baixa exatamente o comprado, cancelado reservou e devolveu
  const wantNet = o.status === 'DELIVERED' ? -QTY : 0;
  const ledger = () => get(`/estoque/movements?ref=${encodeURIComponent(r.orderId)}`);
  const net = (mv) => mv.filter((m) => m.sku === SKU).reduce((s, m) => s + m.delta, 0);
  const mv = await until(ledger, (x) => net(x) === wantNet, 60, 'estoque do pedido').catch(() => null);
  if (mv === null) {
    const got = await ledger();
    errs.push(
      `estoque do pedido ${net(got)} (esperado ${wantNet}): ${got.map((m) => `${m.reason} ${m.delta}`).join(', ')}`,
    );
  }
  // o event store de auditoria é uma projeção com consistência eventual: espera os eventos esperados
  // aparecerem (com prazo) em vez de concluir pela primeira leitura
  const expected = o.status === 'DELIVERED' ? FLOW_EVENTS : ['OrderCancelled'];
  const eventsOf = async () => {
    const t = await get(`/admin/traces/${o.traceId}`).catch((e) =>
      e.status === 404 ? { events: [] } : Promise.reject(e),
    );
    return t.events.filter((e) => (e.detail.orderId || e.detail.referenceId) === r.orderId);
  };
  const mine = await until(
    eventsOf,
    (evs) => expected.every((t) => evs.some((e) => e.type === t)),
    90,
    'auditoria',
  ).catch(() => eventsOf());
  const count = (t) => mine.filter((e) => e.type === t).length;
  const once = (t) => (sc.redrives ? count(t) >= 1 : count(t) === 1);
  const pays = (await get(`/pagamento/payments?referenceId=${r.orderId}`)) || [];
  const nfs = (await get(`/nf/invoices?orderId=${r.orderId}`)) || [];
  if (pays.length > 1) errs.push(`${pays.length} cobranças`);
  if (o.status === 'DELIVERED') {
    for (const t of FLOW_EVENTS) if (!once(t)) errs.push(`${t} publicado ${count(t)}x`);
    if (pays.length !== 1 || pays[0].status !== 'APPROVED')
      errs.push(`pagamento ${pays[0]?.status ?? 'ausente'}`);
    if (nfs.length !== 1) errs.push(`${nfs.length} NFs`);
    if (count('OrderCancelled')) errs.push('pedido entregue com OrderCancelled');
  } else if (o.status === 'CANCELLED') {
    if (!once('OrderCancelled')) errs.push(`OrderCancelled publicado ${count('OrderCancelled')}x`);
    if (pays.some((p) => p.status === 'APPROVED'))
      errs.push('cobrança aprovada num pedido cancelado (sem estorno)');
    if (pays.some((p) => p.status === 'REFUNDED') && !o.refund)
      errs.push('estornado mas o pedido não registrou');
    if (nfs.length) errs.push(`${nfs.length} NFs para pedido cancelado`);
    const ship = await get(`/entrega/shipments/${r.orderId}`).catch(() => null);
    if (ship && ship.status !== 'CANCELLED') errs.push(`envio ${ship.status} para pedido cancelado`);
  }
  return errs;
}

const pct = (xs, p) => {
  const s = [...xs].sort((a, b) => a - b);
  return s.length ? s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)] : NaN;
};
const stock = async () => (await get('/estoque/stock')).find((s) => s.sku === SKU).available;
const dlq = async () => Number(await get('/admin/dlq-total'));

async function run(name) {
  const sc = SCENARIOS[name];
  const n = sc.n || N;
  console.log(`\n## ${name}: ${sc.desc} (${n} compras em paralelo)`);
  await admin('/chaos/faults/clear');
  // fixture: estoque suficiente para as compras do cenário (o seed tem só 20 unidades)
  if ((await stock()) < n * 2 + 5)
    await post(`/estoque/stock/${SKU}/adjust`, { delta: n * 2 + 50, reason: 'fixture do teste de SLO' });
  const dlqBefore = await dlq();
  for (const f of sc.faults) await admin('/chaos/faults', f);
  if (sc.faults.length) await sleep(6000); // as réplicas leem a config de caos a cada 5s
  if (sc.clearAfterS) setTimeout(() => admin('/chaos/faults/clear').catch(() => {}), sc.clearAfterS * 1000);
  if (sc.during)
    setTimeout(
      () => sc.during.forEach((d) => admin(d.path, d.body).catch(() => {})),
      (sc.duringAfterS || 0) * 1000,
    );

  const t0 = Date.now();
  const settled = await Promise.allSettled(Array.from({ length: n }, (_, i) => purchase(i, sc)));
  await admin('/chaos/faults/clear');
  const ok = settled.filter((s) => s.status === 'fulfilled').map((s) => s.value);
  const failed = settled.filter((s) => s.status === 'rejected').map((s) => s.reason.message);

  const violations = failed.map((m) => `compra não terminou: ${m}`);
  for (const r of ok)
    for (const e of await checkOrder(r, sc)) violations.push(`pedido ${r.orderId.slice(0, 8)}: ${e}`);
  // outbox esvazia sozinho
  const pending = await until(
    () => get('/admin/outbox'),
    (x) => x.length === 0,
    60,
    'outbox vazio',
  ).catch(() => null);
  if (!pending) violations.push('outbox não esvaziou em 60s');
  // DLQ: nenhuma mensagem legítima, exceto nos cenários em que a NF fica fora de propósito (as
  // mensagens dela esgotam o retry; o reconciliador é que resolve). Essas são descartadas no fim.
  const dlqNew = (await dlq()) - dlqBefore;
  if (!sc.clearAfterS && dlqNew > 0) violations.push(`${dlqNew} mensagens novas na DLQ`);
  if (sc.clearAfterS) await admin('/queues/cm-nf-q-dlq/purge').catch(() => {});
  const outcome = Object.entries(
    ok.reduce((m, r) => ((m[r.order.status] = (m[r.order.status] || 0) + 1), m), {}),
  )
    .map(([k, v]) => `${v} ${k}`)
    .join(', ');

  const lat = ok.map((r) => r.sagaS);
  const stats = { p50: pct(lat, 50), p95: pct(lat, 95), p99: pct(lat, 99), max: Math.max(...lat) };
  const sloFails = [];
  if (stats.p95 > sc.slo.p95) sloFails.push(`p95 ${stats.p95.toFixed(1)}s > SLO ${sc.slo.p95}s`);
  if (stats.max > sc.slo.max) sloFails.push(`máx ${stats.max.toFixed(1)}s > SLO ${sc.slo.max}s`);
  const f = (v) => (Number.isFinite(v) ? `${v.toFixed(1)}s` : '-');
  console.log(
    `  latência checkout -> fim automático da saga: ` +
      `p50 ${f(stats.p50)} | p95 ${f(stats.p95)} | p99 ${f(stats.p99)} | máx ${f(stats.max)} ` +
      `(SLO p95 ≤ ${sc.slo.p95}s, máx ≤ ${sc.slo.max}s)`,
  );
  console.log(
    `  ${ok.length}/${n} compras terminaram (${outcome || '-'}) | DLQ nova: ${dlqNew} | duração ${((Date.now() - t0) / 1000).toFixed(0)}s`,
  );
  for (const v of violations) console.log(`  ❌ invariante: ${v}`);
  for (const v of sloFails) console.log(`  ⚠️  SLO: ${v}`);
  if (!violations.length && !sloFails.length) console.log('  ✅ invariantes e SLO ok');
  return { name, n, stats, slo: sc.slo, violations, sloFails, dlqNew };
}

const chosen = args.filter((a, i) => !a.startsWith('--') && !args[i - 1]?.startsWith('--'));
const names = chosen.length ? chosen : Object.keys(SCENARIOS);
for (const n of names)
  if (!SCENARIOS[n]) throw new Error(`cenário desconhecido: ${n} (use ${Object.keys(SCENARIOS).join(', ')})`);
const results = [];
try {
  for (const n of names) results.push(await run(n));
} finally {
  await admin('/chaos/faults/clear').catch(() => {});
}

console.log('\n## resumo');
for (const r of results)
  console.log(
    `  ${r.violations.length ? '❌' : r.sloFails.length ? '⚠️ ' : '✅'} ${r.name.padEnd(14)} p95 ${r.stats.p95?.toFixed(1)}s / SLO ${r.slo.p95}s` +
      (r.violations.length ? ` | ${r.violations.length} violações de invariante` : ''),
  );
const broken = results.some((r) => r.violations.length);
const slow = results.some((r) => r.sloFails.length);
process.exit(broken ? 1 : slow ? 2 : 0);
