import { randomUUID } from 'node:crypto';
import {
  ListQueuesCommand,
  GetQueueAttributesCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  DeleteMessageCommand,
  PurgeQueueCommand,
} from '@aws-sdk/client-sqs';
import { ListTablesCommand, DescribeTableCommand } from '@aws-sdk/client-dynamodb';
import { ListRulesCommand, PutEventsCommand } from '@aws-sdk/client-eventbridge';
import { PutCommand, ScanCommand, DeleteCommand } from '@aws-sdk/lib-dynamodb';
import {
  serve,
  consume,
  repo,
  sqs,
  ddb,
  eventBridge,
  queueUrl,
  HttpError,
  log,
  OUTBOX_TABLE,
} from '@cm/shared';
import * as docker from './docker.js';
import * as zabbix from './zabbix.js';
import { chaosEnabled, guardChaos } from './chaos-guard.js';

const ac = new AbortController();
const audit = repo('cm-audit');

// ---------------- filas / DLQ
async function queues() {
  const urls = (await sqs.send(new ListQueuesCommand({ QueueNamePrefix: 'cm-' }))).QueueUrls || [];
  const rows = await Promise.all(
    urls.map(async (url) => {
      const a = (await sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ['All'] })))
        .Attributes;
      return {
        name: url.split('/').pop(),
        visible: Number(a.ApproximateNumberOfMessages),
        inFlight: Number(a.ApproximateNumberOfMessagesNotVisible),
        isDlq: url.endsWith('-dlq'),
      };
    }),
  );
  return rows.sort((a, b) => a.name.localeCompare(b.name));
}
const dlqTotal = async () => (await queues()).filter((q) => q.isDlq).reduce((s, q) => s + q.visible, 0);

async function peek(name, max = 10) {
  const r = await sqs.send(
    new ReceiveMessageCommand({
      QueueUrl: queueUrl(name),
      MaxNumberOfMessages: max,
      VisibilityTimeout: 2,
      AttributeNames: ['All'],
    }),
  );
  return (r.Messages || []).map((m) => {
    let body;
    try {
      body = JSON.parse(m.Body);
    } catch {
      body = m.Body;
    }
    return {
      id: m.MessageId,
      receiveCount: m.Attributes?.ApproximateReceiveCount,
      sentAt: new Date(Number(m.Attributes?.SentTimestamp)).toISOString(),
      type: body?.['detail-type'] || '(inválida)',
      traceId: body?.detail?.traceId,
      body,
    };
  });
}

/** Redrive: devolve mensagens da DLQ para a fila de origem. */
async function redrive(queue) {
  let moved = 0;
  for (;;) {
    const r = await sqs.send(
      new ReceiveMessageCommand({ QueueUrl: queueUrl(`${queue}-dlq`), MaxNumberOfMessages: 10 }),
    );
    if (!r.Messages?.length) break;
    for (const m of r.Messages) {
      await sqs.send(new SendMessageCommand({ QueueUrl: queueUrl(queue), MessageBody: m.Body }));
      await sqs.send(
        new DeleteMessageCommand({ QueueUrl: queueUrl(`${queue}-dlq`), ReceiptHandle: m.ReceiptHandle }),
      );
      moved++;
    }
  }
  return { moved };
}

// ---------------- recursos / inventário
async function resources() {
  const list = await docker.containers();
  return Promise.all(
    list.map(async (c) => {
      if (c.state !== 'running') return c;
      const [st, app] = await Promise.all([
        docker.stats(c.id).catch(() => ({})),
        fetch(`http://${c.name}:3000/metrics`, { signal: AbortSignal.timeout(1500) })
          .then((r) => r.json())
          .catch(() => null),
      ]);
      return { ...c, ...st, app };
    }),
  );
}

async function inventory() {
  const tables = (await ddb.send(new ListTablesCommand({}))).TableNames || [];
  const tableInfo = await Promise.all(
    tables.map(async (t) => {
      const d = (await ddb.send(new DescribeTableCommand({ TableName: t }))).Table;
      return { name: t, items: d.ItemCount, bytes: d.TableSizeBytes };
    }),
  );
  const rules = (await eventBridge.send(new ListRulesCommand({ EventBusName: 'cm-bus' }))).Rules || [];
  return {
    tables: tableInfo,
    queues: await queues(),
    rules: rules.map((r) => ({ name: r.Name, pattern: r.EventPattern, state: r.State })),
  };
}

// ---------------- logs agregados
async function aggregatedLogs({ q, service, level, tail = 300 }) {
  const list = (await docker.containers()).filter(
    (c) => c.state === 'running' && (!service || c.service === service) && c.service !== 'zabbix-web',
  );
  const all = (
    await Promise.all(
      list.map(async (c) =>
        (await docker.logs(c.id, tail).catch(() => [])).map((line) => {
          try {
            return { container: c.name, ...JSON.parse(line) };
          } catch {
            return { container: c.name, msg: line };
          }
        }),
      ),
    )
  ).flat();
  return all
    .filter((l) => (!q || JSON.stringify(l).includes(q)) && (!level || l.level === level))
    .sort((a, b) => String(b.ts || '').localeCompare(String(a.ts || '')))
    .slice(0, 500);
}

// ---------------- rastreamento de transações (event store de auditoria)
async function scanAudit() {
  const items = [];
  let ExclusiveStartKey;
  do {
    const r = await ddb.send(new ScanCommand({ TableName: 'cm-audit', ExclusiveStartKey }));
    items.push(...r.Items);
    ExclusiveStartKey = r.LastEvaluatedKey;
  } while (ExclusiveStartKey);
  return items;
}

async function traces(q) {
  const items = (await scanAudit()).filter((i) => !q || i.raw.includes(q));
  const byTrace = {};
  for (const e of items) {
    const t = (byTrace[e.traceId] ||= {
      traceId: e.traceId,
      events: 0,
      first: e.at,
      last: e.at,
      types: new Set(),
    });
    t.events++;
    t.types.add(e.type);
    if (e.at < t.first) t.first = e.at;
    if (e.at > t.last) t.last = e.at;
  }
  return Object.values(byTrace)
    .map((t) => ({ ...t, types: [...t.types], durationMs: new Date(t.last) - new Date(t.first) }))
    .sort((a, b) => b.last.localeCompare(a.last))
    .slice(0, 100);
}

async function trace(id) {
  const events = (await scanAudit()).filter((i) => i.traceId === id).sort((a, b) => a.at.localeCompare(b.at));
  if (!events.length) throw new HttpError(404, 'trace não encontrado');
  const t0 = new Date(events[0].at);
  return {
    traceId: id,
    events: events.map((e) => ({
      ...e,
      raw: undefined,
      detail: JSON.parse(e.raw),
      offsetMs: new Date(e.at) - t0,
    })),
    logs: await aggregatedLogs({ q: id, tail: 1000 }),
  };
}

// ---------------- laboratório de caos
const journal = (action, details) =>
  ddb.send(
    new PutCommand({
      TableName: 'cm-chaos',
      Item: {
        pk: `exp#${Date.now()}#${randomUUID().slice(0, 4)}`,
        type: 'Experiment',
        action,
        details,
        at: new Date().toISOString(),
        expiresAt: Math.floor(Date.now() / 1000) + 7 * 86400, // histórico de 7 dias
      },
    }),
  );

async function chaosState() {
  const items = (await ddb.send(new ScanCommand({ TableName: 'cm-chaos' }))).Items || [];
  const now = Date.now() / 1000;
  const expired = items.filter((i) => (i.type === 'Fault' || i.expiresAt) && expiry(i) <= now);
  // o TTL do DynamoDB apaga com atraso (e a LocalStack nem sempre): o que venceu sai daqui mesmo
  for (const i of expired)
    await ddb.send(new DeleteCommand({ TableName: 'cm-chaos', Key: { pk: i.pk } })).catch(() => {});
  const live = items.filter((i) => !expired.includes(i));
  return {
    faults: live.filter((i) => i.type === 'Fault'),
    journal: live
      .filter((i) => i.type === 'Experiment')
      .sort((a, b) => b.at.localeCompare(a.at))
      .slice(0, 50),
  };
}

/*
 * Laboratório público (sem login, de propósito: é para qualquer pessoa testar). O que impede que ele
 * derrube a demo de vez ou estoure o orçamento da máquina:
 *  - todo caos se desfaz sozinho: container volta em até 2 min, falha injetada expira em até 10 min;
 *  - um vigia religa qualquer container do laboratório parado há mais tempo que isso (mesmo que o admin
 *    tenha reiniciado e perdido o timer);
 *  - no máximo MAX_DOWN containers fora ao mesmo tempo e intervalo mínimo entre ações pesadas (rajada,
 *    AWS fora), valendo para todos os visitantes juntos;
 *  - o gateway limita as ações do laboratório no total (não por IP: atrás do CloudFront todo mundo
 *    chega com o IP da borda);
 *  - as telas param de consultar o servidor com a aba escondida ou sem uso, para a máquina poder
 *    desligar por ociosidade.
 */
const CHAOS_ACTIONS = ['kill', 'restart', 'pause', 'stop'];
const chaosSecs = (v) => Math.min(Math.max(Number(v) || 30, 1), 120);
const FAULT_TTL_S = Number(process.env.CHAOS_FAULT_TTL_S || 600);
const MAX_DOWN = Number(process.env.CHAOS_MAX_DOWN || 4);
const clamp01 = (v) => Math.min(Math.max(Number(v) || 0, 0), 1);
// alvos do laboratório: os serviços da aplicação (sem estado próprio, tudo na "AWS") e o gateway.
// A LocalStack roda sem persistência: reiniciá-la apagaria a base inteira da demo. Ela só entra pela
// "queda da AWS", que pausa e despausa (nada se perde). Banco do CMS, Zabbix e o próprio admin ficam fora.
const LAB_TARGETS = new Set([
  'cadastro',
  'agendamento',
  'consulta',
  'receita',
  'venda',
  'pedido',
  'pagamento',
  'estoque',
  'entrega',
  'nf-worker',
  'gateway',
]);
// falha sem expiresAt (gravada antes de existir o prazo) vence FAULT_TTL_S depois de criada
const expiry = (i) => i.expiresAt || (i.at ? Date.parse(i.at) / 1000 + FAULT_TTL_S : 0);
// uma ação de container por vez: a conta "quantos estão fora" e o registro não podem se intercalar
let serial = Promise.resolve();
const oneAtATime = (fn) => {
  const run = serial.then(fn, fn);
  serial = run.catch(() => {});
  return run;
};

// intervalo mínimo entre ações pesadas, para todos os visitantes. A vaga é reservada na hora (duas
// requisições juntas não passam as duas) e devolvida se a ação falhar (ninguém espera por algo que não
// aconteceu).
const lastRun = new Map();
async function withCooldown(key, secs, fn) {
  const prev = lastRun.get(key) || 0;
  const wait = Math.ceil((prev + secs * 1000 - Date.now()) / 1000);
  if (wait > 0) throw new HttpError(429, `laboratório compartilhado: aguarde ${wait}s para repetir`);
  lastRun.set(key, Date.now());
  try {
    return await fn();
  } catch (err) {
    lastRun.set(key, prev);
    throw err;
  }
}

// containers derrubados pelo laboratório ficam registrados na tabela (down#<id>, com o prazo de volta):
// se o admin reiniciar no meio, o vigia ainda sabe quem religar. Só toca no que o laboratório derrubou.
const LAB_SERVICES = () =>
  docker.containers().then((cs) => cs.filter((c) => c.service && c.service !== 'admin'));
const downItems = async () =>
  ((await ddb.send(new ScanCommand({ TableName: 'cm-chaos' }))).Items || []).filter((i) => i.type === 'Down');
const markDown = (c, secs) =>
  ddb.send(
    new PutCommand({
      TableName: 'cm-chaos',
      Item: {
        pk: `down#${c.id}`,
        type: 'Down',
        container: c.id,
        name: c.name,
        due: Date.now() + secs * 1000,
        expiresAt: Math.floor(Date.now() / 1000) + 86400,
      },
    }),
  );
// a LocalStack é a própria tabela: pausada, não dá para ler o registro. O prazo dela fica em memória
// e, se o admin reiniciou e perdeu o prazo, LocalStack pausada é religada na hora.
let awsBackAt = 0;
async function watchdog() {
  try {
    const all = await LAB_SERVICES();
    const ls = all.find((c) => c.service === 'localstack');
    if (ls?.state === 'paused' && Date.now() >= awsBackAt) {
      await docker.action(ls.id, 'unpause');
      log.warn('chaos.watchdog.recovered', { container: ls.name, state: 'paused' });
    }
    const states = new Map(all.map((c) => [c.id, c]));
    for (const d of await downItems()) {
      if (d.due > Date.now()) continue;
      const c = states.get(d.container);
      if (c?.state === 'paused') await docker.action(c.id, 'unpause');
      else if (c && (c.state === 'exited' || c.state === 'created')) await docker.action(c.id, 'start');
      if (c && c.state !== 'running')
        log.warn('chaos.watchdog.recovered', { container: c.name, state: c.state });
      await ddb.send(new DeleteCommand({ TableName: 'cm-chaos', Key: { pk: d.pk } }));
    }
  } catch (err) {
    log.warn('chaos.watchdog.failed', { err: err.message });
  }
}
if (process.env.NODE_ENV !== 'test') setInterval(watchdog, 15000).unref();

/**
 * Réplicas do serviço para uma ação. `eligible` filtra ANTES do sorteio de "1 aleatória": se uma réplica
 * já está fora, a escolha cai numa das que estão no ar.
 */
async function pickContainers(service, which = 'random', { internal = false, eligible = () => true } = {}) {
  if (service === 'admin') throw new HttpError(422, 'o admin não se auto-destrói :)');
  if (!internal && !LAB_TARGETS.has(service))
    throw new HttpError(422, `fora do laboratório: ${service} (use ${[...LAB_TARGETS].join(', ')})`);
  const all = (await docker.containers()).filter((c) => c.service === service);
  if (!all.length) throw new HttpError(404, `serviço ${service} sem containers`);
  const list = all.filter(eligible);
  if (!list.length) throw new HttpError(409, `${service}: as réplicas já estão fora; aguarde voltarem`);
  return which === 'all' ? list : [list[Math.floor(Math.random() * list.length)]];
}

// Durante a "queda da AWS" o DynamoDB e o SQS estão inacessíveis. O painel de controle não pode
// congelar justo no experimento: o que depende da AWS responde na hora (503, ou a visão geral e o
// estado do caos em modo degradado) e o que vem do Docker (containers, logs, recursos) segue normal.
const awsBackInS = () => Math.max(0, Math.ceil((awsBackAt - Date.now()) / 1000));
function requireAws() {
  const wait = awsBackInS();
  if (wait > 0) throw new HttpError(503, `AWS fora do ar (experimento em andamento): aguarde ${wait}s`);
}
const AWS_FREE = new Set(['GET /overview', 'GET /chaos', 'GET /resources', 'GET /logs', 'GET /config']);
// CHAOS_ENABLED=0 (env/aws.env): o laboratório fica desligado e toda ação de caos é recusada
const CHAOS_ENABLED = chaosEnabled();
const guardAws = (req) => {
  guardChaos(req, CHAOS_ENABLED);
  return AWS_FREE.has(`${req.method} ${req.path}`) || requireAws();
};

// eventos gravados e ainda não publicados pelo relay (deve voltar a 0 sozinho)
async function outboxItems() {
  const items = [];
  let ExclusiveStartKey;
  do {
    const page = await ddb.send(new ScanCommand({ TableName: OUTBOX_TABLE, ExclusiveStartKey }));
    items.push(...(page.Items || []));
    ExclusiveStartKey = page.LastEvaluatedKey;
  } while (ExclusiveStartKey);
  return items.map((i) => ({
    service: i.pk,
    eventId: i.sk,
    type: i.eventType,
    ageMs: Date.now() - i.createdAt,
    leased: (i.leaseUntil || 0) > Date.now(),
  }));
}
const outboxPending = async () => (await outboxItems().catch(() => [])).length;
// idade do evento mais antigo ainda não publicado: relay travado aparece aqui antes de virar problema
const outboxOldestS = async () =>
  Math.round(Math.max(0, ...(await outboxItems().catch(() => [])).map((i) => i.ageMs)) / 1000);
// pedidos parados além do prazo da saga (o reconciliador do pedido está agindo sobre eles)
const stuckOrders = async () => {
  const r = await fetch('http://pedido:3000/orders/stuck', { signal: AbortSignal.timeout(5000) });
  if (!r.ok) throw new Error(`pedido respondeu ${r.status}`);
  return r.json();
};

const routes = {
  'GET /overview': async () => {
    if (awsBackInS()) {
      const c = await docker.containers();
      const na = 'AWS fora';
      return {
        awsDown: true,
        awsBackInS: awsBackInS(),
        dlqTotal: na,
        backlog: na,
        containersUp: c.filter((x) => x.state === 'running').length,
        containersTotal: c.length,
        zabbixProblems: (await zabbix.problems().catch(() => null))?.length ?? 'indisponível',
        faultsActive: na,
        outboxPending: na,
        outboxOldestS: na,
        stuckOrders: na,
      };
    }
    const [q, c, p] = await Promise.all([queues(), docker.containers(), zabbix.problems().catch(() => null)]);
    return {
      dlqTotal: q.filter((x) => x.isDlq).reduce((s, x) => s + x.visible, 0),
      backlog: q.filter((x) => !x.isDlq).reduce((s, x) => s + x.visible + x.inFlight, 0),
      containersUp: c.filter((x) => x.state === 'running').length,
      containersTotal: c.length,
      zabbixProblems: p ? p.length : 'indisponível',
      faultsActive: (await chaosState()).faults.length,
      outboxPending: await outboxPending(),
      outboxOldestS: await outboxOldestS(),
      stuckOrders: (await stuckOrders().catch(() => null))?.length ?? 'indisponível',
    };
  },
  'GET /outbox': outboxItems,
  'GET /outbox-oldest-s': outboxOldestS,
  'GET /saga/stuck': stuckOrders,
  'GET /saga/stuck-count': async () => (await stuckOrders()).length,
  'GET /dlq-total': dlqTotal,
  'GET /queues': queues,
  'GET /queues/:name/messages': ({ params }) => peek(params.name),
  'POST /queues/:name/redrive': async ({ params }) => {
    const r = await redrive(params.name);
    await journal('redrive', { queue: params.name, ...r });
    return r;
  },
  'POST /queues/:name/purge': async ({ params }) => {
    await sqs.send(new PurgeQueueCommand({ QueueUrl: queueUrl(params.name) }));
    return { purged: params.name };
  },
  'GET /resources': resources,
  'GET /inventory': inventory,
  'GET /logs': ({ query }) => aggregatedLogs(query),
  'GET /traces': ({ query }) => traces(query.q),
  'GET /traces/:id': ({ params }) => trace(params.id),
  'GET /config': () => ({
    env: process.env.APP_ENV || 'dev',
    zabbixPort: Number(process.env.ZABBIX_PORT || 8081),
    chaosEnabled: CHAOS_ENABLED,
  }),
  'GET /zabbix/problems': () => zabbix.problems(),
  'POST /zabbix/provision': () => zabbix.provision().then(() => ({ ok: true })),

  'GET /chaos': async () => {
    if (awsBackInS())
      return { awsDown: true, awsBackInS: awsBackInS(), faults: [], journal: [], enabled: CHAOS_ENABLED };
    return { ...(await chaosState()), enabled: CHAOS_ENABLED };
  },
  // falhas injetadas no código (latência / taxa de erro HTTP / taxa de erro no consumidor)
  'POST /chaos/faults': async ({ body }) => {
    const target = body.target || '*';
    if (target !== '*' && !LAB_TARGETS.has(target))
      throw new HttpError(422, `serviço desconhecido: ${target}`);
    const ttl = Math.min(Math.max(Number(body.durationSec) || FAULT_TTL_S, 10), FAULT_TTL_S);
    const item = {
      pk: target,
      type: 'Fault',
      latencyMs: Math.min(Math.max(Number(body.latencyMs) || 0, 0), 3000),
      httpErrorRate: clamp01(body.httpErrorRate),
      consumerErrorRate: clamp01(body.consumerErrorRate),
      relayCrashRate: clamp01(body.relayCrashRate),
      at: new Date().toISOString(),
      expiresAt: Math.floor(Date.now() / 1000) + ttl,
    };
    await ddb.send(new PutCommand({ TableName: 'cm-chaos', Item: item }));
    await journal('fault.set', item);
    return item;
  },
  'POST /chaos/faults/clear': async () => {
    for (const f of (await chaosState()).faults)
      await ddb.send(new DeleteCommand({ TableName: 'cm-chaos', Key: { pk: f.pk } }));
    await journal('fault.clear', {});
    return { cleared: true };
  },
  // infraestrutura: kill / restart / pause temporário de réplicas
  'POST /chaos/container': ({ body }) =>
    oneAtATime(async () => {
      // o verbo vai direto para a API do Docker (POST /containers/<id>/<verbo>): só os do laboratório
      const act = body.action || 'kill';
      if (!CHAOS_ACTIONS.includes(act))
        throw new HttpError(422, `ação inválida: use ${CHAOS_ACTIONS.join(', ')}`);
      const secs = chaosSecs(body.durationSec);
      const out = new Set((await downItems()).filter((d) => d.due > Date.now()).map((d) => d.container));
      // réplica que outro visitante já derrubou fica de fora (pausar de novo daria erro no Docker e
      // estenderia o prazo de volta dela)
      const targets = await pickContainers(body.service, body.which, {
        eligible: (c) => !out.has(c.id) && c.state === 'running',
      });
      if (act !== 'restart') {
        const busy = out.size + targets.length;
        if (busy > MAX_DOWN)
          throw new HttpError(
            429,
            `laboratório compartilhado: no máximo ${MAX_DOWN} containers fora ao mesmo tempo (${out.size} já estão)`,
          );
        for (const c of targets) await markDown(c, secs);
      }
      for (const c of targets) await docker.action(c.id, act);
      if (act !== 'restart') {
        setTimeout(() => {
          for (const c of targets) docker.action(c.id, act === 'pause' ? 'unpause' : 'start').catch(() => {});
        }, secs * 1000).unref();
      }
      await journal(`container.${act}`, {
        service: body.service,
        containers: targets.map((c) => c.name),
        durationSec: body.durationSec,
      });
      return {
        action: act,
        containers: targets.map((c) => c.name),
        autoRecoverSec: act === 'restart' ? 0 : secs,
      };
    }),
  // queda da dependência (LocalStack = "AWS" fora do ar)
  'POST /chaos/aws-outage': async ({ body, after }) => {
    const [ls] = await pickContainers('localstack', 'random', { internal: true });
    const secs = Math.min(Math.max(Number(body.seconds) || 15, 1), 60);
    return withCooldown('aws-outage', secs + 60, async () => {
      await journal('aws.outage', { seconds: secs });
      // a pausa só começa depois que a resposta saiu e o registro de idempotência deste POST foi gravado
      // (ambos na LocalStack): pausar antes prendia a resposta durante a queda inteira (504)
      awsBackAt = Date.now() + secs * 1000 + 5000; // folga até o after rodar; recalculado na pausa
      after(async () => {
        try {
          await docker.action(ls.id, 'pause');
        } catch (err) {
          awsBackAt = 0;
          lastRun.delete('aws-outage'); // não aconteceu: libera o próximo
          return log.error('chaos.aws-outage.failed', { err: err.message });
        }
        awsBackAt = Date.now() + secs * 1000;
        setTimeout(() => docker.action(ls.id, 'unpause').catch(() => {}), secs * 1000).unref();
      });
      return { pausedFor: secs };
    });
  },
  // mensagens envenenadas -> devem terminar na DLQ
  'POST /chaos/poison': async ({ body }) => {
    const queue = body.queue || 'cm-pedido-q';
    const count = Math.min(Math.max(Number(body.count) || 1, 1), 20);
    return withCooldown('poison', 10, async () => {
      for (let i = 0; i < count; i++)
        await sqs.send(new SendMessageCommand({ QueueUrl: queueUrl(queue), MessageBody: '{"veneno": tru' }));
      await journal('poison', { queue, count });
      return { queue, sent: count };
    });
  },
  // rajada de carga na fila de NF (eventos sintéticos) -> observar autoscaling/backlog
  'POST /chaos/burst': async ({ body }) => {
    const count = Math.min(Math.max(Number(body.count) || 50, 1), 200);
    return withCooldown('burst', 60, async () => {
      for (let i = 0; i < count; i += 10) {
        await eventBridge.send(
          new PutEventsCommand({
            Entries: Array.from({ length: Math.min(10, count - i) }, () => ({
              EventBusName: 'cm-bus',
              Source: 'chaos.lab',
              DetailType: 'OrderPaid',
              Detail: JSON.stringify({
                orderId: `synthetic-${randomUUID()}`,
                eventId: randomUUID(),
                traceId: 'chaos-burst',
                synthetic: true,
                lines: [],
                total: 0,
                producer: 'chaos',
                occurredAt: new Date().toISOString(),
              }),
            })),
          }),
        );
      }
      await journal('burst', { count });
      return { published: count, queue: 'cm-nf-q' };
    });
  },
};

serve(routes, { onShutdown: () => ac.abort(), before: guardAws });

// event store de auditoria: recebe TODOS os eventos do barramento
consume(
  'cm-audit-q',
  {
    '*': (detail, type) =>
      audit.put({
        pk: detail.eventId,
        type,
        producer: detail.producer,
        traceId: detail.traceId || 'sem-trace',
        causationId: detail.causationId,
        at: detail.occurredAt,
        raw: JSON.stringify(detail),
      }),
  },
  { signal: ac.signal },
);

zabbix.provisionInBackground();
log.info('admin.ready');
