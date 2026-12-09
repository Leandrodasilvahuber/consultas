import { randomUUID } from 'node:crypto';
import { PutEventsCommand } from '@aws-sdk/client-eventbridge';
import { PutCommand, QueryCommand, UpdateCommand, DeleteCommand } from '@aws-sdk/lib-dynamodb';
import { ddb, eventBridge } from './aws.js';
import { currentTrace } from './context.js';
import { stableId } from './ids.js';
import { injectFault } from './chaos.js';
import { log } from './logger.js';
import { metrics } from './metrics.js';

/**
 * Outbox transacional.
 *
 * O evento não vai direto para o EventBridge: ele é gravado na tabela cm-outbox na MESMA transação
 * do DynamoDB que muda o estado (ver repo.js). Um relay em cada réplica lê o outbox e publica.
 * Assim não existe "gravou e não publicou" (dual write): se a réplica morrer depois do commit, o
 * evento continua no outbox e outra réplica (ou a mesma, ao voltar) publica.
 *
 * A entrega continua at-least-once (o relay pode morrer depois de publicar e antes de apagar), mas
 * o eventId é determinístico: deriva da origem (evento recebido ou Idempotency-Key) + tipo + ordem.
 * Um retry emite o mesmo eventId, e o dedupe do consumidor por eventId descarta a cópia.
 *
 * Na AWS real o relay poderia ser DynamoDB Streams + EventBridge Pipes; aqui é polling, que roda na
 * LocalStack community.
 */
export const OUTBOX_TABLE = process.env.OUTBOX_TABLE || 'cm-outbox';
const BUS = process.env.EVENT_BUS || 'cm-bus';
const LEASE_MS = Number(process.env.OUTBOX_LEASE_MS || 10000);
// passada periódica: 1s com eventos pendentes, desacelerando até IDLE_MS quando o outbox está vazio
// (com ~20 réplicas, polling fixo de 1s era carga constante na máquina). A latência normal não depende
// disso: todo commit chama kick(). O poll só recolhe o que sobrou de réplicas mortas.
const POLL_MS = Number(process.env.OUTBOX_POLL_MS || 1000);
const IDLE_MS = Number(process.env.OUTBOX_IDLE_POLL_MS || 5000);
let pollMs = POLL_MS;

/** eventId determinístico: mesma origem + mesmo tipo + mesma posição = mesmo id. */
export function nextEventId(type, ctx = currentTrace(), service = process.env.SERVICE) {
  if (!ctx.origin) return randomUUID();
  ctx.seq[type] = (ctx.seq[type] || 0) + 1;
  return stableId('evt', service, ctx.origin, type, ctx.seq[type]);
}

/** Monta o envelope do evento (o mesmo formato de antes no `detail`). */
export function envelope(type, detail, ctx = currentTrace(), service = process.env.SERVICE) {
  const eventId = nextEventId(type, ctx, service);
  return {
    eventId,
    type,
    detail: {
      ...detail,
      eventId,
      traceId: ctx.traceId || randomUUID(),
      causationId: ctx.causationId,
      producer: service,
      occurredAt: new Date().toISOString(),
    },
  };
}

/**
 * Item de TransactWrite que grava o evento no outbox. Sem condição de "não existe": um retry
 * regrava a mesma linha (mesmo eventId) em vez de cancelar a transação de negócio.
 */
export function outboxPut(type, detail) {
  const ctx = currentTrace();
  const e = envelope(type, detail, ctx);
  const put = {
    Put: {
      TableName: OUTBOX_TABLE,
      Item: {
        pk: process.env.SERVICE,
        sk: e.eventId,
        eventType: e.type,
        detail: JSON.stringify(e.detail),
        createdAt: Date.now(),
      },
    },
  };
  // Se a transação deste evento falhar, ele nunca existiu: devolve o número de sequência. Sem isso, a
  // reemissão do mesmo resultado no mesmo handler (ex.: "cobrança já existe, reemite o resultado")
  // ganhava a sequência seguinte, outro eventId, e o consumidor não conseguia deduplicar.
  const mine = ctx?.seq?.[type];
  Object.defineProperty(put, 'release', {
    enumerable: false,
    value: () => {
      if (mine && ctx.seq[type] === mine) ctx.seq[type] = mine - 1;
    },
  });
  return put;
}

/** Evento sem escrita de negócio junto (ex.: StockLow): grava só no outbox. */
export async function publish(type, detail) {
  const put = outboxPut(type, detail);
  await ddb.send(new PutCommand(put.Put));
  kick();
  return put.Put.Item.sk;
}

// ---------------------------------------------------------------- relay

/** Acesso ao DynamoDB/EventBridge do relay (injetável nos testes). */
export const awsRelayStore = {
  pending: async (service, limit = 25) =>
    (
      await ddb.send(
        new QueryCommand({
          TableName: OUTBOX_TABLE,
          KeyConditionExpression: 'pk = :p',
          ExpressionAttributeValues: { ':p': service },
          Limit: limit,
        }),
      )
    ).Items || [],
  // lease: só uma réplica publica cada linha por vez; se ela morrer, o lease expira e outra assume
  lease: async (item, now) => {
    try {
      await ddb.send(
        new UpdateCommand({
          TableName: OUTBOX_TABLE,
          Key: { pk: item.pk, sk: item.sk },
          UpdateExpression: 'SET leaseUntil = :until',
          ConditionExpression:
            'attribute_exists(sk) AND (attribute_not_exists(leaseUntil) OR leaseUntil < :now)',
          ExpressionAttributeValues: { ':until': now + LEASE_MS, ':now': now },
        }),
      );
      return true;
    } catch (err) {
      if (err.name === 'ConditionalCheckFailedException') return false;
      throw err;
    }
  },
  send: async (item) => {
    const r = await eventBridge.send(
      new PutEventsCommand({
        Entries: [
          {
            EventBusName: BUS,
            Source: `cm.${item.pk}`,
            DetailType: item.eventType,
            Detail: item.detail,
          },
        ],
      }),
    );
    if (r.FailedEntryCount) throw new Error(`PutEvents falhou: ${r.Entries?.[0]?.ErrorMessage}`);
  },
  remove: (item) =>
    ddb.send(new DeleteCommand({ TableName: OUTBOX_TABLE, Key: { pk: item.pk, sk: item.sk } })),
};

/**
 * Uma passada do relay: publica o que estiver pendente (até 25 por passada, os mais antigos da página
 * primeiro). Não há ordem global garantida entre eventos, como no próprio EventBridge/SQS: os
 * consumidores toleram fora de ordem (status monotônico, retry quando falta a projeção).
 * Retorna quantos eventos publicou.
 */
export async function flushOnce(service, store = awsRelayStore, { now = Date.now, crash = crashPoint } = {}) {
  const items = (await store.pending(service)).sort((a, b) => a.createdAt - b.createdAt);
  let sent = 0;
  for (const item of items) {
    if (!(await store.lease(item, now()))) continue; // outra réplica está publicando
    await crash(item); // laboratório de caos: morrer DEPOIS do commit e ANTES de publicar
    await store.send(item);
    await store.remove(item);
    sent++;
    metrics.inc('events_published');
    log.info('event.published', { type: item.eventType, eventId: item.sk, lagMs: now() - item.createdAt });
  }
  return sent;
}

async function crashPoint(item) {
  if (await injectFault('relay')) {
    log.error('chaos.crash', { reason: 'réplica morta entre o commit e o publish', eventId: item.sk });
    process.exit(137);
  }
}

let running = false;
let again = false;
let started = false;

/** Dispara uma passada já (depois de um commit), sem esperar o próximo poll. */
export function kick() {
  if (!started) return;
  if (running) {
    again = true;
    return;
  }
  running = true;
  flushOnce(process.env.SERVICE)
    .then((sent) => {
      pollMs = sent > 0 ? POLL_MS : Math.min(IDLE_MS, pollMs * 2);
    })
    .catch((err) => log.warn('outbox.flush.failed', { err: err.message }))
    .finally(() => {
      running = false;
      if (again) {
        again = false;
        kick();
      }
    });
}

/** Liga o relay deste processo: passadas periódicas (pegam o que sobrou de réplicas mortas). */
export function startRelay() {
  if (started || process.env.NODE_ENV === 'test' || !process.env.SERVICE) return;
  started = true;
  const tick = () => {
    kick();
    setTimeout(tick, pollMs).unref();
  };
  tick();
}
