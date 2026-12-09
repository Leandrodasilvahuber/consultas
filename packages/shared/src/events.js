import {
  ReceiveMessageCommand,
  DeleteMessageCommand,
  ChangeMessageVisibilityCommand,
  SendMessageCommand,
} from '@aws-sdk/client-sqs';
import { sqs, queueUrl } from './aws.js';
import { processOnce } from './idempotency.js';
import { runWithTrace } from './context.js';
import { injectFault } from './chaos.js';
import { log } from './logger.js';
import { metrics } from './metrics.js';

/**
 * Erro que não adianta tentar de novo (mensagem inválida, regra de negócio violada): a mensagem vai
 * direto para a DLQ, sem gastar as 15 tentativas. Qualquer outro erro é tratado como transitório.
 */
export class PermanentError extends Error {}

/** Evento sem os campos obrigatórios nunca vai dar certo: erro permanente (DLQ na hora). */
export function requireFields(detail, ...fields) {
  const missing = fields.filter((f) => detail[f] === undefined || detail[f] === null || detail[f] === '');
  if (missing.length) throw new PermanentError(`evento sem ${missing.join(', ')}`);
}

/**
 * Backoff exponencial da reentrega: 1s, 2s, 4s, 8s e depois 10s, com jitter.
 * Sem isso, toda falha esperava o visibility timeout inteiro (10s): uma falha transitória num passo
 * da saga atrasava a compra inteira em 10s por tentativa. O teto de 10s limita a cauda (com um teto
 * maior, 6 falhas seguidas já somavam mais de 1 min) e, com maxReceiveCount=15 na fila, as
 * tentativas cobrem ~2 min antes da DLQ: falha curta se recupera rápido e falha longa ainda passa.
 */
const backoffBase = (receiveCount, max) => Math.min(2 ** Math.max(Number(receiveCount) - 1 || 0, 0), max);

/**
 * Jitter ("equal jitter": metade fixa + metade aleatória): depois de uma queda da AWS, as réplicas
 * não tentam todas no mesmo segundo. O SQS só aceita segundos inteiros, e o mínimo é 1s.
 */
export const retryDelaySeconds = (receiveCount, { max = 10, random = Math.random } = {}) => {
  const base = backoffBase(receiveCount, max);
  return Math.max(1, Math.round(base / 2 + random() * (base / 2)));
};

/** Manda a mensagem direto para a DLQ da fila (com o motivo) e tira da fila original. */
async function deadLetter(url, msg, reason) {
  await sqs.send(
    new SendMessageCommand({
      QueueUrl: `${url}-dlq`,
      MessageBody: msg.Body,
      MessageAttributes: { error: { DataType: 'String', StringValue: String(reason).slice(0, 500) } },
    }),
  );
  await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: msg.ReceiptHandle }));
  metrics.inc('events_dead_lettered');
}

const CONCURRENCY = Math.min(10, Math.max(1, Number(process.env.CONSUMER_CONCURRENCY) || 10)); // SQS: até 10

// publicar = gravar no outbox (o relay leva ao EventBridge). Ver outbox.js.
export { publish } from './outbox.js';

/**
 * Consumidor SQS (competing consumers: N réplicas leem a mesma fila).
 * - dedupe por eventId (idempotência do consumidor)
 * - erro transitório: NÃO apaga a msg -> volta com backoff exponencial -> DLQ após 15 tentativas
 * - erro permanente (PermanentError ou mensagem inválida): DLQ na hora
 */
export function consume(queueName, handlers, { signal } = {}) {
  const url = queueUrl(queueName);
  const loop = async () => {
    while (!signal?.aborted) {
      let res;
      try {
        res = await sqs.send(
          new ReceiveMessageCommand({
            QueueUrl: url,
            MaxNumberOfMessages: CONCURRENCY,
            WaitTimeSeconds: 10,
            AttributeNames: ['ApproximateReceiveCount'],
          }),
        );
      } catch (err) {
        log.warn('sqs.receive.failed', { err: err.message });
        await new Promise((r) => setTimeout(r, 2000));
        continue;
      }
      // o lote (até CONSUMER_CONCURRENCY mensagens) é processado em paralelo: cada mensagem é idempotente
      // e as escritas são condicionais, então a ordem entre elas não importa (a fila SQS já não garante
      // ordem). Em série, um serviço lento (NF: 1,5s por nota) ou a auditoria ficavam para trás.
      await Promise.all((res.Messages || []).map((msg) => handleMessage(url, msg, handlers)));
    }
  };
  loop();
}

async function handleMessage(url, msg, handlers) {
  let evt;
  try {
    evt = JSON.parse(msg.Body);
    if (!evt.detail?.eventId) throw new Error('envelope inválido');
  } catch (err) {
    // mensagem envenenada: tentar de novo não muda nada, vai direto para a DLQ
    metrics.inc('events_failed');
    log.error('event.poison', { err: err.message, receiveCount: msg.Attributes?.ApproximateReceiveCount });
    return deadLetter(url, msg, `mensagem inválida: ${err.message}`).catch((e) =>
      log.warn('event.deadletter.failed', { err: e.message }),
    );
  }
  const type = evt['detail-type'];
  const detail = evt.detail;
  // origin = eventId recebido: os eventos emitidos por este handler têm ids derivados dele
  const ctx = { traceId: detail.traceId, causationId: detail.eventId, origin: detail.eventId };
  await runWithTrace(ctx, async () => {
    const handler = handlers[type] || handlers['*'];
    const key = `event#${process.env.SERVICE}#${detail.eventId}`;
    const started = Date.now();
    try {
      if (handler) {
        const ok = await processOnce(key, async () => {
          await injectFault('consumer');
          await handler(detail, type);
        });
        // outra réplica processando agora: não apaga, a mensagem volta após o visibility timeout
        if (!ok) return log.warn('event.busy', { type, eventId: detail.eventId });
        log.info('event.handled', { type, eventId: detail.eventId, ms: Date.now() - started });
      }
      await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: msg.ReceiptHandle }));
      metrics.inc('events_consumed');
    } catch (err) {
      metrics.inc('events_failed');
      const receiveCount = msg.Attributes?.ApproximateReceiveCount;
      if (err instanceof PermanentError) {
        log.error('event.permanent', { type, eventId: detail.eventId, err: err.message, receiveCount });
        return deadLetter(url, msg, err.message).catch((e) =>
          log.warn('event.deadletter.failed', { err: e.message }),
        );
      }
      const retryIn = retryDelaySeconds(receiveCount);
      log.error('event.failed', { type, eventId: detail.eventId, err: err.message, receiveCount, retryIn });
      // a mensagem volta para a fila em retryIn segundos (a DLQ continua após 15 recebimentos)
      await sqs
        .send(
          new ChangeMessageVisibilityCommand({
            QueueUrl: url,
            ReceiptHandle: msg.ReceiptHandle,
            VisibilityTimeout: retryIn,
          }),
        )
        .catch(() => {}); // se falhar, vale o visibility timeout padrão da fila
    }
  });
}
