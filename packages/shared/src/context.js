import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';

/**
 * Contexto de rastreamento distribuído: traceId atravessa HTTP -> eventos -> outros serviços.
 * `origin` é a chave de idempotência do que está sendo processado (o eventId recebido ou a
 * Idempotency-Key do POST). Os eventos emitidos derivam o eventId dela, então um retry emite os
 * mesmos ids. Um contexto aninhado herda a origem e o contador de eventos do contexto de fora.
 */
const als = new AsyncLocalStorage();
export const runWithTrace = (ctx, fn) => {
  const parent = als.getStore();
  return als.run(
    {
      traceId: ctx.traceId || randomUUID(),
      causationId: ctx.causationId,
      origin: ctx.origin ?? parent?.origin,
      seq: ctx.origin ? {} : (parent?.seq ?? {}),
    },
    fn,
  );
};
export const currentTrace = () => als.getStore() || {};
