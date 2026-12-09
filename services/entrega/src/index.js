import { randomUUID } from 'node:crypto';
import { UpdateCommand } from '@aws-sdk/lib-dynamodb';
import {
  serve,
  repo,
  consume,
  HttpError,
  filterBy,
  notFound,
  runWithTrace,
  outboxPut,
  transact,
  ddb,
  log,
  firstConditionFailed,
} from '@cm/shared';

const TABLE = 'cm-entrega';
const db = repo(TABLE);
const ac = new AbortController();
const DELIVERY_MS = Number(process.env.FAKE_DELIVERY_MS || 5000);

/**
 * Comandos do expedidor e da transportadora: avançam o envio de um status para o próximo numa
 * transação condicionada ao status lido (dois cliques ou duas réplicas ao mesmo tempo: só um grava e
 * só um evento sai). Repetir um comando que já foi aplicado devolve o envio como está, sem erro: o
 * resultado que o usuário queria já aconteceu.
 */
async function advance(s, from, to, fields, event) {
  const next = { ...s, ...fields, status: to };
  try {
    await transact(
      [
        {
          Update: {
            TableName: TABLE,
            Key: { pk: s.pk },
            UpdateExpression: `SET #s = :to, ${Object.keys(fields)
              .map((k, i) => `#f${i} = :f${i}`)
              .join(', ')}`,
            ConditionExpression: '#s = :from',
            ExpressionAttributeNames: {
              '#s': 'status',
              ...Object.fromEntries(Object.keys(fields).map((k, i) => [`#f${i}`, k])),
            },
            ExpressionAttributeValues: {
              ':from': from,
              ':to': to,
              ...Object.fromEntries(Object.values(fields).map((v, i) => [`:f${i}`, v])),
            },
          },
        },
      ],
      [outboxPut(...event(next))],
    );
    return { applied: true, shipment: next };
  } catch (err) {
    if (!firstConditionFailed(err)) throw err;
    return { applied: false, shipment: await db.get(s.pk) };
  }
}

const AFTER_DISPATCH = ['DISPATCHED', 'DELIVERED'];

async function dispatch(s) {
  const r =
    s.status === 'READY_TO_SHIP'
      ? await advance(
          s,
          'READY_TO_SHIP',
          'DISPATCHED',
          {
            trackingCode: `FK${randomUUID().slice(0, 8).toUpperCase()}BR`,
            dispatchedAt: new Date().toISOString(),
          },
          (n) => ['ShipmentDispatched', { orderId: n.pk, trackingCode: n.trackingCode }],
        )
      : { applied: false, shipment: s };
  // já despachado (clique repetido, outra aba): devolve o envio como está
  if (!r.applied && !AFTER_DISPATCH.includes(r.shipment.status))
    throw new HttpError(409, `envio ${r.shipment.status}: não pode ser despachado`);
  if (r.applied)
    // transportadora fake confirma a entrega depois de um tempo
    setTimeout(
      () =>
        fetch(`http://localhost:${process.env.PORT || 3000}/shipments/${s.pk}/delivered`, {
          method: 'POST',
          headers: { 'idempotency-key': `delivered-${s.pk}` },
        }).catch(() => {}),
      DELIVERY_MS,
    ).unref();
  return r.shipment;
}

async function deliver(s) {
  const r =
    s.status === 'DISPATCHED'
      ? await advance(s, 'DISPATCHED', 'DELIVERED', { deliveredAt: new Date().toISOString() }, (n) => [
          'ShipmentDelivered',
          { orderId: n.pk, trackingCode: n.trackingCode },
        ])
      : { applied: false, shipment: s };
  if (!r.applied && r.shipment.status !== 'DELIVERED')
    throw new HttpError(409, `envio ${r.shipment.status}: não pode ser entregue`);
  return r.shipment;
}

// as ações do expedidor continuam o trace da compra (traceId gravado no envio)
const withShipment =
  (fn) =>
  async ({ params }) => {
    const s = await db.get(params.orderId);
    if (!s) throw new HttpError(404, 'not found');
    return runWithTrace({ traceId: s.traceId }, () => fn(s));
  };

serve(
  {
    // área do expedidor: ?status=READY_TO_SHIP
    'GET /shipments': async ({ query }) => filterBy(await db.list('Shipment'), query),
    'GET /shipments/:orderId': async ({ params }) => notFound(await db.get(params.orderId)),
    'POST /shipments/:orderId/dispatch': withShipment(dispatch),
    'POST /shipments/:orderId/delivered': withShipment(deliver), // webhook da transportadora (fake)
  },
  { onShutdown: () => ac.abort() },
);

consume(
  'cm-entrega-q',
  {
    InvoiceIssued: async (e) => {
      if (e.synthetic) return;
      // cria só se não existir (o reconciliador da saga pode reemitir o InvoiceIssued: sobrescrever
      // voltaria um envio já despachado para READY_TO_SHIP) e só se o pedido não foi cancelado
      try {
        await transact([
          {
            ConditionCheck: {
              TableName: TABLE,
              Key: { pk: `cancel#${e.orderId}` },
              ConditionExpression: 'attribute_not_exists(pk)',
            },
          },
          {
            Put: {
              TableName: TABLE,
              Item: {
                pk: e.orderId,
                type: 'Shipment',
                orderId: e.orderId,
                address: e.address,
                lines: e.lines,
                invoiceNumber: e.number,
                traceId: e.traceId,
                carrier: 'Transportadora Fake',
                status: 'READY_TO_SHIP',
                createdAt: new Date().toISOString(),
              },
              ConditionExpression: 'attribute_not_exists(pk)',
            },
          },
        ]);
      } catch (err) {
        if (err.name !== 'TransactionCanceledException') throw err;
        const [cancelled, exists] = (err.CancellationReasons || []).map((r) => r.Code);
        if (cancelled !== 'ConditionalCheckFailed' && exists !== 'ConditionalCheckFailed') throw err;
      }
    },
    // Proteção extra: com a NF como pivot da saga, um pedido só é cancelado se a NF não saiu, e sem NF não
    // existe envio. Se mesmo assim houver envio ainda não despachado, ele é bloqueado.
    OrderCancelled: async (e) => {
      await db.put({ pk: `cancel#${e.orderId}`, type: 'Cancellation', orderId: e.orderId, reason: e.reason });
      try {
        await ddb.send(
          new UpdateCommand({
            TableName: TABLE,
            Key: { pk: e.orderId },
            UpdateExpression: 'SET #s = :c, cancelReason = :why',
            ConditionExpression: '#s = :ready',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':c': 'CANCELLED', ':ready': 'READY_TO_SHIP', ':why': e.reason },
          }),
        );
        log.warn('shipment.cancelled', { orderId: e.orderId, reason: e.reason });
      } catch (err) {
        if (err.name !== 'ConditionalCheckFailedException') throw err;
        // sem envio (normal: a NF não saiu) ou já despachado
        const s = await db.get(e.orderId);
        if (s && s.status !== 'CANCELLED')
          log.error('shipment.cancel.too_late', { orderId: e.orderId, status: s.status });
      }
    },
  },
  { signal: ac.signal },
);
