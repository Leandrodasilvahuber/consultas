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
} from '@cm/shared';

const TABLE = 'cm-entrega';
const db = repo(TABLE);
const ac = new AbortController();
const DELIVERY_MS = Number(process.env.FAKE_DELIVERY_MS || 5000);

async function dispatch(s) {
  if (s.status !== 'READY_TO_SHIP') throw new HttpError(409, `status atual ${s.status}`);
  const trackingCode = `FK${randomUUID().slice(0, 8).toUpperCase()}BR`;
  const out = await db.patch(
    s.pk,
    { status: 'DISPATCHED', trackingCode, dispatchedAt: new Date().toISOString() },
    { events: [outboxPut('ShipmentDispatched', { orderId: s.pk, trackingCode })] },
  );
  // transportadora fake confirma a entrega depois de um tempo
  setTimeout(
    () =>
      fetch(`http://localhost:${process.env.PORT || 3000}/shipments/${s.pk}/delivered`, {
        method: 'POST',
        headers: { 'idempotency-key': `delivered-${s.pk}` },
      }).catch(() => {}),
    DELIVERY_MS,
  ).unref();
  return out;
}

async function deliver(s) {
  if (s.status === 'DELIVERED') return s;
  const out = await db.patch(
    s.pk,
    { status: 'DELIVERED', deliveredAt: new Date().toISOString() },
    { events: [outboxPut('ShipmentDelivered', { orderId: s.pk, trackingCode: s.trackingCode })] },
  );
  return out;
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
