import {
  serve,
  repo,
  consume,
  filterBy,
  notFound,
  stableId,
  outboxPut,
  publish,
  transact,
  log,
  requireFields,
  PermanentError,
} from '@cm/shared';

const TABLE = 'cm-pagamento';
const db = repo(TABLE);
const ac = new AbortController();
const cancelKey = (orderId) => `cancel#order#${orderId}`;
const resultEvent = (p) => [
  p.status === 'APPROVED' ? 'PaymentApproved' : 'PaymentDeclined',
  { paymentId: p.pk, context: p.context, referenceId: p.referenceId, amount: p.amount },
];

// Gateway FAKE: valores terminados em ,13 são recusados (para demonstrar o caminho de falha / compensação)
async function charge(context, referenceId, customerId, amount) {
  if (!(Number(amount) > 0)) throw new PermanentError(`valor inválido: ${amount}`);
  const approved = Math.round(amount * 100) % 100 !== 13;
  // uma cobrança por referência: retry do evento não gera segundo pagamento
  const payment = {
    pk: stableId('pay', context, referenceId),
    type: 'Payment',
    context,
    referenceId,
    customerId,
    amount,
    method: 'PIX-FAKE',
    status: approved ? 'APPROVED' : 'DECLINED',
    at: new Date().toISOString(),
  };
  // Numa transação só: (1) o pedido não foi cancelado pelo prazo da saga, (2) a cobrança ainda não
  // existe, (3) o evento do resultado vai para o outbox. O cancelamento grava a marca (1) em outra
  // transação, então nunca existe cobrança depois de um cancelamento.
  try {
    await transact(
      [
        ...(context === 'order'
          ? [
              {
                ConditionCheck: {
                  TableName: TABLE,
                  Key: { pk: cancelKey(referenceId) },
                  ConditionExpression: 'attribute_not_exists(pk)',
                },
              },
            ]
          : []),
        { Put: { TableName: TABLE, Item: payment, ConditionExpression: 'attribute_not_exists(pk)' } },
      ],
      [outboxPut(...resultEvent(payment))],
    );
  } catch (err) {
    if (err.name !== 'TransactionCanceledException') throw err;
    const reasons = (err.CancellationReasons || []).map((r) => r.Code);
    const [cancelled, exists] = context === 'order' ? reasons : [null, reasons[0]];
    if (cancelled === 'ConditionalCheckFailed') return log.warn('payment.skipped.cancelled', { referenceId });
    if (exists !== 'ConditionalCheckFailed') throw err;
    // cobrança já existe: o evento já saiu junto com ela. Se o reconciliador da saga pediu de novo
    // (o resultado se perdeu no caminho, ex.: DLQ), reemite o mesmo resultado, sem cobrar outra vez.
    await publish(...resultEvent(await db.get(payment.pk)));
  }
}

/** Prazo da saga estourou: marca o pedido como cancelado e estorna se já tiver sido cobrado. */
async function cancelOrder(e) {
  requireFields(e, 'orderId');
  const pk = stableId('pay', 'order', e.orderId);
  const paid = await db.get(pk);
  const marker = {
    Put: { TableName: TABLE, Item: { pk: cancelKey(e.orderId), type: 'Cancellation', reason: e.reason } },
  };
  if (paid?.status !== 'APPROVED') {
    // Ainda não cobrado: grava a marca SÓ se continuar sem cobrança aprovada. Sem essa condição, uma
    // cobrança aprovada entre a leitura acima e esta escrita passaria sem estorno.
    try {
      return await transact([
        marker,
        {
          ConditionCheck: {
            TableName: TABLE,
            Key: { pk },
            ConditionExpression: 'attribute_not_exists(pk) OR #s <> :approved',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: { ':approved': 'APPROVED' },
          },
        },
      ]);
    } catch (err) {
      if (err.name !== 'TransactionCanceledException') throw err;
      // a cobrança foi aprovada no meio: o retry do evento cai no caminho do estorno
      throw new Error(`pedido ${e.orderId} cobrado durante o cancelamento - retry para estornar`);
    }
  }
  try {
    await transact(
      [
        marker,
        {
          Update: {
            TableName: TABLE,
            Key: { pk },
            UpdateExpression: 'SET #s = :r, refundedAt = :at, refundReason = :why',
            ConditionExpression: '#s = :approved',
            ExpressionAttributeNames: { '#s': 'status' },
            ExpressionAttributeValues: {
              ':r': 'REFUNDED',
              ':approved': 'APPROVED',
              ':at': new Date().toISOString(),
              ':why': e.reason,
            },
          },
        },
      ],
      [
        outboxPut('PaymentRefunded', {
          paymentId: pk,
          context: 'order',
          referenceId: e.orderId,
          amount: paid.amount,
        }),
      ],
    );
    log.info('payment.refunded', { orderId: e.orderId, amount: paid.amount });
  } catch (err) {
    // já estornado (evento repetido): a condição "ainda APPROVED" falhou. Outro motivo (conflito de
    // transação, por exemplo) é transitório e volta para a fila.
    if (
      err.name !== 'TransactionCanceledException' ||
      err.CancellationReasons?.[1]?.Code !== 'ConditionalCheckFailed'
    )
      throw err;
  }
}

serve(
  {
    'GET /payments': async ({ query }) => filterBy(await db.list('Payment'), query),
    'GET /payments/:id': async ({ params }) => notFound(await db.get(params.id)),
  },
  { onShutdown: () => ac.abort() },
);

consume(
  'cm-pagamento-q',
  {
    AppointmentRequested: (e) => charge('appointment', e.appointmentId, e.customerId, e.amount),
    OrderCreated: (e) => charge('order', e.orderId, e.customerId, e.amount),
    OrderCancelled: cancelOrder,
  },
  { signal: ac.signal },
);
