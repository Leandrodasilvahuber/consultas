/**
 * Prazo da saga (reconciliação).
 *
 * Os eventos da saga têm retry com backoff e DLQ, mas um evento pode esgotar as tentativas e o pedido
 * ficar parado num estado intermediário. O reconciliador procura pedidos parados além do prazo e:
 *   1. reemite o último comando da saga (OrderCreated ou OrderPaid) até SAGA_MAX_REDRIVES vezes.
 *      Os consumidores são idempotentes: quem já tinha feito a sua parte só reemite o resultado;
 *   2. se ainda assim não andar:
 *      - antes do pagamento (AWAITING_STOCK / AWAITING_PAYMENT): compensa direto. Ainda não existe
 *        OrderPaid, então nenhuma NF pode sair: CANCELLED + OrderCancelled (estoque, cota, estorno);
 *      - pago (PAID): a NF é o ponto sem volta da saga (pivot). O pedido NÃO cancela sozinho: pede ao
 *        serviço de NF (OrderCancellationRequested), que decide numa transação. Sem NF, ele bloqueia a
 *        emissão e responde InvoiceBlocked, e só então a saga compensa. Com NF já emitida, ele reemite
 *        InvoiceIssued e o pedido segue em frente. Nunca existe pedido cancelado com NF ou despachado.
 *        Enquanto o serviço de NF não responde, o pedido continua PAID, visível no painel e no Zabbix,
 *        e o pedido de cancelamento é reenviado a cada prazo.
 *
 * INVOICED (esperando o expedidor) e SHIPPED (transportadora) já passaram do pivot: dependem de pessoas
 * e parceiros e não entram no prazo automático.
 */
export const config = () => ({
  timeoutMs: Number(process.env.SAGA_STEP_TIMEOUT_S || 150) * 1000,
  maxRedrives: Number(process.env.SAGA_MAX_REDRIVES || 1),
});

// o comando que faz cada estado andar, montado a partir do pedido
const REDRIVE = {
  AWAITING_PAYMENT: (o) => ['OrderCreated', { orderId: o.pk, customerId: o.customerId, amount: o.total }],
  PAID: (o) => [
    'OrderPaid',
    { orderId: o.pk, customerId: o.customerId, lines: o.lines, total: o.total, address: o.address },
  ],
};
export const WATCHED = ['AWAITING_STOCK', 'AWAITING_PAYMENT', 'PAID'];

export const ageMs = (o, now) => now - Date.parse(o.updatedAt || o.createdAt || 0);

/**
 * Pedido com a saga em apuros: parado além do prazo, ou já reenviado pelo reconciliador e ainda sem
 * terminar. O reenvio zera o relógio do pedido, então só o prazo não bastaria: o pedido sairia da
 * lista segundos depois de entrar, sem dar tempo de um monitor (Zabbix a cada 30s) enxergar.
 */
export const isStuck = (o, now = Date.now(), { timeoutMs } = config()) =>
  WATCHED.includes(o.status) && (ageMs(o, now) >= timeoutMs || (o.reconcileAttempts || 0) > 0);

/**
 * Decide o que fazer com um pedido (função pura, testada à parte).
 * Retorna null ou { action: 'redrive' | 'request-cancel' | 'cancel', event?, reason? }.
 */
export function decide(o, now = Date.now(), { timeoutMs, maxRedrives } = config()) {
  if (!WATCHED.includes(o.status) || ageMs(o, now) < timeoutMs) return null;
  const attempts = o.reconcileAttempts || 0;
  if (REDRIVE[o.status] && attempts < maxRedrives) return { action: 'redrive', event: REDRIVE[o.status](o) };
  const reason =
    `prazo da saga: ${o.status} por mais de ${Math.round(timeoutMs / 1000)}s` +
    (attempts ? ` (${attempts} reenvio${attempts > 1 ? 's' : ''} sem resposta)` : '');
  if (o.status === 'PAID')
    return {
      action: 'request-cancel',
      reason,
      event: ['OrderCancellationRequested', { orderId: o.pk, reason }],
    };
  return { action: 'cancel', reason };
}
