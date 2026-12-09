import { randomInt } from 'node:crypto';
import { consume, repo, log, serve, filterBy, outboxPut, publish, transact, requireFields } from '@cm/shared';

/**
 * Emissão de NF: o ponto sem volta (pivot) da saga da compra.
 *
 * Antes da NF a saga ainda pode compensar; depois dela, só segue em frente. Por isso quem decide se um
 * pedido pago pode ser cancelado é este serviço, numa transação: ou a NF existe (e o pedido segue), ou
 * a emissão fica bloqueada para sempre (marca block#) e só então a saga compensa. Nunca os dois.
 */
const TABLE = 'cm-nf';
const db = repo(TABLE);
const ac = new AbortController();
const fakeAccessKey = () => Array.from({ length: 44 }, () => randomInt(10)).join('');
const blockKey = (orderId) => `block#${orderId}`;
const issued = (nf) => [
  'InvoiceIssued',
  {
    orderId: nf.orderId,
    number: nf.number,
    accessKey: nf.accessKey,
    address: nf.address,
    lines: nf.lines,
    synthetic: !!nf.synthetic,
  },
];
const noInvoice = (orderId) => ({
  ConditionCheck: { TableName: TABLE, Key: { pk: orderId }, ConditionExpression: 'attribute_not_exists(pk)' },
});
// SEFAZ FAKE: endereço com "REJEITA-NF" é rejeitado (demonstra a compensação por falha de negócio,
// como o valor terminado em ,13 no pagamento)
const sefazRejects = (e) => /REJEITA-NF/i.test(e.address || '');

/**
 * Bloqueia a emissão (se ainda não houver NF) e responde com o evento dado (InvoiceBlocked ou
 * InvoiceRejected), na mesma transação. O bloqueio é gravado uma vez só e guarda a resposta original:
 * um pedido repetido reafirma a mesma resposta, com o mesmo motivo.
 * Se a NF já existir, a saga não pode mais compensar: reemite InvoiceIssued e o pedido segue.
 */
async function blockOrForward(orderId, reason, answer) {
  try {
    await transact(
      [
        noInvoice(orderId),
        {
          Put: {
            TableName: TABLE,
            Item: { pk: blockKey(orderId), type: 'InvoiceBlock', orderId, reason, answer },
            ConditionExpression: 'attribute_not_exists(pk)',
          },
        },
      ],
      [outboxPut(answer, { orderId, reason })],
    );
    log.warn('nf.blocked', { orderId, reason, answer });
  } catch (err) {
    if (err.name !== 'TransactionCanceledException') throw err;
    const nf = await db.get(orderId);
    if (nf) {
      log.warn('nf.block.too_late', { orderId, reason, number: nf.number });
      return publish(...issued(nf));
    }
    const block = await db.get(blockKey(orderId));
    if (block) return reaffirm(block);
    throw err; // conflito de transação: transitório, volta para a fila
  }
}
const reaffirm = (b) => publish(b.answer || 'InvoiceBlocked', { orderId: b.orderId, reason: b.reason });

// worker de fila; HTTP apenas para health/metrics (Zabbix / ASG health check) e consulta
serve(
  { 'GET /invoices': async ({ query }) => filterBy(await db.list('Invoice'), query) },
  { onShutdown: () => ac.abort() },
);

consume(
  'cm-nf-q',
  {
    OrderPaid: async (e) => {
      requireFields(e, 'orderId');
      const existing = await db.get(e.orderId);
      // NF já emitida: o InvoiceIssued saiu junto com ela. Só chega aqui de novo se o reconciliador
      // da saga pediu (o evento se perdeu no caminho): reemite o mesmo, sem emitir outra NF.
      if (existing) return publish(...issued(existing));
      // emissão bloqueada antes (cancelamento pelo prazo ou rejeição): reafirma a resposta
      const block = await db.get(blockKey(e.orderId));
      if (block) return reaffirm(block);
      await new Promise((r) => setTimeout(r, Number(process.env.FAKE_SEFAZ_MS || 1500))); // latência da SEFAZ
      if (sefazRejects(e))
        return blockOrForward(e.orderId, 'SEFAZ rejeitou a NF (fake: endereço inválido)', 'InvoiceRejected');
      const nf = {
        pk: e.orderId,
        type: 'Invoice',
        orderId: e.orderId,
        number: String(randomInt(1e5, 1e6)),
        series: '1',
        accessKey: fakeAccessKey(),
        total: e.total,
        lines: e.lines,
        address: e.address,
        synthetic: !!e.synthetic,
        issuedAt: new Date().toISOString(),
        sefaz: 'FAKE-AUTORIZADA',
        worker: process.env.HOSTNAME,
      };
      // NF e InvoiceIssued na mesma transação, e só se a emissão não foi bloqueada
      try {
        await transact(
          [
            {
              ConditionCheck: {
                TableName: TABLE,
                Key: { pk: blockKey(e.orderId) },
                ConditionExpression: 'attribute_not_exists(pk)',
              },
            },
            { Put: { TableName: TABLE, Item: nf, ConditionExpression: 'attribute_not_exists(pk)' } },
          ],
          [outboxPut(...issued(nf))],
        );
      } catch (err) {
        if (err.name !== 'TransactionCanceledException') throw err;
        // bloqueada ou criada em paralelo: o retry cai num dos caminhos acima e reafirma a resposta
        throw new Error(`NF de ${e.orderId} bloqueada ou emitida em paralelo - retry`);
      }
      log.info('nf.issued', { orderId: e.orderId, number: nf.number, worker: process.env.HOSTNAME });
    },
    // prazo da saga estourou num pedido pago: só este serviço pode dizer se ainda dá para cancelar
    OrderCancellationRequested: (e) => {
      requireFields(e, 'orderId');
      return blockOrForward(e.orderId, e.reason, 'InvoiceBlocked');
    },
  },
  { signal: ac.signal },
);
