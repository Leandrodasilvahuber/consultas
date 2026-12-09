import {
  serve,
  repo,
  consume,
  HttpError,
  filterBy,
  notFound,
  validatePrescribedItems,
  outboxPut,
  transact,
  firstConditionFailed,
} from '@cm/shared';

const db = repo('cm-consulta');
const ac = new AbortController();

serve(
  {
    // área do médico: ?status=SCHEDULED | área do paciente: ?customerId=
    'GET /consultations': async ({ query }) => filterBy(await db.list('Consultation'), query),
    'GET /consultations/:id': async ({ params }) => notFound(await db.get(params.id)),
    // médico finaliza a consulta e prescreve produtos
    'POST /consultations/:id/complete': async ({ params, body }) => {
      const c = await db.get(params.id);
      if (!c) throw new HttpError(404, 'not found');
      if (c.status === 'COMPLETED') throw new HttpError(409, 'consulta já finalizada');
      const errors = validatePrescribedItems(body.items);
      if (errors.length) throw new HttpError(422, errors.join('; '));
      // condição atômica: duas finalizações simultâneas não geram duas receitas.
      // O ConsultationCompleted vai para o outbox na mesma transação: sem o evento a receita não
      // sairia, e antes era preciso desfazer o status se a publicação falhasse.
      try {
        await transact(
          [
            {
              Update: {
                TableName: 'cm-consulta',
                Key: { pk: c.pk },
                UpdateExpression: 'SET #s = :done, #n = :n, #at = :at',
                ConditionExpression: '#s = :scheduled',
                ExpressionAttributeNames: { '#s': 'status', '#n': 'notes', '#at': 'completedAt' },
                ExpressionAttributeValues: {
                  ':done': 'COMPLETED',
                  ':scheduled': 'SCHEDULED',
                  ':n': body.notes || '',
                  ':at': new Date().toISOString(),
                },
              },
            },
          ],
          [
            outboxPut('ConsultationCompleted', {
              consultationId: c.pk,
              customerId: c.customerId,
              doctor: c.doctor,
              items: body.items.map(({ sku, maxQty }) => ({ sku, maxQty })),
              notes: body.notes || '',
            }),
          ],
        );
      } catch (err) {
        if (firstConditionFailed(err)) throw new HttpError(409, 'consulta já finalizada');
        throw err;
      }
      return { id: c.pk, status: 'COMPLETED' };
    },
  },
  { onShutdown: () => ac.abort() },
);

consume(
  'cm-consulta-q',
  {
    AppointmentConfirmed: async (e) => {
      // id da consulta = id do agendamento (simplifica o rastreio no demo)
      await db.put({
        pk: e.appointmentId,
        type: 'Consultation',
        customerId: e.customerId,
        customerName: e.customerName,
        doctor: e.doctor,
        slot: e.slot,
        roomUrl: `https://meet.fake.local/sala/${e.appointmentId}`,
        status: 'SCHEDULED',
      });
    },
  },
  { signal: ac.signal },
);
