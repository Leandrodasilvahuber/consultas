import { serve, repo, consume, HttpError, filterBy, notFound, outboxPut, stableId } from '@cm/shared';

const db = repo('cm-agendamento');
const PRICE = 150;
const ac = new AbortController();

serve(
  {
    'POST /appointments': async ({ body }) => {
      if (!body.customerId || !body.slot) throw new HttpError(422, 'customerId e slot obrigatórios');
      const at = new Date(body.slot);
      if (Number.isNaN(at.getTime())) throw new HttpError(422, 'slot inválido');
      // Chave natural: uma consulta por cliente e horário. Agendar de novo o mesmo horário (duplo clique,
      // outra aba, retry com outra Idempotency-Key) devolve a mesma consulta, sem cobrar outra vez.
      // Agendamento e AppointmentRequested numa transação só.
      const pk = stableId('appt', body.customerId, at.toISOString());
      const appt = await db.create(
        {
          pk,
          type: 'Appointment',
          customerId: body.customerId,
          customerName: body.customerName,
          slot: body.slot,
          doctor: body.doctor || 'Dra. Fake',
          price: PRICE,
          status: 'AWAITING_PAYMENT',
          createdAt: new Date().toISOString(),
        },
        {
          events: [
            outboxPut('AppointmentRequested', {
              appointmentId: pk,
              customerId: body.customerId,
              amount: PRICE,
            }),
          ],
        },
      );
      return { id: appt.pk, ...appt };
    },
    'GET /appointments': async ({ query }) => filterBy(await db.list('Appointment'), query),
    'GET /appointments/:id': async ({ params }) => notFound(await db.get(params.id)),
  },
  { onShutdown: () => ac.abort() },
);

consume(
  'cm-agendamento-q',
  {
    PaymentApproved: async (e) => {
      if (e.context !== 'appointment') return;
      const appt = await db.get(e.referenceId);
      if (!appt) throw new Error(`agendamento ${e.referenceId} ainda não existe - retry`);
      if (appt.status === 'CONFIRMED') return; // evento repetido: o AppointmentConfirmed já saiu
      await db.patch(
        appt.pk,
        { status: 'CONFIRMED', paymentId: e.paymentId },
        {
          events: [
            outboxPut('AppointmentConfirmed', {
              appointmentId: appt.pk,
              customerId: appt.customerId,
              customerName: appt.customerName,
              slot: appt.slot,
              doctor: appt.doctor,
            }),
          ],
        },
      );
    },
    PaymentDeclined: async (e) => {
      if (e.context === 'appointment') await db.patch(e.referenceId, { status: 'PAYMENT_DECLINED' });
    },
  },
  { signal: ac.signal },
);
