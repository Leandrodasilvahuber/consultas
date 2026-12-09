import { serve, repo, consume, HttpError, filterBy, notFound, stableId, outboxPut } from '@cm/shared';

const db = repo('cm-receita');
const ac = new AbortController();
const VALIDITY_DAYS = 180;

serve(
  {
    'GET /prescriptions': async ({ query }) => filterBy(await db.list('Prescription'), query),
    'GET /prescriptions/:id': async ({ params }) => notFound(await db.get(params.id)),
    // leitura direta pelo id derivado; o scan só cobre receitas emitidas antes do id determinístico
    'GET /prescriptions/by-consultation/:id': async ({ params }) =>
      (await db.get(stableId('rx', params.id))) ||
      (await db.list('Prescription')).find((p) => p.consultationId === params.id) ||
      Promise.reject(new HttpError(404, 'ainda não emitida')),
  },
  { onShutdown: () => ac.abort() },
);

consume(
  'cm-receita-q',
  {
    ConsultationCompleted: async (e) => {
      // id derivado da consulta: reprocessar o evento regrava a mesma receita, não cria outra
      const pk = stableId('rx', e.consultationId);
      const existing = await db.get(pk);
      const p = {
        pk,
        type: 'Prescription',
        consultationId: e.consultationId,
        customerId: e.customerId,
        doctor: e.doctor,
        crm: 'CRM-FAKE-0000',
        items: e.items,
        notes: e.notes,
        issuedAt: existing?.issuedAt || new Date().toISOString(),
        expiresAt: existing?.expiresAt || new Date(Date.now() + VALIDITY_DAYS * 864e5).toISOString(),
      };
      // receita + PrescriptionIssued na mesma transação (outbox)
      await db.put(p, {
        events: [
          outboxPut('PrescriptionIssued', {
            prescriptionId: p.pk,
            customerId: p.customerId,
            items: p.items,
            expiresAt: p.expiresAt,
          }),
        ],
      });
    },
  },
  { signal: ac.signal },
);
