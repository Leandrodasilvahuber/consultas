import { serve, repo, HttpError, filterBy, notFound, outboxPut, requestId } from '@cm/shared';

const db = repo('cm-cadastro');
const KINDS = { customers: 'Customer', employees: 'Employee', suppliers: 'Supplier' };
const REQUIRED = {
  customers: ['name', 'document', 'email'],
  employees: ['name', 'role'],
  suppliers: ['name', 'cnpj'],
};

const routes = {};
for (const [path, type] of Object.entries(KINDS)) {
  routes[`POST /${path}`] = async ({ body }) => {
    const missing = REQUIRED[path].filter((f) => !body[f]);
    if (missing.length) throw new HttpError(422, `campos obrigatórios: ${missing.join(', ')}`);
    // id derivado da Idempotency-Key; cadastro e evento na mesma transação (outbox)
    const pk = requestId(type);
    const item = await db.create(
      { ...body, pk, type, createdAt: new Date().toISOString() },
      { events: [outboxPut(`${type}Registered`, { id: pk, name: body.name })] },
    );
    return { id: item.pk, ...item };
  };
  routes[`GET /${path}`] = async ({ query }) => filterBy(await db.list(type), query);
  routes[`GET /${path}/:id`] = async ({ params }) => notFound(await db.get(params.id));
}
serve(routes);
