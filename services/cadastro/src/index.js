import { serve, repo, HttpError, filterBy, notFound, outboxPut, requestId, stableId } from '@cm/shared';

const db = repo('cm-cadastro');
const KINDS = { customers: 'Customer', employees: 'Employee', suppliers: 'Supplier' };
const REQUIRED = {
  customers: ['name', 'document', 'email'],
  employees: ['name', 'role'],
  suppliers: ['name', 'cnpj'],
};

/**
 * Chave natural de cada cadastro: um cliente por CPF, um fornecedor por CNPJ. O id é derivado dela, então
 * cadastrar de novo (duplo clique, outra aba, outro app, retry com outra Idempotency-Key) devolve o
 * mesmo registro em vez de criar um segundo. Funcionário não tem chave natural: o id vem da
 * Idempotency-Key, como antes.
 */
const digits = (v) => String(v ?? '').replace(/\D/g, '');
const NATURAL_KEY = { customers: (b) => digits(b.document), suppliers: (b) => digits(b.cnpj) };

const routes = {};
for (const [path, type] of Object.entries(KINDS)) {
  routes[`POST /${path}`] = async ({ body }) => {
    const missing = REQUIRED[path].filter((f) => !body[f]);
    if (missing.length) throw new HttpError(422, `campos obrigatórios: ${missing.join(', ')}`);
    const natural = NATURAL_KEY[path]?.(body);
    if (NATURAL_KEY[path] && !natural) throw new HttpError(422, 'documento inválido (só números)');
    // cadastro e evento na mesma transação (outbox); se já existe, devolve o gravado e não emite de novo
    const pk = natural ? stableId(type, natural) : requestId(type);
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
