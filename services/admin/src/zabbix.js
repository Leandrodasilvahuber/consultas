import { log } from '@cm/shared';

/** Integração com a API do Zabbix: provisiona hosts/itens/triggers e lê problemas ativos. */
const URL = process.env.ZABBIX_API || 'http://zabbix-web:8080/api_jsonrpc.php';
let token;

// Disjuntor: sem Zabbix (ambientes sem o perfil observabilidade, como a EC2) cada chamada esperava 5s
// de timeout, e o painel chama a cada poucos segundos. Depois de uma falha de conexão, responde
// "indisponível" na hora por OPEN_MS antes de tentar de novo.
const OPEN_MS = 60000;
let openUntil = 0;

async function rpc(method, params) {
  if (Date.now() < openUntil) throw new Error('Zabbix indisponível (nova tentativa em até 60s)');
  try {
    return await rpcOnce(method, params);
  } catch (err) {
    // erro da própria API (j.error) não abre o disjuntor: o Zabbix respondeu
    if (!/^[\w.]+: /.test(err.message)) openUntil = Date.now() + OPEN_MS;
    throw err;
  }
}

async function rpcOnce(method, params) {
  const r = await fetch(URL, {
    method: 'POST',
    headers: {
      'content-type': 'application/json-rpc',
      ...(token ? { authorization: `Bearer ${token}` } : {}),
    },
    body: JSON.stringify({ jsonrpc: '2.0', method, params, id: 1 }),
    signal: AbortSignal.timeout(5000),
  });
  const j = await r.json();
  if (j.error) throw new Error(`${method}: ${j.error.data || j.error.message}`);
  return j.result;
}

const login = async () => (token = await rpc('user.login', { username: 'Admin', password: 'zabbix' }));

const MONITORED = [
  'cadastro',
  'agendamento',
  'consulta',
  'receita',
  'venda',
  'pedido',
  'pagamento',
  'estoque',
  'entrega',
  'nf-worker',
];

// indicadores da plataforma, lidos do admin (cada um com o seu alarme)
const ADMIN_ITEMS = (url) => [
  {
    name: 'mensagens em DLQ',
    key_: 'dlq.total',
    url: `${url}/dlq-total`,
    trigger: { description: 'Há mensagens na DLQ', priority: 3, expression: 'last(/cm-admin/dlq.total)>0' },
  },
  {
    name: 'idade do evento mais antigo no outbox (s)',
    key_: 'outbox.oldest',
    url: `${url}/outbox-oldest-s`,
    trigger: {
      description: 'Outbox parado: evento há mais de 30s sem publicar',
      priority: 4,
      expression: 'min(/cm-admin/outbox.oldest,1m)>30',
    },
  },
  {
    name: 'pedidos parados além do prazo da saga',
    key_: 'saga.stuck',
    url: `${url}/saga/stuck-count`,
    trigger: {
      description: 'Saga: pedido parado além do prazo (reconciliador agindo)',
      priority: 3,
      expression: 'last(/cm-admin/saga.stuck)>0',
    },
  },
];

/** Cria o item HTTP e o trigger só se ainda não existirem: provisionar de novo atualiza instalações antigas. */
async function ensureItem(hostid, { trigger, value_type = 3, ...item }) {
  if (!(await rpc('item.get', { hostids: [hostid], filter: { key_: [item.key_] } })).length)
    await rpc('item.create', { ...item, hostid, type: 19, value_type, delay: '30s' });
  if (
    !(await rpc('trigger.get', { hostids: [hostid], filter: { description: [trigger.description] } })).length
  )
    await rpc('trigger.create', trigger);
}

export async function provision() {
  await login();
  let [group] = await rpc('hostgroup.get', { filter: { name: ['consulta-medicamentos'] } });
  if (!group)
    group = { groupid: (await rpc('hostgroup.create', { name: 'consulta-medicamentos' })).groupids[0] };
  const hosts = [
    ...MONITORED.map((s) => ({ s, url: `http://${s}:3000` })),
    { s: 'admin', url: 'http://admin:3000' },
  ];
  for (const { s, url } of hosts) {
    let [host] = await rpc('host.get', { filter: { host: [`cm-${s}`] } });
    if (!host)
      host = {
        hostid: (await rpc('host.create', { host: `cm-${s}`, groups: [{ groupid: group.groupid }] }))
          .hostids[0],
      };
    await ensureItem(host.hostid, {
      name: `health ${s}`,
      key_: `health.${s}`,
      value_type: 4,
      url: `${url}/health`,
      trigger: {
        description: `${s} fora do ar`,
        priority: 4,
        expression: `find(/cm-${s}/health.${s},,"like","up")=0 or nodata(/cm-${s}/health.${s},2m)=1`,
      },
    });
    if (s === 'admin') for (const item of ADMIN_ITEMS(url)) await ensureItem(host.hostid, item);
  }
  // host padrão "Zabbix server" aponta o agente para o container zabbix-agent
  const [srv] = await rpc('host.get', {
    filter: { host: ['Zabbix server'] },
    selectInterfaces: ['interfaceid'],
  });
  if (srv?.interfaces?.[0])
    await rpc('hostinterface.update', {
      interfaceid: srv.interfaces[0].interfaceid,
      useip: 0,
      dns: 'zabbix-agent',
    });
  log.info('zabbix.provisioned');
}

export async function problems() {
  if (!token) await login();
  const list = await rpc('problem.get', {
    output: 'extend',
    recent: false,
    sortfield: ['eventid'],
    sortorder: 'DESC',
  });
  return list.map((p) => ({
    name: p.name,
    severity: Number(p.severity),
    since: new Date(p.clock * 1000).toISOString(),
  }));
}

// provisiona assim que o Zabbix estiver de pé (retry)
export function provisionInBackground() {
  const attempt = () =>
    provision().catch((err) => {
      log.warn('zabbix.provision.retry', { err: err.message });
      setTimeout(attempt, 15000).unref();
    });
  attempt();
}
