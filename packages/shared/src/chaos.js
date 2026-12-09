import { BatchGetCommand } from '@aws-sdk/lib-dynamodb';
import { ddb } from './aws.js';
import { log } from './logger.js';

/**
 * Injeção de falhas controlada pelo Laboratório de Caos (tabela cm-chaos).
 * Config por serviço ou global ('*'): { latencyMs, httpErrorRate, consumerErrorRate, relayCrashRate }
 * relayCrashRate: chance de a réplica morrer depois do commit e antes de publicar o evento (outbox).
 * Toda falha tem prazo (expiresAt, em s): o laboratório é público, e uma falha esquecida não pode deixar
 * a demo quebrada (nem a máquina gastando CPU) para sempre.
 */
let current = {};
const FAULT_TTL_S = Number(process.env.CHAOS_FAULT_TTL_S || 600);
const SERVICE = process.env.SERVICE;

async function refresh() {
  try {
    // 1 leitura em lote por réplica a cada 5s (barato até para a LocalStack)
    const r = await ddb.send(
      new BatchGetCommand({ RequestItems: { 'cm-chaos': { Keys: [{ pk: SERVICE }, { pk: '*' }] } } }),
    );
    const now = Date.now() / 1000;
    // sem expiresAt (gravada antes de existir o prazo): vence FAULT_TTL_S depois de criada
    const expiry = (i) => i.expiresAt || (i.at ? Date.parse(i.at) / 1000 + FAULT_TTL_S : 0);
    const items = (r.Responses?.['cm-chaos'] || []).filter((i) => expiry(i) > now);
    const own = items.find((i) => i.pk === SERVICE);
    const all = items.find((i) => i.pk === '*');
    const next = { ...(all || {}), ...(own || {}) };
    if (JSON.stringify(next) !== JSON.stringify(current)) log.warn('chaos.config', next);
    current = next;
  } catch {
    /* sem config de caos = sem falhas */
  }
}
// o admin (painel de controle do caos) nunca recebe falhas: senão não daria para desligá-las
const IMMUNE = SERVICE === 'admin' || process.env.NODE_ENV === 'test';
if (!IMMUNE) setInterval(refresh, 5000).unref();

export class ChaosError extends Error {}

export async function injectFault(kind) {
  // relay do outbox: não lança, só diz se a réplica deve morrer agora
  if (kind === 'relay') return Math.random() < (Number(current.relayCrashRate) || 0);
  if (current.latencyMs) await new Promise((r) => setTimeout(r, Number(current.latencyMs)));
  const rate = Number(kind === 'http' ? current.httpErrorRate : current.consumerErrorRate) || 0;
  if (Math.random() < rate) throw new ChaosError(`chaos: falha injetada (${kind})`);
}
