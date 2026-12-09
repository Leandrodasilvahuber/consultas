import { randomUUID } from 'node:crypto';
import {
  PutCommand,
  GetCommand,
  ScanCommand,
  UpdateCommand,
  TransactWriteCommand,
} from '@aws-sdk/lib-dynamodb';
import { ddb } from './aws.js';
import { currentTrace } from './context.js';
import { stableId } from './ids.js';
import { kick } from './outbox.js';

/**
 * Escrita de negócio + eventos do outbox numa única transação do DynamoDB (tudo ou nada).
 * `events` são itens de outboxPut(type, detail). Depois do commit, acorda o relay.
 */
export async function transact(items, events = []) {
  try {
    await ddb.send(new TransactWriteCommand({ TransactItems: [...items, ...events] }));
  } catch (err) {
    // nada foi gravado: os eventos desta transação não existiram (o id deles fica livre para a
    // reemissão do mesmo resultado, que assim sai com o MESMO eventId e é deduplicada)
    for (const e of [...events].reverse()) e.release?.();
    throw err;
  }
  if (events.length) kick();
}

/** A primeira escrita da transação (a de negócio) falhou na condição? */
export const firstConditionFailed = (err) =>
  err.name === 'TransactionCanceledException' &&
  err.CancellationReasons?.[0]?.Code === 'ConditionalCheckFailed';

/**
 * Id de um recurso criado por POST: derivado da Idempotency-Key, então o retry de uma requisição
 * que já gravou (a réplica morreu antes de responder) encontra o mesmo registro em vez de criar outro.
 */
export const requestId = (prefix) => {
  const { origin } = currentTrace();
  return origin ? stableId(prefix, origin) : randomUUID();
};

const setExpr = (fields, prefix = 'SET ') => {
  const keys = Object.keys(fields);
  return {
    UpdateExpression: prefix + keys.map((k, i) => `#k${i} = :v${i}`).join(', '),
    ExpressionAttributeNames: Object.fromEntries(keys.map((k, i) => [`#k${i}`, k])),
    ExpressionAttributeValues: Object.fromEntries(keys.map((k, i) => [`:v${i}`, fields[k]])),
  };
};

/** Repositório mínimo: uma tabela DynamoDB por serviço (database-per-service). */
export function repo(table) {
  const self = {
    put: async (item, { events = [] } = {}) => {
      if (events.length) await transact([{ Put: { TableName: table, Item: item } }], events);
      else await ddb.send(new PutCommand({ TableName: table, Item: item }));
      return item;
    },
    /** Cria só se não existir. Se já existir (retry), devolve o que está gravado e não emite de novo. */
    create: async (item, { events = [] } = {}) => {
      try {
        await transact(
          [{ Put: { TableName: table, Item: item, ConditionExpression: 'attribute_not_exists(pk)' } }],
          events,
        );
        return item;
      } catch (err) {
        if (!firstConditionFailed(err)) throw err;
        return self.get(item.pk);
      }
    },
    get: async (pk) => (await ddb.send(new GetCommand({ TableName: table, Key: { pk } }))).Item,
    // Scan devolve no máximo 1 MB por página: segue o LastEvaluatedKey até o fim
    list: async (type) => {
      const items = [];
      let ExclusiveStartKey;
      do {
        const page = await ddb.send(
          new ScanCommand({
            TableName: table,
            FilterExpression: '#t = :t',
            ExpressionAttributeNames: { '#t': 'type' },
            ExpressionAttributeValues: { ':t': type },
            ExclusiveStartKey,
          }),
        );
        items.push(...(page.Items || []));
        ExclusiveStartKey = page.LastEvaluatedKey;
      } while (ExclusiveStartKey);
      return items;
    },
    patch: async (pk, fields, { events = [] } = {}) => {
      if (events.length) {
        await transact([{ Update: { TableName: table, Key: { pk }, ...setExpr(fields) } }], events);
        return self.get(pk);
      }
      const res = await ddb.send(
        new UpdateCommand({ TableName: table, Key: { pk }, ...setExpr(fields), ReturnValues: 'ALL_NEW' }),
      );
      return res.Attributes;
    },
    /**
     * Máquina de estados monotônica: grava os campos sempre, mas só avança o status se o rank for maior.
     * Protege contra eventos fora de ordem entre réplicas (condição atômica no DynamoDB).
     * Os `events` só são emitidos se o status de fato avançou, e na mesma transação.
     */
    advance: async (pk, rank, status, fields = {}, { events = [] } = {}) => {
      const expr = setExpr({ status, statusRank: rank, ...fields });
      const update = {
        TableName: table,
        Key: { pk },
        ...expr,
        ConditionExpression: 'attribute_not_exists(#k1) OR #k1 < :v1',
      };
      try {
        if (events.length) {
          await transact([{ Update: update }], events);
          return self.get(pk);
        }
        return (await ddb.send(new UpdateCommand({ ...update, ReturnValues: 'ALL_NEW' }))).Attributes;
      } catch (err) {
        if (err.name !== 'ConditionalCheckFailedException' && !firstConditionFailed(err)) throw err;
        // evento atrasado ou repetido: guarda só os dados, mantém o status mais avançado, não emite
        return Object.keys(fields).length ? self.patch(pk, fields) : self.get(pk);
      }
    },
  };
  return self;
}
