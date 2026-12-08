/** Regras puras de venda conforme receita (testáveis sem infraestrutura). */
export function validateAgainstPrescription(prescription, cart, customerId, now = new Date()) {
  const errors = [];
  if (!prescription) return ['receita não encontrada'];
  if (prescription.customerId !== customerId) errors.push('receita pertence a outro paciente');
  if (new Date(prescription.expiresAt) < now) errors.push('receita vencida');
  // o mesmo SKU pode vir em mais de uma linha: o limite vale para a soma do carrinho
  const wanted = new Map();
  for (const item of cart) {
    if (!Number.isInteger(item.qty) || item.qty < 1) {
      errors.push(`${item.sku}: quantidade inválida`);
      continue;
    }
    wanted.set(item.sku, (wanted.get(item.sku) || 0) + item.qty);
  }
  for (const [sku, qty] of wanted) {
    const rx = prescription.items.find((i) => i.sku === sku);
    const used = prescription.used?.[sku] || 0;
    if (!rx) errors.push(`${sku} não consta na receita`);
    else if (used + qty > rx.maxQty) errors.push(`${sku}: limite ${rx.maxQty}, já usado ${used}`);
  }
  return errors;
}

/** Saldo da receita depois de devolver os itens de um pedido cancelado (nunca fica negativo). */
export function releaseUsage(used = {}, items = []) {
  const out = { ...used };
  for (const i of items) out[i.sku] = Math.max(0, (out[i.sku] || 0) - i.qty);
  return out;
}
