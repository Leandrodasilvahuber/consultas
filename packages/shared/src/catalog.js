/** Catálogo de medicamentos (fake) compartilhado por venda e estoque. Todos vendidos somente com receita. */
export const CATALOG = [
  {
    sku: 'AMOXI-500',
    name: 'Amoxicilina 500mg · 21 cápsulas',
    price: 38.9,
    category: 'Antibiótico',
    icon: '💊',
    description: 'Antibiótico de amplo espectro para infecções bacterianas.',
  },
  {
    sku: 'LOSAR-50',
    name: 'Losartana Potássica 50mg · 30 comp.',
    price: 24.9,
    category: 'Cardiovascular',
    icon: '❤️',
    description: 'Controle da pressão arterial (hipertensão).',
  },
  {
    sku: 'METF-850',
    name: 'Metformina 850mg · 30 comp.',
    price: 18.9,
    category: 'Endócrino',
    icon: '🩸',
    description: 'Controle da glicemia no diabetes tipo 2.',
  },
  {
    sku: 'SERTR-50',
    name: 'Sertralina 50mg · 30 comp.',
    price: 54.9,
    category: 'Controlado',
    icon: '🧠',
    description: 'Antidepressivo. Exige receita de controle especial.',
  },
  {
    sku: 'OMEP-20',
    name: 'Omeprazol 20mg · 28 cápsulas',
    price: 21.9,
    category: 'Digestivo',
    icon: '🛡️',
    description: 'Protetor gástrico para azia, gastrite e refluxo.',
  },
  {
    sku: 'SALB-100',
    name: 'Salbutamol 100mcg spray · 200 doses',
    price: 29.9,
    category: 'Respiratório',
    icon: '🌬️',
    description: 'Broncodilatador para alívio rápido de crises de asma.',
  },
];

/** Valida o que o médico prescreve: SKU do catálogo, quantidade máxima inteira e sem repetição. */
export function validatePrescribedItems(items, catalog = CATALOG) {
  if (!Array.isArray(items) || !items.length) return ['items [{sku, maxQty}] obrigatório'];
  const errors = [];
  const seen = new Set();
  for (const i of items) {
    const sku = i?.sku;
    if (!catalog.some((c) => c.sku === sku)) errors.push(`sku inexistente ${sku}`);
    else if (seen.has(sku)) errors.push(`${sku} repetido`);
    else if (!Number.isInteger(i.maxQty) || i.maxQty < 1 || i.maxQty > 1000)
      errors.push(`${sku}: maxQty deve ser inteiro de 1 a 1000`);
    seen.add(sku);
  }
  return errors;
}
