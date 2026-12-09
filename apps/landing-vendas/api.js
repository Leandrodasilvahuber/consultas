const BASE = '../';
/* helper compartilhado pelas landings: chama a API via gateway com Idempotency-Key */
window.api = async function (path, body, key) {
  const opts = body
    ? {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': key || crypto.randomUUID() },
        body: JSON.stringify(body),
      }
    : {};
  const r = await fetch(BASE + 'api' + path, opts);
  const data = await r.json();
  if (!r.ok) throw new Error(data.error || r.status);
  return data;
};
/**
 * Ação do usuário: desabilita os botões enquanto ela roda e mostra o erro, se houver. É só UX: a garantia
 * contra duplicidade é do backend (chave natural: CPF, cliente + horário, um pedido em andamento por receita).
 */
window.once = async function (el, fn) {
  if (el.dataset.busy) return; // envio repetido enquanto o anterior roda: só não mostra a resposta duas vezes
  el.dataset.busy = '1';
  const buttons = el.tagName === 'FORM' ? [...el.querySelectorAll('button')] : [el];
  buttons.forEach((b) => (b.disabled = true));
  try {
    await fn();
  } catch (err) {
    window.out('Erro: ' + err.message);
  } finally {
    delete el.dataset.busy;
    buttons.forEach((b) => (b.disabled = false));
  }
};
window.poll = async function (fn, ok, tries = 30) {
  for (let i = 0; i < tries; i++) {
    try {
      const v = await fn();
      if (ok(v)) return v;
    } catch (_e) {
      /* ainda não existe */
    }
    await new Promise((r) => setTimeout(r, 1000));
  }
  throw new Error('timeout aguardando evento');
};
window.loadCms = async function (slug) {
  try {
    const r = await fetch(`../cms/api/landing-pages?filters[slug][$eq]=${slug}`);
    const page = (await r.json()).data[0];
    if (!page) return;
    const safe = page.title.replace(
      /[&<>"]/g,
      (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c],
    );
    document.querySelector('h1').innerHTML = safe.replace(
      /(medicamentos?|cl[ií]nic[oa] geral|receita)/i,
      '<em>$1</em>',
    );
    document.querySelector('.hero .lead').textContent = page.subtitle;
    document.querySelector('.steps').innerHTML = page.steps.map((s) => `<li>${s}</li>`).join('');
  } catch (_e) {
    /* Strapi fora do ar: usa conteúdo estático (fallback) */
  }
};
window.out = (msg) => {
  const li = document.createElement('li');
  if (/^erro/i.test(msg)) li.className = 'err';
  li.textContent = msg;
  document.getElementById('log').appendChild(li);
};
