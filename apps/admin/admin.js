/* global esc, toast */
/* helpers comuns das áreas administrativas */
const PAGES = [
  ['index.html', 'Início'],
  ['medico.html', 'Médico'],
  ['paciente.html', 'Paciente'],
  ['estoque.html', 'Estoque'],
  ['expedicao.html', 'Expedição'],
  ['ops.html', 'Operações'],
  ['caos.html', 'Lab. de Caos'],
];
window.nav = function () {
  document.head.insertAdjacentHTML(
    'beforeend',
    '<link rel="icon" href="favicon.svg" type="image/svg+xml" />' +
      '<link href="https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@600;700;800&family=Inter:wght@400;600;700&display=swap" rel="stylesheet" />',
  );
  const cur = location.pathname.split('/').pop() || 'index.html';
  document.body.insertAdjacentHTML(
    'afterbegin',
    '<nav><a class="brand" href="./"><img src="favicon.svg" alt="" />Consultas · Backoffice</a>' +
      PAGES.map(([h, t]) => `<a href="${h}" class="${h === cur ? 'on' : ''}">${t}</a>`).join('') +
      '<a href="../" style="margin-left:auto">Landing consultas</a><a href="../loja/">Loja</a></nav>',
  );
  // caos desligado no ambiente (CHAOS_ENABLED=0, como na AWS): menu e card do início mostram "(desativado)"
  window.adminConfig().then((cfg) => {
    if (cfg.chaosEnabled !== false) return;
    const mark = () =>
      document.querySelectorAll('nav a[href="caos.html"], a.card[href="caos.html"] h2').forEach((el) => {
        el.insertAdjacentHTML('beforeend', ' <small class="muted">(desativado)</small>');
      });
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', mark);
    else mark();
  });
};
// /admin/config lido uma vez por página (nav, card do início e tela do caos usam o mesmo)
let configOnce;
window.adminConfig = () => (configOnce ||= window.api('/admin/config').catch(() => ({})));
window.api = async function (path, body, key) {
  const opts = body
    ? {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': key || crypto.randomUUID() },
        body: JSON.stringify(body),
      }
    : {};
  const r = await fetch('../api' + path, opts);
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.error || 'HTTP ' + r.status);
  return data;
};
window.esc = (v) =>
  String(v ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c]);
window.fmtDate = (s) => (s ? new Date(s).toLocaleString('pt-BR') : '');
window.money = (v) => (v ?? 0).toLocaleString('pt-BR', { style: 'currency', currency: 'BRL' });
const TONE = {
  CONFIRMED: 'ok',
  COMPLETED: 'ok',
  DELIVERED: 'ok',
  APPROVED: 'ok',
  PAID: 'ok',
  running: 'ok',
  up: 'ok',
  AWAITING_PAYMENT: 'warn',
  AWAITING_STOCK: 'warn',
  READY_TO_SHIP: 'warn',
  SCHEDULED: 'info',
  paused: 'warn',
  INVOICED: 'info',
  SHIPPED: 'info',
  DISPATCHED: 'info',
  CANCELLED: 'err',
  DECLINED: 'err',
  PAYMENT_DECLINED: 'err',
  exited: 'err',
  error: 'err',
  warn: 'warn',
  info: 'info',
};
window.badge = (s) => `<span class="badge ${TONE[s] || ''}">${esc(s)}</span>`;
window.table = function (rows, cols, empty = 'Nada por aqui.') {
  if (!rows?.length) return `<p class="muted">${empty}</p>`;
  return (
    '<table><thead><tr>' +
    cols.map((c) => `<th>${c[0]}</th>`).join('') +
    '</tr></thead><tbody>' +
    rows
      .map((r) => '<tr>' + cols.map((c) => `<td class="${c[2] || ''}">${c[1](r)}</td>`).join('') + '</tr>')
      .join('') +
    '</tbody></table>'
  );
};
window.toast = function (msg, isErr) {
  const el = document.createElement('div');
  el.className = 'toast';
  if (isErr) el.style.background = '#b3123a';
  el.textContent = msg;
  document.body.appendChild(el);
  setTimeout(() => el.remove(), 4000);
};
window.act = async function (fn, okMsg) {
  try {
    const r = await fn();
    if (okMsg) toast(okMsg);
    return r;
  } catch (e) {
    toast('Erro: ' + e.message, true);
  }
};
// Atualização periódica das telas: para com a aba escondida ou após IDLE_MIN minutos sem uso.
// Uma aba esquecida aberta não pode manter a máquina de demos ligada (ela desliga por ociosidade).
const IDLE_MIN = 15;
let lastUse = Date.now();
const pollers = [];
const active = () => !document.hidden && Date.now() - lastUse < IDLE_MIN * 60000;
function idleBanner(show) {
  let b = document.getElementById('idle-banner');
  if (!show) return b && b.remove();
  if (b) return;
  b = document.createElement('div');
  b.id = 'idle-banner';
  b.textContent = 'Atualização automática pausada por falta de uso. Mexa na página para retomar.';
  b.style.cssText =
    'position:fixed;bottom:12px;left:50%;transform:translateX(-50%);padding:8px 14px;border-radius:8px;background:#222a;color:#fff;font-size:13px;z-index:99;backdrop-filter:blur(6px)';
  document.body.appendChild(b);
}
function wake() {
  const wasIdle = !active();
  lastUse = Date.now();
  if (wasIdle && !document.hidden) {
    idleBanner(false);
    pollers.forEach((fn) => fn());
  }
}
['pointerdown', 'pointermove', 'keydown', 'scroll', 'touchstart'].forEach((ev) =>
  addEventListener(ev, wake, { passive: true }),
);
document.addEventListener('visibilitychange', () => !document.hidden && wake());
window.every = function (ms, fn) {
  fn();
  pollers.push(fn);
  return setInterval(() => {
    if (active()) return fn();
    if (!document.hidden) idleBanner(true);
  }, ms);
};
window.$ = (s) => document.querySelector(s);
