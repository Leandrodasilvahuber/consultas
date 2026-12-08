import { createHash } from 'node:crypto';

/**
 * UUID determinístico a partir de uma chave de negócio. Um consumidor que falha depois de gravar e
 * é reprocessado regrava o mesmo registro, em vez de criar um segundo com outro id.
 */
export function stableId(...parts) {
  const h = createHash('sha256').update(parts.join('#')).digest('hex');
  const variant = ((parseInt(h[16], 16) & 0x3) | 0x8).toString(16);
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-5${h.slice(13, 16)}-${variant}${h.slice(17, 20)}-${h.slice(20, 32)}`;
}
