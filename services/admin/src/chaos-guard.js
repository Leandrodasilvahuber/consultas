import { HttpError } from '@cm/shared';

/** CHAOS_ENABLED=0 (env/aws.env) desliga o laboratório de caos; qualquer outro valor (ou ausente) mantém ligado. */
export const chaosEnabled = (env = process.env) => env.CHAOS_ENABLED !== '0';

/** Com o laboratório desligado, toda ação de caos (POST /chaos*) é recusada com 403; leituras seguem normais. */
export function guardChaos({ method, path }, enabled = chaosEnabled()) {
  if (!enabled && method === 'POST' && path.startsWith('/chaos'))
    throw new HttpError(403, 'laboratório de caos desativado neste ambiente');
}
