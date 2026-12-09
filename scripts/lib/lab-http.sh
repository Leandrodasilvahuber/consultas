#!/bin/bash
# POST para o laboratório de caos que respeita os limites dele, como um cliente real:
# 429 (limite global do gateway ou intervalo mínimo entre ações), 5xx e falha de conexão esperam e repetem a MESMA
# requisição com a MESMA Idempotency-Key, com backoff exponencial (2s, 4s, 8s... teto 30s) por até ~3 min.
# Uso: lab_post <url> [json]   -> imprime o corpo da resposta; sai com 1 se não conseguir.
lab_post() {
  local url=$1 body=${2:-}
  [ -z "$body" ] && body='{}'
  local key out code delay=2 waited=0
  key=$(cat /proc/sys/kernel/random/uuid)
  out=$(mktemp)
  while :; do
    # --max-time: conexão pendurada vira 000 e entra na repetição, em vez de travar o script
    code=$(curl -s --max-time 30 -o "$out" -w '%{http_code}' -X POST "$url" -H 'content-type: application/json' \
      -H "idempotency-key: $key" -d "$body")
    # 000 = sem resposta (conexão recusada, timeout): também repete
    if [ "$code" != 000 ] && [ "$code" != 429 ] && [ "$code" -lt 500 ] 2>/dev/null; then
      cat "$out"
      rm -f "$out"
      return 0
    fi
    if [ "$waited" -ge 180 ]; then
      echo "lab_post: $url continua respondendo $code após ${waited}s" >&2
      cat "$out"
      rm -f "$out"
      return 1
    fi
    echo "  (laboratório respondeu $code: aguardando ${delay}s e repetindo)" >&2
    sleep "$delay"
    waited=$((waited + delay))
    delay=$((delay * 2 > 30 ? 30 : delay * 2))
  done
}
