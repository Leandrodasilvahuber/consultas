#!/bin/bash
# Acorda a EC2 demos (sob demanda) e espera ela ficar pronta, pela mesma rota pública que a página
# "Iniciando servidor..." usa (DemosFunction do leandrohuber-site): não precisa de permissão para ligar
# a EC2. Pronto = a rota já responde da própria demo (sem o cabeçalho x-demos) ou estado "pronto".
# Uso: deploy/acordar-demos.sh [url-do-__acordar]   (padrão: a do Consultas)
# Outros repositórios (cannabis-medicinal) usavam uma cópia deste arquivo (teacher e sigana viraram Lambda).
set -euo pipefail
URL=${1:-https://www.leandrohuber.freeddns.org/consultas/__acordar}
LIMITE_S=${LIMITE_S:-900}
inicio=$(date +%s)
anterior=
while :; do
  cab=$(mktemp)
  corpo=$(curl -sS -m 25 -D "$cab" "$URL?ligar=1" 2>/dev/null || true)
  if [ -s "$cab" ] && ! grep -qi '^x-demos:' "$cab"; then
    rm -f "$cab"; echo "demos: pronta (a rota já é da demo)"; exit 0
  fi
  rm -f "$cab"
  estado=$(printf '%s' "$corpo" | python3 -c 'import json,sys
try: print(json.load(sys.stdin).get("estado",""))
except Exception: print("")')
  [ "$estado" != "$anterior" ] && echo "demos: ${estado:-sem resposta}" && anterior=$estado
  case "$estado" in
    pronto) exit 0 ;;
    limite) echo "demos: teto diário de partidas atingido (MAX_PARTIDAS_DIA da DemosFunction)" >&2; exit 1 ;;
  esac
  [ $(($(date +%s) - inicio)) -ge "$LIMITE_S" ] && { echo "demos: não ficou pronta em ${LIMITE_S}s" >&2; exit 1; }
  sleep 10
done
