#!/bin/bash
# Experimento do outbox: a réplica morre DEPOIS de gravar e ANTES de publicar o evento.
# Hipótese: a compra chega a ENTREGUE, nenhum evento se perde e nenhum efeito acontece duas vezes.
#   bash scripts/chaos-outbox.sh            (dev, gateway :8080)
#   GATEWAY_PORT=9080 bash scripts/chaos-outbox.sh   (prod)
set -uo pipefail
cd "$(dirname "$(readlink -f "$0")")/.." || exit 1
PORT=${GATEWAY_PORT:-8080}
API=${API:-http://localhost:$PORT/api}
A=$API/admin
RATE=${RATE:-0.5}
TARGETS=(pedido pagamento nf-worker)
# shellcheck source=scripts/lib/lab-http.sh disable=SC1091
. scripts/lib/lab-http.sh
post() { lab_post "$A$1" "${2:-}"; }
json() { node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const v=JSON.parse(s);console.log($1)})"; }
restarts() {
  for s in "${TARGETS[@]}"; do docker ps -aq --filter "label=com.docker.compose.service=$s"; done |
    xargs -r docker inspect -f '{{.RestartCount}}' | awk '{t+=$1} END {print t+0}'
}
clear() { post /chaos/faults/clear >/dev/null; }
trap clear EXIT

before=$(restarts)
echo "## Réplica morre entre o commit e o publish (${TARGETS[*]}, chance $RATE por evento)"
for t in "${TARGETS[@]}"; do post /chaos/faults "{\"target\":\"$t\",\"relayCrashRate\":$RATE}" >/dev/null; done
sleep 6 # as réplicas leem a config de caos a cada 5s

WAIT=150 API=$API bash scripts/e2e.sh >/tmp/chaos-outbox-e2e.log 2>&1
ok=$?
clear
OID=$(awk '/^pedido /{print $2; exit}' /tmp/chaos-outbox-e2e.log)
crashes=$(($(restarts) - before))
echo "  réplicas mortas pelo experimento: $crashes"
if [ $ok -ne 0 ] || [ -z "$OID" ]; then
  echo "  ❌ estado estável violado:"
  tail -5 /tmp/chaos-outbox-e2e.log
  exit 1
fi
echo "  ✅ compra $OID ENTREGUE"

fail=0
# cada evento da compra aparece uma vez só no barramento (o event store guarda por eventId)
TRACE=$(curl -s "$API/pedido/orders/$OID" | json v.traceId)
counts=$(curl -s "$A/traces/$TRACE" | json "Object.entries(v.events.filter(e=>(e.detail.orderId||e.detail.referenceId)==='$OID').reduce((m,e)=>(m[e.type]=(m[e.type]||0)+1,m),{})).map(([k,n])=>k+'='+n).join(' ')")
echo "  eventos da compra: $counts"
for t in OrderPlaced StockReserved OrderCreated PaymentApproved OrderPaid InvoiceIssued ShipmentDispatched ShipmentDelivered; do
  n=$(grep -oE "(^| )$t=[0-9]+" <<<"$counts" | cut -d= -f2)
  [ "${n:-0}" = 1 ] || { echo "  ❌ $t publicado ${n:-0} vezes (esperado 1)"; fail=1; }
done
# efeitos de negócio: uma cobrança e uma NF por pedido
pays=$(curl -s "$API/pagamento/payments?referenceId=$OID" | json v.length)
nfs=$(curl -s "$API/nf/invoices?orderId=$OID" | json v.length)
echo "  cobranças do pedido: $pays | NFs: $nfs"
[ "$pays" = 1 ] && [ "$nfs" = 1 ] || fail=1
# o outbox esvazia sozinho (nada ficou preso)
for _ in $(seq 1 30); do
  pend=$(curl -s "$A/outbox" | json v.length)
  [ "$pend" = 0 ] && break
  sleep 1
done
echo "  eventos ainda no outbox: $pend"
[ "$pend" = 0 ] || fail=1
if [ "$fail" = 0 ]; then echo "  ✅ sem perda e sem duplicidade"; else
  echo "  ❌ duplicidade ou perda"
  exit 1
fi
