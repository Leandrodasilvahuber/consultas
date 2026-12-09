#!/bin/bash
# Fluxo ponta a ponta: cadastro -> agendamento -> pagamento -> consulta -> receita -> venda -> pedido -> NF -> entrega
set -euo pipefail
API=${API:-http://localhost:8080/api}
post() { curl -sf -X POST "$API$1" -H 'content-type: application/json' -H "idempotency-key: ${3:-$(cat /proc/sys/kernel/random/uuid)}" -d "$2"; }
get() { curl -sf "$API$1"; }
field() { node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{try{console.log(JSON.parse(s)$1??'')}catch{console.log('')}})"; }
waitfor() { for _ in $(seq 1 "${WAIT:-40}"); do v=$(get "$1" 2>/dev/null | field "$2" || true); [ "$v" = "$3" ] && return 0; sleep 1; done; echo "timeout $1 $2=$3"; exit 1; }

CID=$(post /cadastro/customers '{"name":"Paciente E2E","document":"000","email":"e2e@ex.com"}' | field .id)
[ -n "$CID" ] || { echo "falha ao cadastrar cliente"; exit 1; }
echo "cliente      $CID"
KEY=appt-$CID
AID=$(post /agendamento/appointments "{\"customerId\":\"$CID\",\"customerName\":\"Paciente E2E\",\"slot\":\"2026-12-01T10:00\"}" "$KEY" | field .id)
AID2=$(post /agendamento/appointments "{\"customerId\":\"$CID\",\"slot\":\"2026-12-01T10:00\"}" "$KEY" | field .id)
[ "$AID" = "$AID2" ] && echo "idempotência OK (mesma chave -> mesmo agendamento $AID)"
waitfor "/agendamento/appointments/$AID" .status CONFIRMED && echo "consulta paga e confirmada"
waitfor "/consulta/consultations/$AID" .status SCHEDULED && echo "sala: $(get "/consulta/consultations/$AID" | field .roomUrl)"
post "/consulta/consultations/$AID/complete" '{"items":[{"sku":"AMOXI-500","maxQty":2},{"sku":"LOSAR-50","maxQty":1000}]}' >/dev/null
for _ in $(seq 1 "${WAIT:-30}"); do RX=$(get "/receita/prescriptions/by-consultation/$AID" 2>/dev/null | field .pk || true); [ -n "$RX" ] && break; sleep 1; done
echo "receita      $RX"
# compra fora da receita deve falhar; enquanto a projeção da receita não chega na venda a resposta é
# "receita não encontrada" (com o consumidor falhando pode levar mais que alguns segundos)
for _ in $(seq 1 "${WAIT:-40}"); do
  OUT=$(curl -s -X POST "$API/venda/checkout" -H 'content-type: application/json' -H "idempotency-key: $(cat /proc/sys/kernel/random/uuid)" \
    -d "{\"customerId\":\"$CID\",\"prescriptionId\":\"$RX\",\"items\":[{\"sku\":\"SALB-100\",\"qty\":1}]}")
  grep -q 'não encontrada' <<<"$OUT" || break
  sleep 1
done
echo "venda fora da receita (deve falhar): $OUT"
OID=$(post /venda/checkout "{\"customerId\":\"$CID\",\"prescriptionId\":\"$RX\",\"items\":[{\"sku\":\"AMOXI-500\",\"qty\":2}]}" | field .orderId)
echo "pedido       $OID"
waitfor "/entrega/shipments/$OID" .status READY_TO_SHIP && echo "  -> estoque reservado, pago, NF emitida: pronto para expedição"
post "/entrega/shipments/$OID/dispatch" '{}' >/dev/null && echo "  -> expedidor despachou"
waitfor "/pedido/orders/$OID" .status DELIVERED && echo "  -> ENTREGUE"
echo "  rastreio: $(get "/pedido/orders/$OID" | field .trackingCode)"
get "/pedido/orders/$OID" | field '.invoice' | sed 's/^/NF fake: /'
echo "trace da compra: $(get "/pedido/orders/$OID" | field .traceId)  (veja em /admin/ops.html?tab=Transações)"

# saga de compensação: pedido sem estoque é cancelado e a cota da receita volta (600 + 600 > 1000 só passa se voltou)
big() { post /venda/checkout "{\"customerId\":\"$CID\",\"prescriptionId\":\"$RX\",\"items\":[{\"sku\":\"LOSAR-50\",\"qty\":600}]}" | field .orderId; }
OID2=$(big)
waitfor "/pedido/orders/$OID2" .status CANCELLED && echo "pedido sem estoque cancelado: $(get "/pedido/orders/$OID2" | field .cancelReason)"
OID3=""
for _ in $(seq 1 20); do OID3=$(big 2>/dev/null || true); [ -n "$OID3" ] && break; sleep 1; done
[ -n "$OID3" ] || { echo "a cota da receita não voltou depois do cancelamento"; exit 1; }
echo "cota da receita devolvida (nova compra aceita: $OID3)"
echo "E2E OK"
