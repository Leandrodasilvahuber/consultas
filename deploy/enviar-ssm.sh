#!/bin/bash
# Deploy sem SSH: empacota o repositório, sobe no S3 (bucket do stack medicamentos) e manda a EC2
# baixar por URL pré-assinada e rodar deploy/instalar.sh pelo SSM Run Command. Uso: deploy/enviar-ssm.sh [pasta]
set -euo pipefail
REGION=us-east-1
# STACK por variável: a EC2 temporária do CI (deploy/efemero.sh) usa a stack medicamentos-dev
STACK=${STACK:-medicamentos}
SRC=${1:-.}
[ -f "$SRC/deploy/instalar.sh" ] || { echo "faltou deploy/instalar.sh em $SRC" >&2; exit 1; }
out() { aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text; }
INSTANCE=$(out InstanceId)
BUCKET=$(out Bucket)
# EC2 demos fica parada sem uso: liga e espera ficar pronta antes do deploy (DEMOS_JA_LIGADA=1 pula)
[ "${DEMOS_JA_LIGADA:-}" = 1 ] || bash "$(dirname "$0")/acordar-demos.sh"

ID="$(date -u +%Y%m%dT%H%M%SZ)-$(git -C "$SRC" rev-parse --short HEAD 2>/dev/null || echo local)"
CHAVE="releases/$ID.tgz"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

tar czf "$TMP/pacote.tgz" -C "$SRC" --exclude=./.git --exclude=./node_modules --exclude='*/node_modules' .
echo "pacote: $(du -h "$TMP/pacote.tgz" | cut -f1) → s3://$BUCKET/$CHAVE"
aws s3 cp --region "$REGION" --only-show-errors "$TMP/pacote.tgz" "s3://$BUCKET/$CHAVE"
URL=$(aws s3 presign --region "$REGION" --expires-in 900 "s3://$BUCKET/$CHAVE")

python3 - "$URL" > "$TMP/params.json" <<'PY'
import json, sys
url = sys.argv[1]
# o SSM roda com /bin/sh (dash): nada de pipefail aqui; o instalar.sh roda com bash
script = f"""set -eu
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
curl -fsS '{url}' -o "$T/pacote.tgz"
mkdir "$T/r" && tar xzf "$T/pacote.tgz" -C "$T/r"
bash "$T/r/deploy/instalar.sh" "$T/r"
"""
print(json.dumps({"commands": [script], "executionTimeout": ["2400"]}))
PY

CMD=$(aws ssm send-command --region "$REGION" --instance-ids "$INSTANCE" --document-name AWS-RunShellScript \
  --comment "deploy $ID" --timeout-seconds 120 --parameters "file://$TMP/params.json" \
  --query Command.CommandId --output text)
echo "comando SSM: $CMD (o 1º deploy builda as imagens: ~10-15 min)"

st=Pending
for _ in $(seq 1 500); do
  sleep 5
  st=$(aws ssm get-command-invocation --region "$REGION" --command-id "$CMD" --instance-id "$INSTANCE" \
    --query Status --output text 2>/dev/null || echo Pending)
  case "$st" in Pending | InProgress | Delayed) continue ;; *) break ;; esac
done
aws ssm get-command-invocation --region "$REGION" --command-id "$CMD" --instance-id "$INSTANCE" \
  --query '[StandardOutputContent, StandardErrorContent]' --output text | tail -40 || true
echo "status: $st"
[ "$st" = Success ]
