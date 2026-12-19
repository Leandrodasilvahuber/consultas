#!/bin/bash
# EC2 temporária do CI (stack medicamentos-dev, template gerado por deploy/gerar-aws-dev.py a partir do
# aws.yaml). Uso: deploy/efemero.sh subir|testar|apagar
#   subir:  cria a stack e espera o SSM e o Docker (UserData) ficarem prontos
#   testar: o mesmo deploy da prod (enviar-ssm.sh → instalar.sh, que confere a API em localhost)
#   apagar: esvazia o bucket e apaga a stack (sem erro se não existir)
# A máquina se apaga sozinha em 60 min mesmo que o CI morra no meio.
set -euo pipefail
cd "$(dirname "$0")/.."
REGION=us-east-1
STACK=medicamentos-dev

saida() {
  aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
    --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text
}

case "${1:-}" in
  subir)
    TEMPLATE=$(mktemp --suffix=.yaml)
    trap 'rm -f "$TEMPLATE"' EXIT
    python3 deploy/gerar-aws-dev.py "$TEMPLATE"
    aws cloudformation deploy --region "$REGION" --stack-name "$STACK" --template-file "$TEMPLATE" \
      --capabilities CAPABILITY_NAMED_IAM --no-fail-on-empty-changeset
    INSTANCE=$(saida InstanceId)
    echo "EC2 $INSTANCE: esperando o SSM"
    online=
    for _ in $(seq 1 60); do
      st=$(aws ssm describe-instance-information --region "$REGION" \
        --filters "Key=InstanceIds,Values=$INSTANCE" --query 'InstanceInformationList[0].PingStatus' --output text)
      [ "$st" = Online ] && { online=1; break; }
      sleep 10
    done
    [ -n "$online" ] || { echo "SSM não ficou online em 10 min" >&2; exit 1; }
    # o UserData instala o Docker depois do boot: espera o cloud-init terminar
    CMD=$(aws ssm send-command --region "$REGION" --instance-ids "$INSTANCE" --document-name AWS-RunShellScript \
      --parameters '{"commands":["cloud-init status --wait; docker info >/dev/null && echo docker ok"],"executionTimeout":["900"]}' \
      --query Command.CommandId --output text)
    for _ in $(seq 1 100); do
      sleep 10
      st=$(aws ssm get-command-invocation --region "$REGION" --command-id "$CMD" --instance-id "$INSTANCE" \
        --query Status --output text 2>/dev/null || echo Pending)
      case "$st" in Pending | InProgress | Delayed) continue ;; *) break ;; esac
    done
    aws ssm get-command-invocation --region "$REGION" --command-id "$CMD" --instance-id "$INSTANCE" \
      --query StandardOutputContent --output text
    [ "$st" = Success ] || { echo "cloud-init/Docker: $st" >&2; exit 1; }
    echo "EC2 pronta"
    ;;
  testar)
    STACK=$STACK DEMOS_JA_LIGADA=1 deploy/enviar-ssm.sh .
    ;;
  apagar)
    if ! aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" >/dev/null 2>&1; then
      echo "nada a apagar: $STACK não existe"
      exit 0
    fi
    BUCKET=$(aws cloudformation describe-stack-resource --region "$REGION" --stack-name "$STACK" \
      --logical-resource-id DeployBucket --query StackResourceDetail.PhysicalResourceId --output text 2>/dev/null || true)
    if [ -n "$BUCKET" ]; then aws s3 rm --region "$REGION" --recursive --only-show-errors "s3://$BUCKET" 2>/dev/null || true; fi
    aws cloudformation delete-stack --region "$REGION" --stack-name "$STACK"
    aws cloudformation wait stack-delete-complete --region "$REGION" --stack-name "$STACK"
    echo "$STACK apagada"
    ;;
  *)
    echo "uso: $0 subir|testar|apagar" >&2
    exit 2
    ;;
esac
