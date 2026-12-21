#!/bin/bash
# EC2 demos (sob demanda): roda a cada boot (demos-pronto.service). Espera as demos instaladas nesta
# máquina responderem e grava a hora em /demos/pronto/<app> (cada app instalado aqui) e em /demos/pronto
# (todos, compatibilidade) no SSM. A DemosFunction (leandrohuber-site)
# só aponta o CloudFront para cá depois disso; até lá o visitante vê "Iniciando servidor...".
# Demo que não está instalada aqui não conta. Passados 15 min, publica mesmo assim.
# O Murgas (systemd manuel, porta 8805) sobe em segundos: avisa /demos/pronto/murgas sozinho, sem esperar
# o Consultas (que leva minutos).
set -uo pipefail
export AWS_DEFAULT_REGION=us-east-1
PATH=/snap/bin:/usr/local/bin:$PATH

presente() { docker ps -a --format '{{.Names}}' | grep -q -- "$1"; }
ok() { curl -fsS -o /dev/null -m 3 "$1"; }
murgas_presente() { systemctl is-enabled manuel >/dev/null 2>&1; }
murgas_ok() { ok http://localhost:8805/murgas/login.html; }

# Murgas em paralelo: até 15 min, como o resto
if murgas_presente; then
  (
    for _ in $(seq 1 450); do murgas_ok && break; sleep 2; done
    murgas_ok || echo "demos-pronto: o Murgas não respondeu em 15 min; publicando assim mesmo"
    aws ssm put-parameter --name /demos/pronto/murgas --type String --overwrite --value "$(date +%s)" >/dev/null \
      && echo "demos-pronto: /demos/pronto/murgas gravado"
  ) &
fi

checa() {
  local falta=0
  if presente consulta-medicamentos-aws-gateway; then ok http://localhost/consultas/api/venda/products || falta=1; fi
  if presente cannabis-medicinal-gateway; then ok http://localhost:8080/health || falta=1; fi
  if murgas_presente; then murgas_ok || falta=1; fi
  return $falta
}

# No boot o Docker sobe tudo junto, sem esperar a LocalStack recriar filas/tabelas (init/ready.d, sem
# persistência). Para cada projeto com LocalStack: espera o init terminar e reinicia os serviços do app
for ls in $(docker ps -a --format '{{.Names}}' | grep -E 'localstack'); do
  proj=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$ls")
  for _ in $(seq 1 120); do
    docker exec "$ls" curl -s localhost:4566/_localstack/init/ready 2>/dev/null | grep -q '"completed": true' && break
    sleep 5
  done
  docker ps --filter "label=com.docker.compose.project=$proj" --format '{{.Names}}' \
    | grep -vE 'localstack|postgres|gateway|zabbix' | xargs -r docker restart >/dev/null
  echo "demos-pronto: $proj reiniciado depois da LocalStack pronta"
done

for _ in $(seq 1 180); do
  checa && break
  sleep 5
done
checa || echo "demos-pronto: nem tudo respondeu em 15 min; publicando assim mesmo"
agora=$(date +%s)
if presente consulta-medicamentos-aws-gateway; then
  aws ssm put-parameter --name /demos/pronto/consultas --type String --overwrite --value "$agora" >/dev/null \
    && echo "demos-pronto: /demos/pronto/consultas gravado"
fi
aws ssm put-parameter --name /demos/pronto --type String --overwrite --value "$agora" >/dev/null
echo "demos-pronto: /demos/pronto gravado"
wait # o aviso do Murgas, se ainda estiver esperando
