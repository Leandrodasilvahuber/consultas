#!/bin/bash
# EC2 demos (sob demanda): roda a cada minuto (demos-ocioso.timer). Conta as conexões novas nas portas
# das demos (80 Consultas, 8805 Murgas; 8080/8800/8804 sobraram de demos antigas) por uma regra de contagem do
# iptables; sem nenhuma por OCIOSO_MIN minutos (20), desliga a máquina (shutdown = stop na EC2).
# Não desliga nos primeiros 30 min, nem com um deploy do SSM em andamento.
# Antes de desligar grava /demos/desligando no SSM: a DemosFunction devolve as rotas do CloudFront
# para a página "Iniciando..." e só depois de AVISO_S segundos (tempo de propagar) a máquina para.
# Sem isso, durante a propagação parte dos visitantes caía no IP já liberado (erro 502/504).
# O backup do banco do Murgas roda no desligamento (unidade manuel-backup-desligar, repositório murgas,
# ExecStop antes de parar o app e a rede); aqui ele também roda antes do aviso, para não depender só dela.
set -euo pipefail
OCIOSO_MIN=${OCIOSO_MIN:-20} # era 40 até 21/12/2026 (economia de ~US$ 1,40/mês)
AVISO_S=${AVISO_S:-240}
export AWS_DEFAULT_REGION=us-east-1
PATH=/snap/bin:/usr/local/bin:$PATH
ESTADO=/run/demos-ocioso
# shellcheck disable=SC2054 # a vírgula separa as portas do multiport, não elementos do array
REGRA=(-p tcp -m multiport --dports 80,8080,8800,8804,8805 --syn -m comment --comment demos-acesso)
# regra antiga (sem a 8805, até 21/12/2026): sai, senão o Murgas não contaria como acesso
ANTIGA=(-p tcp -m multiport --dports 80,8080,8800,8804 --syn -m comment --comment demos-acesso)
while iptables -t mangle -D PREROUTING "${ANTIGA[@]}" 2>/dev/null; do :; done

iptables -t mangle -C PREROUTING "${REGRA[@]}" 2>/dev/null || iptables -t mangle -I PREROUTING "${REGRA[@]}"
pacotes=$(iptables -t mangle -L PREROUTING -v -x -n | awk '/demos-acesso/ {print $1; exit}')

agora=$(date +%s)
read -r ultimo_pacotes ultimo_acesso < "$ESTADO" 2>/dev/null || { ultimo_pacotes=0; ultimo_acesso=$agora; }
if [ "${pacotes:-0}" != "$ultimo_pacotes" ]; then ultimo_acesso=$agora; fi
echo "${pacotes:-0} $ultimo_acesso" > "$ESTADO"

ligada_ha=$(awk '{print int($1)}' /proc/uptime)
[ "$ligada_ha" -lt 1800 ] && exit 0
pgrep -f 'deploy/instalar.sh|ec2-deploy.sh|ssm-document-worker' >/dev/null && exit 0
if [ $((agora - ultimo_acesso)) -ge $((OCIOSO_MIN * 60)) ]; then
  logger -t demos-ocioso "sem acesso há ${OCIOSO_MIN} min: tirando do CloudFront e desligando em ${AVISO_S}s"
  if [ -x /usr/local/bin/manuel-backup-desligar.sh ]; then
    /usr/local/bin/manuel-backup-desligar.sh 2>&1 | logger -t demos-ocioso || true
  fi
  if aws ssm put-parameter --name /demos/desligando --type String --overwrite --value "$agora" >/dev/null; then
    sleep "$AVISO_S"
  else
    logger -t demos-ocioso "não gravou /demos/desligando; desligando direto (o evento stopping tira as rotas)"
  fi
  shutdown -h now
fi
