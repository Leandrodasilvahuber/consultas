#!/usr/bin/env python3
"""Gera o template da EC2 temporária do CI (stack medicamentos-dev) a partir do deploy/aws.yaml.

O aws.yaml da prod fica intocado (mudar a Instance dele pode reiniciar ou recriar a EC2 demos); o dev
testa o mesmo conteúdo com poucas trocas, cada uma conferida (se o aws.yaml mudar de forma, isto falha):
  - nomes fixos com -dev (bucket, security groups, role e instance profile);
  - tag Name=demos-dev: fora da DemosFunction, do demos-ocioso da prod, do reaper e do kill switch;
  - sem a política inline "demos" (/demos/pronto, /demos/desligando e o PutObject dos backups do Murgas);
  - sem as VPC Origins (nenhum CloudFront aponta para a EC2 temporária);
  - autodestruição em 60 min (InstanceInitiatedShutdownBehavior=terminate + shutdown -h +60).
Uso: deploy/gerar-aws-dev.py [saída]   (padrão: stdout)
"""
import pathlib
import re
import sys

ORIGEM = pathlib.Path(__file__).with_name("aws.yaml")
s = ORIGEM.read_text(encoding="utf-8")


def troca(velho, novo):
    global s
    n = s.count(velho)
    if n != 1:
        sys.exit(f"gerar-aws-dev: esperava 1 ocorrência de {velho!r} no aws.yaml, achei {n}")
    s = s.replace(velho, novo)


troca("Stack: medicamentos (us-east-1).", "Stack: medicamentos-dev (EC2 temporária do CI, gerado por deploy/gerar-aws-dev.py).")
troca("BucketName: !Sub 'medicamentos-deploy-${AWS::AccountId}'", "BucketName: !Sub 'medicamentos-deploy-dev-${AWS::AccountId}'")
for grupo in ("huber-medicamentos", "demos-murgas"):
    troca(f"GroupName: {grupo}\n", f"GroupName: {grupo}-dev\n")
troca("RoleName: medicamentos-ec2-ssm\n", "RoleName: medicamentos-ec2-ssm-dev\n")
troca("InstanceProfileName: medicamentos-ec2-ssm\n", "InstanceProfileName: medicamentos-ec2-ssm-dev\n")
troca("- { Key: Name, Value: demos }", "- { Key: Name, Value: demos-dev }")
troca("      MetadataOptions: { HttpTokens: required }\n",
      "      MetadataOptions: { HttpTokens: required }\n      InstanceInitiatedShutdownBehavior: terminate\n")
troca("          #!/bin/bash\n          set -e\n",
      "          #!/bin/bash\n          set -e\n          # trava do CI: em 60 min desliga, e o desligamento apaga a EC2\n          shutdown -h +60\n")

# política inline "demos" do Ec2Role: do "      Policies:" até antes do Ec2InstanceProfile
m = re.search(r"      Policies:\n        - PolicyName: demos\n.*?(?=\n  Ec2InstanceProfile:)", s, re.S)
if not m:
    sys.exit("gerar-aws-dev: não achei a política inline 'demos' do Ec2Role")
s = s[: m.start()].rstrip("\n") + "\n" + s[m.end():]

# VPC Origins: do comentário delas até antes do Outputs
m = re.search(r"  # Conexões privadas do CloudFront com esta EC2.*?(?=Outputs:\n)", s, re.S)
if not m:
    sys.exit("gerar-aws-dev: não achei as VPC Origins")
s = s[: m.start()] + s[m.end():]

if len(sys.argv) > 1:
    pathlib.Path(sys.argv[1]).write_text(s, encoding="utf-8")
else:
    sys.stdout.write(s)
