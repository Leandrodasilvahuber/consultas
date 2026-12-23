# Consultas · Farmácia & Clínica: POC event-driven (LocalStack)

Demo **mínima e 100% fake** (pagamento, telemedicina, NF e transportadora são simulados) de um sistema de
consulta → receita → venda → pedido → pagamento → NF → entrega, com microserviços Node.js orientados a eventos,
rodando localmente na LocalStack.

## Subir

```bash
npm install            # dev deps (lint/test) + lockfile
docker compose up -d --build
bash scripts/e2e.sh    # fluxo ponta a ponta
bash scripts/chaos-experiments.sh   # laboratório de caos via CLI
bash scripts/chaos-outbox.sh        # só o experimento do outbox (réplica morre entre o commit e o publish)
node scripts/chaos-slo.mjs          # caos estatístico: N compras em paralelo por cenário, invariantes + SLO
```

**Atalho na área de trabalho (Linux/GNOME):** `bash scripts/install-desktop.sh` cria o ícone "Consultas · Farmácia & Clínica (LocalStack)".
Ele sobe a stack, espera ficar pronta e abre o backoffice. Clique com o botão direito para "Parar a stack" ou "Abrir backoffice".
Também dá para usar `scripts/start.sh` e `scripts/stop.sh` direto.

> A primeira subida demora: o bootstrap da LocalStack leva alguns minutos e o build do Strapi também.

| URL                          | O quê                                                                     |
| ---------------------------- | ------------------------------------------------------------------------- |
| http://localhost:8080/       | Landing de **consultas** (consulta → receita → compra)                    |
| http://localhost:8080/loja/  | Landing da **farmácia** (ordem inversa: medicamento → receita → consulta) |
| http://localhost:8080/admin/ | Backoffice: Médico, Paciente, Estoque, Expedição, Operações, Lab. de Caos |
| http://localhost:1337/admin  | Strapi (CMS das landings)                                                 |
| http://localhost:8081        | Zabbix (Admin / zabbix)                                                   |
| http://localhost:4566        | LocalStack                                                                |

## Arquitetura

```
landing/admin ─► nginx gateway (LB + retry em outra réplica) ─► serviços HTTP (2 réplicas cada)
                                                                    │ estado + evento na mesma transação
                                                                    ▼
                                                     DynamoDB (tabela do serviço + cm-outbox)
                                                                    │ relay do outbox (lease por evento)
                                                                    ▼
                                      EventBridge (cm-bus) ── regras ──► SQS por serviço (+DLQ) ──► consumidores
                                                                    └──► cm-audit-q ──► admin (event store / traces)
```

| Serviço       | Responsabilidade                                   | Consome                                                                          |
| ------------- | -------------------------------------------------- | -------------------------------------------------------------------------------- |
| `cadastro`    | clientes, colaboradores, fornecedores              | —                                                                                |
| `agendamento` | agenda consulta e dispara cobrança                 | PaymentApproved/Declined                                                         |
| `consulta`    | sala online (fake) e finalização pelo médico       | AppointmentConfirmed                                                             |
| `receita`     | emite receita (validade 180 dias)                  | ConsultationCompleted                                                            |
| `venda`       | catálogo + checkout **validado contra a receita**  | PrescriptionIssued (projeção), StockUnavailable/PaymentDeclined (devolve a cota) |
| `estoque`     | saldo, reserva atômica, compensação (saga)         | OrderPlaced, PaymentDeclined                                                     |
| `pedido`      | ciclo de vida do pedido (máquina de estados)       | OrderPlaced, Stock*, Payment*, Invoice*, Shipment*                               |
| `pagamento`   | gateway fake (valor terminado em ,13 é recusado)   | AppointmentRequested, OrderCreated                                               |
| `nf-worker`   | emissão **assíncrona** de NF fake (worker de fila) | OrderPaid                                                                        |
| `entrega`     | separação/despacho/entrega (transportadora fake)   | InvoiceIssued                                                                    |
| `admin`       | operações, observabilidade e laboratório de caos   | todos (fila de auditoria)                                                        |

Saga da compra: `OrderPlaced → StockReserved → OrderCreated → PaymentApproved → OrderPaid → InvoiceIssued →`
(expedidor despacha) `ShipmentDispatched → ShipmentDelivered`. Falta de estoque ou pagamento recusado levam o
pedido a `CANCELLED`: o estoque é devolvido e a cota da receita também (a `venda` marca o pedido como liberado numa
transação com a trava otimista da receita, então um evento repetido não devolve duas vezes).

**NF é o ponto sem volta da saga (pivot).** Antes da NF a saga pode compensar; depois dela, só segue em frente.
Quem decide se um pedido pago ainda pode ser cancelado é o serviço de NF, numa transação: ou a NF existe e o pedido
segue, ou a emissão fica bloqueada para sempre e só então a saga compensa. Por isso nunca existe pedido cancelado
com NF emitida ou já despachado.

- **SEFAZ rejeitou** (fake: endereço com `REJEITA-NF`, como o valor terminado em `,13` no pagamento): o serviço de NF
  bloqueia a emissão e publica `InvoiceRejected`, e a saga compensa na hora.
- **Prazo da saga** (`services/pedido/src/reconcile.js`): um evento pode esgotar as tentativas e o pedido ficar parado.
  O reconciliador consulta os pedidos parados além do prazo (`SAGA_STEP_TIMEOUT_S`, padrão 150s, acima do orçamento de
  retry) pelo índice `byStatus` (status + updatedAt), sem varrer a tabela, e primeiro **reenvia** o último comando
  (`OrderCreated` ou `OrderPaid`, até `SAGA_MAX_REDRIVES` vezes). Os consumidores são idempotentes: quem já fez a sua
  parte só reemite o resultado. Se ainda assim não andar:
  - **antes do pagamento** (`AWAITING_STOCK` / `AWAITING_PAYMENT`): ainda não existe `OrderPaid`, então nenhuma NF
    pode sair, e a saga compensa direto;
  - **pago** (`PAID`): o pedido **não** cancela sozinho. Ele envia `OrderCancellationRequested` ao serviço de NF, que
    responde `InvoiceBlocked` (sem NF: aí a saga compensa) ou reemite `InvoiceIssued` (NF já emitida: o pedido segue).
    Enquanto o serviço de NF não responde, o pedido continua `PAID`, aparece no painel e no Zabbix, e o pedido de
    cancelamento é reenviado a cada prazo.
- **Compensação** (`CANCELLED` + `OrderCancelled`): o estoque devolve a reserva, a venda devolve a cota da receita e o
  pagamento **estorna** (`PaymentRefunded`). O estorno é à prova de corrida: o cancelamento só grava a marca se não
  houver cobrança aprovada, e a cobrança confere a marca na mesma transação. Se a cobrança for aprovada no meio, o
  evento volta para a fila e o retry estorna. A entrega também confere a marca antes de criar um envio (proteção
  extra).
- Todas as ações do reconciliador são condicionadas ao estado lido e à tentativa (`reconcileAttempts`), com eventId
  derivado de pedido + estado + tentativa: várias réplicas rodando o reconciliador não duplicam nada.
- `INVOICED` (esperando o expedidor) e `SHIPPED` (transportadora) já passaram do pivot e não entram no prazo.

## Ambientes (dev e prod) e CI/CD

|                                        | **dev**                     | **prod**                           |
| -------------------------------------- | --------------------------- | ---------------------------------- |
| Branch                                 | `dev`                       | `prod`                             |
| Arquivo                                | `env/dev.env`               | `env/prod.env`                     |
| Projeto compose                        | `consulta-medicamentos-dev` | `consulta-medicamentos-prod`       |
| Réplicas por serviço                   | 1                           | 2 (redundância)                    |
| Zabbix                                 | desligado                   | ligado (profile `observabilidade`) |
| Gateway / Strapi / LocalStack / Zabbix | 8080 / 1337 / 4566 / 8081   | 9080 / 9337 / 5566 / 9081          |
| Deploy                                 | automático                  | automático, e publica na EC2 demos |

Os dois ambientes podem rodar ao mesmo tempo na mesma máquina, porque o nome do projeto e as portas são diferentes.

```bash
bash scripts/deploy.sh dev     # sobe dev com build local + smoke test e2e
bash scripts/deploy.sh prod    # idem para prod
bash scripts/stop.sh prod      # para um ambiente
IMAGE=ghcr.io/leandrodasilvahuber/consultas:prod bash scripts/deploy.sh prod   # usa a imagem publicada
```

**Fluxo:** feature → PR para `dev` → merge (deploy em dev) → PR `dev` → `prod` (ou `git push origin dev:prod`) → verificação em prod → **Actions → CD → Run workflow** na branch `prod` → no ar.

- **Publicação no ar:** só pelo Run workflow na branch `prod`. Com o prod verificado, o job `publicar` do CD roda `deploy/enviar-ssm.sh` e publica na EC2
  demos (leandrohuber.freeddns.org/consultas). A credencial é temporária, por OIDC: o papel `consultas-github-deploy`
  (stack de `deploy/github-deploy.yaml`) só pode ser assumido pela branch `prod`
  deste repositório. Ele só grava em `releases/` no bucket, manda comando SSM para aquela instância e lê o stack.

- **CI** (`.github/workflows/ci.yml`), em todo PR para `dev`/`prod` e, no push, chamada pelo CD: lint, prettier, testes, `npm audit`,
  `compose config` dos dois ambientes, hadolint, shellcheck e terraform validate. No push, gera a imagem
  **uma única vez** e publica no GHCR como `sha-<commit>`.
- **CD** (`.github/workflows/cd.yml`), em todo push para `dev`/`prod`: roda a CI e, se ela passar, escolhe o ambiente pela branch, sobe a LocalStack com a
  **mesma imagem** testada (sem rebuild), aplica o Terraform e roda o e2e. Se tudo passar, marca a imagem como `:dev`
  ou `:prod` (promoção). O push na `prod` para aqui; o Run workflow nela também publica.
- Os ambientes rodam na LocalStack dentro do runner do GitHub, que é efêmero. O CD funciona como um deploy de
  verificação: a stack sobe, é testada e o runner é descartado. Para rodar de forma contínua, use o
  `scripts/deploy.sh` com a tag `:dev` ou `:prod` na sua máquina.

### Sem duplicidade por duplo clique, outra aba ou outro app

A `Idempotency-Key` protege o retry da mesma requisição, mas dois envios do mesmo formulário (duplo clique,
outra aba, outro app) chegam com chaves diferentes. A garantia fica no backend, pela **chave natural** do negócio:

- **cadastro:** um cliente por CPF e um fornecedor por CNPJ (o id é derivado do documento);
- **agendamento:** uma consulta por cliente e horário (o id é derivado dos dois), então não existe segunda cobrança;
- **checkout:** um pedido em andamento por receita (`active#<receita>`, gravado na mesma transação do pedido). Um
  segundo checkout com a mesma receita responde 409 com o id do pedido em andamento, e a trava sai quando o pedido é
  entregue ou cancelado.

Os comandos do expedidor (despachar, confirmar entrega) avançam o envio numa transação condicionada ao status: dois
cliques ou duas abas gravam uma vez só, e repetir um comando já aplicado devolve o envio como está, sem erro.

### Disponibilidade e redundância

- **2 réplicas** por serviço no prod local (competing consumers na mesma fila SQS), limite de memória por container.
  Na EC2 de demos (`env/aws.env`) é **1 réplica**, para economizar: sem a redundância, uma réplica derrubada pelo
  laboratório para o serviço até voltar, e a saga só espera (filas, outbox e reconciliador retomam sem perda).
- **Gateway** com `proxy_next_upstream` (inclusive POST, que é seguro por causa da Idempotency-Key) e rate limit.
- **Reentrega com backoff exponencial e jitter** (1s, 2s, 4s, 8s, depois 10s; metade fixa + metade aleatória, para as
  réplicas não tentarem todas juntas depois de uma queda) e **DLQ** depois de 15 tentativas (`maxReceiveCount=15`,
  ~2 min de falha), com redrive pelo painel.
- **Erro permanente vai direto para a DLQ**: mensagem inválida ou `PermanentError` (evento sem campo obrigatório,
  valor inválido) não gasta as 15 tentativas. Qualquer outro erro é tratado como transitório.
- **Outbox transacional** (`packages/shared/src/outbox.js`): nenhum serviço publica direto no EventBridge. O evento
  é gravado na tabela `cm-outbox` na **mesma `TransactWrite`** que muda o estado (pedido, cobrança, NF, receita...),
  então não existe "gravou e não publicou" (dual write). Um relay em cada réplica publica o que estiver pendente e
  apaga; um lease de 10s por evento impede duas réplicas de publicarem juntas e, se a réplica morrer, outra assume.
  Na AWS real o relay poderia ser DynamoDB Streams + EventBridge Pipes; aqui é polling, que roda na LocalStack community.
- **eventId determinístico**: deriva da origem (o evento recebido ou a `Idempotency-Key` do POST) + tipo + ordem.
  Um retry emite o **mesmo** eventId, então a entrega at-least-once do relay é absorvida pelo dedupe do consumidor.
  Os ids criados por POST (pedido, agendamento, cadastro) também derivam da chave: um retry depois de uma réplica
  morta encontra o mesmo pedido, em vez de criar outro.
- **Idempotência** em 2 níveis (`packages/shared/src/idempotency.js`):
  - HTTP: todo POST exige `Idempotency-Key`. Mesma chave devolve a mesma resposta; com a requisição ainda em andamento, devolve 409.
  - Consumidor: dedupe por `eventId` com escrita condicional no DynamoDB (atômico entre réplicas).
- **Lock com expiração** na idempotência: se uma réplica morre no meio do processamento, outra retoma depois de 30s, sem perder o evento.
- **Status monotônico** (`repo.advance`): eventos fora de ordem nunca regridem o pedido.
- Estoque nunca fica negativo e cada movimentação acontece uma vez só (`TransactWrite` com id determinístico).
- Receita com trava otimista (`version`): checkouts simultâneos não ultrapassam o limite prescrito. Graceful shutdown: o health responde 503 e o LB tira a réplica.
- **NF em EC2 escalável:** `infra/terraform` define o Launch Template, o ASG multi-AZ (2 a 6) e alarmes de profundidade da fila.
  O ASG é recurso Pro na LocalStack, então fica atrás de `-var enable_autoscaling=true` (ligue na AWS real).
  Localmente, `scripts/autoscale-nf.sh` escala `nf-worker` pela fila. Também dá para usar `docker compose up --scale nf-worker=N`.

### Observabilidade (Backoffice → Operações)

- **Filas & DLQ:** profundidade, mensagens em processamento, ver mensagem, redrive e descarte.
- **Transações:** o `traceId` atravessa HTTP → eventos → serviços (AsyncLocalStorage). A tela mostra a linha do tempo dos eventos e os logs correlacionados.
- **Recursos:** memória/CPU por container (Docker API) + heap, event loop p99 e contadores de eventos de cada app.
- **Inventário AWS:** tabelas DynamoDB (itens/bytes) e regras de roteamento do EventBridge.
- **Logs:** logs JSON agregados de todos os containers, com filtro por texto, traceId, serviço e nível.
- **Zabbix:** o admin provisiona sozinho os hosts, os itens HTTP e os triggers: serviço fora do ar, DLQ > 0,
  **outbox parado** (evento há mais de 30s sem publicar) e **pedido parado além do prazo da saga**. O provisionamento
  é idempotente por item, então uma instalação antiga ganha os itens novos.
- **Saga e outbox no painel:** pedidos parados (`/api/admin/saga/stuck`), eventos pendentes no outbox e a idade do
  mais antigo.

### Laboratório de Caos (Backoffice → Lab. de Caos)

Hipótese de estado estável: _toda compra paga chega a ENTREGUE, sem perda de evento e sem duplicidade_.

- Falhas na aplicação (por serviço ou globais): latência, taxa de erro HTTP, taxa de erro no consumidor.
- Infraestrutura: kill, pause, stop ou restart de réplica, com recuperação automática.
- **Queda da AWS** (LocalStack pausada), **mensagens envenenadas** (devem cair na DLQ) e **rajada de NFs**.
- **Réplica morre entre o commit e o publish** (`relayCrashRate`): o processo sai logo depois de gravar e antes de
  publicar. O evento sobrevive no outbox e sai uma vez só; `scripts/chaos-outbox.sh` confere cada evento da compra
  no event store, uma cobrança e uma NF por pedido, e o outbox voltando a zero.
- Experimentos guiados, sonda E2E pelo navegador e diário de experimentos.
- **Resetar estoque (base de teste):** volta cada produto fake do catálogo para 20 unidades, com cada acerto
  registrado como movimentação (`POST /api/estoque/stock/reset`).

**Na AWS (`env/aws.env`) o laboratório fica desligado desde 21/12/2026 (`CHAOS_ENABLED=0`):** o admin responde 403
a toda ação de caos (`POST /api/admin/chaos*`), a tela mostra a faixa "Laboratório de caos desativado neste
ambiente" e o menu marca "(desativado)". A sonda E2E e o reset de estoque continuam. Nos ambientes locais (dev e
prod) ele segue ligado (o padrão é `CHAOS_ENABLED=1`).

**Nos ambientes locais: público de propósito, sem login, mas sem estourar o orçamento nem derrubar a demo de vez:**

- Todo caos se desfaz sozinho: container volta em até 2 min, AWS fora no máximo 60s, falha injetada expira em até
  10 min (`CHAOS_FAULT_TTL_S`). Um vigia no admin religa o que o laboratório derrubou e passou do prazo, mesmo que o
  admin tenha reiniciado no meio (o prazo fica gravado na tabela `cm-chaos`).
- Alvos de container: só os serviços da aplicação e o gateway. A LocalStack roda sem persistência (reiniciá-la
  apagaria a base da demo) e só entra pela "queda da AWS", que pausa sem perder nada.
- Limites para todos os visitantes juntos: no máximo 4 containers fora ao mesmo tempo (`CHAOS_MAX_DOWN`), intervalo
  mínimo entre rajadas (60s), quedas da AWS e envenenamentos. No gateway, as ações do laboratório e o reset somam no
  máximo 20 por minuto, no total e não por IP (atrás do CloudFront todo mundo chega com o IP da borda). Acima de
  qualquer limite o gateway responde 429 (antes, 503); os scripts (`scripts/lib/lab-http.sh`, `chaos-slo.mjs`)
  esperam e repetem com a mesma Idempotency-Key.
- As telas do backoffice param de consultar o servidor com a aba escondida ou após 15 min sem uso. Uma aba
  esquecida aberta não mantém a máquina de demos ligada, porque ela desliga por ociosidade.
- O relay do outbox desacelera para 5s quando não há nada pendente (o commit já dispara a publicação), o que tira
  carga constante de ~20 réplicas da máquina.
- Pedido pago parado esperando a NF reenvia o pedido de cancelamento a cada prazo, sem limite: só a NF pode
  decidir. O alarme `saga.stuck` do Zabbix é o caminho para uma pessoa olhar.

**Caos estatístico com SLO** (`node scripts/chaos-slo.mjs [cenário] --n 10`): cada cenário dispara N compras em
paralelo e separa duas verificações.

- **Invariantes (pass/fail):** toda compra termina no estado esperado, cada evento da compra é publicado uma vez, uma
  cobrança aprovada e uma NF por pedido entregue; nenhuma cobrança aprovada, nenhuma NF e nenhum envio por pedido
  cancelado; estoque = antes − entregues; nenhuma mensagem legítima na DLQ e o outbox esvazia.
- **Latência contra SLO:** p50/p95/p99/máx de checkout até pronto para expedição. O prazo máximo de espera vem do
  orçamento de retry (~115s de backoff + margem), não de um número escolhido no chute.

Cenários: `baseline`, `consumidor-40`, `latencia`, `relay-crash`, `perda-replica`, `nf-rejeitada` (compensa na hora),
`nf-fora` (NF fora além do orçamento de retry: DLQ + reconciliador, tudo entregue) e `nf-fora-longa` (NF fora além do
prazo de cancelamento: cada pedido termina entregue **ou** compensado, nunca no meio). O cliente refaz
requisições com a mesma Idempotency-Key (rede, 429, 5xx), como um cliente real. Sai com código 1 se alguma invariante
quebrar e 2 se só o SLO estourar.

### Áreas por perfil (demo sem autenticação)

- **Médico:** fila de consultas confirmadas, sala online e prescrição (produto + quantidade máxima).
- **Paciente:** agendamentos, link da sala, receitas (validade) e pedidos com andamento, NF e rastreio.
- **Estoquista:** saldo, alerta de estoque baixo, entrada por fornecedor/ajuste, pedidos bloqueados e movimentações.
- **Expedidor:** separação (picking com NF), despacho, em trânsito e entregues.

## Monorepo e CI/CD

```
packages/shared   lib comum: eventos, idempotência, tracing, caos, http, repo
services/*        microserviços (uma imagem Docker; SERVICE escolhe qual roda)
apps/landing-*    landings estáticas (conteúdo via Strapi, com fallback)
apps/admin        backoffice
apps/cms          Strapi v5
infra/            bootstrap LocalStack, gateway nginx, terraform (EC2/ASG), postgres
```

- `npm run validate`: ESLint + Prettier + testes (`node --test`).
- `.github/workflows/ci.yml`: validações estáticas (lint, format, testes, `npm audit`, `docker compose config`,
  hadolint, shellcheck, `terraform fmt/validate`).
- `.github/workflows/cd.yml`: sobe a stack na LocalStack, aplica o terraform e roda o E2E.

## Limitações (é POC)

- Sem autenticação/RBAC. NF, pagamento e vídeo são fake.
- Listagens usam `Scan` no DynamoDB.
- Não há outbox: se o `publish` falhar logo depois de gravar, o retry via Idempotency-Key resolve na maioria dos casos, mas não em todos.
- O admin acessa o `docker.sock`. Por isso todas as portas ficam presas em `127.0.0.1`.
- Postgres único para Strapi e Zabbix.
- O caos nunca afeta o próprio `admin`, para sempre ser possível desligá-lo.

> **Rodando junto com o projeto `cannabis-medicinal`:** o ambiente dev usa as mesmas portas dele (8080, 1337, 4566, 8081).
> Pare um antes de subir o outro, ou use o ambiente prod deste projeto (portas 9xxx).
