# Kiroku

Binário do Kiroku (記録, registro), a trilha de auditoria do cliente: por tenant, só de inserção e encadeada por hash. É uma extensão, não um produto: vem com qualquer produto e o cliente liga e desliga (ADR 41). Ele lê os fatos dos serviços (Kura, Kagi, Kanri, Nagare) e os registros de acesso que o Collector põe em `kumi.access.v1`, grava cada um como entrada de uma das duas cadeias do tenant (`change` e `access`), assina o topo de cada cadeia uma vez por dia, arquiva os meses fechados em object storage com object lock (pela `kumi-storage`, ADR 33) e serve a leitura, a verificação e as exportações. As decisões estão nos ADRs 23 e 41.

## Objetivo

- Dar a cada tenant uma trilha de auditoria que ninguém altera: só inserção, cadeia de hash e checkpoint diário assinado.
- Juntar numa trilha só as mudanças (`change`) e as leituras (`access`) feitas em qualquer serviço.
- Guardar os meses fechados com object lock e servir leitura, verificação e exportação pela API.
- Publicar em `kiroku.entry.v1` as entradas dos tipos que o tenant pôs em `stream_kinds`, para o SIEM dele assinar pelo Nagare.

O Kiroku não decide o que é auditado: cada serviço publica os seus fatos `<produto>.audit.recorded.v1` pelo próprio outbox. No BYOC ele roda com `TENANCY_FEED=file` e sem Kanri (ADR 23, seção 14): instalado é ligado, e ele não confere licença (ADR 39).

| Deployment | `RUN_MODE` | O que roda |
|---|---|---|
| `platform-kiroku-api` | `api` | `/kiroku/v1/*` |
| `platform-kiroku-worker` | `worker`, `KIROKU_WORKERS=ingest,access,relay,checkpoint,archive,export,retention` | consumo dos fatos, dos nomes e dos acessos, relay do outbox, checkpoints, arquivo, exportações e retenção |

`RUN_MODE=all` roda API e workers no mesmo processo (dev e BYOC pequeno).

## Ligado e desligado

O registro de tenants traz os períodos em que cada cliente manteve a extensão ligada (`extensions.kiroku.windows`), ou `always_on` onde não há chave: o tenant da plataforma, a conta de um cliente BYOC e uma instalação BYOC. Ligar e desligar valem 2 minutos depois do pedido.

| Peça | Com a extensão desligada |
|---|---|
| Fatos | Vale o instante do evento (`ce_time`), não o da leitura: atraso e replay dão o mesmo resultado. O que é do intervalo só avança o offset, sem abrir transação |
| Exceção | Os fatos do Kanri (`kanri.audit.recorded.v1`) e os atos de um operador da Kumi (cabeçalho `kumi_operator`) entram sempre |
| Acessos (`kumi.access.v1`) | Descartados na chegada, sem exceção. O próprio Kiroku para de emitir os dele |
| Loops por tenant | Nenhum. Uma passada na virada e outra a cada `KIROKU_IDLE_INTERVAL` assinam, arquivam, exportam, publicam o outbox e purgam |
| API | Leitura, verificação e exportação abertas; uma exportação pode levar até uma hora. `PUT /kiroku/v1/settings` responde `403` `KUMI-0018` |

- Tenant desconhecido, registro velho ou no formato antigo (sem o bloco `extensions`): o evento entra. O erro custa trabalho, não perda. Os consumidores esperam a primeira carga do registro antes de entrar no grupo.
- O intervalo não se recupera. A cadeia não quebra: `seq` é dado na inserção. O primeiro fato de um recurso depois da volta é `baseline`, porque o último estado conhecido é de antes do período do evento.
- Os descartados somam em `kumi.events.refused`, com `kumi.extension=kiroku`.

## Nomes de pessoas e apps

A entrada guarda só o id do ator. O nome mora em `actor_labels`, fora do hash e do arquivo mensal, e é juntado na leitura (ADR 27). Por isso um nome novo corrige também as entradas antigas, inclusive as do Kura e as de acesso, cujos fatos não levam nome.

| De onde vem | Quem vence |
|---|---|
| Fato de auditoria (`actor_label`) | Só vale enquanto o provedor de identidade não disse nada sobre o ator |
| Diretório (`kagi.actor.labeled.v1`) | Vence o do fato. Entre dois do diretório, o `occurred_at` mais novo |
| Esquecimento (`kagi.actor.forgotten.v1`) | Vence todos, em qualquer ordem de chegada, e é definitivo |

- **Operador da Kumi:** o cliente vê o ato e o id de quem o fez, nunca o nome. Um fato com o bloco `operator` não traz nome, mesmo que o produtor o mande; a exportação e o `kiroku.entry.v1` levam o id e `details.operator.role`, e o console escreve "Kumi operator". Na trilha da plataforma, o nome vem do diretório.
- O esquecimento apaga o nome e deixa a linha como marca, só com o id. Sem ela, um fato atrasado ou reprocessado traria o nome de volta.
- O grupo `kiroku-directory`, no worker `ingest`, lê os tópicos do diretório. Eles entram **também com a trilha desligada**, senão quem a ligasse depois ficaria sem o nome de quem já existia. Param quando a remoção do tenant começa (ADR 44).
- **Depois de restaurar um backup**, volte o grupo `kiroku-directory` ao começo do tópico, com o worker parado: `rpk group seek kiroku-directory --to start`. Os esquecimentos posteriores ao backup são aplicados de novo.
- O nome entregue antes do esquecimento continua no que já saiu: exportações prontas, por até 7 dias no bucket, e `kiroku.entry.v1`, por até 7 dias no outbox e 7 no tópico, além da cópia do cliente.

## O que a ingestão recusa

Uma entrada ruim nunca segura as que vêm depois, e uma falha do banco nunca custa uma entrada. Vale para os fatos e para os acessos:

| Caso | O que acontece |
|---|---|
| Texto que o Postgres não guarda | O Kiroku não confia no produtor: NUL e UTF-8 inválido viram `U+FFFD`, e um texto longo é cortado e termina em `~` e parte do hash do original (`target_id` e caminho em 1024 bytes, nomes e ids em 255). O `record_hash` cobre o que foi gravado; o `data_hash`, o que chegou |
| Falha passageira (conexão, tempo esgotado, serialização, partição que falta) | O consumidor espera e tenta de novo, sem limite. A posição não avança. `kumi.events.waiting` conta quantos esperam |
| Dado que nunca vai entrar (ilegível, sem tenant ou sem id, recusado pelo Postgres por SQLSTATE 22, 54 ou `CHECK`) | Vai para a DLQ do grupo na primeira tentativa: `kiroku.dlq`, `kiroku-directory.dlq` ou `kiroku-access.dlq` |
| Erro desconhecido | Cinco tentativas, depois a DLQ |

- De uma mensagem de acessos, só o registro ruim vai para a DLQ, no formato do tópico. Liste e reprocesse com a CLI da `kumi-events`: `kumi-events dlq list -group kiroku-access` e `dlq replay`, que republica em `kiroku-access.retry`.
- Métricas, por `messaging.consumer.group.name`: `kumi.events.waiting` (à espera do banco agora), `kumi.events.failures` (tentativas gastas) e `kumi.events.dead_letters`. O log traz a origem e a causa, nunca a mensagem. Qualquer valor de `kumi.events.dead_letters` acima de zero pede atenção: é uma entrada fora da trilha.
- O processo cria `<grupo>.retry` (7 dias) e `<grupo>.dlq` (30 dias) antes de consumir, e deixa como estão os que existem. Com o broker sem criação automática, a falta deles pararia o consumidor na primeira entrada recusada.

## Contrato

O contrato sai do código: as operações são registradas com huma em `internal/audit/httpapi` e os erros vêm do catálogo `kumi-core/errs` mais os `KIROKU-*` de `internal/errcodes`. `httpapi.ExportSpec()` gera o documento; dele saem a política de escopo, a classe `x-kumi-audit` de cada rota, o Swagger UI (`/kiroku/v1/docs`) e o snapshot `api/openapi/kiroku.v1.yaml`. `make openapi` regrava o snapshot e a matriz de acesso; `TestCommittedSpecIsWhatTheCodeServes` falha se ele não for o que o código serve.

| Rota | Escopo |
|---|---|
| `GET /kiroku/v1/entries`, `GET .../entries/{entry_id}` | `kiroku:audit:read` (`x-kumi-audit: sensitive`) |
| `GET .../entries/{entry_id}/verify`, `POST /kiroku/v1/verify` | `kiroku:audit:verify` |
| `GET /kiroku/v1/checkpoints`, `GET .../checkpoints/keys` | `kiroku:audit:verify` |
| `POST /kiroku/v1/exports` | `kiroku:exports:write` |
| `GET .../exports/{export_id}`, `GET .../exports/{export_id}/content` | `kiroku:audit:read` |
| `GET /kiroku/v1/settings` | `kiroku:audit:read` |
| `PUT /kiroku/v1/settings` | `kiroku:settings:write` |

Quem pode chamar cada rota está no escopo dela (ADR 42): uma pessoa ou um app do tenant do token, e só sobre ele. A `kumi-auth` recusa os outros com 403 `KUMI-0004` e um token sem `kumi_caller` com 401 `KUMI-0002`. A matriz completa está em `api/openapi/kiroku.v1.access.csv`.

O bloco `x-kumi-scopes` na raiz do contrato (ADR 32) declara cada escopo com descrição, rótulo da página do console (`en` e `pt`), quem pode chamar (`callers`), sobre qual tenant (`tenant`, ADR 42) e marcas: `kiroku:exports:write` e `kiroku:settings:write` são `step_up` e entram no `tenant-admin` (a exceção da ADR 25 saiu, ADR 32 seção 2.4). A API impõe a marca (ADR 40): o token de uma pessoa sem MFA recebe `401` `insufficient_user_authentication`, e `TestEveryRouteRefusesWhoItsScopeDoesNotTake` reprova uma marca ignorada. Ele é a fonte do catálogo do Kagi e sai de `internal/audit/httpapi/scopes.go`; O processo não sobe com escopo usado sem declaração, escopo declarado sem rota ou declaração que fere as regras do ADR 42; `TestEveryRouteRefusesWhoItsScopeDoesNotTake` manda a toda rota um token de cada tipo de chamador, e `TestOnlyKumiAuthTellsCallersApart` reprova código que decide sozinho quem chama.

As leituras da trilha também são auditadas: o router usa `auth.WithAccessAudit` com o gravador do `accessaudit` (`kumi.product=kiroku`).

## Integridade

- `record_hash = SHA-256("kiroku.v1\n" ‖ prev_hash ‖ "\n" ‖ JSON canônico ‖ "\n" ‖ data_hash)`. O JSON canônico tem as chaves ordenadas, números como decimal exato e strings escapadas como no RFC 8785. Datas em RFC 3339 UTC com nove casas.
- A tabela `entries` é particionada por mês de `recorded_at`. Um trigger recusa `UPDATE`, `DELETE` e `TRUNCATE` até do dono; só `purge_entries`, rodada pelo dono, apaga, e só do tenant da transação.
- O papel da aplicação e o dos jobs só têm `SELECT, INSERT` em `entries`, `checkpoints` e `archives`.
- Mês arquivado: `<tenant>/change/<aaaa-mm>.ndjson.gz` e `.manifest.json` em retenção COMPLIANCE por `archive_years`. O `first_prev_hash` de um manifesto é o `last_hash` do anterior.

## Rodar

O perfil `local` (`config/local.env`) usa o Postgres e o Redpanda do ambiente de dev e precisa de `KUMI_DEV_HOST`. O banco e os grupos de consumo levam o sufixo `KUMI_DEV_USER`. Os tenants vêm de `config/tenants.json` (`TENANCY_FEED=file`), nos bytes que o `registry.EncodeFile` escreve; um teste confere. O processo sobe em `:8160`.

```sh
make run              # build, migrate up e o processo, com KUMI_ENV=local e KUMI_CONFIG_DIR=config
```

`make migrate` e `make migrate-status` rodam só as migrações. `make openapi` regrava `api/openapi/kiroku.v1.yaml` e a matriz `api/openapi/kiroku.v1.access.csv`. Sem bucket e sem porta de chaves, o arquivo, as exportações e os checkpoints ficam desligados.

## Testar

| Alvo | O que faz | Precisa de |
|---|---|---|
| `make test` | testes de unidade | |
| `make lint` | gofmt, `go vet`, golangci-lint, squawk nas migrações (`migrate-lint`) e o lint do contrato (`api-lint`, da `kumi-apitools` do repositório `tools`) | |
| `make test-integration` | integração em `tests/integration`, com Postgres, Redpanda e MinIO em Testcontainers | Docker |

O CI (`.github/workflows/ci.yml`) roda `make build lint test` em PR e em merge no `develop`. A integração roda pelo `integration.yml`, disparado à mão (`workflow_dispatch`).

Antes de todo push na `develop` que mude mais que Markdown, rode `make pre-push` com o Docker de pé, já com o `git pull --rebase` feito. Se a `develop` andar durante a rodada, faça o rebase e repita só quando os commits novos mexerem no código que a sua mudança usa ou altera. Ele roda o mesmo que o CI e mais as suítes que precisam de Docker (`make test-integration`). Essas o CI não roda, para poupar os minutos do Actions: o `integration.yml` só sobe à mão (`workflow_dispatch`). O `pre-push` também falha quando o código alcança uma vulnerabilidade publicada (`make vuln`, com o govulncheck) ou quando um commit novo traz um segredo (`make secrets`, com o gitleaks).

O `make contract-gate`, que o `pre-push` roda, compara o contrato com o da `develop` remota e recusa a quebra sem motivo. O motivo vai no fim da mensagem do commit que quebra: `Api-Breaking: <motivo>`.

## Configuração

| Variável | Padrão | Para |
|---|---|---|
| `KIROKU_WORKERS` | todos | workers deste processo |
| `KIROKU_TOPICS` | `kura.*.v1` e `kagi/kanri/nagare/mamori.audit.v1` | tópicos dos fatos |
| `KIROKU_ACCESS_TOPIC` | `kumi.access.v1` | registros de acesso em OTLP/JSON |
| `KAFKA_BROKERS` | | obrigatória na API (tópicos do Kagi) e nos workers que usam o Kafka |
| `AUTH_*` | | verificação do token (`kumi-auth/guard`) |
| `AUTH_REVOCATION_BROKERS`, `AUTH_REVOCATION_TOPIC`, `AUTH_REVOCATION_LOOKBACK` | `KAFKA_BROKERS`, `kagi.access.v1`, `20m` | tópico de revogação do Kagi e janela relida na partida. O tópico precisa existir: o `/readyz` só responde 200 depois de lê-lo |
| `KIROKU_DIRECTORY_TOPICS` | `kagi.actor.v1` | tópicos com o nome de pessoas e apps |
| `KAFKA_GROUP_SUFFIX` | | sufixo dos grupos `kiroku`, `kiroku-directory` e `kiroku-access` |
| `DATABASE_SCHEMA` | `kiroku` | base do schema: as tabelas ficam em `<base>_kiroku` |
| `DATABASE_APP_ROLE`, `DATABASE_JOBS_ROLE` | | para o `migrate`: recebem os `GRANT`; superuser, `BYPASSRLS` ou herdeiro do dono é recusado |
| `KIROKU_JOBS_DATABASE_URL` | | relay, checkpoint, archive e export; diferente do `DATABASE_URL` |
| `KIROKU_MAINTENANCE_DATABASE_URL` | | retention: o dono das tabelas, que purga e cria e apaga partições |
| `KIROKU_RETENTION_INTERVAL` | `1h` | intervalo da purga, das partições e da limpeza da inbox, que esquece um evento depois de 60 dias |
| `KIROKU_IDLE_INTERVAL` | `1h` | intervalo entre as passadas de um tenant com a extensão desligada |
| `KIROKU_ARCHIVE_BUCKET` | | bucket dos meses arquivados, com object lock e cifra em repouso (o processo recusa um sem eles). Sem ele, archive e purga de mudanças ficam desligados |
| `KIROKU_EXPORTS_BUCKET` | | bucket das exportações, sem lock e com cifra em repouso; outro que o do archive. Sem ele, `POST /exports` responde `409` `KIROKU-0004` |
| `STORAGE_PROVIDER`, `STORAGE_*` | | provedor dos dois buckets pela `kumi-storage` (ADR 33): `s3` (AWS S3, MinIO), `azure` ou `gcs`, e as variáveis do provedor no README da lib |
| `KEYS_PROVIDER`, `KEYS_*` | | porta de chaves (`local` ou `vault`) do anel `kiroku-checkpoint`. Sem ela, os checkpoints não são assinados |
| `RATELIMIT_DEFAULT_RPS`, `RATELIMIT_DEFAULT_BURST` | sem limite | taxa do tenant cujo contrato não define `rate`; a do contrato vale quando existe |
| `AUDIT_ACCESS_READS` | `off` | política de leitura do próprio Kiroku: `kiroku` lê `kiroku.settings.v1` |
| `TENANCY_FEED` | | `kafka` ou `file` (BYOC com um tenant) |
| `TENANCY_FEED_STALE_AFTER` | `90s` | idade em que o registro é dado como velho e a ingestão passa a aceitar tudo |

O pipeline de referência do Collector para `kumi.access.v1` está em `deploy/otel-collector/access-pipeline.yaml`.

### Buckets

As chaves ficam sob `<tenant>/` nos dois buckets: `<tenant>/change/<yyyy-mm>.ndjson.gz` e o `.manifest.json` do mês no do archive, `<tenant>/<export_id>` no das exportações. Cada objeto leva os metadados `kumi-tenant`, `kumi-class` (`kiroku-archive` ou `kiroku-exports`) e `kumi-sha256`. O archive nunca sobrescreve: um mês gravado antes de uma falha é aceito de novo se o hash bate, e recusado se não bate. A exportação expira em 7 dias pelo job; uma regra de ciclo de vida de 8 dias no bucket é a rede de segurança.

Num MinIO local:

```sh
mc mb --with-lock local/kiroku-archive
mc mb local/kiroku-exports
mc ilm rule add --expire-days 8 local/kiroku-exports
```

e `STORAGE_PROVIDER=s3`, `STORAGE_S3_ENDPOINT=http://<host>:9000`, `STORAGE_S3_PATH_STYLE=true`, `STORAGE_S3_REGION=us-east-1`, `STORAGE_S3_ACCESS_KEY`, `STORAGE_S3_SECRET_KEY`. Um MinIO sem KMS não cifra em repouso: `STORAGE_REQUIRE_ENCRYPTION=false` só nele, ou uma chave estática em `MINIO_KMS_SECRET_KEY` e `mc encrypt set sse-s3` em cada bucket, como faz o `miniotest` dos testes de integração.

## ADRs

- [23: Kiroku, a trilha de auditoria do cliente](https://github.com/kumi-blocks/architecture/blob/develop/adr/23-kiroku-trilha-de-auditoria-do-cliente.md)
- [25: Correções achadas no Kiroku: revogação, ator de app, produto contratado e rota](https://github.com/kumi-blocks/architecture/blob/develop/adr/25-correcoes-do-kiroku-revogacao-ator-de-app-produto-contratado.md)
- [27: Quem é a pessoa, no token e na trilha de auditoria](https://github.com/kumi-blocks/architecture/blob/develop/adr/27-quem-e-a-pessoa-no-token-e-na-trilha.md)
- [33: `kumi-storage`, object storage unificado](https://github.com/kumi-blocks/architecture/blob/develop/adr/33-kumi-storage-object-storage-unificado.md)
- [32: Escopos, profiles e áreas do console](https://github.com/kumi-blocks/architecture/blob/develop/adr/32-escopos-perfis-e-areas-do-console.md)
- [39: Licença emitida e guardada pelo Kanri](https://github.com/kumi-blocks/architecture/blob/develop/adr/39-licenca-emitida-e-guardada-pelo-kanri.md)
- [40: MFA recente imposta pela API](https://github.com/kumi-blocks/architecture/blob/develop/adr/40-mfa-recente-imposta-pela-api.md)
- [41: Nagare e Kiroku são extensões que o cliente liga e desliga](https://github.com/kumi-blocks/architecture/blob/develop/adr/41-nagare-e-kiroku-sao-extensoes.md)
- [07: Isolamento dos dados por tenant](https://github.com/kumi-blocks/architecture/blob/develop/adr/07-dados-isolamento-por-tenant.md)
- [08: Eventos e streaming](https://github.com/kumi-blocks/architecture/blob/develop/adr/08-eventos-e-streaming.md)
- [21: Fim do Hashira: tenants pelo Kanri e RLS nos produtos](https://github.com/kumi-blocks/architecture/blob/develop/adr/21-fim-do-hashira-tenants-pelo-kanri-e-rls-nos-produtos.md)
