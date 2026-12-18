# platform-kiroku

Binário do Kiroku, a trilha de auditoria do cliente: por tenant, só de inserção e encadeada por hash. Ele lê os fatos dos produtos (Kura, Kagi, Kanri, Nagare) e os registros de acesso que o Collector põe em `kumi.access.v1`, grava cada um como entrada de uma das duas cadeias do tenant (`change` e `access`), assina o topo de cada cadeia uma vez por dia, arquiva os meses fechados em object storage com object lock e serve a leitura, a verificação e as exportações. As decisões estão no ADR 23.

| Deployment | `RUN_MODE` | O que roda |
|---|---|---|
| `platform-kiroku-api` | `api` | `/kiroku/v1/*` |
| `platform-kiroku-worker` | `worker`, `KIROKU_WORKERS=ingest,access,relay,checkpoint,archive,export,retention` | consumo dos fatos e dos acessos, relay do outbox, checkpoints, arquivo, exportações e retenção |

`RUN_MODE=all` roda API e workers no mesmo processo (dev e BYOC pequeno).

`make build`, `make test`, `make test-integration`, `make lint`, `make migrate-lint`, `make run`.

## Contrato

O contrato sai do código: as operações são registradas com huma em `internal/audit/httpapi` e os erros vêm do catálogo `kumi-core/errs` mais os `KIROKU-*` de `internal/errcodes`. `httpapi.ExportSpec()` gera o documento; dele saem a política de escopo, a classe `x-kumi-audit` de cada rota, o Swagger UI (`/kiroku/v1/docs`) e o snapshot `api/openapi/kiroku.v1.yaml`. `make openapi` regrava o snapshot; `TestCommittedSpecIsWhatTheCodeServes` falha se ele não for o que o código serve.

| Rota | Escopo |
|---|---|
| `GET /kiroku/v1/entries`, `GET .../entries/{entry_id}` | `kiroku:audit:read` (`x-kumi-audit: sensitive`) |
| `GET .../entries/{entry_id}/verify`, `POST /kiroku/v1/verify` | `kiroku:audit:verify` |
| `GET /kiroku/v1/checkpoints`, `GET .../checkpoints/keys` | `kiroku:audit:verify` |
| `POST /kiroku/v1/exports` | `kiroku:exports:write` |
| `GET .../exports/{export_id}`, `GET .../exports/{export_id}/content` | `kiroku:audit:read` |
| `GET /kiroku/v1/settings` | `kiroku:audit:read` |
| `PUT /kiroku/v1/settings` | `kiroku:settings:write` |

O bloco `x-kumi-scopes` na raiz do contrato (ADR 32) declara cada escopo com descrição, rótulo da página do console (`en` e `pt`) e marcas: `kiroku:exports:write` e `kiroku:settings:write` são `step_up` e entram no `tenant-admin` (a exceção da ADR 25 saiu, ADR 32 seção 2.4). Ele é a fonte do catálogo do Kagi e sai de `internal/audit/httpapi/scopes.go`; `TestScopeBlockDeclaresExactlyTheScopesTheRoutesRequire` reprova escopo usado sem declaração e escopo declarado sem rota.

As leituras da trilha também são auditadas: o router usa `auth.WithAccessAudit` com o gravador do `accessaudit` (produto `kiroku`).

## Integridade

- `record_hash = SHA-256("kiroku.v1\n" ‖ prev_hash ‖ "\n" ‖ JSON canônico ‖ "\n" ‖ data_hash)`. O JSON canônico tem as chaves ordenadas, números como decimal exato e strings escapadas como no RFC 8785. Datas em RFC 3339 UTC com nove casas.
- A tabela `entries` é particionada por mês de `recorded_at`. Um trigger recusa `UPDATE`, `DELETE` e `TRUNCATE` até do dono; só `purge_entries`, rodada pelo dono, apaga, e só do tenant da transação.
- O papel da aplicação e o dos jobs só têm `SELECT, INSERT` em `entries`, `checkpoints` e `archives`.
- Mês arquivado: `<tenant>/change/<aaaa-mm>.ndjson.gz` e `.manifest.json` em retenção COMPLIANCE por `archive_years`. O `first_prev_hash` de um manifesto é o `last_hash` do anterior.

## Configuração

| Variável | Padrão | Para |
|---|---|---|
| `KIROKU_WORKERS` | todos | workers deste processo |
| `KIROKU_TOPICS` | `kura.*.v1` e `kagi/kanri/nagare.audit.v1` | tópicos dos fatos |
| `KIROKU_ACCESS_TOPIC` | `kumi.access.v1` | registros de acesso em OTLP/JSON |
| `KAFKA_GROUP_SUFFIX` | | sufixo dos grupos `kiroku` e `kiroku-access` |
| `DATABASE_SCHEMA` | `kiroku` | base do schema: as tabelas ficam em `<base>_kiroku` |
| `DATABASE_APP_ROLE`, `DATABASE_JOBS_ROLE` | | para o `migrate`: recebem os `GRANT`; superuser, `BYPASSRLS` ou herdeiro do dono é recusado |
| `KIROKU_JOBS_DATABASE_URL` | | relay, checkpoint, archive e export; diferente do `DATABASE_URL` |
| `KIROKU_MAINTENANCE_DATABASE_URL` | | retention: o dono das tabelas, que purga e cria e apaga partições |
| `KIROKU_OBJECT_ENDPOINT`, `KIROKU_OBJECT_BUCKET`, `KIROKU_OBJECT_ACCESS_KEY`, `KIROKU_OBJECT_SECRET_KEY`, `KIROKU_OBJECT_SECURE`, `KIROKU_OBJECT_REGION` | | S3 compatível com object lock (minio-go). Sem eles, archive, purga de mudanças e exportações ficam desligados |
| `KEYS_PROVIDER`, `KEYS_*` | | porta de chaves (`local` ou `vault`) do anel `kiroku-checkpoint`. Sem ela, os checkpoints não são assinados |
| `AUDIT_ACCESS_READS` | `off` | política de leitura do próprio Kiroku: `kiroku` lê `kiroku.settings.v1` |
| `TENANCY_FEED` | | `kafka` ou `file` (BYOC com um tenant) |

O pipeline de referência do Collector para `kumi.access.v1` está em `deploy/otel-collector/access-pipeline.yaml`.
