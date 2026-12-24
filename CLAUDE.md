# This file

Only commands, code conventions and traps that the code does not show. What the product does, and why, goes in
`docs/domain-rules.md` or in an ADR, never here. Read `docs/domain-rules.md` before changing behavior. A new line here
must name something an agent would get wrong without it.

# Commands

- Every push to `develop` that changes more than Markdown needs `make pre-push` green, after `git pull --rebase`. If `develop` moved during the run, rebase, and repeat it only when the new commits touch code that your change uses or changes. It runs what the CI runs plus the Docker suites. The CI does not run those, so a push without it can break `develop` with no red check. Never add a `push` or `pull_request` trigger to `integration.yml`: Actions minutes are limited.
- `make contract-gate` (in `pre-push`) refuses a commit that breaks the contract without a reason. Say it in the last lines of that commit's message, as `Api-Breaking: <reason>`, and never only to get past the check: first ask whether the break was meant.
- `make vuln` (govulncheck) and `make secrets` (gitleaks on the commits out of `develop`) are part of `pre-push`. In a container that blocks vuln.go.dev, build the database from the module `golang.org/x/vulndb` (`cmd/indexdb` over `data/osv`) and set `VULN_DB=file://<dir>`. A false positive of gitleaks gets `gitleaks:allow` on its line.
- Build and unit tests: `make build`, `make test`. One test: `go test ./internal/audit/domain -run TestName`.
- Lint: `make lint` (gofmt, vet, golangci-lint with the `integration` tag, squawk on `migrations/kiroku`, and `api-lint` from `kumi-apitools`).
- Integration (Docker, Testcontainers: Postgres, Redpanda and MinIO): `make test-integration`.
- Contract: `make openapi` rewrites `api/openapi/kiroku.v1.yaml` and the access matrix `api/openapi/kiroku.v1.access.csv`. `TestCommittedSpecIsWhatTheCodeServes` fails when it is stale.
- Run locally: `make run` (`KUMI_ENV=local`, `KUMI_CONFIG_DIR=config`, needs `KUMI_DEV_HOST`).

# Conventions

- The contract is code-first with huma in `internal/audit/httpapi`. Run `make openapi` after any route change and commit the YAML. Never edit it by hand.
- Scopes are declared in `internal/audit/httpapi/scopes.go` (`x-kumi-scopes`, ADR 32). Every route needs exactly one declared scope. Each has its `callers` and `tenant` (ADR 42). `kumi-auth` decides who calls: never compare the tenant, the client or the amr of a token in a handler (`TestOnlyKumiAuthTellsCallersApart`). A change that widens the matrix needs a reason in the commit.
- Error codes are `KIROKU-*` in `internal/errcodes`, on top of the `kumi-core/errs` catalog.
- Never change the hash input format (`kiroku.v1`): every existing chain would stop verifying.
- Migrations go through squawk. A `-- squawk-ignore` needs a `-- reason: ...` line right above it.

# Gotchas

- `entries` refuses `UPDATE`, `DELETE` and `TRUNCATE` by trigger, even for the owner. Only `purge_entries`, run by the owner, deletes. Tests and fixes must not try to rewrite rows.
- Three database roles: the app (`DATABASE_URL`), the jobs (`KIROKU_JOBS_DATABASE_URL`) and the owner (`KIROKU_MAINTENANCE_DATABASE_URL`). `migrate` refuses an app or jobs role that is superuser, has `BYPASSRLS` or inherits the owner.
- Tables live in the schema `<DATABASE_SCHEMA>_kiroku`, not in `DATABASE_SCHEMA` itself.
- The archive bucket must have object lock and encryption at rest, or the process refuses it. A local MinIO without KMS needs `STORAGE_REQUIRE_ENCRYPTION=false`.
- Ingest errors have three ways out: `command.IsRefused` goes to the dead letter topic at once, `inbox.IsPassing` waits for the database for ever (`consumer.PatientDeduper`, both of `kumi-events`), anything else gets five tries and then the dead letter topic. Classify by SQLSTATE or typed error, never by text. A row without a partition is a `23514` without a constraint name, and it is passing.
- `domain.BuildEntry` cleans the draft before it hashes it. A new text field of a producer needs a limit in `cleanDraft`.
- `make api-lint` includes `mk/api.mk` from `../tools/kumi-apitools`, or clones the tools repo into `~/.cache/kumi/tools` on first use.
- `config/local.env` binds `:8160`, the same port as Mado's local profile, and both use `ADMIN_ADDR=:8161`.

# Code rules

- A missing fact is fixed in the outbox of the service that publishes it, not inferred here.
- Take the tenant of an ingested fact from the event envelope, not from the registry gate.
- A new per-tenant loop goes in the supervisor's list and asks `Trail.IsOn`, never `Admits` with the current time.
