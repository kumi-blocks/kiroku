package httpapi

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-openapi/go/apierr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/query"
	"github.com/kumi-blocks/kiroku/internal/errcodes"
)

const (
	SecurityScheme = "bearerAuth"
	RoutePrefix    = "/kiroku/v1"
	surfaceKey     = "x-kumi-surface"
	surfaceQuery   = "query"
	surfaceWrite   = "write"
	auditKey       = "x-kumi-audit"

	scopeAuditRead     = "kiroku:audit:read"
	scopeAuditVerify   = "kiroku:audit:verify"
	scopeExportsWrite  = "kiroku:exports:write"
	scopeSettingsWrite = "kiroku:settings:write"
)

var auditTracer = otel.Tracer("github.com/kumi-blocks/kiroku/internal/audit/httpapi")

const apiDescription = "The audit trail of Kiroku: who did what in every Kumi service, per tenant, append only and chained by hash.\n\n" +
	"## Tenant\n" +
	"The tenant comes only from the `tid` claim of the access token. It never appears in the path, the body or a header. " +
	"The scope of each operation is in its `security` requirement (`bearerAuth`).\n\n" +
	"## Entries and chains\n" +
	"Every entry belongs to one of the tenant's two chains: `change` (the facts of the services, successful or denied) and " +
	"`access` (denied requests and, by the read policy, successful reads). Each chain numbers its entries with `seq`, without " +
	"gaps, in the order they were recorded. `integrity.record_hash` is " +
	"`SHA-256(\"kiroku.v1\\n\" ‖ prev_hash ‖ \"\\n\" ‖ canonical JSON ‖ \"\\n\" ‖ data_hash)` in hex, where the canonical JSON has " +
	"the sorted keys `tenant_id`, `chain`, `seq`, `event_id`, `source`, `kind`, `action`, `target_type`, `target_id`, `actor_id`, " +
	"`actor_type`, `result`, `error_code`, `client_ip`, `trace_id`, `occurred_at`, `recorded_at` (RFC 3339, UTC, nine fraction " +
	"digits) and `details`. The `prev_hash` of the first entry is 64 zeros. `actor.label` is the current display name of the actor (never an email): it is not hashed and can be erased.\n\n" +
	"Of a service's resource, `details.changes` keeps before and after of the fields that are not personal and only " +
	"`{\"personal\": true}` for a personal field that changed. The first fact of a resource is a baseline (`details.baseline`).\n\n" +
	"## Verify and checkpoints\n" +
	"`POST /kiroku/v1/verify` recomputes every hash of a range and answers the first broken `seq` with the reason " +
	"(`hash_mismatch`, `broken_link`, `gap`). Once a day the head of each chain that moved is signed with ES256 (a compact JWS); " +
	"`GET /kiroku/v1/checkpoints/keys` is the JWK Set that verifies them.\n\n" +
	"## Retention, archive and exports\n" +
	"Changes stay `change_hot_days` (395 by default) in the hot trail and `archive_years` in monthly archives under object " +
	"lock; accesses stay `access_hot_days` (90). After a purge the chain goes on: the first hot entry links to the last hash " +
	"of the archived month before it. An export (`csv` or `ndjson`) is written in the background and kept 7 days.\n\n" +
	"## Turning the trail off\n" +
	"Kiroku is an extension the customer turns on and off in Kanri. While it is off, only what Kanri records and what a Kumi " +
	"operator does to the tenant enter the trail; the rest of that period is never recovered. What is already recorded stays " +
	"open to read, verify and export, under the same retention, and an export can take up to an hour. Changing the settings " +
	"answers `403` `KUMI-0018`. The first fact of a resource after the trail is back on is a baseline.\n\n" +
	"## Errors\n" +
	"All errors are `application/problem+json` (RFC 9457). Decide by `code`, never by `title` or `detail`. Each operation " +
	"lists the codes it can return in `x-kumi-error-codes`."

type UseCases struct {
	ListEntries     *query.ListEntries
	GetEntry        *query.GetEntry
	VerifyEntry     *query.VerifyEntry
	VerifyChain     *query.VerifyChain
	ListCheckpoints *query.ListCheckpoints
	ListKeys        *query.ListSigningKeys
	CreateExport    *command.CreateExport
	GetExport       *query.GetExport
	OpenExport      *query.OpenExportContent
	GetSettings     *query.GetSettings
	UpdateSettings  *command.UpdateSettings
}

type AuditRoutes struct {
	useCases UseCases
	logger   *slog.Logger
}

func NewAuditRoutes(useCases UseCases, logger *slog.Logger) *AuditRoutes {
	return &AuditRoutes{useCases: useCases, logger: logger}
}

// NewConfig turns off the docs, spec and schema routes of huma (kumi-openapi apidocs serves them) and the $schema
// link in bodies. The routes keep the /kiroku prefix, so the server is the edge host alone (ADR 12).
func NewConfig() huma.Config {
	config := huma.DefaultConfig("Kumi Audit API", "1.0.0")
	config.Info.Description = apiDescription
	config.Info.License = &huma.License{Name: "Proprietary", Identifier: "LicenseRef-Proprietary"}
	config.Info.Contact = &huma.Contact{Name: "Kumi", URL: "https://kumi.dev"}
	config.Servers = []*huma.Server{{URL: "https://api.kumi.dev", Description: "Edge"}}
	config.Components.SecuritySchemes = map[string]*huma.SecurityScheme{
		SecurityScheme: {Type: "http", Scheme: "bearer", BearerFormat: "JWT", Description: "The `tid` claim selects the tenant."},
	}
	config.Tags = []*huma.Tag{
		{Name: "entries", Description: "The audit trail of the tenant."},
		{Name: "integrity", Description: "Verification of the chains and their signed checkpoints."},
		{Name: "exports", Description: "Files of the entries a filter selects."},
		{Name: "settings", Description: "The tenant's read policy, stream and retention."},
	}
	config.Extensions = map[string]any{scopesKey: declaredScopes}
	config.DocsPath = ""
	config.OpenAPIPath = ""
	config.SchemasPath = ""
	config.CreateHooks = nil
	return config
}

// ListChain is what every route can answer: the kumi-auth, kumi-tenancy and runtime chain. KUMI-0018 is not in it: only
// the change of settings asks for the extension on (ADR 41 section 4).
func ListChain() []errs.Definition {
	return apierr.DefaultChain()
}

// NewAPI registers every operation on mux.
func NewAPI(mux humago.Mux, routes *AuditRoutes) huma.API {
	huma.DefaultArrayNullable = false
	api := humago.New(mux, NewConfig())
	apierr.Install(api, errcodes.ListCatalog(), apierr.WithChain(ListChain()...))
	routes.Register(api)
	return api
}

// ExportSpec is the OpenAPI document the service serves, in YAML: the routes are registered on a mux that is thrown
// away. The openapi subcommand prints it, the route policy is built from it and the docs page serves it.
func ExportSpec() ([]byte, error) {
	return NewAPI(http.NewServeMux(), NewAuditRoutes(UseCases{}, slog.New(slog.DiscardHandler))).OpenAPI().YAML()
}

func (h *AuditRoutes) Register(api huma.API) {
	register(api, h, sensitive(defineQuery("listEntries", "/entries", "List the entries of the trail", "entries", scopeAuditRead, errs.InvalidCursor)), h.listEntries)
	register(api, h, sensitive(defineQuery("getEntry", "/entries/{entry_id}", "Get an entry", "entries", scopeAuditRead, errs.NotFound)), h.getEntry)
	register(api, h, sensitive(defineQuery("verifyEntry", "/entries/{entry_id}/verify", "Verify the hash of an entry and its link to the one before", "integrity", scopeAuditVerify, errs.NotFound)), h.verifyEntry)
	register(api, h, defineCommand(http.MethodPost, "verifyChain", "/verify", "Verify a range of a chain", "integrity", scopeAuditVerify,
		"Recomputes every hash from `from_seq` to `to_seq` (the head when absent) and checks every link. `ok` false names the first "+
			"broken `seq` and the reason. A range that starts before the hot part starts from the last hash of the archived month "+
			"before it, named in `archive`.", http.StatusOK), h.verifyChain)
	register(api, h, defineQuery("listCheckpoints", "/checkpoints", "List the signed checkpoints of a chain", "integrity", scopeAuditVerify, errs.InvalidCursor), h.listCheckpoints)
	register(api, h, defineQuery("listCheckpointKeys", "/checkpoints/keys", "The public keys that verify the checkpoints", "integrity", scopeAuditVerify), h.listCheckpointKeys)
	register(api, h, defineCommand(http.MethodPost, "createExport", "/exports", "Export the entries a filter selects", "exports", scopeExportsWrite,
		"Answers at once with a `pending` export; poll `GET /kiroku/v1/exports/{export_id}` until it is `ready`. The file is kept 7 days. "+
			"With the trail off it can take up to an hour. "+
			"An installation without object storage answers `409` `KIROKU-0004`.", http.StatusAccepted, errcodes.ExportsUnavailable), h.createExport)
	register(api, h, defineQuery("getExport", "/exports/{export_id}", "Get the state of an export", "exports", scopeAuditRead, errs.NotFound), h.getExport)
	registerContent(api, h, sensitive(defineQuery("getExportContent", "/exports/{export_id}/content", "Download an export", "exports", scopeAuditRead,
		errs.NotFound, errcodes.ExportNotReady, errcodes.ExportExpired, errcodes.ExportsUnavailable)))
	register(api, h, defineQuery("getSettings", "/settings", "Get the audit settings of the tenant", "settings", scopeAuditRead), h.getSettings)
	register(api, h, defineCommand(http.MethodPut, "updateSettings", "/settings", "Change the audit settings of the tenant", "settings", scopeSettingsWrite,
		"Only the fields sent change. The read policy reaches every service in seconds through `kiroku.settings.v1`; the change "+
			"itself is an entry of the tenant's trail with before and after. Retention has floors: `change_hot_days` at least 30, "+
			"`access_hot_days` from 1 to 395, `archive_years` from 1 to 10. With the trail off it answers `403` `KUMI-0018`.", http.StatusOK,
		errcodes.InvalidSettings, errs.ExtensionDisabled), h.updateSettings)
}

func defineQuery(id, path, summary, tag, scope string, declared ...errs.Definition) huma.Operation {
	return buildOperation(http.MethodGet, id, path, summary, "", tag, scope, surfaceQuery, http.StatusOK, declared)
}

func defineCommand(method, id, path, summary, tag, scope, description string, status int, declared ...errs.Definition) huma.Operation {
	return buildOperation(method, id, path, summary, description, tag, scope, surfaceWrite, status, declared)
}

func buildOperation(method, id, path, summary, description, tag, scope, surface string, status int, declared []errs.Definition) huma.Operation {
	return apierr.Declare(huma.Operation{
		OperationID:   id,
		Method:        method,
		Path:          RoutePrefix + path,
		Summary:       summary,
		Description:   description,
		Tags:          []string{tag},
		DefaultStatus: status,
		Security:      []map[string][]string{{SecurityScheme: {scope}}},
		Extensions:    map[string]any{surfaceKey: surface},
	}, declared...)
}

// sensitive marks a read of the trail itself: reading who did what is audited too (ADR 23 section 11).
func sensitive(op huma.Operation) huma.Operation {
	op.Extensions[auditKey] = auth.AuditSensitive
	return op
}

func register[I, O any](api huma.API, h *AuditRoutes, op huma.Operation, handler func(context.Context, *I) (*O, error)) {
	huma.Register(api, op, func(ctx context.Context, in *I) (*O, error) {
		ctx, span := auditTracer.Start(ctx, "handler."+op.OperationID, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		out, err := handler(ctx, in)
		if err != nil {
			h.logFailure(ctx, op.OperationID, err)
		}
		return out, err
	})
}

func (h *AuditRoutes) logFailure(ctx context.Context, operation string, err error) {
	if kerr, ok := errs.As(err); ok && kerr.Definition().Status < http.StatusInternalServerError {
		return
	}
	h.logger.ErrorContext(ctx, "request failed", "operation", operation, "error", err)
}
