package bootstrap

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/authtest"

	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
	"github.com/kumi-blocks/kiroku/internal/platform/httpkit"
)

// newTestRouter is the API over reg without a database, an exports bucket or a key port: a request that reaches the
// database panics.
func newTestRouter(t *testing.T, reg *registry.Registry) http.Handler {
	t.Helper()
	gate, err := NewTenantGate(reg)
	if err != nil {
		t.Fatal(err)
	}
	settingsGate, err := NewSettingsGate(reg)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	router, err := NewAPIRouter(APIRouterConfig{
		Routes:   NewAuditRoutes(nil, settingsGate, nil, nil, clock.System(), logger),
		Verifier: authtest.NewVerifier(), Resolver: gate, DocsMode: httpkit.DocsProtected, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	return router
}

func callRouter(router http.Handler, tenantID ids.UUID, method, path, body, scope string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+authtest.Default().SignToken(authtest.Token{TenantID: tenantID, Scopes: []string{scope}}))
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

// TestEveryRouteRefusesWhoItsScopeDoesNotTake sends each refused request of the contract to every route (ADR 42).
func TestEveryRouteRefusesWhoItsScopeDoesNotTake(t *testing.T) {
	spec, err := httpapi.ExportSpec()
	if err != nil {
		t.Fatal(err)
	}
	policy, err := auth.NewRoutePolicyFromOpenAPI(spec, httpapi.SecurityScheme)
	if err != nil {
		t.Fatal(err)
	}
	undenied, err := authtest.FindUndeniedRoutes(newTestRouter(t, registry.New()), policy)
	if err != nil {
		t.Fatal(err)
	}
	for _, route := range undenied {
		t.Error(route)
	}
}

// TestOnlyKumiAuthTellsCallersApart keeps the rule of who calls in the scopes (ADR 42).
func TestOnlyKumiAuthTellsCallersApart(t *testing.T) {
	findings, err := authtest.FindCallerChecks("../..")
	if err != nil {
		t.Fatal(err)
	}
	for _, finding := range findings {
		t.Error(finding)
	}
}

// TestOnlyTheSettingsCloseWithTheTrailOff reads and exports with the trail off. The two open routes are the ones that
// answer without a database: the key set, and the export this installation has no bucket for.
func TestOnlyTheSettingsCloseWithTheTrailOff(t *testing.T) {
	reg := registry.New()
	off := buildTenantRecord(tenancy.KindSaaS, registry.Extension{})
	never := registry.Record{TenantID: ids.NewV7(), Version: 1, Status: tenancy.StatusActive, Extensions: map[string]registry.Extension{}}
	platform := buildTenantRecord(tenancy.KindPlatform, registry.Extension{AlwaysOn: true})
	byoc := buildTenantRecord(tenancy.KindBYOC, registry.Extension{AlwaysOn: true})
	for _, rec := range []registry.Record{off, never, platform, byoc} {
		reg.Apply(rec)
	}
	router := newTestRouter(t, reg)
	for _, rec := range []registry.Record{off, never, platform, byoc} {
		if got := callRouter(router, rec.TenantID, http.MethodGet, "/kiroku/v1/checkpoints/keys", "", "kiroku:audit:verify"); got.Code != http.StatusOK {
			t.Errorf("%s keys: %d %s", rec.Kind, got.Code, got.Body)
		}
		if got := callRouter(router, rec.TenantID, http.MethodPost, "/kiroku/v1/exports", `{"format":"csv"}`, "kiroku:exports:write"); !strings.Contains(got.Body.String(), "KIROKU-0004") {
			t.Errorf("%s export: %d %s", rec.Kind, got.Code, got.Body)
		}
	}
	for _, rec := range []registry.Record{off, never} {
		got := callRouter(router, rec.TenantID, http.MethodPut, "/kiroku/v1/settings", `{"access_reads":"none"}`, "kiroku:settings:write")
		if got.Code != http.StatusForbidden || !strings.Contains(got.Body.String(), "KUMI-0018") {
			t.Errorf("settings with the trail off: %d %s", got.Code, got.Body)
		}
	}
}
