package bootstrap

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kumi-blocks/libs/kumi-ratelimit/go/ratelimit"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"
)

const defaultBurst = 3

// TestTheRateOfTheContractReplacesTheDefault: the tenant as the gate admits it, so the rate is the one of the extension
// in the registry.
func TestTheRateOfTheContractReplacesTheDefault(t *testing.T) {
	for name, tc := range map[string]struct {
		rate *tenancy.Rate
		want int
	}{
		"no rate in the contract": {nil, defaultBurst},
		"below the default":       {&tenancy.Rate{RPS: 0.001, Burst: 1}, 1},
		"at the default":          {&tenancy.Rate{RPS: 0.001, Burst: defaultBurst}, defaultBurst},
		"above the default":       {&tenancy.Rate{RPS: 0.001, Burst: 2 * defaultBurst}, 2 * defaultBurst},
	} {
		t.Run(name, func(t *testing.T) {
			tenant := admitTenantWithRate(t, tc.rate)
			limit, closeLimiter, err := NewRateLimit(ratelimit.Config{Backend: ratelimit.BackendMemory, DefaultRPS: 1, DefaultBurst: defaultBurst}, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(closeLimiter)
			if got := countAllowed(t, limit, tenant); got != tc.want {
				t.Fatalf("requests allowed at once = %d, want %d", got, tc.want)
			}
		})
	}
}

func admitTenantWithRate(t *testing.T, rate *tenancy.Rate) tenancy.Tenant {
	t.Helper()
	fixture := tenanttest.NewExtensionFixture("kiroku", 1)
	id := fixture.Tenants[0].ID
	if err := fixture.ChangeRecord(id, func(rec *registry.Record) {
		extension := rec.Extensions["kiroku"]
		extension.Rate = rate
		rec.Extensions["kiroku"] = extension
	}); err != nil {
		t.Fatal(err)
	}
	gate, err := NewTenantGate(fixture.Registry)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := gate.Resolve(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return tenant
}

func countAllowed(t *testing.T, limit func(http.Handler) http.Handler, tenant tenancy.Tenant) int {
	t.Helper()
	handler := limit(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	allowed := 0
	for range 3 * defaultBurst {
		req := httptest.NewRequestWithContext(tenancy.WithTenant(t.Context(), tenant), http.MethodGet, "/", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code == http.StatusNoContent {
			allowed++
		}
	}
	return allowed
}
