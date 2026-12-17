//go:build integration

package integration

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
	"github.com/kumi-blocks/kiroku/internal/platform/bootstrap"
)

// TestBYOCInstallWithOneTenantFile is the single tenant install: the tenant registry is a tenants.json of one tenant
// (TENANCY_FEED=file), a schema of its own, and neither object storage nor a key port. The trail works; exports
// answer that they are unavailable and the key set is empty.
func TestBYOCInstallWithOneTenantFile(t *testing.T) {
	const base = "byoc"
	if err := migrateBase(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	solo := tenanttest.NewFixture("kiroku", 1)
	tenantsFile := filepath.Join(t.TempDir(), "tenants.json")
	if err := solo.WriteFile(tenantsFile); err != nil {
		t.Fatal(err)
	}
	cfg := bootstrap.Config{Registry: registry.Config{Feed: registry.FeedFile, File: tenantsFile}}
	reg, _, err := bootstrap.BuildTenantRegistry(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	tenant := solo.Tenants[0]
	if listed := reg.ListTenants(); len(listed) != 1 || listed[0].ID != tenant.ID {
		t.Fatalf("registry = %+v, want the one tenant of the file", listed)
	}
	gate, err := bootstrap.NewTenantGate(reg)
	if err != nil {
		t.Fatal(err)
	}
	k := startKiroku(t, options{base: base, resolver: gate})

	publish(t, tenant, "/kura", newKuraFact("kura.transaction.created.v1", "transaction", "tx-byoc", 1, `{"id":"tx-byoc","status":"posted"}`))
	entries := k.waitForEntries(tenant, "", 1)
	if entries[0].Action != "kura.transaction.created" {
		t.Fatalf("entry = %+v", entries[0])
	}
	if result := k.verify(tenant, domain.ChainChange); !result.OK {
		t.Fatalf("verify = %+v", result)
	}
	resp := k.call(tenant, http.MethodPost, "/kiroku/v1/exports", map[string]any{"format": "ndjson"})
	if resp.status != http.StatusConflict || !bytes.Contains(resp.body, []byte("KIROKU-0004")) {
		t.Fatalf("export without object storage: %d %s", resp.status, resp.body)
	}
	var keys httpapi.JWKSet
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/checkpoints/keys", nil, http.StatusOK, &keys)
	if len(keys.Keys) != 0 {
		t.Fatalf("keys = %+v", keys)
	}
	if resp := k.call(newTenant(), http.MethodGet, "/kiroku/v1/entries", nil); resp.status < http.StatusBadRequest {
		t.Fatalf("a tenant outside the file: status %d", resp.status)
	}
	var count int
	queryAdmin(t, &count, "SELECT count(*) FROM byoc_kiroku.entries WHERE tenant_id = $1", tenant.ID)
	if count != 1 {
		t.Fatalf("byoc schema holds %d entries of the tenant", count)
	}
}
