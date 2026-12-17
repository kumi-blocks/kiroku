//go:build integration

package integration

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
)

func newFakeNow() *clock.Fake {
	return clock.NewFake(time.Now())
}

// TestTamperingIsFound changes, unlinks and deletes entries the way only the database's superuser can, with the
// trigger off, and verify names the first seq that no longer holds.
func TestTamperingIsFound(t *testing.T) {
	k := startKiroku(t, options{})
	table := k.base + "_kiroku.entries"
	cases := []struct {
		name   string
		tamper func(tenant tenancy.Tenant, entries []domain.Entry)
		want   httpapi.Break
	}{
		{"changed details", func(tenant tenancy.Tenant, _ []domain.Entry) {
			tamper(t, "UPDATE "+table+` SET details = '{"amount":"99999.00"}' WHERE tenant_id = $1 AND seq = 3`, tenant.ID)
		}, httpapi.Break{Seq: 3, Reason: domain.ReasonHashMismatch}},
		{"rewritten link", func(tenant tenancy.Tenant, entries []domain.Entry) {
			forged := entries[2]
			forged.PrevHash = domain.GenesisHash
			hash, err := domain.ComputeRecordHash(forged)
			if err != nil {
				t.Fatal(err)
			}
			tamper(t, "UPDATE "+table+" SET prev_hash = $2, record_hash = $3 WHERE tenant_id = $1 AND seq = 3", tenant.ID, forged.PrevHash, hash)
		}, httpapi.Break{Seq: 3, Reason: domain.ReasonBrokenLink}},
		{"deleted entry", func(tenant tenancy.Tenant, _ []domain.Entry) {
			tamper(t, "DELETE FROM "+table+" WHERE tenant_id = $1 AND seq = 2", tenant.ID)
		}, httpapi.Break{Seq: 2, Reason: domain.ReasonGap}},
		{"deleted tail", func(tenant tenancy.Tenant, _ []domain.Entry) {
			tamper(t, "DELETE FROM "+table+" WHERE tenant_id = $1 AND seq = 5", tenant.ID)
		}, httpapi.Break{Seq: 5, Reason: domain.ReasonGap}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tenant := newTenant()
			entries := k.recordChanges(tenant, newFakeNow(), 5, time.Second)
			if result := k.verify(tenant, domain.ChainChange); !result.OK {
				t.Fatalf("before tampering: %+v", result)
			}
			tc.tamper(tenant, entries)
			result := k.verify(tenant, domain.ChainChange)
			if result.OK || result.Broken == nil || *result.Broken != tc.want {
				t.Fatalf("verify = %+v, want break %+v", result, tc.want)
			}
		})
	}
}

// TestRolesCannotRewriteTheTrail runs UPDATE, DELETE and TRUNCATE on the application and jobs roles: neither has the
// privilege, and the trigger refuses the owner too.
func TestRolesCannotRewriteTheTrail(t *testing.T) {
	k := startKiroku(t, options{})
	tenant := newTenant()
	k.recordChanges(tenant, newFakeNow(), 2, time.Second)
	ctx := tenancy.WithTenant(context.Background(), tenant)
	for name, db := range map[string]*postgres.DB{"app": k.db, "jobs": k.jobs} {
		for _, statement := range []string{
			`UPDATE entries SET action = 'forged' WHERE seq = 1`,
			`DELETE FROM entries WHERE seq = 1`,
			`TRUNCATE entries`,
			`UPDATE checkpoints SET seq = 0`,
			`DELETE FROM archives`,
			`SELECT purge_entries('access', now())`,
		} {
			err := db.InTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
				_, err := tx.Exec(ctx, statement)
				return err
			})
			if err == nil || !strings.Contains(err.Error(), "permission denied") {
				t.Errorf("%s: %s: err = %v, want permission denied", name, statement, err)
			}
		}
	}
	pool := openPool(t, adminURL)
	for _, statement := range []string{
		`UPDATE ` + k.base + `_kiroku.entries SET action = 'forged'`,
		`DELETE FROM ` + k.base + `_kiroku.entries`,
	} {
		if _, err := pool.Exec(context.Background(), statement); err == nil || !strings.Contains(err.Error(), "append only") {
			t.Errorf("owner: %s: err = %v, want the append only refusal", statement, err)
		}
	}
	if result := k.verify(tenant, domain.ChainChange); !result.OK || result.Checked != 2 {
		t.Fatalf("verify = %+v", result)
	}
}

// TestTenantsAreIsolated reads, verifies and pages one tenant's trail with the other's token.
func TestTenantsAreIsolated(t *testing.T) {
	k := startKiroku(t, options{})
	a, b := newTenant(), newTenant()
	entriesA := k.recordChanges(a, newFakeNow(), 3, time.Second)
	k.recordChanges(b, newFakeNow(), 2, time.Second)
	if got := k.listEntries(a, ""); len(got) != 3 {
		t.Fatalf("tenant a sees %d entries, want 3", len(got))
	}
	if got := k.listEntries(b, ""); len(got) != 2 {
		t.Fatalf("tenant b sees %d entries, want 2", len(got))
	}
	if resp := k.call(b, http.MethodGet, "/kiroku/v1/entries/"+entriesA[0].ID.String(), nil); resp.status != http.StatusNotFound {
		t.Fatalf("b reads a's entry: status %d", resp.status)
	}
	if result := k.verify(b, domain.ChainChange); !result.OK || result.ToSeq != 2 {
		t.Fatalf("b verifies %+v", result)
	}
	var page httpapi.EntryList
	k.callJSON(a, http.MethodGet, "/kiroku/v1/entries?limit=1", nil, http.StatusOK, &page)
	if resp := k.call(b, http.MethodGet, "/kiroku/v1/entries?limit=1&cursor="+page.Page.NextCursor, nil); resp.status != http.StatusBadRequest {
		t.Fatalf("b uses a's cursor: status %d", resp.status)
	}
	var visible int
	err := openPool(t, appURL).QueryRow(context.Background(), "SELECT count(*) FROM "+k.base+"_kiroku.entries").Scan(&visible)
	if err != nil || visible != 0 {
		t.Fatalf("without a tenant the app role sees %d entries, err %v", visible, err)
	}
	if resp := k.callWith(a, http.MethodGet, "/kiroku/v1/entries", nil, "kiroku:exports:write"); resp.status != http.StatusForbidden {
		t.Fatalf("listing without kiroku:audit:read: status %d", resp.status)
	}
}
