//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

// dropOperatorNames is the version of the migration that cleans the names older facts left.
const dropOperatorNames = 6

func newOperatorFact(t *testing.T, tenant tenancy.Tenant, product, actorID string) fact {
	t.Helper()
	return newAuditFact(t, tenant, product, cloudevent.Actor{ID: actorID, Type: "user"}, auditfact.Fact{
		ID: ids.NewV7(), Action: "invitation.sent", TargetType: "tenant", TargetID: tenant.ID.String(), Result: auditfact.ResultSuccess,
		ActorLabel: factName, Operator: &auditfact.Operator{ID: actorID, Role: auditfact.RoleKumiOperator, MFA: true}, OccurredAt: time.Now().UTC(),
	})
}

// TestTheMigrationDropsTheNamesOfOperators puts back the names an older Kiroku took from the facts and migrates again
// with an owner that is not a superuser: only the operators lose theirs, in every tenant, and no chain changes.
func TestTheMigrationDropsTheNamesOfOperators(t *testing.T) {
	const base = "operator_names"
	ctx := context.Background()
	admin := openPool(t, adminURL)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := admin.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(`CREATE ROLE operator_names_owner LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD 'owner'`)
	exec(`DO $$ BEGIN EXECUTE format('GRANT CREATE ON DATABASE %I TO operator_names_owner', current_database()); END $$`)
	ownerURL, err := buildURLOf(adminURL, "operator_names_owner", "owner")
	if err != nil {
		t.Fatal(err)
	}
	if err = migrateAs(ctx, ownerURL, base); err != nil {
		t.Fatal(err)
	}
	k := startKiroku(t, options{base: base})
	first, second := newTenant(), newTenant()
	for _, tenant := range []tenancy.Tenant{first, second} {
		publish(t, tenant, "/kanri", newOperatorFact(t, tenant, "kanri", "olga"))
		publish(t, tenant, "/kagi", newOperatorFact(t, tenant, "kagi", "otto"), newNamedFact(t, tenant, "ana"))
		k.waitForEntries(tenant, "", 3)
		k.checkLabels(tenant, "olga", "", 1)
	}
	k.waitForConsumers()

	schema := base + "_kiroku"
	for _, tenant := range []tenancy.Tenant{first, second} {
		exec(`INSERT INTO `+schema+`.actor_labels (tenant_id, actor_id, label, updated_at) VALUES ($1, 'olga', $2, now()), ($1, 'otto', $2, now())`, tenant.ID, factName)
		k.checkLabels(tenant, "olga", factName, 1)
	}
	exec(`DELETE FROM `+schema+`.goose_db_version WHERE version_id = $1`, dropOperatorNames)
	if err = migrateAs(ctx, ownerURL, base); err != nil {
		t.Fatal(err)
	}

	for _, tenant := range []tenancy.Tenant{first, second} {
		k.checkLabels(tenant, "olga", "", 1)
		k.checkLabels(tenant, "otto", "", 1)
		k.checkLabels(tenant, "ana", factName, 1)
	}
	var forced bool
	if err = admin.QueryRow(ctx, `SELECT relforcerowsecurity FROM pg_class WHERE oid = $1::regclass`, schema+".actor_labels").Scan(&forced); err != nil || !forced {
		t.Fatalf("row level security forced = %v, %v", forced, err)
	}
}
