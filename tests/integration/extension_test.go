//go:build integration

package integration

import (
	"context"
	"log/slog"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	auditpg "github.com/kumi-blocks/kiroku/internal/audit/adapters/postgres"
	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
	"github.com/kumi-blocks/kiroku/internal/platform/bootstrap"
)

// changeWindows republishes the tenant with these periods of the trail, as Kanri does after a switch.
func changeWindows(t *testing.T, tenant tenancy.Tenant, windows ...registry.Window) {
	t.Helper()
	err := tenants.ChangeRecord(tenant.ID, func(rec *registry.Record) {
		rec.Extensions["kiroku"] = registry.Extension{Windows: windows}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func newHolderFact(version int64, status string, at time.Time) fact {
	f := newKuraFact("kura.holder.updated.v1", "holder", "holder-gap", version,
		`{"id":"holder-gap","status":"`+status+`","version":`+strconv.FormatInt(version, 10)+`}`)
	f.at = at
	return f
}

func newActAt(t *testing.T, tenant tenancy.Tenant, product, action string, byOperator bool, at time.Time) fact {
	t.Helper()
	f := auditfact.Fact{
		ID: ids.NewV7(), Action: action, TargetType: "tenant", TargetID: tenant.ID.String(), Result: auditfact.ResultSuccess, OccurredAt: at,
	}
	if byOperator {
		f.Operator = &auditfact.Operator{ID: "operator-1", Role: auditfact.RoleKumiOperator, Reason: "ticket", MFA: true}
	}
	return newAuditFact(t, tenant, product, cloudevent.Actor{ID: "operator-1", Type: "user"}, f)
}

func listActions(entries []domain.EntryDocument) []string {
	actions := make([]string, 0, len(entries))
	for _, e := range entries {
		actions = append(actions, e.Action)
	}
	slices.Sort(actions)
	return actions
}

// TestAnOffPeriodCostsNoQuery counts the statements of the consumers' role while facts and accesses of a tenant with
// the trail off arrive: none. What Kanri and an operator did still enters, the reads stay open and only the settings
// close.
func TestAnOffPeriodCostsNoQuery(t *testing.T) {
	k := startKiroku(t, options{})
	tenant := newTenant()
	now := time.Now().UTC().Truncate(time.Microsecond)
	off := now.Add(-time.Hour)
	changeWindows(t, tenant, registry.Window{From: now.AddDate(0, -1, 0), To: &off})
	publish(t, tenant, "/kura", newHolderFact(1, "active", off.Add(-time.Minute)))
	k.waitForEntries(tenant, "kind=change", 1)
	k.waitForConsumers()

	k.accesses.takeRecords(tenant)
	k.listEntries(tenant, "")
	if got := k.accesses.takeRecords(tenant); len(got) != 0 {
		t.Fatalf("the API emitted %d accesses with the trail off", len(got))
	}
	other := newTenant()
	k.listEntries(other, "")
	accesses := k.accesses.takeRecords(other)
	changeWindows(t, other, registry.Window{From: now.AddDate(0, -1, 0), To: &off})

	before := k.queries.count.Load()
	publish(t, tenant, "/kura", newHolderFact(2, "blocked", off), newHolderFact(3, "active", now))
	publish(t, tenant, "/kagi", newActAt(t, tenant, "kagi", "user.created", false, now))
	shipAccesses(t, accesses, newTraceID())
	k.waitForConsumers()
	if got := k.queries.count.Load() - before; got != 0 || len(accesses) == 0 {
		t.Fatalf("%d statements for refused events, %d accesses shipped", got, len(accesses))
	}

	publish(t, tenant, "/kagi", newActAt(t, tenant, "kagi", "user.disabled", true, now))
	publish(t, tenant, "/kanri", newActAt(t, tenant, "kanri", "tenant.suspended", true, now), newActAt(t, tenant, "kanri", "extension.disabled", false, now))
	found := listActions(k.waitForEntries(tenant, "kind=change", 4))
	if want := []string{"kagi.user.disabled", "kanri.extension.disabled", "kanri.tenant.suspended", "kura.holder.updated"}; !slices.Equal(found, want) {
		t.Fatalf("entries = %v", found)
	}
	if result := k.verify(tenant, domain.ChainChange); !result.OK || result.Checked != 4 {
		t.Fatalf("verify = %+v", result)
	}
	resp := k.call(tenant, http.MethodPut, "/kiroku/v1/settings", map[string]any{"access_reads": "all"})
	if resp.status != http.StatusForbidden || !strings.Contains(string(resp.body), "KUMI-0018") {
		t.Fatalf("settings with the trail off: %d %s", resp.status, resp.body)
	}
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/settings", nil, http.StatusOK, nil)
}

// TestADelayedConsumerAndAReplaySplitAtTheSwitch publishes the whole history before the consumers start, then reads it
// again from the beginning with another group, as a new installation would.
func TestADelayedConsumerAndAReplaySplitAtTheSwitch(t *testing.T) {
	tenant := newTenant()
	now := time.Now().UTC().Truncate(time.Microsecond)
	off, onAgain := now.Add(-2*time.Hour), now.Add(-time.Hour)
	publish(t, tenant, "/kura",
		newHolderFact(1, "active", off.Add(-2*time.Minute)), newHolderFact(2, "blocked", off.Add(-time.Minute)),
		newHolderFact(3, "active", off), newHolderFact(4, "closed", onAgain.Add(-time.Microsecond)),
		newHolderFact(5, "active", onAgain), newHolderFact(6, "blocked", now))
	changeWindows(t, tenant, registry.Window{From: now.AddDate(0, -1, 0), To: &off}, registry.Window{From: onAgain})

	k := startKiroku(t, options{})
	k.waitForConsumers()
	entries := k.listEntries(tenant, "kind=change")
	slices.SortFunc(entries, func(a, b domain.EntryDocument) int { return int(a.Integrity.Seq - b.Integrity.Seq) })
	if len(entries) != 4 {
		t.Fatalf("entries = %+v, want versions 1, 2, 5 and 6", entries)
	}
	const blocked = `{"status":{"after":"blocked","before":"active"}}`
	for i, want := range []struct {
		changes  string
		baseline bool
	}{{`{}`, true}, {blocked, false}, {`{}`, true}, {blocked, false}} {
		if got := marshalJSON(t, entries[i].Details["changes"]); got != want.changes || (entries[i].Details["baseline"] == true) != want.baseline {
			t.Errorf("entry %d: %v", i, entries[i].Details)
		}
	}

	replay := startKiroku(t, options{})
	replay.waitForConsumers()
	if got := len(replay.listEntries(tenant, "kind=change")); got != 8 {
		t.Fatalf("%d entries after a replay without the inbox, want the same 4 again", got)
	}
	if result := replay.verify(tenant, domain.ChainChange); !result.OK || result.Checked != 8 {
		t.Fatalf("verify = %+v", result)
	}
}

// TestTheTrailOfThePlatform is the trail Kumi keeps of itself, and the one of the account of a BYOC customer: no
// product, no switch, and still readable, signed and purged.
func TestTheTrailOfThePlatform(t *testing.T) {
	keyDir := t.TempDir()
	writeSigningKey(t, filepath.Join(keyDir, domain.CheckpointRing))
	signer, err := bootstrap.OpenCheckpointSigner(context.Background(), domain.CheckpointRing, func(name string) (string, bool) {
		value, ok := map[string]string{"KEYS_PROVIDER": "local", "KEYS_LOCAL_DIR": keyDir}[name]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	execAdmin(t, "SELECT kiroku_kiroku.ensure_entry_partitions($1, 2)", domain.MonthStart(time.Now().UTC()).AddDate(0, -1, 0))
	k := startKiroku(t, options{signer: signer})
	for _, kind := range []tenancy.Kind{tenancy.KindPlatform, tenancy.KindBYOC} {
		t.Run(string(kind), func(t *testing.T) { checkSwitchlessTrail(t, k, signer, kind) })
	}
}

func checkSwitchlessTrail(t *testing.T, k *kiroku, signer domain.CheckpointSigner, kind tenancy.Kind) {
	t.Helper()
	tenant := newTenant()
	err := tenants.ChangeRecord(tenant.ID, func(rec *registry.Record) {
		rec.Kind, rec.Products = kind, map[string]tenancy.Entitlement{}
		rec.Extensions = map[string]registry.Extension{"kiroku": {AlwaysOn: true}}
	})
	if err != nil {
		t.Fatal(err)
	}
	k.recordChanges(tenant, clock.NewFake(time.Now().Add(-24*time.Hour)), 2, time.Minute)
	k.recordAccess(tenant, clock.NewFake(time.Now().Add(-10*24*time.Hour)))
	publish(t, tenant, "/kanri", newActAt(t, tenant, "kanri", "plan.created", true, time.Now().UTC()))
	k.waitForEntries(tenant, "action=kanri.plan.created", 1)
	k.callJSON(tenant, http.MethodPut, "/kiroku/v1/settings", map[string]any{"access_hot_days": 1}, http.StatusOK, nil)

	ctx, logger := tenancy.WithTenant(context.Background(), tenant), slog.New(slog.DiscardHandler)
	store := k.store()
	sign := command.NewSignCheckpoints(command.SignCheckpointsDeps{
		UnitOfWork: store, Checkpoints: store, Entries: store, Signer: signer, Clock: clock.System(), Logger: logger,
	})
	if err = sign.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	owner := auditpg.NewStore(openDB(t, adminURL, k.base))
	if err = command.NewPurgeExpired(owner, owner, clock.System(), logger).Execute(ctx); err != nil {
		t.Fatal(err)
	}
	var checkpoints httpapi.CheckpointList
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/checkpoints?chain=change", nil, http.StatusOK, &checkpoints)
	if len(checkpoints.Data) != 1 || checkpoints.Data[0].Seq != 2 {
		t.Fatalf("checkpoints = %+v", checkpoints.Data)
	}
	if got := k.listEntries(tenant, "kind=access"); len(got) != 0 {
		t.Fatalf("%d accesses past their retention", len(got))
	}
	if result := k.verify(tenant, domain.ChainChange); !result.OK || result.Checkpoint == nil {
		t.Fatalf("verify = %+v", result)
	}
}
