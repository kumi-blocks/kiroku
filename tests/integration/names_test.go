//go:build integration

package integration

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/actorfact"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-events/go/dlq"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
)

const factName = "Name Of The Fact"

func buildDirectoryRecord(t *testing.T, message outbox.Message, err error) *kgo.Record {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	record, err := cloudevent.BuildRecord("/kagi", message)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func newLabeled(t *testing.T, tenant tenancy.Tenant, actorID, label string, at time.Time) *kgo.Record {
	t.Helper()
	message, err := actorfact.BuildLabeled("kagi", tenant.ID, actorfact.Labeled{ActorID: actorID, ActorType: cloudevent.ActorUser, Label: label, OccurredAt: at}, nil)
	return buildDirectoryRecord(t, message, err)
}

func newForgotten(t *testing.T, tenant tenancy.Tenant, actorID string, at time.Time) *kgo.Record {
	t.Helper()
	message, err := actorfact.BuildForgotten("kagi", tenant.ID, actorfact.Forgotten{ActorID: actorID, OccurredAt: at}, nil)
	return buildDirectoryRecord(t, message, err)
}

func newNamedFact(t *testing.T, tenant tenancy.Tenant, actorID string) fact {
	t.Helper()
	return newAuditFact(t, tenant, "kagi", cloudevent.Actor{ID: actorID, Type: "user"}, auditfact.Fact{
		ID: ids.NewV7(), Action: "app.updated", TargetType: "app", TargetID: "app-1", Result: auditfact.ResultSuccess,
		ActorLabel: factName, OccurredAt: time.Now().UTC(),
	})
}

func newTransactionOfAna() fact {
	f := newKuraFact("kura.transaction.created.v1", "transaction", "tx-1", 1, `{"id":"tx-1","status":"posted"}`)
	f.actor.ID = "ana"
	return f
}

// checkLabels wants count entries of the actor, all with this name, and the chain intact.
func (k *kiroku) checkLabels(tenant tenancy.Tenant, actorID, label string, count int) {
	k.t.Helper()
	entries := k.waitForEntries(tenant, "actor="+actorID, count)
	if len(entries) != count {
		k.t.Fatalf("%d entries of %s, want %d", len(entries), actorID, count)
	}
	for _, e := range entries {
		if e.Actor.Label != label {
			k.t.Errorf("%s: name = %q, want %q", e.Action, e.Actor.Label, label)
		}
	}
	if result := k.verify(tenant, domain.ChainChange); !result.OK {
		k.t.Errorf("verify = %+v", result)
	}
}

// TestTheNameOfTheDirectoryWins follows an actor through a name from a fact, two from the directory and late ones of
// each. The entries of Kura, whose facts carry no name, show it too, and another tenant with the same actor does not.
func TestTheNameOfTheDirectoryWins(t *testing.T) {
	k := startKiroku(t, options{})
	tenant, other := newTenant(), newTenant()
	now := time.Now().UTC()
	publish(t, tenant, "/kura", newTransactionOfAna())
	publish(t, tenant, "/kagi", newNamedFact(t, tenant, "ana"))
	publish(t, other, "/kura", newTransactionOfAna())
	k.waitForConsumers()
	k.checkLabels(tenant, "ana", factName, 2)
	hashes := listHashes(k.listEntries(tenant, ""))

	produce(t, newLabeled(t, tenant, "ana", "Ana Souza", now))
	k.waitForConsumers()
	k.checkLabels(tenant, "ana", "Ana Souza", 2)

	publish(t, tenant, "/kagi", newNamedFact(t, tenant, "ana"))
	k.waitForConsumers()
	k.checkLabels(tenant, "ana", "Ana Souza", 3)

	produce(t, newLabeled(t, tenant, "ana", "Ana Lima", now.Add(time.Minute)), newLabeled(t, tenant, "ana", "Older Name", now.Add(-time.Minute)))
	k.waitForConsumers()
	k.checkLabels(tenant, "ana", "Ana Lima", 3)
	k.checkLabels(other, "ana", "", 1)
	if got := listHashes(k.listEntries(tenant, "")); !slices.Equal(got[:len(hashes)], hashes) {
		t.Fatal("a name changed the hash of an entry")
	}
}

func listHashes(entries []domain.EntryDocument) []string {
	slices.SortFunc(entries, func(a, b domain.EntryDocument) int { return int(a.Integrity.Seq - b.Integrity.Seq) })
	hashes := make([]string, 0, len(entries))
	for _, e := range entries {
		hashes = append(hashes, e.Integrity.RecordHash)
	}
	return hashes
}

// TestAForgottenNameStaysOutOfTheTrail forgets one actor after it was named and another before anything is known of it.
// Late names of both sources arrive afterwards, and the API, an export and the stream of the customer show none.
func TestAForgottenNameStaysOutOfTheTrail(t *testing.T) {
	k := startKiroku(t, options{exports: memoryExports{}})
	tenant := newTenant()
	k.callJSON(tenant, http.MethodPut, "/kiroku/v1/settings", map[string]any{"stream_kinds": []string{"change"}}, http.StatusOK, nil)
	now := time.Now().UTC()
	publish(t, tenant, "/kagi", newNamedFact(t, tenant, "named"))
	produce(t, newLabeled(t, tenant, "named", "Name Of The Directory", now))
	k.waitForConsumers()
	k.checkLabels(tenant, "named", "Name Of The Directory", 1)
	hashes := listHashes(k.listEntries(tenant, ""))

	// The request is older than the name: forgetting does not depend on the clocks of the producers.
	produce(t, newForgotten(t, tenant, "named", now.Add(-time.Hour)), newForgotten(t, tenant, "unknown", now))
	k.waitForConsumers()
	for _, actor := range []string{"named", "unknown"} {
		publish(t, tenant, "/kagi", newNamedFact(t, tenant, actor))
		produce(t, newLabeled(t, tenant, actor, "Name Of The Directory", now.Add(time.Hour)))
	}
	k.waitForConsumers()
	k.checkLabels(tenant, "named", "", 2)
	k.checkLabels(tenant, "unknown", "", 1)
	if got := listHashes(k.listEntries(tenant, "")); !slices.Equal(got[:len(hashes)], hashes) {
		t.Fatal("forgetting changed the hash of an entry")
	}
	for _, format := range []string{"ndjson", "csv"} {
		if body := k.export(tenant, format); !strings.Contains(body, "unknown") || strings.Contains(body, "Name Of The") {
			t.Errorf("%s export = %s", format, body)
		}
	}
	var streamed, withName int
	queryAdmin(t, &streamed, "SELECT count(*) FROM kiroku_kiroku.outbox WHERE tenant_id = $1 AND topic = $2", tenant.ID, domain.EntryTopic)
	queryAdmin(t, &withName, "SELECT count(*) FROM kiroku_kiroku.outbox WHERE tenant_id = $1 AND convert_from(payload, 'UTF8') LIKE '%Name Of The%'", tenant.ID)
	// The first entry left with its name before the request.
	if streamed < 3 || withName != 1 {
		t.Fatalf("%d entries streamed, %d with a name", streamed, withName)
	}
	var stored int
	queryAdmin(t, &stored, "SELECT count(*) FROM kiroku_kiroku.actor_labels WHERE tenant_id = $1 AND label LIKE '%Name%'", tenant.ID)
	if stored != 0 {
		t.Fatalf("%d names still stored", stored)
	}
}

// memoryExports is an exports bucket.
type memoryExports map[string][]byte

func (m memoryExports) Put(_ context.Context, key string, body io.Reader, _ int64, _, _ string) error {
	content, err := io.ReadAll(body)
	m[key] = content
	return err
}

func (m memoryExports) Open(_ context.Context, key string) (io.ReadCloser, int64, error) {
	return io.NopCloser(bytes.NewReader(m[key])), int64(len(m[key])), nil
}

func (m memoryExports) Remove(_ context.Context, key string) error {
	delete(m, key)
	return nil
}

func (k *kiroku) export(tenant tenancy.Tenant, format string) string {
	k.t.Helper()
	var created httpapi.Export
	k.callJSON(tenant, http.MethodPost, "/kiroku/v1/exports", map[string]any{"format": format}, http.StatusAccepted, &created)
	store := k.store()
	run := command.NewRunExports(command.RunExportsDeps{
		UnitOfWork: store, Exports: store, Entries: store, Files: k.exports, Clock: clock.System(), Logger: slog.New(slog.DiscardHandler),
	})
	if err := run.Execute(tenancy.WithTenant(context.Background(), tenant)); err != nil {
		k.t.Fatal(err)
	}
	resp := k.call(tenant, http.MethodGet, "/kiroku/v1/exports/"+created.ID+"/content", nil)
	if resp.status != http.StatusOK {
		k.t.Fatalf("export: status %d %s", resp.status, resp.body)
	}
	return string(resp.body)
}

// TestForgettingWinsARaceWithLateNames commits the request at the same time as a fact and as a name of the directory.
func TestForgettingWinsARaceWithLateNames(t *testing.T) {
	const rounds = 100
	k := startKiroku(t, options{})
	store := k.store()
	tenant := newTenant()
	ctx := tenancy.WithTenant(context.Background(), tenant)
	now := time.Now().UTC()
	for range rounds {
		actorID := ids.NewV7().String()
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, write := range []func() error{
			func() error { return store.SaveFactLabel(ctx, actorID, factName, now) },
			func() error { return store.ForgetActor(ctx, actorID, now, now) },
			func() error {
				return store.SaveDirectoryName(ctx, domain.BuildDirectoryName(actorID, factName, now.Add(time.Hour)), now)
			},
		} {
			wg.Go(func() {
				<-start
				if err := write(); err != nil {
					t.Error(err)
				}
			})
		}
		close(start)
		wg.Wait()
	}
	var forgotten int
	queryAdmin(t, &forgotten, "SELECT count(*) FROM kiroku_kiroku.actor_labels WHERE tenant_id = $1 AND source = 'forgotten' AND label = ''", tenant.ID)
	if forgotten != rounds {
		t.Fatalf("%d of %d actors forgotten", forgotten, rounds)
	}
}

// TestNamesArriveWithTheTrailOff names an actor while the trail is off, and the customer turns it on afterwards. The
// name of a tenant being erased is dropped.
func TestNamesArriveWithTheTrailOff(t *testing.T) {
	k := startKiroku(t, options{})
	tenant, erased := newTenant(), newTenant()
	now := time.Now().UTC()
	changeWindows(t, tenant)
	err := tenants.ChangeRecord(erased.ID, func(rec *registry.Record) {
		rec.Status = tenancy.StatusClosed
		rec.Erasure = &registry.Erasure{ID: ids.NewV7(), Mode: tenancy.ErasureErase}
	})
	if err != nil {
		t.Fatal(err)
	}
	produce(t, newLabeled(t, tenant, "ana", "Ana Souza", now.Add(-time.Hour)), newLabeled(t, erased, "ana", "Ana Souza", now))
	k.waitForConsumers()
	changeWindows(t, tenant, registry.Window{From: now.Add(-time.Minute)})
	publish(t, tenant, "/kura", newTransactionOfAna())
	k.checkLabels(tenant, "ana", "Ana Souza", 1)
	var kept int
	queryAdmin(t, &kept, "SELECT count(*) FROM kiroku_kiroku.actor_labels WHERE tenant_id = $1", erased.ID)
	if kept != 0 {
		t.Fatal("a name entered a tenant that is being erased")
	}
}

// TestABadNameHoldsNothing sends a fact about another actor than its key, which goes to the quarantine of the names at
// the first try, a tombstone, which changes nothing, and a good name.
func TestABadNameHoldsNothing(t *testing.T) {
	k := startKiroku(t, options{})
	tenant := newTenant()
	now := time.Now().UTC()
	bad := newLabeled(t, tenant, "ana", "Ana Souza", now)
	bad.Value = bytes.ReplaceAll(bad.Value, []byte(`"ana"`), []byte(`"bia"`))
	tombstone, err := actorfact.BuildTombstone("kagi", tenant.ID, "ana", now)
	if err != nil {
		t.Fatal(err)
	}
	produce(t, bad, newLabeled(t, tenant, "ana", "Ana Lima", now), tombstone)
	publish(t, tenant, "/kura", newTransactionOfAna())
	k.waitForConsumers()
	k.checkLabels(tenant, "ana", "Ana Lima", 1)
	mine := slices.DeleteFunc(k.waitForQuarantined(k.cfg.DirectoryGroup(), 1), func(e dlq.Entry) bool { return e.TenantID != tenant.ID.String() })
	if len(mine) != 1 || strings.Contains(mine[0].Reason, "Ana") {
		t.Fatalf("quarantined = %+v", mine)
	}
}
