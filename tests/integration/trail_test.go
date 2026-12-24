//go:build integration

package integration

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
)

// TestTrailOfKuraKagiAndAnAccess follows a customer's day: Kura facts of a holder and a transaction, a Kagi audit
// fact, and the read of the trail itself, which comes back as an access entry through the OTLP topic.
func TestTrailOfKuraKagiAndAnAccess(t *testing.T) {
	k := startKiroku(t, options{})
	tenant := newTenant()
	holderID := ids.NewV7().String()
	publish(t, tenant, "/kura",
		newKuraFact("kura.holder.created.v1", "holder", holderID, 1,
			`{"id":"`+holderID+`","name":"Ana Souza","document":"12345678900","status":"active","type":"natural_person","version":1,"created_at":"2026-12-01T10:00:00Z","metadata":{"vip":true}}`),
		newKuraFact("kura.holder.updated.v1", "holder", holderID, 2,
			`{"id":"`+holderID+`","name":"Ana Souza Lima","document":"12345678900","status":"blocked","type":"natural_person","version":2,"created_at":"2026-12-01T10:00:00Z","updated_at":"2026-12-02T10:00:00Z","metadata":{"vip":true}}`),
		newKuraFact("kura.transaction.created.v1", "transaction", "tx-1", 1, `{"id":"tx-1","amount":"150.00","status":"posted","metadata":{"note":"rent"}}`),
	)
	publish(t, tenant, "/kagi", newKagiFact(t, tenant, auditfact.Fact{
		ID: ids.NewV7(), Action: "app.secret_rotated", TargetType: "app", TargetID: "app-1", Result: auditfact.ResultSuccess,
		ActorLabel: "Operator One", ClientIP: "10.1.2.3", Reason: "scheduled", OccurredAt: time.Now().UTC(),
		Details: map[string]any{"app_name": "billing"},
	}))
	publish(t, tenant, "/kanri", newAuditFact(t, tenant, "kanri", cloudevent.Actor{ID: "operator-2", Type: "user"}, auditfact.Fact{
		ID: ids.NewV7(), Action: "tenant.suspended", TargetType: "tenant", TargetID: tenant.ID.String(), Result: auditfact.ResultSuccess,
		ActorLabel: "Operator Two",
		Operator:   &auditfact.Operator{ID: "operator-2", Name: "Operator Two", Role: auditfact.RoleKumiOperator, Reason: "payment", MFA: true},
		OccurredAt: time.Now().UTC(),
	}))

	changes := k.waitForEntries(tenant, "kind=change", 5)
	byAction := map[string]domain.EntryDocument{}
	for _, e := range changes {
		byAction[e.Action] = e
	}
	checkHolderEntries(t, k, tenant, byAction, holderID)
	checkKagiEntry(t, byAction["kagi.app.secret_rotated"])
	checkOperatorEntry(t, byAction["kanri.tenant.suspended"])
	checkAccessEntry(t, k, tenant)
	for _, chain := range []domain.Chain{domain.ChainChange, domain.ChainAccess} {
		if result := k.verify(tenant, chain); !result.OK || result.Anchor != domain.AnchorGenesis || result.Checked < 1 {
			t.Errorf("verify %s = %+v", chain, result)
		}
	}
	checkOneEntry(t, k, tenant, byAction["kura.holder.updated"])
}

func checkHolderEntries(t *testing.T, k *kiroku, tenant tenancy.Tenant, byAction map[string]domain.EntryDocument, holderID string) {
	t.Helper()
	created, updated := byAction["kura.holder.created"], byAction["kura.holder.updated"]
	if created.Details["baseline"] != true || updated.Target.ID != holderID || updated.Actor.ID != "user-ana" {
		t.Fatalf("holder entries: %+v / %+v", created, updated)
	}
	if got := marshalJSON(t, updated.Details["changes"]); got != `{"name":{"personal":true},"status":{"after":"blocked","before":"active"}}` {
		t.Fatalf("holder changes = %s", got)
	}
	body := string(k.call(tenant, http.MethodGet, "/kiroku/v1/entries?limit=200", nil).body)
	if strings.Contains(body, "Ana Souza") || strings.Contains(body, "12345678900") {
		t.Fatal("a personal value of the holder reached the trail")
	}
	if byAction["kura.transaction.created"].Details["baseline"] != true {
		t.Fatalf("transaction entry = %+v", byAction["kura.transaction.created"])
	}
}

func checkKagiEntry(t *testing.T, kagi domain.EntryDocument) {
	t.Helper()
	if kagi.Source != "kagi" || kagi.Actor.Label != "Operator One" || kagi.ClientIP != "10.1.2.3" {
		t.Fatalf("kagi entry = %+v", kagi)
	}
	if kagi.Details["reason"] != "scheduled" || kagi.Details["app_name"] != "billing" {
		t.Fatalf("kagi details = %v", kagi.Details)
	}
}

// checkOperatorEntry wants the operator known by the id alone, whatever name the producer sent (ADR 27).
func checkOperatorEntry(t *testing.T, e domain.EntryDocument) {
	t.Helper()
	operator, _ := e.Details["operator"].(map[string]any)
	if e.Actor.ID != "operator-2" || e.Actor.Label != "" || operator == nil || operator["id"] != "operator-2" || operator["mfa"] != true {
		t.Fatalf("operator entry = %+v", e)
	}
	if _, ok := operator["name"]; ok {
		t.Fatalf("the operator name reached the hashed details: %v", operator)
	}
}

// checkAccessEntry ships the access records of the reads so far through kumi.access.v1 and finds them in the access
// chain.
func checkAccessEntry(t *testing.T, k *kiroku, tenant tenancy.Tenant) {
	t.Helper()
	accesses := k.accesses.takeRecords(tenant)
	if len(accesses) == 0 {
		t.Fatal("reading the entries wrote no access record")
	}
	traceID := newTraceID()
	shipAccesses(t, accesses, traceID)
	access := k.waitForEntries(tenant, "kind=access", 1)[0]
	if access.Action != "kiroku.listEntries" || access.Result != domain.ResultSuccess || access.Target.Type != "route" {
		t.Fatalf("access entry = %+v", access)
	}
	if access.Actor.ID != "authtest" || access.Actor.Type != domain.ActorApp || access.TraceID != traceID || access.Details["sensitive"] != true {
		t.Fatalf("access entry = %+v", access)
	}
}

func checkOneEntry(t *testing.T, k *kiroku, tenant tenancy.Tenant, entry domain.EntryDocument) {
	t.Helper()
	var one httpapi.EntryVerification
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/entries/"+entry.ID+"/verify", nil, http.StatusOK, &one)
	if !one.OK || one.Seq != entry.Integrity.Seq {
		t.Fatalf("entry verification = %+v", one)
	}
	var got domain.EntryDocument
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/entries/"+entry.ID, nil, http.StatusOK, &got)
	if got.Integrity.RecordHash != entry.Integrity.RecordHash || got.Integrity.PrevHash == "" || len(got.Integrity.DataHash) != 64 {
		t.Fatalf("entry = %+v", got)
	}
}

// TestRedeliveredFactAddsNothing sends the same event twice: the inbox keeps the chain at one entry.
func TestRedeliveredFactAddsNothing(t *testing.T) {
	k := startKiroku(t, options{})
	tenant := newTenant()
	f := newKuraFact("kura.transaction.created.v1", "transaction", "tx-dup", 1, `{"id":"tx-dup","status":"posted"}`)
	publish(t, tenant, "/kura", f, f)
	k.waitForEntries(tenant, "kind=change", 1)
	time.Sleep(time.Second)
	if entries := k.listEntries(tenant, "kind=change"); len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
}

// TestPagesOfEntries walks the trail with the cursor and refuses a cursor of other filters.
func TestPagesOfEntries(t *testing.T) {
	k := startKiroku(t, options{})
	tenant := newTenant()
	k.recordChanges(tenant, newFakeNow(), 5, time.Second)
	seen := map[int64]bool{}
	path := "/kiroku/v1/entries?limit=2"
	for range 10 {
		var page httpapi.EntryList
		k.callJSON(tenant, http.MethodGet, path, nil, http.StatusOK, &page)
		for _, e := range page.Data {
			seen[e.Integrity.Seq] = true
		}
		if !page.Page.HasMore {
			break
		}
		path = "/kiroku/v1/entries?limit=2&cursor=" + page.Page.NextCursor
		if resp := k.call(tenant, http.MethodGet, "/kiroku/v1/entries?limit=2&kind=access&cursor="+page.Page.NextCursor, nil); resp.status != http.StatusBadRequest {
			t.Fatalf("a cursor of other filters: status %d", resp.status)
		}
	}
	if len(seen) != 5 {
		t.Fatalf("pages gave %d entries, want 5", len(seen))
	}
}
