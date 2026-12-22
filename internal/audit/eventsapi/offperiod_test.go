package eventsapi

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

// offPeriod is a tenant that kept the trail on, turned it off for a day and on again.
type offPeriod struct {
	tenantID     ids.UUID
	off, onAgain time.Time
	store        *memoryStore
	inbox        *memoryInbox
	trail        *tenants.Trail
	ingester     *Ingester
}

func newOffPeriod(t *testing.T) *offPeriod {
	t.Helper()
	onAgain := time.Now().UTC().Add(-24 * time.Hour).Truncate(time.Microsecond)
	p := &offPeriod{tenantID: ids.NewV7(), off: onAgain.Add(-24 * time.Hour), onAgain: onAgain, store: newMemoryStore()}
	reg := registry.New()
	reg.Apply(registry.Record{
		TenantID: p.tenantID, Version: 3, Status: tenancy.StatusActive, Products: map[string]tenancy.Entitlement{"kura": {}},
		Extensions: map[string]registry.Extension{tenants.Extension: {Windows: []registry.Window{
			{From: p.off.AddDate(0, -1, 0), To: &p.off}, {From: p.onAgain},
		}}},
	})
	clk := clock.System()
	p.inbox, p.trail = newMemoryInbox(p.store), tenants.NewTrail(reg, clk)
	p.ingester = NewIngester(command.NewIngestFact(command.IngestFactDeps{
		UnitOfWork: p.store, Entries: p.store, Record: newMemoryRecorder(p.store, clk), Captures: p.trail,
	}), slog.New(slog.DiscardHandler))
	return p
}

func (p *offPeriod) buildHolderFact(t *testing.T, version int64, status string, at time.Time) *kgo.Record {
	t.Helper()
	record, err := cloudevent.BuildRecord("/kura", outbox.Message{
		ID: ids.NewV7(), TenantID: p.tenantID, AggregateType: "holder", AggregateID: "h-1", AggregateVersion: version,
		EventType: "kura.holder.updated.v1", Topic: "kura.holder.v1", CreatedAt: at,
		Payload: []byte(`{"id":"h-1","status":"` + status + `","version":` + strconv.FormatInt(version, 10) + `}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func (p *offPeriod) buildAuditFact(t *testing.T, product, action string, operator *auditfact.Operator, at time.Time) *kgo.Record {
	t.Helper()
	msg, err := auditfact.BuildMessage(product, p.tenantID, auditfact.Fact{
		ID: ids.NewV7(), Action: action, TargetType: "tenant", TargetID: p.tenantID.String(), Result: auditfact.ResultSuccess,
		Operator: operator, OccurredAt: at,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	record, err := cloudevent.BuildRecord("/"+product, msg)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

// consume does with each record what the consumer of kumi-events does: the admission first, then the inbox.
func (p *offPeriod) consume(t *testing.T, records ...*kgo.Record) {
	t.Helper()
	for _, record := range records {
		if !p.trail.AdmitsFact(record) {
			continue
		}
		event, err := cloudevent.ParseRecord(record)
		if err != nil {
			t.Fatal(err)
		}
		ctx := tenancy.WithTenant(context.Background(), tenancy.Tenant{ID: event.TenantID})
		if _, err = p.inbox.ProcessOnce(ctx, ConsumerName, event.ID, func(ctx context.Context) error {
			return p.ingester.HandleEvent(ctx, event)
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func (p *offPeriod) buildHistory(t *testing.T) []*kgo.Record {
	t.Helper()
	operator := &auditfact.Operator{ID: "operator-1", Role: auditfact.RoleKumiOperator, Reason: "ticket", MFA: true}
	gap := p.off.Add(time.Hour)
	return []*kgo.Record{
		p.buildHolderFact(t, 1, "active", p.off.Add(-2*time.Hour)),
		p.buildHolderFact(t, 2, "blocked", p.off.Add(-time.Hour)),
		p.buildAuditFact(t, "kanri", "extension.disabled", nil, p.off.Add(-2*time.Minute)),
		p.buildHolderFact(t, 3, "active", p.off),
		p.buildAuditFact(t, "kagi", "user.created", nil, gap),
		p.buildAuditFact(t, "kagi", "user.disabled", operator, gap),
		p.buildAuditFact(t, "kanri", "tenant.suspended", operator, gap),
		p.buildHolderFact(t, 4, "closed", p.onAgain.Add(-time.Microsecond)),
		p.buildHolderFact(t, 5, "active", p.onAgain.Add(time.Hour)),
		p.buildHolderFact(t, 6, "blocked", p.onAgain.Add(2*time.Hour)),
	}
}

var admittedHistory = []string{
	"kura.holder.updated", "kura.holder.updated", "kanri.extension.disabled", "kagi.user.disabled", "kanri.tenant.suspended",
	"kura.holder.updated", "kura.holder.updated",
}

// TestTheChainHoldsAcrossAnOffPeriod is a consumer that comes back only after the trail is on again: what happened
// while it was off costs no transaction, the exceptions enter, the chain verifies and the first fact after the gap
// blames nobody for what changed in it.
func TestTheChainHoldsAcrossAnOffPeriod(t *testing.T) {
	p := newOffPeriod(t)
	history := p.buildHistory(t)
	p.consume(t, history...)

	if got := p.store.listActions(domain.ChainChange); !slices.Equal(got, admittedHistory) {
		t.Fatalf("entries = %v", got)
	}
	if p.store.transactions != len(admittedHistory) {
		t.Fatalf("%d transactions for %d admitted facts", p.store.transactions, len(admittedHistory))
	}
	p.store.verify(t, domain.ChainChange)
	p.checkDetails(t, 1, `{"status":{"after":"blocked","before":"active"}}`, false)
	p.checkDetails(t, 5, `{}`, true)
	p.checkDetails(t, 6, `{"status":{"after":"blocked","before":"active"}}`, false)
}

func (p *offPeriod) checkDetails(t *testing.T, index int, changes string, baseline bool) {
	t.Helper()
	details := p.store.entries[index].Details
	raw, err := json.Marshal(details["changes"])
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != changes || (details["baseline"] == true) != baseline {
		t.Errorf("entry %d: changes %s, baseline %v", index, raw, details["baseline"])
	}
}

// TestAReplayDecidesTheSame reads the whole topic again, with and without the memory of the inbox: nothing of the off
// period enters, and the comparison is with the period of each fact.
func TestAReplayDecidesTheSame(t *testing.T) {
	p := newOffPeriod(t)
	history := p.buildHistory(t)
	p.consume(t, history...)
	p.consume(t, history...)
	if got := p.store.listActions(domain.ChainChange); !slices.Equal(got, admittedHistory) {
		t.Fatalf("after the replay, entries = %v", got)
	}

	p.inbox = newMemoryInbox(p.store)
	p.consume(t, history...)
	if got := p.store.listActions(domain.ChainChange); !slices.Equal(got, slices.Concat(admittedHistory, admittedHistory)) {
		t.Fatalf("a replay the inbox forgot = %v", got)
	}
	for _, i := range []int{7, 8, 12, 13} {
		if p.store.entries[i].Details["out_of_order"] != true {
			t.Errorf("entry %d of the replay = %v", i, p.store.entries[i].Details)
		}
	}
	p.store.verify(t, domain.ChainChange)
}

// TestALateFactComparesWithItsOwnPeriod delivers, after the trail is on again, a fact from before it went off.
func TestALateFactComparesWithItsOwnPeriod(t *testing.T) {
	p := newOffPeriod(t)
	history := p.buildHistory(t)
	p.consume(t, history[0], history[1])
	p.consume(t, p.buildHolderFact(t, 3, "active", p.off.Add(-time.Minute)))
	p.checkDetails(t, 2, `{"status":{"after":"active","before":"blocked"}}`, false)
	p.consume(t, history[8])
	p.checkDetails(t, 3, `{}`, true)
	p.store.verify(t, domain.ChainChange)
}
