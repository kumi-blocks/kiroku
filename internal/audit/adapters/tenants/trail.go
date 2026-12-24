package tenants

import (
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

// Extension is the name of Kiroku in the extensions of the tenant registry.
const Extension = "kiroku"

var kanriFactType = auditfact.BuildType("kanri")

// Trail answers when the trail of a tenant is on, from the periods the customer kept the extension on (ADR 41).
type Trail struct {
	registry *registry.Registry
	clock    clock.Clock
}

var _ domain.CapturePeriods = (*Trail)(nil)

func NewTrail(reg *registry.Registry, clk clock.Clock) *Trail {
	return &Trail{registry: reg, clock: clk}
}

// AdmitsFact decides by the headers alone. What Kanri did and what an operator of Kumi did to the tenant enter with the
// trail off too, or the customer would not see it, nor that the trail was turned off (ADR 41 section 6).
func (t *Trail) AdmitsFact(record *kgo.Record) bool {
	event := cloudevent.ReadEnvelope(record)
	return event.Type == kanriFactType || event.ByOperator || t.registry.Admits(event.TenantID, Extension, event.Time)
}

// AdmitsName asks no period: the topic of the names keeps only the last one of each actor and is read once, so a name
// refused with the trail off would be missing after the customer turns it on (ADR 27). It stops with the erasure of the
// tenant (ADR 44).
func (t *Trail) AdmitsName(record *kgo.Record) bool {
	return !t.registry.IsEntryClosed(cloudevent.ReadEnvelope(record).TenantID)
}

// AdmitsAccess has no exception: the access of an operator is not a fact.
func (t *Trail) AdmitsAccess(tenantID ids.UUID, at time.Time) bool {
	return t.registry.Admits(tenantID, Extension, at)
}

// ShouldRecordAccess is AdmitsAccess for an access of this instant, so the API does not emit what the ingest refuses.
func (t *Trail) ShouldRecordAccess(tenantID ids.UUID) bool {
	return t.registry.Admits(tenantID, Extension, t.clock.Now())
}

// IsOn follows the last known state, however old: in doubt AdmitsFact admits, and that would open the loops of every
// tenant.
func (t *Trail) IsOn(tenantID ids.UUID) bool {
	rec, ok := t.registry.Lookup(tenantID)
	return ok && rec.IsExtensionOn(Extension, t.clock.Now())
}

// FindCaptureStart looks at the period of the event, not at the current one, so a replay gives the same entry. An
// event outside every period, admitted in doubt, has nothing before it to be compared with.
func (t *Trail) FindCaptureStart(tenantID ids.UUID, at time.Time) time.Time {
	rec, ok := t.registry.Lookup(tenantID)
	if !ok || rec.Extensions == nil || rec.Extensions[Extension].AlwaysOn {
		return time.Time{}
	}
	if window, found := rec.Extensions[Extension].FindWindow(at); found {
		return window.From
	}
	return at
}
