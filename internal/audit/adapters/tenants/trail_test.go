package tenants

import (
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	turnedOn    = time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	turnedOff   = turnedOn.AddDate(0, 0, 10)
	turnedOnTwo = turnedOff.AddDate(0, 0, 5)
)

func newRegistry(records ...registry.Record) *registry.Registry {
	reg := registry.New()
	for _, rec := range records {
		reg.Apply(rec)
	}
	return reg
}

func buildRecord(kind tenancy.Kind, extensions map[string]registry.Extension, products ...string) registry.Record {
	contracted := map[string]tenancy.Entitlement{}
	for _, product := range products {
		contracted[product] = tenancy.Entitlement{}
	}
	return registry.Record{TenantID: ids.NewV7(), Version: 1, Status: tenancy.StatusActive, Kind: kind, Products: contracted, Extensions: extensions}
}

func buildWithGap() registry.Record {
	return buildRecord(tenancy.KindSaaS, map[string]registry.Extension{Extension: {Windows: []registry.Window{
		{From: turnedOn, To: &turnedOff}, {From: turnedOnTwo},
	}}}, "kura")
}

func buildEvent(topic, eventType string, tenantID ids.UUID, at time.Time, headers ...kgo.RecordHeader) *kgo.Record {
	return &kgo.Record{Topic: topic, Headers: append([]kgo.RecordHeader{
		{Key: cloudevent.HeaderType, Value: []byte(eventType)},
		{Key: cloudevent.HeaderTenantID, Value: []byte(tenantID.String())},
		{Key: cloudevent.HeaderTime, Value: []byte(at.Format(time.RFC3339Nano))},
	}, headers...)}
}

// TestAFactIsAdmittedByWhenItHappened asks at three instants, as a consumer in time, a delayed one and a replay do:
// the answer is always the one of the instant of the event.
func TestAFactIsAdmittedByWhenItHappened(t *testing.T) {
	rec := buildWithGap()
	operator := kgo.RecordHeader{Key: cloudevent.HeaderOperator, Value: []byte(cloudevent.OperatorValue)}
	const holder, kagi = "kura.holder.updated.v1", "kagi.audit.recorded.v1"
	cases := map[string]struct {
		record *kgo.Record
		want   bool
	}{
		"while on":                        {buildEvent("kura.holder.v1", holder, rec.TenantID, turnedOn), true},
		"last instant on":                 {buildEvent("kura.holder.v1", holder, rec.TenantID, turnedOff.Add(-time.Nanosecond)), true},
		"first instant off":               {buildEvent("kura.holder.v1", holder, rec.TenantID, turnedOff), false},
		"last instant off":                {buildEvent("kura.holder.v1", holder, rec.TenantID, turnedOnTwo.Add(-time.Nanosecond)), false},
		"on again":                        {buildEvent("kura.holder.v1", holder, rec.TenantID, turnedOnTwo), true},
		"off, a customer in Kagi":         {buildEvent("kagi.audit.v1", kagi, rec.TenantID, turnedOff), false},
		"off, an operator in Kagi":        {buildEvent("kagi.audit.v1", kagi, rec.TenantID, turnedOff, operator), true},
		"off, Kanri":                      {buildEvent("kanri.audit.v1", "kanri.audit.recorded.v1", rec.TenantID, turnedOff), true},
		"off, Kanri replayed":             {buildEvent("kiroku.retry", "kanri.audit.recorded.v1", rec.TenantID, turnedOff), true},
		"off, Kura replayed":              {buildEvent("kiroku.retry", holder, rec.TenantID, turnedOff), false},
		"off, another type on that topic": {buildEvent("kanri.audit.v1", holder, rec.TenantID, turnedOff), false},
		"a tenant nobody knows":           {buildEvent("kura.holder.v1", holder, ids.NewV7(), turnedOff), true},
		"no time":                         {&kgo.Record{Headers: buildEvent("", holder, rec.TenantID, turnedOff).Headers[:2]}, true},
	}
	for _, now := range []time.Time{turnedOn, turnedOff.Add(time.Hour), turnedOnTwo.AddDate(0, 0, 3)} {
		trail := NewTrail(newRegistry(rec), clock.NewFake(now))
		for name, tc := range cases {
			if got := trail.AdmitsFact(tc.record); got != tc.want {
				t.Errorf("%s, consumed at %s: admitted = %v", name, now, got)
			}
		}
	}
}

func TestAnAccessHasNoException(t *testing.T) {
	rec := buildWithGap()
	trail := NewTrail(newRegistry(rec), clock.NewFake(turnedOff))
	if !trail.AdmitsAccess(rec.TenantID, turnedOff.Add(-time.Second)) || trail.AdmitsAccess(rec.TenantID, turnedOff) {
		t.Fatal("accesses are not split at the switch")
	}
	if trail.ShouldRecordAccess(rec.TenantID) || !trail.ShouldRecordAccess(ids.NewV7()) {
		t.Fatal("the API emits what the ingest refuses, or drops the access of a tenant it does not know")
	}
}

// TestTheSwitchWaitsForItsInstant is the 2 minutes of notice: both instants of a switch are in the future.
func TestTheSwitchWaitsForItsInstant(t *testing.T) {
	rec := buildWithGap()
	clk := clock.NewFake(turnedOff.Add(-2 * time.Minute))
	trail := NewTrail(newRegistry(rec), clk)
	for _, step := range []struct {
		at   time.Time
		want bool
	}{
		{turnedOff.Add(-2 * time.Minute), true}, {turnedOff, false}, {turnedOnTwo.Add(-2 * time.Minute), false}, {turnedOnTwo, true},
	} {
		clk.Set(step.at)
		if trail.IsOn(rec.TenantID) != step.want {
			t.Errorf("on at %s = %v", step.at, !step.want)
		}
	}
}

func TestWhoHasTheTrailOn(t *testing.T) {
	alwaysOn := map[string]registry.Extension{Extension: {AlwaysOn: true}}
	cases := map[string]struct {
		rec  registry.Record
		want bool
	}{
		"the platform":             {buildRecord(tenancy.KindPlatform, alwaysOn), true},
		"the account of a byoc":    {buildRecord(tenancy.KindBYOC, alwaysOn), true},
		"never turned on":          {buildRecord(tenancy.KindSaaS, map[string]registry.Extension{}, "kura"), false},
		"older record, with it":    {buildRecord(tenancy.KindSaaS, nil, "kura", "kiroku"), true},
		"older record, without it": {buildRecord(tenancy.KindSaaS, nil, "kura"), false},
		"listed only as a product": {buildRecord(tenancy.KindSaaS, map[string]registry.Extension{}, "kiroku"), false},
		"another extension is on":  {buildRecord(tenancy.KindSaaS, map[string]registry.Extension{"nagare": {AlwaysOn: true}}), false},
	}
	for name, tc := range cases {
		trail := NewTrail(newRegistry(tc.rec), clock.NewFake(turnedOff))
		if got := trail.IsOn(tc.rec.TenantID); got != tc.want {
			t.Errorf("%s: on = %v", name, got)
		}
		if tc.want && !trail.FindCaptureStart(tc.rec.TenantID, turnedOff).IsZero() {
			t.Errorf("%s: the capture has a start", name)
		}
	}
	if NewTrail(registry.New(), clock.System()).IsOn(ids.NewV7()) {
		t.Error("the loops of an unknown tenant are open")
	}
}

func TestCaptureStartsInThePeriodOfTheEvent(t *testing.T) {
	rec := buildWithGap()
	trail := NewTrail(newRegistry(rec), clock.NewFake(turnedOnTwo.AddDate(0, 1, 0)))
	inTheGap := turnedOff.Add(time.Hour)
	for at, want := range map[time.Time]time.Time{
		turnedOn.Add(time.Hour): turnedOn, turnedOnTwo: turnedOnTwo, turnedOnTwo.Add(time.Hour): turnedOnTwo, inTheGap: inTheGap,
	} {
		if got := trail.FindCaptureStart(rec.TenantID, at); !got.Equal(want) {
			t.Errorf("capture start at %s = %s, want %s", at, got, want)
		}
	}
	if !trail.FindCaptureStart(ids.NewV7(), turnedOff).IsZero() {
		t.Error("a tenant nobody knows has a capture start")
	}
}

// TestANameIsAdmittedAtAnyTime differs from a fact in the gap of the trail, and stops with the erasure of the tenant.
func TestANameIsAdmittedAtAnyTime(t *testing.T) {
	const labeled = "kagi.actor.labeled.v1"
	rec := buildWithGap()
	reg := newRegistry(rec)
	trail := NewTrail(reg, clock.NewFake(turnedOff))
	if !trail.AdmitsName(buildEvent("kagi.actor.v1", labeled, rec.TenantID, turnedOff)) || !trail.AdmitsName(buildEvent("kagi.actor.v1", labeled, ids.NewV7(), turnedOff)) {
		t.Fatal("a name with the trail off, or of a tenant nobody knows, was refused")
	}
	for i, tc := range []struct {
		mode tenancy.ErasureMode
		want bool
	}{{tenancy.ErasureSimulate, true}, {tenancy.ErasureDrain, true}, {tenancy.ErasureErase, false}, {tenancy.ErasurePaused, false}, {tenancy.ErasureVerify, false}} {
		rec.Version, rec.Status, rec.Erasure = int64(i+2), tenancy.StatusClosed, &registry.Erasure{ID: ids.NewV7(), Mode: tc.mode}
		reg.Apply(rec)
		if got := trail.AdmitsName(buildEvent("kagi.actor.v1", labeled, rec.TenantID, turnedOn)); got != tc.want {
			t.Errorf("%s: admitted = %v", tc.mode, got)
		}
	}
}
