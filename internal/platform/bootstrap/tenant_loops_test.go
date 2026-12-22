package bootstrap

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
)

const testTick = 5 * time.Millisecond

// loopLog counts the runs of each loop per tenant, and the most that ran at once for one tenant.
type loopLog struct {
	mu      sync.Mutex
	runs    map[ids.UUID][]string
	active  map[string]int
	overlap bool
}

func newLoopLog() *loopLog {
	return &loopLog{runs: map[ids.UUID][]string{}, active: map[string]int{}}
}

func (l *loopLog) buildLoop(name string, interval time.Duration, err error) TenantLoop {
	return runEveryTenant(name, interval, func(ctx context.Context) error {
		tenant, tenantErr := tenancy.Require(ctx)
		if tenantErr != nil {
			return tenantErr
		}
		key := name + tenant.ID.String()
		l.mu.Lock()
		l.runs[tenant.ID] = append(l.runs[tenant.ID], name)
		l.active[key]++
		l.overlap = l.overlap || l.active[key] > 1
		l.mu.Unlock()
		time.Sleep(time.Millisecond)
		l.mu.Lock()
		l.active[key]--
		l.mu.Unlock()
		return err
	})
}

func (l *loopLog) list(tenantID ids.UUID) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.runs[tenantID])
}

func (l *loopLog) clear() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runs = map[ids.UUID][]string{}
}

func waitUntil(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func startSupervisor(t *testing.T, reg *registry.Registry, clk clock.Clock, idle time.Duration, loops ...TenantLoop) {
	t.Helper()
	supervisor := newTenantSupervisor(supervisorConfig{
		Tenants: reg, IsOn: tenants.NewTrail(reg, clk).IsOn, Loops: loops, Scan: testTick, IdleInterval: idle,
		Logger: slog.New(slog.DiscardHandler),
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = supervisor.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

func buildTenantRecord(kind tenancy.Kind, extension registry.Extension) registry.Record {
	return registry.Record{
		TenantID: ids.NewV7(), Version: 1, Status: tenancy.StatusActive, Kind: kind,
		Extensions: map[string]registry.Extension{tenants.Extension: extension},
	}
}

// TestATenantWithTheTrailOffHasNoLoop leaves it one pass over every loop, in order, even when one of them fails, and
// nothing else until the next hour. The platform and the account of a BYOC customer have no switch and keep the loops.
func TestATenantWithTheTrailOffHasNoLoop(t *testing.T) {
	reg, log := registry.New(), newLoopLog()
	off := buildTenantRecord(tenancy.KindSaaS, registry.Extension{})
	platform := buildTenantRecord(tenancy.KindPlatform, registry.Extension{AlwaysOn: true})
	byoc := buildTenantRecord(tenancy.KindBYOC, registry.Extension{AlwaysOn: true})
	for _, rec := range []registry.Record{off, platform, byoc} {
		reg.Apply(rec)
	}
	startSupervisor(t, reg, clock.System(), time.Hour,
		log.buildLoop("checkpoint", testTick, errors.New("no key")), log.buildLoop("outbox-relay", testTick, nil))

	waitUntil(t, "the loops of the tenants without a switch", func() bool {
		return len(log.list(platform.TenantID)) >= 20 && len(log.list(byoc.TenantID)) >= 20
	})
	if got := log.list(off.TenantID); !slices.Equal(got, []string{"checkpoint", "outbox-relay"}) {
		t.Fatalf("runs with the trail off = %v, want one pass", got)
	}
}

func TestThePassRepeatsAtItsInterval(t *testing.T) {
	reg, log := registry.New(), newLoopLog()
	off := buildTenantRecord(tenancy.KindSaaS, registry.Extension{})
	reg.Apply(off)
	startSupervisor(t, reg, clock.System(), testTick, log.buildLoop("retention", time.Hour, nil))
	waitUntil(t, "three passes", func() bool { return len(log.list(off.TenantID)) >= 3 })
}

// TestTheLoopsFollowTheSwitchAtItsInstant changes nothing in the registry when the switch takes effect: only the time
// passes. The two modes never run the same work at once.
func TestTheLoopsFollowTheSwitchAtItsInstant(t *testing.T) {
	now := time.Now()
	clk := clock.NewFake(now)
	turnsOff, turnsOn := now.Add(2*time.Minute), now.Add(time.Hour)
	reg, log := registry.New(), newLoopLog()
	rec := buildTenantRecord(tenancy.KindSaaS, registry.Extension{Windows: []registry.Window{
		{From: now.Add(-time.Hour), To: &turnsOff}, {From: turnsOn},
	}})
	reg.Apply(rec)
	startSupervisor(t, reg, clk, time.Hour, log.buildLoop("export", testTick, nil))
	waitUntil(t, "the loop before the switch", func() bool { return len(log.list(rec.TenantID)) >= 5 })

	clk.Set(turnsOff)
	time.Sleep(20 * testTick)
	log.clear()
	time.Sleep(20 * testTick)
	if got := log.list(rec.TenantID); len(got) != 0 {
		t.Fatalf("%d runs after the trail went off", len(got))
	}

	clk.Set(turnsOn)
	waitUntil(t, "the loop after the trail is on again", func() bool { return len(log.list(rec.TenantID)) >= 5 })
	log.mu.Lock()
	defer log.mu.Unlock()
	if log.overlap {
		t.Fatal("the same work ran twice at once")
	}
}

func TestATenantThatLeavesTheRegistryStops(t *testing.T) {
	reg, log := registry.New(), newLoopLog()
	rec := buildTenantRecord(tenancy.KindSaaS, registry.Extension{AlwaysOn: true})
	reg.Apply(rec)
	startSupervisor(t, reg, clock.System(), time.Hour, log.buildLoop("export", testTick, nil))
	waitUntil(t, "the loop", func() bool { return len(log.list(rec.TenantID)) > 0 })
	reg.Remove(rec.TenantID)
	time.Sleep(20 * testTick)
	log.clear()
	time.Sleep(20 * testTick)
	if got := log.list(rec.TenantID); len(got) != 0 {
		t.Fatalf("%d runs of a tenant that left", len(got))
	}
}
