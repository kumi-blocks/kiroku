package bootstrap

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

const tenantLoopsName = "tenant-loops"

type tenantLister interface {
	ListTenants() []tenancy.Tenant
}

// TenantLoop is a polling loop that runs once per tenant, with the tenant in its context. Build makes the work of one
// tenant once, when its loops start.
type TenantLoop struct {
	Name     string
	Interval time.Duration
	Build    func(tenant tenancy.Tenant) (func(ctx context.Context) error, error)
}

// runEveryTenant is a TenantLoop whose work is the same for every tenant.
func runEveryTenant(name string, interval time.Duration, run func(ctx context.Context) error) TenantLoop {
	return TenantLoop{Name: name, Interval: interval, Build: func(tenancy.Tenant) (func(context.Context) error, error) { return run, nil }}
}

// tenantSupervisor runs the loops once per tenant of the tenant registry, in any status: a suspended tenant still
// has entries to relay, sign and archive (ADR 21 section 3). It starts them for every tenant that shows up later and
// stops them for a tenant that leaves the registry.
type tenantSupervisor struct {
	tenants tenantLister
	loops   []TenantLoop
	scan    time.Duration
	logger  *slog.Logger

	running map[ids.UUID]context.CancelFunc
}

func newTenantSupervisor(tenants tenantLister, loops []TenantLoop, scan time.Duration, logger *slog.Logger) *tenantSupervisor {
	return &tenantSupervisor{tenants: tenants, loops: loops, scan: scan, logger: logger.With("component", tenantLoopsName), running: map[ids.UUID]context.CancelFunc{}}
}

func (s *tenantSupervisor) Name() string { return tenantLoopsName }

func (s *tenantSupervisor) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	ticker := time.NewTicker(s.scan)
	defer ticker.Stop()
	for {
		s.syncTenantLoops(ctx, &wg)
		select {
		case <-ctx.Done():
			s.stopAll()
			return nil
		case <-ticker.C:
		}
	}
}

func (s *tenantSupervisor) syncTenantLoops(ctx context.Context, wg *sync.WaitGroup) {
	tenants := s.tenants.ListTenants()
	listed := make(map[ids.UUID]bool, len(tenants))
	for _, tenant := range tenants {
		listed[tenant.ID] = true
		if _, ok := s.running[tenant.ID]; ok {
			continue
		}
		s.startTenant(ctx, wg, tenant)
	}
	for id, cancel := range s.running {
		if listed[id] {
			continue
		}
		cancel()
		delete(s.running, id)
		s.logger.InfoContext(ctx, "tenant loops stopped", "tenant_id", id.String())
	}
}

func (s *tenantSupervisor) startTenant(ctx context.Context, wg *sync.WaitGroup, tenant tenancy.Tenant) {
	runs := make([]func(context.Context) error, 0, len(s.loops))
	for _, l := range s.loops {
		run, err := l.Build(tenant)
		if err != nil {
			s.logger.ErrorContext(ctx, "start tenant loops failed", "loop", l.Name, "tenant_id", tenant.ID.String(), "error", err)
			return
		}
		runs = append(runs, run)
	}
	tenantCtx, cancel := context.WithCancel(tenancy.WithTenant(ctx, tenant))
	s.running[tenant.ID] = cancel
	for i, l := range s.loops {
		loop := app.NewPollingLoop(l.Name+"-"+tenant.ID.String(), l.Interval, s.logger, runs[i])
		wg.Go(func() {
			if err := loop.Run(tenantCtx); err != nil {
				s.logger.ErrorContext(ctx, "tenant loop stopped", "loop", l.Name, "tenant_id", tenant.ID.String(), "error", err)
			}
		})
	}
	s.logger.InfoContext(ctx, "tenant loops started", "tenant_id", tenant.ID.String())
}

func (s *tenantSupervisor) stopAll() {
	for id, cancel := range s.running {
		cancel()
		delete(s.running, id)
	}
}
