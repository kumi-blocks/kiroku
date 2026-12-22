package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
)

const (
	tenantLoopsName = "tenant-loops"
	idlePassName    = "idle-pass"
)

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

type supervisorConfig struct {
	Tenants tenantLister
	// IsOn says whether the tenant has the trail on now.
	IsOn  func(tenantID ids.UUID) bool
	Loops []TenantLoop
	Scan  time.Duration
	// IdleInterval is the time between two passes over a tenant with the trail off.
	IdleInterval time.Duration
	Logger       *slog.Logger
}

// tenantSupervisor runs the loops once per tenant of the tenant registry, in any status: a suspended tenant still
// has entries to relay, sign and archive (ADR 21 section 3). It starts them for every tenant that shows up later and
// stops them for a tenant that leaves the registry. A tenant with the trail off has no loop: one pass an hour does the
// work of all of them, for the entries it kept and the few facts that still enter (ADR 41 section 4). Every scan asks
// for the switch again, because no event arrives at the instant it takes effect.
type tenantSupervisor struct {
	cfg     supervisorConfig
	logger  *slog.Logger
	running map[ids.UUID]*tenantRun
}

// tenantRun is what runs for one tenant. work follows the order of the loops.
type tenantRun struct {
	on     bool
	work   []func(ctx context.Context) error
	cancel context.CancelFunc
	done   chan struct{}
}

func newTenantSupervisor(cfg supervisorConfig) *tenantSupervisor {
	return &tenantSupervisor{cfg: cfg, logger: cfg.Logger.With("component", tenantLoopsName), running: map[ids.UUID]*tenantRun{}}
}

func (s *tenantSupervisor) Name() string { return tenantLoopsName }

func (s *tenantSupervisor) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	ticker := time.NewTicker(s.cfg.Scan)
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
	tenants := s.cfg.Tenants.ListTenants()
	listed := make(map[ids.UUID]bool, len(tenants))
	for _, tenant := range tenants {
		listed[tenant.ID] = true
		on := s.cfg.IsOn(tenant.ID)
		run, ok := s.running[tenant.ID]
		if ok && run.on == on {
			continue
		}
		if !ok {
			work, err := s.buildWork(tenant)
			if err != nil {
				s.logger.ErrorContext(ctx, "start tenant loops failed", "tenant_id", tenant.ID.String(), "error", err)
				continue
			}
			run = &tenantRun{work: work}
			s.running[tenant.ID] = run
		}
		s.startTenant(ctx, wg, tenant, run, on)
	}
	for id, run := range s.running {
		if listed[id] {
			continue
		}
		run.cancel()
		delete(s.running, id)
		s.logger.InfoContext(ctx, "tenant loops stopped", "tenant_id", id.String())
	}
}

func (s *tenantSupervisor) buildWork(tenant tenancy.Tenant) ([]func(context.Context) error, error) {
	work := make([]func(context.Context) error, 0, len(s.cfg.Loops))
	for _, l := range s.cfg.Loops {
		run, err := l.Build(tenant)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", l.Name, err)
		}
		work = append(work, run)
	}
	return work, nil
}

// startTenant replaces what runs for the tenant. The new mode waits for the old one to end, so two of them never work
// on the same export or month.
func (s *tenantSupervisor) startTenant(ctx context.Context, wg *sync.WaitGroup, tenant tenancy.Tenant, run *tenantRun, on bool) {
	previous := run.done
	if run.cancel != nil {
		run.cancel()
	}
	tenantCtx, cancel := context.WithCancel(tenancy.WithTenant(ctx, tenant))
	done := make(chan struct{})
	run.on, run.cancel, run.done = on, cancel, done
	wg.Go(func() {
		defer close(done)
		if previous != nil {
			<-previous
		}
		if on {
			s.runLoops(tenantCtx, tenant.ID, run.work)
		} else {
			s.runIdle(tenantCtx, tenant.ID, run.work)
		}
	})
	s.logger.InfoContext(ctx, "tenant loops started", "tenant_id", tenant.ID.String(), "trail_on", on)
}

func (s *tenantSupervisor) runLoops(ctx context.Context, tenantID ids.UUID, work []func(context.Context) error) {
	var wg sync.WaitGroup
	defer wg.Wait()
	for i, l := range s.cfg.Loops {
		wg.Go(func() { s.poll(ctx, l.Name, l.Interval, tenantID, work[i]) })
	}
}

// runIdle does the first pass at once: what the loops left when the trail went off does not wait, and a process that
// restarts often still reaches these tenants.
func (s *tenantSupervisor) runIdle(ctx context.Context, tenantID ids.UUID, work []func(context.Context) error) {
	pass := func(ctx context.Context) error {
		var problems []error
		for i, l := range s.cfg.Loops {
			if ctx.Err() != nil {
				break
			}
			if err := work[i](ctx); err != nil {
				problems = append(problems, fmt.Errorf("%s: %w", l.Name, err))
			}
		}
		return errors.Join(problems...)
	}
	if ctx.Err() != nil {
		return
	}
	if err := pass(ctx); err != nil {
		s.logger.ErrorContext(ctx, "first idle pass failed", "tenant_id", tenantID.String(), "error", err)
	}
	s.poll(ctx, idlePassName, s.cfg.IdleInterval, tenantID, pass)
}

func (s *tenantSupervisor) poll(ctx context.Context, name string, interval time.Duration, tenantID ids.UUID, run func(context.Context) error) {
	loop := app.NewPollingLoop(name+"-"+tenantID.String(), interval, s.logger, run)
	if err := loop.Run(ctx); err != nil {
		s.logger.ErrorContext(ctx, "tenant loop stopped", "loop", name, "tenant_id", tenantID.String(), "error", err)
	}
}

func (s *tenantSupervisor) stopAll() {
	for id, run := range s.running {
		run.cancel()
		delete(s.running, id)
	}
}
