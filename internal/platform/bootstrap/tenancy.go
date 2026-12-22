package bootstrap

import (
	"context"
	"log/slog"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
)

// TenantSource is what the process knows about its tenants: the registry, when the trail of each one is on, and the
// wait for the first load, before which every tenant is unknown.
type TenantSource struct {
	Registry   *tenantregistry.Registry
	Trail      *tenants.Trail
	WaitLoaded func(ctx context.Context) error
}

// BuildTenantSource loads the tenant registry from TENANCY_FEED (ADR 13, ADR 21): the API admits a tenant by it, the
// ingest admits an event by it and the relay, checkpoint, archive, export and retention loops go through every tenant
// it holds. No license is checked: the commercial state of a customer never stops its trail (ADR 39).
func BuildTenantSource(cfg Config, logger *slog.Logger) (TenantSource, tenantregistry.Feed, error) {
	reg := tenantregistry.New()
	feed, err := tenantregistry.NewFeed(cfg.Registry, reg, cfg.KafkaBrokers, logger)
	if err != nil {
		return TenantSource{}, nil, err
	}
	logger.Info("reading tenants from the tenant registry", "feed", cfg.Registry.Feed, "extension", tenants.Extension)
	return TenantSource{Registry: reg, Trail: tenants.NewTrail(reg, clock.System()), WaitLoaded: feed.WaitLoaded}, feed, nil
}

// addTenantSource builds the registry once per process and runs its feed with the API, or with the workers when
// the process serves no API.
func addTenantSource(a *app.App, cfg Config) (TenantSource, error) {
	source, feed, err := BuildTenantSource(cfg, a.Logger())
	if err != nil {
		return TenantSource{}, err
	}
	if a.RunMode().RunsAPI() {
		a.AddAPI(feed)
	} else {
		a.AddWorker(feed)
	}
	a.AddReadinessCheck("tenant-registry", feed.Ready)
	return source, nil
}

// NewTenantGate is the request resolver: it admits every active tenant, with the trail on or off, because what is
// recorded stays readable, verifiable and exportable (ADR 41 section 4).
func NewTenantGate(reg *tenantregistry.Registry) (*tenantregistry.Gate, error) {
	return tenantregistry.NewExtensionReadGate(reg, tenants.Extension)
}

// NewSettingsGate refuses the tenant with the trail off: it guards the change of settings only.
func NewSettingsGate(reg *tenantregistry.Registry) (*tenantregistry.Gate, error) {
	return tenantregistry.NewExtensionGate(reg, tenants.Extension)
}
