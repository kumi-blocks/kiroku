package bootstrap

import (
	"log/slog"

	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
)

// BuildTenantRegistry loads the tenant registry from TENANCY_FEED (ADR 13, ADR 21): the API admits a tenant by it and
// the relay, checkpoint, archive, export and retention loops go through every tenant it holds.
func BuildTenantRegistry(cfg Config, logger *slog.Logger) (*tenantregistry.Registry, tenantregistry.Feed, error) {
	reg := tenantregistry.New()
	feed, err := tenantregistry.NewFeed(cfg.Registry, reg, cfg.KafkaBrokers, logger)
	if err != nil {
		return nil, nil, err
	}
	logger.Info("reading tenants from the tenant registry", "feed", cfg.Registry.Feed, "product", productName)
	return reg, feed, nil
}

// addTenantRegistry builds the registry once per process and runs its feed with the API, or with the workers when
// the process serves no API.
func addTenantRegistry(a *app.App, cfg Config) (*tenantregistry.Registry, error) {
	reg, feed, err := BuildTenantRegistry(cfg, a.Logger())
	if err != nil {
		return nil, err
	}
	if a.RunMode().RunsAPI() {
		a.AddAPI(feed)
	} else {
		a.AddWorker(feed)
	}
	a.AddReadinessCheck("tenant-registry", feed.Ready)
	return reg, nil
}

// NewTenantGate is the request resolver: it admits only active tenants that contracted kiroku (ADR 21 section 3).
func NewTenantGate(reg *tenantregistry.Registry) (*tenantregistry.Gate, error) {
	return tenantregistry.NewGate(reg, productName)
}
