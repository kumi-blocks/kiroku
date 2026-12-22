package bootstrap

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kumi-blocks/libs/kumi-auth/go/accessaudit"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-auth/go/rotation"
	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys"
	keyslocal "github.com/kumi-blocks/libs/kumi-keys/go/keys/localkey"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys/vaulttransit"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	"github.com/kumi-blocks/libs/kumi-runtime/go/config"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"

	"github.com/kumi-blocks/libs/kumi-storage/go/storage"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/keyport"
	"github.com/kumi-blocks/kiroku/internal/audit/adapters/objectstore"
	"github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/platform/httpkit"
)

const (
	serviceName  = "platform-kiroku"
	schemaSuffix = "kiroku"
	// keysCipherKey only satisfies the key port, which opens a cipher key; Kiroku encrypts nothing with it.
	keysCipherKey = "kiroku-unused"
)

func Run(ctx context.Context, version string) error {
	a, err := app.New(ctx, app.Options{ServiceName: serviceName, Version: version})
	if err != nil {
		return err
	}
	cfg, err := config.Load[Config]()
	if err != nil {
		return err
	}
	if err = CheckConfig(cfg); err != nil {
		return err
	}
	workers, err := parseWorkerSelection(cfg, a.RunMode().RunsWorker())
	if err != nil {
		return err
	}
	if err = checkWorkerConfig(cfg, workers); err != nil {
		return err
	}
	source, err := addTenantSource(a, cfg)
	if err != nil {
		return err
	}
	deps, err := openDependencies(ctx, a, cfg, workers)
	if err != nil {
		return err
	}
	defer deps.close()
	closeAPI, err := addComponents(a, cfg, source, deps, workers)
	if err != nil {
		return err
	}
	defer closeAPI()
	return a.Run(ctx)
}

// dependencies are what the API and the workers share: the pools, the archive and exports buckets and the
// checkpoint signer. The last three are nil in an installation without them (ADR 23 section 14).
type dependencies struct {
	api         *postgres.DB
	jobs        *postgres.DB
	maintenance *postgres.DB
	partitions  *pgxpool.Pool
	archive     domain.ArchiveStore
	exports     domain.ExportStore
	signer      domain.CheckpointSigner
	pools       []*pgxpool.Pool
}

func openDependencies(ctx context.Context, a *app.App, cfg Config, workers Workers) (dependencies, error) {
	var deps dependencies
	err := deps.openDatabases(ctx, a, cfg, a.RunMode().RunsAPI() || workers.Ingest || workers.Access, workers.goesThroughTenants(), workers.Retention)
	if err == nil {
		err = deps.openStorage(ctx, a, cfg.Storage, a.RunMode().RunsAPI() || workers.Archive || workers.Export || workers.Retention)
	}
	if err == nil {
		err = deps.openSigner(ctx, a.Logger(), cfg, a.RunMode().RunsAPI() || workers.Checkpoint)
	}
	if err != nil {
		deps.close()
		return dependencies{}, err
	}
	return deps, nil
}

// openDatabases opens the API's pool, the jobs pool for the loops that go through every tenant and the owner's pool
// for the retention, each on a role of its own (ADR 07, ADR 23 section 6).
func (d *dependencies) openDatabases(ctx context.Context, a *app.App, cfg Config, needsAPI, needsJobs, needsMaintenance bool) error {
	open := func(name, url string) (*pgxpool.Pool, error) {
		dbCfg := cfg.Database
		dbCfg.URL = url
		pool, err := postgres.NewPool(ctx, dbCfg)
		if err != nil {
			return nil, err
		}
		d.pools = append(d.pools, pool)
		a.AddReadinessCheck(name, postgres.NewReadinessCheck(pool))
		return pool, nil
	}
	if needsAPI {
		pool, err := open("postgres", cfg.Database.URL)
		if err != nil {
			return err
		}
		d.api = newDB(pool, cfg)
	}
	if needsJobs {
		pool, err := open("postgres-jobs", cfg.JobsDatabaseURL)
		if err != nil {
			return err
		}
		d.jobs = newDB(pool, cfg)
	}
	if needsMaintenance {
		pool, err := open("postgres-maintenance", cfg.MaintenanceDatabaseURL)
		if err != nil {
			return err
		}
		d.maintenance = newDB(pool, cfg)
		d.partitions = pool
	}
	return nil
}

// openStorage opens the buckets that are named. The archive bucket must have object lock and encryption at rest
// before anything starts, and both checks join the readiness (ADR 33 decision 3).
func (d *dependencies) openStorage(ctx context.Context, a *app.App, cfg objectstore.Config, needed bool) error {
	if !needed {
		return nil
	}
	if !cfg.IsConfigured() {
		a.Logger().Warn("no object storage configured: archive, purge of changes and exports are off", "variable", "KIROKU_ARCHIVE_BUCKET")
		return nil
	}
	client, err := objectstore.OpenClient(ctx, os.LookupEnv)
	if err != nil {
		return err
	}
	if cfg.ArchiveBucket != "" {
		archive, err := openArchiveStore(ctx, client, cfg.ArchiveBucket)
		if err != nil {
			return err
		}
		a.AddReadinessCheck("archive-bucket", archive.CheckLock)
		d.archive = archive
	} else {
		a.Logger().Warn("no archive bucket: archive and purge of changes are off", "variable", "KIROKU_ARCHIVE_BUCKET")
	}
	if cfg.ExportsBucket != "" {
		exports, err := openExportStore(ctx, client, cfg.ExportsBucket)
		if err != nil {
			return err
		}
		a.AddReadinessCheck("exports-bucket", exports.CheckBucket)
		d.exports = exports
	} else {
		a.Logger().Warn("no exports bucket: exports are off", "variable", "KIROKU_EXPORTS_BUCKET")
	}
	return nil
}

func openArchiveStore(ctx context.Context, client *storage.Client, name string) (*objectstore.ArchiveStore, error) {
	b, err := client.OpenBucket(ctx, name)
	if err != nil {
		return nil, err
	}
	archive, err := objectstore.NewArchiveStore(b)
	if err != nil {
		return nil, err
	}
	return archive, archive.CheckLock(ctx)
}

func openExportStore(ctx context.Context, client *storage.Client, name string) (*objectstore.ExportStore, error) {
	b, err := client.OpenBucket(ctx, name)
	if err != nil {
		return nil, err
	}
	exports, err := objectstore.NewExportStore(b)
	if err != nil {
		return nil, err
	}
	return exports, exports.CheckBucket(ctx)
}

func (d *dependencies) openSigner(ctx context.Context, logger *slog.Logger, cfg Config, needed bool) error {
	if !needed {
		return nil
	}
	if os.Getenv("KEYS_PROVIDER") == "" {
		logger.Warn("no key port configured: checkpoints are not signed", "variable", "KEYS_PROVIDER")
		return nil
	}
	signer, err := OpenCheckpointSigner(ctx, cfg.SigningRing, os.LookupEnv)
	if err != nil {
		return err
	}
	d.signer = signer
	return nil
}

// OpenCheckpointSigner opens the key port of KEYS_* with the local and Vault Transit providers (ADR 22).
func OpenCheckpointSigner(ctx context.Context, ring string, lookup func(string) (string, bool)) (*keyport.Signer, error) {
	keysCfg, err := keys.ConfigFromLookup(lookup)
	if err != nil {
		return nil, err
	}
	if keysCfg.CipherKey == "" {
		keysCfg.CipherKey = keysCipherKey
	}
	port, err := keys.Open(ctx, keysCfg, keyslocal.Factory{}, vaulttransit.Factory{})
	if err != nil {
		return nil, err
	}
	return keyport.NewSigner(port.Signer(), ring), nil
}

func (d dependencies) close() {
	for _, pool := range d.pools {
		pool.Close()
	}
}

func newDB(pool *pgxpool.Pool, cfg Config) *postgres.DB {
	return postgres.NewDB(pool, postgres.WithSchema(cfg.Schema, schemaSuffix))
}

func addComponents(a *app.App, cfg Config, source TenantSource, deps dependencies, workers Workers) (func(), error) {
	closeAPI := func() {}
	var err error
	if a.RunMode().RunsAPI() {
		if closeAPI, err = addAPI(a, cfg, source, deps); err != nil {
			return func() {}, err
		}
	}
	if !a.RunMode().RunsWorker() {
		return closeAPI, nil
	}
	closeWorkers, err := addWorkers(a, cfg, source, deps, workers)
	return func() { closeWorkers(); closeAPI() }, err
}

func parseWorkerSelection(cfg Config, runsWorker bool) (Workers, error) {
	if !runsWorker {
		return Workers{}, nil
	}
	return ParseWorkers(cfg.Workers)
}

func addAPI(a *app.App, cfg Config, source TenantSource, deps dependencies) (func(), error) {
	docsMode, err := httpkit.ParseDocsMode(cfg.APIDocsMode)
	if err != nil {
		return func() {}, err
	}
	gate, err := NewTenantGate(source.Registry)
	if err != nil {
		return func() {}, err
	}
	settingsGate, err := NewSettingsGate(source.Registry)
	if err != nil {
		return func() {}, err
	}
	verifier, keySet, err := buildVerifier(cfg.Auth, a.Logger())
	if err != nil {
		return func() {}, err
	}
	if err = addKeyRotationWatcher(a, cfg.AuthRotationBrokers, keySet); err != nil {
		return func() {}, err
	}
	recorder, err := addAccessRecorder(a, cfg, source.Trail)
	if err != nil {
		return func() {}, err
	}
	rateLimit, closeLimiter, err := NewRateLimit(cfg.RateLimit, a.Logger())
	if err != nil {
		return func() {}, err
	}
	router, err := NewAPIRouter(APIRouterConfig{
		Routes:   NewAuditRoutes(deps.api, settingsGate, deps.exports, deps.signer, clock.System(), a.Logger()),
		Verifier: verifier, Resolver: gate, RateLimit: rateLimit, AccessRecorder: recorder, DocsMode: docsMode, Logger: a.Logger(),
	})
	if err != nil {
		closeLimiter()
		return func() {}, err
	}
	a.AddHTTPAPI("http-api", router)
	return closeLimiter, nil
}

// addAccessRecorder audits the reads of the trail itself like any service's (ADR 23 section 11), while the
// tenant has it on; with AUDIT_ACCESS_READS=kiroku the policy comes from the settings watcher, which joins the API's readiness.
func addAccessRecorder(a *app.App, cfg Config, trail *tenants.Trail) (auth.AccessRecorder, error) {
	source, watcher, err := accessaudit.NewSource(cfg.AccessAudit, cfg.KafkaBrokers, a.Logger())
	if err != nil {
		return nil, err
	}
	if watcher != nil {
		a.AddAPI(watcher)
		a.AddReadinessCheck(watcher.Name(), watcher.Ready)
	}
	return accessaudit.NewRecorder(accessaudit.RecorderConfig{
		Product: tenants.Extension, Source: source, Enabled: trail.ShouldRecordAccess, Logger: a.Logger(),
	})
}

func buildVerifier(cfg auth.Config, logger *slog.Logger) (*auth.Verifier, *auth.RemoteKeySet, error) {
	if err := cfg.Validate(); err != nil {
		return nil, nil, fmt.Errorf("token validation: %w", err)
	}
	keySet := auth.NewRemoteKeySet(cfg.JWKSURL, auth.WithRefresh(cfg.JWKSRefreshEvery, cfg.JWKSMinRefreshWait))
	verifier, err := auth.NewVerifier(keySet, cfg.Issuer, cfg.Audience, cfg.Leeway)
	if err != nil {
		return nil, nil, fmt.Errorf("token validation: %w", err)
	}
	logger.Info("validating tokens against jwks", "jwks_url", cfg.JWKSURL, "issuer", cfg.Issuer, "audience", cfg.Audience)
	return verifier, keySet, nil
}

// addKeyRotationWatcher refreshes the JWKS as soon as Kagi announces a rotation; without it, a new kid is fetched on first sight.
func addKeyRotationWatcher(a *app.App, brokers []string, keySet rotation.Refresher) error {
	if len(brokers) == 0 {
		return nil
	}
	watcher, err := rotation.NewWatcher(rotation.WatcherConfig{Brokers: brokers, Logger: a.Logger()}, keySet)
	if err != nil {
		return fmt.Errorf("key rotation watcher: %w", err)
	}
	a.AddAPI(watcher)
	return nil
}
