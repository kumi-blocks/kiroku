package bootstrap

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-events/go/inbox"
	"github.com/kumi-blocks/libs/kumi-events/go/relay"
	"github.com/kumi-blocks/libs/kumi-runtime/go/app"
	pgstore "github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"

	auditkafka "github.com/kumi-blocks/kiroku/internal/audit/adapters/kafka"
	auditpg "github.com/kumi-blocks/kiroku/internal/audit/adapters/postgres"
	"github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/eventsapi"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
	"github.com/kumi-blocks/kiroku/internal/audit/query"
)

const (
	eventSource        = "/kiroku"
	partitionsLoopName = "entry-partitions"
)

// NewAuditRoutes wires the API's use cases. exports and signer may be nil: exports answer KIROKU-0004 and the key set
// is empty. settingsGate decides who may change the settings.
func NewAuditRoutes(db *pgstore.DB, settingsGate tenancy.Resolver, exports domain.ExportStore, signer domain.CheckpointSigner, clk clock.Clock, logger *slog.Logger) *httpapi.AuditRoutes {
	store := auditpg.NewStore(db)
	getExport := query.NewGetExport(store, clk)
	return httpapi.NewAuditRoutes(httpapi.UseCases{
		ListEntries: query.NewListEntries(store),
		GetEntry:    query.NewGetEntry(store),
		VerifyEntry: query.NewVerifyEntry(store, store),
		VerifyChain: query.NewVerifyChain(query.VerifyDeps{
			Entries: store, Archives: store, Checkpoints: store, Settings: store, Clock: clk,
		}),
		ListCheckpoints: query.NewListCheckpoints(store),
		ListKeys:        query.NewListSigningKeys(signer),
		CreateExport:    command.NewCreateExport(store, store, exports != nil, clk),
		GetExport:       getExport,
		OpenExport:      query.NewOpenExportContent(getExport, exports),
		GetSettings:     query.NewGetSettings(store),
		UpdateSettings: command.NewUpdateSettings(command.UpdateSettingsDeps{
			UnitOfWork: store, Settings: store, Entries: store, Record: newRecordEntry(store, clk), Clock: clk,
			Extension: settingsGate,
		}),
	}, logger)
}

func newRecordEntry(store *auditpg.Store, clk clock.Clock) *command.RecordEntry {
	return command.NewRecordEntry(command.RecordEntryDeps{
		UnitOfWork: store, Entries: store, Settings: store, IDs: ids.NewGenerator(clk), Clock: clk,
	})
}

func newDeduper(db *pgstore.DB, logger *slog.Logger) consumer.Deduper {
	return consumer.NewPatientDeduper(inbox.New(db), inbox.IsPassing, logger)
}

// NewInboxCleanupLoop forgets the events of each tenant that no replay can bring back, on the role of the consumers that
// recorded them.
func NewInboxCleanupLoop(db *pgstore.DB, interval time.Duration, clk clock.Clock, logger *slog.Logger) TenantLoop {
	events := inbox.New(db)
	return runEveryTenant("inbox-cleanup", interval, func(ctx context.Context) error {
		now := clk.Now()
		deleted, err := events.DeleteProcessedBefore(ctx, now.Add(-inbox.MinRetention), now)
		if deleted > 0 {
			logger.InfoContext(ctx, "old inbox rows deleted", "deleted", deleted)
		}
		return err
	})
}

// NewIngestConsumer reads the facts of the services into the change chain; the inbox records each event in the same
// transaction as its entry, so a redelivered event adds nothing (ADR 23 section 1). An event from when the tenant had
// the trail off opens no transaction (ADR 41 section 4).
func NewIngestConsumer(db *pgstore.DB, cfg Config, source TenantSource, logger *slog.Logger) (*consumer.Consumer, error) {
	store := auditpg.NewStore(db)
	clk := clock.System()
	ingest := command.NewIngestFact(command.IngestFactDeps{UnitOfWork: store, Entries: store, Record: newRecordEntry(store, clk), Captures: source.Trail})
	return consumer.New(consumer.Config{
		Name:      cfg.IngestGroup(),
		Brokers:   cfg.KafkaBrokers,
		Topics:    cfg.ListTopics(),
		Tenants:   tenancy.IDResolver{},
		Admit:     source.Trail.AdmitsFact,
		Extension: tenants.Extension,
		WaitReady: source.WaitLoaded,
		Logger:    logger,
	}, newDeduper(db, logger), eventsapi.NewIngester(ingest, logger).HandleEvent)
}

// NewDirectoryConsumer reads the names of the actors, whether the trail of the tenant is on or off.
func NewDirectoryConsumer(db *pgstore.DB, cfg Config, source TenantSource, logger *slog.Logger) (*consumer.Consumer, error) {
	store := auditpg.NewStore(db)
	return consumer.New(consumer.Config{
		Name:      cfg.DirectoryGroup(),
		Brokers:   cfg.KafkaBrokers,
		Topics:    cfg.ListDirectoryTopics(),
		Tenants:   tenancy.IDResolver{},
		Admit:     source.Trail.AdmitsName,
		Extension: tenants.Extension,
		WaitReady: source.WaitLoaded,
		Logger:    logger,
	}, newDeduper(db, logger), eventsapi.NewDirectory(command.NewNameActor(store, store, clock.System())).HandleEvent)
}

// NewAccessConsumer reads the access records of kumi.access.v1 into the access chain (ADR 23 section 4).
func NewAccessConsumer(db *pgstore.DB, cfg Config, source TenantSource, logger *slog.Logger) (*eventsapi.AccessConsumer, error) {
	store := auditpg.NewStore(db)
	clk := clock.System()
	return eventsapi.NewAccessConsumer(eventsapi.AccessConfig{
		Group:     cfg.AccessGroup(),
		Brokers:   cfg.KafkaBrokers,
		Topic:     cfg.AccessTopic,
		Admit:     source.Trail.AdmitsAccess,
		Extension: tenants.Extension,
		WaitReady: source.WaitLoaded,
		Logger:    logger,
	}, newDeduper(db, logger), command.NewIngestAccess(newRecordEntry(store, clk), clk))
}

// addWorkers keeps the relay after the jobs in the list of loops: the pass of a tenant with the trail off runs them in
// order, and the checkpoint it signs leaves in the same pass.
func addWorkers(a *app.App, cfg Config, source TenantSource, deps dependencies, workers Workers) (func(), error) {
	closeAll := func() {}
	logger := a.Logger()
	if err := ensureGroupTopics(cfg, workers); err != nil {
		return closeAll, err
	}
	if workers.Ingest {
		ingest, err := NewIngestConsumer(deps.api, cfg, source, logger)
		if err != nil {
			return closeAll, err
		}
		a.AddWorker(ingest)
		directory, err := NewDirectoryConsumer(deps.api, cfg, source, logger)
		if err != nil {
			return closeAll, err
		}
		a.AddWorker(directory)
	}
	if workers.Access {
		access, err := NewAccessConsumer(deps.api, cfg, source, logger)
		if err != nil {
			return closeAll, err
		}
		a.AddWorker(access)
	}
	loops := buildJobLoops(cfg, deps, workers, logger)
	if workers.Ingest || workers.Access {
		loops = append(loops, NewInboxCleanupLoop(deps.api, cfg.RetentionInterval, clock.System(), logger))
	}
	if workers.Relay {
		producer, err := newProducer(cfg)
		if err != nil {
			return closeAll, err
		}
		closeAll = producer.Close
		loops = append(loops, newRelayLoop(deps.jobs, producer, cfg, logger))
	}
	if workers.Retention {
		loops = append(loops, buildRetentionLoops(a, cfg, deps, logger)...)
	}
	if len(loops) > 0 {
		a.AddWorker(newTenantSupervisor(supervisorConfig{
			Tenants: source.Registry, IsOn: source.Trail.IsOn, Loops: loops,
			Scan: cfg.TenantScanInterval, IdleInterval: cfg.IdleInterval, Logger: logger,
		}))
	}
	return closeAll, nil
}

// ensureGroupTopics creates the retry and dead letter topics of the consumers this process runs.
func ensureGroupTopics(cfg Config, workers Workers) error {
	var groups []string
	if workers.Ingest {
		groups = append(groups, cfg.IngestGroup(), cfg.DirectoryGroup())
	}
	if workers.Access {
		groups = append(groups, cfg.AccessGroup())
	}
	if len(groups) == 0 {
		return nil
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.KafkaBrokers...))
	if err != nil {
		return fmt.Errorf("create kafka client: %w", err)
	}
	defer client.Close()
	return auditkafka.EnsureGroupTopics(context.Background(), client, cfg.KafkaReplication, groups...)
}

// newProducer creates the topics Kiroku publishes before the relay sends to them.
func newProducer(cfg Config) (*kgo.Client, error) {
	producer, err := relay.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	if err = auditkafka.EnsureTopics(context.Background(), producer, cfg.KafkaReplication); err != nil {
		producer.Close()
		return nil, err
	}
	return producer, nil
}

func newRelayLoop(db *pgstore.DB, producer relay.Producer, cfg Config, logger *slog.Logger) TenantLoop {
	return TenantLoop{Name: "outbox-relay", Interval: cfg.RelayInterval, Build: func(tenant tenancy.Tenant) (func(context.Context) error, error) {
		r, err := relay.New(relay.NewPostgresSource(db, tenant), producer, relay.Config{Source: eventSource, Logger: logger.With("component", "outbox-relay")})
		if err != nil {
			return nil, err
		}
		return r.RelayPending, nil
	}}
}

// buildJobLoops are the loops of the jobs role; the ones that need a bucket or the key port do not start without
// them.
func buildJobLoops(cfg Config, deps dependencies, workers Workers, logger *slog.Logger) []TenantLoop {
	var loops []TenantLoop
	if !workers.goesThroughTenants() {
		return loops
	}
	store := auditpg.NewStore(deps.jobs)
	clk := clock.System()
	if workers.Checkpoint && deps.signer == nil {
		logger.Warn("checkpoint worker off: no key port configured")
	}
	if workers.Checkpoint && deps.signer != nil {
		sign := command.NewSignCheckpoints(command.SignCheckpointsDeps{
			UnitOfWork: store, Checkpoints: store, Entries: store, Signer: deps.signer, Clock: clk, Logger: logger,
		})
		loops = append(loops, runEveryTenant("checkpoint", cfg.CheckpointInterval, sign.Execute))
	}
	if workers.Archive && deps.archive == nil {
		logger.Warn("archive worker off: no archive bucket configured")
	}
	if workers.Archive && deps.archive != nil {
		archive := command.NewArchiveMonths(command.ArchiveMonthsDeps{
			UnitOfWork: store, Archives: store, Checkpoints: store, Settings: store, Archive: deps.archive, Clock: clk, Logger: logger,
		})
		loops = append(loops, runEveryTenant("archive", cfg.ArchiveInterval, archive.Execute))
	}
	if workers.Export && deps.exports == nil {
		logger.Warn("export worker off: no exports bucket configured")
	}
	if workers.Export && deps.exports != nil {
		export := command.NewRunExports(command.RunExportsDeps{
			UnitOfWork: store, Exports: store, Entries: store, Files: deps.exports, Clock: clk, Logger: logger,
		})
		loops = append(loops, runEveryTenant("export", cfg.ExportInterval, export.Execute))
	}
	return loops
}

// buildRetentionLoops runs on the owner's role: the purge of each tenant and, once for the schema, the monthly
// partitions ahead and the drop of the empty ones behind (ADR 23 section 10).
func buildRetentionLoops(a *app.App, cfg Config, deps dependencies, logger *slog.Logger) []TenantLoop {
	clk := clock.System()
	partitions := auditpg.NewPartitions(deps.partitions, cfg.Schema+"_"+schemaSuffix)
	a.AddWorker(app.NewPollingLoop(partitionsLoopName, cfg.RetentionInterval, logger, command.NewMaintainPartitions(partitions, clk, logger).Execute))
	store := auditpg.NewStore(deps.maintenance)
	purge := command.NewPurgeExpired(store, store, clk, logger)
	return []TenantLoop{runEveryTenant("retention", cfg.RetentionInterval, purge.Execute)}
}
