package bootstrap

import (
	"errors"
	"fmt"
	"time"

	"github.com/kumi-blocks/libs/kumi-auth/go/accessaudit"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-auth/go/revocation"
	"github.com/kumi-blocks/libs/kumi-ratelimit/go/ratelimit"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	tenantregistry "github.com/kumi-blocks/libs/kumi-tenancy/go/registry"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/objectstore"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/eventsapi"
)

type Config struct {
	KafkaBrokers []string `env:"KAFKA_BROKERS"`
	// KafkaGroupSuffix keeps a developer's local run out of the deployed service's consumer groups.
	KafkaGroupSuffix string `env:"KAFKA_GROUP_SUFFIX"`
	// KafkaReplication is the replication of the topics Kiroku creates; 1 for a single broker.
	KafkaReplication int16    `env:"KIROKU_TOPIC_REPLICATION" envDefault:"1"`
	Workers          []string `env:"KIROKU_WORKERS" envDefault:"ingest,access,relay,checkpoint,archive,export,retention"`
	// Topics are the facts of the change chain; AccessTopic carries the OTLP access records.
	Topics      []string `env:"KIROKU_TOPICS"`
	AccessTopic string   `env:"KIROKU_ACCESS_TOPIC" envDefault:"kumi.access.v1"`
	// DirectoryTopics carry the names of the people and apps, from the identity providers (ADR 27).
	DirectoryTopics []string `env:"KIROKU_DIRECTORY_TOPICS"`
	Database        postgres.Config
	// Schema is the base of Kiroku's schema, <base>_kiroku; every tenant shares it under row level security.
	Schema     string `env:"DATABASE_SCHEMA" envDefault:"kiroku"`
	Registry   tenantregistry.Config
	Auth       auth.Config
	Revocation revocation.Config
	RateLimit  ratelimit.Config
	// AccessAudit is Kiroku's own read policy source: the reads of the trail are audited too (ADR 23 section 11).
	AccessAudit accessaudit.Config
	// APIDocsMode is protected (token required, the SaaS default), public or off.
	APIDocsMode string `env:"API_DOCS_MODE" envDefault:"protected"`
	// JobsDatabaseURL is the role of the loops that go through every tenant (relay, checkpoint, archive, export). It
	// is never the API's role: RLS holds it to one tenant per transaction like the API (ADR 07).
	JobsDatabaseURL string `env:"KIROKU_JOBS_DATABASE_URL"`
	// MaintenanceDatabaseURL is the owner: the only role that creates and drops partitions and purges (ADR 23 section 6).
	MaintenanceDatabaseURL string `env:"KIROKU_MAINTENANCE_DATABASE_URL"`
	// Storage names the archive and exports buckets; STORAGE_* configure the provider (ADR 33).
	Storage objectstore.Config
	// SigningRing is the key port ring of the checkpoints; the KEYS_* variables configure the port itself.
	SigningRing        string        `env:"KIROKU_CHECKPOINT_RING" envDefault:"kiroku-checkpoint"`
	TenantScanInterval time.Duration `env:"KIROKU_TENANT_SCAN_INTERVAL" envDefault:"5s"`
	// IdleInterval is how often a tenant with the trail off gets one pass of every loop, in place of the loops (ADR 41).
	IdleInterval       time.Duration `env:"KIROKU_IDLE_INTERVAL" envDefault:"1h"`
	RelayInterval      time.Duration `env:"KIROKU_RELAY_INTERVAL" envDefault:"500ms"`
	CheckpointInterval time.Duration `env:"KIROKU_CHECKPOINT_INTERVAL" envDefault:"10m"`
	ArchiveInterval    time.Duration `env:"KIROKU_ARCHIVE_INTERVAL" envDefault:"1h"`
	ExportInterval     time.Duration `env:"KIROKU_EXPORT_INTERVAL" envDefault:"5s"`
	RetentionInterval  time.Duration `env:"KIROKU_RETENTION_INTERVAL" envDefault:"1h"`
}

func (c Config) ListTopics() []string {
	if len(c.Topics) == 0 {
		return eventsapi.DefaultTopics
	}
	return c.Topics
}

func (c Config) ListDirectoryTopics() []string {
	if len(c.DirectoryTopics) == 0 {
		return eventsapi.DefaultDirectoryTopics
	}
	return c.DirectoryTopics
}

func (c Config) DirectoryGroup() string {
	return eventsapi.DirectoryConsumerName + c.KafkaGroupSuffix
}

func (c Config) IngestGroup() string { return eventsapi.ConsumerName + c.KafkaGroupSuffix }

func (c Config) AccessGroup() string { return domain.ConsumerAccess + c.KafkaGroupSuffix }

// CheckConfig refuses a configuration the process could not run with, before anything opens.
func CheckConfig(cfg Config) error {
	var problems []error
	for _, name := range []string{cfg.Schema, cfg.Schema + "_" + schemaSuffix} {
		if err := postgres.ValidateSchema(name); err != nil {
			problems = append(problems, fmt.Errorf("DATABASE_SCHEMA: %w", err))
		}
	}
	if err := cfg.Storage.Validate(); err != nil {
		problems = append(problems, err)
	}
	for name, d := range map[string]time.Duration{
		"KIROKU_TENANT_SCAN_INTERVAL": cfg.TenantScanInterval, "KIROKU_RELAY_INTERVAL": cfg.RelayInterval,
		"KIROKU_CHECKPOINT_INTERVAL": cfg.CheckpointInterval, "KIROKU_ARCHIVE_INTERVAL": cfg.ArchiveInterval,
		"KIROKU_EXPORT_INTERVAL": cfg.ExportInterval, "KIROKU_RETENTION_INTERVAL": cfg.RetentionInterval,
		"KIROKU_IDLE_INTERVAL": cfg.IdleInterval,
	} {
		if d <= 0 {
			problems = append(problems, fmt.Errorf("%s is %v, want a positive duration", name, d))
		}
	}
	if cfg.KafkaReplication < 1 {
		problems = append(problems, fmt.Errorf("KIROKU_TOPIC_REPLICATION is %d, want at least 1", cfg.KafkaReplication))
	}
	return errors.Join(problems...)
}

// checkWorkerConfig refuses the workers whose role or brokers are missing.
func checkWorkerConfig(cfg Config, w Workers) error {
	var problems []error
	if w.needsKafka() && len(cfg.KafkaBrokers) == 0 {
		problems = append(problems, errors.New("KAFKA_BROKERS is required to run the ingest, access and relay workers"))
	}
	if w.goesThroughTenants() {
		switch cfg.JobsDatabaseURL {
		case "":
			problems = append(problems, errors.New("KIROKU_JOBS_DATABASE_URL is required to run the relay, checkpoint, archive and export workers"))
		case cfg.Database.URL:
			problems = append(problems, errors.New("KIROKU_JOBS_DATABASE_URL must use a role of its own, not the one of DATABASE_URL"))
		}
	}
	if w.Retention {
		switch cfg.MaintenanceDatabaseURL {
		case "":
			problems = append(problems, errors.New("KIROKU_MAINTENANCE_DATABASE_URL (the owner) is required to run the retention worker, which also creates the monthly partitions"))
		case cfg.Database.URL, cfg.JobsDatabaseURL:
			problems = append(problems, errors.New("KIROKU_MAINTENANCE_DATABASE_URL must be the owner, not the role of DATABASE_URL or KIROKU_JOBS_DATABASE_URL"))
		}
	}
	return errors.Join(problems...)
}
