package migrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

const (
	VersionTable     = "goose_db_version"
	maxBaseSchemaLen = 55
)

var Groups = []string{"kiroku"}

type Options struct {
	DatabaseURL string
	AppRole     string
	// JobsRole is the role of the workers that go through every tenant (checkpoint, archive, export, relay): granted like AppRole and
	// held to the same checks.
	JobsRole string
	Source   fs.FS
	// BaseSchema is the product's base (DATABASE_SCHEMA): the tables live in <base>_<group>, shared by every tenant.
	BaseSchema string
}

type Migrator struct {
	logger *slog.Logger
	opts   Options
	config *pgx.ConnConfig
}

type MigrationStatus struct {
	Schema    string
	Version   int64
	Name      string
	Applied   bool
	AppliedAt time.Time
}

func New(logger *slog.Logger, opts Options) (*Migrator, error) {
	if err := validateBaseSchema(opts.BaseSchema); err != nil {
		return nil, err
	}
	if opts.Source == nil {
		return nil, errors.New("migrations source is required")
	}
	config, err := postgres.ParseConfig(opts.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	return &Migrator{logger: logger, opts: opts, config: config}, nil
}

func BuildSchemaName(base, group string) string {
	return base + "_" + group
}

func (m *Migrator) Up(ctx context.Context) error {
	admin, err := pgx.ConnectConfig(ctx, m.config.Copy())
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	if err = checkScopedRole(ctx, admin, "application", m.opts.AppRole); err != nil {
		return err
	}
	if err = checkScopedRole(ctx, admin, "jobs", m.opts.JobsRole); err != nil {
		return err
	}
	for _, group := range Groups {
		schema := BuildSchemaName(m.opts.BaseSchema, group)
		if _, err := admin.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
			return fmt.Errorf("create schema %s: %w", schema, err)
		}
		if err := m.upSchema(ctx, schema, group); err != nil {
			return fmt.Errorf("migrate schema %s: %w", schema, err)
		}
		if err := ensurePartitions(ctx, admin, schema); err != nil {
			return fmt.Errorf("partitions of schema %s: %w", schema, err)
		}
		for _, role := range []string{m.opts.AppRole, m.opts.JobsRole} {
			if err := grantAccess(ctx, admin, schema, role); err != nil {
				return fmt.Errorf("grant %s on schema %s: %w", role, schema, err)
			}
		}
	}
	return nil
}

func (m *Migrator) upSchema(ctx context.Context, schema, group string) error {
	provider, db, err := m.openProvider(schema, group)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	results, err := provider.Up(ctx)
	for _, result := range results {
		if result.Error != nil {
			continue
		}
		m.logger.InfoContext(ctx, "migration applied",
			"db_schema", schema, "version", result.Source.Version, "duration_ms", result.Duration.Milliseconds())
	}
	if err != nil {
		return err
	}
	version, err := provider.GetDBVersion(ctx)
	if err != nil {
		return err
	}
	m.logger.InfoContext(ctx, "schema migrated", "db_schema", schema, "version", version, "applied", len(results))
	return nil
}

func (m *Migrator) Status(ctx context.Context) ([]MigrationStatus, error) {
	var statuses []MigrationStatus
	for _, group := range Groups {
		schema := BuildSchemaName(m.opts.BaseSchema, group)
		found, err := m.readSchemaStatus(ctx, schema, group)
		if err != nil {
			return nil, fmt.Errorf("status of schema %s: %w", schema, err)
		}
		statuses = append(statuses, found...)
	}
	return statuses, nil
}

func (m *Migrator) readSchemaStatus(ctx context.Context, schema, group string) ([]MigrationStatus, error) {
	provider, db, err := m.openProvider(schema, group)
	if err != nil {
		return nil, err
	}
	defer func() { _ = db.Close() }()
	var initialized bool
	err = db.QueryRowContext(ctx,
		"SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename = $2)",
		schema, VersionTable).Scan(&initialized)
	if err != nil {
		return nil, err
	}
	if !initialized {
		sources := provider.ListSources()
		statuses := make([]MigrationStatus, 0, len(sources))
		for _, source := range sources {
			statuses = append(statuses, MigrationStatus{Schema: schema, Version: source.Version, Name: source.Path})
		}
		return statuses, nil
	}
	found, err := provider.Status(ctx)
	if err != nil {
		return nil, err
	}
	statuses := make([]MigrationStatus, 0, len(found))
	for _, s := range found {
		statuses = append(statuses, MigrationStatus{
			Schema:    schema,
			Version:   s.Source.Version,
			Name:      s.Source.Path,
			Applied:   s.State == goose.StateApplied,
			AppliedAt: s.AppliedAt,
		})
	}
	return statuses, nil
}

func (m *Migrator) openProvider(schema, group string) (*goose.Provider, *sql.DB, error) {
	source, err := fs.Sub(m.opts.Source, group)
	if err != nil {
		return nil, nil, fmt.Errorf("open migrations %s: %w", group, err)
	}
	config := m.config.Copy()
	config.RuntimeParams["search_path"] = schema
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return nil, nil, fmt.Errorf("create migration lock: %w", err)
	}
	db := stdlib.OpenDB(*config)
	provider, err := goose.NewProvider(goose.DialectPostgres, db, source,
		goose.WithTableName(schema+"."+VersionTable),
		goose.WithDisableGlobalRegistry(true),
		goose.WithSessionLocker(locker),
	)
	if err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("load migrations %s: %w", group, err)
	}
	return provider, db, nil
}

func validateBaseSchema(schema string) error {
	if err := postgres.ValidateSchema(schema); err != nil {
		return err
	}
	if len(schema) > maxBaseSchemaLen {
		return fmt.Errorf("schema %q is longer than %d characters", schema, maxBaseSchemaLen)
	}
	return nil
}
