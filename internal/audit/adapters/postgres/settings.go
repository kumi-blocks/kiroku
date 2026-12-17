package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	settingsColumns = `access_reads, stream_kinds, change_hot_days, access_hot_days, archive_years, version, updated_at`

	saveSettings = `INSERT INTO settings (tenant_id, ` + settingsColumns + `)
VALUES (` + tenantID + `, $1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (tenant_id) DO UPDATE SET access_reads = EXCLUDED.access_reads, stream_kinds = EXCLUDED.stream_kinds,
    change_hot_days = EXCLUDED.change_hot_days, access_hot_days = EXCLUDED.access_hot_days,
    archive_years = EXCLUDED.archive_years, version = EXCLUDED.version, updated_at = EXCLUDED.updated_at`
)

// ReadSettings filters by the tenant itself as well: the retention reads it on the owner's role, which row level
// security does not hold when it is a superuser.
func (s *Store) ReadSettings(ctx context.Context) (domain.Settings, error) {
	return s.readSettings(ctx, "read_settings", `SELECT `+settingsColumns+` FROM settings WHERE tenant_id = `+tenantID)
}

// LockSettings holds the tenant's row, or the creation of its first one, until the commit.
func (s *Store) LockSettings(ctx context.Context) (domain.Settings, error) {
	err := s.runOperation(ctx, "lock_settings_key", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('kiroku.settings.' || current_setting('kumi.tenant_id'), 0))`)
		return err
	})
	if err != nil {
		return domain.Settings{}, err
	}
	return s.readSettings(ctx, "lock_settings", `SELECT `+settingsColumns+` FROM settings WHERE tenant_id = `+tenantID+` FOR UPDATE`)
}

func (s *Store) readSettings(ctx context.Context, operation, sql string) (domain.Settings, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return domain.Settings{}, err
	}
	settings := domain.DefaultSettings(tenant.ID)
	err = s.runReadOperation(ctx, operation, func(ctx context.Context, tx pgx.Tx) error {
		var kinds []string
		var change, access, years int64
		scanErr := tx.QueryRow(ctx, sql).Scan(&settings.AccessReads, &kinds, &change, &access, &years, &settings.Version, &settings.UpdatedAt)
		if isNoRows(scanErr) {
			return nil
		}
		if scanErr != nil {
			return fmt.Errorf("postgres: read settings: %w", scanErr)
		}
		settings.ChangeHotDays, settings.AccessHotDays, settings.ArchiveYears = int(change), int(access), int(years)
		settings.StreamKinds = make([]domain.Kind, 0, len(kinds))
		for _, k := range kinds {
			settings.StreamKinds = append(settings.StreamKinds, domain.Kind(k))
		}
		settings.UpdatedAt = normalizeTime(settings.UpdatedAt)
		return nil
	})
	return settings, err
}

func (s *Store) SaveSettings(ctx context.Context, settings domain.Settings) error {
	kinds := make([]string, 0, len(settings.StreamKinds))
	for _, k := range settings.StreamKinds {
		kinds = append(kinds, string(k))
	}
	return s.runOperation(ctx, "save_settings", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, saveSettings, settings.AccessReads, kinds, settings.ChangeHotDays, settings.AccessHotDays,
			settings.ArchiveYears, settings.Version, settings.UpdatedAt)
		if err != nil {
			return fmt.Errorf("postgres: save settings: %w", err)
		}
		return nil
	})
}
