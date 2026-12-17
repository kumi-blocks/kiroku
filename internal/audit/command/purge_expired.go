package command

import (
	"context"
	"log/slog"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const partitionsAhead = 3

// PurgeExpired deletes, on the owner's role, the entries of the tenant past its hot retention: accesses after
// access_hot_days, changes after change_hot_days and only once archived (ADR 23 section 10).
type PurgeExpired struct {
	settings domain.SettingsRepository
	purger   domain.Purger
	clock    clock.Clock
	logger   *slog.Logger
}

func NewPurgeExpired(settings domain.SettingsRepository, purger domain.Purger, clk clock.Clock, logger *slog.Logger) *PurgeExpired {
	return &PurgeExpired{settings: settings, purger: purger, clock: clk, logger: logger}
}

func (uc *PurgeExpired) Execute(ctx context.Context) error {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return err
	}
	settings, err := uc.settings.ReadSettings(ctx)
	if err != nil {
		return err
	}
	now := uc.clock.Now()
	for _, chain := range []domain.Chain{domain.ChainChange, domain.ChainAccess} {
		deleted, err := uc.purger.PurgeEntries(ctx, chain, settings.HotCutoff(chain, now))
		if err != nil {
			return err
		}
		if deleted > 0 {
			uc.logger.InfoContext(ctx, "expired entries purged", "tenant_id", tenant.ID.String(), "chain", string(chain), "deleted", deleted)
		}
	}
	return nil
}

// MaintainPartitions creates the monthly partitions ahead of time and drops the old ones the purge emptied.
type MaintainPartitions struct {
	partitions domain.PartitionMaintainer
	clock      clock.Clock
	logger     *slog.Logger
}

func NewMaintainPartitions(partitions domain.PartitionMaintainer, clk clock.Clock, logger *slog.Logger) *MaintainPartitions {
	return &MaintainPartitions{partitions: partitions, clock: clk, logger: logger}
}

func (uc *MaintainPartitions) Execute(ctx context.Context) error {
	now := uc.clock.Now()
	created, err := uc.partitions.EnsurePartitions(ctx, now, partitionsAhead)
	if err != nil {
		return err
	}
	if created > 0 {
		uc.logger.InfoContext(ctx, "entry partitions created", "created", created)
	}
	dropped, err := uc.partitions.DropEmptyPartitionsBefore(ctx, domain.MonthStart(now).AddDate(0, -1, 0))
	if err != nil {
		return err
	}
	for _, name := range dropped {
		uc.logger.InfoContext(ctx, "empty entry partition dropped", "partition", name)
	}
	return nil
}
