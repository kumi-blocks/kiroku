package command

import (
	"context"
	"log/slog"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type SignCheckpointsDeps struct {
	UnitOfWork  domain.UnitOfWork
	Checkpoints domain.CheckpointRepository
	Entries     domain.EntryRepository
	Signer      domain.CheckpointSigner
	Clock       clock.Clock
	Logger      *slog.Logger
}

// SignCheckpoints signs, once a day, the head of each chain of the tenant as it was at 00:00 UTC, when the chain
// moved since the previous checkpoint (ADR 23 section 9).
type SignCheckpoints struct {
	deps SignCheckpointsDeps
}

func NewSignCheckpoints(deps SignCheckpointsDeps) *SignCheckpoints {
	return &SignCheckpoints{deps: deps}
}

func (uc *SignCheckpoints) Execute(ctx context.Context) error {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return err
	}
	day := domain.CheckpointDay(uc.deps.Clock.Now())
	for _, chain := range []domain.Chain{domain.ChainChange, domain.ChainAccess} {
		if err := uc.signChain(ctx, tenant.ID, chain, day); err != nil {
			return err
		}
	}
	return nil
}

func (uc *SignCheckpoints) signChain(ctx context.Context, tenantID ids.UUID, chain domain.Chain, day time.Time) error {
	last, err := uc.deps.Checkpoints.ReadLastCheckpoint(ctx, chain)
	if err != nil || (last != nil && !last.At.Before(day)) {
		return err
	}
	entry, err := uc.deps.Checkpoints.FindLastEntryBefore(ctx, chain, day)
	if err != nil || entry == nil || (last != nil && entry.Seq <= last.Seq) {
		return err
	}
	c := domain.Checkpoint{
		ID: ids.NewV7(), TenantID: tenantID, Chain: chain, Seq: entry.Seq, RecordHash: entry.RecordHash, At: day,
		CreatedAt: domain.TruncateTime(uc.deps.Clock.Now()),
	}
	payload, err := domain.BuildCheckpointPayload(c)
	if err != nil {
		return err
	}
	if c.KeyID, c.Signature, err = uc.deps.Signer.SignCheckpoint(ctx, payload); err != nil {
		return err
	}
	err = uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		if insertErr := uc.deps.Checkpoints.InsertCheckpoint(ctx, c); insertErr != nil {
			return insertErr
		}
		msg, buildErr := domain.BuildCheckpointMessage(c, cloudevent.BuildTraceHeaders(ctx))
		if buildErr != nil {
			return buildErr
		}
		return uc.deps.Entries.WriteOutbox(ctx, msg)
	})
	if err == nil {
		uc.deps.Logger.InfoContext(ctx, "checkpoint signed", "tenant_id", tenantID.String(), "chain", string(chain), "seq", c.Seq, "kid", c.KeyID)
	}
	return err
}
