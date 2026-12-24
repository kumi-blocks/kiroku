package command

import (
	"context"
	"fmt"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type RecordEntryDeps struct {
	UnitOfWork domain.UnitOfWork
	Entries    domain.EntryRepository
	Settings   domain.SettingsRepository
	IDs        *ids.Generator
	Clock      clock.Clock
}

// RecordEntry appends a draft to the chain of its kind: the head is locked, the entry hashed onto it and, when the
// tenant streams the kind, kiroku.entry.recorded.v1 is written to the outbox in the same transaction (ADR 23
// sections 7 and 12).
type RecordEntry struct {
	deps RecordEntryDeps
}

func NewRecordEntry(deps RecordEntryDeps) *RecordEntry {
	return &RecordEntry{deps: deps}
}

func (uc *RecordEntry) Execute(ctx context.Context, d domain.Draft) (domain.Entry, error) {
	var entry domain.Entry
	err := uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		var err error
		entry, err = uc.appendEntry(ctx, d)
		return err
	})
	return entry, err
}

// appendEntry runs inside the caller's transaction.
func (uc *RecordEntry) appendEntry(ctx context.Context, d domain.Draft) (domain.Entry, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return domain.Entry{}, err
	}
	if !d.Kind.IsKnown() {
		return domain.Entry{}, fmt.Errorf("kind %q is not change or access", d.Kind)
	}
	head, err := uc.deps.Entries.LockChainHead(ctx, d.Kind.ToChain())
	if err != nil {
		return domain.Entry{}, err
	}
	id, err := uc.deps.IDs.NewV7()
	if err != nil {
		return domain.Entry{}, err
	}
	entry, err := domain.BuildEntry(id, tenant.ID, head, d, uc.deps.Clock.Now())
	if err != nil {
		return domain.Entry{}, fmt.Errorf("build entry: %w", err)
	}
	if err = uc.deps.Entries.InsertEntry(ctx, entry); err != nil {
		return domain.Entry{}, err
	}
	next := domain.ChainHead{Chain: entry.Chain, LastSeq: entry.Seq, LastHash: entry.RecordHash, LastRecordedAt: entry.RecordedAt}
	if err = uc.deps.Entries.SaveChainHead(ctx, next); err != nil {
		return domain.Entry{}, err
	}
	if entry.Actor.ID != "" && entry.Actor.Label != "" {
		if err = uc.deps.Entries.SaveFactLabel(ctx, entry.Actor.ID, entry.Actor.Label, entry.RecordedAt); err != nil {
			return domain.Entry{}, err
		}
	}
	return entry, uc.streamEntry(ctx, entry)
}

func (uc *RecordEntry) streamEntry(ctx context.Context, entry domain.Entry) error {
	settings, err := uc.deps.Settings.ReadSettings(ctx)
	if err != nil {
		return err
	}
	if !settings.ShouldStream(entry.Kind) {
		return nil
	}
	if entry.Actor.ID != "" {
		// The name of the fact may be older than the one of the directory, or of an actor already forgotten.
		if entry.Actor.Label, err = uc.deps.Entries.ReadActorLabel(ctx, entry.Actor.ID); err != nil {
			return err
		}
	}
	msg, err := domain.BuildEntryMessage(entry, cloudevent.BuildTraceHeaders(ctx))
	if err != nil {
		return err
	}
	return uc.deps.Entries.WriteOutbox(ctx, msg)
}
