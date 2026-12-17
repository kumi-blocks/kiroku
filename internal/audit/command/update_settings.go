package command

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type UpdateSettingsDeps struct {
	UnitOfWork domain.UnitOfWork
	Settings   domain.SettingsRepository
	Entries    domain.EntryRepository
	Record     *RecordEntry
	Clock      clock.Clock
}

type UpdateSettingsInput struct {
	Change domain.SettingsChange
	Actor  domain.Actor
}

// UpdateSettings saves the next version of the tenant's settings, publishes the read policy on the compacted
// kiroku.settings.v1 and records the change in the tenant's own trail, all in one transaction (ADR 23 section 5).
type UpdateSettings struct {
	deps UpdateSettingsDeps
}

func NewUpdateSettings(deps UpdateSettingsDeps) *UpdateSettings {
	return &UpdateSettings{deps: deps}
}

func (uc *UpdateSettings) Execute(ctx context.Context, in UpdateSettingsInput) (domain.Settings, error) {
	var saved domain.Settings
	err := uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		current, err := uc.deps.Settings.LockSettings(ctx)
		if err != nil {
			return err
		}
		next, err := current.Apply(in.Change, uc.deps.Clock.Now())
		if err != nil {
			return err
		}
		if err = uc.deps.Settings.SaveSettings(ctx, next); err != nil {
			return err
		}
		headers, err := cloudevent.BuildHeaders(ctx, cloudevent.Actor{ID: in.Actor.ID, Type: in.Actor.Type})
		if err != nil {
			return err
		}
		msg, err := domain.BuildSettingsMessage(next, headers)
		if err != nil {
			return err
		}
		if err = uc.deps.Entries.WriteOutbox(ctx, msg); err != nil {
			return err
		}
		if _, err = uc.deps.Record.appendEntry(ctx, buildSettingsDraft(current, next, in.Actor, msg.Payload)); err != nil {
			return err
		}
		saved = next
		return nil
	})
	return saved, err
}

func buildSettingsDraft(before, after domain.Settings, actor domain.Actor, payload []byte) domain.Draft {
	return domain.Draft{
		EventID:    ids.NewV7(),
		Source:     domain.SourceKiroku,
		Kind:       domain.KindChange,
		Action:     "kiroku.settings.updated",
		TargetType: "settings",
		TargetID:   after.TenantID.String(),
		Actor:      actor,
		Result:     domain.ResultSuccess,
		OccurredAt: after.UpdatedAt,
		Details:    map[string]any{"changes": domain.DescribeChanges(before, after), "version": after.Version},
		DataHash:   domain.ComputeDataHash(payload),
	}
}
