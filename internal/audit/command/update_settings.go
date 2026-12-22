package command

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type UpdateSettingsDeps struct {
	UnitOfWork domain.UnitOfWork
	Settings   domain.SettingsRepository
	Entries    domain.EntryRepository
	Record     *RecordEntry
	Clock      clock.Clock
	// Extension refuses the tenant that has the trail off.
	Extension tenancy.Resolver
}

type UpdateSettingsInput struct {
	Change   domain.SettingsChange
	Actor    domain.Actor
	ClientIP string
}

// UpdateSettings saves the next version of the tenant's settings, publishes the read policy on the compacted
// kiroku.settings.v1 and records the change in the tenant's own trail, all in one transaction (ADR 23 section 5). It is the
// only write a tenant with the trail off cannot do (ADR 41 section 4).
type UpdateSettings struct {
	deps UpdateSettingsDeps
}

func NewUpdateSettings(deps UpdateSettingsDeps) *UpdateSettings {
	return &UpdateSettings{deps: deps}
}

func (uc *UpdateSettings) Execute(ctx context.Context, in UpdateSettingsInput) (domain.Settings, error) {
	if err := uc.requireExtensionOn(ctx); err != nil {
		return domain.Settings{}, err
	}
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
		if _, err = uc.deps.Record.appendEntry(ctx, buildSettingsDraft(current, next, in, msg.Payload)); err != nil {
			return err
		}
		saved = next
		return nil
	})
	return saved, err
}

func (uc *UpdateSettings) requireExtensionOn(ctx context.Context) error {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return err
	}
	_, err = uc.deps.Extension.Resolve(ctx, tenant.ID)
	return err
}

func buildSettingsDraft(before, after domain.Settings, in UpdateSettingsInput, payload []byte) domain.Draft {
	return domain.Draft{
		EventID:    ids.NewV7(),
		Source:     domain.SourceKiroku,
		Kind:       domain.KindChange,
		Action:     "kiroku.settings.updated",
		TargetType: "settings",
		TargetID:   after.TenantID.String(),
		Actor:      in.Actor,
		ClientIP:   in.ClientIP,
		Result:     domain.ResultSuccess,
		OccurredAt: after.UpdatedAt,
		Details:    map[string]any{"changes": domain.DescribeChanges(before, after), "version": after.Version},
		DataHash:   domain.ComputeDataHash(payload),
	}
}
