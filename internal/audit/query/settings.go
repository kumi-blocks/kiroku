package query

import (
	"context"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type GetSettings struct {
	settings domain.SettingsRepository
}

func NewGetSettings(settings domain.SettingsRepository) *GetSettings {
	return &GetSettings{settings: settings}
}

func (uc *GetSettings) Execute(ctx context.Context) (domain.Settings, error) {
	return uc.settings.ReadSettings(ctx)
}
