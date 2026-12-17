package command

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

// IngestAccess turns an access record of kumi.access.v1 into an entry of the access chain (ADR 23 section 4).
type IngestAccess struct {
	record *RecordEntry
	clock  clock.Clock
}

func NewIngestAccess(record *RecordEntry, clk clock.Clock) *IngestAccess {
	return &IngestAccess{record: record, clock: clk}
}

func (uc *IngestAccess) Execute(ctx context.Context, r domain.AccessRecord) (domain.Entry, error) {
	draft, err := domain.BuildAccessDraft(r, uc.clock.Now())
	if err != nil {
		return domain.Entry{}, err
	}
	return uc.record.Execute(ctx, draft)
}
