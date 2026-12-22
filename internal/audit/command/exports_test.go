package command

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type exportStub struct {
	domain.ExportRepository
	domain.EntryReader
	domain.ExportStore
	pending []domain.Export
	ready   int
}

func (s *exportStub) RunInTx(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

func (s *exportStub) ListPendingExports(_ context.Context, limit int) ([]domain.Export, error) {
	return s.pending[:min(limit, len(s.pending))], nil
}

func (s *exportStub) ListExpiredExports(context.Context, time.Time, int) ([]domain.Export, error) {
	return nil, nil
}

func (s *exportStub) SaveExport(_ context.Context, e domain.Export) error {
	if e.Status == domain.ExportReady {
		s.pending, s.ready = s.pending[1:], s.ready+1
	}
	return nil
}

func (s *exportStub) ListEntries(context.Context, domain.EntryFilter, *domain.EntryCursor, int) ([]domain.Entry, error) {
	return nil, nil
}

func (s *exportStub) Put(context.Context, string, io.Reader, int64, string, string) error { return nil }

// TestOneRunLeavesNoExportPending matters with the trail off, when the next run is an hour away.
func TestOneRunLeavesNoExportPending(t *testing.T) {
	for _, count := range []int{0, exportsPerRead - 1, exportsPerRead, 2*exportsPerRead + 1} {
		stub := &exportStub{}
		for range count {
			stub.pending = append(stub.pending, domain.Export{ID: ids.NewV7(), Format: domain.ExportNDJSON, Status: domain.ExportPending})
		}
		run := NewRunExports(RunExportsDeps{
			UnitOfWork: stub, Exports: stub, Entries: stub, Files: stub, Clock: clock.System(), Logger: slog.New(slog.DiscardHandler),
		})
		if err := run.Execute(context.Background()); err != nil {
			t.Fatal(err)
		}
		if stub.ready != count {
			t.Errorf("%d exports written of %d", stub.ready, count)
		}
	}
}
