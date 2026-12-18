package query

import (
	"context"
	"io"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type GetExport struct {
	exports domain.ExportRepository
	clock   clock.Clock
}

func NewGetExport(exports domain.ExportRepository, clk clock.Clock) *GetExport {
	return &GetExport{exports: exports, clock: clk}
}

// Execute answers an export past its lifetime as expired even before the worker removed it.
func (uc *GetExport) Execute(ctx context.Context, id ids.UUID) (domain.Export, error) {
	e, err := uc.exports.GetExport(ctx, id)
	if err != nil {
		return e, err
	}
	if e.IsExpired(uc.clock.Now()) {
		e.Status = domain.ExportExpired
	}
	return e, nil
}

type ExportContent struct {
	Export domain.Export
	Body   io.ReadCloser
	Size   int64
}

type OpenExportContent struct {
	get     *GetExport
	exports domain.ExportStore
}

// NewOpenExportContent takes a nil exports store in an installation without KIROKU_EXPORTS_BUCKET.
func NewOpenExportContent(get *GetExport, exports domain.ExportStore) *OpenExportContent {
	return &OpenExportContent{get: get, exports: exports}
}

func (uc *OpenExportContent) Execute(ctx context.Context, id ids.UUID) (ExportContent, error) {
	e, err := uc.get.Execute(ctx, id)
	if err != nil {
		return ExportContent{}, err
	}
	switch {
	case e.Status == domain.ExportExpired:
		return ExportContent{}, errs.New(domain.ErrExportExpired, "the export expired 7 days after it was requested")
	case e.Status != domain.ExportReady:
		return ExportContent{}, errs.Newf(domain.ErrExportNotReady, "the export is %s", e.Status)
	case uc.exports == nil:
		return ExportContent{}, errs.New(domain.ErrExportsUnavailable, "this installation has no exports bucket")
	}
	body, size, err := uc.exports.Open(ctx, e.ObjectKey)
	if err != nil {
		return ExportContent{}, err
	}
	return ExportContent{Export: e, Body: body, Size: size}, nil
}
