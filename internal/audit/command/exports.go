package command

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	exportBatch        = 500
	exportsPerRead     = 5
	maxExpiredPerRun   = 100
	exportTempPattern  = "kiroku-export-*"
	exportReadyMessage = "export ready"
)

var csvHeader = []string{
	"id", "chain", "seq", "recorded_at", "occurred_at", "source", "kind", "action", "target_type", "target_id",
	"actor_id", "actor_type", "actor_label", "result", "error_code", "client_ip", "trace_id", "details",
	"prev_hash", "record_hash", "data_hash",
}

type CreateExportInput struct {
	Format string
	Filter domain.EntryFilter
}

// CreateExport queues an export of the entries the filters select; the export worker writes the file.
type CreateExport struct {
	uow     domain.UnitOfWork
	exports domain.ExportRepository
	enabled bool
	clock   clock.Clock
}

// NewCreateExport refuses every export when there is no exports bucket (KIROKU_EXPORTS_BUCKET) to write them to.
func NewCreateExport(uow domain.UnitOfWork, exports domain.ExportRepository, enabled bool, clk clock.Clock) *CreateExport {
	return &CreateExport{uow: uow, exports: exports, enabled: enabled, clock: clk}
}

func (uc *CreateExport) Execute(ctx context.Context, in CreateExportInput) (domain.Export, error) {
	if !uc.enabled {
		return domain.Export{}, errs.New(domain.ErrExportsUnavailable, "this installation has no exports bucket")
	}
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return domain.Export{}, err
	}
	now := domain.TruncateTime(uc.clock.Now())
	e := domain.Export{
		ID: ids.NewV7(), TenantID: tenant.ID, Format: in.Format, Filter: in.Filter, Status: domain.ExportPending,
		CreatedAt: now, ExpiresAt: now.Add(domain.ExportLifetime),
	}
	err = uc.uow.RunInTx(ctx, func(ctx context.Context) error { return uc.exports.InsertExport(ctx, e) })
	return e, err
}

type RunExportsDeps struct {
	UnitOfWork domain.UnitOfWork
	Exports    domain.ExportRepository
	Entries    domain.EntryReader
	Files      domain.ExportStore
	Clock      clock.Clock
	Logger     *slog.Logger
}

// RunExports writes every pending export of the tenant to <tenant>/<id> in the exports bucket and removes the expired
// ones. It leaves none for the next run, which is an hour away for a tenant with the trail off.
type RunExports struct {
	deps RunExportsDeps
}

func NewRunExports(deps RunExportsDeps) *RunExports {
	return &RunExports{deps: deps}
}

func (uc *RunExports) Execute(ctx context.Context) error {
	for {
		pending, err := uc.deps.Exports.ListPendingExports(ctx, exportsPerRead)
		if err != nil {
			return err
		}
		for _, e := range pending {
			if err := uc.writeExport(ctx, e); err != nil {
				return err
			}
		}
		if len(pending) < exportsPerRead {
			return uc.expireExports(ctx)
		}
	}
}

func (uc *RunExports) writeExport(ctx context.Context, e domain.Export) error {
	file, err := os.CreateTemp("", exportTempPattern)
	if err != nil {
		return err
	}
	defer func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}()
	digest := sha256.New()
	count, err := uc.writeEntries(ctx, e, io.MultiWriter(file, digest))
	if err != nil {
		e.Status, e.Error = domain.ExportFailed, err.Error()
		uc.deps.Logger.WarnContext(ctx, "export failed", "export_id", e.ID.String(), "error", err)
		return uc.saveExport(ctx, e)
	}
	size, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	key := domain.BuildExportKey(e.TenantID, e.ID)
	contentType := contentTypeNDJSON
	if e.Format == domain.ExportCSV {
		contentType = contentTypeCSV
	}
	if err = uc.deps.Files.Put(ctx, key, file, size, contentType, hex.EncodeToString(digest.Sum(nil))); err != nil {
		return err
	}
	completed := domain.TruncateTime(uc.deps.Clock.Now())
	e.Status, e.ObjectKey, e.Size, e.Count, e.CompletedAt = domain.ExportReady, key, size, count, &completed
	uc.deps.Logger.InfoContext(ctx, exportReadyMessage, "export_id", e.ID.String(), "entries", count, "bytes", size)
	return uc.saveExport(ctx, e)
}

func (uc *RunExports) saveExport(ctx context.Context, e domain.Export) error {
	return uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error { return uc.deps.Exports.SaveExport(ctx, e) })
}

func (uc *RunExports) writeEntries(ctx context.Context, e domain.Export, out io.Writer) (int64, error) {
	buffered := bufio.NewWriter(out)
	write := newEntryWriter(e.Format, buffered)
	var after *domain.EntryCursor
	var count int64
	for {
		batch, err := uc.deps.Entries.ListEntries(ctx, e.Filter, after, exportBatch)
		if err != nil {
			return count, err
		}
		for _, entry := range batch {
			if err := write(entry); err != nil {
				return count, err
			}
			count++
		}
		if len(batch) < exportBatch {
			break
		}
		last := batch[len(batch)-1]
		after = &domain.EntryCursor{RecordedAt: last.RecordedAt, Chain: last.Chain, Seq: last.Seq}
	}
	if err := write(domain.Entry{}); err != nil {
		return count, err
	}
	return count, buffered.Flush()
}

// newEntryWriter answers a writer of one entry; the zero entry flushes it.
func newEntryWriter(format string, out io.Writer) func(domain.Entry) error {
	if format != domain.ExportCSV {
		enc := json.NewEncoder(out)
		enc.SetEscapeHTML(false)
		return func(e domain.Entry) error {
			if e.ID.IsNil() {
				return nil
			}
			return enc.Encode(domain.ToEntryDocument(e))
		}
	}
	w := csv.NewWriter(out)
	headerWritten := false
	return func(e domain.Entry) error {
		if !headerWritten {
			headerWritten = true
			if err := w.Write(csvHeader); err != nil {
				return err
			}
		}
		if e.ID.IsNil() {
			w.Flush()
			return w.Error()
		}
		details, err := json.Marshal(e.Details)
		if err != nil {
			return fmt.Errorf("encode details: %w", err)
		}
		return w.Write([]string{
			e.ID.String(), string(e.Chain), strconv.FormatInt(e.Seq, 10), domain.FormatTime(e.RecordedAt), domain.FormatTime(e.OccurredAt),
			e.Source, string(e.Kind), e.Action, e.TargetType, e.TargetID, e.Actor.ID, e.Actor.Type, e.Actor.Label,
			e.Result, e.ErrorCode, e.ClientIP, e.TraceID, string(details), e.PrevHash, e.RecordHash, e.DataHash,
		})
	}
}

func (uc *RunExports) expireExports(ctx context.Context) error {
	expired, err := uc.deps.Exports.ListExpiredExports(ctx, uc.deps.Clock.Now(), maxExpiredPerRun)
	if err != nil {
		return err
	}
	for _, e := range expired {
		if e.ObjectKey != "" {
			if err := uc.deps.Files.Remove(ctx, e.ObjectKey); err != nil {
				uc.deps.Logger.WarnContext(ctx, "expired export not removed", "export_id", e.ID.String(), "error", err)
			}
		}
		e.Status = domain.ExportExpired
		if err := uc.saveExport(ctx, e); err != nil {
			return err
		}
	}
	return nil
}
