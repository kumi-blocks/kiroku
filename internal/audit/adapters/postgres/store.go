package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-events/go/inbox"
	pgstore "github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const instrumentationName = "github.com/kumi-blocks/kiroku/internal/audit/adapters/postgres"

var tracer = otel.Tracer(instrumentationName)

type txKey struct{}

// Store reads and writes the tenant of the transaction only: every statement runs under its RLS scope.
type Store struct {
	db *pgstore.DB
}

var (
	_ domain.UnitOfWork           = (*Store)(nil)
	_ domain.EntryRepository      = (*Store)(nil)
	_ domain.EntryReader          = (*Store)(nil)
	_ domain.SettingsRepository   = (*Store)(nil)
	_ domain.CheckpointRepository = (*Store)(nil)
	_ domain.ArchiveRepository    = (*Store)(nil)
	_ domain.ExportRepository     = (*Store)(nil)
	_ domain.Purger               = (*Store)(nil)
)

func NewStore(db *pgstore.DB) *Store {
	return &Store{db: db}
}

// RunInTx joins the transaction of ctx, the store's own or the inbox's, so an effect commits with its dedup record.
func (s *Store) RunInTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, ok := readTx(ctx); ok {
		return fn(ctx)
	}
	return s.db.InTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		return fn(context.WithValue(ctx, txKey{}, tx))
	})
}

func readTx(ctx context.Context) (pgx.Tx, bool) {
	if tx, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return tx, true
	}
	return inbox.TxFromContext(ctx)
}

func (s *Store) runOperation(ctx context.Context, operation string, fn func(ctx context.Context, tx pgx.Tx) error, opts ...pgstore.TxOption) error {
	ctx, span := tracer.Start(ctx, "postgres."+operation, trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	var err error
	if tx, ok := readTx(ctx); ok {
		err = fn(ctx, tx)
	} else {
		err = s.db.InTx(ctx, fn, opts...)
	}
	if inbox.IsUnstorable(err) {
		err = fmt.Errorf("%w: %w", domain.ErrUnstorable, err)
	}
	if err != nil {
		if _, isDomain := errs.As(err); isDomain {
			span.AddEvent(err.Error())
		} else {
			span.RecordError(err)
			span.SetStatus(codes.Error, operation)
		}
	}
	return err
}

func (s *Store) runReadOperation(ctx context.Context, operation string, fn func(ctx context.Context, tx pgx.Tx) error) error {
	return s.runOperation(ctx, operation, fn, pgstore.WithReadOnly())
}

func isNoRows(err error) bool {
	return errors.Is(err, pgx.ErrNoRows)
}
