package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	exportColumns = `id, tenant_id, format, filters::text, status, object_key, size_bytes, entry_count, error, created_at, completed_at, expires_at`

	insertExport = `INSERT INTO exports (id, tenant_id, format, filters, status, created_at, expires_at)
VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7)`

	saveExport = `UPDATE exports SET status = $2, object_key = $3, size_bytes = $4, entry_count = $5, error = $6, completed_at = $7
WHERE id = $1`
)

// storedFilter is the filter of an export as kept in exports.filters.
type storedFilter struct {
	From       *time.Time `json:"from,omitempty"`
	To         *time.Time `json:"to,omitempty"`
	Source     string     `json:"source,omitempty"`
	Kind       string     `json:"kind,omitempty"`
	ActorID    string     `json:"actor,omitempty"`
	Action     string     `json:"action,omitempty"`
	TargetType string     `json:"target_type,omitempty"`
	TargetID   string     `json:"target_id,omitempty"`
	Result     string     `json:"result,omitempty"`
}

func (s *Store) InsertExport(ctx context.Context, e domain.Export) error {
	f := e.Filter
	filters, err := json.Marshal(storedFilter{From: f.From, To: f.To, Source: f.Source, Kind: string(f.Kind), ActorID: f.ActorID,
		Action: f.Action, TargetType: f.TargetType, TargetID: f.TargetID, Result: f.Result})
	if err != nil {
		return err
	}
	return s.runOperation(ctx, "insert_export", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, insertExport, e.ID, e.TenantID, e.Format, string(filters), e.Status, e.CreatedAt, e.ExpiresAt); err != nil {
			return fmt.Errorf("postgres: insert export: %w", err)
		}
		return nil
	})
}

func (s *Store) GetExport(ctx context.Context, id ids.UUID) (domain.Export, error) {
	list, err := s.listExports(ctx, "get_export", `SELECT `+exportColumns+` FROM exports WHERE id = $1`, id)
	if err != nil {
		return domain.Export{}, err
	}
	if len(list) == 0 {
		return domain.Export{}, errs.Newf(errs.NotFound, "export %s not found", id)
	}
	return list[0], nil
}

func (s *Store) ListPendingExports(ctx context.Context, limit int) ([]domain.Export, error) {
	return s.listExports(ctx, "list_pending_exports", `SELECT `+exportColumns+` FROM exports WHERE status = 'pending' ORDER BY created_at LIMIT $1`, limit)
}

func (s *Store) ListExpiredExports(ctx context.Context, now time.Time, limit int) ([]domain.Export, error) {
	return s.listExports(ctx, "list_expired_exports", `SELECT `+exportColumns+` FROM exports WHERE status <> 'expired' AND expires_at <= $1 ORDER BY expires_at LIMIT $2`, now, limit)
}

func (s *Store) SaveExport(ctx context.Context, e domain.Export) error {
	return s.runOperation(ctx, "save_export", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, saveExport, e.ID, e.Status, e.ObjectKey, e.Size, e.Count, e.Error, e.CompletedAt); err != nil {
			return fmt.Errorf("postgres: save export: %w", err)
		}
		return nil
	})
}

func (s *Store) listExports(ctx context.Context, operation, sql string, args ...any) ([]domain.Export, error) {
	var out []domain.Export
	err := s.runReadOperation(ctx, operation, func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("postgres: %s: %w", operation, err)
		}
		out, err = pgx.CollectRows(rows, scanExport)
		return err
	})
	return out, err
}

func scanExport(row pgx.CollectableRow) (domain.Export, error) {
	var e domain.Export
	var filters string
	err := row.Scan(&e.ID, &e.TenantID, &e.Format, &filters, &e.Status, &e.ObjectKey, &e.Size, &e.Count, &e.Error,
		&e.CreatedAt, &e.CompletedAt, &e.ExpiresAt)
	if err != nil {
		return e, err
	}
	var f storedFilter
	if err = json.Unmarshal([]byte(filters), &f); err != nil {
		return e, fmt.Errorf("postgres: decode export filters: %w", err)
	}
	e.Filter = domain.EntryFilter{From: f.From, To: f.To, Source: f.Source, Kind: domain.Kind(f.Kind), ActorID: f.ActorID,
		Action: f.Action, TargetType: f.TargetType, TargetID: f.TargetID, Result: f.Result}
	e.CreatedAt, e.ExpiresAt = normalizeTime(e.CreatedAt), normalizeTime(e.ExpiresAt)
	return e, nil
}
