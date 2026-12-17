package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	checkpointColumns = `id, tenant_id, chain, seq, record_hash, at, kid, signature, created_at`

	insertCheckpoint = `INSERT INTO checkpoints (` + checkpointColumns + `) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (tenant_id, chain, at) DO NOTHING`

	findLastEntryBefore = `SELECT ` + entryColumns + ` FROM ` + entryFrom + `
WHERE e.chain = $1 AND e.recorded_at < $2 ORDER BY e.recorded_at DESC, e.seq DESC LIMIT 1`
)

func (s *Store) ReadLastCheckpoint(ctx context.Context, chain domain.Chain) (*domain.Checkpoint, error) {
	return s.findCheckpoint(ctx, `SELECT `+checkpointColumns+` FROM checkpoints WHERE chain = $1 ORDER BY at DESC LIMIT 1`, chain)
}

func (s *Store) FindCoveringCheckpoint(ctx context.Context, chain domain.Chain, seq int64) (*domain.Checkpoint, error) {
	c, err := s.findCheckpoint(ctx, `SELECT `+checkpointColumns+` FROM checkpoints WHERE chain = $1 AND seq >= $2 ORDER BY seq, at LIMIT 1`, chain, seq)
	if err != nil || c != nil {
		return c, err
	}
	return s.findCheckpoint(ctx, `SELECT `+checkpointColumns+` FROM checkpoints WHERE chain = $1 AND seq < $2 ORDER BY seq DESC, at DESC LIMIT 1`, chain, seq)
}

func (s *Store) findCheckpoint(ctx context.Context, sql string, args ...any) (*domain.Checkpoint, error) {
	var found *domain.Checkpoint
	err := s.runReadOperation(ctx, "find_checkpoint", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("postgres: find checkpoint: %w", err)
		}
		list, err := pgx.CollectRows(rows, scanCheckpoint)
		if err == nil && len(list) == 1 {
			found = &list[0]
		}
		return err
	})
	return found, err
}

func (s *Store) FindLastEntryBefore(ctx context.Context, chain domain.Chain, t time.Time) (*domain.Entry, error) {
	var found *domain.Entry
	err := s.runReadOperation(ctx, "find_last_entry_before", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, findLastEntryBefore, chain, t)
		if err != nil {
			return fmt.Errorf("postgres: find last entry: %w", err)
		}
		list, err := pgx.CollectRows(rows, scanEntry)
		if err == nil && len(list) == 1 {
			found = &list[0]
		}
		return err
	})
	return found, err
}

func (s *Store) InsertCheckpoint(ctx context.Context, c domain.Checkpoint) error {
	return s.runOperation(ctx, "insert_checkpoint", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, insertCheckpoint, c.ID, c.TenantID, c.Chain, c.Seq, c.RecordHash, c.At, c.KeyID, c.Signature, c.CreatedAt)
		if err != nil {
			return fmt.Errorf("postgres: insert checkpoint: %w", err)
		}
		return nil
	})
}

func (s *Store) ListCheckpoints(ctx context.Context, chain domain.Chain, afterSeq int64, limit int) ([]domain.Checkpoint, error) {
	return s.listCheckpoints(ctx, `SELECT `+checkpointColumns+` FROM checkpoints WHERE chain = $1 AND seq > $2 ORDER BY seq, at LIMIT $3`, chain, afterSeq, limit)
}

func (s *Store) ListCheckpointsBetween(ctx context.Context, chain domain.Chain, fromSeq, toSeq int64) ([]domain.Checkpoint, error) {
	return s.listCheckpoints(ctx, `SELECT `+checkpointColumns+` FROM checkpoints WHERE chain = $1 AND seq BETWEEN $2 AND $3 ORDER BY seq, at`, chain, fromSeq, toSeq)
}

func (s *Store) listCheckpoints(ctx context.Context, sql string, args ...any) ([]domain.Checkpoint, error) {
	var out []domain.Checkpoint
	err := s.runReadOperation(ctx, "list_checkpoints", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("postgres: list checkpoints: %w", err)
		}
		out, err = pgx.CollectRows(rows, scanCheckpoint)
		return err
	})
	return out, err
}

func scanCheckpoint(row pgx.CollectableRow) (domain.Checkpoint, error) {
	var c domain.Checkpoint
	err := row.Scan(&c.ID, &c.TenantID, &c.Chain, &c.Seq, &c.RecordHash, &c.At, &c.KeyID, &c.Signature, &c.CreatedAt)
	c.At, c.CreatedAt = normalizeTime(c.At), normalizeTime(c.CreatedAt)
	return c, err
}
