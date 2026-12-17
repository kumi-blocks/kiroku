package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	archiveColumns = `tenant_id, chain, month, first_seq, last_seq, first_hash, last_hash, entry_count, object_key, manifest_key, sha256, created_at`

	insertArchive = `INSERT INTO archives (` + archiveColumns + `) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`

	readMonthEntries = `SELECT ` + entryColumns + ` FROM ` + entryFrom + `
WHERE e.chain = $1 AND e.seq >= $2 AND e.recorded_at < $3 ORDER BY e.seq LIMIT $4`
)

func (s *Store) ReadLastArchive(ctx context.Context, chain domain.Chain) (*domain.Archive, error) {
	return s.findArchive(ctx, `SELECT `+archiveColumns+` FROM archives WHERE chain = $1 ORDER BY last_seq DESC LIMIT 1`, chain)
}

func (s *Store) FindArchiveEndingAt(ctx context.Context, chain domain.Chain, seq int64) (*domain.Archive, error) {
	return s.findArchive(ctx, `SELECT `+archiveColumns+` FROM archives WHERE chain = $1 AND last_seq = $2`, chain, seq)
}

func (s *Store) findArchive(ctx context.Context, sql string, args ...any) (*domain.Archive, error) {
	var found *domain.Archive
	err := s.runReadOperation(ctx, "find_archive", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("postgres: find archive: %w", err)
		}
		list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Archive, error) {
			var a domain.Archive
			scanErr := row.Scan(&a.TenantID, &a.Chain, &a.Month, &a.FirstSeq, &a.LastSeq, &a.FirstHash, &a.LastHash, &a.Count,
				&a.ObjectKey, &a.ManifestKey, &a.SHA256, &a.CreatedAt)
			a.Month, a.CreatedAt = normalizeTime(a.Month), normalizeTime(a.CreatedAt)
			return a, scanErr
		})
		if err == nil && len(list) == 1 {
			found = &list[0]
		}
		return err
	})
	return found, err
}

func (s *Store) InsertArchive(ctx context.Context, a domain.Archive) error {
	return s.runOperation(ctx, "insert_archive", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, insertArchive, a.TenantID, a.Chain, a.Month, a.FirstSeq, a.LastSeq, a.FirstHash, a.LastHash, a.Count,
			a.ObjectKey, a.ManifestKey, a.SHA256, a.CreatedAt)
		if err != nil {
			return fmt.Errorf("postgres: insert archive: %w", err)
		}
		return nil
	})
}

func (s *Store) FindFirstEntryAfter(ctx context.Context, chain domain.Chain, seq int64) (*domain.Entry, error) {
	list, err := s.ReadChainRange(ctx, chain, seq+1, seq+1, 1)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

func (s *Store) ReadMonthEntries(ctx context.Context, chain domain.Chain, fromSeq int64, until time.Time, limit int) ([]domain.Entry, error) {
	var out []domain.Entry
	err := s.runReadOperation(ctx, "read_month_entries", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, readMonthEntries, chain, fromSeq, until, limit)
		if err != nil {
			return fmt.Errorf("postgres: read month entries: %w", err)
		}
		out, err = pgx.CollectRows(rows, scanEntry)
		return err
	})
	return out, err
}
