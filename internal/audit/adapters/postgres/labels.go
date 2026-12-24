package postgres

import (
	"context"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

// Each write is one statement that decides on the row it locks, so a late fact and a request to forget that commit at
// the same time end the same way in any order.
const (
	saveFactLabel = `INSERT INTO actor_labels (tenant_id, actor_id, label, updated_at) VALUES (` + tenantID + `, $1, $2, $3)
ON CONFLICT (tenant_id, actor_id) DO UPDATE SET label = EXCLUDED.label, updated_at = EXCLUDED.updated_at
WHERE actor_labels.source = 'fact' AND actor_labels.label <> EXCLUDED.label`

	saveDirectoryName = `INSERT INTO actor_labels (tenant_id, actor_id, label, updated_at, source, source_at)
VALUES (` + tenantID + `, $1, $2, $3, 'directory', $4)
ON CONFLICT (tenant_id, actor_id) DO UPDATE
SET label = EXCLUDED.label, updated_at = EXCLUDED.updated_at, source = EXCLUDED.source, source_at = EXCLUDED.source_at
WHERE actor_labels.source = 'fact' OR (actor_labels.source = 'directory' AND actor_labels.source_at <= EXCLUDED.source_at)`

	forgetActor = `INSERT INTO actor_labels (tenant_id, actor_id, label, updated_at, source, source_at)
VALUES (` + tenantID + `, $1, '', $2, 'forgotten', $3)
ON CONFLICT (tenant_id, actor_id) DO UPDATE
SET label = '', updated_at = EXCLUDED.updated_at, source = EXCLUDED.source, source_at = EXCLUDED.source_at
WHERE actor_labels.source <> 'forgotten'`

	readActorLabel = `SELECT label FROM actor_labels WHERE actor_id = $1`

	maxLabelLength = 320
)

func (s *Store) SaveFactLabel(ctx context.Context, actorID, label string, now time.Time) error {
	return s.execLabel(ctx, "save_fact_label", saveFactLabel, actorID, cutLabel(label), now)
}

func (s *Store) SaveDirectoryName(ctx context.Context, name domain.DirectoryName, now time.Time) error {
	return s.execLabel(ctx, "save_directory_name", saveDirectoryName, name.ActorID, cutLabel(name.Label), now, name.At)
}

func (s *Store) ForgetActor(ctx context.Context, actorID string, at, now time.Time) error {
	return s.execLabel(ctx, "forget_actor", forgetActor, actorID, now, at)
}

func (s *Store) execLabel(ctx context.Context, operation, sql string, args ...any) error {
	return s.runOperation(ctx, operation, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, sql, args...); err != nil {
			return fmt.Errorf("postgres: %s: %w", operation, err)
		}
		return nil
	})
}

func (s *Store) ReadActorLabel(ctx context.Context, actorID string) (string, error) {
	var label string
	err := s.runReadOperation(ctx, "read_actor_label", func(ctx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(ctx, readActorLabel, actorID).Scan(&label)
		if err != nil && !isNoRows(err) {
			return fmt.Errorf("postgres: read actor label: %w", err)
		}
		return nil
	})
	return label, err
}

func cutLabel(label string) string {
	if utf8.RuneCountInString(label) <= maxLabelLength {
		return label
	}
	return string([]rune(label)[:maxLabelLength])
}
