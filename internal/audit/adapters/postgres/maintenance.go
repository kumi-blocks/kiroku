package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	partitionPrefix = "entries_"

	listPartitions = `SELECT c.relname
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
JOIN pg_class p ON p.oid = i.inhparent
WHERE p.relname = 'entries' AND p.relnamespace = $1::regnamespace
ORDER BY c.relname`
)

// PurgeEntries runs purge_entries for the tenant of ctx; only the owner's role has the function and the right to
// delete, and the function only sets kiroku.purge for its own transaction.
func (s *Store) PurgeEntries(ctx context.Context, chain domain.Chain, before time.Time) (int64, error) {
	var deleted int64
	err := s.runOperation(ctx, "purge_entries", func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT purge_entries($1, $2)`, string(chain), before).Scan(&deleted); err != nil {
			return fmt.Errorf("postgres: purge entries: %w", err)
		}
		return nil
	})
	return deleted, err
}

// Partitions creates and drops the monthly partitions of entries, on the owner's pool and outside any tenant.
type Partitions struct {
	pool   *pgxpool.Pool
	schema string
}

var _ domain.PartitionMaintainer = (*Partitions)(nil)

func NewPartitions(pool *pgxpool.Pool, schema string) *Partitions {
	return &Partitions{pool: pool, schema: schema}
}

func (p *Partitions) EnsurePartitions(ctx context.Context, from time.Time, months int) (int, error) {
	var created int
	err := p.inSchema(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT ensure_entry_partitions($1, $2)`, from, months).Scan(&created)
	})
	if err != nil {
		return 0, fmt.Errorf("postgres: ensure partitions: %w", err)
	}
	return created, nil
}

// DropEmptyPartitionsBefore drops the partitions that end before the cutoff and hold no row of any tenant.
func (p *Partitions) DropEmptyPartitionsBefore(ctx context.Context, before time.Time) ([]string, error) {
	var dropped []string
	err := p.inSchema(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, listPartitions, p.schema)
		if err != nil {
			return err
		}
		names, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, name := range names {
			end, ok := readPartitionEnd(name)
			if !ok || end.After(before) {
				continue
			}
			table := pgx.Identifier{p.schema, name}.Sanitize()
			var empty bool
			if err := tx.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM `+table+`)`).Scan(&empty); err != nil {
				return err
			}
			if !empty {
				continue
			}
			if _, err := tx.Exec(ctx, `DROP TABLE `+table); err != nil {
				return err
			}
			dropped = append(dropped, name)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: drop empty partitions: %w", err)
	}
	return dropped, nil
}

func (p *Partitions) inSchema(ctx context.Context, fn func(tx pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('search_path', $1, true)`, pgx.Identifier{p.schema}.Sanitize()); err != nil {
			return err
		}
		return fn(tx)
	})
}

// readPartitionEnd reads the end of a partition from its name, entries_<yyyy>_<mm>, as ensure_entry_partitions names it.
func readPartitionEnd(name string) (time.Time, bool) {
	month, err := time.Parse("2006_01", strings.TrimPrefix(name, partitionPrefix))
	if err != nil || !strings.HasPrefix(name, partitionPrefix) {
		return time.Time{}, false
	}
	return domain.NextMonth(month), true
}
