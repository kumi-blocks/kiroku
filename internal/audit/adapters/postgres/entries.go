package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	entryColumns = `e.id, e.tenant_id, e.chain, e.seq, e.event_id, e.source, e.kind, e.action, e.target_type, e.target_id,
       e.actor_id, e.actor_type, coalesce(l.label, ''), e.result, e.error_code, e.client_ip, e.trace_id,
       e.occurred_at, e.recorded_at, e.details::text, e.data_hash, e.prev_hash, e.record_hash`

	entryFrom = `entries e LEFT JOIN actor_labels l ON l.tenant_id = e.tenant_id AND l.actor_id = e.actor_id`

	tenantID = `NULLIF(current_setting('kumi.tenant_id', true), '')::uuid`

	lockChainHead = `INSERT INTO chain_heads (tenant_id, chain, last_seq, last_hash, last_recorded_at)
VALUES (` + tenantID + `, $1, 0, '', 'epoch')
ON CONFLICT (tenant_id, chain) DO UPDATE SET last_seq = chain_heads.last_seq
RETURNING last_seq, last_hash, last_recorded_at`

	saveChainHead = `UPDATE chain_heads SET last_seq = $2, last_hash = $3, last_recorded_at = $4 WHERE chain = $1`

	readChainHead = `SELECT last_seq, last_hash, last_recorded_at FROM chain_heads WHERE chain = $1`

	insertEntry = `INSERT INTO entries (id, tenant_id, chain, seq, event_id, source, kind, action, target_type, target_id,
    actor_id, actor_type, result, error_code, client_ip, trace_id, occurred_at, recorded_at, details, data_hash, prev_hash, record_hash)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19::jsonb, $20, $21, $22)`

	readTargetState = `SELECT version, field_values::text, personal::text, salt, updated_at FROM target_states
WHERE source = $1 AND target_type = $2 AND target_id = $3`

	saveTargetState = `INSERT INTO target_states (tenant_id, source, target_type, target_id, version, field_values, personal, salt, updated_at)
VALUES (` + tenantID + `, $1, $2, $3, $4, $5::jsonb, $6::jsonb, $7, $8)
ON CONFLICT (tenant_id, source, target_type, target_id) DO UPDATE
SET version = EXCLUDED.version, field_values = EXCLUDED.field_values, personal = EXCLUDED.personal, salt = EXCLUDED.salt, updated_at = EXCLUDED.updated_at`

	saveActorLabel = `INSERT INTO actor_labels (tenant_id, actor_id, label, updated_at) VALUES (` + tenantID + `, $1, $2, $3)
ON CONFLICT (tenant_id, actor_id) DO UPDATE SET label = EXCLUDED.label, updated_at = EXCLUDED.updated_at
WHERE actor_labels.label <> EXCLUDED.label`

	readChainRange = `SELECT ` + entryColumns + ` FROM ` + entryFrom + `
WHERE e.chain = $1 AND e.seq BETWEEN $2 AND $3 ORDER BY e.seq LIMIT $4`

	readFirstSeq = `SELECT min(seq) FROM entries WHERE chain = $1`

	maxLabelLength = 320
)

func (s *Store) LockChainHead(ctx context.Context, chain domain.Chain) (domain.ChainHead, error) {
	head := domain.ChainHead{Chain: chain}
	err := s.runOperation(ctx, "lock_chain_head", func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, lockChainHead, chain).Scan(&head.LastSeq, &head.LastHash, &head.LastRecordedAt); err != nil {
			return fmt.Errorf("postgres: lock chain head: %w", err)
		}
		return nil
	})
	head.LastRecordedAt = normalizeTime(head.LastRecordedAt)
	return head, err
}

func (s *Store) SaveChainHead(ctx context.Context, head domain.ChainHead) error {
	return s.runOperation(ctx, "save_chain_head", func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, saveChainHead, head.Chain, head.LastSeq, head.LastHash, head.LastRecordedAt)
		if err != nil {
			return fmt.Errorf("postgres: save chain head: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("postgres: chain head %s is not locked", head.Chain)
		}
		return nil
	})
}

func (s *Store) ReadChainHead(ctx context.Context, chain domain.Chain) (domain.ChainHead, error) {
	head := domain.ChainHead{Chain: chain}
	err := s.runReadOperation(ctx, "read_chain_head", func(ctx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(ctx, readChainHead, chain).Scan(&head.LastSeq, &head.LastHash, &head.LastRecordedAt)
		if isNoRows(err) {
			return nil
		}
		return err
	})
	head.LastRecordedAt = normalizeTime(head.LastRecordedAt)
	return head, err
}

func (s *Store) InsertEntry(ctx context.Context, e domain.Entry) error {
	details, err := domain.BuildCanonicalJSON(e.Details)
	if err != nil {
		return err
	}
	return s.runOperation(ctx, "insert_entry", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, insertEntry, e.ID, e.TenantID, e.Chain, e.Seq, e.EventID, e.Source, e.Kind, e.Action,
			e.TargetType, e.TargetID, e.Actor.ID, e.Actor.Type, e.Result, e.ErrorCode, e.ClientIP, e.TraceID,
			e.OccurredAt, e.RecordedAt, string(details), e.DataHash, e.PrevHash, e.RecordHash)
		if err != nil {
			return fmt.Errorf("postgres: insert entry: %w", err)
		}
		return nil
	})
}

func (s *Store) ReadTargetState(ctx context.Context, key domain.TargetKey) (*domain.TargetState, error) {
	var state *domain.TargetState
	err := s.runOperation(ctx, "read_target_state", func(ctx context.Context, tx pgx.Tx) error {
		var values, personal string
		found := domain.TargetState{Key: key}
		err := tx.QueryRow(ctx, readTargetState, key.Source, key.Type, key.ID).Scan(&found.Version, &values, &personal, &found.Salt, &found.UpdatedAt)
		if isNoRows(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("postgres: read target state: %w", err)
		}
		if err = json.Unmarshal([]byte(values), &found.Values); err != nil {
			return fmt.Errorf("postgres: decode target values: %w", err)
		}
		if err = json.Unmarshal([]byte(personal), &found.Personal); err != nil {
			return fmt.Errorf("postgres: decode target personal fields: %w", err)
		}
		found.UpdatedAt = normalizeTime(found.UpdatedAt)
		for name, raw := range found.Values {
			if found.Values[name], err = domain.CanonicalizeJSON(raw); err != nil {
				return err
			}
		}
		state = &found
		return nil
	})
	return state, err
}

func (s *Store) SaveTargetState(ctx context.Context, state domain.TargetState, now time.Time) error {
	values, err := json.Marshal(state.Values)
	if err != nil {
		return err
	}
	personal, err := json.Marshal(state.Personal)
	if err != nil {
		return err
	}
	return s.runOperation(ctx, "save_target_state", func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, saveTargetState, state.Key.Source, state.Key.Type, state.Key.ID, state.Version,
			string(values), string(personal), state.Salt, now)
		if err != nil {
			return fmt.Errorf("postgres: save target state: %w", err)
		}
		return nil
	})
}

func (s *Store) SaveActorLabel(ctx context.Context, actorID, label string, now time.Time) error {
	if utf8.RuneCountInString(label) > maxLabelLength {
		label = string([]rune(label)[:maxLabelLength])
	}
	return s.runOperation(ctx, "save_actor_label", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, saveActorLabel, actorID, label, now); err != nil {
			return fmt.Errorf("postgres: save actor label: %w", err)
		}
		return nil
	})
}

func (s *Store) WriteOutbox(ctx context.Context, messages ...outbox.Message) error {
	return s.runOperation(ctx, "write_outbox", func(ctx context.Context, tx pgx.Tx) error {
		return outbox.Write(ctx, tx, messages...)
	})
}

func (s *Store) ListEntries(ctx context.Context, filter domain.EntryFilter, after *domain.EntryCursor, limit int) ([]domain.Entry, error) {
	where, args := buildEntryFilter(filter, after)
	args = append(args, limit)
	sql := `SELECT ` + entryColumns + ` FROM ` + entryFrom + where +
		` ORDER BY e.recorded_at, e.chain, e.seq LIMIT $` + strconv.Itoa(len(args))
	var out []domain.Entry
	err := s.runReadOperation(ctx, "list_entries", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("postgres: list entries: %w", err)
		}
		out, err = pgx.CollectRows(rows, scanEntry)
		return err
	})
	return out, err
}

func buildEntryFilter(f domain.EntryFilter, after *domain.EntryCursor) (string, []any) {
	var conditions []string
	var args []any
	add := func(condition string, value any) {
		args = append(args, value)
		conditions = append(conditions, strings.ReplaceAll(condition, "?", "$"+strconv.Itoa(len(args))))
	}
	if f.From != nil {
		add("e.recorded_at >= ?", *f.From)
	}
	if f.To != nil {
		add("e.recorded_at < ?", *f.To)
	}
	for _, field := range []struct {
		column, value string
	}{
		{"e.source", f.Source}, {"e.kind", string(f.Kind)}, {"e.actor_id", f.ActorID}, {"e.action", f.Action},
		{"e.target_type", f.TargetType}, {"e.target_id", f.TargetID}, {"e.result", f.Result},
	} {
		if field.value != "" {
			add(field.column+" = ?", field.value)
		}
	}
	if after != nil {
		args = append(args, after.RecordedAt, after.Chain, after.Seq)
		n := len(args)
		conditions = append(conditions, fmt.Sprintf("(e.recorded_at, e.chain, e.seq) > ($%d, $%d, $%d)", n-2, n-1, n))
	}
	if len(conditions) == 0 {
		return "", args
	}
	return " WHERE " + strings.Join(conditions, " AND "), args
}

func (s *Store) GetEntry(ctx context.Context, id ids.UUID) (domain.Entry, error) {
	var entry domain.Entry
	err := s.runReadOperation(ctx, "get_entry", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+entryColumns+` FROM `+entryFrom+` WHERE e.id = $1`, id)
		if err != nil {
			return fmt.Errorf("postgres: get entry: %w", err)
		}
		entry, err = pgx.CollectExactlyOneRow(rows, scanEntry)
		if isNoRows(err) {
			return errs.Newf(errs.NotFound, "entry %s not found", id)
		}
		return err
	})
	return entry, err
}

func (s *Store) ReadChainRange(ctx context.Context, chain domain.Chain, fromSeq, toSeq int64, limit int) ([]domain.Entry, error) {
	var out []domain.Entry
	err := s.runReadOperation(ctx, "read_chain_range", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, readChainRange, chain, fromSeq, toSeq, limit)
		if err != nil {
			return fmt.Errorf("postgres: read chain range: %w", err)
		}
		out, err = pgx.CollectRows(rows, scanEntry)
		return err
	})
	return out, err
}

func (s *Store) ReadFirstSeq(ctx context.Context, chain domain.Chain) (int64, bool, error) {
	var first *int64
	err := s.runReadOperation(ctx, "read_first_seq", func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, readFirstSeq, chain).Scan(&first)
	})
	if err != nil || first == nil {
		return 0, false, err
	}
	return *first, true, nil
}

func scanEntry(row pgx.CollectableRow) (domain.Entry, error) {
	var e domain.Entry
	var details string
	err := row.Scan(&e.ID, &e.TenantID, &e.Chain, &e.Seq, &e.EventID, &e.Source, &e.Kind, &e.Action, &e.TargetType, &e.TargetID,
		&e.Actor.ID, &e.Actor.Type, &e.Actor.Label, &e.Result, &e.ErrorCode, &e.ClientIP, &e.TraceID,
		&e.OccurredAt, &e.RecordedAt, &details, &e.DataHash, &e.PrevHash, &e.RecordHash)
	if err != nil {
		return e, err
	}
	e.OccurredAt, e.RecordedAt = normalizeTime(e.OccurredAt), normalizeTime(e.RecordedAt)
	dec := json.NewDecoder(bytes.NewReader([]byte(details)))
	dec.UseNumber()
	if err = dec.Decode(&e.Details); err != nil {
		return e, fmt.Errorf("postgres: decode entry details: %w", err)
	}
	return e, nil
}

func normalizeTime(t time.Time) time.Time {
	if t.IsZero() || t.Year() < 1 {
		return time.Time{}
	}
	return t.UTC()
}
