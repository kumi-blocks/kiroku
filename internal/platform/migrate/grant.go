package migrate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// partitionsAround are the months of entries created at every migrate: the last one, this one and two ahead.
const partitionsAround = 4

// tableGrants is what the application and jobs roles may do on each table (ADR 23 section 6): the entries, the
// checkpoints and the archives only take inserts; nothing but the owner's purge function deletes an entry.
var tableGrants = map[string]string{
	"entries":       "SELECT, INSERT",
	"checkpoints":   "SELECT, INSERT",
	"archives":      "SELECT, INSERT",
	"chain_heads":   "SELECT, INSERT, UPDATE",
	"settings":      "SELECT, INSERT, UPDATE",
	"exports":       "SELECT, INSERT, UPDATE",
	"target_states": "SELECT, INSERT, UPDATE, DELETE",
	"actor_labels":  "SELECT, INSERT, UPDATE, DELETE",
	"inbox":         "SELECT, INSERT, DELETE",
	"outbox":        "SELECT, INSERT, UPDATE, DELETE",
}

// checkScopedRole refuses a role that row level security would not hold: a superuser, a role with BYPASSRLS, or
// the role that runs the migrations and owns the tables, which could turn the policies and the trigger off.
func checkScopedRole(ctx context.Context, conn *pgx.Conn, kind, role string) error {
	if role == "" {
		return nil
	}
	var ignoresRLS, ownsTables bool
	err := conn.QueryRow(ctx, "SELECT rolsuper OR rolbypassrls, pg_has_role(oid, current_user, 'USAGE') FROM pg_roles WHERE rolname = $1", role).
		Scan(&ignoresRLS, &ownsTables)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%s role %q does not exist", kind, role)
	}
	if err != nil {
		return fmt.Errorf("read %s role %q: %w", kind, role, err)
	}
	if ignoresRLS {
		return fmt.Errorf("%s role %q is a superuser or has BYPASSRLS, so row level security would not apply to it", kind, role)
	}
	if ownsTables {
		return fmt.Errorf("%s role %q is, or inherits, the role that owns the tables", kind, role)
	}
	return nil
}

// grantAccess first takes everything back, the partitions and the functions included, and then grants the list.
func grantAccess(ctx context.Context, conn *pgx.Conn, schema, role string) error {
	if role == "" {
		return nil
	}
	quotedSchema, quotedRole := pgx.Identifier{schema}.Sanitize(), pgx.Identifier{role}.Sanitize()
	statements := []string{
		"GRANT USAGE ON SCHEMA " + quotedSchema + " TO " + quotedRole,
		"REVOKE ALL ON ALL TABLES IN SCHEMA " + quotedSchema + " FROM " + quotedRole,
		"REVOKE ALL ON ALL FUNCTIONS IN SCHEMA " + quotedSchema + " FROM " + quotedRole,
	}
	for table, privileges := range tableGrants {
		statements = append(statements, "GRANT "+privileges+" ON "+pgx.Identifier{schema, table}.Sanitize()+" TO "+quotedRole)
	}
	for _, statement := range statements {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func ensurePartitions(ctx context.Context, conn *pgx.Conn, schema string) error {
	from := time.Now().UTC().AddDate(0, -1, 0)
	_, err := conn.Exec(ctx, "SELECT "+pgx.Identifier{schema, "ensure_entry_partitions"}.Sanitize()+"($1, $2)", from, partitionsAround)
	return err
}
