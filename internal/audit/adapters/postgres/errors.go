package postgres

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	classDataException       = "22"
	classIntegrityConstraint = "23"
	classProgramLimit        = "54"
	codeCheckViolation       = "23514"
)

// isUnstorable reports a statement Postgres refused for its data: an invalid value (class 22), a row or an index entry
// over a limit of the server (class 54) or a CHECK. A row without a partition has the code of a CHECK but names no
// constraint, and passes once the partition exists.
func isUnstorable(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return false
	}
	switch readClass(pgErr) {
	case classDataException, classProgramLimit:
		return true
	}
	return pgErr.Code == codeCheckViolation && pgErr.ConstraintName != ""
}

// IsPassing reports a failure of the database and not of the data, such as a lost connection, a timeout, a
// serialization failure or a missing partition: the same write succeeds once it is over.
func IsPassing(err error) bool {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return !isUnstorable(err) && (readClass(pgErr) != classIntegrityConstraint || pgErr.Code == codeCheckViolation)
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return true
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	return pgconn.SafeToRetry(err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func readClass(err *pgconn.PgError) string {
	return err.Code[:min(len(err.Code), 2)]
}
