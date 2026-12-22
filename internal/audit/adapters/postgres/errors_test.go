package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
)

func TestOnlyWhatTheDataCausesIsUnstorable(t *testing.T) {
	for name, tc := range map[string]struct {
		err                 error
		unstorable, passing bool
	}{
		"nul in text":            {&pgconn.PgError{Code: "22021"}, true, false},
		"nul in jsonb":           {&pgconn.PgError{Code: "22P05"}, true, false},
		"index row too large":    {&pgconn.PgError{Code: "54000"}, true, false},
		"check":                  {&pgconn.PgError{Code: "23514", ConstraintName: "entries_action_check"}, true, false},
		"no partition":           {&pgconn.PgError{Code: "23514", TableName: "entries"}, false, true},
		"unique":                 {&pgconn.PgError{Code: "23505", ConstraintName: "entries_pkey"}, false, false},
		"serialization":          {errs.Wrap(errs.Conflict, &pgconn.PgError{Code: "40001"}, "aborted"), false, true},
		"statement timeout":      {&pgconn.PgError{Code: "57014"}, false, true},
		"shutdown":               {&pgconn.PgError{Code: "57P01"}, false, true},
		"disk full":              {&pgconn.PgError{Code: "53100"}, false, true},
		"missing grant":          {&pgconn.PgError{Code: "42501"}, false, true},
		"connection refused":     {&net.OpError{Op: "dial", Err: errors.New("refused")}, false, true},
		"connection lost":        {io.ErrUnexpectedEOF, false, true},
		"timeout":                {context.DeadlineExceeded, false, true},
		"rollback after a check": {errors.Join(&pgconn.PgError{Code: "22021"}, io.ErrUnexpectedEOF), true, false},
		"unknown":                {errors.New("something else"), false, false},
		"none":                   {nil, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.err
			if err != nil {
				err = fmt.Errorf("postgres: insert entry: %w", err)
			}
			if isUnstorable(err) != tc.unstorable || IsPassing(err) != tc.passing {
				t.Fatalf("unstorable %v, passing %v", isUnstorable(err), IsPassing(err))
			}
		})
	}
}
