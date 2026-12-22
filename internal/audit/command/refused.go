package command

import (
	"errors"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

// IsRefused reports an input Kiroku can never record, however many times it tries: it cannot be read, or the database
// refuses the data for what it is.
func IsRefused(err error) bool {
	for _, refusal := range []error{ErrInvalidFact, domain.ErrIncompleteAccess, domain.ErrNotCanonical, domain.ErrUnstorable} {
		if errors.Is(err, refusal) {
			return true
		}
	}
	return false
}
