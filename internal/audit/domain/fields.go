package domain

// FieldPolicy says which fields of an aggregate's payload are personal: of those Kiroku keeps only the name of the
// ones that changed, never the value (ADR 23 section 8).
type FieldPolicy struct {
	known bool
	// personal lists the personal fields; when allPersonalExcept is set, every field not in it is personal instead.
	personal          map[string]bool
	allPersonalExcept map[string]bool
}

// IsPersonal fails closed: a field of an unknown aggregate, or a field a holder payload gains later, is personal.
func (p FieldPolicy) IsPersonal(field string) bool {
	switch {
	case !p.known:
		return true
	case p.allPersonalExcept != nil:
		return !p.allPersonalExcept[field]
	default:
		return p.personal[field]
	}
}

func (p FieldPolicy) IsKnown() bool { return p.known }

func newPersonalFields(fields ...string) FieldPolicy {
	return FieldPolicy{known: true, personal: toSet(fields)}
}

func newPersonalExcept(fields ...string) FieldPolicy {
	return FieldPolicy{known: true, allPersonalExcept: toSet(fields)}
}

func toSet(fields []string) map[string]bool {
	set := make(map[string]bool, len(fields))
	for _, f := range fields {
		set[f] = true
	}
	return set
}

// fieldPolicies is keyed by <source>.<aggregate>. A Kura holder is a person or a company: everything but its
// identifiers, status and timestamps is personal. The other Kura aggregates carry no personal data except the free
// metadata a client may fill with it, and the account alias, which is often a document or a phone number.
var fieldPolicies = map[string]FieldPolicy{
	"kura.holder":                newPersonalExcept("id", "status", "type", "version", "created_at", "updated_at", "ledger_id"),
	"kura.account":               newPersonalFields("metadata", "alias"),
	"kura.ledger":                newPersonalFields("metadata"),
	"kura.asset":                 newPersonalFields("metadata"),
	"kura.transaction":           newPersonalFields("metadata"),
	"kura.hold":                  newPersonalFields("metadata"),
	"kura.scheduled_transaction": newPersonalFields("metadata"),
	"kura.fee_package":           newPersonalFields("metadata"),
}

// FindFieldPolicy returns the policy of an aggregate; an unknown one treats every field as personal.
func FindFieldPolicy(source, aggregate string) FieldPolicy {
	return fieldPolicies[source+"."+aggregate]
}
