package domain

import (
	"fmt"
	"slices"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

const (
	ReadsSensitive = "sensitive"
	ReadsAll       = "all"
	ReadsNone      = "none"

	DefaultChangeHotDays = 395
	DefaultAccessHotDays = 90
	DefaultArchiveYears  = 5

	MinChangeHotDays = 30
	MaxChangeHotDays = 3650
	MinAccessHotDays = 1
	MaxAccessHotDays = 395
	MinArchiveYears  = 1
	MaxArchiveYears  = 10

	day = 24 * time.Hour
)

// Settings is the audit policy of a tenant (ADR 23 section 5). A tenant without a row has the defaults at version 0.
type Settings struct {
	TenantID      ids.UUID
	AccessReads   string
	StreamKinds   []Kind
	ChangeHotDays int
	AccessHotDays int
	ArchiveYears  int
	Version       int64
	UpdatedAt     time.Time
}

func DefaultSettings(tenantID ids.UUID) Settings {
	return Settings{
		TenantID:      tenantID,
		AccessReads:   ReadsSensitive,
		StreamKinds:   []Kind{},
		ChangeHotDays: DefaultChangeHotDays,
		AccessHotDays: DefaultAccessHotDays,
		ArchiveYears:  DefaultArchiveYears,
	}
}

// SettingsChange holds the fields a PUT sends; a nil field keeps its value.
type SettingsChange struct {
	AccessReads   *string
	StreamKinds   []Kind
	ChangeHotDays *int
	AccessHotDays *int
	ArchiveYears  *int
}

// Apply returns the next version of s with the change, refusing values under the floors: the customer shortens the
// hot trail, never erases it.
func (s Settings) Apply(c SettingsChange, now time.Time) (Settings, error) {
	next := s
	next.StreamKinds = slices.Clone(s.StreamKinds)
	if c.AccessReads != nil {
		next.AccessReads = *c.AccessReads
	}
	if c.StreamKinds != nil {
		next.StreamKinds = slices.Compact(slices.Sorted(slices.Values(c.StreamKinds)))
	}
	if c.ChangeHotDays != nil {
		next.ChangeHotDays = *c.ChangeHotDays
	}
	if c.AccessHotDays != nil {
		next.AccessHotDays = *c.AccessHotDays
	}
	if c.ArchiveYears != nil {
		next.ArchiveYears = *c.ArchiveYears
	}
	if err := next.Validate(); err != nil {
		return Settings{}, err
	}
	next.Version = s.Version + 1
	next.UpdatedAt = now
	return next, nil
}

func (s Settings) Validate() error {
	var fields []errs.FieldError
	add := func(field, message string) {
		fields = append(fields, errs.FieldError{Field: field, Code: errs.InvalidField.Code, Message: message})
	}
	if s.AccessReads != ReadsSensitive && s.AccessReads != ReadsAll && s.AccessReads != ReadsNone {
		add("access_reads", "must be sensitive, all or none")
	}
	for _, k := range s.StreamKinds {
		if !k.IsKnown() {
			add("stream_kinds", fmt.Sprintf("%q is not change or access", k))
		}
	}
	if s.ChangeHotDays < MinChangeHotDays || s.ChangeHotDays > MaxChangeHotDays {
		add("change_hot_days", fmt.Sprintf("must be between %d and %d", MinChangeHotDays, MaxChangeHotDays))
	}
	if s.AccessHotDays < MinAccessHotDays || s.AccessHotDays > MaxAccessHotDays {
		add("access_hot_days", fmt.Sprintf("must be between %d and %d", MinAccessHotDays, MaxAccessHotDays))
	}
	if s.ArchiveYears < MinArchiveYears || s.ArchiveYears > MaxArchiveYears {
		add("archive_years", fmt.Sprintf("must be between %d and %d", MinArchiveYears, MaxArchiveYears))
	}
	if len(fields) == 0 {
		return nil
	}
	return errs.New(ErrInvalidSettings, "the settings have invalid fields").WithFields(fields...)
}

// ShouldStream says whether an entry of kind goes to kiroku.entry.v1 (ADR 23 section 12): only the kinds the tenant
// opted into.
func (s Settings) ShouldStream(kind Kind) bool {
	return slices.Contains(s.StreamKinds, kind)
}

// HotCutoff is the oldest recorded_at the chain keeps in Postgres.
func (s Settings) HotCutoff(chain Chain, now time.Time) time.Time {
	days := s.ChangeHotDays
	if chain == ChainAccess {
		days = s.AccessHotDays
	}
	return now.Add(-time.Duration(days) * day)
}

// DescribeChanges is details.changes of the settings change entry: before and after of each field that changed.
func DescribeChanges(before, after Settings) map[string]any {
	changes := map[string]any{}
	add := func(name string, old, cur any, changed bool) {
		if changed {
			changes[name] = map[string]any{"before": old, "after": cur}
		}
	}
	add("access_reads", before.AccessReads, after.AccessReads, before.AccessReads != after.AccessReads)
	add("stream_kinds", toKindStrings(before.StreamKinds), toKindStrings(after.StreamKinds), !slices.Equal(before.StreamKinds, after.StreamKinds))
	add("change_hot_days", before.ChangeHotDays, after.ChangeHotDays, before.ChangeHotDays != after.ChangeHotDays)
	add("access_hot_days", before.AccessHotDays, after.AccessHotDays, before.AccessHotDays != after.AccessHotDays)
	add("archive_years", before.ArchiveYears, after.ArchiveYears, before.ArchiveYears != after.ArchiveYears)
	return changes
}

func toKindStrings(kinds []Kind) []string {
	out := make([]string, 0, len(kinds))
	for _, k := range kinds {
		out = append(out, string(k))
	}
	return out
}
