package domain

import (
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

const (
	ExportCSV    = "csv"
	ExportNDJSON = "ndjson"

	ExportPending = "pending"
	ExportReady   = "ready"
	ExportFailed  = "failed"
	ExportExpired = "expired"

	ExportLifetime = 7 * day
)

// EntryFilter selects entries by the filters of GET /entries; zero values do not filter.
type EntryFilter struct {
	From       *time.Time
	To         *time.Time
	Source     string
	Kind       Kind
	ActorID    string
	Action     string
	TargetType string
	TargetID   string
	Result     string
}

// EntryCursor is the position after the last entry of a page, in (recorded_at, chain, seq) order.
type EntryCursor struct {
	RecordedAt time.Time
	Chain      Chain
	Seq        int64
}

type Export struct {
	ID          ids.UUID
	TenantID    ids.UUID
	Format      string
	Filter      EntryFilter
	Status      string
	ObjectKey   string
	Size        int64
	Count       int64
	Error       string
	CreatedAt   time.Time
	CompletedAt *time.Time
	ExpiresAt   time.Time
}

// BuildExportKey is <tenant>/<id> in the exports bucket.
func BuildExportKey(tenantID, id ids.UUID) string {
	return tenantID.String() + "/" + id.String()
}

func (e Export) IsExpired(now time.Time) bool {
	return e.Status == ExportExpired || !now.Before(e.ExpiresAt)
}
