package domain

import (
	"fmt"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

// Archive is a closed month of the change chain, in object storage under object lock (ADR 23 section 10).
type Archive struct {
	TenantID    ids.UUID
	Chain       Chain
	Month       time.Time
	FirstSeq    int64
	LastSeq     int64
	FirstHash   string
	LastHash    string
	Count       int64
	ObjectKey   string
	ManifestKey string
	SHA256      string
	CreatedAt   time.Time
}

// Manifest describes an archived month; the first hot entry after a purge links to its last_hash.
type Manifest struct {
	TenantID      string               `json:"tenant_id"`
	Chain         string               `json:"chain"`
	Month         string               `json:"month"`
	FirstSeq      int64                `json:"first_seq"`
	FirstPrevHash string               `json:"first_prev_hash"`
	FirstHash     string               `json:"first_hash"`
	LastSeq       int64                `json:"last_seq"`
	LastHash      string               `json:"last_hash"`
	Count         int64                `json:"count"`
	SHA256        string               `json:"sha256"`
	Object        string               `json:"object"`
	Checkpoints   []ManifestCheckpoint `json:"checkpoints"`
	RetainUntil   string               `json:"retain_until"`
}

type ManifestCheckpoint struct {
	Seq        int64  `json:"seq"`
	RecordHash string `json:"record_hash"`
	At         string `json:"at"`
	KeyID      string `json:"kid"`
	Signature  string `json:"signature"`
}

// MonthStart is the first instant of the month of t, in UTC.
func MonthStart(t time.Time) time.Time {
	t = t.UTC()
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
}

func NextMonth(month time.Time) time.Time {
	return month.AddDate(0, 1, 0)
}

func FormatMonth(month time.Time) string {
	return month.UTC().Format("2006-01")
}

// BuildArchiveKeys are <tenant>/change/<yyyy-mm>.ndjson.gz and its manifest.
func BuildArchiveKeys(tenantID ids.UUID, chain Chain, month time.Time) (object, manifest string) {
	base := fmt.Sprintf("%s/%s/%s", tenantID, chain, FormatMonth(month))
	return base + ".ndjson.gz", base + ".manifest.json"
}

// ArchiveLine is one entry of an archive: every hashed field, so the month verifies without Kiroku.
type ArchiveLine struct {
	ID         string         `json:"id"`
	TenantID   string         `json:"tenant_id"`
	Chain      string         `json:"chain"`
	Seq        int64          `json:"seq"`
	EventID    string         `json:"event_id"`
	Source     string         `json:"source"`
	Kind       string         `json:"kind"`
	Action     string         `json:"action"`
	TargetType string         `json:"target_type"`
	TargetID   string         `json:"target_id"`
	ActorID    string         `json:"actor_id"`
	ActorType  string         `json:"actor_type"`
	Result     string         `json:"result"`
	ErrorCode  string         `json:"error_code"`
	ClientIP   string         `json:"client_ip"`
	TraceID    string         `json:"trace_id"`
	OccurredAt string         `json:"occurred_at"`
	RecordedAt string         `json:"recorded_at"`
	Details    map[string]any `json:"details"`
	DataHash   string         `json:"data_hash"`
	PrevHash   string         `json:"prev_hash"`
	RecordHash string         `json:"record_hash"`
}

func ToArchiveLine(e Entry) ArchiveLine {
	return ArchiveLine{
		ID: e.ID.String(), TenantID: e.TenantID.String(), Chain: string(e.Chain), Seq: e.Seq, EventID: e.EventID.String(),
		Source: e.Source, Kind: string(e.Kind), Action: e.Action, TargetType: e.TargetType, TargetID: e.TargetID,
		ActorID: e.Actor.ID, ActorType: e.Actor.Type, Result: e.Result, ErrorCode: e.ErrorCode, ClientIP: e.ClientIP,
		TraceID: e.TraceID, OccurredAt: FormatTime(e.OccurredAt), RecordedAt: FormatTime(e.RecordedAt),
		Details: e.Details, DataHash: e.DataHash, PrevHash: e.PrevHash, RecordHash: e.RecordHash,
	}
}
