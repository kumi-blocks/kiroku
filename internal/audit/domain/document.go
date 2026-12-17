package domain

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"
)

const (
	EntryTopic           = "kiroku.entry.v1"
	EntryRecordedType    = "kiroku.entry.recorded.v1"
	CheckpointTopic      = "kiroku.checkpoint.v1"
	CheckpointSignedType = "kiroku.checkpoint.signed.v1"
	SettingsTopic        = "kiroku.settings.v1"
	SettingsUpdatedType  = "kiroku.settings.updated.v1"
)

// EntryDocument is an entry as GET /entries/{entry_id} answers it; the stream and the exports carry the same shape.
type EntryDocument struct {
	ID         string         `json:"id"`
	Chain      string         `json:"chain"`
	Kind       string         `json:"kind"`
	Source     string         `json:"source"`
	EventID    string         `json:"event_id"`
	Action     string         `json:"action"`
	Target     TargetDocument `json:"target"`
	Actor      ActorDocument  `json:"actor"`
	Result     string         `json:"result"`
	ErrorCode  string         `json:"error_code,omitempty"`
	ClientIP   string         `json:"client_ip,omitempty"`
	TraceID    string         `json:"trace_id,omitempty"`
	OccurredAt time.Time      `json:"occurred_at"`
	RecordedAt time.Time      `json:"recorded_at"`
	Details    map[string]any `json:"details"`
	Integrity  Integrity      `json:"integrity"`
}

type TargetDocument struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

type ActorDocument struct {
	ID    string `json:"id"`
	Type  string `json:"type"`
	Label string `json:"label,omitempty"`
}

type Integrity struct {
	Seq        int64  `json:"seq"`
	PrevHash   string `json:"prev_hash"`
	RecordHash string `json:"record_hash"`
	DataHash   string `json:"data_hash"`
}

func ToEntryDocument(e Entry) EntryDocument {
	details := e.Details
	if details == nil {
		details = map[string]any{}
	}
	return EntryDocument{
		ID: e.ID.String(), Chain: string(e.Chain), Kind: string(e.Kind), Source: e.Source, EventID: e.EventID.String(),
		Action: e.Action, Target: TargetDocument{Type: e.TargetType, ID: e.TargetID},
		Actor:  ActorDocument{ID: e.Actor.ID, Type: e.Actor.Type, Label: e.Actor.Label},
		Result: e.Result, ErrorCode: e.ErrorCode, ClientIP: e.ClientIP, TraceID: e.TraceID,
		OccurredAt: e.OccurredAt, RecordedAt: e.RecordedAt, Details: details,
		Integrity: Integrity{Seq: e.Seq, PrevHash: e.PrevHash, RecordHash: e.RecordHash, DataHash: e.DataHash},
	}
}

// BuildEntryMessage is kiroku.entry.recorded.v1, keyed by the chain so a consumer reads each chain in seq order.
func BuildEntryMessage(e Entry, headers map[string]string) (outbox.Message, error) {
	payload, err := json.Marshal(ToEntryDocument(e))
	if err != nil {
		return outbox.Message{}, fmt.Errorf("encode entry: %w", err)
	}
	return outbox.Message{
		ID: ids.NewV7(), TenantID: e.TenantID, AggregateType: "entry", AggregateID: string(e.Chain), AggregateVersion: e.Seq,
		EventType: EntryRecordedType, Topic: EntryTopic, Headers: headers, Payload: payload, CreatedAt: e.RecordedAt,
	}, nil
}

// SettingsPayload is the value of kiroku.settings.updated.v1, the read policy the products follow.
type SettingsPayload struct {
	TenantID    string `json:"tenant_id"`
	AccessReads string `json:"access_reads"`
	Version     int64  `json:"version"`
}

// BuildSettingsMessage goes to the compacted kiroku.settings.v1 under the key <tid>:<tid>, so the topic keeps only
// the last policy of each tenant.
func BuildSettingsMessage(s Settings, headers map[string]string) (outbox.Message, error) {
	payload, err := json.Marshal(SettingsPayload{TenantID: s.TenantID.String(), AccessReads: s.AccessReads, Version: s.Version})
	if err != nil {
		return outbox.Message{}, fmt.Errorf("encode settings: %w", err)
	}
	return outbox.Message{
		ID: ids.NewV7(), TenantID: s.TenantID, AggregateType: "settings", AggregateID: s.TenantID.String(), AggregateVersion: s.Version,
		EventType: SettingsUpdatedType, Topic: SettingsTopic, Headers: headers, Payload: payload, CreatedAt: s.UpdatedAt,
	}, nil
}

// CheckpointDocument is a checkpoint as the API and kiroku.checkpoint.signed.v1 carry it.
type CheckpointDocument struct {
	ID         string    `json:"id"`
	Chain      string    `json:"chain"`
	Seq        int64     `json:"seq"`
	RecordHash string    `json:"record_hash"`
	At         time.Time `json:"at"`
	KeyID      string    `json:"kid"`
	Signature  string    `json:"signature"`
}

func ToCheckpointDocument(c Checkpoint) CheckpointDocument {
	return CheckpointDocument{ID: c.ID.String(), Chain: string(c.Chain), Seq: c.Seq, RecordHash: c.RecordHash, At: c.At, KeyID: c.KeyID, Signature: c.Signature}
}

func BuildCheckpointMessage(c Checkpoint, headers map[string]string) (outbox.Message, error) {
	payload, err := json.Marshal(ToCheckpointDocument(c))
	if err != nil {
		return outbox.Message{}, fmt.Errorf("encode checkpoint: %w", err)
	}
	return outbox.Message{
		ID: ids.NewV7(), TenantID: c.TenantID, AggregateType: "checkpoint", AggregateID: string(c.Chain), AggregateVersion: c.Seq,
		EventType: CheckpointSignedType, Topic: CheckpointTopic, Headers: headers, Payload: payload, CreatedAt: c.CreatedAt,
	}, nil
}
