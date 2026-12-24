package domain

import (
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

// Chain is one hash chain of a tenant: changes and accesses have their own order and retention (ADR 23 section 7).
type Chain string

const (
	ChainChange Chain = "change"
	ChainAccess Chain = "access"
)

func (c Chain) IsKnown() bool {
	return c == ChainChange || c == ChainAccess
}

// Kind is what an entry records; each kind lives in the chain of the same name.
type Kind string

const (
	KindChange Kind = "change"
	KindAccess Kind = "access"
)

func (k Kind) IsKnown() bool {
	return k == KindChange || k == KindAccess
}

func (k Kind) ToChain() Chain {
	return Chain(k)
}

const (
	ResultSuccess = "success"
	ResultFailure = "failure"

	ActorUser   = "user"
	ActorApp    = "app"
	ActorSystem = "system"

	// SourceKiroku is the source of the entries Kiroku writes about itself, such as a settings change.
	SourceKiroku = "kiroku"
)

// Actor is who caused the entry. The label is the display name of a person or app, never an email; it never goes
// into the entry: it lives in actor_labels, can be erased, and is joined on read. The name in the draft of an entry is
// only what its producer knew: the directory and a request to forget win over it (LabelRepository).
type Actor struct {
	ID    string
	Type  string
	Label string
}

// Draft is an entry before it takes its place in the chain.
type Draft struct {
	EventID    ids.UUID
	Source     string
	Kind       Kind
	Action     string
	TargetType string
	TargetID   string
	Actor      Actor
	Result     string
	ErrorCode  string
	ClientIP   string
	TraceID    string
	OccurredAt time.Time
	Details    map[string]any
	// DataHash is the SHA-256 of the payload as it arrived.
	DataHash string
}

// Entry is a link of a chain. Everything but ID and Actor.Label is covered by RecordHash.
type Entry struct {
	ID         ids.UUID
	TenantID   ids.UUID
	Chain      Chain
	Seq        int64
	EventID    ids.UUID
	Source     string
	Kind       Kind
	Action     string
	TargetType string
	TargetID   string
	Actor      Actor
	Result     string
	ErrorCode  string
	ClientIP   string
	TraceID    string
	OccurredAt time.Time
	RecordedAt time.Time
	Details    map[string]any
	DataHash   string
	PrevHash   string
	RecordHash string
}

// ChainHead is the last link of a chain, locked by the ingest so seq follows the commit order without gaps.
type ChainHead struct {
	Chain          Chain
	LastSeq        int64
	LastHash       string
	LastRecordedAt time.Time
}

// BuildEntry cleans the draft and links it after head: the next seq, the head's hash as prev_hash, and a recorded_at
// never before the head's, so the time order of a chain is its seq order.
func BuildEntry(id, tenantID ids.UUID, head ChainHead, d Draft, now time.Time) (Entry, error) {
	d, err := cleanDraft(d)
	if err != nil {
		return Entry{}, err
	}
	recordedAt := TruncateTime(now)
	if recordedAt.Before(head.LastRecordedAt) {
		recordedAt = head.LastRecordedAt
	}
	prev := head.LastHash
	if prev == "" {
		prev = GenesisHash
	}
	e := Entry{
		ID:         id,
		TenantID:   tenantID,
		Chain:      d.Kind.ToChain(),
		Seq:        head.LastSeq + 1,
		EventID:    d.EventID,
		Source:     d.Source,
		Kind:       d.Kind,
		Action:     d.Action,
		TargetType: d.TargetType,
		TargetID:   d.TargetID,
		Actor:      d.Actor,
		Result:     d.Result,
		ErrorCode:  d.ErrorCode,
		ClientIP:   d.ClientIP,
		TraceID:    d.TraceID,
		OccurredAt: TruncateTime(d.OccurredAt),
		RecordedAt: recordedAt,
		Details:    d.Details,
		DataHash:   d.DataHash,
		PrevHash:   prev,
	}
	hash, err := ComputeRecordHash(e)
	if err != nil {
		return Entry{}, err
	}
	e.RecordHash = hash
	return e, nil
}

// TruncateTime keeps what Postgres stores, microseconds in UTC, so the hash computed at write is the one recomputed
// from the row.
func TruncateTime(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}
