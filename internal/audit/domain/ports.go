package domain

import (
	"context"
	"crypto"
	"io"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"
)

type UnitOfWork interface {
	// RunInTx runs fn in one transaction scoped to the tenant of ctx, or in the transaction ctx already carries
	// (the inbox's, so the entry and the dedup record commit together).
	RunInTx(ctx context.Context, fn func(ctx context.Context) error) error
}

type EntryRepository interface {
	// LockChainHead creates the head on the first entry of the chain and holds its row until the commit.
	LockChainHead(ctx context.Context, chain Chain) (ChainHead, error)
	SaveChainHead(ctx context.Context, head ChainHead) error
	InsertEntry(ctx context.Context, e Entry) error
	ReadTargetState(ctx context.Context, key TargetKey) (*TargetState, error)
	SaveTargetState(ctx context.Context, s TargetState, now time.Time) error
	LabelRepository
	WriteOutbox(ctx context.Context, messages ...outbox.Message) error
}

// LabelRepository keeps one name per actor. The directory wins over a fact, and Forget over both, for good.
type LabelRepository interface {
	// SaveFactLabel keeps the name an audit fact brought, unless the directory named or forgot the actor.
	SaveFactLabel(ctx context.Context, actorID, label string, now time.Time) error
	// SaveDirectoryName keeps the name unless the actor is forgotten or has a newer one.
	SaveDirectoryName(ctx context.Context, name DirectoryName, now time.Time) error
	// ForgetActor erases the name, whenever it was given, and refuses any other from now on. It also covers an actor
	// that never had one.
	ForgetActor(ctx context.Context, actorID string, at, now time.Time) error
	// ReadActorLabel is empty for an actor without a name.
	ReadActorLabel(ctx context.Context, actorID string) (string, error)
}

// CapturePeriods knows since when the trail of a tenant records without a gap.
type CapturePeriods interface {
	// FindCaptureStart is the start of the period that at falls in; zero when the trail was never off.
	FindCaptureStart(tenantID ids.UUID, at time.Time) time.Time
}

type EntryReader interface {
	// ListEntries answers up to limit entries after the cursor in (recorded_at, chain, seq) order.
	ListEntries(ctx context.Context, filter EntryFilter, after *EntryCursor, limit int) ([]Entry, error)
	GetEntry(ctx context.Context, id ids.UUID) (Entry, error)
	// ReadChainRange answers up to limit entries of the chain with fromSeq <= seq <= toSeq, in seq order.
	ReadChainRange(ctx context.Context, chain Chain, fromSeq, toSeq int64, limit int) ([]Entry, error)
	ReadChainHead(ctx context.Context, chain Chain) (ChainHead, error)
	// ReadFirstSeq is the lowest seq of the chain still in Postgres; false when the chain has no entry there.
	ReadFirstSeq(ctx context.Context, chain Chain) (int64, bool, error)
}

type SettingsRepository interface {
	// ReadSettings answers the defaults at version 0 for a tenant that never changed them.
	ReadSettings(ctx context.Context) (Settings, error)
	LockSettings(ctx context.Context) (Settings, error)
	SaveSettings(ctx context.Context, s Settings) error
}

type CheckpointRepository interface {
	ReadLastCheckpoint(ctx context.Context, chain Chain) (*Checkpoint, error)
	// FindLastEntryBefore is the last entry of the chain recorded before t.
	FindLastEntryBefore(ctx context.Context, chain Chain, t time.Time) (*Entry, error)
	InsertCheckpoint(ctx context.Context, c Checkpoint) error
	ListCheckpoints(ctx context.Context, chain Chain, afterSeq int64, limit int) ([]Checkpoint, error)
	// FindCoveringCheckpoint is the first checkpoint at or after seq, else the last one before it.
	FindCoveringCheckpoint(ctx context.Context, chain Chain, seq int64) (*Checkpoint, error)
	ListCheckpointsBetween(ctx context.Context, chain Chain, fromSeq, toSeq int64) ([]Checkpoint, error)
}

type ArchiveRepository interface {
	ReadLastArchive(ctx context.Context, chain Chain) (*Archive, error)
	// FindArchiveEndingAt is the archive whose last seq is seq: the anchor of the first hot entry after a purge.
	FindArchiveEndingAt(ctx context.Context, chain Chain, seq int64) (*Archive, error)
	InsertArchive(ctx context.Context, a Archive) error
	// FindFirstEntryAfter is the entry of the chain right after seq, if it is still in Postgres.
	FindFirstEntryAfter(ctx context.Context, chain Chain, seq int64) (*Entry, error)
	// ReadMonthEntries answers the entries of the chain from fromSeq on recorded before until, in seq order.
	ReadMonthEntries(ctx context.Context, chain Chain, fromSeq int64, until time.Time, limit int) ([]Entry, error)
}

type ExportRepository interface {
	InsertExport(ctx context.Context, e Export) error
	GetExport(ctx context.Context, id ids.UUID) (Export, error)
	ListPendingExports(ctx context.Context, limit int) ([]Export, error)
	ListExpiredExports(ctx context.Context, now time.Time, limit int) ([]Export, error)
	SaveExport(ctx context.Context, e Export) error
}

// Purger is the owner's side of the retention: it alone deletes entries and creates or drops partitions.
type Purger interface {
	PurgeEntries(ctx context.Context, chain Chain, before time.Time) (int64, error)
}

type PartitionMaintainer interface {
	EnsurePartitions(ctx context.Context, from time.Time, months int) (int, error)
	DropEmptyPartitionsBefore(ctx context.Context, before time.Time) ([]string, error)
}

// ArchiveStore is the bucket of the monthly archives, under object lock (ADR 23 section 10, ADR 33 decision 3). Keys
// are the tenant's of ctx.
type ArchiveStore interface {
	// PutLocked writes body under compliance retention until retainUntil, never over another object: a key that
	// already holds the same bytes is a success, one that holds other bytes is ErrArchiveObjectDiffers.
	PutLocked(ctx context.Context, key string, body []byte, contentType string, retainUntil time.Time) error
	Open(ctx context.Context, key string) (io.ReadCloser, int64, error)
	// CheckLock refuses a bucket without object lock or encryption at rest: an archive there could be deleted.
	CheckLock(ctx context.Context) error
}

// ExportStore is the bucket of the exports, without lock: they expire in 7 days (ADR 33 decision 3). Keys are the
// tenant's of ctx.
type ExportStore interface {
	Put(ctx context.Context, key string, body io.Reader, size int64, contentType, digest string) error
	Open(ctx context.Context, key string) (io.ReadCloser, int64, error)
	Remove(ctx context.Context, key string) error
}

// SigningKey is a public key of the checkpoint ring.
type SigningKey struct {
	KeyID     string
	Algorithm string
	PublicKey crypto.PublicKey
}

type CheckpointSigner interface {
	// SignCheckpoint signs payload with the newest key of the ring and answers the compact JWS.
	SignCheckpoint(ctx context.Context, payload []byte) (kid, jws string, err error)
	ListKeys(ctx context.Context) ([]SigningKey, error)
}
