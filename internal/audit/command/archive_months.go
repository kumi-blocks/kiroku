package command

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	archiveBatch      = 1000
	maxMonthsPerRun   = 3
	contentTypeNDJSON = "application/x-ndjson"
	contentTypeCSV    = "text/csv"
	contentTypeGzip   = "application/gzip"
	contentTypeJSON   = "application/json"
)

type ArchiveMonthsDeps struct {
	UnitOfWork  domain.UnitOfWork
	Archives    domain.ArchiveRepository
	Checkpoints domain.CheckpointRepository
	Settings    domain.SettingsRepository
	Archive     domain.ArchiveStore
	Clock       clock.Clock
	Logger      *slog.Logger
}

// ArchiveMonths writes each closed month of the tenant's change chain to the archive bucket under object lock, oldest
// first, and records it only after both objects are stored (ADR 23 section 10). A month whose links do not hold is
// not archived: the purge would otherwise erase the evidence.
type ArchiveMonths struct {
	deps ArchiveMonthsDeps
}

func NewArchiveMonths(deps ArchiveMonthsDeps) *ArchiveMonths {
	return &ArchiveMonths{deps: deps}
}

func (uc *ArchiveMonths) Execute(ctx context.Context) error {
	for range maxMonthsPerRun {
		archived, err := uc.archiveNextMonth(ctx)
		if err != nil || !archived {
			return err
		}
	}
	return nil
}

func (uc *ArchiveMonths) archiveNextMonth(ctx context.Context) (bool, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return false, err
	}
	last, err := uc.deps.Archives.ReadLastArchive(ctx, domain.ChainChange)
	if err != nil {
		return false, err
	}
	anchor := domain.Anchor{Seq: 0, Hash: domain.GenesisHash, Kind: domain.AnchorGenesis}
	if last != nil {
		anchor = domain.Anchor{Seq: last.LastSeq, Hash: last.LastHash, Kind: domain.AnchorArchive}
	}
	first, err := uc.deps.Archives.FindFirstEntryAfter(ctx, domain.ChainChange, anchor.Seq)
	if err != nil || first == nil {
		return false, err
	}
	month := domain.MonthStart(first.RecordedAt)
	now := uc.deps.Clock.Now()
	if domain.NextMonth(month).After(domain.MonthStart(now)) {
		return false, nil
	}
	packed, err := uc.packMonth(ctx, anchor, month)
	if err != nil {
		return false, err
	}
	settings, err := uc.deps.Settings.ReadSettings(ctx)
	if err != nil {
		return false, err
	}
	retainUntil := now.AddDate(settings.ArchiveYears, 0, 0)
	archive, err := uc.storeMonth(ctx, packed, month, retainUntil)
	if err != nil {
		return false, err
	}
	archive.TenantID = tenant.ID
	archive.CreatedAt = domain.TruncateTime(now)
	if err = uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		return uc.deps.Archives.InsertArchive(ctx, archive)
	}); err != nil {
		return false, err
	}
	uc.deps.Logger.InfoContext(ctx, "month archived", "tenant_id", tenant.ID.String(), "month", domain.FormatMonth(month),
		"first_seq", archive.FirstSeq, "last_seq", archive.LastSeq, "entries", archive.Count)
	return true, nil
}

type packedMonth struct {
	body          []byte
	first, last   domain.Entry
	count         int64
	checkpointsOf []domain.Checkpoint
}

func (uc *ArchiveMonths) packMonth(ctx context.Context, anchor domain.Anchor, month time.Time) (packedMonth, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	enc := json.NewEncoder(gz)
	enc.SetEscapeHTML(false)
	verifier := domain.NewChainVerifier(anchor, anchor.Seq+1)
	out := packedMonth{}
	next := anchor.Seq + 1
	for {
		batch, err := uc.deps.Archives.ReadMonthEntries(ctx, domain.ChainChange, next, domain.NextMonth(month), archiveBatch)
		if err != nil {
			return packedMonth{}, err
		}
		if !verifier.Check(batch) {
			broken := verifier.Broken()
			return packedMonth{}, fmt.Errorf("month %s not archived: seq %d %s", domain.FormatMonth(month), broken.Seq, broken.Reason)
		}
		for _, e := range batch {
			if out.count == 0 {
				out.first = e
			}
			out.last, out.count = e, out.count+1
			if err := enc.Encode(domain.ToArchiveLine(e)); err != nil {
				return packedMonth{}, err
			}
		}
		if len(batch) < archiveBatch {
			break
		}
		next = batch[len(batch)-1].Seq + 1
	}
	if err := gz.Close(); err != nil {
		return packedMonth{}, err
	}
	if out.count == 0 {
		return packedMonth{}, fmt.Errorf("month %s has no entry to archive", domain.FormatMonth(month))
	}
	checkpoints, err := uc.deps.Checkpoints.ListCheckpointsBetween(ctx, domain.ChainChange, out.first.Seq, out.last.Seq)
	if err != nil {
		return packedMonth{}, err
	}
	out.body, out.checkpointsOf = buf.Bytes(), checkpoints
	return out, nil
}

func (uc *ArchiveMonths) storeMonth(ctx context.Context, p packedMonth, month, retainUntil time.Time) (domain.Archive, error) {
	sum := sha256.Sum256(p.body)
	objectKey, manifestKey := domain.BuildArchiveKeys(p.first.TenantID, domain.ChainChange, month)
	manifest := domain.Manifest{
		TenantID: p.first.TenantID.String(), Chain: string(domain.ChainChange), Month: domain.FormatMonth(month),
		FirstSeq: p.first.Seq, FirstPrevHash: p.first.PrevHash, FirstHash: p.first.RecordHash,
		LastSeq: p.last.Seq, LastHash: p.last.RecordHash, Count: p.count, SHA256: hex.EncodeToString(sum[:]),
		Object: objectKey, Checkpoints: []domain.ManifestCheckpoint{}, RetainUntil: domain.FormatTime(retainUntil),
	}
	for _, c := range p.checkpointsOf {
		manifest.Checkpoints = append(manifest.Checkpoints, domain.ManifestCheckpoint{
			Seq: c.Seq, RecordHash: c.RecordHash, At: domain.FormatTime(c.At), KeyID: c.KeyID, Signature: c.Signature,
		})
	}
	rawManifest, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return domain.Archive{}, err
	}
	if err = uc.deps.Archive.PutLocked(ctx, objectKey, p.body, contentTypeGzip, retainUntil); err != nil {
		return domain.Archive{}, err
	}
	err = uc.deps.Archive.PutLocked(ctx, manifestKey, rawManifest, contentTypeJSON, retainUntil)
	if errors.Is(err, domain.ErrArchiveObjectDiffers) {
		err = uc.checkStoredManifest(ctx, manifestKey, manifest)
	}
	if err != nil {
		return domain.Archive{}, err
	}
	return domain.Archive{
		Chain: domain.ChainChange, Month: month, FirstSeq: p.first.Seq, LastSeq: p.last.Seq,
		FirstHash: p.first.RecordHash, LastHash: p.last.RecordHash, Count: p.count,
		ObjectKey: objectKey, ManifestKey: manifestKey, SHA256: manifest.SHA256,
	}, nil
}

// checkStoredManifest accepts the manifest a failed run already locked when it describes the same month: only its
// retain_until, computed at that run, differs.
func (uc *ArchiveMonths) checkStoredManifest(ctx context.Context, key string, want domain.Manifest) error {
	body, _, err := uc.deps.Archive.Open(ctx, key)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	var stored domain.Manifest
	if err = json.NewDecoder(body).Decode(&stored); err != nil {
		return fmt.Errorf("read the stored manifest %s: %w", key, err)
	}
	stored.RetainUntil = want.RetainUntil
	if !reflect.DeepEqual(stored, want) {
		return fmt.Errorf("month %s not archived: the stored manifest %s describes other entries: %w", want.Month, key, domain.ErrArchiveObjectDiffers)
	}
	return nil
}
