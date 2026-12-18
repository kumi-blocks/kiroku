package objectstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/kumi-blocks/libs/kumi-storage/go/azblob"
	"github.com/kumi-blocks/libs/kumi-storage/go/gcs"
	"github.com/kumi-blocks/libs/kumi-storage/go/s3"
	"github.com/kumi-blocks/libs/kumi-storage/go/storage"
	"github.com/kumi-blocks/libs/kumi-storage/go/storage/localfs"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	ArchiveClass = "kiroku-archive"
	ExportsClass = "kiroku-exports"
)

// Config names the two buckets; STORAGE_* configure the provider (ADR 33). An empty bucket turns its use off.
type Config struct {
	ArchiveBucket string `env:"KIROKU_ARCHIVE_BUCKET"`
	ExportsBucket string `env:"KIROKU_EXPORTS_BUCKET"`
}

// IsConfigured is false in an install without object storage: no archive, no purge of changes, no export.
func (c Config) IsConfigured() bool {
	return c.ArchiveBucket != "" || c.ExportsBucket != ""
}

// Validate refuses a bad bucket name and one bucket for both uses: an exports purge fails in a bucket with object
// lock (ADR 33 decision 2).
func (c Config) Validate() error {
	var problems []error
	for name, bucket := range map[string]string{"KIROKU_ARCHIVE_BUCKET": c.ArchiveBucket, "KIROKU_EXPORTS_BUCKET": c.ExportsBucket} {
		if bucket == "" {
			continue
		}
		if err := storage.ValidateBucketName(bucket); err != nil {
			problems = append(problems, fmt.Errorf("%s: %w", name, err))
		}
	}
	if c.ArchiveBucket != "" && c.ArchiveBucket == c.ExportsBucket {
		problems = append(problems, errors.New("KIROKU_ARCHIVE_BUCKET and KIROKU_EXPORTS_BUCKET must be two buckets: only the archive has object lock"))
	}
	return errors.Join(problems...)
}

// OpenClient opens the provider of STORAGE_* with every backend the binary carries.
func OpenClient(ctx context.Context, lookup func(string) (string, bool)) (*storage.Client, error) {
	cfg, err := storage.ConfigFromLookup(lookup)
	if err != nil {
		return nil, err
	}
	return storage.Open(ctx, cfg, s3.Factory{}, azblob.Factory{}, gcs.Factory{}, localfs.Factory{})
}

// tenantBucket hands each call the bucket scoped to the tenant of ctx. Kiroku's keys start with the tenant (the
// layout of ADR 23 section 10, kept in the manifests and in the API); a key of another tenant is refused before the
// provider sees it.
type tenantBucket struct {
	bucket storage.Bucket
}

func newTenantBucket(b storage.Bucket, class string) (tenantBucket, error) {
	classed, err := storage.MarkClass(b, class)
	if err != nil {
		return tenantBucket{}, err
	}
	return tenantBucket{bucket: classed}, nil
}

func (t tenantBucket) scope(ctx context.Context, key string) (storage.Bucket, string, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return nil, "", err
	}
	rel, found := strings.CutPrefix(key, tenant.ID.String()+"/")
	if !found {
		return nil, "", fmt.Errorf("objectstore: key %s is not under tenant %s", key, tenant.ID)
	}
	scoped, err := storage.ScopeToTenant(t.bucket, tenant.ID.String())
	return scoped, rel, err
}

func (t tenantBucket) open(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	scoped, rel, err := t.scope(ctx, key)
	if err != nil {
		return nil, 0, err
	}
	body, info, err := scoped.Open(ctx, rel, storage.OpenOptions{})
	if err != nil {
		return nil, 0, fmt.Errorf("objectstore: open %s: %w", key, err)
	}
	return body, info.Size, nil
}

// ArchiveStore writes the monthly archives under compliance retention.
type ArchiveStore struct {
	tenantBucket
}

var _ domain.ArchiveStore = (*ArchiveStore)(nil)

func NewArchiveStore(b storage.Bucket) (*ArchiveStore, error) {
	t, err := newTenantBucket(b, ArchiveClass)
	if err != nil {
		return nil, err
	}
	return &ArchiveStore{tenantBucket: t}, nil
}

// CheckLock refuses a bucket without object lock or encryption at rest (ADR 23 section 10, ADR 33 decision 3).
func (s *ArchiveStore) CheckLock(ctx context.Context) error {
	if err := s.bucket.CheckBucket(ctx, storage.BucketRequirements{Lock: true, Encryption: true}); err != nil {
		return fmt.Errorf("objectstore: archive bucket: %w", err)
	}
	return nil
}

// PutLocked never overwrites: a month written before a failure between its two objects is found with the same
// digest, and the job goes on.
func (s *ArchiveStore) PutLocked(ctx context.Context, key string, body []byte, contentType string, retainUntil time.Time) error {
	scoped, rel, err := s.scope(ctx, key)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	_, err = scoped.Put(ctx, rel, bytes.NewReader(body), storage.PutOptions{
		ContentType: contentType, Size: int64(len(body)), SHA256: digest, IfAbsent: true,
		Retention: &storage.Retention{Until: retainUntil.UTC()},
	})
	if !errors.Is(err, storage.ErrExists) {
		if err != nil {
			return fmt.Errorf("objectstore: put %s: %w", key, err)
		}
		return nil
	}
	stored, err := scoped.Stat(ctx, rel)
	if err != nil {
		return fmt.Errorf("objectstore: stat %s: %w", key, err)
	}
	if stored.SHA256 != digest {
		return fmt.Errorf("objectstore: %s has sha256 %q, the month has %s: %w", key, stored.SHA256, digest, domain.ErrArchiveObjectDiffers)
	}
	return nil
}

func (s *ArchiveStore) Open(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	return s.open(ctx, key)
}

// ExportStore keeps the exports in a bucket without lock; the export job removes them after 7 days and the bucket's
// lifecycle rule of 8 days is the safety net.
type ExportStore struct {
	tenantBucket
}

var _ domain.ExportStore = (*ExportStore)(nil)

func NewExportStore(b storage.Bucket) (*ExportStore, error) {
	t, err := newTenantBucket(b, ExportsClass)
	if err != nil {
		return nil, err
	}
	return &ExportStore{tenantBucket: t}, nil
}

// CheckBucket refuses a missing bucket or one without encryption at rest.
func (s *ExportStore) CheckBucket(ctx context.Context) error {
	if err := s.bucket.CheckBucket(ctx, storage.BucketRequirements{Encryption: true}); err != nil {
		return fmt.Errorf("objectstore: exports bucket: %w", err)
	}
	return nil
}

func (s *ExportStore) Put(ctx context.Context, key string, body io.Reader, size int64, contentType, digest string) error {
	scoped, rel, err := s.scope(ctx, key)
	if err != nil {
		return err
	}
	_, err = scoped.Put(ctx, rel, body, storage.PutOptions{ContentType: contentType, Size: size, SHA256: digest})
	if err != nil {
		return fmt.Errorf("objectstore: put %s: %w", key, err)
	}
	return nil
}

func (s *ExportStore) Open(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	return s.open(ctx, key)
}

func (s *ExportStore) Remove(ctx context.Context, key string) error {
	scoped, rel, err := s.scope(ctx, key)
	if err != nil {
		return err
	}
	if err = scoped.Delete(ctx, rel); err != nil {
		return fmt.Errorf("objectstore: remove %s: %w", key, err)
	}
	return nil
}
