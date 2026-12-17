package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type Config struct {
	Endpoint  string `env:"KIROKU_OBJECT_ENDPOINT"`
	Bucket    string `env:"KIROKU_OBJECT_BUCKET"`
	AccessKey string `env:"KIROKU_OBJECT_ACCESS_KEY"`
	SecretKey string `env:"KIROKU_OBJECT_SECRET_KEY"`
	Secure    bool   `env:"KIROKU_OBJECT_SECURE" envDefault:"true"`
	Region    string `env:"KIROKU_OBJECT_REGION"`
}

// IsConfigured is false in an install without object storage: no archive, no purge of changes, no export.
func (c Config) IsConfigured() bool {
	return c.Endpoint != "" || c.Bucket != ""
}

func (c Config) Validate() error {
	if !c.IsConfigured() {
		return nil
	}
	if c.Endpoint == "" || c.Bucket == "" || c.AccessKey == "" || c.SecretKey == "" {
		return errors.New("KIROKU_OBJECT_ENDPOINT, KIROKU_OBJECT_BUCKET, KIROKU_OBJECT_ACCESS_KEY and KIROKU_OBJECT_SECRET_KEY go together")
	}
	return nil
}

// Store is S3-compatible object storage through minio-go.
type Store struct {
	client *minio.Client
	bucket string
}

var _ domain.ObjectStore = (*Store)(nil)

func New(cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.Secure,
		Region: cfg.Region,
	})
	if err != nil {
		return nil, fmt.Errorf("objectstore: client: %w", err)
	}
	return &Store{client: client, bucket: cfg.Bucket}, nil
}

// CheckObjectLock refuses a bucket without object lock: an archive there could be deleted (ADR 23 section 10).
func (s *Store) CheckObjectLock(ctx context.Context) error {
	enabled, _, _, _, err := s.client.GetObjectLockConfig(ctx, s.bucket)
	if err != nil {
		return fmt.Errorf("objectstore: read object lock of bucket %s: %w", s.bucket, err)
	}
	if enabled != "Enabled" {
		return fmt.Errorf("objectstore: bucket %s has no object lock", s.bucket)
	}
	return nil
}

// PutLocked writes an object under COMPLIANCE retention: nobody, the root user included, removes it before retainUntil.
func (s *Store) PutLocked(ctx context.Context, key string, body []byte, contentType string, retainUntil time.Time) error {
	_, err := s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(body), int64(len(body)), minio.PutObjectOptions{
		ContentType:     contentType,
		Mode:            minio.Compliance,
		RetainUntilDate: retainUntil.UTC(),
		SendContentMd5:  true,
	})
	if err != nil {
		return fmt.Errorf("objectstore: put %s: %w", key, err)
	}
	return nil
}

func (s *Store) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string) error {
	_, err := s.client.PutObject(ctx, s.bucket, key, body, size, minio.PutObjectOptions{ContentType: contentType, SendContentMd5: true})
	if err != nil {
		return fmt.Errorf("objectstore: put %s: %w", key, err)
	}
	return nil
}

func (s *Store) Open(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	obj, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, 0, fmt.Errorf("objectstore: get %s: %w", key, err)
	}
	info, err := obj.Stat()
	if err != nil {
		_ = obj.Close()
		return nil, 0, fmt.Errorf("objectstore: stat %s: %w", key, err)
	}
	return obj, info.Size, nil
}

// Remove deletes the current version of key: the bucket has object lock, so it is versioned, and a delete without a
// version would only hide the object behind a marker.
func (s *Store) Remove(ctx context.Context, key string) error {
	info, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{})
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return nil
	}
	if err != nil {
		return fmt.Errorf("objectstore: stat %s: %w", key, err)
	}
	if err := s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{VersionID: info.VersionID}); err != nil {
		return fmt.Errorf("objectstore: remove %s: %w", key, err)
	}
	return nil
}
