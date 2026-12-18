package objectstore

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-storage/go/storage"
	"github.com/kumi-blocks/libs/kumi-storage/go/storage/storagetest"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

func newTenantContext() (context.Context, string) {
	tenant := tenancy.Tenant{ID: ids.NewV7(), Status: tenancy.StatusActive}
	return tenancy.WithTenant(context.Background(), tenant), tenant.ID.String()
}

func TestArchiveStoreLocksAndNeverOverwrites(t *testing.T) {
	b, _ := storagetest.NewBucket(t, storagetest.BucketOptions{Lock: true, Encryption: true})
	archive, err := NewArchiveStore(b)
	if err != nil {
		t.Fatal(err)
	}
	if err = archive.CheckLock(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, tenant := newTenantContext()
	key := tenant + "/change/2026-01.ndjson.gz"
	until := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	for range 2 {
		if err = archive.PutLocked(ctx, key, []byte("month"), "application/gzip", until); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	if err = archive.PutLocked(ctx, key, []byte("other"), "application/gzip", until); !errors.Is(err, domain.ErrArchiveObjectDiffers) {
		t.Fatalf("put of other bytes: %v", err)
	}
	info, err := b.Stat(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if !info.RetainUntil.Equal(until) {
		t.Errorf("retain until %v, want %v", info.RetainUntil, until)
	}
	if info.Metadata[storage.MetadataClass] != ArchiveClass || info.Metadata[storage.MetadataTenant] != tenant {
		t.Errorf("metadata %v", info.Metadata)
	}
	if err = b.Delete(ctx, key); !errors.Is(err, storage.ErrLocked) {
		t.Errorf("delete of a locked month: %v", err)
	}
	body, size, err := archive.Open(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	got, _ := io.ReadAll(body)
	if string(got) != "month" || size != 5 {
		t.Errorf("open = %q, %d", got, size)
	}
}

func TestArchiveStoreRefusesABucketWithoutLock(t *testing.T) {
	b, _ := storagetest.NewBucket(t, storagetest.BucketOptions{Encryption: true})
	archive, err := NewArchiveStore(b)
	if err != nil {
		t.Fatal(err)
	}
	if err = archive.CheckLock(context.Background()); !errors.Is(err, storage.ErrRejected) {
		t.Fatalf("check lock on a bucket without lock: %v", err)
	}
}

func TestStoresStayInTheTenantOfTheContext(t *testing.T) {
	b, _ := storagetest.NewBucket(t, storagetest.BucketOptions{Encryption: true})
	exports, err := NewExportStore(b)
	if err != nil {
		t.Fatal(err)
	}
	ctx, tenant := newTenantContext()
	_, other := newTenantContext()
	if err = exports.Put(ctx, other+"/export", strings.NewReader("x"), 1, "text/csv", ""); err == nil {
		t.Error("put under another tenant")
	}
	if err = exports.Put(context.Background(), tenant+"/export", strings.NewReader("x"), 1, "text/csv", ""); err == nil {
		t.Error("put without a tenant")
	}
}

func TestExportStorePutsAndRemoves(t *testing.T) {
	b, _ := storagetest.NewBucket(t, storagetest.BucketOptions{Encryption: true})
	exports, err := NewExportStore(b)
	if err != nil {
		t.Fatal(err)
	}
	if err = exports.CheckBucket(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, tenant := newTenantContext()
	key := tenant + "/" + ids.NewV7().String()
	digest := "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881"
	if err = exports.Put(ctx, key, strings.NewReader("x"), 1, "text/csv", digest); err != nil {
		t.Fatal(err)
	}
	if err = exports.Put(ctx, key, strings.NewReader("y"), 1, "text/csv", digest); !errors.Is(err, storage.ErrRejected) {
		t.Errorf("put with a wrong digest: %v", err)
	}
	if err = exports.Remove(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err = exports.Remove(ctx, key); err != nil {
		t.Errorf("remove of a removed export: %v", err)
	}
	if _, _, err = exports.Open(ctx, key); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("open of a removed export: %v", err)
	}
}

func TestConfigValidate(t *testing.T) {
	if err := (Config{ArchiveBucket: "kiroku-archive", ExportsBucket: "kiroku-exports"}).Validate(); err != nil {
		t.Fatal(err)
	}
	if (Config{}).IsConfigured() {
		t.Error("empty config is configured")
	}
	err := (Config{ArchiveBucket: "same-bucket", ExportsBucket: "same-bucket"}).Validate()
	if err == nil || !strings.Contains(err.Error(), "two buckets") {
		t.Errorf("one bucket for both: %v", err)
	}
}
