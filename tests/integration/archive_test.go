//go:build integration

package integration

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/minio/minio-go/v7"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/objectstore"
	auditpg "github.com/kumi-blocks/kiroku/internal/audit/adapters/postgres"
	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
)

// hashedFields are the keys of the canonical JSON of an entry (ADR 23 section 7).
var hashedFields = []string{
	"tenant_id", "chain", "seq", "event_id", "source", "kind", "action", "target_type", "target_id", "actor_id",
	"actor_type", "result", "error_code", "client_ip", "trace_id", "occurred_at", "recorded_at", "details",
}

// TestArchivePurgeAndExport archives two closed months under object lock, purges them from Postgres on the owner's
// role and still verifies the chain from its start through the manifest; then exports what is hot.
func TestArchivePurgeAndExport(t *testing.T) {
	objects := newObjectStore(t)
	k := startKiroku(t, options{objects: objects})
	tenant, other := newTenant(), newTenant()
	logger := slog.New(slog.DiscardHandler)
	threeMonthsAgo := domain.MonthStart(time.Now().UTC()).AddDate(0, -3, 0)
	execAdmin(t, "SELECT kiroku_kiroku.ensure_entry_partitions($1, 3)", threeMonthsAgo)

	clk := clock.NewFake(threeMonthsAgo.Add(24 * time.Hour))
	archived := k.recordChanges(tenant, clk, 2, time.Hour)
	clk.Set(threeMonthsAgo.AddDate(0, 1, 0).Add(24 * time.Hour))
	archived = append(archived, k.recordChanges(tenant, clk, 2, time.Hour)...)
	k.recordChanges(tenant, newFakeNow(), 1, time.Second)
	tenDaysAgo := clock.NewFake(time.Now().Add(-10 * 24 * time.Hour))
	k.recordAccess(tenant, tenDaysAgo)
	k.recordAccess(other, tenDaysAgo)
	k.callJSON(tenant, http.MethodPut, "/kiroku/v1/settings", map[string]any{"change_hot_days": 30, "access_hot_days": 1}, http.StatusOK, nil)

	ctx := tenancy.WithTenant(context.Background(), tenant)
	store := k.store()
	archive := command.NewArchiveMonths(command.ArchiveMonthsDeps{
		UnitOfWork: store, Archives: store, Checkpoints: store, Settings: store, Objects: objects, Clock: clock.System(), Logger: logger,
	})
	if err := archive.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	manifests := readManifests(t, objects, tenant)
	if len(manifests) != 2 || manifests[0].FirstPrevHash != domain.GenesisHash || manifests[1].FirstPrevHash != manifests[0].LastHash ||
		manifests[1].LastHash != archived[3].RecordHash || manifests[0].Count != 2 || manifests[1].Count != 2 {
		t.Fatalf("manifests = %+v", manifests)
	}
	for _, m := range manifests {
		checkArchiveObject(t, objects, m)
		checkLocked(t, m.Object)
	}

	checkPurge(t, k, tenant, other, manifests[1].LastHash)
	if err := command.NewMaintainPartitions(auditpg.NewPartitions(openPool(t, adminURL), "kiroku_kiroku"), clock.System(), logger).Execute(context.Background()); err != nil {
		t.Fatal(err)
	}
	var partition *string
	queryAdmin(t, &partition, "SELECT to_regclass('kiroku_kiroku.entries_' || to_char($1::timestamptz AT TIME ZONE 'UTC', 'YYYY_MM'))::text", threeMonthsAgo)
	if partition != nil {
		t.Fatalf("the emptied partition %s was not dropped", *partition)
	}
	checkExports(t, k, tenant, objects)
}

// checkPurge purges the tenant on the owner's role, a superuser here, which row level security does not hold: the
// other tenant's old accesses stay. The chain still verifies from its start through the archive.
func checkPurge(t *testing.T, k *kiroku, tenant, other tenancy.Tenant, archivedLastHash string) {
	t.Helper()
	ctx := tenancy.WithTenant(context.Background(), tenant)
	ownerStore := auditpg.NewStore(openDB(t, adminURL, baseSchema))
	if err := command.NewPurgeExpired(ownerStore, ownerStore, clock.System(), slog.New(slog.DiscardHandler)).Execute(ctx); err != nil {
		t.Fatal(err)
	}
	var left, otherLeft int
	queryAdmin(t, &left, "SELECT count(*) FROM kiroku_kiroku.entries WHERE tenant_id = $1", tenant.ID)
	queryAdmin(t, &otherLeft, "SELECT count(*) FROM kiroku_kiroku.entries WHERE tenant_id = $1", other.ID)
	if left != 2 || otherLeft != 1 {
		t.Fatalf("after the purge the tenant keeps %d entries (want the hot change and the settings change), the other %d (want 1)", left, otherLeft)
	}
	result := k.verify(tenant, domain.ChainChange)
	if !result.OK || result.Anchor != domain.AnchorArchive || result.Archive == nil || result.Archive.LastHash != archivedLastHash {
		t.Fatalf("verify after the purge = %+v", result)
	}
	if access := k.verify(tenant, domain.ChainAccess); !access.OK {
		t.Fatalf("an access chain whose entries all expired = %+v", access)
	}
}

func checkExports(t *testing.T, k *kiroku, tenant tenancy.Tenant, objects domain.ObjectStore) {
	t.Helper()
	ctx := tenancy.WithTenant(context.Background(), tenant)
	store := k.store()
	run := command.NewRunExports(command.RunExportsDeps{UnitOfWork: store, Exports: store, Entries: store, Objects: objects, Clock: clock.System(), Logger: slog.New(slog.DiscardHandler)})
	var ndjson, csv httpapi.Export
	k.callJSON(tenant, http.MethodPost, "/kiroku/v1/exports", map[string]any{"format": "ndjson"}, http.StatusAccepted, &ndjson)
	k.callJSON(tenant, http.MethodPost, "/kiroku/v1/exports", map[string]any{"format": "csv", "kind": "change"}, http.StatusAccepted, &csv)
	if ndjson.Status != domain.ExportPending {
		t.Fatalf("export = %+v", ndjson)
	}
	if resp := k.call(tenant, http.MethodGet, "/kiroku/v1/exports/"+ndjson.ID+"/content", nil); resp.status != http.StatusConflict {
		t.Fatalf("content of a pending export: status %d", resp.status)
	}
	if err := run.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/exports/"+ndjson.ID, nil, http.StatusOK, &ndjson)
	if ndjson.Status != domain.ExportReady || ndjson.EntryCount != 2 {
		t.Fatalf("export = %+v", ndjson)
	}
	resp := k.call(tenant, http.MethodGet, "/kiroku/v1/exports/"+ndjson.ID+"/content", nil)
	if resp.status != http.StatusOK || resp.header.Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("content: %d %v", resp.status, resp.header)
	}
	want := map[string]bool{}
	for _, e := range k.listEntries(tenant, "") {
		want[e.Integrity.RecordHash] = true
	}
	scanner := bufio.NewScanner(bytes.NewReader(resp.body))
	lines := 0
	for scanner.Scan() {
		var doc domain.EntryDocument
		if err := json.Unmarshal(scanner.Bytes(), &doc); err != nil {
			t.Fatal(err)
		}
		if !want[doc.Integrity.RecordHash] {
			t.Fatalf("exported entry %s is not in the trail", doc.ID)
		}
		lines++
	}
	if lines != len(want) {
		t.Fatalf("exported %d lines, the trail has %d entries", lines, len(want))
	}
	csvBody := k.call(tenant, http.MethodGet, "/kiroku/v1/exports/"+csv.ID+"/content", nil).body
	rows := strings.Split(strings.TrimSpace(string(csvBody)), "\n")
	if len(rows) != 3 || !strings.HasPrefix(rows[0], "id,") {
		t.Fatalf("csv = %q", csvBody)
	}
}

func newObjectStore(t *testing.T) *objectstore.Store {
	t.Helper()
	store, err := objectstore.New(objectsCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.CheckObjectLock(context.Background()); err != nil {
		t.Fatal(err)
	}
	return store
}

// recordAccess appends an access entry for tenant at clk's time, as the access consumer does.
func (k *kiroku) recordAccess(tenant tenancy.Tenant, clk clock.Clock) {
	k.t.Helper()
	ctx := tenancy.WithTenant(context.Background(), tenant)
	record := domain.AccessRecord{Attributes: map[string]any{
		domain.AttrAuditMark: "access", domain.AttrAccessID: ids.NewV7().String(), domain.AttrProduct: "kura",
		domain.AttrTenantID: tenant.ID.String(), domain.AttrSubject: "user-1", domain.AttrRoute: "listAccounts",
		domain.AttrMethod: "GET", domain.AttrPath: "/kura/v1/accounts", domain.AttrStatus: int64(200),
	}, Time: clk.Now()}
	if _, err := command.NewIngestAccess(k.newRecorder(clk), clk).Execute(ctx, record); err != nil {
		k.t.Fatal(err)
	}
}

func readManifests(t *testing.T, objects domain.ObjectStore, tenant tenancy.Tenant) []domain.Manifest {
	t.Helper()
	rows, err := openPool(t, adminURL).Query(context.Background(), "SELECT manifest_key FROM kiroku_kiroku.archives WHERE tenant_id = $1 ORDER BY first_seq", tenant.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []domain.Manifest
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		var m domain.Manifest
		if err = json.Unmarshal(readObject(t, objects, key), &m); err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
	return out
}

func readObject(t *testing.T, objects domain.ObjectStore, key string) []byte {
	t.Helper()
	body, _, err := objects.Open(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	raw, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// checkArchiveObject verifies a month the way an auditor would, without Kiroku's code: the checksum of the object,
// then every hash and link from the manifest's first prev_hash.
func checkArchiveObject(t *testing.T, objects domain.ObjectStore, m domain.Manifest) {
	t.Helper()
	raw := readObject(t, objects, m.Object)
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != m.SHA256 {
		t.Fatalf("%s: checksum differs from the manifest", m.Object)
	}
	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(gz)
	dec.UseNumber()
	prev, count := m.FirstPrevHash, int64(0)
	for dec.More() {
		var line map[string]any
		if err := dec.Decode(&line); err != nil {
			t.Fatal(err)
		}
		hashed := map[string]any{}
		for _, field := range hashedFields {
			hashed[field] = line[field]
		}
		canonical, err := domain.BuildCanonicalJSON(hashed)
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.New()
		h.Write([]byte("kiroku.v1\n" + prev + "\n"))
		h.Write(canonical)
		h.Write([]byte("\n" + line["data_hash"].(string)))
		if got := hex.EncodeToString(h.Sum(nil)); line["prev_hash"] != prev || got != line["record_hash"] {
			t.Fatalf("%s: line %v does not verify", m.Object, line["seq"])
		}
		prev, count = line["record_hash"].(string), count+1
	}
	if prev != m.LastHash || count != m.Count {
		t.Fatalf("%s: last hash or count differ from the manifest", m.Object)
	}
}

// checkLocked asks MinIO to delete the archived version: COMPLIANCE retention refuses it, even to the root user.
func checkLocked(t *testing.T, key string) {
	t.Helper()
	client, err := newMinioClient(objectsCfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	info, err := client.StatObject(ctx, archiveBucket, key, minio.StatObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mode, until, err := client.GetObjectRetention(ctx, archiveBucket, key, info.VersionID)
	if err != nil || mode == nil || *mode != minio.Compliance || until == nil || until.Before(time.Now().AddDate(4, 0, 0)) {
		t.Fatalf("%s: retention %v until %v, err %v", key, mode, until, err)
	}
	err = client.RemoveObject(ctx, archiveBucket, key, minio.RemoveObjectOptions{VersionID: info.VersionID, GovernanceBypass: true})
	if err == nil {
		t.Fatalf("%s: the locked version was deleted", key)
	}
}
