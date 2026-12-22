package bootstrap

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/objectstore"
	"github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
)

func buildValidConfig() Config {
	return Config{
		KafkaBrokers: []string{"localhost:9092"}, KafkaReplication: 1, Schema: "kiroku",
		Database:               postgres.Config{URL: "postgres://app@db/kiroku"},
		JobsDatabaseURL:        "postgres://jobs@db/kiroku",
		MaintenanceDatabaseURL: "postgres://owner@db/kiroku",
		TenantScanInterval:     time.Second, IdleInterval: time.Second, RelayInterval: time.Second, CheckpointInterval: time.Second,
		ArchiveInterval: time.Second, ExportInterval: time.Second, RetentionInterval: time.Second,
		Storage: objectstore.Config{ArchiveBucket: "kiroku-archive", ExportsBucket: "kiroku-exports"},
	}
}

func TestCheckConfig(t *testing.T) {
	if err := CheckConfig(buildValidConfig()); err != nil {
		t.Fatal(err)
	}
	bad := buildValidConfig()
	bad.Schema = "Bad-Schema"
	bad.RelayInterval, bad.IdleInterval = 0, 0
	bad.Storage = objectstore.Config{ArchiveBucket: "Kiroku_Archive", ExportsBucket: "Kiroku_Archive"}
	err := CheckConfig(bad)
	for _, want := range []string{"DATABASE_SCHEMA", "KIROKU_RELAY_INTERVAL", "KIROKU_IDLE_INTERVAL", "KIROKU_ARCHIVE_BUCKET:", "KIROKU_EXPORTS_BUCKET:", "must be two buckets"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want it to name %s", err, want)
		}
	}
}

func TestCheckWorkerConfig(t *testing.T) {
	all, err := ParseWorkers([]string{"ingest", "access", "relay", "checkpoint", "archive", "export", "retention"})
	if err != nil {
		t.Fatal(err)
	}
	if err = checkWorkerConfig(buildValidConfig(), all); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*Config){
		"KAFKA_BROKERS":                   func(c *Config) { c.KafkaBrokers = nil },
		"KIROKU_JOBS_DATABASE_URL is":     func(c *Config) { c.JobsDatabaseURL = "" },
		"a role of its own":               func(c *Config) { c.JobsDatabaseURL = c.Database.URL },
		"KIROKU_MAINTENANCE_DATABASE_URL": func(c *Config) { c.MaintenanceDatabaseURL = "" },
		"must be the owner":               func(c *Config) { c.MaintenanceDatabaseURL = c.JobsDatabaseURL },
	}
	for want, mutate := range cases {
		cfg := buildValidConfig()
		mutate(&cfg)
		if err := checkWorkerConfig(cfg, all); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want %q", err, want)
		}
	}
	apiOnly := buildValidConfig()
	apiOnly.KafkaBrokers, apiOnly.JobsDatabaseURL, apiOnly.MaintenanceDatabaseURL = nil, "", ""
	if err := checkWorkerConfig(apiOnly, Workers{}); err != nil {
		t.Fatalf("no worker needs nothing: %v", err)
	}
}

func TestParseWorkers(t *testing.T) {
	w, err := ParseWorkers([]string{"ingest", " access"})
	if err != nil || !w.Ingest || !w.Access || w.Relay || w.goesThroughTenants() {
		t.Fatalf("w = %+v, err = %v", w, err)
	}
	if _, err = ParseWorkers([]string{"dispatch"}); err == nil {
		t.Fatal("dispatch is not a kiroku worker")
	}
	if _, err = ParseWorkers(nil); err == nil {
		t.Fatal("no worker named")
	}
}

// TestTheDevTenantsFileIsWhatEncodeFileWrites keeps the file in the bytes a license hashes (ADR 39).
func TestTheDevTenantsFileIsWhatEncodeFileWrites(t *testing.T) {
	raw, err := os.ReadFile("../../../config/tenants.json")
	if err != nil {
		t.Fatal(err)
	}
	records, err := registry.ParseFile(raw)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := registry.EncodeFile(records)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, encoded) {
		t.Fatalf("config/tenants.json is not in the format of EncodeFile, want:\n%s", encoded)
	}
	for _, rec := range records {
		if !rec.Extensions[tenants.Extension].AlwaysOn {
			t.Errorf("tenant %s does not have the trail on", rec.TenantID)
		}
	}
}
