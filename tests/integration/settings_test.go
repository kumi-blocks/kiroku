//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-auth/go/accessaudit"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
)

// TestReadPolicyReachesTheServices changes access_reads with PUT /settings: the relay publishes it on the compacted
// kiroku.settings.v1, the accessaudit watcher every service runs picks it up, and the recorder in front of the API
// follows it. The change itself is an entry with before and after.
func TestReadPolicyReachesTheServices(t *testing.T) {
	watcher, err := accessaudit.NewWatcher(accessaudit.WatcherConfig{
		Brokers: broker.Seeds, Topic: accessaudit.SettingsTopic, DefaultReads: accessaudit.ReadsSensitive, Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	tenant := newTenant()
	k := startKiroku(t, options{reads: watcher})
	k.startRelay(tenant)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = watcher.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	waitFor(t, "the watcher to catch up", func() bool { return watcher.Ready(ctx) == nil })

	checkReadPolicy(t, k, tenant, watcher)
	checkSettingsEntries(t, k, tenant)
	if resp := k.call(tenant, http.MethodPut, "/kiroku/v1/settings", map[string]any{"change_hot_days": 10}); resp.status != http.StatusBadRequest || !strings.Contains(string(resp.body), "body.change_hot_days") {
		t.Fatalf("under the floor: status %d %s", resp.status, resp.body)
	}
	checkStreamed(t, tenant, k)
}

func checkReadPolicy(t *testing.T, k *kiroku, tenant tenancy.Tenant, watcher *accessaudit.Watcher) {
	t.Helper()
	var settings httpapi.Settings
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/settings", nil, http.StatusOK, &settings)
	if settings.AccessReads != domain.ReadsSensitive || settings.Version != 0 || settings.ChangeHotDays != domain.DefaultChangeHotDays {
		t.Fatalf("defaults = %+v", settings)
	}
	k.listEntries(tenant, "")
	if got := k.accesses.takeRecords(tenant); len(got) != 1 {
		t.Fatalf("sensitive reads: %d access records, want the one of GET /entries", len(got))
	}
	k.callJSON(tenant, http.MethodPut, "/kiroku/v1/settings", map[string]any{"access_reads": "none"}, http.StatusOK, &settings)
	if settings.AccessReads != domain.ReadsNone || settings.Version != 1 {
		t.Fatalf("after the change = %+v", settings)
	}
	waitFor(t, "the watcher to see none", func() bool { return watcher.ReadPolicy(tenant.ID) == accessaudit.ReadsNone })
	k.accesses.takeRecords(tenant)
	k.listEntries(tenant, "")
	if got := k.accesses.takeRecords(tenant); len(got) != 0 {
		t.Fatalf("reads off: %d access records", len(got))
	}
	if resp := k.callWith(tenant, http.MethodGet, "/kiroku/v1/entries", nil, "kiroku:exports:write"); resp.status != http.StatusForbidden {
		t.Fatalf("status %d", resp.status)
	}
	if got := k.accesses.takeRecords(tenant); len(got) != 1 {
		t.Fatalf("a denial is recorded whatever the policy: %d records", len(got))
	}
	k.callJSON(tenant, http.MethodPut, "/kiroku/v1/settings", map[string]any{"access_reads": "all", "stream_kinds": []string{"change"}}, http.StatusOK, &settings)
	waitFor(t, "the watcher to see all", func() bool { return watcher.ReadPolicy(tenant.ID) == accessaudit.ReadsAll })
	k.accesses.takeRecords(tenant)
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/settings", nil, http.StatusOK, nil)
	if got := k.accesses.takeRecords(tenant); len(got) != 1 {
		t.Fatalf("all reads: %d access records for GET /settings", len(got))
	}
}

// checkSettingsEntries finds each settings change in the tenant's own trail, with before and after.
func checkSettingsEntries(t *testing.T, k *kiroku, tenant tenancy.Tenant) {
	t.Helper()
	changes := k.listEntries(tenant, "action=kiroku.settings.updated")
	if len(changes) != 2 {
		t.Fatalf("settings entries = %d, want 2", len(changes))
	}
	first := changes[0]
	if first.Integrity.Seq > changes[1].Integrity.Seq {
		first = changes[1]
	}
	if got := marshalJSON(t, first.Details["changes"]); got != `{"access_reads":{"after":"none","before":"sensitive"}}` {
		t.Fatalf("settings changes = %s", got)
	}
	if first.Source != domain.SourceKiroku || first.Actor.ID != "authtest-user" || first.Actor.Label != testActorName || first.ClientIP != requestIP {
		t.Fatalf("settings entry = %+v", first)
	}
}

// checkStreamed records a change after the tenant opted into the change stream and finds it on kiroku.entry.v1.
func checkStreamed(t *testing.T, tenant tenancy.Tenant, k *kiroku) {
	t.Helper()
	recorded := k.recordChanges(tenant, newFakeNow(), 1, time.Second)[0]
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...), kgo.ConsumeTopics(domain.EntryTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	for ctx.Err() == nil {
		for _, record := range client.PollFetches(ctx).Records() {
			event, err := cloudevent.ParseRecord(record)
			if err != nil || event.TenantID != tenant.ID {
				continue
			}
			var doc domain.EntryDocument
			if err = json.Unmarshal(event.Data, &doc); err != nil {
				t.Fatal(err)
			}
			if event.Type == domain.EntryRecordedType && doc.Integrity.RecordHash == recorded.RecordHash {
				return
			}
		}
	}
	t.Fatal("the change entry never reached kiroku.entry.v1")
}
