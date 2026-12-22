//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-events/go/dlq"
	"github.com/kumi-blocks/libs/kumi-events/go/inbox"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/outagetest"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	auditpg "github.com/kumi-blocks/kiroku/internal/audit/adapters/postgres"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/eventsapi"
)

// newLongText is hex of random bytes, which Postgres cannot compress into an index row.
func newLongText(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 8000)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(raw)
}

// TestADenialOfAnyPathIsRecorded sends denied requests with paths Postgres does not store as they are, through the
// recorder of kumi-auth, and an ordinary one after them.
func TestADenialOfAnyPathIsRecorded(t *testing.T) {
	k := startKiroku(t, options{})
	tenant := newTenant()
	long := newLongText(t)
	paths := []string{"%00", "a%FFb", long, "ordinary"}
	for _, path := range paths {
		if resp := k.callWith(tenant, http.MethodGet, "/kiroku/v1/entries/"+path, nil, "kiroku:other:read"); resp.status != http.StatusForbidden {
			t.Fatalf("status = %d", resp.status)
		}
	}
	shipAccesses(t, k.accesses.takeRecords(tenant), newTraceID())
	entries := k.waitForEntries(tenant, "kind=access", len(paths))
	for i, want := range []string{"/kiroku/v1/entries/%00", "/kiroku/v1/entries/a%FFb", "/kiroku/v1/entries/" + long[:900], "/kiroku/v1/entries/ordinary"} {
		if got := entries[i].Target.ID; !strings.HasPrefix(got, want) || len(got) > 1024 {
			t.Errorf("target of %d = %.80q", i, got)
		}
		if got := entries[i].Details["route_pattern"]; got != "/kiroku/v1/entries/{entry_id}" {
			t.Errorf("route pattern = %v", got)
		}
	}
	if result := k.verify(tenant, domain.ChainAccess); !result.OK || result.Checked != int64(len(paths)) {
		t.Fatalf("verify = %+v", result)
	}
}

// buildRawAccess is an access as a producer that cleans nothing would send it.
func buildRawAccess(tenant tenancy.Tenant, product, path string) *slog.Record {
	r := slog.NewRecord(time.Now(), slog.LevelInfo, "access", 0)
	r.AddAttrs(
		slog.String(domain.AttrAuditMark, domain.AuditMarkAccess), slog.String(domain.AttrAccessID, ids.NewV7().String()),
		slog.String(domain.AttrTenantID, tenant.ID.String()), slog.String(domain.AttrProduct, product), slog.String(domain.AttrRoute, "getEntry"),
		slog.String(domain.AttrPath, path), slog.String(domain.AttrSubject, path), slog.String(domain.AttrMethod, path),
		slog.String(domain.AttrClientIP, path), slog.String(domain.AttrErrorCode, path), slog.Int(domain.AttrStatus, http.StatusForbidden),
	)
	return &r
}

// TestTheTrailDoesNotTrustTheProducer sends accesses nobody cleaned, one without a tenant and an ordinary one of another
// tenant, last.
func TestTheTrailDoesNotTrustTheProducer(t *testing.T) {
	k := startKiroku(t, options{})
	tenant, other := newTenant(), newTenant()
	long := newLongText(t)
	raw := []slog.Record{
		*buildRawAccess(tenant, "kura", "/x/\x00"), *buildRawAccess(tenant, "kura", "/x/\xff"), *buildRawAccess(tenant, "kura", "/x/"+long),
		*buildRawAccess(tenant, long, "/x/long-product"), *buildRawAccess(tenancy.Tenant{}, "kura", "/x/no-tenant"),
	}
	shipAccesses(t, raw, newTraceID())
	produce(t, &kgo.Record{Topic: eventsapi.AccessTopic, Value: []byte("not json")})
	shipAccesses(t, []slog.Record{*buildRawAccess(other, "kura", "/x/ordinary")}, newTraceID())

	k.waitForEntries(other, "kind=access", 1)
	if entries := k.waitForEntries(tenant, "kind=access", 4); len(entries) != 4 {
		t.Fatalf("%d entries", len(entries))
	}
	if result := k.verify(tenant, domain.ChainAccess); !result.OK || result.Checked != 4 {
		t.Fatalf("verify = %+v", result)
	}
	for _, e := range k.waitForQuarantined(k.cfg.AccessGroup(), 2) {
		if e.TenantID == tenant.ID.String() || e.TenantID == other.ID.String() {
			t.Errorf("quarantined an access the trail can keep: %+v", e)
		}
	}
}

// waitForQuarantined waits for at least count entries in the dead letter topic of the group, each put there at the first
// try. The group is new, so it also reads what other tests left in the topics.
func (k *kiroku) waitForQuarantined(group string, count int) []dlq.Entry {
	k.t.Helper()
	tool, err := dlq.New(broker.Seeds)
	if err != nil {
		k.t.Fatal(err)
	}
	defer tool.Close()
	var entries []dlq.Entry
	waitFor(k.t, "the quarantine of "+group, func() bool {
		entries, err = tool.List(context.Background(), group, 0)
		return err == nil && len(entries) >= count
	})
	for _, e := range entries {
		if e.Attempts != "1" || e.Reason == "" {
			k.t.Errorf("quarantined = %+v", e)
		}
	}
	return entries
}

// TestAFactPostgresRefusesLeavesTheOthers sends facts with NUL characters, which are recorded without them, one with a
// number over the range of jsonb, which is not, and an ordinary one of the same transaction.
func TestAFactPostgresRefusesLeavesTheOthers(t *testing.T) {
	k := startKiroku(t, options{})
	tenant := newTenant()
	audit := newKagiFact(t, tenant, auditfact.Fact{
		ID: ids.NewV7(), Action: "app.updated", TargetType: "app", TargetID: "app\x00", Result: auditfact.ResultSuccess, OccurredAt: time.Now().UTC(),
		Details: map[string]any{"name\x00": "a\x00b"},
	})
	refused := newKuraFact("kura.transaction.created.v1", "transaction", "tx", 2, `{"id":"tx","amount":1e200000}`)
	publish(t, tenant, "/kagi", audit)
	publish(t, tenant, "/kura",
		newKuraFact("kura.transaction.created.v1", "transaction", "tx", 1, `{"id":"tx","status":"a\u0000b"}`), refused,
		newKuraFact("kura.transaction.created.v1", "transaction", "tx", 3, `{"id":"tx","status":"posted"}`))
	if entries := k.waitForEntries(tenant, "kind=change", 3); len(entries) != 3 {
		t.Fatalf("%d entries", len(entries))
	}
	mine := slices.DeleteFunc(k.waitForQuarantined(k.cfg.IngestGroup(), 1), func(e dlq.Entry) bool { return e.TenantID != tenant.ID.String() })
	if len(mine) != 1 || mine[0].EventID != refused.id.String() || !strings.Contains(mine[0].Reason, domain.ErrUnstorable.Error()) {
		t.Fatalf("quarantined = %+v", mine)
	}
	if result := k.verify(tenant, domain.ChainChange); !result.OK || result.Checked != 3 {
		t.Fatalf("verify = %+v", result)
	}
}

// TestTheTrailOutlivesAnOutageOfTheDatabase cuts the database for longer than the tries of an unknown error take.
func TestTheTrailOutlivesAnOutageOfTheDatabase(t *testing.T) {
	const outage = 8 * time.Second
	proxy, proxiedURL := outagetest.StartForURL(t, appURL)
	k := startKiroku(t, options{databaseURL: proxiedURL})
	tenant := newTenant()
	publish(t, tenant, "/kura", newKuraFact("kura.transaction.created.v1", "transaction", "tx", 1, `{"id":"tx","status":"pending"}`))
	k.waitForEntries(tenant, "kind=change", 1)
	k.accesses.takeRecords(tenant)
	for range 2 {
		if resp := k.callWith(tenant, http.MethodGet, "/kiroku/v1/entries/any", nil, "kiroku:other:read"); resp.status != http.StatusForbidden {
			t.Fatalf("status = %d", resp.status)
		}
	}

	proxy.Cut()
	publish(t, tenant, "/kura",
		newKuraFact("kura.transaction.created.v1", "transaction", "tx", 2, `{"id":"tx","status":"posted"}`),
		newKuraFact("kura.transaction.created.v1", "transaction", "tx", 3, `{"id":"tx","status":"reversed"}`))
	shipAccesses(t, k.accesses.takeRecords(tenant), newTraceID())
	time.Sleep(outage)
	proxy.Restore()

	k.waitForEntries(tenant, "kind=change", 3)
	k.waitForEntries(tenant, "kind=access", 2)
	for _, group := range []string{k.cfg.IngestGroup(), k.cfg.AccessGroup()} {
		mine := slices.DeleteFunc(k.waitForQuarantined(group, 0), func(e dlq.Entry) bool { return e.TenantID != tenant.ID.String() })
		if len(mine) != 0 {
			t.Errorf("%s quarantined = %+v", group, mine)
		}
	}
	if result := k.verify(tenant, domain.ChainChange); !result.OK || result.Checked != 3 {
		t.Fatalf("verify = %+v", result)
	}
}

// TestAReplayedFactIsRecorded has the table refuse one fact until an operator replays it from the quarantine, as after
// the fix of a constraint.
func TestAReplayedFactIsRecorded(t *testing.T) {
	k := startKiroku(t, options{})
	tenant := newTenant()
	execAdmin(t, "ALTER TABLE kiroku_kiroku.entries ADD CONSTRAINT replay_test CHECK (target_id <> 'replayed') NOT VALID")
	t.Cleanup(func() { execAdmin(t, "ALTER TABLE kiroku_kiroku.entries DROP CONSTRAINT IF EXISTS replay_test") })
	refused := newKuraFact("kura.transaction.created.v1", "transaction", "replayed", 1, `{"id":"replayed"}`)
	publish(t, tenant, "/kura", refused, newKuraFact("kura.transaction.created.v1", "transaction", "tx", 1, `{"id":"tx"}`))
	k.waitForEntries(tenant, "kind=change", 1)
	k.waitForQuarantined(k.cfg.IngestGroup(), 1)

	execAdmin(t, "ALTER TABLE kiroku_kiroku.entries DROP CONSTRAINT replay_test")
	tool, err := dlq.New(broker.Seeds)
	if err != nil {
		t.Fatal(err)
	}
	defer tool.Close()
	for range 2 {
		if n, err := tool.Replay(context.Background(), k.cfg.IngestGroup(), refused.id.String()); err != nil || n != 1 {
			t.Fatalf("replayed %d, %v", n, err)
		}
		if entries := k.waitForEntries(tenant, "kind=change", 2); len(entries) != 2 {
			t.Fatalf("%d entries", len(entries))
		}
	}
	if result := k.verify(tenant, domain.ChainChange); !result.OK || result.Checked != 2 {
		t.Fatalf("verify = %+v", result)
	}
}

// TestTheGroupTopicsHaveTheirRetention reads from the broker what Kiroku asked for at the start.
func TestTheGroupTopicsHaveTheirRetention(t *testing.T) {
	k := startKiroku(t, options{})
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	day := 24 * time.Hour
	for _, group := range []string{k.cfg.IngestGroup(), k.cfg.AccessGroup()} {
		for name, retention := range map[string]time.Duration{consumer.BuildRetryTopic(group): 7 * day, consumer.BuildDeadLetterTopic(group): 30 * day} {
			configs, err := kadm.NewClient(client).DescribeTopicConfigs(context.Background(), name)
			if err != nil {
				t.Fatal(err)
			}
			got := map[string]string{}
			for _, c := range configs[0].Configs {
				got[c.Key] = c.MaybeValue()
			}
			if want := strconv.FormatInt(retention.Milliseconds(), 10); configs[0].Err != nil || got["cleanup.policy"] != "delete" || got["retention.ms"] != want {
				t.Errorf("%s: policy %q, retention %q, want delete and %s (%v)", name, got["cleanup.policy"], got["retention.ms"], want, configs[0].Err)
			}
		}
	}
}

// TestPostgresSaysWhatItRefuses writes past the cleaning of the domain, to hold the classification against the server.
func TestPostgresSaysWhatItRefuses(t *testing.T) {
	k := startKiroku(t, options{})
	ctx := tenancy.WithTenant(context.Background(), newTenant())
	long := newLongText(t)
	for name, tc := range map[string]struct {
		change     func(e *domain.Entry)
		unstorable bool
	}{
		"nul in text":   {func(e *domain.Entry) { e.TargetID = "a\x00" }, true},
		"invalid utf-8": {func(e *domain.Entry) { e.TargetID = "a\xff" }, true},
		"nul in jsonb":  {func(e *domain.Entry) { e.Details = map[string]any{"a": "\x00"} }, true},
		"long target":   {func(e *domain.Entry) { e.TargetID = long }, true},
		"long action":   {func(e *domain.Entry) { e.Action = long }, true},
		"no partition":  {func(e *domain.Entry) { e.RecordedAt = e.RecordedAt.AddDate(50, 0, 0) }, false},
	} {
		t.Run(name, func(t *testing.T) {
			tenant, _ := tenancy.FromContext(ctx)
			entry, err := domain.BuildEntry(ids.NewV7(), tenant.ID, domain.ChainHead{Chain: domain.ChainAccess}, domain.Draft{
				EventID: ids.NewV7(), Source: "kura", Kind: domain.KindAccess, Action: "kura.getAccount", Result: domain.ResultFailure,
				OccurredAt: time.Now(), DataHash: domain.ComputeDataHash(nil),
			}, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			tc.change(&entry)
			err = auditpg.NewStore(k.db).InsertEntry(ctx, entry)
			if err == nil || errors.Is(err, domain.ErrUnstorable) != tc.unstorable || inbox.IsPassing(err) == tc.unstorable {
				t.Fatalf("err = %v", err)
			}
		})
	}
}
