package eventsapi

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-events/go/dlq"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	auditkafka "github.com/kumi-blocks/kiroku/internal/audit/adapters/kafka"
	"github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

var errDatabaseDown = errors.New("database down")

func isDatabaseDown(err error) bool { return errors.Is(err, errDatabaseDown) }

// newAccessBatch is one message with an access per route, and its log records in the same order.
func newAccessBatch(t *testing.T, tenantID ids.UUID, routes ...string) *kgo.Record {
	t.Helper()
	records := make([]string, 0, len(routes))
	for _, route := range routes {
		record := buildAccessMessage(t, tenantID, time.Now())
		items, err := DecodeAccessRecords(record.Value)
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, strings.Replace(string(items[0].Raw), "listUsers", route, 1))
	}
	return &kgo.Record{Topic: AccessTopic, Value: []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[` + strings.Join(records, ",") + `]}]}]}`)}
}

type quarantineTest struct {
	*offPeriod
	group string
	seeds []string
	logs  *bytes.Buffer
}

// startQuarantineTest puts the records in the topic of a broker that creates no topic by itself.
func startQuarantineTest(t *testing.T, p *offPeriod, group, topic string, records ...*kgo.Record) *quarantineTest {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	q := &quarantineTest{offPeriod: p, group: group, seeds: cluster.ListenAddrs(), logs: &bytes.Buffer{}}
	client, err := kgo.NewClient(kgo.SeedBrokers(q.seeds...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err = auditkafka.EnsureGroupTopics(context.Background(), client, 1, q.group); err != nil {
		t.Fatal(err)
	}
	if err = client.ProduceSync(context.Background(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	return q
}

func (q *quarantineTest) runAccesses(t *testing.T) {
	t.Helper()
	clk := clock.System()
	logger := slog.New(slog.NewTextHandler(q.logs, nil))
	c, err := NewAccessConsumer(AccessConfig{
		Group: q.group, Brokers: q.seeds, Admit: q.trail.AdmitsAccess, Extension: tenants.Extension, WaitReady: returnReady, Logger: logger,
	}, consumer.NewPatientDeduper(q.inbox, isDatabaseDown, logger), command.NewIngestAccess(newMemoryRecorder(q.store, clk), clk))
	if err != nil {
		t.Fatal(err)
	}
	runConsumer(t, c.Run)
}

func runConsumer(t *testing.T, run func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

func waitForActions(t *testing.T, recorded <-chan string, want ...string) {
	t.Helper()
	for _, action := range want {
		select {
		case got := <-recorded:
			if got != action {
				t.Fatalf("recorded %s, want %s", got, action)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("%s was never recorded", action)
		}
	}
}

func (q *quarantineTest) openTool(t *testing.T) *dlq.Tool {
	t.Helper()
	tool, err := dlq.New(q.seeds)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tool.Close)
	return tool
}

// TestTheTrailGoesOnAfterAnAccessItCannotRecord sends bad accesses of every kind between good ones, in the same message
// and in others, and then replays the one the database refused.
func TestTheTrailGoesOnAfterAnAccessItCannotRecord(t *testing.T) {
	p := newOffPeriod(t)
	q := startQuarantineTest(t, p, domain.ConsumerAccess, AccessTopic,
		&kgo.Record{Topic: AccessTopic, Value: []byte("not json")},
		newAccessBatch(t, p.tenantID, "first", "refused", "second"),
		&kgo.Record{Topic: AccessTopic, Value: EncodeAccessRecord([]byte(`{"attributes":[{"key":"kumi.audit","value":{"intValue":"x"}}]}`))},
		&kgo.Record{Topic: AccessTopic, Value: EncodeAccessRecord([]byte(`{"attributes":[{"key":"kumi.audit","value":{"stringValue":"access"}}]}`))},
		newAccessBatch(t, p.tenantID, "third"))
	recorded := make(chan string, 10)
	refuse := true
	p.store.failInsert = func(e domain.Entry) error {
		if refuse && e.Action == "kagi.refused" {
			refuse = false
			return domain.ErrUnstorable
		}
		recorded <- e.Action
		return nil
	}
	q.runAccesses(t)
	waitForActions(t, recorded, "kagi.first", "kagi.second", "kagi.third")

	tool := q.openTool(t)
	entries, err := tool.List(context.Background(), q.group, 0)
	if err != nil || len(entries) != 4 {
		t.Fatalf("quarantine = %+v, %v", entries, err)
	}
	var refused dlq.Entry
	for _, e := range entries {
		if e.OriginTopic != AccessTopic || e.Attempts != "1" || e.Reason == "" {
			t.Errorf("quarantined = %+v", e)
		}
		if e.EventID != "" {
			refused = e
		}
	}
	if refused.TenantID != p.tenantID.String() || !strings.Contains(refused.Reason, domain.ErrUnstorable.Error()) {
		t.Fatalf("refused access = %+v", refused)
	}
	if n, err := tool.Replay(context.Background(), q.group, refused.EventID); err != nil || n != 1 {
		t.Fatalf("replayed %d, %v", n, err)
	}
	waitForActions(t, recorded, "kagi.refused")
}

// deadLetterLog keeps the dead letters a consumer writes without a broker.
type deadLetterLog struct{ records []*kgo.Record }

func (l *deadLetterLog) ProduceSync(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
	l.records = append(l.records, records...)
	return kgo.ProduceResults{{Record: records[0]}}
}

func newOfflineConsumer(t *testing.T, p *offPeriod, out *deadLetterLog, logger *slog.Logger) *AccessConsumer {
	t.Helper()
	c := newTestAccessConsumer(t, p, returnReady)
	c.deduper = consumer.NewPatientDeduper(p.inbox, isDatabaseDown, logger)
	c.deadLetters = consumer.NewDeadLetterWriter(domain.ConsumerAccess, out, logger)
	return c
}

func TestAnAccessWaitsForTheDatabaseAsLongAsItTakes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, out := newOffPeriod(t), &deadLetterLog{}
		c := newOfflineConsumer(t, p, out, slog.New(slog.DiscardHandler))
		started, tries := time.Now(), 0
		p.store.failInsert = func(domain.Entry) error {
			if tries++; time.Since(started) < 24*time.Hour {
				return errDatabaseDown
			}
			return nil
		}
		if err := c.processRecord(context.Background(), newAccessBatch(t, p.tenantID, "one", "two")); err != nil {
			t.Fatal(err)
		}
		if got := p.store.listActions(domain.ChainAccess); len(got) != 2 || len(out.records) != 0 || tries < 1000 {
			t.Fatalf("%d entries, %d quarantined, after %d tries", len(got), len(out.records), tries)
		}
		p.store.verify(t, domain.ChainAccess)
	})
}

func TestAnUnknownErrorGoesToTheQuarantineAfterAFewTries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, out := newOffPeriod(t), &deadLetterLog{}
		var logs bytes.Buffer
		c := newOfflineConsumer(t, p, out, slog.New(slog.NewTextHandler(&logs, nil)))
		tries := 0
		p.store.failInsert = func(e domain.Entry) error {
			if e.Action != "kagi.odd" {
				return nil
			}
			tries++
			return errors.New("nobody knows")
		}
		record := newAccessBatch(t, p.tenantID, "odd", "good")
		record.Partition, record.Offset = 2, 77
		if err := c.processRecord(context.Background(), record); err != nil {
			t.Fatal(err)
		}
		if got := p.store.listActions(domain.ChainAccess); len(got) != 1 || got[0] != "kagi.good" || tries != consumer.DefaultMaxAttempts {
			t.Fatalf("entries %v after %d tries", got, tries)
		}
		if len(out.records) != 1 || readRecordHeader(out.records[0], consumer.HeaderDeadLetterOffset) != "77" {
			t.Fatalf("quarantined = %+v", out.records)
		}
		if strings.Contains(string(out.records[0].Value), "good") || strings.Contains(logs.String(), "logRecords") {
			t.Fatal("the quarantine has the other access of the message, or the log has the message")
		}
	})
}

func TestShutdownWhileTheDatabaseIsDownCommitsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, out := newOffPeriod(t), &deadLetterLog{}
		c := newOfflineConsumer(t, p, out, slog.New(slog.DiscardHandler))
		p.store.failInsert = func(domain.Entry) error { return errDatabaseDown }
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := c.processRecord(ctx, newAccessBatch(t, p.tenantID, "one")); !errors.Is(err, context.DeadlineExceeded) || len(out.records) != 0 {
			t.Fatalf("err = %v, %d quarantined", err, len(out.records))
		}
	})
}

func TestAFactTheDatabaseRefusesIsTriedOnce(t *testing.T) {
	p := newOffPeriod(t)
	at := p.onAgain.Add(time.Hour)
	q := startQuarantineTest(t, p, ConsumerName, "kura.holder.v1", p.buildHolderFact(t, 1, "refused", at), p.buildHolderFact(t, 2, "active", at))
	recorded, refused := make(chan string, 1), false
	p.store.failInsert = func(e domain.Entry) error {
		if !refused {
			refused = true
			return domain.ErrUnstorable
		}
		recorded <- e.Action
		return nil
	}
	c, err := consumer.New(consumer.Config{
		Name: q.group, Brokers: q.seeds, Topics: []string{"kura.holder.v1"}, Tenants: tenancy.IDResolver{}, Logger: slog.New(slog.DiscardHandler),
	}, consumer.NewPatientDeduper(p.inbox, isDatabaseDown, slog.New(slog.DiscardHandler)), p.ingester.HandleEvent)
	if err != nil {
		t.Fatal(err)
	}
	runConsumer(t, c.Run)
	waitForActions(t, recorded, "kura.holder.updated")
	entries, err := q.openTool(t).List(context.Background(), q.group, 0)
	if err != nil || len(entries) != 1 || entries[0].Attempts != "1" {
		t.Fatalf("quarantine = %+v, %v", entries, err)
	}
}

func readRecordHeader(record *kgo.Record, key string) string {
	for _, h := range record.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
