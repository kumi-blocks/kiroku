package eventsapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

func buildAccessMessage(t *testing.T, tenantID ids.UUID, times ...time.Time) *kgo.Record {
	t.Helper()
	records := make([]map[string]any, 0, len(times))
	for _, at := range times {
		attributes := make([]map[string]any, 0, 5)
		for key, value := range map[string]string{
			domain.AttrAuditMark: domain.AuditMarkAccess, domain.AttrAccessID: ids.NewV7().String(), domain.AttrTenantID: tenantID.String(),
			domain.AttrProduct: "kagi", domain.AttrRoute: "listUsers",
		} {
			attributes = append(attributes, map[string]any{"key": key, "value": map[string]any{"stringValue": value}})
		}
		records = append(records, map[string]any{"timeUnixNano": strconv.FormatInt(at.UnixNano(), 10), "attributes": attributes})
	}
	raw, err := json.Marshal(map[string]any{"resourceLogs": []any{map[string]any{"scopeLogs": []any{map[string]any{"logRecords": records}}}}})
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: AccessTopic, Value: raw}
}

func newTestAccessConsumer(t *testing.T, p *offPeriod, waitReady func(context.Context) error, opts ...kgo.Opt) *AccessConsumer {
	t.Helper()
	clk := clock.System()
	c, err := NewAccessConsumer(AccessConfig{
		Group: domain.ConsumerAccess, Brokers: []string{"localhost:1"}, Admit: p.trail.AdmitsAccess, Extension: tenants.Extension,
		WaitReady: waitReady, Logger: slog.New(slog.DiscardHandler), ClientOptions: opts,
	}, p.inbox, command.NewIngestAccess(newMemoryRecorder(p.store, clk), clk))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func returnReady(context.Context) error { return nil }

// TestAnAccessFromTheOffPeriodOpensNoTransaction covers Kagi and Kanri, which emit without knowing the switch.
func TestAnAccessFromTheOffPeriodOpensNoTransaction(t *testing.T) {
	p := newOffPeriod(t)
	c := newTestAccessConsumer(t, p, returnReady)
	ctx := context.Background()
	if err := c.processRecord(ctx, buildAccessMessage(t, p.tenantID, p.off, p.off.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if p.store.transactions != 0 {
		t.Fatalf("%d transactions for refused accesses", p.store.transactions)
	}
	mixed := buildAccessMessage(t, p.tenantID, p.off.Add(-time.Second), p.off, p.onAgain)
	for range 2 {
		if err := c.processRecord(ctx, mixed); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(p.store.listActions(domain.ChainAccess)); got != 2 || p.store.transactions != 4 {
		t.Fatalf("%d entries in %d transactions, want the 2 admitted ones, looked up again by the redelivery", got, p.store.transactions)
	}
	p.store.verify(t, domain.ChainAccess)
}

func TestTheAccessConsumerWaitsForTheRegistry(t *testing.T) {
	var dials atomic.Int64
	dialer := kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New("no broker")
	})
	loaded := make(chan struct{})
	c := newTestAccessConsumer(t, newOffPeriod(t), func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-loaded:
			return nil
		}
	}, dialer)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	time.Sleep(100 * time.Millisecond)
	if got := dials.Load(); got != 0 {
		t.Fatalf("%d connections before the registry loaded", got)
	}
	close(loaded)
	for deadline := time.Now().Add(5 * time.Second); dials.Load() == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no connection after the registry loaded")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTheAccessConsumerEndsWhenTheRegistryNeverLoads(t *testing.T) {
	broken := errors.New("registry broke")
	c := newTestAccessConsumer(t, newOffPeriod(t), func(context.Context) error { return broken })
	if err := c.Run(context.Background()); !errors.Is(err, broken) {
		t.Fatalf("run = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c = newTestAccessConsumer(t, newOffPeriod(t), func(ctx context.Context) error { return ctx.Err() })
	if err := c.Run(ctx); err != nil {
		t.Fatalf("shutdown while waiting = %v", err)
	}
}

func TestTheAccessConsumerNeedsItsAdmission(t *testing.T) {
	p := newOffPeriod(t)
	valid := AccessConfig{
		Group: "g", Brokers: []string{"localhost:1"}, Admit: p.trail.AdmitsAccess, Extension: tenants.Extension, WaitReady: returnReady,
	}
	ingest := command.NewIngestAccess(nil, clock.System())
	for name, change := range map[string]func(*AccessConfig){
		"admit": func(c *AccessConfig) { c.Admit = nil }, "extension": func(c *AccessConfig) { c.Extension = "" },
		"wait": func(c *AccessConfig) { c.WaitReady = nil },
	} {
		cfg := valid
		change(&cfg)
		if _, err := NewAccessConsumer(cfg, p.inbox, ingest); err == nil {
			t.Errorf("a consumer without %s was built", name)
		}
	}
}
