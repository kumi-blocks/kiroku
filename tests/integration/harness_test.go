//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kumi-blocks/libs/kumi-auth/go/accessaudit"
	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-events/go/relay"
	"github.com/kumi-blocks/libs/kumi-openapi/go/apierr"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/authtest"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	auditkafka "github.com/kumi-blocks/kiroku/internal/audit/adapters/kafka"
	auditpg "github.com/kumi-blocks/kiroku/internal/audit/adapters/postgres"
	audittenants "github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/eventsapi"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
	"github.com/kumi-blocks/kiroku/internal/platform/bootstrap"
	"github.com/kumi-blocks/kiroku/internal/platform/httpkit"
)

const (
	loopTick    = 100 * time.Millisecond
	waitTimeout = 30 * time.Second

	testActorName = "Bia Lima"
	// requestIP is the address httptest gives to every request.
	requestIP = "192.0.2.1"
)

var allScopes = []string{"kiroku:audit:read", "kiroku:audit:verify", "kiroku:exports:write", "kiroku:settings:write"}

type kiroku struct {
	t        *testing.T
	cfg      bootstrap.Config
	base     string
	db       *postgres.DB
	jobs     *postgres.DB
	exports  domain.ExportStore
	signer   domain.CheckpointSigner
	router   http.Handler
	recorder *apierr.Recorder
	accesses *accessLog
	source   bootstrap.TenantSource
	// queries counts the statements of the API's role, which the consumers share.
	queries *queryCounter
}

type options struct {
	// databaseURL is how the API and the consumers reach the database, by default appURL.
	databaseURL string

	base    string
	source  *bootstrap.TenantSource
	exports domain.ExportStore
	signer  domain.CheckpointSigner
	reads   accessaudit.PolicySource
}

// startKiroku runs the API, the fact ingest, the directory and the access consumer on the API's role and the schema under
// opts.base; the loops of the jobs role start per test.
func startKiroku(t *testing.T, opts options) *kiroku {
	t.Helper()
	if opts.base == "" {
		opts.base = baseSchema
	}
	if opts.databaseURL == "" {
		opts.databaseURL = appURL
	}
	if opts.source == nil {
		opts.source = &bootstrap.TenantSource{
			Registry: tenants.Registry, Trail: audittenants.NewTrail(tenants.Registry, clock.System()),
			WaitLoaded: func(context.Context) error { return nil },
		}
	}
	if opts.reads == nil {
		opts.reads = accessaudit.StaticSource{Policy: accessaudit.ReadsSensitive}
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cfg := bootstrap.Config{
		KafkaBrokers:     broker.Seeds,
		KafkaGroupSuffix: "-" + ids.NewV7().String(),
		KafkaReplication: 1,
		Topics:           factTopics,
		AccessTopic:      eventsapi.AccessTopic,
		Schema:           opts.base,
	}
	createGroupTopics(t, cfg)
	queries := &queryCounter{}
	k := &kiroku{
		t: t, cfg: cfg, base: opts.base, source: *opts.source, queries: queries,
		db: openDB(t, opts.databaseURL, opts.base, queries), jobs: openDB(t, jobsURL, opts.base),
		exports: opts.exports, signer: opts.signer, recorder: apierr.NewRecorder(), accesses: &accessLog{},
	}
	k.router = k.recorder.Wrap(k.newRouter(opts.reads))
	t.Cleanup(k.checkAnsweredCodes)
	logger := slog.New(slog.DiscardHandler)
	ingest, err := bootstrap.NewIngestConsumer(k.db, cfg, k.source, logger)
	if err != nil {
		t.Fatal(err)
	}
	access, err := bootstrap.NewAccessConsumer(k.db, cfg, k.source, logger)
	if err != nil {
		t.Fatal(err)
	}
	directory, err := bootstrap.NewDirectoryConsumer(k.db, cfg, k.source, logger)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() { _ = ingest.Run(ctx) })
	wg.Go(func() { _ = directory.Run(ctx) })
	wg.Go(func() { _ = access.Run(ctx) })
	t.Cleanup(func() { cancel(); wg.Wait() })
	return k
}

// queryCounter counts every statement of a pool, BEGIN and COMMIT included.
type queryCounter struct{ count atomic.Int64 }

func (c *queryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.count.Add(1)
	return ctx
}

func (c *queryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// openDB opens a pool on databaseURL over Kiroku's schema under base, as bootstrap does. tracers may be empty.
func openDB(t *testing.T, databaseURL, base string, tracers ...pgx.QueryTracer) *postgres.DB {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	for _, tracer := range tracers {
		cfg.ConnConfig.Tracer = tracer
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return postgres.NewDB(pool, postgres.WithSchema(base, "kiroku"))
}

func openPool(t *testing.T, databaseURL string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// createGroupTopics creates the retry and dead letter topics of the consumers, as bootstrap does before they start.
func createGroupTopics(t *testing.T, cfg bootstrap.Config) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	groups := []string{cfg.IngestGroup(), cfg.DirectoryGroup(), cfg.AccessGroup()}
	if err = auditkafka.EnsureGroupTopics(context.Background(), client, cfg.KafkaReplication, groups...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { deleteGroupTopics(t, groups) })
}

// deleteGroupTopics gives the partitions back: the broker takes a few hundred, and every test has groups of its own.
func deleteGroupTopics(t *testing.T, groups []string) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...))
	if err != nil {
		t.Error(err)
		return
	}
	defer client.Close()
	var topics []string
	for _, group := range groups {
		topics = append(topics, consumer.BuildRetryTopic(group), consumer.BuildDeadLetterTopic(group))
	}
	deleted, err := kadm.NewClient(client).DeleteTopics(context.Background(), topics...)
	if err = errors.Join(err, deleted.Error()); err != nil {
		t.Error(err)
	}
}

// newRouter is the API as bootstrap builds it: the access recorder writes into k.accesses what the log pipeline
// would carry to kumi.access.v1.
func (k *kiroku) newRouter(reads accessaudit.PolicySource) http.Handler {
	k.t.Helper()
	logger := slog.New(slog.DiscardHandler)
	recorder, err := accessaudit.NewRecorder(accessaudit.RecorderConfig{
		Product: "kiroku", Source: reads, Enabled: k.source.Trail.ShouldRecordAccess, Logger: slog.New(k.accesses),
	})
	if err != nil {
		k.t.Fatal(err)
	}
	gate, err := bootstrap.NewTenantGate(k.source.Registry)
	if err != nil {
		k.t.Fatal(err)
	}
	settingsGate, err := bootstrap.NewSettingsGate(k.source.Registry)
	if err != nil {
		k.t.Fatal(err)
	}
	router, err := bootstrap.NewAPIRouter(bootstrap.APIRouterConfig{
		Routes:   bootstrap.NewAuditRoutes(k.db, settingsGate, k.exports, k.signer, clock.System(), logger),
		Verifier: authtest.NewVerifier(), Resolver: gate, AccessRecorder: recorder, DocsMode: httpkit.DocsProtected, Logger: logger,
	})
	if err != nil {
		k.t.Fatal(err)
	}
	return router
}

// checkAnsweredCodes fails the test whose request got a code its operation does not declare.
func (k *kiroku) checkAnsweredCodes() {
	spec, err := httpapi.ExportSpec()
	if err != nil {
		k.t.Fatal(err)
	}
	undeclared, err := k.recorder.FindUndeclared(spec)
	if err != nil || len(undeclared) > 0 {
		k.t.Errorf("codes answered but not declared: %v %v", undeclared, err)
	}
}

type apiResponse struct {
	status int
	header http.Header
	body   []byte
}

func (k *kiroku) call(tenant tenancy.Tenant, method, path string, body any) apiResponse {
	k.t.Helper()
	return k.callWith(tenant, method, path, body, allScopes...)
}

// callWith sends a request with a token of tenant; no scopes means no token.
func (k *kiroku) callWith(tenant tenancy.Tenant, method, path string, body any, scopes ...string) apiResponse {
	k.t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			k.t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if len(scopes) > 0 {
		req.Header.Set("Authorization", "Bearer "+authtest.Default().SignToken(authtest.Token{TenantID: tenant.ID, Scopes: scopes, Name: testActorName}))
	}
	rec := httptest.NewRecorder()
	k.router.ServeHTTP(rec, req)
	return apiResponse{status: rec.Code, header: rec.Header(), body: rec.Body.Bytes()}
}

func (k *kiroku) callJSON(tenant tenancy.Tenant, method, path string, body any, wantStatus int, dst any) {
	k.t.Helper()
	resp := k.call(tenant, method, path, body)
	if resp.status != wantStatus {
		k.t.Fatalf("%s %s: status %d, want %d: %s", method, path, resp.status, wantStatus, resp.body)
	}
	if dst != nil {
		if err := json.Unmarshal(resp.body, dst); err != nil {
			k.t.Fatal(err)
		}
	}
}

func (k *kiroku) listEntries(tenant tenancy.Tenant, query string) []domain.EntryDocument {
	k.t.Helper()
	var list httpapi.EntryList
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/entries?limit=200&"+query, nil, http.StatusOK, &list)
	return list.Data
}

// verify checks the whole chain, from seq 1 to its head.
func (k *kiroku) verify(tenant tenancy.Tenant, chain domain.Chain) httpapi.VerifyResult {
	k.t.Helper()
	var result httpapi.VerifyResult
	k.callJSON(tenant, http.MethodPost, "/kiroku/v1/verify", map[string]any{"chain": chain, "from_seq": 1}, http.StatusOK, &result)
	return result
}

func (k *kiroku) waitForEntries(tenant tenancy.Tenant, query string, count int) []domain.EntryDocument {
	k.t.Helper()
	var found []domain.EntryDocument
	waitFor(k.t, strconv.Itoa(count)+" entries of "+query, func() bool {
		found = k.listEntries(tenant, query)
		return len(found) >= count
	})
	return found
}

// store is the Postgres adapter on the jobs role, as the loops use it.
func (k *kiroku) store() *auditpg.Store {
	return auditpg.NewStore(k.jobs)
}

// newRecorder appends entries on the jobs role with clk, for the tests that need entries recorded in the past.
func (k *kiroku) newRecorder(clk clock.Clock) *command.RecordEntry {
	store := auditpg.NewStore(k.db)
	return command.NewRecordEntry(command.RecordEntryDeps{UnitOfWork: store, Entries: store, Settings: store, IDs: ids.NewGenerator(clk), Clock: clk})
}

func (k *kiroku) recordChanges(tenant tenancy.Tenant, clk *clock.Fake, count int, step time.Duration) []domain.Entry {
	k.t.Helper()
	ctx := tenancy.WithTenant(context.Background(), tenant)
	rec := k.newRecorder(clk)
	out := make([]domain.Entry, 0, count)
	for i := range count {
		e, err := rec.Execute(ctx, domain.Draft{
			EventID: ids.NewV7(), Source: "kura", Kind: domain.KindChange, Action: "kura.transaction.created",
			TargetType: "transaction", TargetID: "tx-" + strconv.Itoa(i), Actor: domain.Actor{ID: "user-1", Type: domain.ActorUser},
			Result: domain.ResultSuccess, OccurredAt: clk.Now(), Details: map[string]any{"amount": "10.00", "i": i},
			DataHash: domain.ComputeDataHash([]byte(strconv.Itoa(i))),
		})
		if err != nil {
			k.t.Fatal(err)
		}
		out = append(out, e)
		clk.Advance(step)
	}
	return out
}

// runLoop runs fn for tenant every tick until the test ends, as the tenant supervisor does.
func (k *kiroku) runLoop(tenant tenancy.Tenant, fn func(context.Context) error) {
	ctx, cancel := context.WithCancel(tenancy.WithTenant(context.Background(), tenant))
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(loopTick)
		defer ticker.Stop()
		for {
			_ = fn(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	k.t.Cleanup(func() { cancel(); <-done })
}

// startRelay publishes the tenant's outbox, after creating Kiroku's topics as the relay worker does.
func (k *kiroku) startRelay(tenant tenancy.Tenant) {
	k.t.Helper()
	producer, err := relay.NewProducer(broker.Seeds)
	if err != nil {
		k.t.Fatal(err)
	}
	k.t.Cleanup(producer.Close)
	if err = auditkafka.EnsureTopics(context.Background(), producer, 1); err != nil {
		k.t.Fatal(err)
	}
	r, err := relay.New(relay.NewPostgresSource(k.jobs, tenant), producer, relay.Config{Source: "/kiroku", Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		k.t.Fatal(err)
	}
	k.runLoop(tenant, r.RelayPending)
}

// accessLog is the log pipeline in front of kumi.access.v1: it keeps each access record the recorder writes.
type accessLog struct {
	mu      sync.Mutex
	records []slog.Record
}

func (l *accessLog) Enabled(context.Context, slog.Level) bool { return true }

func (l *accessLog) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, r.Clone())
	return nil
}

func (l *accessLog) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *accessLog) WithGroup(string) slog.Handler { return l }

// takeRecords returns the records written so far for tenant and forgets them.
func (l *accessLog) takeRecords(tenant tenancy.Tenant) []slog.Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	var mine, rest []slog.Record
	for _, r := range l.records {
		tid := ""
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == domain.AttrTenantID {
				tid = a.Value.String()
			}
			return true
		})
		if tid == tenant.ID.String() {
			mine = append(mine, r)
		} else {
			rest = append(rest, r)
		}
	}
	l.records = rest
	return mine
}

// shipAccesses writes records to kumi.access.v1 as the OTel Collector's kafka exporter does with otlp_json: one
// ExportLogsServiceRequest per message.
func shipAccesses(t *testing.T, records []slog.Record, traceID string) {
	t.Helper()
	logRecords := make([]map[string]any, 0, len(records))
	for _, r := range records {
		var attrs []map[string]any
		r.Attrs(func(a slog.Attr) bool {
			attrs = append(attrs, map[string]any{"key": a.Key, "value": toOTLPValue(a.Value)})
			return true
		})
		logRecords = append(logRecords, map[string]any{
			"timeUnixNano": strconv.FormatInt(r.Time.UnixNano(), 10), "severityNumber": 9, "severityText": "INFO",
			"body": map[string]any{"stringValue": r.Message}, "traceId": traceID, "attributes": attrs,
		})
	}
	payload, err := json.Marshal(map[string]any{"resourceLogs": []any{map[string]any{
		"resource":  map[string]any{"attributes": []any{map[string]any{"key": "service.name", "value": map[string]any{"stringValue": "platform-kiroku"}}}},
		"scopeLogs": []any{map[string]any{"scope": map[string]any{"name": "accessaudit"}, "logRecords": logRecords}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	produce(t, &kgo.Record{Topic: eventsapi.AccessTopic, Value: payload})
}

func toOTLPValue(v slog.Value) map[string]any {
	switch v.Kind() {
	case slog.KindBool:
		return map[string]any{"boolValue": v.Bool()}
	case slog.KindInt64:
		return map[string]any{"intValue": strconv.FormatInt(v.Int64(), 10)}
	case slog.KindFloat64:
		return map[string]any{"doubleValue": v.Float64()}
	default:
		return map[string]any{"stringValue": v.String()}
	}
}

func newTraceID() string {
	id := ids.NewV7()
	return hex.EncodeToString(id[:])
}

type fact struct {
	id        ids.UUID
	eventType string
	topic     string
	aggregate string
	aggID     string
	version   int64
	actor     cloudevent.Actor
	payload   []byte
	// operator marks the act of a Kumi operator, as auditfact does.
	operator bool
	// at is when the fact happened; now when zero.
	at time.Time
}

func newKuraFact(eventType, aggregate, aggID string, version int64, payload string) fact {
	return fact{
		id: ids.NewV7(), eventType: eventType, topic: "kura." + aggregate + ".v1", aggregate: aggregate, aggID: aggID, version: version,
		actor: cloudevent.Actor{ID: "user-ana", Type: "user"}, payload: []byte(payload),
	}
}

func newKagiFact(t *testing.T, tenant tenancy.Tenant, f auditfact.Fact) fact {
	t.Helper()
	return newAuditFact(t, tenant, "kagi", cloudevent.Actor{ID: "operator-1", Type: "user"}, f)
}

func newAuditFact(t *testing.T, tenant tenancy.Tenant, product string, actor cloudevent.Actor, f auditfact.Fact) fact {
	t.Helper()
	headers, err := cloudevent.BuildHeaders(context.Background(), actor)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := auditfact.BuildMessage(product, tenant.ID, f, headers)
	if err != nil {
		t.Fatal(err)
	}
	return fact{id: msg.ID, eventType: msg.EventType, topic: msg.Topic, aggregate: msg.AggregateType, aggID: msg.AggregateID,
		version: msg.AggregateVersion, actor: actor, payload: msg.Payload, operator: f.Operator != nil, at: msg.CreatedAt}
}

func publish(t *testing.T, tenant tenancy.Tenant, source string, facts ...fact) {
	t.Helper()
	records := make([]*kgo.Record, 0, len(facts))
	for _, f := range facts {
		headers, err := cloudevent.BuildHeaders(context.Background(), f.actor)
		if err != nil {
			t.Fatal(err)
		}
		if f.operator {
			headers[cloudevent.HeaderOperator] = cloudevent.OperatorValue
		}
		if f.at.IsZero() {
			f.at = time.Now()
		}
		record, err := cloudevent.BuildRecord(source, outbox.Message{
			ID: f.id, TenantID: tenant.ID, AggregateType: f.aggregate, AggregateID: f.aggID, AggregateVersion: f.version,
			EventType: f.eventType, Topic: f.topic, Headers: headers, Payload: f.payload, CreatedAt: f.at,
		})
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	produce(t, records...)
}

func produce(t *testing.T, records ...*kgo.Record) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.ProduceSync(context.Background(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// waitForConsumers waits until the groups committed everything their topics hold.
func (k *kiroku) waitForConsumers() {
	k.t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...))
	if err != nil {
		k.t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	groups := []string{k.cfg.IngestGroup(), k.cfg.DirectoryGroup(), k.cfg.AccessGroup()}
	waitFor(k.t, "the consumers to read everything", func() bool {
		lags, err := admin.Lag(context.Background(), groups...)
		if err != nil {
			return false
		}
		for _, group := range groups {
			lag, ok := lags[group]
			if !ok || lag.Error() != nil || lag.State != "Stable" || lag.Lag.Total() != 0 {
				return false
			}
		}
		return true
	})
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func marshalJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func execAdmin(t *testing.T, sql string, args ...any) {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), adminURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func queryAdmin(t *testing.T, dst any, sql string, args ...any) {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), adminURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(dst); err != nil {
		t.Fatal(err)
	}
}

// tamper changes rows as someone with the database's superuser would: with the triggers of the table off.
func tamper(t *testing.T, sql string, args ...any) {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), adminURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err = tx.Exec(ctx, "SET LOCAL session_replication_role = replica"); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}
