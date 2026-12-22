package eventsapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	// AccessTopic carries the access records the OTel Collector exports in otlp_json (ADR 23 section 4).
	AccessTopic = "kumi.access.v1"

	maxPollRecords  = 100
	commitTimeout   = 10 * time.Second
	deliveryTimeout = 10 * time.Second

	initialBackoff = 200 * time.Millisecond
	maxBackoff     = 10 * time.Second
)

type AccessConfig struct {
	// Group is kiroku-access with KAFKA_GROUP_SUFFIX.
	Group   string
	Brokers []string
	Topic   string
	// Admit refuses, before the deduplication, an access from when the tenant had the trail off. The refused ones count
	// in kumi.events.refused under Extension.
	Admit     func(tenantID ids.UUID, at time.Time) bool
	Extension string
	// WaitReady blocks Run before it joins the group: Admit answers by the tenant registry.
	WaitReady     func(ctx context.Context) error
	Logger        *slog.Logger
	ClientOptions []kgo.Opt
}

// AccessConsumer reads kumi.access.v1, which is not CloudEvents but OTLP: it takes the tenant from the tid of each
// record, deduplicates by kumi.access.id in the same inbox as the facts, and commits an offset only after the effect.
// An access that can never be an entry goes to <Group>.dlq, and a replay of it comes back by <Group>.retry, as in the
// consumer of kumi-events.
type AccessConsumer struct {
	cfg         AccessConfig
	client      *kgo.Client
	clientOpts  []kgo.Opt
	deduper     consumer.Deduper
	deadLetters *consumer.DeadLetterWriter
	ingest      *command.IngestAccess
	logger      *slog.Logger
}

func NewAccessConsumer(cfg AccessConfig, deduper consumer.Deduper, ingest *command.IngestAccess) (*AccessConsumer, error) {
	if cfg.Group == "" || len(cfg.Brokers) == 0 || deduper == nil || ingest == nil {
		return nil, errors.New("eventsapi: the access consumer needs a group, brokers, a deduper and the ingest")
	}
	if cfg.Admit == nil || cfg.Extension == "" || cfg.WaitReady == nil {
		return nil, errors.New("eventsapi: the access consumer needs the admission, its extension and the wait for the tenant registry")
	}
	if cfg.Topic == "" {
		cfg.Topic = AccessTopic
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic, consumer.BuildRetryTopic(cfg.Group)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordDeliveryTimeout(deliveryTimeout),
	}, cfg.ClientOptions...)
	if err := kgo.ValidateOpts(opts...); err != nil {
		return nil, fmt.Errorf("eventsapi: access client: %w", err)
	}
	return &AccessConsumer{cfg: cfg, clientOpts: opts, deduper: deduper, ingest: ingest, logger: cfg.Logger.With("component", domain.ConsumerAccess)}, nil
}

func (c *AccessConsumer) Name() string { return domain.ConsumerAccess }

// Run creates the client only after WaitReady, because a client joins the group at once and would hold partitions it
// does not read yet.
func (c *AccessConsumer) Run(ctx context.Context) error {
	if err := c.cfg.WaitReady(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("eventsapi: wait for the tenant registry: %w", err)
	}
	client, err := kgo.NewClient(c.clientOpts...)
	if err != nil {
		return fmt.Errorf("eventsapi: access client: %w", err)
	}
	c.client = client
	c.deadLetters = consumer.NewDeadLetterWriter(c.cfg.Group, client, c.logger)
	defer c.client.CloseAllowingRebalance()
	for {
		fetches := c.client.PollRecords(ctx, maxPollRecords)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.logger.ErrorContext(ctx, "fetch failed", "topic", topic, "partition", partition, "error", err)
		})
		var processed []*kgo.Record
		for _, record := range fetches.Records() {
			if err := c.processRecord(ctx, record); err != nil {
				break
			}
			processed = append(processed, record)
		}
		c.commit(ctx, processed)
		c.client.AllowRebalance()
	}
}

// processRecord returns an error only when ctx ended: each access of the record is by then an entry of the trail or in
// the dead letter topic of the group.
func (c *AccessConsumer) processRecord(ctx context.Context, record *kgo.Record) error {
	items, err := DecodeAccessRecords(record.Value)
	if err != nil {
		return c.deadLetters.Write(ctx, record, err, 1)
	}
	for _, item := range items {
		attempts, err := c.recordAccess(ctx, item)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err = c.deadLetters.Write(ctx, buildQuarantined(record, item), err, attempts); err != nil {
			return err
		}
	}
	return nil
}

// recordAccess answers how many times it tried. An error Kiroku does not know is tried a few times, as the fact consumer
// does, so no access holds the ones behind it.
func (c *AccessConsumer) recordAccess(ctx context.Context, item AccessItem) (int, error) {
	if item.Err != nil {
		return 1, item.Err
	}
	tenantID, accessID, err := item.Record.ReadIDs()
	if err != nil {
		return 1, err
	}
	if !c.cfg.Admit(tenantID, item.Record.Time) {
		consumer.CountRefused(ctx, c.cfg.Extension)
		return 0, nil
	}
	tenantCtx := tenancy.WithTenant(ctx, tenancy.Tenant{ID: tenantID})
	backoff := initialBackoff
	for attempt := 1; ; attempt++ {
		_, err := c.deduper.ProcessOnce(tenantCtx, domain.ConsumerAccess, accessID, func(ctx context.Context) error {
			_, err := c.ingest.Execute(ctx, item.Record)
			return err
		})
		if err == nil || ctx.Err() != nil {
			return attempt, err
		}
		consumer.CountFailure(ctx, c.cfg.Group)
		if command.IsRefused(err) || attempt >= consumer.DefaultMaxAttempts {
			return attempt, err
		}
		c.logger.WarnContext(ctx, "access record not recorded, retrying", "access_id", accessID.String(), "tenant_id", tenantID.String(), "attempt", attempt, "error", err)
		if waitErr := wait(ctx, backoff); waitErr != nil {
			return attempt, waitErr
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// buildQuarantined is a message with only the access that failed, in the format of the topic, so a replay of the dead
// letter topic reads it as it reads any other. The headers name the access and its tenant when it has them.
func buildQuarantined(record *kgo.Record, item AccessItem) *kgo.Record {
	headers := slices.DeleteFunc(slices.Clone(record.Headers), func(h kgo.RecordHeader) bool {
		return h.Key == cloudevent.HeaderID || h.Key == cloudevent.HeaderTenantID
	})
	if tenantID, accessID, err := item.Record.ReadIDs(); err == nil {
		headers = append(headers,
			kgo.RecordHeader{Key: cloudevent.HeaderID, Value: []byte(accessID.String())},
			kgo.RecordHeader{Key: cloudevent.HeaderTenantID, Value: []byte(tenantID.String())})
	}
	return &kgo.Record{
		Topic: record.Topic, Partition: record.Partition, Offset: record.Offset, Key: record.Key,
		Value: EncodeAccessRecord(item.Raw), Headers: headers,
	}
}

func (c *AccessConsumer) commit(ctx context.Context, records []*kgo.Record) {
	if len(records) == 0 {
		return
	}
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	if err := c.client.CommitRecords(commitCtx, records...); err != nil {
		c.logger.WarnContext(ctx, "offset commit failed", "records", len(records), "error", err)
	}
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
