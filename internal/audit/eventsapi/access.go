package eventsapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	// AccessTopic carries the access records the OTel Collector exports in otlp_json (ADR 23 section 4).
	AccessTopic = "kumi.access.v1"

	maxPollRecords = 100
	commitTimeout  = 10 * time.Second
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
type AccessConsumer struct {
	cfg        AccessConfig
	client     *kgo.Client
	clientOpts []kgo.Opt
	deduper    consumer.Deduper
	ingest     *command.IngestAccess
	logger     *slog.Logger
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
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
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

// processRecord returns an error only when ctx ended: a record is retried until its entries are written.
func (c *AccessConsumer) processRecord(ctx context.Context, record *kgo.Record) error {
	accesses, err := DecodeAccessRecords(record.Value)
	if err != nil {
		c.logger.WarnContext(ctx, "undecodable access message skipped", "partition", record.Partition, "offset", record.Offset, "error", err)
		return nil
	}
	for _, access := range accesses {
		if err := c.recordWithRetry(ctx, access); err != nil {
			return err
		}
	}
	return nil
}

func (c *AccessConsumer) recordWithRetry(ctx context.Context, access domain.AccessRecord) error {
	tenantID, accessID, err := access.ReadIDs()
	if err != nil {
		c.logger.WarnContext(ctx, "access record without tenant or id skipped", "error", err)
		return nil
	}
	if !c.cfg.Admit(tenantID, access.Time) {
		consumer.CountRefused(ctx, c.cfg.Extension)
		return nil
	}
	tenantCtx := tenancy.WithTenant(ctx, tenancy.Tenant{ID: tenantID})
	backoff := initialBackoff
	for {
		_, err := c.deduper.ProcessOnce(tenantCtx, domain.ConsumerAccess, accessID, func(ctx context.Context) error {
			_, err := c.ingest.Execute(ctx, access)
			return err
		})
		if err == nil {
			return nil
		}
		c.logger.WarnContext(ctx, "access record not recorded, retrying", "access_id", accessID.String(), "tenant_id", tenantID.String(), "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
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
