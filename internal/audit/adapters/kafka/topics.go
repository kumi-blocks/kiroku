package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const (
	// MinCompactionLag and DeleteRetention follow the other compacted topics (ADR 09 section 4.2).
	MinCompactionLag = time.Hour
	DeleteRetention  = 7 * 24 * time.Hour
	streamRetention  = 7 * 24 * time.Hour
	streamPartitions = 3
	// deadLetterRetention gives an operator a month to replay, well inside what the inbox remembers (inbox.MinRetention).
	deadLetterRetention = 30 * 24 * time.Hour
)

type topic struct {
	name       string
	partitions int32
	configs    map[string]*string
}

// listTopics are the topics Kiroku publishes: the compacted read policy and the two public streams.
func listTopics() []topic {
	retention := strconv.FormatInt(streamRetention.Milliseconds(), 10)
	return []topic{
		{name: domain.SettingsTopic, partitions: 1, configs: map[string]*string{
			"cleanup.policy":        new("compact"),
			"min.compaction.lag.ms": new(strconv.FormatInt(MinCompactionLag.Milliseconds(), 10)),
			"delete.retention.ms":   new(strconv.FormatInt(DeleteRetention.Milliseconds(), 10)),
		}},
		{name: domain.EntryTopic, partitions: streamPartitions, configs: map[string]*string{"cleanup.policy": new("delete"), "retention.ms": new(retention)}},
		{name: domain.CheckpointTopic, partitions: streamPartitions, configs: map[string]*string{"cleanup.policy": new("delete"), "retention.ms": new(retention)}},
	}
}

// listGroupTopics are the retry and dead letter topics of a consumer group.
func listGroupTopics(group string) []topic {
	return []topic{
		{name: consumer.BuildRetryTopic(group), partitions: streamPartitions, configs: map[string]*string{
			"cleanup.policy": new("delete"), "retention.ms": new(strconv.FormatInt(streamRetention.Milliseconds(), 10)),
		}},
		{name: consumer.BuildDeadLetterTopic(group), partitions: streamPartitions, configs: map[string]*string{
			"cleanup.policy": new("delete"), "retention.ms": new(strconv.FormatInt(deadLetterRetention.Milliseconds(), 10)),
		}},
	}
}

// EnsureTopics creates the topics Kiroku publishes, or leaves the ones that exist as they are.
func EnsureTopics(ctx context.Context, client *kgo.Client, replication int16) error {
	return createTopics(ctx, client, replication, listTopics())
}

// EnsureGroupTopics creates the retry and dead letter topics of the groups, or leaves the ones that exist as they are: a
// consumer stops at the first record it has to put aside until its dead letter topic exists.
func EnsureGroupTopics(ctx context.Context, client *kgo.Client, replication int16, groups ...string) error {
	for _, group := range groups {
		if err := createTopics(ctx, client, replication, listGroupTopics(group)); err != nil {
			return err
		}
	}
	return nil
}

func createTopics(ctx context.Context, client *kgo.Client, replication int16, topics []topic) error {
	admin := kadm.NewClient(client)
	for _, t := range topics {
		resp, err := admin.CreateTopic(ctx, t.partitions, replication, t.configs, t.name)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("kafka: create %s: %w", t.name, err)
		}
	}
	return nil
}
