package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// DeadLetterTopic names the dead-letter topic of a Kafka topic.
func DeadLetterTopic(topic string) string { return topic + ".dlq" }

// KafkaPublisher appends notifications to a Kafka topic. The record key is
// the alert id, so every generation of an alert lands on the same partition
// and is read in the order it was published.
type KafkaPublisher struct {
	cl    *kgo.Client
	topic string
}

// NewKafkaPublisher returns a publisher on topic. The client keeps franz-go's
// producer defaults: acks from all in-sync replicas and the idempotent
// producer, so a retried produce does not write the record twice.
func NewKafkaPublisher(cl *kgo.Client, topic string) *KafkaPublisher {
	return &KafkaPublisher{cl: cl, topic: topic}
}

// Publish appends one notification and returns "partition-offset".
func (p *KafkaPublisher) Publish(ctx context.Context, n Notification) (string, error) {
	value, err := json.Marshal(n)
	if err != nil {
		return "", err
	}
	r := &kgo.Record{Topic: p.topic, Key: []byte(strconv.FormatInt(n.AlertID, 10)), Value: value}
	if err := p.cl.ProduceSync(ctx, r).FirstErr(); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d-%d", r.Partition, r.Offset), nil
}

// EnsureTopics creates the topics that do not exist yet, with the broker's
// default partition count and replication factor.
func EnsureTopics(ctx context.Context, adm *kadm.Client, topics ...string) error {
	resp, err := adm.CreateTopics(ctx, -1, -1, nil, topics...)
	if err != nil {
		return err
	}
	for _, t := range resp {
		if t.Err != nil && !errors.Is(t.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", t.Topic, t.Err)
		}
	}
	return nil
}

// KafkaDepth is Depth for Kafka. Pending is the consumer group's lag: for
// each partition, the end offset minus the committed offset (minus the start
// offset where the group has not committed yet). Dead is the number of
// records in the dead-letter topic. Either number is -1 if Kafka did not
// answer; with no consumer group pending is 0, as in Redis.
func KafkaDepth(ctx context.Context, adm *kadm.Client, topic, group, deadLetter string) (pending, dead int64) {
	pending, dead = -1, -1
	ends, err := adm.ListEndOffsets(ctx, topic, deadLetter)
	if err != nil {
		return pending, dead
	}
	starts, err := adm.ListStartOffsets(ctx, topic, deadLetter)
	if err != nil {
		return pending, dead
	}
	dead = 0
	ends.Each(func(o kadm.ListedOffset) {
		if o.Topic == deadLetter && o.Err == nil {
			if s, ok := starts.Lookup(o.Topic, o.Partition); ok && s.Err == nil {
				dead += o.Offset - s.Offset
			}
		}
	})

	committed, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		return pending, dead
	}
	if len(committed[topic]) == 0 {
		groups, err := adm.DescribeGroups(ctx, group)
		if err != nil {
			return pending, dead
		}
		if g := groups[group]; g.Err != nil || g.State == "Dead" {
			return 0, dead // no consumer group: nobody is expected to deliver
		}
	}
	pending = 0
	for _, o := range ends[topic] {
		if o.Err != nil {
			continue // a topic that does not exist yet has nothing pending
		}
		from := int64(0)
		if c, ok := committed.Lookup(topic, o.Partition); ok && c.Err == nil && c.At >= 0 {
			from = c.At
		} else if s, ok := starts.Lookup(topic, o.Partition); ok && s.Err == nil {
			from = s.Offset
		}
		pending += max(o.Offset-from, 0)
	}
	return pending, dead
}
