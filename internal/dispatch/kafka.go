package dispatch

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/victorcamposr/itemwatch/internal/queue"
)

// KafkaDispatcher reads the alert topic as a member of a consumer group.
//
// Offsets are committed by hand, one record at a time, and only after every
// channel took the record or it went to the dead-letter topic. A record that
// failed is retried in place with the same backoff as the Redis dispatcher,
// which holds back the records behind it on that partition: alerts are few,
// and when a channel is down every record would fail anyway.
//
// A rebalance stops the work in hand without committing it. The balancer is
// eager (range), so every rebalance revokes all partitions and the new owner,
// this member or another, starts from the last committed offset. The record
// in flight may then be delivered twice; the idempotency key absorbs that.
type KafkaDispatcher struct {
	deliverer
	opts []kgo.Opt
}

// NewKafka builds a KafkaDispatcher; Config.Stream is the topic, DeadLetter
// the dead-letter topic and Group the consumer group. Redis holds the
// idempotency keys.
func NewKafka(brokers []string, rdb *redis.Client, cfg Config, notifiers []Notifier, log *slog.Logger, rec Recorder) *KafkaDispatcher {
	return &KafkaDispatcher{
		deliverer: newDeliverer(rdb, cfg, notifiers, log, rec),
		opts:      []kgo.Opt{kgo.SeedBrokers(brokers...)},
	}
}

// Run consumes until ctx ends.
func (d *KafkaDispatcher) Run(ctx context.Context) error {
	work := newAssignment(ctx)
	end := func(context.Context, *kgo.Client, map[string][]int32) { work.end() }
	cl, err := kgo.NewClient(append(d.opts,
		kgo.ConsumerGroup(d.cfg.Group),
		kgo.ConsumeTopics(d.cfg.Stream),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.Balancers(kgo.RangeBalancer()),
		kgo.OnPartitionsRevoked(end),
		kgo.OnPartitionsLost(end),
	)...)
	if err != nil {
		return fmt.Errorf("kafka client: %w", err)
	}
	defer cl.Close()

	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return nil
		}
		failed := false
		fetches.EachError(func(topic string, partition int32, err error) {
			failed = true
			d.log.Warn("fetch", "topic", topic, "partition", partition, "err", err)
		})
		// Taken after the poll: a revoke from here on cancels this batch.
		wctx := work.current()
		for it := fetches.RecordIter(); !it.Done(); {
			if !d.process(wctx, cl, it.Next()) {
				break // the assignment ended; the new one refetches from the commit
			}
		}
		if failed && fetches.NumRecords() == 0 {
			sleep(ctx, time.Second)
		}
	}
}

// process delivers one record and commits its offset. It returns false when
// the record was left uncommitted because ctx ended.
func (d *KafkaDispatcher) process(ctx context.Context, cl *kgo.Client, r *kgo.Record) bool {
	n, err := queue.DecodePayload(r.Value)
	if err != nil {
		return d.deadLetter(ctx, cl, r, err.Error()) && d.commit(ctx, cl, r)
	}
	for attempt := int64(1); ; attempt++ {
		reason := ""
		switch d.deliverAll(ctx, n, attempt) {
		case delivered:
			return d.commit(ctx, cl, r)
		case failedForGood:
			reason = errRejected
		case retryLater:
			if ctx.Err() != nil {
				return false
			}
			if attempt < d.cfg.MaxAttempts {
				if sleep(ctx, d.Backoff(attempt)); ctx.Err() != nil {
					return false
				}
				continue
			}
			reason = fmt.Sprintf("gave up after %d deliveries", attempt)
		}
		return d.deadLetter(ctx, cl, r, reason) && d.commit(ctx, cl, r)
	}
}

// commit commits the record's offset, retrying until it lands or ctx ends.
// Giving up while the partition is still ours would lose records: the client
// has already fetched past this one, and the next successful commit would
// skip it. When ctx ends (revoke, lost partition, shutdown) the record stays
// uncommitted, the new owner fetches it again, and the idempotency key keeps
// it from being announced twice.
func (d *KafkaDispatcher) commit(ctx context.Context, cl *kgo.Client, r *kgo.Record) bool {
	for attempt := int64(1); ; attempt++ {
		err := cl.CommitRecords(ctx, r)
		if err == nil {
			return true
		}
		d.log.Warn("commit offset", "partition", r.Partition, "offset", r.Offset, "attempt", attempt, "err", err)
		if sleep(ctx, d.Backoff(attempt)); ctx.Err() != nil {
			return false
		}
	}
}

// deadLetter copies the record to the dead-letter topic, retrying until it is
// written or ctx ends, because the offset is committed right after.
func (d *KafkaDispatcher) deadLetter(ctx context.Context, cl *kgo.Client, r *kgo.Record, reason string) bool {
	dl := &kgo.Record{
		Topic: d.cfg.DeadLetter, Key: r.Key, Value: r.Value,
		Headers: []kgo.RecordHeader{
			{Key: "original_topic", Value: []byte(r.Topic)},
			{Key: "original_partition", Value: []byte(strconv.Itoa(int(r.Partition)))},
			{Key: "original_offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
			{Key: "reason", Value: []byte(reason)},
			{Key: "failed_at", Value: []byte(time.Now().UTC().Format(time.RFC3339))},
		},
	}
	for {
		err := cl.ProduceSync(ctx, dl).FirstErr()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return false
		}
		d.log.Error("dead letter", "partition", r.Partition, "offset", r.Offset, "err", err)
		sleep(ctx, time.Second)
	}
	d.record("stream", "dead_letter")
	d.log.Error("notification dead-lettered", "partition", r.Partition, "offset", r.Offset, "reason", reason)
	return true
}

// assignment hands out a context that lives as long as the current partition
// assignment: a revoke or a lost session cancels it.
type assignment struct {
	mu     sync.Mutex
	parent context.Context
	ctx    context.Context
	cancel context.CancelFunc
}

func newAssignment(parent context.Context) *assignment {
	a := &assignment{parent: parent}
	a.ctx, a.cancel = context.WithCancel(parent)
	return a
}

func (a *assignment) current() context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ctx
}

func (a *assignment) end() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cancel()
	a.ctx, a.cancel = context.WithCancel(a.parent)
}
