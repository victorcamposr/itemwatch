//go:build integration

package itest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/victorcamposr/itemwatch/internal/detect"
	"github.com/victorcamposr/itemwatch/internal/dispatch"
	"github.com/victorcamposr/itemwatch/internal/queue"
	"github.com/victorcamposr/itemwatch/internal/watcher"
)

var (
	kafkaBrokers []string
	queues       []queueBackend
	topics       atomic.Int32
)

// queueBackend is a notification queue the dispatcher can read.
type queueBackend struct {
	name string
	open func(t *testing.T) testQueue // a fresh, empty queue for one test
}

// testQueue is one queue as main.go wires it: a publisher, dispatchers and
// the depth that /v1/status and the metrics report.
type testQueue struct {
	publisher  watcher.Publisher
	dispatcher func(cfg dispatch.Config, notifiers []dispatch.Notifier) interface{ Run(context.Context) error }
	depth      func(ctx context.Context) (pending, dead int64)
}

// eachQueue runs the same test against every queue backend.
func eachQueue(t *testing.T, fn func(t *testing.T, q testQueue)) {
	for _, qb := range queues {
		t.Run(qb.name, func(t *testing.T) { fn(t, qb.open(t)) })
	}
}

// queueWanted reports whether a queue backend should run. ITEMWATCH_ITEST_QUEUE
// narrows the suite to one of them (CI runs Kafka in its own step); empty runs both.
func queueWanted(name string) bool {
	only := os.Getenv("ITEMWATCH_ITEST_QUEUE")
	return only == "" || only == name
}

func redisQueue() queueBackend {
	return queueBackend{name: "redis", open: func(t *testing.T) testQueue {
		reset(t, nil)
		const stream, dead, group = "itemwatch:alerts", "itemwatch:alerts:dead", "notifiers"
		return testQueue{
			publisher: queue.NewPublisher(rdb, stream, 1000),
			dispatcher: func(cfg dispatch.Config, notifiers []dispatch.Notifier) interface{ Run(context.Context) error } {
				cfg.Stream, cfg.DeadLetter, cfg.Group = stream, dead, group
				return dispatch.New(rdb, cfg, notifiers, quiet, nil)
			},
			depth: func(ctx context.Context) (int64, int64) { return queue.Depth(ctx, rdb, stream, group, dead) },
		}
	}}
}

// kafkaQueue gives each test its own topic and group, since a Kafka topic
// cannot be emptied the way Redis is flushed. Redis is still flushed: it
// holds the idempotency keys.
func kafkaQueue() queueBackend {
	return queueBackend{name: "kafka", open: func(t *testing.T) testQueue {
		reset(t, nil)
		n := topics.Add(1)
		topic, group := fmt.Sprintf("itemwatch.test%d", n), fmt.Sprintf("notifiers%d", n)
		dead := queue.DeadLetterTopic(topic)
		cl, err := kgo.NewClient(kgo.SeedBrokers(kafkaBrokers...))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cl.Close)
		adm := kadm.NewClient(cl)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := queue.EnsureTopics(ctx, adm, topic, dead); err != nil {
			t.Fatal(err)
		}
		if err := queue.EnsureTopics(ctx, adm, topic, dead); err != nil {
			t.Fatalf("topics that exist must be accepted: %v", err)
		}
		return testQueue{
			publisher: queue.NewKafkaPublisher(cl, topic),
			dispatcher: func(cfg dispatch.Config, notifiers []dispatch.Notifier) interface{ Run(context.Context) error } {
				cfg.Stream, cfg.DeadLetter, cfg.Group = topic, dead, group
				return dispatch.NewKafka(kafkaBrokers, rdb, cfg, notifiers, quiet, nil)
			},
			depth: func(ctx context.Context) (int64, int64) { return queue.KafkaDepth(ctx, adm, topic, group, dead) },
		}
	}}
}

// start runs a dispatcher until the returned stop is called, and waits for it
// to return.
func start(ctx context.Context, d interface{ Run(context.Context) error }) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Run(ctx)
	}()
	return func() { cancel(); <-done }
}

func pendingIs(ctx context.Context, q testQueue, want int64) func() bool {
	return func() bool { p, _ := q.depth(ctx); return p == want }
}

func deadIs(ctx context.Context, q testQueue, want int64) func() bool {
	return func() bool { _, d := q.depth(ctx); return d == want }
}

func both(a, b func() bool) func() bool { return func() bool { return a() && b() } }

func alert(id int64) queue.Notification {
	return queue.Notification{AlertID: id, Rule: "dupe", Severity: int8(detect.Critical), Title: "x", FirstSeen: time.Now()}
}

func TestQueueRetriesAndDeduplicates(t *testing.T) { eachQueue(t, testQueueRetriesAndDeduplicates) }

func testQueueRetriesAndDeduplicates(t *testing.T, q testQueue) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	var calls, failures atomic.Int32
	failures.Store(2)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if strings.Contains(readAll(r), "#13 ") {
			w.WriteHeader(http.StatusNotFound) // revoked webhook: permanent
			return
		}
		if failures.Add(-1) >= 0 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer hook.Close()

	stop := start(ctx, q.dispatcher(dispatch.Config{
		Consumer: "test", BaseBackoff: 100 * time.Millisecond, MaxBackoff: time.Second,
		RetryEvery: 50 * time.Millisecond, Block: 100 * time.Millisecond,
	}, []dispatch.Notifier{&dispatch.Discord{URL: hook.URL, Min: detect.Info}}))
	defer stop()

	n := alert(12)
	if _, err := q.publisher.Publish(ctx, n); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "delivery after two failures", both(func() bool { return calls.Load() == 3 }, pendingIs(ctx, q, 0)))

	// The same generation published again (crash before marking it) is
	// acknowledged without a second post.
	if _, err := q.publisher.Publish(ctx, n); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "duplicate acknowledged", pendingIs(ctx, q, 0))
	time.Sleep(300 * time.Millisecond)
	if c := calls.Load(); c != 3 {
		t.Fatalf("duplicate was posted again: %d calls", c)
	}

	// A permanent rejection goes to the dead-letter queue.
	if _, err := q.publisher.Publish(ctx, alert(13)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "dead letter", both(deadIs(ctx, q, 1), pendingIs(ctx, q, 0)))
}

func TestQueueGivesUpAfterMaxAttempts(t *testing.T) { eachQueue(t, testQueueGivesUpAfterMaxAttempts) }

func testQueueGivesUpAfterMaxAttempts(t *testing.T, q testQueue) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var calls atomic.Int32
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer hook.Close()

	stop := start(ctx, q.dispatcher(dispatch.Config{
		Consumer: "test", BaseBackoff: 50 * time.Millisecond, MaxBackoff: 100 * time.Millisecond, MaxAttempts: 3,
		RetryEvery: 50 * time.Millisecond, Block: 100 * time.Millisecond,
	}, []dispatch.Notifier{&dispatch.Discord{URL: hook.URL, Min: detect.Info}}))
	defer stop()

	if _, err := q.publisher.Publish(ctx, alert(14)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "dead letter after three deliveries", both(deadIs(ctx, q, 1), pendingIs(ctx, q, 0)))
	if c := calls.Load(); c != 3 {
		t.Fatalf("%d deliveries, want 3", c)
	}
}

// A message is acknowledged (Redis) or its offset committed (Kafka) only after
// delivery: one that a stopped dispatcher could not deliver is delivered by
// the next one.
func TestQueueSurvivesDispatcherRestart(t *testing.T) {
	eachQueue(t, testQueueSurvivesDispatcherRestart)
}

func testQueueSurvivesDispatcherRestart(t *testing.T, q testQueue) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var down atomic.Bool
	var attempts, delivered atomic.Int32
	down.Store(true)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if down.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		delivered.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer hook.Close()
	cfg := dispatch.Config{
		BaseBackoff: 200 * time.Millisecond, MaxBackoff: 200 * time.Millisecond,
		RetryEvery: 50 * time.Millisecond, Block: 100 * time.Millisecond,
	}
	notifiers := []dispatch.Notifier{&dispatch.Discord{URL: hook.URL, Min: detect.Info}}

	cfg.Consumer = "first"
	stop := start(ctx, q.dispatcher(cfg, notifiers))
	if _, err := q.publisher.Publish(ctx, alert(15)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "a failed delivery", func() bool { return attempts.Load() >= 1 })
	stop()
	if p, _ := q.depth(ctx); p != 1 {
		t.Fatalf("pending %d after the first dispatcher stopped, want 1", p)
	}

	down.Store(false)
	cfg.Consumer = "second"
	stop = start(ctx, q.dispatcher(cfg, notifiers))
	defer stop()
	waitFor(t, ctx, "delivery by the second dispatcher", both(func() bool { return delivered.Load() == 1 }, pendingIs(ctx, q, 0)))
}

func TestQueueDepth(t *testing.T) { eachQueue(t, testQueueDepth) }

func testQueueDepth(t *testing.T, q testQueue) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if pending, dead := q.depth(ctx); pending != 0 || dead != 0 {
		t.Fatalf("empty: pending %d, dead %d", pending, dead)
	}
	for id := range int64(3) {
		if _, err := q.publisher.Publish(ctx, alert(20+id)); err != nil {
			t.Fatal(err)
		}
	}
	// No consumer group yet means no channel: nobody is expected to deliver.
	if pending, dead := q.depth(ctx); pending != 0 || dead != 0 {
		t.Fatalf("no consumer group: pending %d, dead %d", pending, dead)
	}

	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer hook.Close()
	stop := start(ctx, q.dispatcher(dispatch.Config{
		Consumer: "test", BaseBackoff: time.Minute, Block: 100 * time.Millisecond,
	}, []dispatch.Notifier{&dispatch.Discord{URL: hook.URL, Min: detect.Info}}))
	defer stop()
	waitFor(t, ctx, "three undelivered", pendingIs(ctx, q, 3))
	if _, dead := q.depth(ctx); dead != 0 {
		t.Fatalf("dead %d", dead)
	}
}
