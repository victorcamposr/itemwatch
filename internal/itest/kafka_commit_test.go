//go:build integration

package itest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/victorcamposr/itemwatch/internal/detect"
	"github.com/victorcamposr/itemwatch/internal/dispatch"
	"github.com/victorcamposr/itemwatch/internal/queue"
)

// A commit the broker refuses while the partition is still assigned must not
// lose the records fetched behind it. A real broker does not fail on demand,
// so this one test talks to an in-process fake.
func TestKafkaFailedCommitLosesNothing(t *testing.T) {
	if !queueWanted("kafka") {
		t.Skip("kafka not selected")
	}
	reset(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const topic, group, alerts = "alerts", "notifiers", 3
	dead := queue.DeadLetterTopic(topic)
	broker, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic, dead))
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	// Refuses the first commit only: a control function that handled a
	// request is dropped.
	var refused atomic.Int32
	broker.ControlKey(int16(kmsg.OffsetCommit), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		refused.Add(1)
		req := kreq.(*kmsg.OffsetCommitRequest)
		resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
		for _, rt := range req.Topics {
			st := kmsg.NewOffsetCommitResponseTopic()
			st.Topic, st.TopicID = rt.Topic, rt.TopicID
			for _, rp := range rt.Partitions {
				sp := kmsg.NewOffsetCommitResponseTopicPartition()
				sp.Partition, sp.ErrorCode = rp.Partition, kerr.UnknownServerError.Code
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})

	cl, err := kgo.NewClient(kgo.SeedBrokers(broker.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	// Published before the dispatcher starts, so one fetch brings them all.
	pub := queue.NewKafkaPublisher(cl, topic)
	for id := int64(1); id <= alerts; id++ {
		if _, err := pub.Publish(ctx, alert(id)); err != nil {
			t.Fatal(err)
		}
	}

	var delivered atomic.Int32
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer hook.Close()
	stop := start(ctx, dispatch.NewKafka(broker.ListenAddrs(), rdb, dispatch.Config{
		Stream: topic, DeadLetter: dead, Group: group,
		BaseBackoff: 50 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
	}, []dispatch.Notifier{&dispatch.Discord{URL: hook.URL, Min: detect.Info}}, quiet, nil))
	defer stop()

	adm := kadm.NewClient(cl)
	waitFor(t, ctx, "every alert delivered and committed", func() bool {
		pending, _ := queue.KafkaDepth(ctx, adm, topic, group, dead)
		return delivered.Load() >= alerts && pending == 0
	})
	if n := refused.Load(); n != 1 {
		t.Fatalf("%d commits refused, want 1", n)
	}
	if n := delivered.Load(); n != alerts {
		t.Fatalf("%d deliveries, want %d", n, alerts)
	}
}
