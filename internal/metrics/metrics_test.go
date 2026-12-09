package metrics

import (
	"context"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestQueueDepth(t *testing.T) {
	m := New()
	pending, dead := int64(3), int64(1)
	m.QueueDepth(func(context.Context) (int64, int64) { return pending, dead })
	want := `
# HELP itemwatch_queue_dead_letter_messages Notifications in the dead-letter stream or topic.
# TYPE itemwatch_queue_dead_letter_messages gauge
itemwatch_queue_dead_letter_messages 1
`
	if err := testutil.GatherAndCompare(m.Registry, strings.NewReader(want), "itemwatch_queue_dead_letter_messages"); err != nil {
		t.Fatal(err)
	}
	pending, dead = -1, -1 // the queue did not answer
	if n, err := testutil.GatherAndCount(m.Registry, "itemwatch_queue_pending_messages", "itemwatch_queue_dead_letter_messages"); err != nil || n != 0 {
		t.Fatalf("unknown depth exported: %d samples, %v", n, err)
	}
}
