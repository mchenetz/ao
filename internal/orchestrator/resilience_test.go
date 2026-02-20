package orchestrator

import (
	"context"
	"testing"
	"time"
)

func BenchmarkInMemoryQueue(b *testing.B) {
	q := NewInMemoryQueue(1024)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		for {
			msg, ok := q.Consume(ctx)
			if !ok {
				return
			}
			q.Complete(ctx, msg, true, false)
		}
	}()

	job := executionJob{scopedRunKey: "t:r", taskID: 1}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for !q.Enqueue(job) {
			time.Sleep(time.Microsecond)
		}
	}
}

func TestQueueContextCancellation(t *testing.T) {
	q := NewInMemoryQueue(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, ok := q.Consume(ctx)
	if ok {
		t.Fatal("expected consume to stop after context cancellation")
	}
}
