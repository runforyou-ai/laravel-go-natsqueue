package natsqueue_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.laravel.com/queue"
	"go.laravel.com/queuetest"

	"github.com/runforyou-ai/laravel-go-natsqueue"
)

func testNATSURL(t testing.TB) string {
	t.Helper()
	url := os.Getenv("NATS_TEST_URL")
	if url == "" {
		t.Skip("NATS_TEST_URL is not set")
	}

	return url
}

func uniqueStream(t testing.TB) string {
	t.Helper()
	var buf [6]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatal(err)
	}

	return "test_" + hex.EncodeToString(buf[:])
}

func newTestConn(t testing.TB) *nats.Conn {
	t.Helper()
	cfg := natsqueue.DefaultConfig()
	cfg.URL = testNATSURL(t)
	cfg.Name = "natsqueue-test"

	nc, err := natsqueue.Connect(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	return nc
}

func newTestDriver(t testing.TB, blockFor time.Duration) (*natsqueue.Driver, *nats.Conn, string) {
	t.Helper()
	nc := newTestConn(t)
	stream := uniqueStream(t)

	t.Cleanup(func() {
		js, err := jetstream.New(nc)
		if err != nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = js.DeleteStream(ctx, stream)
	})

	d, err := natsqueue.NewDriver(nc, natsqueue.DriverOptions{
		Stream:   stream,
		BlockFor: blockFor,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })

	return d, nc, stream
}

func TestDriverContract(t *testing.T) {
	t.Parallel()
	d, _, _ := newTestDriver(t, 0)
	queuetest.TestDriver(t, d)
}

func TestBlockedReserveWakesImmediatelyOnPush(t *testing.T) {
	t.Parallel()
	d, _, _ := newTestDriver(t, 5*time.Second)

	pushedAt := make(chan time.Time, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		time.Sleep(150 * time.Millisecond)
		pushedAt <- time.Now()
		if err := d.Push(context.Background(), "wake-test", []byte(`{"id":"1"}`), 0); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(wg.Wait)

	job, err := d.Reserve(t.Context(), []string{"wake-test"})
	reservedAt := time.Now()
	if err != nil || job == nil {
		t.Fatalf("Reserve() = (%v, %v), want non-nil job", job, err)
	}
	if got := string(job.Payload()); got != `{"id":"1"}` {
		t.Fatalf("Payload() = %q, want %q", got, `{"id":"1"}`)
	}
	if wait := reservedAt.Sub(<-pushedAt); wait > time.Second {
		t.Fatalf("Reserve woke after %s, want immediate wakeup", wait)
	}
	if ok, err := job.Delete(t.Context()); !ok || err != nil {
		t.Fatalf("Delete() = (%t, %v), want (true, nil)", ok, err)
	}
}

func TestBlockedReserveWakesOnDelayedJobDue(t *testing.T) {
	t.Parallel()
	d, _, _ := newTestDriver(t, 4*time.Second)

	if err := d.Push(t.Context(), "delayed-wake", []byte(`{"delayed":true}`), 1500*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	job, err := d.Reserve(t.Context(), []string{"delayed-wake"})
	elapsed := time.Since(start)
	if err != nil || job == nil {
		t.Fatalf("Reserve() = (%v, %v), want delayed job", job, err)
	}
	if elapsed < 1200*time.Millisecond {
		t.Fatalf("delayed job arrived early in %s", elapsed)
	}
	if ok, err := job.Delete(t.Context()); !ok || err != nil {
		t.Fatalf("Delete() = (%t, %v), want (true, nil)", ok, err)
	}
}

func TestBlockedReserveStopsOnContextCancel(t *testing.T) {
	t.Parallel()
	d, _, _ := newTestDriver(t, 30*time.Second)

	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	job, err := d.Reserve(ctx, []string{"empty"})
	if job != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Reserve() = (%v, %v), want (nil, DeadlineExceeded)", job, err)
	}
	if waited := time.Since(start); waited > time.Second {
		t.Fatalf("Reserve returned after %s, want prompt cancellation", waited)
	}
}

func TestMultiQueuePriorityAndSpecialNames(t *testing.T) {
	t.Parallel()
	d, _, _ := newTestDriver(t, 200*time.Millisecond)

	qHigh := "high.priority"
	qLow := "high_priority"
	if err := d.Push(t.Context(), qLow, []byte("low"), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Push(t.Context(), qHigh, []byte("high"), 0); err != nil {
		t.Fatal(err)
	}

	first, err := d.Reserve(t.Context(), []string{qHigh, qLow})
	if err != nil || first == nil || first.Queue() != qHigh || string(first.Payload()) != "high" {
		t.Fatalf("first Reserve = (%v, %v), want high from %s", first, err, qHigh)
	}
	_, _ = first.Delete(t.Context())

	second, err := d.Reserve(t.Context(), []string{qHigh, qLow})
	if err != nil || second == nil || second.Queue() != qLow || string(second.Payload()) != "low" {
		t.Fatalf("second Reserve = (%v, %v), want low from %s", second, err, qLow)
	}
	_, _ = second.Delete(t.Context())
}

func TestDeduplicationID(t *testing.T) {
	t.Parallel()
	d, _, _ := newTestDriver(t, 0)

	p1 := []byte(`{"id":"1","deduplication_id":"order-42"}`)
	p2 := []byte(`{"id":"2","deduplication_id":"order-42"}`)
	if err := d.Push(t.Context(), "dedup", p1, 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Push(t.Context(), "dedup", p2, 0); err != nil {
		t.Fatal(err)
	}

	job, err := d.Reserve(t.Context(), []string{"dedup"})
	if err != nil || job == nil || string(job.Payload()) != string(p1) {
		t.Fatalf("first Reserve = (%v, %v), want first payload", job, err)
	}
	_, _ = job.Delete(t.Context())

	if next, err := d.Reserve(t.Context(), []string{"dedup"}); err != nil || next != nil {
		t.Fatalf("second Reserve = (%v, %v), want (nil, nil) after dedup", next, err)
	}
}

func TestPushBulkAcrossMultipleAtomicBatches(t *testing.T) {
	t.Parallel()
	d, _, _ := newTestDriver(t, 0)

	const total = 1050
	payloads := make([][]byte, total)
	for i := range total {
		payloads[i] = fmt.Appendf(nil, `{"seq":%d}`, i)
	}
	if err := d.PushBulk(t.Context(), "bulk", payloads); err != nil {
		t.Fatalf("PushBulk() error = %v", err)
	}

	sizes, err := d.Sizes(t.Context(), "bulk")
	if err != nil {
		t.Fatal(err)
	}
	if sizes.Pending != total {
		t.Fatalf("Pending = %d, want %d", sizes.Pending, total)
	}

	for i := range total {
		job, err := d.Reserve(t.Context(), []string{"bulk"})
		if err != nil || job == nil {
			t.Fatalf("Reserve[%d] = (%v, %v)", i, job, err)
		}
		want := fmt.Sprintf(`{"seq":%d}`, i)
		if string(job.Payload()) != want {
			t.Fatalf("Reserve[%d] = %q, want %q", i, job.Payload(), want)
		}
		if ok, err := job.Delete(t.Context()); !ok || err != nil {
			t.Fatalf("Delete[%d] = (%t, %v)", i, ok, err)
		}
	}
}

func TestSizesOldestPendingAndDelayed(t *testing.T) {
	t.Parallel()
	d, _, _ := newTestDriver(t, 0)

	dispatched := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	if err := d.Push(t.Context(), "sizes", fmt.Appendf(nil, `{"dispatched_at":%d}`, dispatched.Unix()), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Push(t.Context(), "sizes", []byte(`{}`), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Push(t.Context(), "sizes", []byte(`{}`), time.Hour); err != nil {
		t.Fatal(err)
	}

	sizes, err := d.Sizes(t.Context(), "sizes")
	if err != nil {
		t.Fatal(err)
	}
	if sizes.Pending != 2 || sizes.Delayed != 1 || sizes.Reserved != 0 {
		t.Fatalf("Sizes = %+v, want Pending=2 Delayed=1 Reserved=0", sizes)
	}
	if !sizes.OldestPending.Equal(dispatched) {
		t.Fatalf("OldestPending = %s, want %s", sizes.OldestPending, dispatched)
	}
}

func TestConsumerAutoRecovery(t *testing.T) {
	t.Parallel()
	d, nc, stream := newTestDriver(t, 0)

	if err := d.Push(t.Context(), "recover", []byte("one"), 0); err != nil {
		t.Fatal(err)
	}
	first, err := d.Reserve(t.Context(), []string{"recover"})
	if err != nil || first == nil {
		t.Fatalf("first Reserve = (%v, %v)", first, err)
	}
	_, _ = first.Delete(t.Context())

	// Delete the underlying consumer and verify Reserve recreates it automatically.
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	if err := js.DeleteConsumer(t.Context(), stream, "q_recover"); err != nil {
		t.Fatal(err)
	}

	if err := d.Push(t.Context(), "recover", []byte("two"), 0); err != nil {
		t.Fatal(err)
	}
	second, err := d.Reserve(t.Context(), []string{"recover"})
	if err != nil || second == nil || string(second.Payload()) != "two" {
		t.Fatalf("recovered Reserve = (%v, %v), want two", second, err)
	}
	_, _ = second.Delete(t.Context())
}

func TestStreamValidationAndIdempotentReopen(t *testing.T) {
	t.Parallel()
	d1, nc, stream := newTestDriver(t, 0)
	if err := d1.Push(t.Context(), "idempotent", []byte("ok"), 0); err != nil {
		t.Fatal(err)
	}

	d2, err := natsqueue.NewDriver(nc, natsqueue.DriverOptions{Stream: stream})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d2.Close() })
	job, err := d2.Reserve(t.Context(), []string{"idempotent"})
	if err != nil || job == nil || string(job.Payload()) != "ok" {
		t.Fatalf("reopened driver Reserve = (%v, %v), want ok", job, err)
	}
	_, _ = job.Delete(t.Context())

	// Reject streams with incompatible configuration.
	badStream := uniqueStream(t)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = js.DeleteStream(context.Background(), badStream) })
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name:     badStream,
		Subjects: []string{badStream + ".>"},
	}); err != nil {
		t.Fatal(err)
	}

	badDriver, err := natsqueue.NewDriver(nc, natsqueue.DriverOptions{Stream: badStream})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = badDriver.Close() })
	if err := badDriver.Push(t.Context(), "x", []byte("y"), 0); err == nil || !strings.Contains(err.Error(), "retention") {
		t.Fatalf("incompatible stream Push returned %v, want retention error", err)
	}
}

func TestDriverCheckAndStatus(t *testing.T) {
	t.Parallel()
	d, _, stream := newTestDriver(t, 0)

	if err := d.Check(t.Context()); err != nil {
		t.Fatalf("Check() before stream creation = %v, want nil", err)
	}
	if err := d.Push(t.Context(), "mail.send", []byte("1"), 0); err != nil {
		t.Fatal(err)
	}
	if err := d.Push(t.Context(), "mail.send", []byte("2"), time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := d.Check(t.Context()); err != nil {
		t.Fatalf("Check() after stream creation = %v, want nil", err)
	}

	st, err := d.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !st.Exists || st.Stream != stream || st.Messages != 2 || len(st.Queues) != 1 {
		t.Fatalf("Status = %+v, want Exists=true Messages=2 1 queue", st)
	}
	q := st.Queues[0]
	if q.Pending != 1 || q.Delayed != 1 {
		t.Fatalf("QueueStatus = %+v, want Pending=1 Delayed=1", q)
	}

	// Verify Release(0) increments Attempts and makes the job reservable again.
	job, err := d.Reserve(t.Context(), []string{"mail.send"})
	if err != nil || job == nil {
		t.Fatal(err)
	}
	if ok, err := job.Release(t.Context(), 0); !ok || err != nil {
		t.Fatalf("Release() = (%t, %v)", ok, err)
	}
	again, err := d.Reserve(t.Context(), []string{"mail.send"})
	if err != nil || again == nil || again.Attempts() != 2 {
		t.Fatalf("second Reserve = (%v, %v), want Attempts=2", again, err)
	}
	if ok, err := again.Delete(t.Context()); !ok || err != nil {
		t.Fatal(err)
	}

	// Verify operations after settlement return false.
	if ok, err := again.Renew(t.Context()); ok || err != nil {
		t.Fatalf("Renew after Delete = (%t, %v), want (false, nil)", ok, err)
	}

	var _ queue.BulkPusher = d
	var _ queue.Sizer = d
}

func TestAsyncAckMode(t *testing.T) {
	t.Parallel()
	nc := newTestConn(t)
	stream := uniqueStream(t)
	t.Cleanup(func() {
		js, err := jetstream.New(nc)
		if err != nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = js.DeleteStream(ctx, stream)
	})

	d, err := natsqueue.NewDriver(nc, natsqueue.DriverOptions{
		Stream:   stream,
		AsyncAck: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()

	if err := d.Push(t.Context(), "async", []byte(`{"async":true}`), 0); err != nil {
		t.Fatal(err)
	}
	job, err := d.Reserve(t.Context(), []string{"async"})
	if err != nil || job == nil {
		t.Fatalf("Reserve() = (%v, %v)", job, err)
	}
	if ok, err := job.Delete(t.Context()); !ok || err != nil {
		t.Fatalf("AsyncAck Delete() = (%t, %v), want (true, nil)", ok, err)
	}
	if ok, err := job.Delete(t.Context()); ok || err != nil {
		t.Fatalf("second Delete() = (%t, %v), want (false, nil)", ok, err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}

	// Verify the message is removed from the stream.
	sizes, err := d.Sizes(t.Context(), "async")
	if err != nil {
		t.Fatal(err)
	}
	if sizes.Total() != 0 {
		t.Fatalf("Sizes after AsyncAck Delete = %+v, want Total=0", sizes)
	}
}
