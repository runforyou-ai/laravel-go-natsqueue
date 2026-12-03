// Package natsqueue implements a Laravel Go queue driver and package backed by NATS 2.15+ JetStream.
//
// All queues share a single FileStorage WorkQueue stream configured with:
//   - WorkQueuePolicy: messages are removed upon acknowledgement;
//   - AllowMsgSchedules and AllowRollup: delayed jobs are scheduled natively on the server;
//   - RePublish: arrivals on ready subjects emit header-only notifications for blocking workers;
//   - AllowAtomicPublish: PushBulk commits batches atomically on the server;
//   - AllowDirect: Sizes reads the oldest pending job directly.
package natsqueue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"
	"go.laravel.com/queue"
)

const (
	// maxAtomicBatchSize is the server limit for a single JetStream atomic batch.
	maxAtomicBatchSize = 1000
	// delayedPollInterval is the fallback polling interval during a blocked Reserve.
	delayedPollInterval = 250 * time.Millisecond
	// defaultOpTimeout is the network timeout applied to contexts that carry an open deadline.
	defaultOpTimeout = 5 * time.Second

	// JetStream Atomic Batch Publish header names.
	batchIDHeader       = "Nats-Batch-Id"
	batchSequenceHeader = "Nats-Batch-Sequence"
	batchCommitHeader   = "Nats-Batch-Commit"
)

var (
	pullNoWaitPayload = []byte(`{"batch":1,"no_wait":true}`)
	ackAck            = []byte("+ACK")
	ackNak            = []byte("-NAK")
	ackProgress       = []byte("+WPI")
)

// DriverOptions configures a standalone NATS queue driver.
type DriverOptions struct {
	// Stream is the JetStream WorkQueue stream name (default "laravel_jobs").
	Stream string
	// Domain is an optional JetStream domain.
	Domain string
	// Replicas is the JetStream stream replica count, from 1 to 5 (default 1).
	Replicas int
	// DuplicateWindow is the JetStream Nats-Msg-Id deduplication window (default 5m).
	DuplicateWindow time.Duration
	// BlockFor is the maximum duration Reserve waits on empty queues; 0 returns immediately (default 0).
	BlockFor time.Duration
	// AsyncAck configures Delete to send asynchronous +ACK when true; false waits for server acknowledgement.
	AsyncAck bool
	// Logger receives queue logs; defaults to slog.Default().
	Logger *slog.Logger
}

func (o DriverOptions) withDefaults() DriverOptions {
	defaults := DefaultConfig()
	if o.Stream == "" {
		o.Stream = defaults.Stream
	}
	if o.Replicas == 0 {
		o.Replicas = defaults.Replicas
	}
	if o.DuplicateWindow == 0 {
		o.DuplicateWindow = defaults.DuplicateWindow
	}

	return o
}

func (o DriverOptions) validate() error {
	var errs []error
	if !validStreamName(o.Stream) {
		errs = append(errs, fmt.Errorf("natsqueue: stream %q must be 1 to 64 letters, digits, '_' or '-'", o.Stream))
	}
	if o.Replicas < 1 || o.Replicas > 5 {
		errs = append(errs, fmt.Errorf("natsqueue: replicas %d must be between 1 and 5", o.Replicas))
	}
	if o.DuplicateWindow < 0 {
		errs = append(errs, errors.New("natsqueue: duplicate_window must not be negative"))
	}
	if o.BlockFor < 0 {
		errs = append(errs, errors.New("natsqueue: block_for must not be negative"))
	}

	return errors.Join(errs...)
}

// Driver implements queue.Driver, queue.BulkPusher, queue.Sizer, and io.Closer.
type Driver struct {
	nc       *nats.Conn
	js       jetstream.JetStream
	opts     DriverOptions
	ownsConn bool
	logger   *slog.Logger

	streamMu    sync.Mutex
	streamReady bool
	clockOffset atomic.Int64

	consumerMu sync.RWMutex
	consumers  map[string]bool

	notifyMu   sync.Mutex
	notifySubs map[string]*nats.Subscription
	waiters    map[string]map[chan struct{}]struct{}

	pullPool sync.Pool
	pullMu   sync.Mutex
	pullSubs map[*pullSlot]struct{}
}

type pullSlot struct {
	inbox string
	sub   *nats.Subscription
	ch    chan *nats.Msg
}

// NewDriver creates a Driver backed by a caller-managed *nats.Conn.
// Close unsubscribes internal subscriptions and flushes buffered messages while leaving connection lifecycle to the caller.
func NewDriver(nc *nats.Conn, opts DriverOptions) (*Driver, error) {
	return newDriver(nc, opts, false)
}

func newDriver(nc *nats.Conn, opts DriverOptions, ownsConn bool) (*Driver, error) {
	if nc == nil {
		return nil, errors.New("natsqueue: nil nats connection")
	}
	opts = opts.withDefaults()
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if err := checkServerVersion(nc); err != nil {
		return nil, err
	}

	var js jetstream.JetStream
	var err error
	if opts.Domain != "" {
		js, err = jetstream.NewWithDomain(nc, opts.Domain)
	} else {
		js, err = jetstream.New(nc)
	}
	if err != nil {
		return nil, fmt.Errorf("natsqueue: create jetstream client: %w", err)
	}

	return &Driver{
		nc:         nc,
		js:         js,
		opts:       opts,
		ownsConn:   ownsConn,
		logger:     componentLogger(opts.Logger),
		consumers:  map[string]bool{},
		notifySubs: map[string]*nats.Subscription{},
		waiters:    map[string]map[chan struct{}]struct{}{},
		pullSubs:   map[*pullSlot]struct{}{},
	}, nil
}

// Close unsubscribes internal pull and notify subscriptions, flushes buffered messages, and closes the connection when owned by Driver.
func (d *Driver) Close() error {
	d.notifyMu.Lock()
	for token, sub := range d.notifySubs {
		_ = sub.Unsubscribe()
		delete(d.notifySubs, token)
	}
	clear(d.waiters)
	d.notifyMu.Unlock()

	d.pullMu.Lock()
	for slot := range d.pullSubs {
		_ = slot.sub.Unsubscribe()
		delete(d.pullSubs, slot)
	}
	d.pullMu.Unlock()

	flushErr := d.nc.FlushTimeout(time.Second)
	if d.ownsConn {
		d.nc.Close()
	}

	return flushErr
}

// Push enqueues payload onto queueName. Positive delays use JetStream native message scheduling.
func (d *Driver) Push(ctx context.Context, queueName string, payload []byte, delay time.Duration) error {
	if err := d.ensureStream(ctx); err != nil {
		return err
	}

	opts := []jetstream.PublishOpt{jetstream.WithExpectStream(d.opts.Stream)}
	if dedupID := deduplicationID(payload); dedupID != "" {
		opts = append(opts, jetstream.WithMsgID("dedup:"+encodeQueue(queueName)+":"+dedupID))
	}

	ready := readySubject(d.opts.Stream, queueName)
	if delay > 0 {
		target := scheduleAt(d.serverNow(), delay)
		subject := delayedSubject(d.opts.Stream, queueName, nuid.Next())
		opts = append(opts, jetstream.WithScheduleAt(target), jetstream.WithScheduleTarget(ready))
		_, err := d.js.Publish(ctx, subject, payload, opts...)
		if err != nil {
			return fmt.Errorf("natsqueue: schedule job on %q: %w", queueName, err)
		}

		return nil
	}

	if _, err := d.js.Publish(ctx, ready, payload, opts...); err != nil {
		return fmt.Errorf("natsqueue: push job on %q: %w", queueName, err)
	}

	return nil
}

// PushBulk enqueues payloads atomically in chunks of up to 1000 messages using JetStream atomic batch publish.
func (d *Driver) PushBulk(ctx context.Context, queueName string, payloads [][]byte) error {
	if len(payloads) == 0 {
		return nil
	}
	if len(payloads) == 1 {
		return d.Push(ctx, queueName, payloads[0], 0)
	}
	if err := d.ensureStream(ctx); err != nil {
		return err
	}

	ready := readySubject(d.opts.Stream, queueName)
	token := encodeQueue(queueName)

	for start := 0; start < len(payloads); start += maxAtomicBatchSize {
		chunk := payloads[start:min(start+maxAtomicBatchSize, len(payloads))]
		if err := d.pushAtomicBatch(ctx, ready, token, chunk); err != nil {
			return fmt.Errorf("natsqueue: push bulk on %q: %w", queueName, err)
		}
	}

	return nil
}

func (d *Driver) pushAtomicBatch(ctx context.Context, subject, queueToken string, payloads [][]byte) error {
	batchID := nuid.Next()
	last := len(payloads) - 1

	for i, payload := range payloads {
		hdr := make(nats.Header)
		hdr.Set(batchIDHeader, batchID)
		hdr.Set(batchSequenceHeader, strconv.Itoa(i+1))
		hdr.Set(jetstream.ExpectedStreamHeader, d.opts.Stream)
		if dedupID := deduplicationID(payload); dedupID != "" {
			hdr.Set(jetstream.MsgIDHeader, "dedup:"+queueToken+":"+dedupID)
		}

		msg := &nats.Msg{
			Subject: subject,
			Data:    payload,
			Header:  hdr,
		}
		if i < last {
			if err := d.nc.PublishMsg(msg); err != nil {
				return err
			}
			continue
		}

		hdr.Set(batchCommitHeader, "1")
		reqCtx, cancel := withDefaultTimeout(ctx, defaultOpTimeout)
		resp, err := d.nc.RequestMsgWithContext(reqCtx, msg)
		cancel()
		if err != nil {
			return err
		}

		var ack struct {
			Stream string              `json:"stream"`
			Error  *jetstream.APIError `json:"error,omitempty"`
		}
		if err := json.Unmarshal(resp.Data, &ack); err != nil {
			return fmt.Errorf("decode batch ack: %w", err)
		}
		if ack.Error != nil {
			return ack.Error
		}
		if ack.Stream == "" {
			return errors.New("empty stream in batch ack")
		}
	}

	return nil
}

// Reserve claims one job from the first non-empty queue in queues.
// When BlockFor is positive and all queues are empty, Reserve waits for notify signals or periodic polls until a job arrives, BlockFor elapses, or ctx is canceled.
func (d *Driver) Reserve(ctx context.Context, queues []string) (queue.Reserved, error) {
	if len(queues) == 0 {
		return nil, nil
	}
	if err := d.ensureStream(ctx); err != nil {
		return nil, err
	}

	job, err := d.tryReserve(ctx, queues)
	if job != nil || err != nil || d.opts.BlockFor <= 0 {
		return job, err
	}

	notifyCh := make(chan struct{}, 1)
	cleanup, err := d.subscribeWaiters(ctx, queues, notifyCh)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// Re-check immediately after registering subscriptions to capture jobs enqueued concurrently.
	if job, err := d.tryReserve(ctx, queues); job != nil || err != nil {
		return job, err
	}

	deadline := time.Now().Add(d.opts.BlockFor)
	poll := time.NewTicker(delayedPollInterval)
	defer poll.Stop()
	timeout := time.NewTimer(d.opts.BlockFor)
	defer timeout.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timeout.C:
			return nil, nil
		case <-notifyCh:
		case <-poll.C:
		}

		if !time.Now().Before(deadline) {
			return nil, nil
		}
		job, err := d.tryReserve(ctx, queues)
		if job != nil || err != nil {
			return job, err
		}
	}
}

func (d *Driver) subscribeWaiters(ctx context.Context, queues []string, ch chan struct{}) (func(), error) {
	tokens := make([]string, 0, len(queues))
	addedNew := false

	d.notifyMu.Lock()
	for _, name := range queues {
		token := encodeQueue(name)
		tokens = append(tokens, token)
		set := d.waiters[token]
		if set == nil {
			set = map[chan struct{}]struct{}{}
			d.waiters[token] = set
		}
		set[ch] = struct{}{}

		if d.notifySubs[token] == nil {
			tok := token
			sub, err := d.nc.Subscribe(notifySubject(d.opts.Stream, name), func(*nats.Msg) {
				d.notifyMu.Lock()
				for w := range d.waiters[tok] {
					select {
					case w <- struct{}{}:
					default:
					}
				}
				d.notifyMu.Unlock()
			})
			if err != nil {
				for _, t := range tokens {
					delete(d.waiters[t], ch)
				}
				d.notifyMu.Unlock()
				return nil, fmt.Errorf("natsqueue: subscribe notify for %q: %w", name, err)
			}
			d.notifySubs[token] = sub
			addedNew = true
		}
	}
	d.notifyMu.Unlock()

	cleanup := func() {
		d.notifyMu.Lock()
		for _, token := range tokens {
			delete(d.waiters[token], ch)
		}
		d.notifyMu.Unlock()
	}

	if addedNew {
		if err := flushWithTimeout(ctx, d.nc); err != nil {
			cleanup()
			return nil, err
		}
	}

	return cleanup, nil
}

func (d *Driver) tryReserve(ctx context.Context, queues []string) (queue.Reserved, error) {
	for _, name := range queues {
		msg, err := d.fetchOne(ctx, name)
		if err != nil {
			return nil, err
		}
		if msg == nil {
			continue
		}

		return &reservedJob{
			driver:   d,
			queue:    name,
			ackReply: msg.Reply,
			payload:  msg.Data,
			attempts: parseAckDelivered(msg.Reply),
			deadline: time.Now().Add(queue.Lease),
		}, nil
	}

	return nil, nil
}

func (d *Driver) fetchOne(ctx context.Context, queueName string) (*nats.Msg, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	nextSubj := consumerNextSubject(d.opts.Domain, d.opts.Stream, consumerName(queueName))

	for attempt := range 2 {
		if err := d.ensureConsumer(ctx, queueName); err != nil {
			return nil, err
		}
		msg, err := d.requestNext(ctx, nextSubj)
		if err != nil {
			if attempt == 0 && errors.Is(err, nats.ErrNoResponders) {
				d.logger.WarnContext(ctx, "queue consumer unavailable, recreating", "queue", queueName)
				d.dropConsumer(queueName)
				continue
			}
			return nil, fmt.Errorf("natsqueue: fetch from %q: %w", queueName, err)
		}

		if len(msg.Data) == 0 && len(msg.Header) > 0 {
			if status := msg.Header.Get("Status"); status != "" {
				descr := msg.Header.Get("Description")
				if status == "404" || status == "408" {
					return nil, nil
				}
				if attempt == 0 && (status == "503" || (status == "409" && strings.Contains(strings.ToLower(descr), "consumer deleted"))) {
					d.logger.WarnContext(ctx, "queue consumer missing, recreating", "queue", queueName, "status", status)
					d.dropConsumer(queueName)
					continue
				}
				return nil, fmt.Errorf("natsqueue: pull status %s from %q: %s", status, queueName, descr)
			}
		}

		return msg, nil
	}

	return nil, nil
}

// requestNext pulls one message from nextSubj using a pooled persistent inbox subscription.
func (d *Driver) requestNext(ctx context.Context, nextSubj string) (*nats.Msg, error) {
	slot, err := d.acquirePullSlot()
	if err != nil {
		return nil, err
	}

	if err := d.nc.PublishRequest(nextSubj, slot.inbox, pullNoWaitPayload); err != nil {
		d.discardPullSlot(slot)
		return nil, err
	}

	reqCtx, cancel := withDefaultTimeout(ctx, defaultOpTimeout)
	defer cancel()

	select {
	case msg := <-slot.ch:
		d.pullPool.Put(slot)
		if len(msg.Data) == 0 && msg.Header.Get("Status") == "503" {
			return nil, nats.ErrNoResponders
		}
		return msg, nil
	case <-reqCtx.Done():
		// Unsubscribe timed-out slots so each pooled slot holds a clean inbox.
		d.discardPullSlot(slot)
		return nil, reqCtx.Err()
	}
}

func (d *Driver) acquirePullSlot() (*pullSlot, error) {
	if v := d.pullPool.Get(); v != nil {
		return v.(*pullSlot), nil
	}

	inbox := d.nc.NewInbox()
	ch := make(chan *nats.Msg, 1)
	sub, err := d.nc.Subscribe(inbox, func(m *nats.Msg) {
		select {
		case ch <- m:
		default:
		}
	})
	if err != nil {
		return nil, err
	}
	if err := sub.SetPendingLimits(-1, -1); err != nil {
		_ = sub.Unsubscribe()
		return nil, err
	}

	slot := &pullSlot{inbox: inbox, sub: sub, ch: ch}
	d.pullMu.Lock()
	d.pullSubs[slot] = struct{}{}
	d.pullMu.Unlock()

	return slot, nil
}

func (d *Driver) discardPullSlot(slot *pullSlot) {
	_ = slot.sub.Unsubscribe()
	d.pullMu.Lock()
	delete(d.pullSubs, slot)
	d.pullMu.Unlock()
}

// Clear purges all pending, delayed, and reserved messages for queueName and returns the purged count.
func (d *Driver) Clear(ctx context.Context, queueName string) (int64, error) {
	if err := d.ensureStream(ctx); err != nil {
		return 0, err
	}

	var total uint64
	for _, filter := range []string{
		readySubject(d.opts.Stream, queueName),
		delayedFilter(d.opts.Stream, queueName),
	} {
		purged, err := d.purgeSubject(ctx, filter)
		if err != nil {
			return int64(total), err
		}
		total += purged
	}
	if total > 0 {
		d.logger.InfoContext(ctx, "cleared queue", "queue", queueName, "purged", total)
	}

	return int64(total), nil
}

func (d *Driver) purgeSubject(ctx context.Context, filter string) (uint64, error) {
	reqBody, err := json.Marshal(struct {
		Filter string `json:"filter"`
	}{Filter: filter})
	if err != nil {
		return 0, err
	}
	reqCtx, cancel := withDefaultTimeout(ctx, defaultOpTimeout)
	defer cancel()
	resp, err := d.nc.RequestWithContext(reqCtx, purgeAPISubject(d.opts.Domain, d.opts.Stream), reqBody)
	if err != nil {
		return 0, fmt.Errorf("natsqueue: purge %q: %w", filter, err)
	}

	var out struct {
		Purged uint64              `json:"purged"`
		Error  *jetstream.APIError `json:"error,omitempty"`
	}
	if err := json.Unmarshal(resp.Data, &out); err != nil {
		return 0, fmt.Errorf("natsqueue: decode purge response for %q: %w", filter, err)
	}
	if out.Error != nil {
		return 0, out.Error
	}

	return out.Purged, nil
}

// Sizes reports the pending, delayed, and reserved counts plus the oldest pending dispatch time for queueName.
func (d *Driver) Sizes(ctx context.Context, queueName string) (queue.Sizes, error) {
	if err := d.ensureStream(ctx); err != nil {
		return queue.Sizes{}, err
	}

	s, err := d.js.Stream(ctx, d.opts.Stream)
	if err != nil {
		return queue.Sizes{}, fmt.Errorf("natsqueue: stream %s: %w", d.opts.Stream, err)
	}

	ready := readySubject(d.opts.Stream, queueName)
	var sizes queue.Sizes
	var nextSeq uint64 = 1

	c, err := d.js.Consumer(ctx, d.opts.Stream, consumerName(queueName))
	switch {
	case err == nil:
		info, infoErr := c.Info(ctx)
		if infoErr != nil {
			return queue.Sizes{}, fmt.Errorf("natsqueue: consumer info %q: %w", queueName, infoErr)
		}
		sizes.Pending = int64(info.NumPending)
		sizes.Reserved = int64(info.NumAckPending)
		nextSeq = info.Delivered.Stream + 1
	case errors.Is(err, jetstream.ErrConsumerNotFound):
		readyInfo, infoErr := s.Info(ctx, jetstream.WithSubjectFilter(ready))
		if infoErr != nil {
			return queue.Sizes{}, fmt.Errorf("natsqueue: stream info for %q: %w", queueName, infoErr)
		}
		sizes.Pending = int64(readyInfo.State.Subjects[ready])
	default:
		return queue.Sizes{}, fmt.Errorf("natsqueue: consumer %q: %w", queueName, err)
	}

	delayedInfo, err := s.Info(ctx, jetstream.WithSubjectFilter(delayedFilter(d.opts.Stream, queueName)))
	if err != nil {
		return queue.Sizes{}, fmt.Errorf("natsqueue: delayed info for %q: %w", queueName, err)
	}
	for _, n := range delayedInfo.State.Subjects {
		sizes.Delayed += int64(n)
	}

	if sizes.Pending > 0 {
		raw, getErr := s.GetMsg(ctx, nextSeq, jetstream.WithGetMsgSubject(ready))
		if getErr == nil {
			sizes.OldestPending = oldestTime(raw)
		} else if !errors.Is(getErr, jetstream.ErrMsgNotFound) {
			return queue.Sizes{}, fmt.Errorf("natsqueue: get oldest pending on %q: %w", queueName, getErr)
		}
	}

	return sizes, nil
}

func oldestTime(raw *jetstream.RawStreamMsg) time.Time {
	var body struct {
		DispatchedAt int64 `json:"dispatched_at"`
	}
	if json.Unmarshal(raw.Data, &body) == nil && body.DispatchedAt > 0 {
		return time.Unix(body.DispatchedAt, 0)
	}

	return raw.Time
}

func (d *Driver) ensureStream(ctx context.Context) error {
	d.streamMu.Lock()
	defer d.streamMu.Unlock()
	if d.streamReady {
		return nil
	}

	want := d.desiredStreamConfig()
	before := time.Now()
	s, err := d.js.CreateStream(ctx, want)
	after := time.Now()
	if err == nil {
		if info := s.CachedInfo(); info != nil {
			d.calibrateClock(before, after, info.TimeStamp)
		}
		d.logger.Info("jetstream stream created", "stream", d.opts.Stream, "replicas", d.opts.Replicas)
		d.streamReady = true
		return nil
	}
	if !errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
		return fmt.Errorf("natsqueue: create stream %s: %w", d.opts.Stream, err)
	}

	s, err = d.js.Stream(ctx, d.opts.Stream)
	if err != nil {
		return fmt.Errorf("natsqueue: load stream %s: %w", d.opts.Stream, err)
	}
	before = time.Now()
	info, err := s.Info(ctx)
	after = time.Now()
	if err != nil {
		return fmt.Errorf("natsqueue: inspect stream %s: %w", d.opts.Stream, err)
	}
	d.calibrateClock(before, after, info.TimeStamp)
	have := info.Config
	if err := validateExistingStream(have, want); err != nil {
		return err
	}

	needUpdate := have.Replicas != want.Replicas || have.Duplicates < want.Duplicates
	if needUpdate {
		have.Replicas = want.Replicas
		have.Duplicates = max(have.Duplicates, want.Duplicates)
		if _, err := d.js.UpdateStream(ctx, have); err != nil {
			return fmt.Errorf("natsqueue: update stream %s: %w", d.opts.Stream, err)
		}
		d.logger.Info("jetstream stream updated", "stream", d.opts.Stream, "replicas", have.Replicas, "duplicates", have.Duplicates)
	}

	d.streamReady = true
	return nil
}

func (d *Driver) desiredStreamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:               d.opts.Stream,
		Description:        "Laravel Go queue jobs",
		Subjects:           []string{d.opts.Stream + ".ready.>", d.opts.Stream + ".delayed.>"},
		Retention:          jetstream.WorkQueuePolicy,
		Storage:            jetstream.FileStorage,
		Replicas:           d.opts.Replicas,
		Duplicates:         d.opts.DuplicateWindow,
		AllowRollup:        true,
		AllowDirect:        true,
		AllowMsgSchedules:  true,
		AllowAtomicPublish: true,
		RePublish: &jetstream.RePublish{
			Source:      d.opts.Stream + ".ready.*",
			Destination: d.opts.Stream + ".notify.{{wildcard(1)}}",
			HeadersOnly: true,
		},
	}
}

func validateExistingStream(have, want jetstream.StreamConfig) error {
	switch {
	case have.Retention != want.Retention:
		return fmt.Errorf("natsqueue: stream %s has retention %s, want %s", want.Name, have.Retention, want.Retention)
	case have.Storage != want.Storage:
		return fmt.Errorf("natsqueue: stream %s has storage %s, want %s", want.Name, have.Storage, want.Storage)
	case !slices.Equal(have.Subjects, want.Subjects):
		return fmt.Errorf("natsqueue: stream %s has subjects %v, want %v", want.Name, have.Subjects, want.Subjects)
	case !have.AllowRollup || !have.AllowDirect || !have.AllowMsgSchedules || !have.AllowAtomicPublish:
		return fmt.Errorf("natsqueue: stream %s is missing required capabilities (AllowRollup, AllowDirect, AllowMsgSchedules, AllowAtomicPublish)", want.Name)
	case have.RePublish == nil || have.RePublish.Source != want.RePublish.Source || have.RePublish.Destination != want.RePublish.Destination || !have.RePublish.HeadersOnly:
		return fmt.Errorf("natsqueue: stream %s has incompatible RePublish configuration", want.Name)
	case have.MaxAge > 0 || have.MaxMsgs > 0 || have.MaxBytes > 0 || have.MaxMsgsPerSubject > 0:
		return fmt.Errorf("natsqueue: stream %s sets message limits or max_age, which can discard queued jobs", want.Name)
	}

	return nil
}

func (d *Driver) ensureConsumer(ctx context.Context, queueName string) error {
	d.consumerMu.RLock()
	ready := d.consumers[queueName]
	d.consumerMu.RUnlock()
	if ready {
		return nil
	}

	d.consumerMu.Lock()
	defer d.consumerMu.Unlock()
	if d.consumers[queueName] {
		return nil
	}

	name := consumerName(queueName)
	subject := readySubject(d.opts.Stream, queueName)
	_, err := d.js.CreateOrUpdateConsumer(ctx, d.opts.Stream, jetstream.ConsumerConfig{
		Durable:       name,
		Description:   "Laravel queue " + queueName,
		FilterSubject: subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       queue.Lease,
		MaxDeliver:    -1,
		MaxAckPending: -1,
		Metadata:      map[string]string{"laravel_queue": queueName},
	})
	if err != nil {
		return fmt.Errorf("natsqueue: ensure consumer for %q: %w", queueName, err)
	}
	d.consumers[queueName] = true

	return nil
}

func (d *Driver) dropConsumer(queueName string) {
	d.consumerMu.Lock()
	delete(d.consumers, queueName)
	d.consumerMu.Unlock()
}

// reservedJob represents a single leased JetStream message; Renew, Delete, and Release
// operate while the job is unsettled and within its local lease deadline.
type reservedJob struct {
	driver   *Driver
	queue    string
	ackReply string
	payload  []byte
	attempts int

	mu       sync.Mutex
	settled  bool
	deadline time.Time
}

func (j *reservedJob) Queue() string   { return j.queue }
func (j *reservedJob) Payload() []byte { return j.payload }
func (j *reservedJob) Attempts() int   { return j.attempts }

func (j *reservedJob) Renew(ctx context.Context) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.settled || !time.Now().Before(j.deadline) {
		return false, nil
	}
	if err := j.driver.nc.Publish(j.ackReply, ackProgress); err != nil {
		return false, err
	}
	if err := flushWithTimeout(ctx, j.driver.nc); err != nil {
		return false, err
	}
	j.deadline = time.Now().Add(queue.Lease)

	return true, nil
}

func (j *reservedJob) Delete(ctx context.Context) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.settled || !time.Now().Before(j.deadline) {
		return false, nil
	}
	if j.driver.opts.AsyncAck {
		if err := j.driver.nc.Publish(j.ackReply, ackAck); err != nil {
			return false, err
		}
		j.settled = true
		return true, nil
	}

	reqCtx, cancel := withDefaultTimeout(ctx, defaultOpTimeout)
	defer cancel()
	if _, err := j.driver.nc.RequestWithContext(reqCtx, j.ackReply, ackAck); err != nil {
		return false, err
	}
	j.settled = true

	return true, nil
}

func (j *reservedJob) Release(ctx context.Context, delay time.Duration) (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.settled || !time.Now().Before(j.deadline) {
		return false, nil
	}
	if delay > 0 {
		body := fmt.Appendf(nil, `-NAK {"delay": %d}`, delay.Nanoseconds())
		if err := j.driver.nc.Publish(j.ackReply, body); err != nil {
			return false, err
		}
	} else {
		if err := j.driver.nc.Publish(j.ackReply, ackNak); err != nil {
			return false, err
		}
		if err := j.driver.nc.Publish(notifySubject(j.driver.opts.Stream, j.queue), nil); err != nil {
			j.driver.logger.WarnContext(ctx, "notify after release failed", "queue", j.queue, "error", err)
		}
	}
	if err := flushWithTimeout(ctx, j.driver.nc); err != nil {
		return false, err
	}
	j.settled = true

	return true, nil
}

func withDefaultTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}

	return context.WithTimeout(ctx, d)
}

func flushWithTimeout(ctx context.Context, nc *nats.Conn) error {
	flushCtx, cancel := withDefaultTimeout(ctx, defaultOpTimeout)
	defer cancel()

	return nc.FlushWithContext(flushCtx)
}

func (d *Driver) calibrateClock(before, after, serverTS time.Time) {
	if serverTS.IsZero() {
		return
	}
	mid := before.Add(after.Sub(before) / 2)
	offset := serverTS.Sub(mid)
	d.clockOffset.Store(int64(offset))
	if offset.Abs() > time.Second {
		d.logger.Warn("clock skew detected between client and NATS server", "offset", offset.Round(time.Millisecond))
	}
}

func (d *Driver) serverNow() time.Time {
	return time.Now().UTC().Add(time.Duration(d.clockOffset.Load()))
}

func deduplicationID(payload []byte) string {
	var body struct {
		DeduplicationID string `json:"deduplication_id"`
	}
	if json.Unmarshal(payload, &body) != nil {
		return ""
	}

	return body.DeduplicationID
}
