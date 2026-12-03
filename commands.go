package natsqueue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.laravel.com/console"
)

// StreamStatus summarizes the JetStream stream and its per-queue states.
type StreamStatus struct {
	Stream   string
	Exists   bool
	Messages uint64
	Bytes    uint64
	Replicas int
	Leader   string
	Queues   []QueueStatus
}

// QueueStatus summarizes pending, delayed, and consumer delivery state for a single queue.
type QueueStatus struct {
	Queue         string
	HasConsumer   bool
	Pending       uint64
	Delayed       uint64
	Reserved      int
	Redelivered   int
	Waiting       int
	LastDelivered time.Time
}

// Check verifies NATS connectivity, server version (>= 2.15), JetStream availability, and existing stream configuration.
func (d *Driver) Check(ctx context.Context) error {
	if err := Ping(ctx, d.nc); err != nil {
		return err
	}
	if err := checkServerVersion(d.nc); err != nil {
		return err
	}
	if _, err := d.js.AccountInfo(ctx); err != nil {
		return fmt.Errorf("natsqueue: jetstream unavailable: %w", err)
	}

	s, err := d.js.Stream(ctx, d.opts.Stream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("natsqueue: inspect stream %s: %w", d.opts.Stream, err)
	}
	info, err := s.Info(ctx)
	if err != nil {
		return fmt.Errorf("natsqueue: stream info %s: %w", d.opts.Stream, err)
	}

	return validateExistingStream(info.Config, d.desiredStreamConfig())
}

// Status inspects the JetStream stream and its consumers to build a StreamStatus snapshot.
func (d *Driver) Status(ctx context.Context) (StreamStatus, error) {
	status := StreamStatus{Stream: d.opts.Stream}

	s, err := d.js.Stream(ctx, d.opts.Stream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return status, nil
	}
	if err != nil {
		return StreamStatus{}, fmt.Errorf("natsqueue: stream %s: %w", d.opts.Stream, err)
	}

	info, err := s.Info(ctx, jetstream.WithSubjectFilter(d.opts.Stream+".>"))
	if err != nil {
		return StreamStatus{}, fmt.Errorf("natsqueue: stream info %s: %w", d.opts.Stream, err)
	}

	status.Exists = true
	status.Messages = info.State.Msgs
	status.Bytes = info.State.Bytes
	status.Replicas = info.Config.Replicas
	if info.Cluster != nil {
		status.Leader = info.Cluster.Leader
	}

	readyPrefix := d.opts.Stream + ".ready."
	delayedPrefix := d.opts.Stream + ".delayed."
	byToken := map[string]*QueueStatus{}
	ensureToken := func(token string) *QueueStatus {
		if q, ok := byToken[token]; ok {
			return q
		}
		q := &QueueStatus{Queue: token}
		byToken[token] = q

		return q
	}

	for subject, count := range info.State.Subjects {
		switch {
		case strings.HasPrefix(subject, readyPrefix):
			token := strings.TrimPrefix(subject, readyPrefix)
			q := ensureToken(token)
			q.Pending = count
		case strings.HasPrefix(subject, delayedPrefix):
			rest := strings.TrimPrefix(subject, delayedPrefix)
			if token, _, ok := strings.Cut(rest, "."); ok && token != "" {
				q := ensureToken(token)
				q.Delayed += count
			}
		}
	}

	consumers := s.ListConsumers(ctx)
	for ci := range consumers.Info() {
		token, ok := strings.CutPrefix(ci.Config.FilterSubject, readyPrefix)
		if !ok {
			continue
		}
		q := ensureToken(token)
		if rawName := ci.Config.Metadata["laravel_queue"]; rawName != "" {
			q.Queue = rawName
		}
		q.HasConsumer = true
		q.Pending = ci.NumPending
		q.Reserved = ci.NumAckPending
		q.Redelivered = ci.NumRedelivered
		q.Waiting = ci.NumWaiting
		if ci.Delivered.Last != nil {
			q.LastDelivered = *ci.Delivered.Last
		}
	}
	if err := consumers.Err(); err != nil {
		return StreamStatus{}, fmt.Errorf("natsqueue: list consumers of %s: %w", d.opts.Stream, err)
	}

	status.Queues = make([]QueueStatus, 0, len(byToken))
	for _, q := range byToken {
		status.Queues = append(status.Queues, *q)
	}
	slices.SortFunc(status.Queues, func(a, b QueueStatus) int {
		return strings.Compare(a.Queue, b.Queue)
	})

	return status, nil
}

type checkCommand struct {
	pkg *Package
}

func (*checkCommand) Name() string { return "nats:queue-check" }
func (*checkCommand) Description() string {
	return "Check NATS server version, JetStream, and queue stream health"
}

func (cmd *checkCommand) Run(ctx context.Context, c *console.Console) error {
	d, err := cmd.pkg.Driver()
	if err != nil {
		return err
	}
	if err := d.Check(ctx); err != nil {
		return err
	}

	c.Successf("NATS queue connection %q is ready (server %s, stream %s).",
		cmd.pkg.Config().Connection,
		d.nc.ConnectedServerVersion(),
		d.opts.Stream,
	)

	return nil
}

type statusCommand struct {
	pkg *Package
}

func (*statusCommand) Name() string { return "nats:queue-status" }
func (*statusCommand) Description() string {
	return "Show NATS JetStream stream and queue depth status"
}

func (cmd *statusCommand) Run(ctx context.Context, c *console.Console) error {
	d, err := cmd.pkg.Driver()
	if err != nil {
		return err
	}
	st, err := d.Status(ctx)
	if err != nil {
		return err
	}
	if !st.Exists {
		c.Infof("Stream %s does not exist yet (will be created on first push or reserve).", st.Stream)
		return nil
	}

	summary := fmt.Sprintf("stream: %s | messages: %d | bytes: %d | replicas: %d", st.Stream, st.Messages, st.Bytes, st.Replicas)
	if st.Leader != "" {
		summary += " | leader: " + st.Leader
	}
	c.Line(summary)

	if len(st.Queues) == 0 {
		c.Info("No active queues on stream.")
		return nil
	}

	rows := make([][]string, 0, len(st.Queues))
	for _, q := range st.Queues {
		lastDelivered := "-"
		if !q.LastDelivered.IsZero() {
			lastDelivered = q.LastDelivered.Local().Format(time.DateTime)
		}
		rows = append(rows, []string{
			q.Queue,
			strconv.FormatUint(q.Pending, 10),
			strconv.FormatUint(q.Delayed, 10),
			strconv.Itoa(q.Reserved),
			strconv.Itoa(q.Redelivered),
			strconv.Itoa(q.Waiting),
			strconv.FormatBool(q.HasConsumer),
			lastDelivered,
		})
	}
	c.Table([]string{"QUEUE", "PENDING", "DELAYED", "RESERVED", "REDELIVERED", "WAITING", "CONSUMER", "LAST DELIVERED"}, rows)

	return nil
}
