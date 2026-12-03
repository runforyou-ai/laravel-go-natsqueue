package natsqueue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"go.laravel.com/config"
)

const (
	// Minimum required NATS server version (2.15).
	minNATSMajor = 2
	minNATSMinor = 15

	pingInterval = 10 * time.Second
	pingTimeout  = 5 * time.Second
)

// Config defines runtime settings for the NATS queue driver and Laravel package.
type Config struct {
	// Connection is the Laravel queue connection name (default "nats").
	Connection string
	// Queue is the default queue name for this connection (default "default").
	Queue string
	// URL is the NATS server address; separate multiple servers with commas (default "nats://127.0.0.1:4222").
	URL string
	// Credentials is the path to a NATS JWT .creds file.
	Credentials string
	// Name is the client name reported to NATS monitoring.
	Name string
	// Domain is an optional JetStream domain.
	Domain string
	// Stream is the JetStream WorkQueue stream name (default "laravel_jobs").
	Stream string
	// Replicas is the JetStream stream replica count, from 1 to 5 (default 1).
	Replicas int
	// DuplicateWindow is the JetStream Nats-Msg-Id deduplication window (default 5m).
	DuplicateWindow time.Duration
	// BlockFor is the maximum duration Reserve waits on empty queues; 0 returns immediately (default 5s).
	BlockFor time.Duration
	// AsyncAck configures Delete to send asynchronous +ACK when true; false waits for server acknowledgement.
	AsyncAck bool
	// Logger receives connection and queue logs; defaults to slog.Default().
	Logger *slog.Logger
}

// DefaultConfig returns a Config populated with default values.
func DefaultConfig() Config {
	return Config{
		Connection:      "nats",
		Queue:           "default",
		URL:             "nats://127.0.0.1:4222",
		Stream:          "laravel_jobs",
		Replicas:        1,
		DuplicateWindow: 5 * time.Minute,
		BlockFor:        5 * time.Second,
	}
}

// Validate checks all Config fields and returns any validation errors.
func (c Config) Validate() error {
	var errs []error
	if strings.TrimSpace(c.Connection) == "" {
		errs = append(errs, errors.New("natsqueue: connection name is required"))
	}
	if strings.TrimSpace(c.Queue) == "" {
		errs = append(errs, errors.New("natsqueue: default queue name is required"))
	}
	if strings.TrimSpace(c.URL) == "" {
		errs = append(errs, errors.New("natsqueue: url is required"))
	}
	if !validStreamName(c.Stream) {
		errs = append(errs, fmt.Errorf("natsqueue: stream %q must be 1 to 64 letters, digits, '_' or '-'", c.Stream))
	}
	if c.Replicas < 1 || c.Replicas > 5 {
		errs = append(errs, fmt.Errorf("natsqueue: replicas %d must be between 1 and 5", c.Replicas))
	}
	if c.DuplicateWindow < 0 {
		errs = append(errs, errors.New("natsqueue: duplicate_window must not be negative"))
	}
	if c.BlockFor < 0 {
		errs = append(errs, errors.New("natsqueue: block_for must not be negative"))
	}

	return errors.Join(errs...)
}

func readConfig(env *config.Env, appName string) Config {
	defaults := DefaultConfig()
	parseDuration := func(raw string) (time.Duration, error) {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return 0, errors.New("must be a non-negative duration")
		}

		return d, nil
	}

	return Config{
		Connection:      env.String("NATS_QUEUE_CONNECTION", defaults.Connection),
		Queue:           env.String("NATS_QUEUE", defaults.Queue),
		URL:             env.String("NATS_URL", defaults.URL),
		Credentials:     env.String("NATS_CREDENTIALS", ""),
		Name:            env.String("NATS_NAME", cmp.Or(appName, "laravel")),
		Domain:          env.String("NATS_JETSTREAM_DOMAIN", ""),
		Stream:          env.String("NATS_QUEUE_STREAM", defaults.Stream),
		Replicas:        env.Int("NATS_QUEUE_REPLICAS", defaults.Replicas),
		DuplicateWindow: env.Value("NATS_QUEUE_DUPLICATE_WINDOW", defaults.DuplicateWindow, parseDuration),
		BlockFor:        env.Value("NATS_QUEUE_BLOCK_FOR", defaults.BlockFor, parseDuration),
		AsyncAck:        env.Bool("NATS_QUEUE_ASYNC_ACK", false),
	}
}

func (c Config) driverOptions() DriverOptions {
	return DriverOptions{
		Stream:          c.Stream,
		Domain:          c.Domain,
		Replicas:        c.Replicas,
		DuplicateWindow: c.DuplicateWindow,
		BlockFor:        c.BlockFor,
		AsyncAck:        c.AsyncAck,
		Logger:          c.Logger,
	}
}

// Connect opens a NATS connection with automatic reconnect and periodic pings, and verifies that the server runs NATS 2.15 or later.
func Connect(cfg Config) (*nats.Conn, error) {
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, errors.New("natsqueue: url is required")
	}
	logger := componentLogger(cfg.Logger)
	opts := []nats.Option{
		nats.Name(cmp.Or(cfg.Name, "laravel-natsqueue")),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
		nats.PingInterval(pingInterval),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				logger.Warn("nats disconnected", "error", err)
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			logger.Info("nats reconnected", "server", nc.ConnectedUrlRedacted())
		}),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			if sub != nil {
				logger.Error("nats async error", "subject", sub.Subject, "error", err)
				return
			}
			logger.Error("nats async error", "error", err)
		}),
	}
	if cfg.Credentials != "" {
		opts = append(opts, nats.UserCredentials(cfg.Credentials))
	}

	nc, err := nats.Connect(cfg.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("natsqueue: connect to %s: %w", redactURL(cfg.URL), err)
	}
	if err := checkServerVersion(nc); err != nil {
		nc.Close()
		return nil, err
	}
	logger.Info("nats connected", "server", nc.ConnectedUrlRedacted(), "version", nc.ConnectedServerVersion())

	return nc, nil
}

// Ping verifies that nc is connected and reachable with a server round-trip.
func Ping(ctx context.Context, nc *nats.Conn) error {
	if nc == nil {
		return errors.New("natsqueue: nil nats connection")
	}
	if status := nc.Status(); status != nats.CONNECTED {
		return fmt.Errorf("natsqueue: connection status is %s", status)
	}
	pingCtx, cancel := withDefaultTimeout(ctx, pingTimeout)
	defer cancel()
	if err := nc.FlushWithContext(pingCtx); err != nil {
		return fmt.Errorf("natsqueue: ping failed: %w", err)
	}

	return nil
}

func checkServerVersion(nc *nats.Conn) error {
	version := nc.ConnectedServerVersion()
	major, minor, ok := parseMajorMinor(version)
	if ok && (major > minNATSMajor || (major == minNATSMajor && minor >= minNATSMinor)) {
		return nil
	}

	return fmt.Errorf("natsqueue: NATS server version %q is unsupported; requires %d.%d or later", version, minNATSMajor, minNATSMinor)
}

func parseMajorMinor(version string) (major, minor int, ok bool) {
	parts := strings.SplitN(strings.TrimPrefix(version, "v"), ".", 3)
	if len(parts) < 2 {
		return 0, 0, false
	}
	major, err1 := strconv.Atoi(parts[0])
	minorPart := parts[1]
	if idx := strings.IndexFunc(minorPart, func(r rune) bool { return r < '0' || r > '9' }); idx >= 0 {
		minorPart = minorPart[:idx]
	}
	minor, err2 := strconv.Atoi(minorPart)

	return major, minor, err1 == nil && err2 == nil
}

func redactURL(raw string) string {
	urls := strings.Split(raw, ",")
	for i, u := range urls {
		if scheme, rest, ok := strings.Cut(strings.TrimSpace(u), "://"); ok {
			if _, host, hasAuth := strings.Cut(rest, "@"); hasAuth {
				urls[i] = scheme + "://***@" + host
				continue
			}
		}
		urls[i] = strings.TrimSpace(u)
	}

	return strings.Join(urls, ",")
}

func componentLogger(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		logger = slog.Default()
	}

	return logger.With("component", "natsqueue")
}
