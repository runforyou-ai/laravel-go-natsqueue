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
	// minNATSMajor 与 minNATSMinor 定义要求的最低 NATS Server 版本（2.15）。
	minNATSMajor = 2
	minNATSMinor = 15

	pingInterval = 10 * time.Second
	pingTimeout  = 5 * time.Second
)

// Config 定义 NATS 队列驱动与 Laravel 扩展包的运行时配置。
type Config struct {
	// Connection 是注册到 Laravel 队列的 connection 名称，默认 "nats"。
	Connection string
	// Queue 是该连接使用的默认队列名称，默认 "default"。
	Queue string
	// URL 是 NATS 服务地址，多个集群节点以逗号分隔，默认 "nats://127.0.0.1:4222"。
	URL string
	// Credentials 是 JWT 认证使用的 .creds 凭据文件路径。
	Credentials string
	// Name 是展示在 NATS 连接监控中的客户端名称。
	Name string
	// Domain 是可选的 JetStream Domain 名称。
	Domain string
	// Stream 是存放任务消息的 JetStream WorkQueue Stream 名称，默认 "laravel_jobs"。
	Stream string
	// Replicas 是 Stream 副本数（1~5），默认 1。
	Replicas int
	// DuplicateWindow 是 JetStream 基于 Nats-Msg-Id 去重的时间窗口，默认 5m。
	DuplicateWindow time.Duration
	// BlockFor 是 Reserve 空队列时阻塞等待唤醒的最大时长，0 表示立即返回，默认 5s。
	BlockFor time.Duration
	// AsyncAck 为 true 时 Delete 发送异步 +ACK 而非同步 DoubleAck，吞吐更高。
	AsyncAck bool
	// Logger 是接收连接与队列日志的 slog.Logger，为 nil 时使用 slog.Default()。
	Logger *slog.Logger
}

// DefaultConfig 返回默认配置。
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

// Validate 校验 Config 中全部字段的合法性。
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

	return Config{
		Connection:  env.String("NATS_QUEUE_CONNECTION", defaults.Connection),
		Queue:       env.String("NATS_QUEUE", defaults.Queue),
		URL:         env.String("NATS_URL", defaults.URL),
		Credentials: env.String("NATS_CREDENTIALS", ""),
		Name:        env.String("NATS_NAME", cmp.Or(appName, "laravel")),
		Domain:      env.String("NATS_JETSTREAM_DOMAIN", ""),
		Stream:      env.String("NATS_QUEUE_STREAM", defaults.Stream),
		Replicas:    env.Int("NATS_QUEUE_REPLICAS", defaults.Replicas),
		DuplicateWindow: env.Value("NATS_QUEUE_DUPLICATE_WINDOW", defaults.DuplicateWindow, func(raw string) (time.Duration, error) {
			d, err := time.ParseDuration(raw)
			if err != nil || d < 0 {
				return 0, errors.New("isn't a non-negative duration")
			}

			return d, nil
		}),
		BlockFor: env.Value("NATS_QUEUE_BLOCK_FOR", defaults.BlockFor, func(raw string) (time.Duration, error) {
			d, err := time.ParseDuration(raw)
			if err != nil || d < 0 {
				return 0, errors.New("isn't a non-negative duration")
			}

			return d, nil
		}),
		AsyncAck: env.Bool("NATS_QUEUE_ASYNC_ACK", false),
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

// Connect 按框架约定建立 NATS 连接并校验服务端版本达到 2.15 以上。
// 连接配置无限重连与 10 秒心跳探测，断连、重连与异步错误均写入日志。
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

// Ping 执行一次 NATS 往返探测，连接未就绪或服务端不可达时返回错误。
func Ping(ctx context.Context, nc *nats.Conn) error {
	if nc == nil {
		return errors.New("natsqueue: nil nats connection")
	}
	if status := nc.Status(); status != nats.CONNECTED {
		return fmt.Errorf("natsqueue: connection status is %s", status)
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, pingTimeout)
		defer cancel()
	}
	if err := nc.FlushWithContext(ctx); err != nil {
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
