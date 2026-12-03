package natsqueue

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	laravel "go.laravel.com"
	"go.laravel.com/queue"
)

// Package 将 NATS 队列驱动作为标准 Laravel Go Package 安装到应用中。
// 通过 Register 注册 QueueConnection、共享服务以及 nats:queue-check / nats:queue-status 命令。
type Package struct {
	configure []func(cfg *Config)

	mu   sync.RWMutex
	cfg  Config
	lazy *lazyDriver
}

// New 返回一个 NATS 队列 Package。传入的 configure 函数按顺序在环境变量读取之后修改配置。
func New(configure ...func(cfg *Config)) *Package {
	return &Package{configure: configure}
}

// Register 将 NATS 队列连接、服务实例与诊断命令注册到 Laravel 应用。
// Laravel 可能在同一 Package 值上多次调用 Register，因此每次调用都按同一配置重新装配，
// 并延迟到首次使用队列或连接时再建立 NATS TCP 连接。
func (p *Package) Register(app *laravel.Registrar) error {
	appName := ""
	if appCfg := app.Config(); appCfg != nil {
		appName = appCfg.App.Name
	}

	cfg := readConfig(app.Env(), appName)
	for _, change := range p.configure {
		if change != nil {
			change(&cfg)
		}
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	lazy := newLazyDriver(cfg)

	p.mu.Lock()
	p.cfg = cfg
	p.lazy = lazy
	p.mu.Unlock()

	app.Services(p)
	app.QueueConnection(cfg.Connection, queue.Connection{
		Driver: lazy,
		Queue:  cfg.Queue,
	})
	app.Commands(
		&checkCommand{pkg: p},
		&statusCommand{pkg: p},
	)

	return nil
}

// From 从请求、任务或命令的 context 中返回已安装的 *Package 实例。
func From(ctx context.Context) *Package {
	return laravel.ServicesOf[*Package](ctx)
}

// Config 返回当前生效的配置副本。
func (p *Package) Config() Config {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.cfg
}

// Driver 返回底层 *Driver，首次调用时按配置建立 NATS 连接。
func (p *Package) Driver() (*Driver, error) {
	p.mu.RLock()
	lazy := p.lazy
	p.mu.RUnlock()
	if lazy == nil {
		return nil, errNotRegistered
	}

	return lazy.get()
}

// Conn 返回包管理的共享 *nats.Conn，供应用其它组件复用，首次调用时建立连接。
func (p *Package) Conn() (*nats.Conn, error) {
	d, err := p.Driver()
	if err != nil {
		return nil, err
	}

	return d.nc, nil
}

var errNotRegistered = &notRegisteredError{}

type notRegisteredError struct{}

func (*notRegisteredError) Error() string {
	return "natsqueue: package has not been registered in a Laravel application"
}

type lazyDriver struct {
	init        func() (*Driver, error)
	initialized atomic.Bool
}

func newLazyDriver(cfg Config) *lazyDriver {
	var l lazyDriver
	l.init = sync.OnceValues(func() (*Driver, error) {
		nc, err := Connect(cfg)
		if err != nil {
			return nil, err
		}
		d, err := newDriver(nc, cfg.driverOptions(), true)
		if err != nil {
			nc.Close()
			return nil, err
		}
		l.initialized.Store(true)

		return d, nil
	})

	return &l
}

func (l *lazyDriver) get() (*Driver, error) {
	return l.init()
}

func (l *lazyDriver) Push(ctx context.Context, queueName string, payload []byte, delay time.Duration) error {
	d, err := l.get()
	if err != nil {
		return err
	}

	return d.Push(ctx, queueName, payload, delay)
}

func (l *lazyDriver) PushBulk(ctx context.Context, queueName string, payloads [][]byte) error {
	d, err := l.get()
	if err != nil {
		return err
	}

	return d.PushBulk(ctx, queueName, payloads)
}

func (l *lazyDriver) Reserve(ctx context.Context, queues []string) (queue.Reserved, error) {
	d, err := l.get()
	if err != nil {
		return nil, err
	}

	return d.Reserve(ctx, queues)
}

func (l *lazyDriver) Clear(ctx context.Context, queueName string) (int64, error) {
	d, err := l.get()
	if err != nil {
		return 0, err
	}

	return d.Clear(ctx, queueName)
}

func (l *lazyDriver) Sizes(ctx context.Context, queueName string) (queue.Sizes, error) {
	d, err := l.get()
	if err != nil {
		return queue.Sizes{}, err
	}

	return d.Sizes(ctx, queueName)
}

func (l *lazyDriver) Close() error {
	if !l.initialized.Load() {
		return nil
	}
	d, err := l.get()
	if err != nil {
		return nil
	}

	return d.Close()
}
