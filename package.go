package natsqueue

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	laravel "go.laravel.com"
	"go.laravel.com/queue"
)

// Package installs the NATS queue driver, shared service, and console commands into a Laravel Go application.
type Package struct {
	configure []func(cfg *Config)

	mu   sync.RWMutex
	cfg  Config
	lazy *lazyDriver
}

// New creates a Package. Optional configure callbacks run in order after reading environment variables.
func New(configure ...func(cfg *Config)) *Package {
	return &Package{configure: configure}
}

// Register binds the NATS queue connection, package service, and console commands to app.
// Each call rebuilds the configuration and creates a lazy driver that connects on first use.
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

// From retrieves the registered *Package from a request, job, or command context.
func From(ctx context.Context) *Package {
	return laravel.ServicesOf[*Package](ctx)
}

// Config returns a copy of the active package configuration.
func (p *Package) Config() Config {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.cfg
}

// Driver returns the underlying *Driver, opening the NATS connection on first call.
func (p *Package) Driver() (*Driver, error) {
	p.mu.RLock()
	lazy := p.lazy
	p.mu.RUnlock()
	if lazy == nil {
		return nil, errNotRegistered
	}

	return lazy.get()
}

// Conn returns the shared *nats.Conn managed by the package, opening it on first call.
func (p *Package) Conn() (*nats.Conn, error) {
	d, err := p.Driver()
	if err != nil {
		return nil, err
	}

	return d.nc, nil
}

var errNotRegistered = errors.New("natsqueue: package has not been registered in a Laravel application")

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
