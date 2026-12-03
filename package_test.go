package natsqueue_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"

	"github.com/runforyou-ai/laravel-go-natsqueue"
)

type recordedJob struct {
	Message string `json:"message"`
}

type jobRecorder struct {
	mu       sync.Mutex
	messages []string
	done     chan struct{}
}

func (r *jobRecorder) add(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, msg)
	if r.done != nil {
		select {
		case r.done <- struct{}{}:
		default:
		}
	}
}

func (r *jobRecorder) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.messages))
	copy(out, r.messages)

	return out
}

func (j recordedJob) Handle(ctx context.Context) error {
	laravel.ServicesOf[*jobRecorder](ctx).add(j.Message)

	return nil
}

func newTestApp(t *testing.T, pkg *natsqueue.Package, rec *jobRecorder, with ...laraveltest.Option) *laraveltest.Client {
	t.Helper()
	stream := uniqueStream(t)
	url := testNATSURL(t)

	t.Cleanup(func() {
		nc, err := natsqueue.Connect(natsqueue.Config{URL: url, Name: "cleanup"})
		if err != nil {
			return
		}
		defer nc.Close()
		js, err := jetstream.New(nc)
		if err != nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = js.DeleteStream(ctx, stream)
	})

	opts := []laraveltest.Option{
		laraveltest.Env(map[string]string{
			"NATS_URL":              url,
			"NATS_QUEUE_STREAM":     stream,
			"NATS_QUEUE_BLOCK_FOR":  "0s",
			"NATS_QUEUE_CONNECTION": "nats",
			"NATS_QUEUE":            "default",
		}),
		laraveltest.Queue("nats"),
	}
	opts = append(opts, with...)

	var services func(*config.Env, *laravel.App) any
	if rec != nil {
		services = func(*config.Env, *laravel.App) any { return rec }
	}

	return laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{pkg},
		Jobs:     []any{recordedJob{}},
		Services: services,
	}, opts...)
}

func TestPackageRegistersConnectionAndSupportsRepeatedRegister(t *testing.T) {
	t.Parallel()
	pkg := natsqueue.New(func(cfg *natsqueue.Config) {
		cfg.Queue = "emails"
	})

	// 模拟框架在收集元数据与正式构建应用时在同一 Package 值上多次调用 Register。
	for range 2 {
		app, err := laravel.New(laravel.Options{
			Config:   laraveltest.Config(),
			Env:      config.NewEnv(map[string]string{"NATS_URL": testNATSURL(t)}),
			Packages: []laravel.Package{pkg},
		})
		if err != nil {
			t.Fatalf("laravel.New() error = %v", err)
		}
		if err := app.Close(); err != nil {
			t.Fatalf("app.Close() error = %v", err)
		}
	}

	client := newTestApp(t, pkg, &jobRecorder{})
	cfg := pkg.Config()
	if cfg.Queue != "emails" {
		t.Fatalf("Config().Queue = %q, want emails", cfg.Queue)
	}
	if _, err := natsqueue.From(client.Context()).Conn(); err != nil {
		t.Fatalf("From(ctx).Conn() error = %v", err)
	}
}

func TestInvalidPackageConfigStopsApplicationBoot(t *testing.T) {
	t.Parallel()

	_, err := laravel.New(laravel.Options{
		Config:   laraveltest.Config(),
		Env:      config.NewEnv(map[string]string{"NATS_QUEUE_REPLICAS": "99"}),
		Packages: []laravel.Package{natsqueue.New()},
	})
	if err == nil || !strings.Contains(err.Error(), "replicas") {
		t.Fatalf("laravel.New() = %v, want replicas validation error", err)
	}
}

func TestLaravelEndToEndQueueWorkAndCommands(t *testing.T) {
	t.Parallel()

	rec := &jobRecorder{}
	pkg := natsqueue.New()
	client := newTestApp(t, pkg, rec)

	client.Command("nats:queue-check").
		AssertSuccessful().
		AssertErrorOutputContains("is ready")

	if _, err := queue.Dispatch(client.Context(), recordedJob{Message: "hello"}); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Dispatch(client.Context(), recordedJob{Message: "world"}); err != nil {
		t.Fatal(err)
	}

	client.Command("nats:queue-status").
		AssertSuccessful().
		AssertOutputContains("default").
		AssertOutputContains("stream:")

	client.Command("queue:work --stop-when-empty").AssertSuccessful()

	got := rec.list()
	if len(got) != 2 || got[0] != "hello" || got[1] != "world" {
		t.Fatalf("processed jobs = %v, want [hello world]", got)
	}
}

func TestLaravelEndToEndDelayedDispatch(t *testing.T) {
	t.Parallel()

	rec := &jobRecorder{}
	pkg := natsqueue.New()
	client := newTestApp(t, pkg, rec)

	if _, err := queue.Delay(1500*time.Millisecond).Dispatch(client.Context(), recordedJob{Message: "later"}); err != nil {
		t.Fatal(err)
	}

	// 未到期时不执行。
	client.Command("queue:work --stop-when-empty").AssertSuccessful()
	if len(rec.list()) != 0 {
		t.Fatalf("delayed job ran prematurely: %v", rec.list())
	}

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		client.Command("queue:work --stop-when-empty").AssertSuccessful()
		if len(rec.list()) == 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	got := rec.list()
	if len(got) != 1 || got[0] != "later" {
		t.Fatalf("delayed job not processed in time: %v", got)
	}
}
