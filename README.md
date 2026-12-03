# laravel-go-natsqueue

English | [简体中文](README.zh-CN.md)

A [Laravel Go](https://laravel.com/go) queue driver and package backed by **NATS 2.15+ JetStream**. Job storage, delayed scheduling, atomic batch publishing, deduplication, and worker wakeup run natively on a single JetStream WorkQueue stream.

## Requirements

- **Go**: 1.27+
- **NATS Server**: 2.15 or later with JetStream enabled (`nats-server -js`)
- **Laravel Go**: `go.laravel.com`

## Installation

```shell
go get github.com/runforyou-ai/laravel-go-natsqueue
```

## Quick Start (Laravel Package)

Register `natsqueue.New()` in `bootstrap/app.go`:

```go
package bootstrap

import (
	"github.com/runforyou-ai/laravel-go-natsqueue"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			natsqueue.New(),
		},
		// ...
	}
}
```

Configure the queue connection in `.env`:

```dotenv
QUEUE_CONNECTION=nats
NATS_URL=nats://127.0.0.1:4222
NATS_QUEUE_STREAM=laravel_jobs
NATS_QUEUE=default
```

Override configuration fields in code when creating the package:

```go
natsqueue.New(func(cfg *natsqueue.Config) {
	cfg.Replicas = 3
	cfg.BlockFor = 10 * time.Second
})
```

### Shared NATS Connection

`Package` registers itself as a Laravel service so application components can reuse the same `*nats.Conn`. The connection opens lazily on first use and is flushed and closed by `App.Close()`:

```go
nc, err := natsqueue.From(ctx).Conn()
```

## Standalone Driver (`NewDriver`)

Construct a `queue.Driver` directly from an existing `*nats.Conn`:

```go
nc, err := natsqueue.Connect(natsqueue.DefaultConfig())
if err != nil {
	return err
}
defer nc.Close()

driver, err := natsqueue.NewDriver(nc, natsqueue.DriverOptions{
	Stream:   "laravel_jobs",
	Replicas: 1,
	BlockFor: 5 * time.Second,
})
if err != nil {
	return err
}
defer driver.Close()
```

When using a caller-managed `*nats.Conn`, `driver.Close()` unsubscribes internal subscriptions and flushes buffered messages, leaving connection closing to the caller. In `DriverOptions`, `BlockFor` defaults to `0` (immediate return), while `DefaultConfig().BlockFor` (used by `Package`) defaults to `5s`.

## Configuration & Environment Variables

| Environment Variable | `Config` Field | Default | Description |
| --- | --- | --- | --- |
| `NATS_QUEUE_CONNECTION` | `Connection` | `nats` | Laravel queue connection name |
| `NATS_QUEUE` | `Queue` | `default` | Default queue name |
| `NATS_URL` | `URL` | `nats://127.0.0.1:4222` | NATS server URL; separate cluster nodes with commas |
| `NATS_CREDENTIALS` | `Credentials` | `""` | Path to a NATS JWT `.creds` file |
| `NATS_NAME` | `Name` | `APP_NAME` or `laravel` | Client name reported to NATS monitoring |
| `NATS_JETSTREAM_DOMAIN` | `Domain` | `""` | Optional JetStream domain |
| `NATS_QUEUE_STREAM` | `Stream` | `laravel_jobs` | JetStream WorkQueue stream name |
| `NATS_QUEUE_REPLICAS` | `Replicas` | `1` | Stream replica count (`1` to `5`; `3` for clustered setups) |
| `NATS_QUEUE_DUPLICATE_WINDOW` | `DuplicateWindow` | `5m` | `Nats-Msg-Id` deduplication window |
| `NATS_QUEUE_BLOCK_FOR` | `BlockFor` | `5s` | Maximum wait duration for `Reserve` on empty queues (`0` returns immediately) |
| `NATS_QUEUE_ASYNC_ACK` | `AsyncAck` | `false` | `true` sends asynchronous `+ACK` in `Delete`; `false` waits for server confirmation |

## JetStream Architecture

All dynamic queues share one `WorkQueuePolicy` + `FileStorage` stream:

1. **WorkQueue Retention**: Jobs leave the stream immediately upon acknowledgement (`DoubleAck` by default, or `+ACK` when `AsyncAck` is `true`). All workers for a queue share one durable pull consumer (`q_<token>`).
2. **Pooled Pull & Shared Notify Subscriptions**: `Reserve` performs single-message `no_wait` pulls over pooled persistent inbox subscriptions (`sync.Pool`), and shares one persistent `.notify.<token>` subscription per active queue for blocking waits.
3. **Server-Side Delayed Scheduling (`AllowMsgSchedules` + `AllowRollup`)**: `Push` with positive delay publishes to `<stream>.delayed.<token>.<id>` with `Nats-Schedule: @at <RFC3339>` and `Nats-Schedule-Target: <stream>.ready.<token>`. Client/server clock skew is calibrated from `StreamInfo.TimeStamp` when opening the stream.
4. **Header-Only Wakeup (`RePublish`)**: Arrivals on `<stream>.ready.*` emit header-only notifications on `<stream>.notify.{{wildcard(1)}}`, waking blocked workers with multi-queue priority order and `--stop-when-empty` intact.
5. **Atomic Batch Publishing (`AllowAtomicPublish`)**: Implements `queue.BulkPusher`, committing chunks of up to 1,000 jobs atomically via `Nats-Batch-Id`, `Nats-Batch-Sequence`, and `Nats-Batch-Commit`.
6. **Direct Inspection (`AllowDirect`)**: Implements `queue.Sizer`, reading the oldest pending message directly to populate `Sizes.OldestPending`.
7. **Native Deduplication (`Nats-Msg-Id`)**: Reads `deduplication_id` from Laravel job payloads and sets `Nats-Msg-Id` (`dedup:<token>:<id>`) within `DuplicateWindow`.
8. **Collision-Free Queue Naming**: ASCII `[a-zA-Z0-9-]` queue names up to 64 characters map directly as subject tokens; all other queue names use Base32Hex encoding with a `q_` prefix (truncated with a SHA-256 suffix past 120 characters). Original queue names are stored in consumer `Metadata["laravel_queue"]`.

## Server Deployment & Persistence

- **Single Node**: Configure NATS JetStream with `sync_interval: 1s` for high throughput, or `sync_interval: always` when every message write requires per-write `fsync`.
- **Cluster**: Run a 3-node JetStream cluster with `NATS_QUEUE_REPLICAS=3`.

## CLI Commands

Installing `Package` registers two Laravel console commands:

- `nats:queue-check`: Verifies NATS connectivity, server version (`>= 2.15`), JetStream availability, and existing stream configuration.
- `nats:queue-status`: Displays stream totals (`messages`, `bytes`, `replicas`, `leader`) and per-queue `Pending`, `Delayed`, `Reserved`, `Redelivered`, `Waiting`, `HasConsumer`, and `LastDelivered` metrics.

## Operational Semantics

- **Lease Renewal & Local Settlement**: Consumer `AckWait` matches `queue.Lease` (`60s`), which active Laravel workers extend via `Renew` (`+WPI`). Each `queue.Reserved` handle tracks local settlement state and lease expiration, returning `(false, nil)` once settled or expired.
- **Delayed Release Accounting**: `Release(ctx, delay)` with a positive delay sends JetStream `-NAK {"delay": ...}` and remains counted under consumer `NumAckPending` (`Sizes.Reserved`) during the delay period.
- **Stream Retention Limits**: Stream limits (`MaxAge`, `MaxMsgs`, `MaxBytes`, `MaxMsgsPerSubject`) remain `0` so queued jobs stay retained until acknowledged or purged; `Check` and stream initialization return an error if an existing stream sets these limits.

## Running Tests

`compose.test.yml` starts a local NATS 2.15 instance with JetStream enabled:

```shell
docker compose -f compose.test.yml up -d --wait
NATS_TEST_URL=nats://127.0.0.1:54222 go test -v -race -count=1 ./...
docker compose -f compose.test.yml down -v
```
