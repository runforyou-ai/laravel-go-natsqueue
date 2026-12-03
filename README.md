# laravel-go-natsqueue

基于 **NATS 2.15+ JetStream** 的 [Laravel Go](https://laravel.com/go) 队列驱动与扩展包。不依赖任何数据库表或外部缓存存储，直接使用 NATS 高版本原生能力实现工作队列、延迟任务、原子批提交与实时阻塞唤醒。

## 前置要求

- **Go**：1.27+
- **NATS Server**：**2.15 或更高版本**，启动时必须开启 JetStream（`nats-server -js`）
- **Laravel Go**：`go.laravel.com`

## 安装

```shell
go get github.com/runforyou-ai/laravel-go-natsqueue
```

## 快速接入（Laravel Package 模式）

在 `bootstrap/app.go` 中将 `natsqueue.New()` 加入 `Options.Packages`：

```go
package bootstrap

import (
	laravel "go.laravel.com"
	"github.com/runforyou-ai/laravel-go-natsqueue"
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

在 `.env` 中配置连接与队列驱动：

```dotenv
QUEUE_CONNECTION=nats
NATS_URL=nats://127.0.0.1:4222
NATS_QUEUE_STREAM=laravel_jobs
NATS_QUEUE=default
```

如需在代码中覆盖部分参数：

```go
natsqueue.New(func(cfg *natsqueue.Config) {
	cfg.Replicas = 3
	cfg.BlockFor = 10 * time.Second
})
```

### 复用共享 NATS 连接

扩展包会将自身注册为 Laravel 服务，业务代码或其它组件可通过 `natsqueue.From(ctx).Conn()` 获取并复用同一条 `*nats.Conn`（连接在首次使用时惰性建立，由 `App.Close()` 统一刷新并关闭）：

```go
nc, err := natsqueue.From(ctx).Conn()
```

## 独立驱动模式（`NewDriver`）

如果不使用 `laravel.Package` 自动装配，也可以基于已有 `*nats.Conn` 直接构造 `queue.Driver`：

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
```

传入外部 `*nats.Conn` 时，调用 `driver.Close()` 仅刷新缓冲区，不会关闭外部传入的 `nc`。

## 配置与环境变量

| 环境变量 | `Config` 字段 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `NATS_QUEUE_CONNECTION` | `Connection` | `nats` | 注册到 Laravel 的队列连接名 |
| `NATS_QUEUE` | `Queue` | `default` | 未显式指定队列名时使用的默认队列 |
| `NATS_URL` | `URL` | `nats://127.0.0.1:4222` | NATS 地址，集群多节点以逗号分隔 |
| `NATS_CREDENTIALS` | `Credentials` | `""` | JWT 认证 `.creds` 文件路径 |
| `NATS_NAME` | `Name` | `APP_NAME` 或 `laravel` | 展示在 NATS 连接监控中的客户端名称 |
| `NATS_JETSTREAM_DOMAIN` | `Domain` | `""` | 可选 JetStream Domain |
| `NATS_QUEUE_STREAM` | `Stream` | `laravel_jobs` | 承载任务的 WorkQueue Stream 名称 |
| `NATS_QUEUE_REPLICAS` | `Replicas` | `1` | Stream 副本数（1~5，集群生产建议 3） |
| `NATS_QUEUE_DUPLICATE_WINDOW` | `DuplicateWindow` | `5m` | `Nats-Msg-Id` 去重时间窗口 |
| `NATS_QUEUE_BLOCK_FOR` | `BlockFor` | `5s` | `Reserve` 空队列时阻塞等待的最大时长，`0` 为立即返回 |
| `NATS_QUEUE_ASYNC_ACK` | `AsyncAck` | `false` | 为 `true` 时 `Delete` 发送异步 `+ACK` 而非同步 `DoubleAck`，吞吐更高 |

## 使用的 NATS 2.15+ 原生特性

驱动按单一 `WorkQueuePolicy` + `FileStorage` Stream 承载全部动态队列：

1. **WorkQueue Retention**：任务被确认（默认同步 `DoubleAck`，开启 `AsyncAck` 时为异步 `+ACK`）后即刻从 Stream 删除，多 Worker 共享同一持久拉取消费者，每条任务只投递给一个 Worker。
2. **连接级 Mux Pull 与持久通知复用**：`Reserve` 直接通过连接级复用 Inbox 向 `$JS.API.CONSUMER.MSG.NEXT` 发起非阻塞单条拉取，消除每次拉取的临时 `SUB`/`UNSUB` 集群路由开销；空队列阻塞等待时按队列复用一条持久 `.notify` 订阅，只在首次订阅时刷新一次网络缓冲区。
3. **原生延迟调度（`AllowMsgSchedules` + `AllowRollup`）**：`Push(delay > 0)` 发送至 `<stream>.delayed.<token>.<id>`，通过 `Nats-Schedule: @at <RFC3339>` 与 `Nats-Schedule-Target` 由服务端到期自动投递到 `<stream>.ready.<token>` 并清理调度记录。创建或检视 Stream 时自动校准客户端与 NATS 服务端时钟偏移。
4. **零载荷即时唤醒（`RePublish`）**：Stream 配置 `RePublish` 将进入 `.ready.*` 的消息仅转发消息头到 Core NATS `.notify.<token>`，使 `Reserve` 兼顾多队列优先级、`--stop-when-empty` 与即时唤醒。
5. **原生原子批提交（`AllowAtomicPublish`）**：实现 `queue.BulkPusher`，按每批最多 1000 条使用 `Nats-Batch-Id` / `Nats-Batch-Sequence` / `Nats-Batch-Commit` 原子入队。
6. **Direct Get（`AllowDirect`）**：实现 `queue.Sizer` 时直接读取队头消息填充 `Sizes.OldestPending`。
7. **原生去重（`Nats-Msg-Id`）**：自动读取 Laravel payload 中的 `deduplication_id`，配合 `DuplicateWindow` 在窗口内去重。
8. **无碰撞队列名编码**：纯 `[a-zA-Z0-9-]`（≤ 64 字符）直接作为 subject token 保持可读，其余名称使用无填充 Base32Hex 编码，避免 `a.b` 与 `a_b` 冲突，原始队列名保存在 Consumer `Metadata` 中。

## CLI 运维命令

安装扩展包后，应用自动获得以下两个命令：

- `nats:queue-check`：检查 NATS 连通性、服务端版本（≥ 2.15）、JetStream 可用性以及已存在 Stream 的配置兼容性。
- `nats:queue-status`：输出当前 Stream 总消息数、字节数、副本数与各个队列的 `Pending`、`Delayed`、`Reserved`、`Redelivered`、`Waiting` 及最后投递时间。

## 协议与语义边界

- **Stale Reservation（陈旧租约）**：NATS JetStream 服务端处理 `Ack`/`Nak`/`InProgress` 时仅按 Stream Sequence 查找待确认记录，不校验 Delivery Sequence。驱动在 `queue.Reserved` 句柄内部维护 `settled` 与本地 `leaseDeadline` 保护，租约到期或已结算后直接返回 `(false, nil)`，避免本地卡顿恢复后误操作已转交他人的任务。
- **Release 延迟计数**：执行 `job.Release(ctx, delay)` 时通过 JetStream 原生 `NakWithDelay` 延迟重投；在该延迟窗口期间，NATS 服务端将该消息计入 Consumer 的 `NumAckPending`（即 `Sizes.Reserved`）而非 `Sizes.Delayed`。
- **Stream 容量限制**：因 JetStream 不允许在启用 `AllowMsgSchedules` 的 Stream 上设置 `DiscardNew`，驱动会拒绝已配置 `MaxAge`、`MaxMsgs`、`MaxBytes` 或 `MaxMsgsPerSubject` 的 Stream，防止未执行任务在静默淘汰中丢失。

## 运行测试

仓库提供了 `compose.test.yml` 启动带 JetStream 的 NATS 2.15 测试实例：

```shell
docker compose -f compose.test.yml up -d --wait
NATS_TEST_URL=nats://127.0.0.1:54222 go test -v -race -count=1 ./...
docker compose -f compose.test.yml down -v
```
