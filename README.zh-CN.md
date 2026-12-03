# laravel-go-natsqueue

[English](README.md) | 简体中文

基于 **NATS 2.15+ JetStream** 的 [Laravel Go](https://laravel.com/go) 队列驱动与扩展包。任务存储、延迟调度、原子批提交、去重与 Worker 唤醒均直接运行在单一 JetStream WorkQueue Stream 上。

## 前置要求

- **Go**：1.27+
- **NATS Server**：2.15 及以上版本，开启 JetStream（`nats-server -js`）
- **Laravel Go**：`go.laravel.com`

## 安装

```shell
go get github.com/runforyou-ai/laravel-go-natsqueue
```

## 快速接入（Laravel Package）

在 `bootstrap/app.go` 中将 `natsqueue.New()` 加入 `Options.Packages`：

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

在 `.env` 中配置连接与队列参数：

```dotenv
QUEUE_CONNECTION=nats
NATS_URL=nats://127.0.0.1:4222
NATS_QUEUE_STREAM=laravel_jobs
NATS_QUEUE=default
```

在创建扩展包时可通过回调函数覆盖配置：

```go
natsqueue.New(func(cfg *natsqueue.Config) {
	cfg.Replicas = 3
	cfg.BlockFor = 10 * time.Second
})
```

### 复用共享 NATS 连接

`Package` 会将自身注册为 Laravel 服务，业务代码可通过 `natsqueue.From(ctx).Conn()` 复用同一条 `*nats.Conn`。连接在首次使用时建立，由 `App.Close()` 刷新并关闭：

```go
nc, err := natsqueue.From(ctx).Conn()
```

## 独立驱动模式（`NewDriver`）

可基于已有的 `*nats.Conn` 直接构造 `queue.Driver`：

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

使用外部传入的 `*nats.Conn` 时，`driver.Close()` 退订内部订阅并刷新缓冲消息，连接由调用方负责关闭。`DriverOptions.BlockFor` 默认值为 `0`（立即返回），`DefaultConfig().BlockFor`（`Package` 使用）默认值为 `5s`。

## 配置与环境变量

| 环境变量 | `Config` 字段 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `NATS_QUEUE_CONNECTION` | `Connection` | `nats` | 注册到 Laravel 的队列连接名 |
| `NATS_QUEUE` | `Queue` | `default` | 默认队列名称 |
| `NATS_URL` | `URL` | `nats://127.0.0.1:4222` | NATS 服务地址，多节点以逗号分隔 |
| `NATS_CREDENTIALS` | `Credentials` | `""` | JWT 认证 `.creds` 凭据文件路径 |
| `NATS_NAME` | `Name` | `APP_NAME` 或 `laravel` | 展示在 NATS 连接监控中的客户端名称 |
| `NATS_JETSTREAM_DOMAIN` | `Domain` | `""` | 可选 JetStream Domain |
| `NATS_QUEUE_STREAM` | `Stream` | `laravel_jobs` | WorkQueue Stream 名称 |
| `NATS_QUEUE_REPLICAS` | `Replicas` | `1` | Stream 副本数（`1`~`5`，集群建议 `3`） |
| `NATS_QUEUE_DUPLICATE_WINDOW` | `DuplicateWindow` | `5m` | `Nats-Msg-Id` 去重时间窗口 |
| `NATS_QUEUE_BLOCK_FOR` | `BlockFor` | `5s` | `Reserve` 空队列阻塞等待时长，`0` 为立即返回 |
| `NATS_QUEUE_ASYNC_ACK` | `AsyncAck` | `false` | `true` 时 `Delete` 发送异步 `+ACK`，`false` 时等待服务端确认 |

## JetStream 架构特性

全部动态队列共用一个 `WorkQueuePolicy` + `FileStorage` Stream：

1. **WorkQueue 保留策略**：消息被确认（默认同步 `DoubleAck`，`AsyncAck` 为 `true` 时为异步 `+ACK`）后立即从 Stream 移除。同一队列的 Worker 共享一个持久拉取消费者（`q_<token>`）。
2. **连接级复用拉取与共享通知**：`Reserve` 通过 `sync.Pool` 复用持久 inbox 订阅向 `$JS.API.CONSUMER.MSG.NEXT` 发起非阻塞单条拉取；空队列阻塞等待时按队列共享一条持久 `.notify.<token>` 订阅。
3. **服务端延迟调度（`AllowMsgSchedules` + `AllowRollup`）**：`Push` 传入正延迟时发布到 `<stream>.delayed.<token>.<id>`，附带 `Nats-Schedule: @at <RFC3339>` 与 `Nats-Schedule-Target: <stream>.ready.<token>`。打开 Stream 时根据 `StreamInfo.TimeStamp` 自动校准客户端与服务端时钟偏移。
4. **零载荷即时唤醒（`RePublish`）**：Stream 将到达 `<stream>.ready.*` 的消息仅转发消息头至 `<stream>.notify.{{wildcard(1)}}`，同时支持多队列优先级顺序、`--stop-when-empty` 与即时唤醒。
5. **原生原子批提交（`AllowAtomicPublish`）**：实现 `queue.BulkPusher`，按每批最多 1000 条通过 `Nats-Batch-Id`、`Nats-Batch-Sequence` 与 `Nats-Batch-Commit` 原子写入。
6. **Direct Get（`AllowDirect`）**：实现 `queue.Sizer`，直接读取队头消息填充 `Sizes.OldestPending`。
7. **原生去重（`Nats-Msg-Id`）**：读取 Laravel payload 中的 `deduplication_id` 设为 `Nats-Msg-Id`（`dedup:<token>:<id>`），在 `DuplicateWindow` 内去重。
8. **无碰撞队列名编码**：64 字符以内的纯 `[a-zA-Z0-9-]` 队列名直接作为 subject token；其余名称使用 `q_` 前缀加 Base32Hex 编码，超过 120 字符时附加 SHA-256 摘要。原始队列名存储在消费者 `Metadata["laravel_queue"]` 中。

## 服务端部署与持久化

- **单节点部署**：日常业务可在 NATS JetStream 配置 `sync_interval: 1s` 兼顾写入吞吐与磁盘落盘；要求每条消息写操作立即执行 `fsync` 时配置 `sync_interval: always`。
- **集群部署**：运行 3 节点 JetStream 集群，并配置 `NATS_QUEUE_REPLICAS=3`。

## CLI 运维命令

安装 `Package` 后自动注册两个命令行工具：

- `nats:queue-check`：检查 NATS 连通性、服务端版本（`>= 2.15`）、JetStream 可用性与现有 Stream 配置。
- `nats:queue-status`：输出 Stream 汇总信息（消息数、字节数、副本数、Leader）与各队列的 `Pending`、`Delayed`、`Reserved`、`Redelivered`、`Waiting`、`HasConsumer` 和 `LastDelivered`。

## 运行与协议语义

- **租约续期与本地结算保护**：消费者 `AckWait` 设为 `queue.Lease`（`60s`），Laravel Worker 执行期间通过 `Renew`（`+WPI`）续租；`queue.Reserved` 句柄内部维护本地结算状态与租约截止时间，已结算或过期后返回 `(false, nil)`。
- **延迟返还统计**：正延迟调用 `Release(ctx, delay)` 时通过 JetStream `-NAK {"delay": ...}` 延迟重投；延迟等待期间消息计入消费者的 `NumAckPending`（即 `Sizes.Reserved`）。
- **Stream 容量限制**：队列 Stream 的 `MaxAge`、`MaxMsgs`、`MaxBytes` 与 `MaxMsgsPerSubject` 均为 `0`（保留至消息被确认或显式清理）；若已有 Stream 设置了上述上限，校验会返回错误。

## 运行测试

`compose.test.yml` 可启动带 JetStream 的本地 NATS 2.15 测试实例：

```shell
docker compose -f compose.test.yml up -d --wait
NATS_TEST_URL=nats://127.0.0.1:54222 go test -v -race -count=1 ./...
docker compose -f compose.test.yml down -v
```
