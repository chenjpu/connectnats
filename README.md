# connectnats

[![Go Reference](https://pkg.go.dev/badge/github.com/chenjpu/connectnats.svg)](https://pkg.go.dev/github.com/chenjpu/connectnats)
[![CI](https://github.com/chenjpu/connectnats/actions/workflows/ci.yml/badge.svg)](https://github.com/chenjpu/connectnats/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/github/go-mod/go-version/chenjpu/connectnats)](https://github.com/chenjpu/connectnats/blob/main/go.mod)
[![License](https://img.shields.io/github/license/chenjpu/connectnats)](LICENSE)

`connectnats` 是 [connect-go v2](https://connectrpc.com) 的 [NATS](https://nats.io) 传输实现。它把流式 RPC 映射成一条由两个 NATS subject 组成的会话，一元则是「一条请求、一条响应」的单消息；connect 的生成代码、拦截器与 handler 直接跑在 NATS 上，不需要 `net/http`。流式调用使用自建帧协议。它与 `connecthttp` 不是同一条线协议：HTTP 客户端不能直连 NATS 挂载的服务，反之亦然，但两者共用 connect 的流契约、拦截器与生成代码。

## 状态

> **1.1.2（已发布，2027-01-02）。**
>
> 线协议只有 `Connect-Protocol-Version: 1` 一个版本，帧格式与 header 已冻结；1.0.0 是第一份公开规范，1.0.1–1.0.3 是它的兼容补丁，1.1.0 是兼容次版本（唯一公开 API 变化是新增 `StreamMetrics.PublishFailures`，热路径分配收敛，一元 80→50 allocs、双向流 46→33 allocs）。不兼容变更留到 v2.x；1.x 不维护双版本、不做能力协商。**1.0.0 冻结 Go API 与选项默认值：1.x 内只做兼容变更，升级前看 [CHANGELOG.md](CHANGELOG.md) 的「兼容性说明」。** 1.1.0 有两处使用方可观察的语义变化：一元调用在调用方 ctx 结束时自动清理本地资源（ADR-091，带 deadline/可取消 ctx 的调用承担固定分配成本）；连接永久关闭时服务端取消仍在运行的一元 handler ctx（ADR-092）。根与 `example/` 的 `go` 行声明最低 Go 1.27.0，但 1.27.0–1.27.4 带标准库漏洞，**强烈建议下游使用 Go 1.27.5+**。**1.1.1 是兼容补丁**：未改线协议 v1、Go API 签名、选项默认值与指标定义，修复 F-001–F-009 及 opening/transport 相关边界共 10 项问题（详见 CHANGELOG 的 `[1.1.1]`）。**1.1.2 是兼容补丁**：修复满表 `pendingCancels` 清理扫描的锁占用放大（N16，ADR-106）并补齐 `onDeadline` 非 deadline 取消覆盖，详见 CHANGELOG 的 `[1.1.2]`。升级细节与未验证项（route/leaf 拓扑、跨机器 WAN、网络分区）见 CHANGELOG。

CI 与 nightly 的运行记录见 [Actions](https://github.com/chenjpu/connectnats/actions)；发版门禁见 [`docs/v1.0-release-checklist.md`](docs/v1.0-release-checklist.md)。未验证：route/leaf 跨主机、网络分区、跨机器 WAN RTT，以及网关对 `_cancel.>` 的限流。

反馈请开 issue，附 Go 版本、`nats-server -v` 与最小复现步骤；能用 [`example/`](example/) 复现的优先处理。

## 特性

- **四种 RPC 形状**：一元、服务端流、客户端流、双向流；一元是单消息，流式在帧之上实现 connect 的 `ClientStream` / `ServerStream` 契约，生成代码与拦截器无需感知 NATS。
- **单消息一元**：happy path 2 条消息、1 个 RTT。
- **显式 `ready` 握手（流式）**：服务端先注册请求路由再返回 `reqInbox`，消除「无订阅即丢弃」竞态；`opening` 阶段取消会保留 `min(keepaliveInterval, 5s)` 宽限期，迟到 `ready` 仍触发 `cancel`（`protocol.md` §10.5、ADR-096）。
- **端到端背压（流式）**：双向 credit 窗口；慢消费者暴露为 `DataLoss`；credit 帧发布失败或被网络丢弃后，由下一个出站帧或 `ping` 重新携带累计值，发送方不会停在窗口边界。
- **池化订阅**：两侧各一条池，订阅足迹与并发数无关。
- **可观测性 opt-in**：`WithLogger` / `WithMetrics`，或经 `otelconnect` 接入 OpenTelemetry。

## 快速开始

```bash
go get github.com/chenjpu/connectnats@v1.1.2
```

1.0.0 是第一份冻结版本，1.0.1–1.0.3、1.1.1 与 1.1.2 是兼容补丁，1.1.0 是兼容次版本；1.x 只发布兼容变更，不兼容留到 v2.x。升级前先读 [CHANGELOG.md](CHANGELOG.md) 的 `[1.1.2]` 与 `[1.1.1]` 修复列表以及 `[1.1.0]` 兼容性说明，尤其是 ADR-091/ADR-092 的行为变化与 Go 1.27.5+ 建议。

客户端与服务端（完整可运行示例见 [`example/`](example/README.md)）。先 `Register`、再 `Mount`：

> **注意**：`Mount` 会快照 `connect.Server.Specs()` 并安装路由；`Mount` 之后新增的方法不会被路由，调用会落到 unknown handler（`Unimplemented`）。这与 `connecthttp`「先注册后启动 mux」一致，只是 NATS 没有显式 `Serve`，更容易漏掉。

```go
import (
	"context"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"
)

// 客户端。示例省略错误处理。
conn, err := nats.Connect(nats.DefaultURL)
transport, err := connectnats.NewTransport(conn)
defer transport.Close() // 结束在飞调用并释放订阅；不关闭 conn
client := pingv1connect.NewPingServiceClient(connect.NewClient(transport))

// 服务端
server := connect.NewServer()
pingv1connect.RegisterPingServiceHandler(server, pingServer{})
service, err := connectnats.Mount(conn, server, connectnats.WithQueueGroup("ping"))
defer service.Shutdown(context.Background()) // 生产环境用带超时的 ctx
```

`Transport` 与 `Service` 都不拥有 `*nats.Conn`：连接由调用方创建和关闭，二者只管理自己的订阅与在飞调用。

## 配置

```go
// subject / inbox / queue
WithSubjectPrefix("connect.rpc")
WithInboxPrefix("_INBOX")
WithQueueGroup("connectnats")

// codec 与压缩
WithCodecs(...)
WithCompressors(...)
WithSendCodec("proto")
WithSendCompression("identity")
WithCompressMinBytes(1024)

// 尺寸与流控
WithReadMaxBytes(4 << 20)
WithSendMaxBytes(0)          // 0 = 不限
WithHeaderMaxBytes(64 << 10) // 0 = 不限
WithStreamMaxBytes(0)        // 0 = 关闭；WithWindow(0) 时必须显式设置
WithWindow(16)
WithReadBuffer(1024)         // 池队列容量；WithWindow(0) 时也是每流容量

// 并发与保活
WithMaxConcurrentCalls(1024) // 服务端与客户端通用；0 = 不限
WithSendStallTimeout(0)      // 0 = 无限等待窗口
WithKeepalive(30*time.Second, 90*time.Second)
WithMaxCallDuration(0)       // 0 = 关闭；服务端取 min(客户端 deadline, 该值)，一元与帧式都套用
WithStreamIdleTimeout(0)     // 0 = 关闭；服务端在无数据/前进的 credit 进展时终止
WithUnaryDeadlineRequired()  // 默认关闭；开启后无 deadline 的一元调用被拒

// 可观测性与服务发现
WithLogger(nil)                                   // nil = 不输出日志
WithMetrics(Metrics{})                            // 零值 = 不回调
WithMicroDiscovery(MicroConfig{Version: "1.0.0"}) // NATS micro ($SRV) 发现，默认关闭
```

`WithMicroDiscovery` 让 `nats micro ls|info|stats` 等工具看到 `Mount` 挂载的服务：每个 `Service` 新增一条 `$SRV.>` 订阅，按 `nats.go/micro` 的 JSON 协议应答 `PING`、`INFO`、`STATS`。它不改变 v1 线协议；统计复用 `WithMetrics` 的 `StreamEnded`——服务端每完成一次 RPC（一元或流式）触发一次，适配器据此生成 `STATS`，与用户回调组合而不是替换。

服务端需要 `subscribe: $SRV.>` 与应答发布权限（`publish: _INBOX.>` 或 `allow_responses`），`version` 必须显式配置。发布名默认是 service token 按点换横线（`acme.files.v1.FileService` → `acme-files-v1-FileService`），生成代码无需额外配置；需要缩短或消歧时用 `MicroConfig.Services[token].Name` 覆写。详见 [`docs/micro-adapter.md`](docs/micro-adapter.md)。

[`example_test.go`](example_test.go) 中的 `ExampleNewTransport`、`ExampleMount` 与 `ExampleWithMetrics` 分别展示客户端、服务端与指标用法，`go test` 会编译它们（示例假定 `nats.DefaultURL` 上有可用的 NATS）。

## 注意事项

### 硬限制（用前必读）

下面几条不是默认值，而是 v1 的结构性边界。违反时库不兜底，失败方式往往不是报错，而是**挂起**或**容量被占满**：

| 硬限制 | 违反后的表现 | 为什么库内解决不了 |
|---|---|---|
| **一元调用必须带 deadline** | 响应丢失时 `Receive` 永久阻塞（`TestUnaryWithoutDeadlineBlocks`）；服务端 handler 也一直占用名额 | 一元没有可往返的帧，无法区分「慢」与「丢」；库不代加看门狗。**有解决方案**：开 `WithUnaryDeadlineRequired()`（默认关闭），缺失 deadline 的调用直接 `InvalidArgument` |
| **handler 必须尊重 ctx 并最终返回** | 每个不返回的 handler 永久占用 1 个并发名额 + 1 条路由；累计到 `WithMaxConcurrentCalls`（默认 1024）后该服务拒绝所有新调用 | Go 无法终止 goroutine；强删路由会让后续 `Send` 串到复用同一 ID 的新调用，并让 goroutine 数失去上界（见 [`docs/pool-registry-audit.md`](docs/pool-registry-audit.md) §4.7）。**部分有解决方案**：`WithMaxCallDuration` / `WithStreamIdleTimeout`（均默认关闭）能给遵守 ctx 的 handler 加上界并释放名额；真正忽略 ctx 的 handler 仍无法回收 |
| **keepalive 必须双侧对称开启** | 一侧 `WithKeepalive(0, 0)` 且调用静默时，另一侧会在 timeout 后把一条健康流判死；进程/VM 挂起超过 timeout 同理 | 协议没有保活能力位，运行期无法知道对端是否开启，只能靠部署约定 |
| **keepalive 的 `timeout` 不要贴近 `interval`** | 构造时校验 `timeout ≥ 2×interval`；`WithKeepalive(30s, 31s)` 直接返回错误，默认 30/90 有 3× 余量 | 数字合法不等于余量合理；库无法知道部署侧的调度抖动有多大，只能拒绝明显不够的配置 |
| **procedure 名不得直接来自不可信输入** | `Transport.subjects` 按名字缓存，上限 4096：超限后不再缓存、退化为每次拼接，已有条目继续命中 | 缓存键由本地调用方提供，库无法区分「业务方法名」与「外部路径」 |
| **`WithMaxConcurrentCalls` 由一元与帧式共用** | 慢的一元调用会挤占流式的名额，反之亦然；两类调用不会各自独立超卖 | 一个信号量覆盖两类调用，拆开会让总 goroutine/内存上界翻倍 |
| **`Shutdown(ctx)` 到期会带着残留条目返回** | 返回 ctx 错误；不返回的 handler 仍占名额，到期记录残留条目数，进程退出前不会自动清理 | 与 handler 契约同源：库不能杀 goroutine，只能观测 |
| **指标回调不得 panic** | 服务端与客户端运行期回调：panic 会被恢复、记 `connectnats: panic in callback`（含回调名与栈）并计数，调用继续，不再终止进程。客户端**构造期**的 `StreamStarted` 是例外：先释放路由与名额、补 `StreamEnded`，再把 panic 原样抛给调用方，`Close()` 不会阻塞 | 用户 hook 的错误不被库静默吞掉；运行期回调的失败被隔离并留痕，构造期则必须让调用方知道自己拿不到可用的 call |
| **入站窗口/超时有实现上限** | `Connect-Window > 2147483647` 或 `Connect-Timeout-Ms > 9223372036854` 被拒：`open`/一元请求 `InvalidArgument`，`ready` `Internal`；错误会回显上限 | 窗口要落进 `int`、毫秒要转成 `time.Duration`，超界会溢出或耗尽内存；这是实现安全上限，不是协议对所有实现的约束 |

90 s 是**帧静默**的上界，不是调用总时长：只要两侧保活开启，业务长时间不发数据也不会被误杀（[`docs/pool-registry-audit.md`](docs/pool-registry-audit.md) §4.6）。计时只看是否收到任意帧（含 `ping`），与业务数据无关；`ping` 不占 credit。一元没有保活，所以第 1 条没有等价兜底。要限制**调用总时长**或「对端活着但一直不推进」的调用，分别开 `WithMaxCallDuration(d)` 与 `WithStreamIdleTimeout(d)`（默认关闭，仅服务端生效）：`WithMaxCallDuration` 同时收紧一元调用（客户端没带超时也会套用），`WithStreamIdleTimeout` 只覆盖帧式流。idle 的进展指任一方向的数据帧，或让发送窗口**前进**的 credit（重复同一累计值的 credit 不算；`ping` 不算，但服务端自己的响应也算），时间应明显大于正常帧间隔，否则繁忙但暂停超过 d 的流会被误杀。**调用方不可信时这两项不是可选项**：默认配置没有时间上界，1024 个并发名额被占满后所有新调用返回 `ResourceExhausted`，而只发 `ping` 的对端不会触发 keepalive 超时。**盲区**：无限窗口（`WithWindow(0)`）没有 credit 可观察，若客户端既不消费也不回任何帧，idle 只看到服务端自己的发送，不会终止该流——这种部署要靠 `WithStreamMaxBytes` 的丢弃计数或保留有限窗口来发现不消费的对端。另外，本侧发送锁被占时 keepalive 不会把这次 ping 记成已发送，而是短退避重试，避免只接收的流被判失联。对端若**伪造**超过本侧已发送数的 `Connect-Consumed`，库会以 `DataLoss` 终止该流，因此凭空刷新 idle 或把发送窗口撑成负数都不成立；剩余盲区是「确认收到但不处理」的合法 credit——协议无法验证对端是否真的消费了，对抗性调用方要用 `WithMaxCallDuration` 兜底。

上表中「一元 deadline、handler 契约、keepalive 对称、procedure 来源、指标回调」五条，在 [`docs/production-deployment.md`](docs/production-deployment.md) §1.1 逐条给出了上线前的验收动作；其余三条（keepalive 余量、并发共用、`Shutdown` 残留）的验收见同文 §7、§8。客户端/服务端/NATS server 异常终止时的标准用法与残余边界见同文 §8.1；未设置 `WithMaxCallDuration` 与 `WithStreamIdleTimeout` 且启用 `WithLogger` 时，`Mount` 会记录 `connectnats: calls have no service-side duration bound` WARN（ADR-093）。

### `0` 值语义

同一个 `0` 在不同选项里含义不同，跨服务复制配置时最容易踩错：

| 选项 | `0` 的含义 | 备注 |
|---|---|---|
| `WithWindow(0)` | 关闭条数窗口 | 必须同时设置 `WithStreamMaxBytes`，否则构造失败 |
| `WithStreamMaxBytes(0)` | 关闭字节预算（默认） | 与 `WithWindow(0)` 组合会被拒绝 |
| `WithReadMaxBytes(0)` | 不限接收大小 | 实际仍受服务端 `max_payload` 约束 |
| `WithSendMaxBytes(0)` | 不限发送大小 | 实际仍受服务端 `max_payload` 约束 |
| `WithHeaderMaxBytes(0)` | 不限 header 大小 | 同时不限累计响应元数据；默认 64 KiB |
| `WithReadBuffer(0)` | 仅在 `WithWindow(0)` 时非法 | 有限窗口时表示池队列取下限 256 |
| `WithMaxConcurrentCalls(0)` | 不限并发 | 服务端与客户端共用这一口径；不排队 |
| `WithSendStallTimeout(0)` | 无限等待窗口 | `Send` 仍可被调用 ctx 打断 |
| `WithKeepalive(0, 0)` | 关闭保活 | 两个参数必须同时为 0 |
| `WithMaxCallDuration(0)` | 关闭调用总时长上限 | 仅服务端生效 |
| `WithStreamIdleTimeout(0)` | 关闭空闲进展上限 | 仅服务端生效 |

### 尺寸与内存预算

两个上限不是同一个旋钮，默认部署里先撞到的是服务端那个：

| 上限 | 默认值 | 由谁决定 | 超出时 |
|---|---|---|---|
| `max_payload` | 1 MiB | NATS 服务端配置 | 发送方在发布前被 nats.go 拒绝，`ResourceExhausted` |
| `WithReadMaxBytes` | 4 MiB | 本库 | 解压后超过即 `ResourceExhausted`；未压缩的消息按原始大小 |

因此**有效接收上限 = `min(WithReadMaxBytes, conn.MaxPayload())`**。默认组合（4 MiB / 1 MiB）的实际上限是 1 MiB；要收 4 MiB 的消息，必须先调大服务端的 `max_payload`。`NewTransport`/`Mount` 在 `WithReadMaxBytes` 大于 `conn.MaxPayload()` 且设置了 `WithLogger` 时打一条 WARN，但不失败——服务端设置可能正要调整，静默截断比一行日志更意外。`Mount` 还会在估算出的上界 ≥1 GiB 时再打一条 `connectnats: default memory budget is large`：默认值约 16 GiB，这只是上界提示，不改变默认值，也不拒绝任何调用。估算用下一段的每流上界乘以 `WithMaxConcurrentCalls`，三个「不限」的配置不再被跳过：`WithWindow(0)` 时用 `WithStreamMaxBytes`，`WithReadMaxBytes(0)` 时用 `conn.MaxPayload()`，`WithMaxConcurrentCalls(0)` 时总量没有上界，改打一条 `connectnats: receive budget is unbounded because the call limit is unlimited`。

每流未消费字节上界 = `min(WithWindow × 有效接收上限, WithStreamMaxBytes)`；`WithStreamMaxBytes` 默认 0，表示只受窗口约束。默认窗口 16，因此每流约 16 MiB（服务端仍是默认 `max_payload` 时）；把 `max_payload` 提到 4 MiB 后是 64 MiB。服务端总量上界 ≈ `WithMaxConcurrentCalls × 每流上界`，默认 1024 时这个数字很大，是**上界而不是常态**：实际占用由发送与消费速率决定。内存敏感部署应显式收窄 `WithMaxConcurrentCalls` 或设置 `WithStreamMaxBytes`，不要依赖默认值。

`WithWindow(0)` 关闭 credit（对端不再被逐条放行），此时每流唯一的上界是 `WithStreamMaxBytes`，所以该模式下必须显式设置；每流队列容量改用 `WithReadBuffer`（默认 1024）。`WithReadBuffer` 同时决定共享池订阅的队列容量（下限 256），有限窗口时它不影响每流队列。

credit 只在帧**发布成功**之后才记为已告知。发布失败，或帧在 NATS 之后被丢弃，都不会让发送方永久停在窗口边界：`window > 0` 时每个 `ping` 都携带当前累计 `Connect-Consumed`，下一个出站帧也会补带同一个值。这条补偿路径依赖保活开启（默认 `30s/90s`）；`WithKeepalive(0, 0)` 关闭保活后，补带只能等下一次业务帧。

以上都是 payload 预算，不是进程 RSS 上界：不含 NATS 客户端缓冲、解压缓冲与 Go 分配开销。

### 结果不确定性与重试

core NATS 是 at-most-once，传输层无法判断业务是否已执行。调用方只能按「客户端可观察的结果」推断：

| 阶段 | 客户端可观察 | 业务是否可能已执行 | 建议 |
|---|---|---|---|
| 请求未派发（入参/配置错误、无订阅） | `InvalidArgument`/`Unavailable` | 否 | 可按幂等性重试 |
| 已发布请求但未收到响应（流式为 `open` 未等到 `ready`，一元为请求已发出） | `Unavailable`/超时 | 可能 | 仅幂等操作可重试 |
| 服务端已接收、handler 未执行 | 客户端不可区分 | 否 | 不假设 |
| handler 执行中 | 客户端不可区分 | 部分 | 不假设 |
| **业务已提交、响应丢失** | `Unavailable`/`Canceled`/`DataLoss` | **是** | 用业务幂等键去重 |
| 客户端主动取消/断连 | `Canceled`/`Unavailable` | 可能 | 同上一行 |

规则：

1. 传输层不自动重试，也不提供「可安全重试」标志；是否重试由调用方或拦截器根据 `connect.Code` 与 `Spec.IdempotencyLevel` 决定。
2. 有副作用的调用必须携带业务幂等键（请求 ID / 去重键）。`StreamID` 只用于日志关联，跨重试不稳定。
3. `DataLoss` 表示消息缺失，不能推断「服务端未执行」。

## 已知限制与非目标

- **at-most-once**：core NATS 不重传，不做断点续传；需要可靠投递时用 JetStream 或应用层确认。
- **单条消息 ≤ `max_payload`**：超出映射为 `ResourceExhausted`，v1 不做分块。`end` 超限时先丢 `details`，再 `metadata`、`message`，保留原 `code`；首次发布仍因 payload+header 超限时用 code-only 载荷重试一次。完整错误只留服务端日志。
- **一元是单消息形态**：handler 不 `Send` 时服务端报 `Unimplemented`；`Send` 第二条被丢弃并返回 `io.EOF`，客户端看到第一条成功响应。connecthttp 是在客户端发现多条响应时才报 `Unimplemented`，这里无法回写该判定。
- **底层接口要自己 `Close`**：`Transport.NewClientStream` 返回的流由调用方在读完后或放弃时 `Close`。一元调用不派生 context，但会在构造后对带 `Done()` 的 ctx 注册 `context.AfterFunc`（ADR-091）：ctx 结束且响应尚未交付时，库会置终态、按需发布取消并释放并发名额与路由；已经交付响应后 `received` 优先，仍由 `Receive`/`Close` 收尾；`context.Background()`/`TODO()` 这类 `Done()==nil` 的 ctx 不注册，放弃后不 `Close` 的资源仍会占到 `Transport.Close`。用生成的客户端方法或 `connect.Client.CallUnary` 不受影响；`connectnats-vet` 的 `connectnatsstreamclose` 会在编译期报告漏掉的 `Close`。
- **负载均衡按调用分**：一元逐次经 queue group，流一旦 `open` 就粘在接单实例；无订阅者时 nats-server 回 `503`，映射为 `Unavailable`。
- **拦截器不要假设 HTTP 字段**：`CallInfo.Protocol` 是 `nats`，`PeerAddr` 为空，`TransportInfo` 是 `*ClientInfo` / `*ServerInfo`；详见 [`docs/design.md`](docs/design.md)。
- 不实现 NATS micro 的服务注册与端点模型（`micro.AddService`）；只提供默认关闭的 `$SRV` 发现与统计适配器（`WithMicroDiscovery`），不替代 NATS 自身的鉴权、TLS 与账号体系。`$SRV` 回复里的 `id` 是独立生成的随机串，与路由用的实例 token 不同源，monitor 读不到可拼 inbox 的标识。
- **取消依赖 ACL**：调用方需 `publish: <prefix>.<service>._cancel.>`；方法名不得以 `_cancel/` 开头（`Mount` 以 `InvalidArgument` 拒绝）；取消不绑定调用者身份，边界见 [`docs/production-deployment.md`](docs/production-deployment.md) §2.5。服务端会把未注册 streamID 的取消按 `(service, streamID)` 短暂保留（TTL 5s、上限 1024，`Shutdown`/`closePool` 清空），使请求与取消并发分发时仍能在 handler 启动前取消（ADR-099）。所有 inbox 标识（实例、路由、流、池前缀）都由 `crypto/rand.Text()` 生成，旁观者猜不到下一个，但这是防瞎猜而不是防重放：能看到请求 `Reply` 的人已经拿到了取消键。
- 账号 ACL 用 `allow_responses` 时默认每个请求只允许 1 个响应，服务端流/双向流需放宽 `max`。流式调用的请求 inbox 由服务端分配，客户端还需 `publish: <inboxPrefix>.>`（或收窄到 `*.req` 子树），因为后续帧不再是对 `open` 的响应；一元调用不需要这两项。
- **没有调用方身份**：`Connect-Req-*` 等身份 header 不可信——任何能发布到方法 subject 的客户端都能伪造。可信边界是 NATS 账号/ACL 与连接本身，不是请求头；不要在 handler 里用它做授权。详见 [`docs/production-deployment.md`](docs/production-deployment.md) §7。
- **`Shutdown` 是立即中止，不是排空**：`Service.Shutdown(ctx)` 先退订、再给在飞调用发 `Unavailable` 并取消 handler ctx，然后等它们返回；它不会「先让在飞请求做完」。要优雅排空，先在编排层摘流量，再调用 `Shutdown`。`Transport.Close()` 则没有超时，对端不释放时可能无限等待；需要预算时用 `Transport.Shutdown(ctx)`。对仍在 `opening` 阶段的调用，`Transport.Close`/`Shutdown` 会按 §10.5 保留响应池宽限期（默认最多 5s）以取消迟到的服务端流，再释放池订阅与返回（ADR-098）。
- **慢消费者的爆炸半径是一条连接**：一个 `Transport` = 一条 `*nats.Conn` + 一条池订阅 + 一个 demux 协程，所有流的响应共用这条池队列。某条流的消费端长期不读、池队列被吃满时，`Dropped` 会波及同连接上的其他流并以 `DataLoss` 暴露，而不是只影响慢流。需要隔离时按业务拆分连接/`Transport`。
- **指标回调在调用路径上同步执行**：`StreamStarted`/`StreamEnded` 等回调由处理该流的 goroutine 直接调用（`StreamEnded` 在清理路径上），慢回调会拖住该流的收尾；不要在回调里做阻塞 I/O 或等待同一流的操作。
- **响应元数据只交付一次**：`CallInfo.ResponseHeader` 在首个响应消息之前填好（`ready`、首个 `msg`、或首个 `msg` 之前的 `headers` 帧），首个 `msg` 之后到达的 `Connect-Res-*` 视为协议错误并以 `Internal` 结束调用。这条规则来自 connect 的「响应到达后读取一次」约定，也意味着调用方的读取不必与 reader 加锁。累计大小受 `WithHeaderMaxBytes` 约束（`0` 表示不限），超限以 `ResourceExhausted` 结束；该上限只算元数据，不替代 `WithStreamMaxBytes`。
- **协议错误日志有硬边界**：`WithLogger` 收到的协议违规记录中，`stream`/`procedure`/`subject` 各截断到 256 字节、`error` 截断到 1 KiB，并以 `...` 标记。被拒帧的 `procedure` 可以达到 `max_payload`，不截断就等于让一条坏帧写出超长日志行。

## 可观测性

库本身不引入 OpenTelemetry 依赖，只提供两个 opt-in 钩子：

- `WithLogger`：协议违规、handler panic、回调 panic（`connectnats: panic in callback`）、控制帧与一元状态发布失败、不可表示的响应元数据、`Shutdown` 超时残留；默认静默。
- `WithMetrics`：成对的 `StreamStarted`/`StreamEnded`、终止码、credit 阻塞、一元阶段；零值不回调。回调 panic 在运行期被隔离并记日志，构造期 `StreamStarted` 仍会清理后抛出。

追踪与指标推荐用 `otelconnect` 挂在 `connect.NewClient` / `connect.NewServer` 上；`CallInfo` 已带好 `traceparent` 的往返通道与 `ServerInfo`/`ClientInfo`。接线方式、三个默认行为与 NATS 专有属性见 [`docs/observability.md`](docs/observability.md)。

测试里可以直接把这对指标对拍起来：`metrics, tracker := connectnats.NewStreamTracker(connectnats.Metrics{})`，把 `metrics` 同时传给 `NewTransport` 与 `Mount`，调用结束后 `tracker.WaitNoLeaks(t, 2*time.Second)` 会在「开了流没关」时让该用例失败，而不是等注册表在 `Close` 时才暴露。它只依赖 `sync/atomic`，不 import `testing`（断言接收 `TestingT` 接口），不进生产路径，也不会改变任何默认行为。

## 仓库结构

```
connectnats.go                                    Option、默认值与校验
transport.go                                      connect.Transport：一元单消息、流式帧
unary*.go                                         一元：常量、客户端、服务端
client_stream.go                                  流式客户端
server*.go                                        Mount/Service/Shutdown、分派、流式服务端
wire.go / header.go                               帧编解码、header 常量与校验
subject.go / flow.go / stall.go / frame_queue.go    subject 映射、序号与 credit、发送停滞、帧队列
keepalive.go                                      共享保活循环
micro*.go                                         $SRV 发现适配器（opt-in）
log.go / metrics.go                               可观测性钩子
tracker.go                                        StreamTracker：测试中断言流未泄漏
tools/                                            独立模块：go vet -vettool 的自有检查
errors.go / observability.go                     错误与 CallInfo
status.go / compression.go                       状态与压缩
internal/                                         进程内 NATS、堆与泄漏检查等测试辅助
example/                                          独立模块：可运行的 .proto + server/client 示例
docs/                                             设计、协议、决策与部署文档
```

测试按主题分布：流式、一元、流控、保活、终止、重连、尺寸、安全、日志/指标、集群与 soak；发布基准见 [`transport_bench_test.go`](transport_bench_test.go)。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/design.md](docs/design.md) | 总体架构、客户端/服务端、双向流、流控、错误、安全 |
| [docs/README.md](docs/README.md) | 文档索引：每份文档的类型、状态与入口 |
| [docs/protocol.md](docs/protocol.md) | 唯一的 v1 线协议：单消息一元、流式帧、header、状态载荷、序号与 credit |
| [docs/development-plan.md](docs/development-plan.md) | M0–M8 里程碑、任务 ID、验收标准、测试矩阵、CI 门禁 |
| [docs/decisions.md](docs/decisions.md) | 关键取舍与备选方案（只追加账本） |
| [docs/decisions/README.md](docs/decisions/README.md) | ADR 条目格式、追加/修订流程、测试守卫与索引 |
| [docs/architecture/tech-stack.md](docs/architecture/tech-stack.md) | 技术栈与架构约定：Go/NATS/connect-go、目录分层、测试与门禁 |
| [docs/process/workflow.md](docs/process/workflow.md) | 协作流程：默认 PR + 按需 Issue、S/M/L 风险分级、分支/提交与 CI 门禁映射 |
| [AGENTS.md](AGENTS.md) | 编码代理与维护者工作指南：开工前必读、质量门禁、硬规则与目录布局 |
| [docs/v0.2-gap-analysis.md](docs/v0.2-gap-analysis.md) | v0.2 差异分析、协议状态表与 P0 实施计划 |
| [docs/v1.0-release-checklist.md](docs/v1.0-release-checklist.md) | 发布门禁清单（1.0.x、1.1.0、1.1.1 与 1.1.2 的冻结判据与锚点） |
| [docs/micro-adapter.md](docs/micro-adapter.md) | `$SRV` 发现适配器（opt-in，默认关闭）的设计与取舍 |
| [docs/observability.md](docs/observability.md) | 用 `otelconnect` 接入 OpenTelemetry：接线、默认行为、NATS 专有属性与开销 |
| [docs/stream-lifecycle.md](docs/stream-lifecycle.md) | 四种流型的终止原因、对端通知、清理与注册表不变量，以及已声明缺口 |
| [docs/production-deployment.md](docs/production-deployment.md) | 生产部署清单：账号与 ACL、前缀与队列组、inbox、尺寸与订阅预算、重连、滚动升级、日志与验收 |
| [docs/dev-environment.md](docs/dev-environment.md) | 本机工具链、提交前门禁、Windows 坑与 `-race` 的两条路径 |
| [CHANGELOG.md](CHANGELOG.md) | 版本变更与预览说明 |
| [tools/README.md](tools/README.md) | `go vet -vettool` 的三条自有检查、抑制方式与已知盲区 |
| [SECURITY.md](SECURITY.md) | 漏洞报告渠道与安全边界 |

## 开发

最低需要 Go 1.27.0（根模块与 `example/` 的 `go` 指令当前为 `1.27.0`：n-1 规范取当前最新稳定次版本的前一个次版本（Go 1.27 → 1.26.0），但依赖 `nats-server/v2 v2.15.4`、`nkeys v0.5.1`、`jwt/v2 v2.9.1` 要求 `go 1.27.0`，按 ADR-087 取较高值；`tools/` 依赖最高只要求 1.26.0，保持 `go 1.26.0`）。开发、CI 与证据通过 `toolchain go1.27.5` 使用 1.27.5：标准库 1.27.0–1.27.4 带 GO-2026-7037/7038/7039/7049/7051/7052（`net/http`、`encoding/json`、`mime/multipart`），在这些补丁上 `govulncheck` 会判失败，强烈建议下游也使用 1.27.5 或更高。此前 1.27.4 是 GO-2026-6859 的修复版本；仓库与 `connect-go` 默认按模块依赖编译：

```
require (
    connectrpc.com/connect/v2 v2.2.0
    github.com/nats-io/nats.go v1.56.0
)
```

若要与本地 `connect-go` 联调，可临时追加 `replace connectrpc.com/connect/v2 => ../connect-go`；提交前移除。

提交前门禁（顺序与 Windows 细节见 [`docs/dev-environment.md`](docs/dev-environment.md)）；统一入口是 `task check`（等价 `make check`：fmt-check、文档一致性、分配预算、vet 含 386、lint、测试）：

```
gofmt -l .
go vet ./...
golangci-lint run ./...
go test ./...
```

`tools/` 与 `example/` 都是嵌套模块，上面四条命令在根目录不会走进它们（Go 在模块边界停下），要各自单独跑：

```
cd tools
go build ./... && go vet ./... && go test ./... && golangci-lint run ./...
go vet -vettool=$(which connectnats-vet) ..   # 用工具反过来查库本身，必须零告警

cd ../example
go build ./... && go vet ./... && go test -race ./... && golangci-lint run ./...
```

`example/` 拆成独立模块是为了让库的 `go.mod` 不携带 OpenTelemetry 与 `otelconnect`——库本身不 import 它们，只有示例需要。代价是示例必须在 `example/` 目录里构建与运行（见 [`example/README.md`](example/README.md)）。

CI 另外跑 `go test -race -count=1 -timeout=20m ./...`。`-race` 需要 cgo：本机 Windows 原生与 WSL 都能跑，但验收以 WSL/Linux 为准——fd 门禁只在该平台生效，CI 也用 `ubuntu-latest`（命令与原因见 `dev-environment.md` §5）。「本机 `go test` 通过」不能当作 `-race` 证据。

测试通过 `internal/natstest` 在本进程内启动 NATS（loopback、随机端口，基线版本 2.15.4），不需要本机另装 `nats-server`。

## 许可证

Apache License 2.0，见 [LICENSE](LICENSE)。
