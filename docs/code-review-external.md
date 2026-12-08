# connectnats 代码审查总结

- **审查对象**：`github.com/chenjpu/connectnats`（你上传的 `connectnats-main.zip`）
- **项目定位**：connect-go v2 的 NATS 传输层，支持四种 RPC 形态，不依赖 `net/http`
- **审查日期**：2026-12-06
- **审查方式**：静态阅读源码、文档、CI 配置，并对全仓库做模式扫描；**没有运行任何代码**

> 本文汇总的是拿到完整源码之后的三轮分析：代码质量与正确性、安全与可信度、性能与内存。拿到源码之前我只读过 README 和 `transport.go`，那一轮的结论已并入本文，以本文为准。

> **状态头（2026-12-08）**：本文是 2026-12-06 对基线 `f7d3940` 的静态评审原文，除本状态头外不改写；行号会随修复漂移，定位以符号名为准。条目使用稳定 ID：正确性 `C1–C8`、安全 `S1–S7`、工程与供应链 `E1–E6`、性能 `P1–P10`。逐条修复状态、批次与证据见 [`code-review-tracker.md`](code-review-tracker.md) §2；截至本日期，P0 六项与 1.0 范围 P1 已关闭，剩余项按台账标注为 `1.0 前`、`1.0 后` 或 `已裁决不修`。

---

## 1. 范围、方法与限制

### 1.1 读过的内容

| 范围 | 文件 |
|---|---|
| 通读 | `transport.go`、`flow.go`、`semaphore.go`、`stall.go`、`keepalive.go`、`server.go`、`server_dispatch.go`、`server_stream.go`、`client_stream.go`、`wire.go`、`header.go`、`metadata.go`、`subject.go`、`message.go`、`compression.go`、`micro_server.go`（dispatch 部分）、`go.mod`、`go.sum`、`.github/workflows/*`、`.golangci.yml` |
| 部分读 | `unary_server.go`（约一半，含 `dispatchUnary`、`dispatchCancel`）、`unary_client.go`（调用路径）、`docs/protocol.md` §8、`docs/decisions.md` 与 `docs/production-deployment.md` 的相关段落 |
| 仅做模式扫描 | 其余非测试源码、`example/*`、`internal/*`、全部测试文件 |
| 没有读 | 约 1.9 万行测试的内部逻辑、`micro.go` 其余部分、`observability.go`、`status.go`、`log.go` |

### 1.2 做不到的事

- 沙箱里没有 Go 工具链，也拉不到依赖，所以没有跑 `go vet`、测试、`-race` 和基准。
- 没有核对 `go.sum` 的哈希值。
- 性能数据来自仓库自己的文档，口径是单机 loopback，不能当作跨机承诺。
- 凡是写了"估计"的数字，都是我按代码结构推算的量级，不是实测。

### 1.3 置信度标注

| 标注 | 含义 |
|---|---|
| 高 | 我直接读到了相关代码，推理链完整 |
| 中 | 推理成立，但依赖我没读到的第三方行为或需要运行验证 |
| 低 | 假设性判断，需要先验证 |

---

## 2. 总体结论

1. **整体质量高于同类项目。** 注释写的是"为什么"，终止优先级、资源上界、故障注入都有考虑，测试量约为生产代码的 2.2 倍。
2. **没有发现恶意代码、后门、混淆、外联或可疑依赖**（见 §6.1）。
3. **最值得优先处理的是 4 件事：**
   - `Mount` 期间对共享字段的无锁写入（数据竞态，§4 C1）；
   - 流控 credit 发布失败后不回滚，可能造成永久停滞（§4 C2）；
   - 服务端路由 token 可被其他合法调用者预测（§5 S1）；
   - 任何调用者都能长期占满服务端并发名额（§5 S2）。
4. 性能上没有结构性瓶颈，改进空间集中在"每次调用多一个 goroutine"、"全库没有对象池"和"默认内存上界过大"。
5. 项目很新（单作者、没有 Release 和 tag、没有独立评审），上线前建议锁定 commit，并自行复核本文的几条关键发现。

---

## 3. 项目概况

| 项 | 数据 |
|---|---|
| 生产代码 | 约 8,700 行 |
| 测试代码 | 约 19,200 行（约 2.2 倍于生产代码） |
| 一元调用 | 单消息形态，2 条 NATS 消息 |
| 流式调用 | `open → ready` 握手，之后按帧收发；credit 窗口流控、ping 保活、序号检测丢帧 |
| 并发模型 | 每个 Transport 一个响应池订阅，每个 Service 一个请求池订阅，调用按 subject token 分发到每流有界队列 |
| 保活 | 每个 Transport/Service 一个 goroutine，最小堆 + 单 ticker |

核心模块职责：

- `flow.go`：序号与窗口/credit 的纯逻辑，没有锁和 I/O。
- `keepalive.go`：共享保活循环。
- `server_dispatch.go`：open 帧校验、并发信号量、路由注册。
- `server_stream.go` / `client_stream.go`：流的完整状态机。
- `transport.go` / `server.go`：连接、池订阅、生命周期。

---

## 4. 正确性与健壮性

### C1 `Mount` 期间的数据竞态　〔高〕

`Mount` 先创建方法订阅，之后才完成下面这些写入，而且都没有持锁：

- `service.subs = append(...)`，约在 `server.go:205`、`:219`、`:238`
- `s.poolSub = sub`，约在 `server.go:269`
- `service.opts.metrics = composeMicroMetrics(...)`，在 `server.go:226`

这些写入发生时，订阅回调可能已经在跑。dispatch 里的 `s.opts.streamStarted(stream.metricsInfo())`（`server_dispatch.go:126`）会读 `opts.metrics`，`metricsInfo()` 又会调 `SubscriptionCount()` 读 `subs` 和 `poolSub`。

**触发条件**：Mount 进行中恰好有 open 请求到达，典型场景是滚动发布时新实例已加入 queue group 且流量在进来。现有测试没有人在 Mount 期间发请求，所以不会暴露，但 `-race` 在这种场景下会报。

**建议**：
- 把 `opts` 视为不可变，micro 指标组合放进 `newOptions` 或在订阅之前完成。
- 订阅顺序改为先建 pool 订阅，再订方法订阅，最后 flush，这样 `ready` 返回的 `reqInbox` 一定已经有路由。
- `subs` 和 `poolSub` 的赋值放在 `mu` 下。

### C2 credit 发布失败后不回滚，可能造成永久停滞　〔中〕

流程：接收方 `receiveOne` 在锁内 `markCredited(credit)`，解锁后才 `sendCredit`，发布错误被 `_ =` 忽略（`server_stream.go:696`、`client_stream.go:713`）。之后 `outstandingCredit()` 只在 `dequeued > lastCredited` 时为真（`flow.go:107`），所以这个 credit 不会再被搭载到后续帧上，包括 ping。

后果：如果这一帧发布失败或在网络层丢失，而发送方恰好卡在窗口上限，就没有任何后续帧会携带更大的累计值。两侧 ping 照常往返，keepalive 认为对端活着，发送方一直阻塞。`WithSendStallTimeout` 默认关闭，没有兜底。

文档的表述与实现有出入：
- `decisions.md:99` 说"丢一帧不会永久卡死，下一条帧带更大值即可恢复"，但"下一条帧带更大值"要求接收方之后还有新的消费，而发送方被阻塞时恰好没有。
- `protocol.md §8.3` 写了 ping SHOULD 携带 consumed，实现没有无条件携带。
- `design.md:621` 认为 credit 丢失"通常伴随数据丢失"，序号缺口会先报 `DataLoss`。多数情况成立，但"只丢 credit"的情形（比如重连间隙里单向丢一帧）没有覆盖。

**建议（两条都做）**：
1. 发布失败时回滚 `lastCredited`，让下一帧重新携带。
2. 当 `window > 0` 时，让 ping 无条件带上当前累计的 `dequeued`（幂等、开销只是一个 header）。

再加一个故障注入测试：丢弃第 N 个 credit 帧，断言流能恢复。

### C3 `Shutdown` 不是排空，而是直接中止　〔高〕

`Shutdown`（`server.go:402` 一带）取消订阅后，对所有在飞的流和一元调用立即 `abortWith(Unavailable)`，再等 handler 返回。名字和 README 示例（带超时 ctx）都暗示"等在飞调用完成"，实际上滚动发布会打断每一个在飞调用，哪怕它们 100 ms 内就能结束。我在代码和文档里没有找到"先排空、超时再中止"的路径。

**建议**：做成两阶段——停止接新调用，在 ctx 的前一部分时间内等调用自然结束，到期再中止剩余的；或提供 `WithShutdownGrace`。

### C4 客户端取消握手阶段的调用时，并发名额被占用最长 5 秒　〔高〕

`stopInOpening`（`client_stream.go:1113`）为每个在握手阶段被取消的调用起一个 goroutine，等 `min(keepaliveInterval, 5s)` 后才 `cleanup()`，而 `releaseSlot` 在 `cleanup` 里（`:1159`）。服务端不可达时，每个超时的调用在取消后仍占着 `WithMaxConcurrentCalls` 的名额。默认 1024，一个 5 秒窗口内 1024 次超时，后续调用就会收到 `ResourceExhausted`，而不是更准确的 `Unavailable`。

**建议**：把"并发名额"和"响应路由"分开释放——终止时立即还名额，路由保留到宽限期结束。

### C5 keepalive 的三个问题　〔高〕

1. **堆里保留已结束的流**：`unregister` 只把条目标成非活动（`keepalive.go:181`），条目留在堆里直到到期，期间 `entry.peer` 仍引用整个流对象。流式调用高频创建销毁时，被拖住的流对象数量约等于"每秒新建流数 × 保活间隔（默认 30 秒）"。一元调用没有保活，不受影响。
2. **基于挂钟而不是单调时钟**：`activityClock` 存 `UnixNano`（`keepalive.go:41`、`:51`），`load()` 返回的 `time.Time` 没有单调读数。NTP 校时、虚拟机恢复或手工改时钟，会让一批健康的流被判超时，或让检测延迟。README 只提到了虚拟机挂起。
3. **单 goroutine 内联执行 ping 和过期处理**（`keepalive.go:267`、`:273`）：一个流的发布或加锁被阻塞，会拖慢所有流的保活。

**建议**：
- `unregister` 里在锁内把 `entry.peer = nil`，更彻底的做法是给堆条目维护下标后 `heap.Remove`。
- 存"相对固定起点的 `time.Since`"（int64 纳秒），全程用 duration 比较。
- ping 时对流锁用 `TryLock`：拿不到就说明该流正在发送，活跃时间会被刷新，直接跳过。

### C6 网络 I/O 发生在流的状态锁内　〔高〕

`Send` 在持有 `s.mu` 时调 `conn.PublishMsg`（`server_stream.go:720`、`client_stream.go:677`）。保序确实需要串行，但状态锁和发送锁可以分开：用独立的 `sendMu` 保证序号与发布的顺序，`mu` 只保护状态。否则连接背压时，同一条流的 `readLoop` 会在 `mergeConsumed` 上被卡住，`frames` 队列（容量 `window + 8`）填满后以 `DataLoss` 结束，同时拉长尾延迟。

### C7 `transport.go` 与池订阅的问题　〔中到高〕

| 问题 | 说明 | 建议 |
|---|---|---|
| `poolRejection` 可能漏报 | `LastError` 是连接级的，代码用"与之前的错误 `errors.Is` 相同就当没发生"来排除旧错误；如果之前已有一次同类型的权限错误，这次新的拒绝会被误判为旧错误。`Mount` 里有同样的用法 | 文档里写明限制，或让调用方传入 `ErrorHandler` 做更精确的关联 |
| 丢包检测搭在"下一条消息到达"上 | `runPool` 每收到一条消息才检查一次 `dropped()`；被丢的恰好是最后一条时检测不到，只能等 deadline | 用 nats.go 的 `ErrorHandler`（SlowConsumer）驱动，或降低检查频率 |
| 一次丢包会中止所有在飞调用 | 无法知道丢了哪条，保守但爆炸半径大 | 文档里明确"一个慢消费者会连累整个 Transport" |
| `Close()` 可能无限等待 | `<-t.drained` 和 `<-t.poolDone` 没有超时 | `Close` 内部用带默认超时的 `Shutdown`，或文档说明可能阻塞 |
| `NewTransport` 的 flush 忽略调用方 ctx | 用 `context.Background()` 加固定超时 | 提供 `NewTransportContext(ctx, ...)` |
| 两份状态来源 | `poolClosed` 与 `poolGone`、`routes` 与 `streams` 并行维护，现在是对的，改动时容易漏一份 | 收敛成一个状态结构，标注 `// guarded by mu` |
| `sync.Map` 加类型断言 | `value.(clientCall)` 失败后静默返回 | 用泛型封装，或在不可达分支里记录日志 |
| 注释前后矛盾 | `subjects` 字段注释说"不需要淘汰"，下面又说有上限 | 统一措辞 |

### C8 结构与可维护性　〔高〕

1. **客户端和服务端的流控逻辑复制了一份。** `sendLocked`、`waitCreditLocked`、`stallErrorLocked`、`receiveOne` 里的出队与 credit 逻辑、`pending` 队列管理，在 `client_stream.go` 与 `server_stream.go` 里几乎逐行相同。C2 的问题就得改两处。建议抽出一个共享的嵌入结构（暂称 `flowEndpoint`），封装发送窗口、接收窗口、pending 队列、stall 与 credit 发送，单独写单元测试。`flow.go` 的纯逻辑风格正好适合承接。
2. **`clientStream` 的状态机过于分散。** 约 20 个布尔和 `Once` 字段（`opened`、`ready`、`terminal`、`peerEnded`、`armed`、`cleanupPending`、`settledOnce`、`finishOnce`、`cleanupOnce`、`openingStopOnce` 等）。终止入口有 `abort`、`onContextDone`、`Close`、`handleEnd`、`keepaliveExpired`、`readLoop` 退出，其中前三个各自重复"置 terminal、snapshotPending、清空 pending、Broadcast"这段。建议收敛成一个 `terminateLocked(reason)` 加显式状态枚举；你已有 `state_matrix_test` 和 `termination_matrix_test`，是现成的安全网。
3. **`Mount` 有 143 行**，其中四处重复"`unsubscribeAll()` 后返回错误"，用 defer 回滚加成功标志更清楚。其他长函数：`dispatchUnary`（142 行）、`unaryCall.Receive`（104 行）、`dispatch`（103 行）。
4. **空消息处理不一致。** 服务端 `unmarshalMessage` 在 `len(data) == 0` 时跳过反序列化（`server_stream.go:940`），客户端不跳过（`client_stream.go:1308`）。如果调用方在循环里复用同一个 `msg` 变量，空消息会在服务端留下上一条的残留字段。这条需要结合 connect 的 proto codec 行为确认。〔低〕
5. **`isClosed()` 在每次 dispatch 上拿互斥锁**（`server_dispatch.go:217`），可换成 `atomic.Bool`。
6. **指标参数被无条件构造**（`server_dispatch.go:126`）：`s.opts.streamStarted(stream.metricsInfo())` 先求参数，再判断回调是否为 nil，会锁一次 `service.mu`，没配置 `WithMetrics` 时也一样。应判空后再构造。另外 `StreamStarted` 回调跑在 NATS 订阅的串行回调 goroutine 上，用户回调一慢会拖慢同一订阅上所有 open，文档里应明说。

---

## 5. 安全

### 5.1 风险总览

| 编号 | 严重度 | 概要 |
|---|---|---|
| S1 | 中到高（多租户场景） | 服务端路由 token 可被其他合法调用者预测，可取消或干扰别人的流 |
| S2 | 中 | 任何调用者都能长期占满服务端并发名额 |
| S3 | 中到低 | 没有调用方身份，元数据可被任意伪造 |
| S4 | 低到中 | 客户端对 `ready` 里的请求 inbox 校验过松 |
| S5 | 低到中 | micro 发现的回复未校验，存在放大和信息泄露 |
| S6 | 低 | 输入上界缺失，"0 等于不限"的选项 |
| S7 | 低 | NATS 回调里没有 `recover` 兜底，fuzz 覆盖面窄 |

### S1 路由 token 可预测　〔高〕

**事实（读过本仓库代码和 nuid 上游源码）**：
- 帧式流的 `routeToken` 来自 `nuid.Next()`（`server_dispatch.go:115`）；实例 token `instanceID` 也来自同一个全局 nuid 生成器。
- nuid 的结构是 12 位 `crypto/rand` 前缀加 10 位序列。进程内所有 ID 共用这个前缀，直到序列耗尽才重新随机。
- 序列每次加一个固定步长，步长在 33 到 332 之间，对同一个前缀不变；序列起点和步长用的是 `math/rand`，不是密码学随机。
- 每个合法调用者都会在 `ready` 里拿到自己那条流的 `reqInbox`，里面就有 `<instanceToken>.<routeToken>.req`。

**推论**：
- 攻击者只需要一个普通的、有调用权限的 NATS 客户端。它先打开几条自己的流，就拿到了前缀和序列样本，多个样本的差值取最大公约数就能还原步长。
- 之后别人的 token 就是"已观察序列加上步长的整数倍"，只需要枚举一个有限窗口，每个猜测只是一次很小的 publish。
- 命中后可以向别人的流发 `cancel`，也可以发 `close-send`、`credit`、`ping`，在序号猜对时还能发 `msg`，从而干扰甚至往别人的请求方向注入数据。
- 按 `decisions.md` 的约定，被取消的一方收不到任何信号，只能等自己的 deadline。

**文档里的结论与此不一致**：
- `decisions.md:1050`："nuid 的随机前缀约 96 位，暴破不可行，观察才是路径。"
- 同一份文档："v2 里取消目标只经 `ready` 交给调用者，旁观者拿不到 `routeToken`。"

这两句对"完全没见过任何 token 的外人"成立，对"同样是合法调用者的攻击者"不成立：前缀已经在它自己的 `ready` 里暴露，剩下的熵只有序列部分。`production-deployment.md:97` 接受了"同应用内被攻陷的客户端可以伪造取消"，但那条的推理基于"需要观察"，实际成本比文档假设的低很多。

**影响范围**：只在多个互不信任的调用方共用同一个 NATS 账号时才是实质风险；每个应用一个账号时影响小。

**建议（不改线协议，token 对外是不透明字符串）**：
- `routeToken`、`instanceID`、客户端的 `streamID` 和 transport token，都改用 `crypto/rand`。项目要求 Go 1.27，可以直接用 `rand.Text()`（128 位、26 位 base32 字符），开销在亚微秒级。
- 修正 `decisions.md:1050` 和 `protocol.md §13.3` 里的威胁说明。
- 加一个回归测试：开两条流取两个 token，推算步长，断言无法命中第三条流。

### S2 并发名额耗尽　〔高〕

- 服务端对 `Connect-Timeout-Ms` 缺省的流不设上限（`req.timeout > 0` 才加 deadline）。
- 保活只看"是否收到任何帧"，ping 也算。所以一个 30 秒发一次 ping、从不发数据的客户端，可以让一条流无限期存活。
- `open` 成本很低，默认 `WithMaxConcurrentCalls` 是 1024，一个连接循环打开就能占满，之后正常调用收到 `ResourceExhausted`。
- 库里没有"最长调用时长"或"空闲数据超时"选项（我搜过 `MaxCallDuration`、`IdleTimeout`，没有）。

**建议**：
- 增加 `WithMaxCallDuration(d)`：服务端对所有调用施加 `min(客户端声明的 timeout, d)`。
- 增加 `WithStreamIdleTimeout(d)`：只有数据帧或 credit 进展才刷新，ping 不算。
- 文档明确写出"没有按调用方的配额，因为 NATS 不提供发布者身份"。

### S3 没有调用方身份　〔高〕

任何有 publish 权限的人都能写 `Connect-Req-Authorization` 之类的元数据，`PeerAddr` 也为空。如果拦截器按 connect-go v2 的习惯读 header 做鉴权，这个 header 在 NATS 上不可信。

**建议**：文档里单独写一节——身份只能来自 NATS 账号和 ACL，或者来自应用层可验证的令牌（比如服务端校验签名）；不要信任 `Connect-Req-*` 里表示身份的 header。

### S4 客户端对 `ready` 里请求 inbox 的校验过松　〔高〕

`validateRequestSubject`（`wire.go:416`、`subject.go:171`）只检查"非空、无通配符、至少三个 token、以 `.req` 结尾"。代码注释说客户端不知道服务端的 inbox 前缀，但 `production-deployment.md §4` 要求两侧 `WithInboxPrefix` 必须一致，所以客户端其实知道。

后果：如果有人能伪造一个 `ready`（需要知道客户端 inbox，或本身就是冒充服务端的节点），可以让客户端把后续帧（包括用户消息）发到任意以 `.req` 结尾的 subject。ACL 能兜住一部分，但这是纵深防御的缺口。

**建议**：客户端对 `reqInbox` 也用 `validateInbox(opts.inboxPrefix, reqInbox, clientToServer)`，要求落在自己的 inbox 前缀下。

### S5 micro 发现的回复没有校验　〔高〕

`micro_server.go` 对 `$SRV.PING/INFO/STATS` 直接 `msg.Respond`，回复 subject 来自请求方，没有像主路径那样用 `validateInbox` 检查：
- 一个很小的请求可以让服务端往任意 subject（比如受害者的 inbox）发一份 INFO JSON；一个 Mount 里有 N 个服务就发 N 份。
- 响应里的实例 `id` 就是和路由 token 同一个 nuid 生成器的值，等于白送一个序列样本，加重 S1。

该功能默认关闭。**建议**：校验回复 subject（至少限制在 inbox 命名空间内），并让 micro `id` 与路由 token 用不同来源的随机值。

### S6 输入上界与"0 等于不限"　〔高〕

- `Connect-Timeout-Ms` 解析后直接 `time.Duration(ms) * time.Millisecond`（`wire.go:365`，`unary_server.go:169` 同样写法），超大值会整数溢出。后果只是该调用没有或立即过期，不会提权，但应加上限。
- `Connect-Window` 做了 `int(rawWindow)`，32 位平台上可能截断。
- `WithReadMaxBytes(0)` 会关闭解压后大小限制（`message.go:75`、`:82` 里 `readMaxBytes > 0` 才限制），等于关掉解压炸弹防护。建议拒绝 0，或文档标红。`WithHeaderMaxBytes(0)` 同理。

### S7 缺少"回调不能崩进程"的兜底　〔中〕

NATS 订阅回调（`dispatch`、`dispatchCancel`、micro 的 `dispatch`、池的投递路径）里没有 `recover`。我读到的解析代码都返回错误而不是 panic，没有发现具体的可触发路径；但一旦将来有 bug，任何能 publish 的人就能让副本崩溃。

fuzz 目前只覆盖 `parseFrame` 和 `decodeEndStream`。**建议**：补 fuzz 目标（`validateOpen`、`validateInbox`、`streamIDFromResponseInbox`、`decodeMetadata`、`dispatchUnary` 的 header 路径），并在回调入口加统一的 `recover`、日志和计数。

### 5.2 安全方面做得好的地方

- **注入防护**：用户元数据值拒绝 CR、LF、NUL（`header.go:147`，`metadata.go`、`status.go` 都用）；header 名必须是 RFC 7230 token；规范化后冲突的直接拒绝；标量 header 出现多次也拒绝。
- **数字解析**：`parseDecimal` 不接受符号、空白、前导零和超出 int64 的值。
- **回复 inbox 校验**（`subject.go:132`）：必须在 inbox 前缀下，无空白、通配符和 `/`，至少三个 token，方向后缀正确，防止服务端被诱导往 `$SYS.>` 发布。
- **服务端自己分配请求 inbox**；客户端传来的 `Connect-Request-Subject` 被完全忽略；`Connect-Stream` 不作路由键。
- **取消按服务名限定作用域**（`dispatchCancel`），跨服务取消已被收紧并有负向测试。
- **解压**用 `io.LimitReader`，默认上限 4 MiB。
- **handler 的普通错误不会泄露给客户端**，handler panic 被 recover。
- **未知 token 的注入只做 `Load` 不插入**，并有 10⁴ 量级的基数测试。
- **单流队列溢出只中止该流**（`deliver` 非阻塞），不拖垮共享的订阅池。

---

## 6. 可信度与供应链

### 6.1 恶意代码排查

| 检查项 | 结果 |
|---|---|
| 库代码里的 `os/exec`、`net/http`、`net.Dial`、`plugin`、`cgo`、`go:linkname`、`unsafe` | 全部没有；`unsafe` 只出现在示例里 protoc 生成的 `ping.pb.go` |
| `os` 的用法 | 库里只有 `errors.go:54,89` 用 `os.ErrDeadlineExceeded`；`os.Getenv` 只在 `example/*` 和 `internal/testgate`（读 `NATS_URL`、`CONNECTNATS_TESTGATE_DEBUG`） |
| `init()` 副作用 | 只有生成代码里的一个 |
| 编码或混淆内容 | 没有；`base64` 只用于编码错误详情（`status.go:170`），源码里的 `\x..` 是 protobuf 描述符 |
| 硬编码外部 URL 和 IP | 只有示例和测试里的 `127.0.0.1` |
| 测试与辅助代码里的网络、exec、写文件、`Setenv` | 没有；`natstest` 只在 `127.0.0.1` 随机端口起进程内 NATS 并关闭日志 |
| 二进制、脚本、隐藏文件 | 没有，只有 `.gitignore`、`.golangci.yml`、`.github/` |
| `go.mod` 的 `replace` 和 `exclude` | 没有 |
| `go.sum` 的模块来源 | github.com、go.opentelemetry.io、golang.org、connectrpc.com、google.golang.org、go.yaml.in、go.uber.org，均为常规来源 |
| `connectrpc.com/connect/v2 v2.0.0` | 搜索核实：connectrpc 官方发布的 v2.0.0 |
| nuid 行为 | 对照了 `github.com/nats-io/nuid` 的上游源码 |
| CI 工作流 | `permissions: contents: read`；没有 `pull_request_target`；没有 `curl | sh`；secrets 只在 nightly 使用且带默认值 |

### 6.2 工程与供应链建议

| 编号 | 问题 | 建议 |
|---|---|---|
| E1 | GitHub Actions 只用 tag 固定（`checkout@v4`、`setup-go@v5`、`golangci-lint-action@v8`、`govulncheck-action@v1`），nightly 里 `nats:2` 是浮动镜像标签 | 固定到 commit SHA，配合 Dependabot |
| E2 | 缺少 `SECURITY.md`、`dependabot.yml`、`CODEOWNERS` | 补上漏洞报告渠道 |
| E3 | 没有 Release、tag 和签名 | 预览版也打 `v0.x` tag，方便使用者锁版本 |
| E4 | 根模块 `go.mod` 带着 `nats-server`、`otelconnect`、`otel/sdk`，只给测试和示例用，会放大使用者的依赖图和审计面 | 把 `example/` 和 `internal/natstest` 拆成独立模块 |
| E5 | `go.mod` 里写了 `go 1.27.4`，因 govulncheck 的 stdlib 告警（GO-2026-6859，`net/http`）而定，但库本身不使用 `net/http`，会强制所有下游升级到这个补丁版本 | `go.mod` 只写真实需要的最低语言版本，漏洞扫描的版本要求放在 CI |
| E6 | 提交信息使用内部编号（`V2-P16-F`、`M6-T5`），代码注释里也有 `ADR-023` 之类的引用，脱离开发计划文档就读不懂 | 提交信息写成自描述的；注释里的引用改成可点击的文档锚点 |
| E7 | 文档里同时有"计划类"文件（`development-plan.md`、`v0.2-gap-analysis.md`）和面向使用者的文档 | 分开存放，避免使用者误读"已完成"与"计划中" |
| E8 | 根目录有 100 多个文件，其中约 60 个是 `_test.go` | 按主题合并测试，重量级的 soak、cluster、bench 加 build tag 或挪到子目录 |
| E9 | `Option` 之间有隐式耦合：`WithWindow(0)` 时必须设置 `WithStreamMaxBytes`，多个选项里的"0"分别表示"不限"或"关闭" | 用更显式的选项（如 `WithoutFlowControl()`），或收成 `WithLimits(Limits{...})` |
| E10 | README 称帧格式和 header"已冻结"，而项目提交集中在一周内 | 在有真实使用者反馈前，保持"预览"口径，避免过早冻结 |

---

## 7. 性能、内存与 GC

### 7.1 仓库已有的基准数据

口径是单机 loopback、broker 与进程同机，不是跨机承诺；`BenchmarkUnary` 的客户端与服务端共用一条连接，只用来看分配画像。作者自己写明"5% 级别的差异在这台机器上不可信"。

| 指标 | 数据 | 出处 |
|---|---|---|
| 一元调用分配（两端合计） | 5,675 B/op，80 allocs/op | `decisions.md:1361` |
| 双向流一个往返 | 2,735 B/op，46 allocs | `decisions.md:1353` |
| `parseFrame` | 48 B/op，1 alloc（优化前 448 B、3 allocs） | `decisions.md:1353` |
| 对照：net/http 一元调用 | 148 allocs / 35 KB | `decisions.md` |
| "两消息地板" | 25 allocs / 2 KB | `decisions.md` |
| 取消路径 | 0 allocs/op | `decisions.md:1008` |
| 24 并发一元 | 约 7–8 µs/op | `design.md:774` |
| 已开流 bidi 往返 | 约 85 µs | `design.md:774` |

### 7.2 CPU 与延迟

**P1 每次调用多一个等待 goroutine。** 客户端一元调用里 `go call.watchContext()`（`unary_client.go:163`），函数体只是 `<-c.ctx.Done()` 加回调；客户端和服务端的流各有一个同样的 `watchContext`，所以每条流 3 个 goroutine。建议改成 `context.AfterFunc(ctx, c.onContextDone)`，只在 ctx 结束时才执行回调，等待期间没有 goroutine，`cleanup` 里调用返回的 `stop()`。估计每次一元调用省掉一次 goroutine 生命周期（亚微秒到约 1 µs），每条流少 1 个常驻 goroutine。

**P2 `runPool` 每条消息都读 `Dropped()`**（`server.go:309`，`transport.go:258` 一带）。据我了解，nats.go 的 `Subscription.Dropped()` 要拿订阅自己的互斥锁，而读协程投递每条消息时也要拿同一把锁，所以是每条消息一次锁争用。建议只在通道积压较多时检查，或每 N 条检查一次，或改用 `ErrorHandler` 的 SlowConsumer 事件。这条会不会在 profile 里显眼我无法确认，文档里作者说"`runPool` 未进入显著项"，建议先用基准证明再改。〔中〕

**P3 单连接的吞吐上限更可能是 nats.go 的读协程，而不是 `runPool`。** `design.md:774` 把"每服务订阅回调、每实例请求池 demux、每 Transport 响应池 demux"登记为三个串行点，并说明单 goroutine 的饱和点尚未测得。一条 NATS 连接的入站协议解析本来就是单个读协程，带 header 的消息解析还要分配 map，所以真正先到顶的更可能是这里。因此提升吞吐靠多个 Transport（多连接），而不是把订阅分片。建议文档写明"一个 Transport 对应一条连接和一个读协程"，并补一个饱和度基准。〔中〕

**P4 每帧的 header 分配。** 按 BidiPingPong 的数据，一个往返含 4 次发或收、约 46 allocs，平均每帧约 11–12 个。发送侧一帧的分配大致是：`frame` 结构、header map、每个 header 值各一个 `[]string{...}`、`strconv` 字符串、`nats.Msg`。可以在 `frame` 里放一个小数组 `[4]string`，让各个 header 值切同一块底层数组，一帧省约 3 次分配。这是微优化，估计整体收益在几个百分点，在真实网络延迟下不可见，优先级低。

**P5 网络 I/O 在流的状态锁内**：见 C6，背压下会拉长尾延迟。

### 7.3 内存

**P6 每条流的常驻开销（估算）。**
- 服务端 3 个 goroutine（handler、`readLoop`、`watchContext`），客户端 2 个。
- `frames` 通道容量是 `window + 8`，默认 24 个指针，约 0.2 KB；`WithWindow(0)` 时按 `readBuffer`（默认 1024）算，约 8 KB。
- 流结构、context、`sync.Cond`、`CallInfo`、stall 定时器、保活堆条目、header map。

我的量级估计是每条空闲流 10–30 KB（主要是 goroutine 栈），默认 1024 并发上限下总计约 10–30 MB，不算问题。真正的大头是消息体本身。

**P7 内存上界的默认值偏大。** `production-deployment.md §5` 已写明公式：`MaxConcurrentCalls × min(Window × 有效接收上限, StreamMaxBytes)`。默认值代入 `1024 × 16 × 1 MiB`，理论上界约 16 GiB（NATS 默认 `max_payload` 是 1 MiB）。文档要求内存敏感的部署自己收窄，但默认值本身应该更保守，或者 `Mount` 在默认配置下对这个乘积打一条 WARN。`WithStreamMaxBytes` 默认关闭也是同一类问题。

**P8 全库没有对象池，大消息场景分配偏高。** 我 grep 过：`sync.Pool` 和 `.Grow(` 在非测试代码里都是 0 处。

| 位置 | 问题 | 建议 |
|---|---|---|
| `message.go:103` `encodeMessage` | `bytes.Buffer` 没有预估大小，1 MiB 的消息会经历十几次翻倍扩容和拷贝 | 池化并预估容量。据我了解 nats.go 的 `PublishMsg` 返回前已把数据拷入连接写缓冲，所以编码缓冲可放回 `sync.Pool`；落地前请用测试确认你们的 nats.go 版本确实如此 |
| `message.go:75-78` 解压 | `io.ReadAll(io.LimitReader(...))` 从很小的初始容量按倍数增长，最大到 `readMaxBytes` | 按压缩后长度估一个初值，或用池化缓冲 |
| `message.go:121` 压缩 | `compressor.Compress(&compressed)` 每条消息创建一个 writer；gzip writer 内部状态很大，如果 `connectgzip` 没有池化，每条超过 `compressMinBytes`（默认 1 KiB）的消息都会带来明显的分配和 GC 压力 | **需要你验证**：开压缩跑一个 `-benchmem` 基准，看 B/op。我没有看 `connectgzip` 的实现 |
| `unary_server.go:352` 反序列化 | `UnmarshalRead(ctx, bytes.NewReader(data), msg)` 每次创建 Reader；是否多一次整体拷贝取决于 connect 的 proto codec 是否识别 `*bytes.Reader` | 用 64 KiB 以上消息做 `-benchmem` 核对（已有 `BenchmarkClusterUnaryLarge64KiB`） |

**P9 已结束的流被保活堆引用**：见 C5。

**P10 服务端一元调用会让请求体多活一段时间。** `serverUnaryCall.Receive` 里 `request := c.request` 之后没有把 `c.request` 置空（`unary_server.go:340`），请求体（`raw: msg.Data`）会被调用对象一直引用到 `cleanup`。请求很大而 handler 跑得很久时，这块内存在解码完成后仍不能回收。解码后一行 `c.request = nil` 即可（proto 对 bytes 字段是拷贝的，不会别名到原缓冲）。

### 7.4 GC 与对象生命周期

- **每次一元调用的小对象**：客户端有 `unaryCall`、`sync.Cond`、`context.WithCancel`、`releaseSlot` 闭包与它捕获的 `sync.Once`（`unary_client.go:129-130`）、`ClientInfo`。后两项可以改成把 `sync.Once` 直接嵌进结构体，省一个闭包和一个堆上的 `Once`，约 2 次分配。
- **`sync.Map` 路由表**：每个调用一次 Store 和一次 Delete，每个条目一次节点分配。项目要求 Go 1.27，底层实现对"唯一键、高频增删"的模式比旧版友好得多，不用改，只需在并发上去之后留意它在 profile 里的占比。
- **分配速率的粗算**：按 5.7 KB/op（两端合计）折算，服务端一侧约 3 KB/请求，5 万 RPS 约 150 MB/s 的短命分配，Go 的 GC 通常能舒服处理；真正会推高 GC 频率和暂停的是大消息缓冲（P8）。
- **调优建议**：流式大消息服务建议设置 `GOMEMLIMIT` 并配置 `WithStreamMaxBytes`，让存活堆有明确上界；`GOGC` 不要为了省 CPU 调得太高，否则 `pending` 里的载荷会推高峰值。

### 7.5 性能与内存方面做得好的地方

- 请求体零拷贝：直接解码 `msg.Data`，注释里写了之前复制一份的代价。
- `canonicalizeHeaders` 在 key 已规范时直接返回入参：448 B 降到 48 B。
- `receiveOne` 在 `pending = pending[1:]` 前先把槽位清零，不会因为底层数组被引用而让载荷滞留。
- 池化订阅让订阅数与并发无关；一次屏障约 31 µs，对比每次调用单独 SUB 的方案。
- 一元用单消息形态，只有 2 条 NATS 消息。
- `TestSoak` 检查堆和 goroutine 随时间不增长，是 GC 稳定性的良好兜底。

---

## 8. 综合优先级路线图

| 优先级 | 事项 | 对应编号 | 工作量 |
|---|---|---|---|
| P0 | 所有路由 token 和实例 ID 改用 `crypto/rand`，修正文档里的威胁结论，补回归测试 | S1 | 小 |
| P0 | `Mount` 竞态：`opts` 不可变、先建 pool 订阅、`subs` 和 `poolSub` 赋值加锁 | C1 | 小 |
| P0 | credit 发布失败回滚、ping 携带累计 consumed，并补故障注入测试 | C2 | 小 |
| P0 | 验证 `connectgzip` 是否池化压缩器 | P8 | 小（先测） |
| P1 | `Shutdown` 增加排空阶段 | C3 | 中 |
| P1 | 增加最长调用时长和空闲数据超时 | S2 | 中 |
| P1 | 握手阶段取消后立即释放并发名额 | C4 | 小 |
| P1 | 客户端按自己的 inbox 前缀校验 `reqInbox` | S4 | 小 |
| P1 | keepalive：堆条目释放 peer、改用单调时钟、ping 用 `TryLock` | C5 | 小到中 |
| P1 | NATS 回调入口加 `recover`，补 fuzz 目标 | S7 | 小到中 |
| P1 | 默认内存上界：WARN 或收紧默认值；服务端一元解码后置空 `c.request` | P7、P10 | 小 |
| P2 | `watchContext` 改 `context.AfterFunc` | P1 | 小 |
| P2 | 发送锁与状态锁分离；指标参数惰性构造；`isClosed` 改原子变量 | C6、C8 | 中 |
| P2 | micro 回复校验、`id` 与路由 token 分离 | S5 | 小 |
| P2 | timeout 加上限，拒绝 `ReadMaxBytes(0)` | S6 | 小 |
| P2 | 文档补"无调用方身份"一节 | S3 | 小 |
| P2 | 发送与解压缓冲池化、预估容量 | P8 | 中 |
| P2 | `Dropped()` 检查降频 | P2 | 小 |
| P3 | 抽取共享的流控结构，收敛 `clientStream` 的终止路径 | C8 | 大 |
| P3 | Actions 固定 SHA、补 `SECURITY.md` 和 Dependabot、打 tag、拆分测试专用依赖、修 `go.mod` 版本口径 | E1–E5 | 小 |

---

## 9. 建议补充的测试与基准

1. **故障注入**：丢弃第 N 个 credit 帧，断言流能恢复（C2）。
2. **Mount 期间并发请求**：在 `Mount` 过程中持续发 open，跑 `-race`（C1）。
3. **token 可预测性回归**：开两条流取两个 token，推算步长，断言无法命中第三条流（S1）。
4. **并发名额耗尽**：只发 ping 不发数据的客户端，断言服务端在上限时间内回收（S2）。
5. **大消息流式吞吐**：1 MiB 消息，窗口从 1 到 64 扫描，同时看 B/op、GC 次数和堆峰值。
6. **大量空闲流的占用**：开 1 万条空闲流，测 RSS、goroutine 数和堆大小，核对"每条 10–30 KB"的估算。
7. **流的创建销毁速率**：持续高频创建结束流，观察保活堆条目的增长（C5）。
8. **压缩开启**：有压缩和无压缩的 `-benchmem` 对比，验证 `connectgzip` 池化。
9. **饱和曲线**：固定小消息逐步加并发，在吞吐平台时抓 CPU profile，回答瓶颈在 nats.go 读协程还是 `runPool`。
10. **fuzz 目标扩充**：`validateOpen`、`validateInbox`、`streamIDFromResponseInbox`、`decodeMetadata`、`dispatchUnary` 的 header 路径。

所有基准建议带上 `-benchmem`，并保留 `-memprofile` 和 `GODEBUG=gctrace=1` 的输出，作为改动前后的对比依据。

---

## 10. 本地核验命令

我没法运行这些，建议你在本地补上：

```sh
go mod verify          # 校验依赖哈希
govulncheck ./...      # 已知漏洞扫描
go vet ./...
go test -race -count=1 ./...
go test -run '^$' -bench 'Unary|BidiPingPong|ParseFrame' -benchmem -count=5 .
```

---

## 11. 一句话总结

这是一个设计周全、测试充分的预览版项目，没有恶意迹象。上线前应优先处理 **token 可预测（S1）、`Mount` 竞态（C1）、credit 停滞（C2）、并发名额耗尽（S2）** 这四项，并在多租户场景下对 S1 的威胁模型重新评估；性能方面没有结构性问题，先验证压缩器池化和默认内存上界即可。
