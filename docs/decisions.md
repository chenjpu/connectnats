# 设计决策记录（ADR）

| 项目 | 内容 |
|---|---|
| 状态 | Draft v0.1 |
| 格式 | 每条记录包含：背景、决策、后果、已否决的备选 |
| 关联文档 | [design.md](design.md)、[protocol.md](protocol.md)、[development-plan.md](development-plan.md) |

编号规则：`ADR-0NN`，只追加不重写；推翻旧决策时新增一条并标注 `Supersedes`。

---

## ADR-001 每个 RPC 使用两条独立 subject

**背景**：connect 的 RPC 是多帧会话（请求消息、响应消息、半关闭、终止）。NATS 的 queue group 会把同一 subject 的每条消息分给不同订阅者，若所有帧都在 procedure subject 上，一条流会被拆散到多个实例。

**决策**：`open` 走 procedure subject（参与 queue group 负载均衡），之后所有帧走该 RPC 专属的 `reqInbox`（C→S）与 `respInbox`（S→C）。

**后果**：

- 流亲和性由 subject 静态保证，不依赖 NATS 的会话概念。
- 两个方向各自只有一个发布者，因此「同一发布者对同一 subject 保序」成立，`Connect-Seq` 才有意义。
- 代价：每个 RPC 两个订阅。用 `ChanSubscribe` 小 channel 控制内存（ADR-014）。

**已否决**：

- 全部帧走 procedure subject：流会被 queue group 拆散。
- 单个 inbox 双向复用：两个发布者会交错，序号与顺序都无法保证。

---

## ADR-002 显式 `ready` 握手

**背景**：core NATS 发布到无订阅者的 subject 会静默丢弃。若客户端在 `open` 之后立刻发数据，服务端可能还没订阅 `reqInbox`。

**决策**：服务端 **先订阅** `reqInbox`，再发布 `ready`；客户端收到 `ready` 之前不发布任何数据帧（`open` 内嵌的首条消息除外，因为它在 `open` 之前不可能被丢弃——服务端此时还没订阅，但 `open` 本身走 procedure subject，由已有订阅接收，服务端在收到 `open` 后才建立 `reqInbox` 订阅，因此内嵌消息由 `open` 自己承载，不依赖 `reqInbox`）。

**后果**：

- 客户端流与 bidi 首帧不会丢失。
- 代价：非 unary 的流多 0.5 RTT（`open` → `ready`）。unary 与 server-stream 因把首条消息塞进 `open`，仍是 1 个往返回合。
- `ready` 同时承载服务端窗口与选定 codec，省去额外协商帧。

**已否决**：

- 依赖 `Flush()` 与「同连接 SUB 先于 PUB」的时序：正确但脆弱，跨账号/跨 gateway 时不能保证；显式 `ready` 更可验证。
- 客户端先盲发、服务端补发 `ready` 后重放：需要缓冲与去重，复杂度远高于一次 `ready`。

---

## ADR-003 一个服务一个订阅，进程内路由

**背景**：直觉做法是为每个方法订阅精确 subject，再加一个 service 级通配订阅兜住未知方法。

**决策**：只为 service 子树建立**一个**订阅 `<prefix>.<service>.>`，进程内用 `map[fullSubject]Spec` 路由；未命中的 procedure 交给 `Server.Call`（unknown handler）。

**后果**：

- 避免 NATS 没有「最长匹配」导致的重复投递（精确订阅与通配订阅会各收一份）。
- service 名含 `.`，因此订阅之间存在前缀重叠（`connect.rpc.connect.ping.>` ⊃ `…ping.v1.PingService.Ping`）。用「`Connect-Procedure` 的 service 必须等于订阅所属 service，否则静默丢弃」来消解，而不是回复 `Unimplemented`（会和真正实例的 `end` 竞争）。见 protocol.md §2.2.1。
- 订阅数 = 服务数，而不是方法数。
- 新增方法无需重新订阅（但 connect 的 `Server.Register` 本身要求在 `Mount` 之前完成，见 ADR-014）。

**已否决**：每方法一订阅 + catch-all（重复投递）；只用 catch-all 且靠 NATS 侧解析（无法拿到 Spec，且通配范围过宽）。

---

## ADR-004 流控以消息条数计，不用字节

**背景**：NATS 有 `max_payload` 与 pending bytes 限制，但没有端到端窗口。

**决策**：`Connect-Window` + `Connect-Consumed` 以**消息条数**为单位，语义是「接收方可缓冲多少条未消费消息」。

**后果**：

- 实现简单，与 connect 的「消息」抽象一致，`Receive` 一次对应一次 credit。
- 内存上界 = `window × max_payload`，最坏情况仍是 16 MiB（window=16、1 MiB/条）。可接受，并在 M7 增加 `WithReadMaxBytes` 收紧。
- 字节窗口留作扩展（design.md §13.5）。

**已否决**：一开始就做字节窗口（需要每帧计费、credit 计算更复杂，且 connect 没有暴露字节级背压 API）。

---

## ADR-005 credit 可挂载到任意出站帧

**背景**：bidi 的 ping-pong 场景下，若每条消息后都单独发 `credit`，消息量翻倍。

**决策**：`Connect-Consumed` 是累计值，可以出现在任何出站帧上；接收方按「半窗口」阈值决定是立即发独立 `credit` 还是搭下一次出站帧。

**后果**：

- ping-pong 零额外帧；只收不发时每半窗口补一次。
- 累计值使 credit 幂等，丢一帧不会永久卡死（下一条帧带更大值即可恢复）。
- 需要发送侧在每次发布前读取本地 `recvTotal`，实现上多一次原子读。

**已否决**：增量式 credit（丢一帧即永久偏移）；每消息独立 `credit`（消息量翻倍）。

---

## ADR-006 `end` 载荷用 JSON，不用 proto

**背景**：`end` 需要携带 `code`、`message`、`details`。

**决策**：v1 用 JSON；`Connect-Nats-Version` 为将来切换留口子。

**后果**：

- `nats sub` / `nats req` 可直接观察，排障成本低。
- 需要手写 `marshalStatus`/`unmarshalStatus`（约 60 行），但避免为状态定义一个 proto 并引入生成流程。
- 未知字段可忽略，向前兼容容易。

**已否决**：内联 proto（需要 `.proto` + codegen，且对非 Go 实现的观察者不友好）；`code` 只放 header（details 无处安放）。

---

## ADR-007 双向流进入 v1，标记 experimental

**背景**：bidi 原为「备选需求」。

**决策**：v1 实现 bidi，文档标记 experimental。

**后果**：

- 协议零新增帧：两个 subject 本来就方向独立。
- 增量成本集中在半关闭语义、终止顺序、credit 复用与测试矩阵（development-plan M5）。
- 标记 experimental 为后续调整窗口/credit 策略留出空间。

**已否决**：推迟到 v0.2（会让 credit 设计只针对单向流优化，后续加 bidi 时容易返工）。

---

## ADR-008 core NATS 优先，JetStream 延后

**背景**：JetStream 能提供 at-least-once 与断点续传。

**决策**：v1 只做 core NATS；协议保留 `Connect-Stream` 与 `Connect-Seq`，为 JetStream 模式留出扩展点。

**后果**：

- v1 语义诚实：at-most-once，故障时以 `DataLoss`/`Unavailable` 暴露。
- JetStream 模式（每流 consumer、ack、去重窗口）作为独立开关，不污染主路径。
- 用户需要可靠性时，必须先理解「`Send` 返回 nil ≠ 对端已处理」（ADR-011）。

**已否决**：v1 直接基于 JetStream（动态 inbox 难以纳入 stream、每流 consumer 开销大、延迟高）。

---

## ADR-009 独立模块 `connectrpc.com/connectnats`

**背景**：也可以把 NATS 传输放进 connect-go 作为 `connectnats` 子包。

**决策**：独立仓库/模块，`replace` 指向本地 `../connect-go` 开发。

**后果**：

- connect-go 核心保持零 NATS 依赖（当前 `go.mod` 只依赖 protobuf）。
- 版本节奏独立；发布矩阵简单。
- 代价：`scrubHandlerError` 这类内部逻辑需要复制（ADR-010），且跨仓库联调需要 `replace`。

**已否决**：并入 connect-go（会给核心引入 nats.go，违背 v2「core 不绑定传输」的目标）。

---

## ADR-010 复制 `scrubHandlerError`，先不改 core

**背景**：`connecthttp` 的 handler 错误 scrub 逻辑是私有函数，NATS 传输需要同样语义（远端错误 → `Internal`，普通 error → `Unknown` 且清空 message）。

**决策**：在 `connectnats` 内复刻约 20 行逻辑，并在代码注释中标注来源与同步义务；后续可向 connect-go 提议导出 `connect.ScrubHandlerError`。

**后果**：

- 不阻塞 v1；行为与 `connecthttp` 一致。
- 存在规则漂移风险，用一条「与 connecthttp 对齐」的契约测试兜住（development-plan M8-T2）。

**已否决**：直接 import `connecthttp` 的内部实现（跨包不可用）；把错误原样透出（泄露内部信息，违反 connect 约定）。

---

## ADR-011 `Send` 成功只表示「已交给 NATS」

**背景**：core NATS at-most-once，且服务端可能在客户端发送后立即结束。

**决策**：在包文档、`ClientStream.Send` 的 doc comment 与 README 中明确：`Send` 返回 nil 不代表对端已处理；只有 `Receive` 到达 `io.EOF` 才代表 RPC 正常结束。

**后果**：

- 用户不会误以为流式上传是可靠的。
- 需要可靠投递时走 JetStream 或应用层 ack/幂等键。
- `Send` 在观察到 `end` 后返回 `io.EOF`，与 connect 语义一致。

**已否决**：让 `Send` 等待对端 ack（会引入逐消息往返，且 core NATS 无法表达 ack）。

---

## ADR-012 每侧一个后台 reader + 共享 keepalive 循环

**背景**：调用方可能长时间阻塞在 `Send`（等 credit），此时仍需处理 `end`/`cancel`/`credit`/`ping`。

**决策**：

- 每个流一个 reader goroutine，只做「解析帧 + 更新状态 + 入队」，不做用户回调。
- 保活用**一个进程级**循环 + 最小堆管理所有流的 deadline，而不是每流一个 ticker。

**后果**：

- `Send`/`Receive` 的语义不被对端控制帧阻塞。
- 1000 条空闲流只多 1000 个 reader goroutine 与 1 个 ticker。
- reader 必须在流终止时退出，用 `goleak` 守住。

**已否决**：无 reader、在 `Send` 里同步读（会死锁）；每流一个 keepalive goroutine（goroutine 数量翻倍）。

---

## ADR-013 接收订阅使用 `ChanSubscribe` + 自定义容量

**背景**：`SubscribeSync` 内部 `make(chan *Msg, SubChanLen)`，默认 65536，约 512 KiB/订阅；每 RPC 两个订阅会让内存爆炸。

**决策**：一律 `ChanSubscribe`，容量 = `window + controlSlack`（默认 16 + 8）；`window == 0` 时用 `WithReadBuffer`（默认 1024）。

**后果**：

- 每流内存与窗口挂钩，可预测。
- channel 满时 nats.go 非阻塞丢弃并标记 slow consumer，正好作为「对端违反窗口」的硬边界，`Dropped()>0` → `DataLoss`。

**已否决**：`SubscribeSync`（内存）；`Subscribe` 异步回调（回调里无法阻塞，会把背压推给 NATS 的 pending 队列）。

---

## ADR-014 服务端 `Mount` 要求注册表已完成

**背景**：connect 的 `Server.Register` 与 `Specs()` 在 v2 中不是并发安全的（`Specs` 返回迭代器）。

**决策**：`Mount` 遍历一次 `Specs()` 快照并建立订阅；文档要求「所有 `Register` 必须在 `Mount` 之前完成」；`Mount` 之后新增方法不会被路由（会走 unknown handler）。

**后果**：

- 无需在每次调用时读注册表，热路径无锁。
- 动态注册需重新 `Mount`（或调用 `Service.Reload`，作为后续扩展）。

**已否决**：每次 `open` 时查注册表（需要锁 + 迭代器不可复用）；监听注册变化（connect core 没有该事件）。

---

## ADR-015 不接管 `*nats.Conn` 的生命周期

**背景**：用户可能用同一条连接承载多个传输实例或普通 pub/sub。

**决策**：`NewTransport` / `Mount` 只使用传入的连接；`Transport.Close()` 只退订自己创建的订阅，不调用 `conn.Close()`；`Service.Shutdown` 同理。

**后果**：

- 连接所有权清晰，避免「库关闭了用户的连接」这类事故。
- 用户需自行保证在 `Shutdown`/`Close` 之后才关闭连接。

**已否决**：内部 `nats.Connect(url)`（隐藏连接配置，且无法复用）。

---

## ADR-016 v1 不实现 chunk 帧

**背景**：NATS 默认 `max_payload` 为 1 MiB，protobuf 消息很容易超过。

**决策**：v1 超限直接 `ResourceExhausted`，并在错误 message 中提示 `max_payload`；chunk 作为 v0.2 扩展（`Connect-Msg-Id`/`Connect-Chunk-Index`/`Connect-Chunk-Count`）。

**后果**：

- v1 行为可预测，不会出现「一半 chunk 到达」的中间态。
- 需要 chunk 的用户可调大服务端 `max_payload`（运维手段），或等待扩展。
- 协议层无需变更即可加入 chunk（`msg` 帧内再分层）。

**已否决**：v1 就做 chunk（重组缓冲、超时清理、与 credit 的交互都要额外设计，且会推迟 unary 上线）。

---

## 待决

| 编号 | 问题 | 影响 | 备注 |
|---|---|---|---|
| Q1 | 是否需要 `goaway` 帧 | 优雅退出时可让幂等调用主动重试 | 当前用 `end` + `Unavailable` 已可工作 |
| Q2 | v1 是否加字节窗口 | 大消息 × 窗口的内存峰值 | 需要 connect 暴露字节级信息，或传输层自行统计 |
| Q3 | 未知方法的 `Spec.StreamType` | 影响 unknown handler 可用的流形状 | 当前固定 `Bidi` |
| Q4 | `Mount` 后动态注册 | 需要 `Service.Reload` | 见 ADR-014 |
| Q5 | 单连接多路复用（一个通配 inbox） | 订阅数从 2×N 降到 1 | 需要「前缀注册」握手与服务端缓存 |
| Q6 | 是否内置 unary 重试拦截器 | 幂等方法在 `Unavailable` 时可自动重试 | 只在 `IdempotencyLevel` 允许时；可能更适合放在用户侧 |
