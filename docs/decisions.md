# 设计决策记录（ADR）

| 项目 | 内容 |
|---|---|
| 状态 | v1.0.3 已发布（ADR-001 ~ ADR-106） |
| 格式 | 每条记录包含：背景、决策、后果、已否决的备选 |
| 关联文档 | [design.md](design.md)、[protocol.md](protocol.md)、[development-plan.md](development-plan.md) |

编号规则：`ADR-0NN`，只追加不重写；推翻旧决策时新增一条并标注 `Supersedes`。

---

## ADR-001 每个 RPC 使用两条独立 subject

> **状态**：两条 subject 的会话模型对**帧式流**仍然有效；「每个 RPC 两个订阅」的代价已由 ADR-028（客户端响应池）与 ADR-029（服务端请求池）消除。1.0 的单消息一元不建立会话，只有 method subject（请求）与调用方 `respInbox`（响应），没有 `reqInbox`，也不使用本节的两 subject 模型。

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

> **状态**：握手仍然必需；v2 中服务端改为把调用注册进实例池，并在 `ready` 中返回服务端分配的请求 subject，不再为每个调用订阅 `reqInbox`（ADR-029）。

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

**v0.2 修订（2026-11-30）**：本条决策不变，但内存上界改由默认值共同给出：`WithReadMaxBytes` 默认 4 MiB（对齐 connect HTTP）、`window` 默认 16，约 64 MiB。新增可选的 `WithStreamMaxBytes` 作为接收缓冲的本地上界：默认关闭，`WithWindow(0)` 时必须显式设置；超限以 `ResourceExhausted` 终止该流。字节窗口（以字节计的 credit）仍未实现，见 design.md §13.5。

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

**背景**：`end` 需要携带状态与 trailer。

**决策**：v1 用 JSON，且直接采用 connect 协议的 end-stream message 形状；`Connect-Protocol-Version` 为将来切换留口子。形状细节见 ADR-017。

**后果**：

- `nats sub` / `nats req` 可直接观察，排障成本低。
- 需要手写 `encodeEndStream`/`decodeEndStream`（约 80 行），但避免为状态定义一个 proto 并引入生成流程。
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

## ADR-009 独立模块（现为 `github.com/chenjpu/connectnats`）

> **2026-12-02 迁移**：模块路径从 `connectrpc.com/connectnats` 改为 `github.com/chenjpu/connectnats`。原路径没有 `go-import`，`https://connectrpc.com/connectnats?go-get=1` 返回 404，无法 `go get`；ADR 的「独立模块」决策不变。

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

> **状态**：容量与 `ChanSubscribe` 的规则仍然有效；「每个 RPC 一条订阅」的形态已分别被 ADR-028（客户端响应 inbox）与 ADR-029（服务端请求 inbox）取代。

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

## ADR-017 `end` 采用 connect 的 end-stream message

**背景**：原设计把状态放在 `end` 的 payload 顶层（`{code,message,details}`），trailer 放在 `Connect-Trailer-*` header。connect 已经为「流式响应的终止」定义了结构：`connectEndStreamMessage{ Error *connectWireError; Trailer http.Header }`（`connecthttp/protocol_connect.go:1322`），错误体为 `{code,message,details:[{type,value,debug}]}`。

**决策**：`end` 的 payload 直接使用该结构：`{"error": {...}, "metadata": {...}}`。删除 `Connect-Trailer-*` 与 `Connect-Code`。

**后果**：

- trailer 不再受 header 字节预算限制，也不需要单独的帧或额外的前缀命名空间。
- 状态与 trailer 在同一个原子帧里到达，因此「`Receive` 返回 `io.EOF` 时 trailer 一定可见」这条 connect 约定天然成立。
- `debug` 是 `json.RawMessage` 语义（任意 JSON 值），不是 base64；`value` 是 raw-std base64。这与 connect 完全一致，也避免了我们自造编码。
- 超限时只能整体降级（先丢 details，再去 metadata 与 message、保留原 code），因为 trailer 与状态在同一 payload 里；这是本协议唯一可能丢失 trailer 与 message 的路径，且对客户端可见。保留 code 是为了不让「错误消息太长」被误读成 `resource_exhausted`。

**已否决**：保留 `Connect-Trailer-*` header（trailer 大时会撞上 `max_payload` 或 header 预算，且需要两套解析路径）；沿用顶层 `{code,message,details}`（与 connect 的 end-stream message 形状不一致，跨语言实现要写两份）。

---

## ADR-018 Header 词表复用 connect 协议的名字

**背景**：原设计新造了 `Connect-Nats-Version`、`Connect-Encoding`，而 connect 协议已有 `Connect-Protocol-Version`、`Connect-Content-Encoding`、`Connect-Accept-Encoding`、`Connect-Timeout-Ms`（`connecthttp/protocol_connect.go:42-46`）。

**决策**：

- `Connect-Nats-Version` → `Connect-Protocol-Version`，含义是「Connect-over-NATS 协议的版本」；`ready` 必须回显，与 connect 在响应上回显的做法一致。
- `Connect-Encoding` → `Connect-Content-Encoding`，且改为**每方向协商一次**（`open` 声明请求编码，`ready` 声明响应编码），不再逐帧重复。
- 保留 `Connect-Accept-Encoding`、`Connect-Timeout-Ms` 原名原义。
- 新增 `Connect-Compressed`（bool）用于**每条消息**的压缩标志，等价于 connect envelope 的 flags 位，因为 NATS 的接收方无法从载荷长度反推是否压缩。

**后果**：

- 与 connect 的 header 词汇一一对应，跨语言实现可以直接复用文档与命名。
- 版本号存在一处语义偏移：它不是 HTTP 上那个 Connect 协议版本，而是本传输的版本。已在 protocol.md §13 明确写出，避免误解。
- 压缩从「逐帧声明算法」变成「一次协商 + 逐帧布尔位」，少了很多重复字节。

**已否决**：保留自造名字（能让文档自洽，但每个实现者都要重新学一套词汇）；完全照搬 connect 的 `Connect-Content-Encoding` 语义却继续逐帧发送（纯冗余）。

---

## ADR-019 删除 `Half-Close` 与 `Code`，`ready` 之前只发 `open`

**背景**：原设计在 `open` 上带 `Connect-Half-Close` 表示请求方向已结束，并在 `end` 上带 `Connect-Code` 做状态码镜像。

**决策**：

1. 删除 `Connect-Half-Close`：`close-send` 是唯一的请求方向结束信号。
2. 删除 `Connect-Code`：状态码只在 `end` 的 payload 里。
3. `open` 是唯一可以在 `ready` 之前发布的帧；`close-send`/`credit`/`ping` 必须排队到 `ready` 之后。

**理由**：

- `CallUnary` 与 `CallServerStream` 都是 `Send` 后立刻 `CloseSend`（`connect.go:244`、`:282`），所以 `close-send` 一定会来，`Half-Close` 提供的信息是冗余的，还会引入「header 说关了但帧又来了」的兼容分支。
- 服务端本来就知道 `Spec.StreamType`：unary/server-stream 收到 1 条即可结束请求方向，因此不需要额外的提示。
- 关键：`close-send` 若在 `ready` 之前发布，会因为服务端尚未订阅 `reqInbox` 而被静默丢弃。因此必须排队，这也顺带修正了原设计里一个真实的丢帧风险。

**后果**：

- 每次 unary 多一条极小的 `close-send` 消息（服务端忽略），换来四种流型完全一致的客户端状态机。
- `opening` 阶段取消需要一小段宽限期（protocol.md §10.5）才能把 `cancel` 送达；否则服务端只能靠 keepalive 超时释放。

**已否决**：unary 不发 `close-send`（省一条消息，但与 client-stream 的路径分叉，且在 unknown handler 场景下容易和服务端的流类型假设打架）。

---

## ADR-020 不做 goaway / 连接级 drain 广播

**背景**：gRPC 的 GOAWAY 是连接级信号，携带 `last-stream-id`，客户端据此判断哪些流未被处理并安全重试。

**决策**：v1 不引入 goaway 帧，也不发布实例级 drain 通告；优雅退出只用 `end` + `Unavailable`。

**理由**：

- NATS 没有 RPC 双方的共享连接，也没有可比较的流序，GOAWAY 的核心信息（`last-stream-id`）无法表达。
- 发布者无法撤销已发出的 `PUB`，所以「别再发了」不可强制执行，只能当建议。
- NATS 选实例由 queue group 完成，客户端收到 drain 通告也无法改变路由，反而可能在实例尚未退订时引发重试风暴。
- 语义已被覆盖：`end` 能带任意 code，「没实例」由 503 映射为 `Unavailable`，重试决策交给 `Spec.IdempotencyLevel` 与用户侧的拦截器。

**后果**：

- 服务端无法诚实地区分「未派发就已拒绝」与「handler 执行到一半失败」；若将来确实需要机器可读的重试提示，优先用 `end` 的 header（如 `Connect-Retryable`）实现，而不是新增帧——新增帧在本协议里是破坏性变更（protocol.md §13）。
- 若未来引入「客户端持有实例列表、直连 subject」模式，实例级 drain 通告才成为必需品，届时随新版本号一并引入。

**已否决**：在 v1 埋一个 goaway 帧（要升版本或放宽「未知帧 = 错误」的规则，代价远超收益）。

---

## ADR-021 允许 `ready` 之前的 `end`（提前终止），并显式识别 NATS 状态消息

**背景**：`open` 阶段有大量失败（版本不符、codec 不支持、subject 非法、并发超限、订阅失败）。这些失败都发生在服务端订阅 `reqInbox` 之前，「必须先发 `ready` 再发 `end`」不可行：`ready` 的语义是「我已经订阅好、可以收数据了」，对着一个不会派发的调用发 `ready` 是撒谎。

**决策**：

1. `end` 可以作为 `respInbox` 上的第一条帧，称为**提前终止**；客户端 MUST 接受。它仍是该 subject 上最后一条帧。
2. 提前终止的 `end` 不压缩、不经过消息 codec（固定 JSON），否则「codec 不支持」将无法表达。
3. nats-server 的 `Status: 503` 状态消息（无 `Connect-Frame`、空 payload）不是帧，接收方 MUST 先识别它并映射为 `Unavailable`。

**后果**：

- 「没有服务实例」这一最常见的部署错误有了正确的 code（`Unavailable`），而不是 `Internal`。
- 客户端 reader 的状态机必须在 `ready` 之前也接受 `end`；实现上只是一个「终止不依赖 ready」的不变式，不增加帧。
- 服务端不需要为失败路径伪造 `ready`，`ready` 的含义保持单一。

**已否决**：失败时也先发一条 `ready` 再发 `end`（会让客户端误以为可以开始发送，且 `ready` 需携带无法协商的编码）；用新帧 `error` 表达早失败（新增帧是破坏性变更，见 protocol.md §13）。

---

## ADR-022 `Transport` 不拥有连接，暂不提供 `Close`（生命周期部分已被 ADR-027 supersede）

**背景**：`connect.Transport` 只有一个方法 `NewClientStream`，没有生命周期钩子。M3 的客户端也不需要后台循环：reader 与 ctx watcher 都是每流一个，随流结束而退出。keepalive 的共享循环要到 M6 才会出现。

**决策**：

1. `NewTransport(conn *nats.Conn, options ...Option) (*Transport, error)`：`conn` 为 nil 或选项非法时返回错误，而不是 panic 或静默修正。
2. `Transport` 不实现 `Close`，也不在 `Shutdown` 语义上做任何承诺：连接由调用方持有，`Transport` 只借用。
3. M6 引入共享 keepalive 循环时，再补 `Close` 并同时定义「关闭后新调用返回什么」。

**后果**：

- 没有「Transport 已关闭」这种状态，也就没有「关闭后仍能开流」的歧义。
- 用户用同一个 `*nats.Conn` 跑多个 Transport（或多进程内嵌服务端）时，清理责任清晰：谁 `nats.Connect` 谁负责 `Close`。

**已否决**：现在提供一个空实现的 `Close`（给出「已关闭」的假承诺）；把 `conn` 的所有权交给 `Transport`（与用户自己的 `defer conn.Close()` 冲突，且一个连接可能同时被 `Mount` 使用）。

> **2026-11-30 更新**：第 2、3 条已被 **ADR-027** supersede——Q5a 把响应 inbox 的所有权收归 `Transport`，没有 `Close` 就无法释放。连接所有权结论（第 1 条与「谁 `nats.Connect` 谁 `conn.Close()`」）不变。

---

## ADR-023 订阅的 closed handler 只做信号，状态与退订交给 reader

**背景**：`ChanSubscribe` 的 channel 在 NATS 连接关闭时不会关闭，reader 会永久阻塞在一个再也不会到来的 channel 上；而 nats.go 的 `Subscription.SetClosedHandler` 恰好在连接关闭与显式退订时都会回调，且回调发生在**持有连接锁**的路径上。

**决策**：

1. closed handler 只 `close(subGone)`，不取流锁、不改终止态、不调用任何 `nats.Conn` 方法。
2. reader 收到 `subGone` 后，以 `Unavailable` 进入终止态并回收订阅与 ctx。
3. reader 的**任何**退出路径都必须 `settle()` 握手，因为 reader 停止后不会再有 `ready`。

**后果**：

- 消除了「`Send` 持流锁调用 `PublishMsg`（需连接锁）」与「连接关闭路径回调需要流锁」之间的交叉死锁。
- opening 取消宽限期的后台协程不会因为 reader 提前退出而白等满 `min(keepaliveInterval, 5s)`。
- 一条流的终止状态只在 reader 或调用方写入，closed handler 不参与状态机，并发推理只需两方。

**已否决**：在 closed handler 里直接 `abort`/`cleanup`（会在持有连接锁时回调 `Unsubscribe`/`PublishMsg`，并可能与 `Send` 的流锁交叉而死锁）；用 `StatusChanged` 监听器代替（每个流要多一个协程和一个注销动作，收益相同）。

---

## ADR-024 `window == 0` 时不发 credit

**背景**：`Connect-Window == 0` 的语义是「不限」。早期实现仍按 `max(1, window/2)` 计算阈值，于是每 `Receive` 一条就发一个独立 `credit` 帧——对端根本不会阻塞，这些帧纯属噪声。一元调用的响应消息甚至会在 `end` 之后触发一次无用 credit 发布；N=1000 的服务端流则把帧数翻倍。

**决策**：

1. `recvWindow.creditDue` 在 `limit <= 0` 时恒为 `false`。
2. 出站帧不再挂 `Connect-Consumed`（`recvWindow.outstandingCredit` 同样要求 `limit > 0`）。
3. protocol.md §8.3 与 design.md §7.4 写明该规则。

**后果**：

- 不限窗口的流只有 `msg` 帧，M4 的 N=1000 用例不会被 credit 干扰。
- 有限窗口（默认 16）行为不变：半窗口发独立 `credit`，否则挂在下一次出站帧上。
- `Connect-Consumed` 仍按累计值解析，所以未来从 0 切到有限窗口不需要改接收侧。

**已否决**：让 `window == 0` 仍逐条发 credit（无害但翻倍帧数，且让「不限」与「窗口=1」的流量特征相同，掩盖真正的流控问题）；把 `0` 改成「窗口为 0，不能发」的语义（会让「不限」失去唯一的表达方式）。

---

## ADR-025 客户端流的终止错误是 sticky，一元流重复 `Receive` 返回 `io.EOF`

**背景**：connecthttp 对两类客户端的收尾不一致，而这正是调用方可观察的语义：`connectUnaryClientStream.Receive` 第二次调用返回 `io.EOF`（它只记录「已经读过」）；`connectStreamingClientStream.Receive` 把错误存进 `rxErr`，之后每次都返回**同一个错误**。

**决策**：传输层按 `Spec.StreamType` 分别实现：

- `StreamTypeUnary`：`cardinalityDone` 之后再 `Receive` 返回 `io.EOF`；
- `StreamTypeClient`：第一次失败的 `Receive` 把错误记进 `singleErr`，之后每次 `Receive` 都返回它；干净的单条响应之后仍是 `io.EOF`。

**后果**：

- 拦截器与调用方在客户端流上可以反复 `Receive` 观察同一个错误，不必自己缓存。
- 0 条/2 条响应的 `Unimplemented` 在客户端流上同样 sticky。
- 两条路径共用一个 `receiveSingle`，差异集中在一个字段与一个分支。

**已否决**：两种流型都返回 `io.EOF`（丢失客户端流的错误，调用方只能靠 `CallInfo` 猜）；两种流型都 sticky（一元调用与 connecthttp 的行为分叉）。

---

## ADR-026 credit 从任意入站帧解析

**背景**：M5 的 10k 交错 echo 用例挂死：客户端 `Send` 停在 `cond.Wait`，服务端 `Receive` 也停在 `cond.Wait`。原因是发送侧按 protocol.md §8.3 把 `Connect-Consumed` 搭在任意出站帧上（`publishLocked` 每帧都挂），接收侧却只在 `frameCredit` 分支里读取它。窗口 16 时服务端在第 8 条消息上把 credit 挂到 `msg` 帧并 `markCredited`，之后 `creditDue` 恒为 false，客户端永远等不到独立 credit，双方在 16 条处互等。M4 的窗口用例没有暴露它：客户端流只有 `end` 一个出站帧（credit 因此走独立帧），服务端流的客户端侧没有出站数据帧。

**决策**：

1. 两侧的 `handleInbound` 在 `parseFrame` 之后立刻调用 `consumedOf` 合并（`sendWindow.recordConsumed` + 广播），再按帧类型分派。
2. `frameCredit` 分支只校验 header 是否存在；缺少时仍终止为 `Internal`。
3. `sendWindow.recordConsumed` 保持单调合并，重复、乱序、丢弃都无害。

**后果**：

- bidi 在有限窗口下不再死锁；N=10k 交错 echo 与 `WithWindow(2)` 用例通过。
- 独立 credit 只在半窗口出现，帧数不翻倍。
- 解析点只有一个，未来的字节窗口（Q2）也挂在这里。
- 代价：每个入站帧多一次 header 查找，可忽略。

**已否决**：只允许独立 credit 帧（帧数翻倍，且与 §8.3「可挂任意帧」矛盾）；在 `handleMsg`/`handleEnd` 等分支各自读取（容易漏，正是本次 bug 的形态）。

---

## ADR-027 `Transport.Close` / `Shutdown`（supersede ADR-022 第 2、3 条）

**背景**：ADR-022 把「补 `Close`」推给 M6，理由是 `Transport` 不持有任何需要释放的东西。v0.2 的 Q5a/Q5b 改变了前提：每条调用的响应 inbox 只是过渡形态，池化后它归 `Transport` 所有（评审 §2.6 已实测每调用每节点 2 条兴趣）。没有 `Close`，池订阅就没有释放点；即使池化之前，`Close`/`Shutdown` 也是关闭进程时结束在飞调用的唯一方式——否则只能等 deadline 或 keepalive 超时。

**决策**：

1. `Transport` 增加 `Close() error` 与 `Shutdown(ctx context.Context) error`；两者都**不关闭**调用方的 `*nats.Conn`。`Close` 无限等（与 `nats.Conn.Close` 一致），`Shutdown` 受 ctx 约束、完成优先于 ctx 过期（与 `Service.Shutdown` 一致）。
2. 关闭后 `NewClientStream` 立即返回 `CodeCanceled`，不取槽位、不建订阅。在飞调用同样以 `CodeCanceled` 结束：这是调用方主动停止，**不能**用 `Unavailable`，否则 connect 的重试策略会重建被刻意终止的调用。
3. 等待用 `pending + streams` 两个计数：`reserve` 先记账再订阅，`attach` 在订阅成功后把流移入 live 集合。`Close` 因此不会在「正在订阅」的调用尚未落定时就返回；`drained` 只在 `closed && pending==0 && len(streams)==0` 时关闭。
4. 订阅期间的关闭竞态由构造器收口：`attach` 发现 `closed` 时返回 false，构造器 `abort` 后返回 `CodeCanceled`；`subscribe` 在 flush 之后复查终止态，已终止则自行退订。`releaseSlot` 用 `sync.Once` 包住「移出集合 + 归还槽位」，任何路径都只释放一次。
5. `cleanup` 增加 `armed` 门：`Close` 可能在构造器注册 keepalive、启动 reader 之前就 abort 该流，此时清理只记录 `cleanupPending`，等构造器 `arm` 后执行，避免「清理完又注册/又启动」造成泄漏。`Metrics` 的 `StreamStarted` 在订阅成功后、`attach` 之前发出，`StreamEnded` 因此总能与之配对。
6. `Close`/`Shutdown` 在返回前 flush 一次（`Shutdown` 有 deadline 时用它，否则 `mountFlushTimeout`），让 cancel 帧与 UNSUB 在调用方紧接着 `conn.Close()` 时仍可见；连接已关闭则跳过。

**后果**：

- 在调用结束或 `Close` 返回时，订阅数回到基线；测试 `TestTransportCloseAbortsInflightCalls` 断言在飞时 `baseline+2`、关闭后回 `baseline`（fixture 里客户端与服务端共用一条连接，故两条 inbox）。
- `Close` 之后的调用快速失败且不产生订阅，不把「已关闭」伪装成 deadline。
- 用户仍然持有连接：一个 `*nats.Conn` 可以同时服务多个 `Transport` 与 `Mount`，各自的关闭互不影响。
- 代价：每次调用多两次短临界区（`reserve`/`attach`/`detach` 的 map 操作），基准无可测变化（`BenchmarkUnary` 202–205 µs、267 allocs，改动前 215 µs、266 allocs，处于噪声范围）。

**已否决**：让 `Transport` 关闭 `conn`（与用户 `defer conn.Close()` 及共享连接冲突）；`Close` 只置位不等待（订阅与 map 条目会泄漏，`NumSubscriptions` 可直接观测到）；用 ctx 取消代替同步 abort（无法保证 `Close` 返回时 cancel 已发出、订阅已退订）。

---

## ADR-028 客户端响应 inbox 池化（Q5a，ADR-013 的客户端半边）

**背景**：评审 §2.6 实测每次调用在每个节点留下 2.00 条兴趣（K=512 → 两节点各 +1024）；`max_subscriptions=64` 时 100 并发只有 64 次成功、36 次挂到 deadline。订阅足迹因此是并发正确性问题，而不只是性能问题。

**决策**：

1. 每个 `Transport` 在 `NewTransport` 时订阅一次 `<inboxPrefix>.<transportToken>.*.resp` 并 flush；每个 RPC 的响应 inbox 是该通配下的一个 `streamToken`。订阅足迹与并发无关（每 `Transport` 恒为 1）。
2. 通配必须以 `.resp` 结尾，不能用 `>`：NATS 会把消息投递给发布者自己的匹配订阅，`>` 会让发往 `.req` 的 `cancel`/`credit` 回流。
3. demux 只按 subject 的 `streamToken` 查 `sync.Map` 路由；`Connect-Stream` 是诊断字段，不参与寻址。
4. 每流队列容量 `window + controlSlack`；`WithWindow(0)` 时为 `readBuffer + controlSlack`（`controlSlack` 为控制帧预留，否则 `ready` + 首条数据就能把 `readBuffer=1` 的流打满）。队列满时 demux 非阻塞关闭该流的 `overflow`，reader 以 `CodeDataLoss` 结束这条流；不阻塞 demux，也不影响其他流。Q5b 未拆独立控制通道：同一公式在服务端复用，溢出只可能由数据洪峰造成。
5. 启动期 fail-fast：flush 后比较 `conn.LastError()` 的前后值（`nats.go` 的异步 `-ERR` 是连接级的），被拒的池订阅映射为 `PermissionDenied` / `ResourceExhausted`。
6. 池订阅的 closed handler 只关闭 `poolGone`；demux 醒来后把全部在飞流以 `Unavailable` 结束。`nats.go` 重连会自动恢复同一订阅，transport 不重建池。
7. `Close`/`Shutdown` 释放池订阅（ADR-027），订阅数回到基线。

**后果**：

- 客户端连接上的订阅数：`32` 路并发一元调用前后都恒为 1（`TestTransportPoolsResponseInbox`）；`512` 路在飞双向流下仍为 1（`TestTransportPoolFootprintAtHighConcurrency`），即评审 §2.6 测得的「每调用每节点 +2 条兴趣」在客户端侧降为 0。
- 与 Q5b 合并后，`max_subscriptions=8` 的共享连接上，6 路在飞 bidi 调用只需 3 条（客户端池 1 + endpoint 1 + 服务端池 1），池化前需要 12 条（`TestTransportPoolFitsSubscriptionLimit`）。
- 慢流隔离：一条 100 帧的洪峰流以 `DataLoss` 结束，同一 pool 上的下一次调用正常完成（`TestTransportPoolOverflowIsIsolated`）。
- 连接关闭：全部在飞流立即以 `Unavailable` 结束，不等 keepalive（`TestTransportPoolClosureEndsCalls`）。
- 与评审 R11 的差异：控制帧与数据帧仍共用一条队列，但容量里为控制帧预留了 `controlSlack`；溢出不会静默丢帧——整条流以 `DataLoss` 结束。

**落地后本机复测**（2026-11-30，Windows loopback / i7-13700F，`-benchtime=3000x -count=5` 取最小）：`BenchmarkUnary` 189µs → 157µs（alloc 256 → 224），`BenchmarkUnaryParallel` 74µs/op → 61µs/op（alloc 241 → 209），`BenchmarkBidiPingPong` 131µs；与评审 §5 的预测（170µs / 66µs）同向且略好。复测命令：

```sh
go test -run '^$' -bench 'Benchmark(Unary|UnaryParallel|BidiPingPong)$' -benchtime=3000x -count=5 .
```

**已否决**：每流一条订阅（现状，订阅足迹随并发增长）；`>` 通配（自反馈）；无界队列（慢流会耗尽内存）；队列满时静默丢弃数据帧并继续（调用方会看到零散缺失，违反 connect 的完整性假设）；用 `Connect-Stream` 路由（可伪造）。

---

## ADR-029 服务端请求 inbox 池化（Q5b，硬切协议 v2）

> **版本号注（2026-12-05）**：「升到 v2」是原型期编号。1.0 已由「Q4 补充」收口为唯一 v1，池化机制（服务端生成 `reqInbox`、实例级池、每流有界队列）不变；此处只保留历史表述。

**背景**：ADR-028 只消掉了客户端一半的订阅足迹。服务端仍为每个 RPC `ChanSubscribe(reqInbox)`，评审 §2.6 的 `max_subscriptions=64` 悬崖仍会出现在服务端连接上（100 并发只有 64 次成功，其余静默挂到 deadline）。请求 inbox 由客户端在 `open` 中指定，服务端无法在保持 v1 语义的同时复用一条订阅。

**决策**：

1. `Connect-Protocol-Version` 升到 `2`，**硬切**：不做能力协商，不保留 per-call 订阅兼容路径。v2 服务端对 v1 `open` 回 `Unimplemented`；v1 客户端与 v2 服务端完全不互通。
2. 每个 `Service` 在 `Mount` 时订阅一次 `<inboxPrefix>.<instanceToken>.*.req` 并 flush。`instanceToken` 由服务端生成，每个 `Service` 一个。
3. 每个 RPC 由服务端生成 `routeToken`，`reqInbox = <inboxPrefix>.<instanceToken>.<routeToken>.req`，在 `ready` 的 `Connect-Request-Subject` 中返回。客户端只在 `ready` 之后向它发布 `msg`/`close-send`/`cancel`/`credit`/`ping`。
4. `open` 的 `Connect-Request-Subject` 被完全忽略：缺失、越界或含通配符都不影响校验与路由。这消除了 v1 的「客户端指定订阅目标」注入面。
5. demux 只按 `routeToken` 查 `sync.Map`；`Connect-Stream` 仍是诊断字段，不参与寻址。
6. 每流队列与客户端同一公式：`window + controlSlack`，`WithWindow(0)` 时 `readBuffer + controlSlack`。队列满时 demux 非阻塞关闭该流的 `overflow`，reader 以 `CodeDataLoss` 结束该流并取消 handler ctx；其他流不受影响。
7. 池订阅同样在启动期 fail-fast：flush 后比较前后 `LastError()`，ACL 拒绝映射为 `PermissionDenied`，`max_subscriptions` 映射为 `ResourceExhausted`，`Mount` 直接失败。
8. 池订阅消失（连接关闭、`Shutdown`、NATS 关闭订阅）时，demux 把所有在飞调用以 `Unavailable` 结束，并拒绝新调用；`sub.Dropped()` 出现**新增**丢帧时无法归因到单个流，只把当时在飞的调用以 `DataLoss` 结束，**不关闭池**，后续调用继续被服务。`Dropped()` 是累计值，只有比上次观测值增大才算新事件。
9. `Shutdown` 与 procedure 订阅一起释放池订阅；之后到达的 `open` 得到 503/`Unavailable`。

**后果**：

- 服务端连接订阅数 = 每个服务一条 endpoint + 实例一条池，与并发无关。`512` 路在飞 bidi 下仍为 2（`TestServicePoolFootprintAtHighConcurrency`），32 路一元调用前后不变（`TestServicePoolsRequestInbox`）。
- `max_subscriptions=64` 的共享连接上 200 个并发一元调用全部成功，订阅数恒为 3（`TestServicePoolSurvivesLowSubscriptionLimit`）；池化前第 65 个起会挂到 deadline。跨节点同样成立：nightly 的 64 上限集群上，`TestClusterPoolLowSubscriptionLimit` 以 200 个并发调用验证客户端与服务端订阅数不变。
- 池关闭后，在飞调用立即 `Unavailable`，新调用不再静默等待（`TestServicePoolClosureEndsCalls`）。
- 池瞬时丢帧只终止当时在飞的调用，后续调用仍成功（`TestServicePoolDropKeepsAcceptingCalls`、`TestNextPoolDrop`）；它与池消失后的 `Unavailable` 严格区分，不会让实例永久退出服务。
- 每个调用少一次 SUB + flush；`ready` 不再等待订阅往返。
- 破坏性：v0.1 客户端无法与 v0.2 服务端通信，反之亦然。回滚必须同时回滚两端，或部署两套 subject 前缀。

**已否决**：

- 保留 per-call 订阅（订阅足迹随并发线性增长，`max_subscriptions` 触顶即静默挂起；ADR-028 已证明这是正确性问题）。
- 继续由客户端选择 `reqInbox`（服务端无法认证该 subject 的归属，也无法用一条订阅安全复用）。
- 用 `Connect-Stream` 作为路由 token（客户端可伪造，能把帧注入别人的流）。
- 双版本并行或能力协商（需要服务端同时维护两套订阅与校验，收益只是延长一个版本的迁移窗口）。
- 池丢失后自动重建订阅（`nats.go` 会恢复原订阅；显式重建需要重新分配所有 `routeToken`，等于把在飞调用全部作废，与 `Unavailable` 结果相同却没有确定性）。

---

## ADR-030 bidi 退出 experimental（supersede ADR-007）

**背景**：ADR-007 在 v0.1 把 bidi 标记为 experimental，为后续调整窗口与 credit 策略留出空间。v0.2 已把四种流型统一到同一套会话、credit、取消、终止与保活机制，bidi 不再依赖独有的未定行为。

**决策**：解除 bidi 的 experimental 标记。README、包文档、`design.md`、示例注释与 `CHANGELOG.md` 的当前版本说明不再把 bidi 描述为 experimental。ADR-007 的其余结论（v1 提供 bidi、协议零新增帧）保持不变。

**证据**：

- `bidi_test.go` 的 9 个用例覆盖 cum-sum、双向首包顺序、空流、`CloseSend` 后继续收、`CloseSend` 后再发、只终结一次与发送停滞超时。
- bidi 在 21 个测试文件中被复用：`conformance_test.go`、`flow_test.go`（窗口/credit）、`state_matrix_test.go`、`stream_budget_test.go`、`keepalive_integration_test.go`、`pool_test.go`/`server_pool_test.go`、`reconnect_test.go`、`fault_test.go` 与 `soak_test.go`。
- 上游 `connectrpc.com/connect/v2 v2.0.0` 没有 experimental 标记或开关，移除标记不改变与 connect 的契约。

**后果**：

- 无 API、无线协议、无默认值变化；只是文档与包注释的状态声明。
- 不构成 1.0 兼容承诺：`v1.0.0` 前仍不承诺跨版本兼容（`protocol.md` §13）。

**已否决**：继续标记 experimental 等 `v1.0.0`（把一个已完整实现、已被上述用例覆盖的流型长期描述为未定行为，只会误导使用方）。

---

## ADR-031 重复的活跃 streamID 被拒绝（契约收紧）

**背景**：服务端一元把**客户端自选**的 streamID 作为 `cancelRoutes` 的键（`unary_server.go:48-75`、`:485`），`Store` 前不查重。两条活跃调用撞键时，后写覆盖先写；先结束的一条在 `unregisterUnary` 里按同一个键删除（`:492`），把后写者的条目一起删掉。结果是取消路由串线或丢失。条目数不变，所以它不造成内存增长，但会让「取消能否到达」变得不可预测。

`protocol.md` §13.3 只声明「streamID 不是凭证，同账号可伪造取消」，讲的是**伪造**；撞键属于服务端注册表的一致性，此前没有覆盖。帧式路径不受影响：`poolRoutes` 的键是服务端生成的 nuid（`server_dispatch.go:115`）。

**决策**：`registerUnary` 改用 `LoadOrStore`，命中已存在的键时返回 false，`dispatchUnary` 以 `InvalidArgument` 拒绝该请求；`protocol.md` §13.3 补一句「同一 streamID 的并发一元调用，后者被拒绝」。不改帧式路径，不改 `_cancel` 的扇出语义。

**证据**：`TestUnaryStreamIDCollisionIsRejected`（`unary_collision_test.go`）固定两条连接同 ID 的行为：第二条 `InvalidArgument`、第一条取消仍可达、`cancelRoutes` 仍为 1 条；`trustlab` 变异「去掉 `LoadOrStore`」被杀死。证据 C11。计划见 `pool-registry-audit.md` §5-F。

**后果**：正常客户端用 nuid，不受影响；同一 ID 的并发调用从「静默串线」变成「显式失败」。这是 1.0 冻结前可做的契约收紧；1.0 之后同性质改动只能进 v2.x。

**已否决**：保持覆盖并只写文档（把不可探测的串线留给使用方，且与「先占名额、再建条目」的顺序无关）。

---

## ADR-032 handler 不返回只做可观测边界，不做强制回收

**背景**：四条注册表的释放最终都收敛到「调用 goroutine / handler 返回」（`server_stream.go:227`、`:818`；`unary_server.go:466-473`；`client_stream.go:1146-1165`）。cancel、deadline、keepalive 过期、连接关闭、`Service.Shutdown` 都只取消上下文，不删条目。因此忽略 ctx 的 handler 会永久占用 1 个并发名额 + 1 条 `poolRoutes`/`cancelRoutes`；累积到 `maxConcurrent` 即服务不可用。`Shutdown(ctx)` 到点返回后，条目仍在，且当前没有任何输出说明这一点。

**决策**：不改释放时机。`Shutdown` 超时路径记录残留条目数（`len(streams)`、`unaryLive`、`cancelRoutes` 计数的量级），`stream-lifecycle.md` §4 与 `production-deployment.md` 列明该边界；用例用「忽略 ctx 且阻塞」的 handler 断言 `Shutdown` 返回 ctx 错误时残留为 1，放开 handler 后归零。指标仍在 handler 返回时发 `StreamEnded`，不为僵尸发明新事件。

**证据**：`server.go` 的 `logShutdownResidue` 在超时分支返回前记录 `streams`、`unary_calls`、`cancel_routes`；`TestShutdownTimeoutLogsResidualCalls` 让一元与帧式 handler 忽略 ctx，断言 `DeadlineExceeded`、三个计数为 1、释放后归零；变异「删掉记录调用」被杀死。证据 C9。计划 `pool-registry-audit.md` §5-D。

**后果**：边界从隐含变显式；部署方需要按 `maxConcurrent` 规划 handler 对 ctx 的遵从性。协议与默认值不变。

**已否决**：终止即删路由（handler 之后的 `Send` 会打向不存在的路由，取消可达性与句柄生命周期脱节）；看门狗强删（Go 无法终止 goroutine，强删只掩盖占用）。

---

## ADR-033 `Transport` 的 procedure 缓存上限 4096

**背景**：`transport.go:341-353` 按 procedure 缓存 open subject，只写不删、无上限。V2-P16-V 的前提是「生成客户端的方法集固定」，正常 SDK 用法确实是一个常量集合；但库被当网关用、把外部路径直接当 procedure 名时，这张表会随不同字符串线性增长，且生命周期等于 `Transport`。

**决策**：缓存条目达到 4096 后不再写入，已有条目继续命中；不做淘汰（避免热路径加锁或近似 LRU）。超过上限后每次多一次字符串拼接，不改变行为。

**证据**：`transport.go` 的 `subjectFor` 在 `subjectCount` 达到 `maxSubjectCache` 后不再写入，靠 `LoadOrStore` 保证计数不重复；`TestProcedureCacheIsBounded` 用 10⁴ 个不同 procedure 断言条目 ≤ 4096、超限后 subject 仍正确、满缓存下真实一元调用仍成功；变异「删掉 cap 判断」被杀死。证据 C13。计划 `pool-registry-audit.md` §5-G。

**后果**：正常使用零影响；网关型用法从无界增长变为常驻 ≤ 4096。无协议、无 API 变化。

**已否决**：只写文档约束（库无法替使用方保证）；继续无上限（与「缓存有界」的既有说法自相矛盾）。

---

## ADR-034 keepalive 校验收紧为 `timeout ≥ 2×interval`

**背景**：默认 30 s / 90 s 的余量是 3 倍，足够覆盖一次 ping 丢失加调度抖动。但校验只要求 `timeout > interval`（`connectnats.go:173-175`），`WithKeepalive(30*time.Second, 31*time.Second)` 也能通过：一条健康流只要有一次 ping 因调度延迟跨过 1 s 边界，就会被 `keepalive.go:266-268` 判死。默认值合理不代表合法配置都合理，而这类配置的失败是**误伤**，不是检测到真故障。

**决策**：把校验收紧为 `timeout ≥ 2×interval`；默认值（30/90）不变；`WithKeepalive(0, 0)` 仍然合法。错误信息写清「timeout must be at least twice the interval」。用例：30/31 拒绝、30/60 通过、0/0 通过；现有测试使用的 50/250、50/500 不受影响。

**证据**：`connectnats.go` 的 `validate` 现在要求 `timeout ≥ 2×interval`；`keepalive.go` 的 `step` 仍按 `seen + timeout` 判死。用例：`TestKeepaliveValidatesOptions`（30/31 拒绝、30/60 与 0/0 通过）、`TestKeepaliveIdleStreamSurvivesManyIntervals`（空闲 20 个 interval 存活）、`TestKeepaliveOneSidedDisableKillsTheEnabledSide`（单侧关闭时开启侧按 timeout 判死）；`trustlab` 变异「去掉过期判断」与「放回 `timeout > interval`」均被杀死。证据 C10。计划 `pool-registry-audit.md` §4.6 与 §5-E。

**后果**：拒绝一类病态配置，不改变默认可观测行为；属于 1.0 冻结前可做的校验收紧，1.0 之后同性质改动只能进 v2.x。**仍然无法**在运行期检测单侧关闭 keepalive（协议没有保活能力位），那部分只能靠部署文档。

**已否决**：只写文档（文档拦不住 30/31 通过校验）；要求 `≥ 3×`（会拒绝 20/40 这类「一次丢失 + 抖动」够用的配置，2× 已经覆盖该场景）；在过期判断里加宽限（把确定性交给 timeout，而不是再叠一层状态）。

---

## ADR-035 一元 deadline 严格模式为 opt-in

**背景**：一元是单消息形态，没有可往返的帧；响应丢失时客户端只能等 ctx 或连接关闭，`TestUnaryWithoutDeadlineBlocks` 已把「无 deadline 永久阻塞」钉为已知行为。生产规则一直是「一元调用必须带 deadline」，但库既不检查也不提醒，违反者只能在事故里发现。

**决策**：新增 `WithUnaryDeadlineRequired()`，默认关闭。开启后，客户端在一元入口检查 `ctx.Deadline()`；缺失即返回 `InvalidArgument`，消息指出该 Transport 要求 deadline。检查发生在占名额与发布之前，不产生注册表条目。流式调用不受影响；协议不变，服务端不强制（无 header 的旧客户端与「忘了设置」无法区分，服务端拒绝会破坏混跑）。

**证据**（实现前为走读结论）：`unary_client.go:268-273` 只在 ctx 有 deadline 时写超时 header；`unary_server.go:166-169` 才据此建立 handler ctx；`uncertainty_test.go:158` 固定无 deadline 的挂起行为。**实现（2026-12-04）**：`connectnats.go` 新增 `unaryDeadlineRequired` 配置字段与 `WithUnaryDeadlineRequired()`，`newUnaryCall` 在 `subjectFor` 与 `reserve` 之前检查 `ctx.Deadline()`；`unary_deadline_test.go` 覆盖拒绝、带 deadline 仍成功、默认关闭三条路径；变异「关掉选项判断」被杀死。证据 C15。计划见 `pool-registry-audit.md` §4.7 与任务 K。

**后果**：默认行为零变化；调用方可以在测试/CI 打开它，把「忘记 deadline」变成启动期或首次调用的显式错误。仍然无法阻止服务端 handler 自己忽略 ctx；那是 ADR-032 的边界。API 名在 1.0 前可改，1.0 后同性质扩展只能进 v2.x。

**已否决**：默认开启（破坏现有调用方，且与 connect-http「协议支持但不强制」的生态不一致）；服务端按 header 缺失拒绝（混跑时无法区分旧客户端）；给一元加 keepalive（改协议语义，留到 v2；见 `pool-registry-audit.md` §4.7 路 B）。

---

## ADR-036 所有路由标识改用 `crypto/rand.Text()`

**背景**：外部评审 S1 指出，`routeToken`、`instanceToken`、客户端 `streamID`、客户端池前缀与 micro 实例 id 全部来自同一个 `nuid` 生成器（`server_dispatch.go:115`、`server.go:175`、`client_stream.go:177`、`unary_client.go:113`、`transport.go:148`）。NUID 的形状是「每进程一个随机前缀 + 固定步长递增的序列」：同一进程的所有 ID 共享前缀，序列步长来自 `math/rand`，合法调用者只要打开两条自己的流就能从 `ready` 里取到样本，还原步长并推算别人下一个 token。`decisions.md` 原文（「随机前缀约 96 位，暴破不可行」）只对外部旁观者成立，对同为合法调用者的攻击者不成立；前缀在它自己的 `ready` 里已经给出。此外 micro 回复里的 `id` 与路由实例 token 同源，等于白送一个序列样本。

**决策**：新增 `randomToken()`（`token.go`），实现为 `crypto/rand.Text()`：128 位 CSPRNG，编码成 26 个 base32 字符，全部是合法 subject token 字符。五个路由来源全部改用它；micro 的 `id` 单独生成（`Service.microID`），与路由用的 `instanceID` 不同源。CSPRNG 失败直接 panic——没有不可预测标识，inbox 隔离就不成立，静默降级会重新打开这个洞。

**证据**：`TestTokenShape`（长度与字符集）、`TestTokenNoCollision`（4096 次抽样无重复）、`TestTokensNotPredictableFromSamples`（端到端取客户端流 token、服务端 route token、多个池前缀、实例 token 与 discovery id，断言任意两个不共享 12 字符前缀——这正是「共享前缀 + 递增序列」的签名，改回 `nuid.Next()` 即失败）、`TestMicroIDIsNotARoutingToken`（discovery id 不出现在池前缀里）。trustlab gate `token-random` 锚定源码路径，claim C18。

**后果**：协议 v1 不变，只是把「22 字符以上不可预测随机串」落成具体实现（26 字符）；inbox 语法、ACL 规则、订阅数都不变。代价是每次建流多一次 `crypto/rand` 读取（本机纳秒级，未单独计入基准）。1.0 之后任何「让 token 可复现」的优化都算破坏安全前提，不能进。

**已否决**：只换服务端 `routeToken`（客户端 `streamID` 仍可预测，一元取消键仍能被推算）；保留 nuid 但加进程级随机盐（仍是递增序列，观察到两条样本即可还原）；把 CSPRNG 失败降级为 `time.Now` 派生值（可预测，且失败时恰恰最不该降级）。

---

## ADR-037 credit 只在发布成功后记账，ping 在有限窗口下无条件重述累计值

**背景**：外部评审 C2（R-P0-05）指出两处缺陷。其一，`publishLocked` 与独立 `credit` 帧都在 `PublishMsg` 之前调用 `markCredited`：发布失败时该值已被记为「已告知」，对端再也收不到（`client_stream.go:678-686`、`server_stream.go:738-745`，两侧对称）。其二，`ping` 走 `publishRawLocked`，不经过 piggyback，因此一条 `credit` 帧失败后，若对端不再发数据，发送方会永久停在窗口边界，直到 keepalive 判死。

**决策**：
1. 记账后置。`markCredited` 一律在发布成功之后调用；发布失败保持 outstanding。未 ready 时 `credit` 帧入 `outbox`，由 `flushOutboxLocked` 走 `publishLocked`，同样成功后才记账（`publishLocked` 携带的累计值不小于队列里的值，幂等合并）。
2. `window > 0` 时 `ping` 无条件写 `Connect-Consumed = recv.dequeued`。接收方按 `max` 合并，重复无副作用；这样「credit 帧已本地发出但网络上丢失 + 请求方向空闲」也能在下一个 keepalive 周期补上。`window == 0` 时不写该 header，报文与原来一致。
3. 失败不做忙等重试，只保留 outstanding，等下一个出站帧或下一个 `ping` 补带。

**证据**：`TestCreditDueStaysOutstandingUntilMarked`（读值不消费，`markCredited` 后才不再 due）、`TestFailedPublishKeepsCreditOutstanding`（`MaxPayload` 调小，让携带 credit 的帧发布失败，断言 `lastCredited` 未推进且 `outstandingCredit` 仍为 true；把记账放回发布之前即失败）、`TestPingCarriesConsumedWhenWindowLimited` 与 `TestServerPingCarriesConsumedWhenWindowLimited`（窗口 2 使 credit 阈值 1，值已经独立告知过，ping 仍必须自己携带累计值；把 header 写成 0 即失败；`window == 0` 时不带 header）。trustlab gate `credit-no-loss`，claim C19。

**做不到的部分**：没有可靠的线上丢帧注入点——`*nats.Conn` 是具体类型，没有 publish 拦截钩子；在 NATS 前面挂 TCP 代理解析 HPUB 与 header 属于测试基建，脆弱且不在 1.0 收益内。因此测试只断言「失败不记账 + 下一帧/下一个 ping 补带同一个累计值」这一可观察行为；真实的网络丢帧恢复由「ping 无条件携带」的报文形状保证。claim C19 里写明没有真实丢帧注入。

**后果**：有限窗口下每条 `ping` 多一个 header（几十字节），换来一条不依赖业务流量的补偿路径；协议 §9 的「可携带」收紧为 MUST。`window == 0` 的报文不变。代价是 `markCredited` 从「计算 credit 时」挪到「发布成功后」，两条路径（独立帧、piggyback）都要各自记账，漏一处就会重复发送同一累计值——重复是安全的，漏记才是 bug，因此测试全部围绕「失败后仍 outstanding」写。

**已否决**：失败后原地重试发布（忙转，且发布失败通常意味着连接已断）；为丢帧补偿增加专用定时器（等于第二条 keepalive，更难判定对端是否还活着）；让 `ping` 只在 outstanding 时携带（无法覆盖「帧已发布、网络上丢失」的情况，而那正是本 ADR 要补的洞）。

---

## ADR-038 边界与防御：回调 panic 隔离在 hook 处，ready 用本地前缀校验，入站数值取实现上限

**背景**：外部评审 S4–S7、P10 与自查 R-P1-12 指出六类边界问题。① 客户端只按形状校验 `ready.reqInbox`，不知道也不检查它是否落在自己的 inbox 前缀内，伪造的 `ready` 可把用户消息导向 `$SYS.>` 等前缀外 subject。② `Connect-Window` 直接转 `int`、`Connect-Timeout-Ms` 直接乘 `time.Millisecond`，超界会截断/溢出。③ 一元成功路径只解析 `respInbox` 的 streamID，不跑完整 `validateInbox`，与错误路径不对称。④ 用户 Metrics 回调在 NATS 回调 goroutine 或库自有 goroutine 上执行，没有 `recover`，一个 panic 要么终止进程，要么让调用悬停。⑤ 一元 `Receive` 解码后仍持有 `c.request`，大请求体随调用存活到结束。⑥ `end` 已发布后仍可能有已入队帧到达，推进一个不会再被读取的调用的窗口与 pending；`headers`/`end` 发布失败被静默丢弃。另外 micro 发现回复从未校验 `msg.Reply`，一条 PING 即可让服务端把 JSON 发布进 `$SYS`。

**决策**：

1. **ready 用本地前缀校验**：客户端调用 `validateInbox(opts.inboxPrefix, ready.reqInbox, clientToServer)`，要求落在自己配置的前缀下且形如 `<inboxPrefix>.<pool>.<stream>.req`；删除只查形状的 `validateRequestSubject`。代价是两端必须配置相同的 `inboxPrefix`（默认 `_INBOX`；服务端本来就要求如此，见 `production-deployment.md §4`）。这与 `respInbox` 的前缀校验对称。
2. **入站数值上限**：`Connect-Window` 限幅 `math.MaxInt32`，`Connect-Timeout-Ms` 限幅 `math.MaxInt64 / 1ms`（约 292 年）。`open`/一元请求超界返回 `InvalidArgument`，`ready` 返回 `Internal`，错误回显上限；客户端生成 `Connect-Timeout-Ms` 时同样 clamp，避免本地 deadline 溢出。上限是**实现安全界**，不改变协议允许的范围。
3. **一元成功路径对称校验**：`newServerUnaryCall` 在派发 handler 前跑 `validateInbox(..., serverToClient)`，异常 `Reply` 与流式 `open` 一样被丢弃并记协议日志，不进入 handler。
4. **panic 隔离在用户回调边界**：四个 Metrics helper（`streamStarted`/`streamReady`/`streamEnded`/`creditBlocked`）用 `defer recoverCallback(...)`，记录 `callback`、`panic`（值）与 `stack`，并累加内部 `callbackPanics`；调用继续。不在 NATS 入口或整段 goroutine 上 `recover`：入口级会把库自身的 bug 也吞掉并可能留下半注册状态，goroutine 级会让调用永远不结束。**特例**是客户端构造器的 `streamStartedFromConstructor`：调用方还没拿到可用的 call，清理半成品后 panic 必须回到调用方（既有 `metrics_panic_test.go` 契约）。客户端业务方法调用用户 codec/compressor 的边界另有 `recoverClientPanic`：先把调用置为 `Internal` 终态并 `cleanup`，再原样重抛 panic；它不吞掉用户 bug，也不计入 `ProtocolErrors` 或写日志（`docs/stream-lifecycle.md` §4）。
5. **一元 `Receive` 置空 `c.request`**：取走请求后立即置 nil，减少大消息的存活期；`received` 仍用于二读保护。
6. **迟到帧与终结帧失败**：`handleInbound` 入口在 `endSent || terminating != nil` 时丢弃并计数 `lateFrames`，不触碰接收窗口/pending；`finalize`/`abortWith`/`timeout` 的 `flushHeadersLocked`/`publishEndLocked` 失败记 WARN（`connectnats: failed to publish a control frame`）并计数 `publishFailures`。计数不对外暴露，1.0 只冻结日志字段。
7. **micro 回复结构过滤**：`validMicroReply` 要求至少两 token、无空白/通配符、拒绝 `$` 根命名空间（`$SYS`/`$JS` 等），同时接受监控的 `_INBOX.<nuid>`。这是结构边界，不是鉴权；写权限仍由 NATS ACL 决定。

**证据**：`TestClientRejectsReadyOutsideInboxPrefix`、`TestValidateReadyRejectsBadRequestSubject`（含前缀外、`$SYS`、斜杠）、`TestValidateReadyRejectsWindowAboveLimit`、`TestValidateOpenFailures`（超窗口/超时负向用例）、`TestUnaryTimeoutAboveLimitIsRejected`、`TestUnaryRejectsWildcardReplyInbox`、`TestCallbackPanicIsContained`、`TestCallbackPanicInStreamEndedIsContained`、`TestMetricsPanicDuringConstructionReleasesTheSlot`、`TestUnaryReceiveClearsRequestPayload`、`TestLateFrameAfterEndIsDropped`、`TestEndPublishFailureIsLoggedAndCounted`、`TestMicroReplyInSystemNamespaceIsDropped`；`FuzzProtocolValidation` 覆盖 `validateInbox`/`validateMicroReply`/`streamIDFromResponseInbox`/`decodeMetadata`/`validateOpen`/`validateReady`。trustlab gate `input-bounds`，claim C20；`TestValidateOpenFailures` 由既有 `protocol` gate 一并覆盖。

**做不到的部分**：入站上限只证明「拒绝超界值」，不证明对端不会构造其它语义攻击；micro 过滤无法替代 ACL；回调 panic 隔离只覆盖 Metrics hook，handler 的 panic 仍由 connect 核心处理（本库不接管）。真实跨机器分区与恶意 NATS 服务器不在本轮验证范围（P16-H）。

**后果**：客户端与服务端必须使用同一 `inboxPrefix`，否则可能在握手期以 `Internal` 失败；自研对端发送超出上限的窗口/超时会收到明确错误；回调 panic 不再终止服务端进程，但会留下 ERROR 日志与内部计数；README、`protocol.md §4.2/§12.4`、`production-deployment.md §1/§4` 同步写明这些边界。

**已否决**：在每个 NATS 回调入口统一 `recover`（吞掉库 bug、半注册风险）；在整段调用 goroutine 上 `recover`（调用悬停）；让 micro 回复只做「非空」检查（无法阻止写入 `$SYS`）；把 `Connect-Window` 上限做成可配置项（1.0 没有运维需求，增加 API 面）；对迟到帧数/发布失败数公开 API（先以日志为接口，避免过早冻结）。

---

## ADR-039 客户端/服务端流式控制流只共享机械部分，状态机保持对偶

**背景**：外部评审 C8 指出 `sendLocked`、`waitCreditLocked`、`stallErrorLocked`、`receiveOne`、`publishLocked` 在两端几乎逐行相同，建议抽一个 `flowEndpoint` 共享结构。本轮先量后改：`dupl`（默认 150 tokens）对这两个文件 0 命中；阈值降到 40 tokens 只有 2 块、共 23 行；按同名函数对齐是 27 对、906 行，归一化接收者类型后加权约 552 行当量（约两文件 1834 代码行的 30%），而相似度 ≥86% 的「近逐字」只有 120 行（6.5%）。重复的主体不是复制粘贴，而是「同一套协议步骤 + 两套方向状态」。

**决策**：

1. 只抽三处纯机械重复：
   - `awaitCredit(mu, cond, stall, timeout, peer)`（`stall.go`）：合并两端 `waitCreditLocked` + `stallErrorLocked`，错误文案由 `peer` 参数区分（`server`/`client`），输出逐字不变。
   - `recvWindow.stampOutstandingCredit(frame)`（`flow.go`）：把「按 `outstandingCredit` 决定是否写 `Connect-Consumed`」从两端 `publishLocked` 提出；记账仍只在发布成功后提交（ADR-037 的语义不变）。
   - `frameQueue`（`frame_queue.go`）：`frames`/`overflow`/`overflowOnce`/`dropped` 与逐字相同的 `deliver`。两侧只留一行转发，队列满即 `DataLoss`、overflow 只关一次这些规则只有一份实现。
2. **不合并** `sendLocked`、`receiveOne`、`handleInbound`、`publishRawLocked` 与构造函数：差异是两个方向的真实状态（`opened/ready/peerEnded` vs `endSent/terminating/headersFlushed`、可映射的 NATS 错误集合不同）。合并只能靠 `isServer` 分支或接口回调，会把对偶路径变成带隐藏模式的分支，并让 P18 变异失去「改一处只影响一侧」的定位能力。
3. **不引入** `flowEndpoint` 大结构体：它会把 pending 队列、窗口、stall、credit 发布和锁语义揉进一个对象，而两端对「谁持锁、何时放锁调回调」的约束不同（客户端 `creditBlocked` 放锁后回调；服务端还有 `terminating` 抢占）。1.0 前不做这类所有权重构。

**证据**：改动后 `gofmt`、`go vet`、`golangci-lint`（0 issue）、`go test -race ./...` 全绿，测试断言与错误文案未改；`dupl` 60 tokens 对两端已 0 命中，40 tokens 只剩 `mergeConsumed`（7+7 行纯函数）；近逐字行 120 → 42（约 2.4%），同名对 27 → 25、加权当量 552 → 474、两文件代码行 1834 → 1747。`frame_queue.go` 没有新增专用测试：它的行为由既有队列溢出用例经 `queue.frames` / `queue.overflow` 覆盖；trustlab 变异 `credit-rollback` 的 `find` 文本随 `publishLocked` 同步更新，并由本轮默认证据复验。

**做不到的部分**：这是结构度量，不是性能改进——没有基准，也不声称分配或延迟有变化；`dupl` 只能发现逐字重复，量不出「语义对偶」，30% 是人工对齐的估计；`frameQueue` 的并发正确性仍靠 `-race` 与既有用例，没有形式化证明。

**后果**：`stall.go`、`flow.go`、`frame_queue.go` 成为两端共享点，改它们的语义会同时影响客户端与服务端——这是刻意的，因为它们本来就是同一条协议规则；协议状态机仍分散在两个文件里，读一侧不必先跳到抽象层。后续若继续收敛，只考虑 `metricsEndInfo` 这类纯组装重复，不再碰发送/接收主循环。

**已否决**：用 `isServer` 布尔参数合并 `sendLocked`；把 `pending` 队列也搬进 `frameQueue`（它同时承载窗口与字节预算语义，搬走会让 `receiveOne` 更难读）；给 `publishLocked` 加 `func() error` 回调参数（每帧一次闭包分配，热路径不值得）；在 1.0 前拆分 `sendMu`/`mu`（属评审 C6，需要独立基准与故障注入）。

---

## ADR-040 延迟的 ping 不记已发，空闲进展只认前进，一元也受调用上限

**背景**：第二轮外部评审 N1–N3 指出三个存活判定问题。① `sendKeepalivePing` 的 `TryLock` 失败后直接 `markSent()` 并返回，注释的理由是「持锁的是发送方，发送本身刷新时钟」。但 `s.mu` 同时被 `handleInbound`/`receiveOne` 持有，一条以接收为主、几乎不发送的流可能连续拿不到锁；每次失败都记成已发送，3 次就会让对端满 90s 收不到本侧任何帧而判死。② `handleInbound` 的 `frameCredit` 分支无条件 `progress.markSeen()`，重复发送同一个累计 `Connect-Consumed` 就能无限续命 `WithStreamIdleTimeout`。③ `WithMaxCallDuration` 只用于帧式调用，一元请求不带 `Connect-Timeout-Ms` 时没有 deadline，慢 handler 可一直占名额。另外 `keepaliveIdleExpired` 用 `_ = s.publishEndLocked(...)` 丢掉失败，与 ADR-038 第 6 条不一致；`isClosed()` 每条消息取一次 `service.mu`。

**决策**：

1. **延迟的 ping 不算已发送**：`sendKeepalivePing` 拿不到锁时返回内部哨兵 `errPingDeferred`，不动发送时钟；`keepaliveLoop.step` 识别哨兵后把条目重排到 `now + min(interval/4, 1s)`，下限 10ms。终态/未 ready 的跳过仍是 `markSent`，因为那是「没有可 ping 的对象」而不是争用。上界 1s 防止长 interval 把重试推迟数秒，下界 10ms 防止短 interval 把共享 goroutine 变成忙转。
2. **空闲进展只认前进**：`mergeConsumed` 返回 `recordConsumed` 是否推进窗口；`frameCredit` 分支只在推进时 `progress.markSeen()`。数据帧仍无条件算进展，`ping` 仍不算。重复/回退的累计值不再为流续命，但合法的消费仍按原语义刷新。
3. **一元也受调用上限**：抽出 `effectiveCallTimeout(client, limit)`，帧式与一元共用。一元仍先拒绝超过 `MaxInt64/1ms` 的 `Connect-Timeout-Ms`，再取 `min(客户端值, WithMaxCallDuration)`；客户端没带超时就取上限本身。
4. **空闲终结帧失败留痕**：`keepaliveIdleExpired` 收集 `publishEndLocked` 的错误并走 `logControlPublishFailure`（WARN + `publishFailures`），与 `finalize`/`abortWith`/`timeout` 一致；终帧不重试的语义不变。
5. **关闭标志原子化**：`Service.closed` 改为 `atomic.Bool`，写仍持 `mu`，读用原子加载；`isClosed` 与 dispatch 入口不再为一次布尔判断取服务锁。

**证据**：新增 `TestKeepaliveDeferredPingReschedulesSoon`（确定性：固定相对 epoch 的发送戳，断言延迟后条目在 `now+retry` 重排且不判死）、`TestStreamIdleTimeoutIgnoresRepeatedCredit`（重复同一 credit → 仍以 `DeadlineExceeded` 回收）、`TestUnaryMaxCallDurationAppliesWithoutClientTimeout`、`TestIdleEndPublishFailureIsLoggedAndCounted`；`TestKeepalivePingSkipsBlockedSender` 改为同时断言哨兵与时钟未前进。`gofmt`、`go vet`、`golangci-lint`（0 issue）、`go test -race ./...` 全绿；trustlab 新增 `ping-deferred-marks-sent`、`credit-progress-repeated`、`unary-ignores-call-duration` 三条变异，`min_valid_mutants` 28 → 31，默认 + 夜间证据复验。

**做不到的部分**：退避参数是经验值，没有在极端锁争用/调度抖动下证明 ping 一定能在对端 timeout 内发出；`WithStreamIdleTimeout` 只拒绝「重复同一累计值」的 credit，无法验证对端是否真的消费——逐次抬高 `Connect-Consumed` 的对端仍会被当作在进展，这种对抗性调用方必须配 `WithMaxCallDuration` 的硬上限；原子化只去掉这一处锁争用，不改变 `Shutdown` 的立即中止语义（C3/ADR-020）；指标参数的惰性构造（C8#6）未做。**2026-12-08 更正**：P18-K 已给 `Connect-Consumed` 加上界，超过本侧已发送数按 `DataLoss` 终止；「逐次抬高」只剩「确认收到但不处理」这一合法形态，仍需 `WithMaxCallDuration`。

**已否决**：`TryLock` 失败后阻塞等待锁（一个慢流拖住共享循环）；把延迟的 ping 当作已发送、等下一个 interval（N1 的原始缺陷）；用固定的 `interval/2` 重试（小 interval 下仍是忙转）；只对帧式应用 `WithMaxCallDuration`（N3）；为 idle 终结帧的发布失败加重试（终止帧无重试语义）。

---

## ADR-041 一元响应与发送计数只在成功后提交

**背景**：一元 `Send` 曾在锁外 `PublishMsg`、成功后才置 `sent`，`abortWith` 可在窗口内看到 `!sent` 再发一条 `Unavailable`，同一 `respInbox` 出现两条消息；帧式两侧的 `sendSeq++`/`recordSent()` 也发生在编码与发布之前，`encodeMetadata` 或 `PublishMsg` 失败后重试会跳过序号，对端判 `DataLoss`，`sent-consumed` 还会虚增。两者都破坏「每方向单发布者」与「序号连续」这两个不变量，且只在失败路径出现，正常路径测试看不出来。

**决策**：

1. **单响应守卫**：`serverUnaryCall` 增加 `sending` 与 `abortPending`。`Send` 在锁内置位 `sending`，发布成功后置 `sent`；`abortWith` 见 `sending` 只记录 pending，不发布；`Send` 失败时由补偿路径发布那一条 abort。`Send` 与 `abortWith` 仍然只有一个赢家，客户端不会看到第二条响应。
2. **计数后置**：先计算 `next := sendSeq+1`，完成编码与发布，成功后才提交 `sendSeq`、`recordSent` 与 `headersFlushed`；客户端 `Send` 同构。失败即未发送，重试使用同一序号。
3. **回调一次性**：`StreamEnded` 移出 `cleanupOnce.Do`，由 `Once` 的唯一执行者在 `Do` 返回后调用；回调内 `Close` 不再重入同一个 `sync.Once`（R-P0-01，ADR 层面与本节同批）。

**证据**：`TestUnaryAbortWhileSendingSkipsPublish`、`TestUnarySendAbortRaceExactlyOneResponse`（40 轮断言恰一条）、`TestServerSendSeqNotConsumedOnHeaderEncodeFailure`、`TestClientSendSeqNotConsumedOnPublishFailure`、`TestStreamEndedCallbackMayClose`、`TestUnaryStreamEndedCallbackMayClose`；`trustlab` 变异 `unary-sending-guard`、`server-seq-commit-after-publish`、`client-seq-commit-after-publish`、`stream-ended-outside-once` 全部杀死。

**做不到的部分**：守卫只保证「库自己不会发第二条」，不阻止对端把同一条响应重放；序号后置不改变 at-most-once，发布成功但网络上丢失仍以 `Unavailable`/`DataLoss` 呈现。

**已否决**：在锁内完成网络发布（把 NATS I/O 放进状态锁，背压时拖住整条流）；失败后回滚 `sendSeq`（与并发 reader 的序号校验竞争，且掩盖真实缺口）；允许 `abortWith` 覆盖在途 `Send`（正是双发布的来源）。

---

## ADR-042 `Shutdown` 是立即中止，不是排空

**背景**：`Service.Shutdown` 的命名和 README 示例容易被读成「等在飞请求做完」。实际实现是先退订、再给活跃调用发 `end` + `Unavailable` 并取消 handler ctx，然后等 handler 返回；不返回的 handler 直到进程退出仍占名额。用户若按「排空」预期安排滚动升级，会误判旧副本上的业务一定完成。

**决策**：

1. **语义写死为立即中止**：`Service.Shutdown(ctx)` 停止接新调用 + 立即中止在飞调用；`ctx` 只限制「等 handler 返回」的时间，不延长业务执行。需要优雅排空时先在编排层摘流量，再调用 `Shutdown`。
2. **不新增 `WithShutdownGrace`**：1.0 不提供「先等 N 秒再中止」的库内开关；它会与 handler 不返回、ctx 到期、编排器 grace period 三者叠加，语义难以验证。登记为 1.0 后增强，触发条件是出现无法在编排层完成排空的真实部署。
3. **`Transport.Close()` 与 `Transport.Shutdown(ctx)` 的关系写清**：`Close` 无限等待在飞流释放，`Shutdown` 有预算；两者都不关闭调用方的 `*nats.Conn`。

**证据**：`shutdown_test.go` 覆盖退订顺序、活跃流收到 `Unavailable`、ctx 到期返回错误并记录残留、并发/重复调用共享完成；README「硬限制」与 `production-deployment.md` §9 使用同一措辞。

**做不到的部分**：库无法终止忽略 ctx 的 goroutine；`Shutdown` 返回不代表进程内没有残留 handler，只代表库自己的注册表已清理到可观测的程度。

**已否决**：把 `Shutdown` 改名为 `Abort`（破坏已发布的预览 API）；默认等待固定 grace 再中止（没有证据支持某个固定值）；用 `conn.Drain()` 代替服务级终止（NATS 连接可能被多个 Transport 共享，且 drain 不取消 handler）。

---

## ADR-043 预览期不打 tag，1.0.0 才冻结；维持 `go 1.27.4`

**背景**：曾考虑先发 `v0.9.0` 让社区有版本可依赖，也有人建议把 `go.mod` 降到真实最低版本以放宽使用门槛。两者都与「预览期只以 `main` 提交 + `trustlab` 证据为锚点」的定位冲突；`go 1.27.4` 还是标准库漏洞 GO-2026-6859 的修复版本。

**决策**：

1. **预览期不打任何 tag**（包括 `v0.9.0`）：对外锚点是 `main` 上的提交哈希与 `trustlab/evidence/<UTC>-<commit>` 目录；`CHANGELOG.md` 的 `[0.9.0]（未发布）` 只是变更集合的名字，1.0.0 发布时改名为 `[1.0.0]`。
2. **1.0.0 才冻结第一份公开规范**：协议 v1 的帧格式与 header 已冻结，但正式规范随 1.0.0 发布；1.x 只发布兼容变更，不兼容留到 v2.x。预览期内 Go API 与默认值仍可能调整。
3. **`go 1.27.4` 不下调**：低于该补丁版本会被 `govulncheck` 判失败；这是安全基线，不是风格选择。

**证据**：`git tag -l` 为空；`CHANGELOG.md` 状态头与 `README.md`「状态」使用同一口径；`docs/v1.0-release-checklist.md` 第 3 节把打 tag 标为搁置。

**做不到的部分**：没有 tag 时，`go get` 只能取伪版本，社区无法用语义化版本锁定；这是预览期的有意代价。

**已否决**：预览期发 `v0.9.0` 再在 1.0.0 前改动（会让 `go get` 用户以为有兼容承诺）；把 `go.mod` 降到 1.27.0（重新引入 GO-2026-6859 的判定失败）。

---

## ADR-044 配额与上界选项：默认值不变，`0` 值逐项写清

**背景**：`Option` 的 `0` 在不同选项里分别表示「不限」「关闭」「默认」「非法」，复制配置时容易把「关闭保活」误当成「使用默认保活」，或把 `WithMaxConcurrentCalls(0)` 当成「不启用」。同时默认内存上界（1024 × 16 × 1 MiB ≈ 16 GiB）偏大，但直接收紧默认值会在预览期改变行为且缺少证据。

**决策**：

1. **默认值保持不变**：`WithReadMaxBytes` 4 MiB、`WithMaxConcurrentCalls` 1024、`WithWindow` 16、`WithStreamMaxBytes` 关闭、保活 30s/90s。
2. **在 `Mount` 增加一条上界 WARN**：`maxConcurrent × window × 有效接收上限 ≥ 1 GiB` 且配置了 `WithLogger` 时记录 `connectnats: default memory budget is large`，附带各乘数与上界。只提示，不失败、不改默认值；`0`（不限）或无限窗口不参与估算。
3. **`0` 值语义集中成表**：`WithWindow(0)` 关闭条数窗口且必须配 `WithStreamMaxBytes`；`WithReadBuffer(0)` 仅在无限窗口时非法；`WithMaxConcurrentCalls(0)` 不限；`WithSendStallTimeout(0)` 无限等待；`WithKeepalive(0, 0)` 关闭；`WithMaxCallDuration(0)`/`WithStreamIdleTimeout(0)` 关闭；大小上限的 `0` 表示不限。表在 `README.md`「`0` 值语义」，实现校验在 `options.validate`。

**证据**：`TestMountWarnsAboutLargeDefaultMemoryBudget`（默认配置出现 WARN，收窄并发后不出现）；`TestReadLimitAboveMaxPayloadWarns` 保持原有口径；README 表与 `connectnats.go` 注释逐项对应。

**做不到的部分**：WARN 是估算，不是 RSS 预测；它不知道实际消费速率、压缩与解压缓冲、nats.go 自身队列。真正的内存上界仍要靠 `WithStreamMaxBytes` 与部署侧限额。

**已否决**：把默认并发降到 128（会改变已文档化的行为，且没有容量证据）；在 `0` 与「未设置」之间引入指针/`Option` 三态（API 复杂化，留到 v2.x）；把无限窗口当成「不限内存」放行（已在 `validate` 拒绝）。

---

## ADR-045 1.0 后重构与工程项的触发条件

**背景**：评审中的锁分离、状态机收敛、指标惰性构造、缓冲池化、测试拆模块等属于结构收益，短期没有正确性缺陷；1.0 前改动面大、证据成本高。

**决策**：逐项登记，不在 1.0 前做，触发条件如下：

| 项 | 触发条件 |
|---|---|
| `C6` 网络 I/O 移出流状态锁 | 出现背压尾延迟的真实测量（跨机器或网关），且 `readLoop` 阻塞可复现 |
| `C8` 流控/状态机收敛 | 同一缺陷在两个对偶实现里重复出现，或维护者无法在一次评审内同时读懂两侧 |
| `C8#6` `metricsInfo` 惰性构造 | profile 显示每次调用的加锁进入热点；当前仅每次调用一次 |
| `context.AfterFunc` 替代 `watchContext` | 基准证明每调用一个 goroutine 的成本可测，且 Go 版本下限允许 |
| header/缓冲池化 | 分配 profile 排名靠前，且池化不引入跨流生命周期错误 |
| 测试依赖拆模块 | 根模块依赖体积影响下游；当前只在测试/示例使用 |
| 测试文件按主题合并、重量级加 build tag | 文件数量影响导航或 CI 选择，而不是为了好看 |
| `Transport.Close` 超时 / `NewTransportContext` | 出现无法用 `Shutdown(ctx)` 解决的退出阻塞 |
| `Dropped()` 检查降频 | profile 证明订阅锁争用来自这里 |
| nightly `nats:2` 固定 digest | 评审环境可访问镜像仓库，且 digest 更新有流程 |

**证据**：`code-review-tracker.md` §2.3 与 `development-plan.md` §19.8 的 `V2-P18-G` 行逐项引用本 ADR；台账状态只使用 `1.0 后`，不出现「待办」。

**做不到的部分**：这些项目没有当前基准或故障样本，触发条件本身也可能随部署变化；登记不等于承诺。

**已否决**：1.0 前一次性重构（无法在同等证据成本下验证）；只写「以后再说」而不写触发条件（会被误读为遗漏）。

---

## ADR-046 响应元数据一次交付；end 键、注册失败与错误日志补边界

**背景**：第二轮评审在 P18-F2 之后又指出四条（N4–N7）。① 客户端的 `handleHeaders` 与 `handleMsg` 在锁内合并 `Connect-Res-*`，但应用读 `CallInfo.ResponseHeader()` 不经过 `s.mu`；connect 的契约是「client reads them once the response arrives」，服务端在首条消息之后继续发元数据时，调用方的无锁读取会与 reader 的写入并发。② `headers` 帧既不带 payload 也不占 credit，`WithHeaderMaxBytes` 只校验单帧，累计响应元数据没有上界。③ `decodeEndStream` 只校验值（CR/LF/NUL），键没有过 `canonicalHeaderName`，非法名会进入 `ResponseTrailer`，与一元 `applyTrailers` 不对称。④ 并发名额注册失败时直接 `release()` + `reject`，而 `newServerStream` 已按客户端 deadline 建好 ctx；`Shutdown` 之后没人 `run`，deadline 定时器会持有该 ctx 到客户端给的期限（可以是数年）。另外被拒 `open` 的协议错误日志把 `procedure`（可到 `max_payload`）原样写进 record，并再被错误消息引用一次。

**决策**：

1. **首帧后封口**：`clientStream` 增加 `responseMetaSealed`；`mergeResponseMetadataLocked` 在已封口时返回 `Internal`，在首个 `msg` 合并完成后置位。`handleHeaders` 整体进锁并在封口后拒绝；`ready` 的元数据同受预算约束。这样 `ResponseHeader` 的写入只发生在首个响应消息交付之前，晚到的元数据是协议错误而不是静默合并。
2. **累计预算**：`responseMetadataUsage` 按 key+value 字节统计 `Connect-Res-*`，键也算，保证非法键不能绕过；总量超过 `WithHeaderMaxBytes`（`0` 表示不限）时以 `ResourceExhausted` 结束，错误文案指向该选项。
3. **trailer 键过滤**：`decodeEndStream` 对每个键调 `canonicalHeaderName`，失败即丢弃；值继续按 `validHeaderValue` 校验并以 `InvalidArgument` 拒绝。键被丢弃不影响 `end` 的错误码。
4. **注册失败先取消**：抽出 `Service.adopt(stream, reply)`，`register` 失败时先 `stream.cancel()`、再 `release()`、再 `reject(...)`。取消放在 `reject` 之前是刻意的：先停掉定时器，避免「已经告诉对端失败、本地却还挂着一个 ctx」。
5. **日志字段封顶**：`logProtocolError` 的 `stream`/`procedure`/`subject` 各取 `truncateLogValue(value, 256)`，`error` 取 `truncateLogValue(err.Error(), 1 KiB)`；截断在 UTF-8 边界上做并带 `...`，标记计入上限。单条 record 的长度因此只由这些常量决定。

**证据**：`TestClientSealsResponseMetadataAfterFirstMessage`（headers 帧与 msg 帧两条路径，断言 `Internal`、文案与晚到值未进 map）、`TestClientBoundsResponseMetadata`（三帧 100 字节元数据撞 300 字节预算 → `ResourceExhausted`）、`TestEndStreamDropsInvalidTrailerKeys`（非法键丢弃、合法键保留、CR 值仍报错）、`TestRegisterFailureCancelsTheStreamContext`（`closed` 服务 + `adopt` 失败后 `stream.ctx` 已取消）、`TestProtocolErrorLogIsBounded`（1 MiB procedure 的单条记录 ≤ 4 KiB 且含 `...`）。`gofmt`、`go vet`、`golangci-lint`（0 issue）、`go test -race ./...` 全绿；`trustlab` 新增 5 条变异（`late-response-metadata-accepted`、`response-metadata-unbounded`、`end-trailer-key-unchecked`、`register-failure-skip-cancel`、`protocol-error-log-untruncated`），`min_valid_mutants` 31 → 36，默认证据 36/36 杀死、逃逸率 0，夜间规格不变（6 变异）。

**做不到的部分**：封口是本地收紧，第三方服务端若在首条消息后继续发 `Connect-Res-*` 会被判 `Internal`——这是 v1 的明确选择，不是兼容层；预算只约束元数据字节，不约束 trailer（它在 `end` 里，另受 `max_payload` 约束），也不覆盖 `CallInfo` 之外的结构；日志截断只限制单条记录，不限制记录速率，持续坏帧仍会持续写 WARN。

**已否决**：只在锁内合并、不加封口（应用侧读取本来就不经过这把锁，N4 的竞态仍在）；把 `ResponseHeader` 换成每调用快照（`connect.CallInfo` 的 API 是 `*connect.Header`，改不动）；对 `headers` 帧按 credit 收费（控制帧不占窗口，会把协议改成流控的一部分）；注册失败只 `release()` 依赖 `Shutdown` 的等待（定时器仍持有 ctx）；对日志做全局限流（属于部署侧日志策略，库内限流会让排障丢证据）。

## ADR-047 状态机不变量先行；只把两处与正确性相关的重构提前

**背景**：第三方在 2026-12-08 给出一份复杂度评审（脚本近似度量，基线 `f7d3940`），列出 8 条结构建议，并指出两端状态字段膨胀：`clientStream` 约 60 个字段（11 bool、5 `sync.Once`、4 chan）、`serverStream` 约 48 个、`Mount` 149 行、`newServerUnaryCall` 112 行，估计重构可省 400–500 行。按 `5e15a9d` 复核，量级成立（59/45/150/119），但三处结论已过时：N1–N8 已由 P18-F2 与 P18-G2 全部关闭；「缺 `inbox`」不成立（`frame_queue.go` 的 `frameQueue` 就是有界队列 + 溢出一次唤醒 + 不阻塞 demux）；「28/28 变异」也过时（当时已是 36/36）。

真正的问题不是字段数量，而是**字段之间的关系只存在于作者脑内**。两端各有 5 条以上终止入口，每条自行决定清不清队列、动不动 `recv` 计数、置不置 `peerEnded`/`aborted`；行为测试只证明「这条序列能走通」，不会在两行写点被调换的交错上采样。建议 #7（删 `armed`/`cleanupPending`）恰好打在这个盲区上：这两个字段守的是「`attach` 之后、`StreamStarted`/保活/goroutine 启动之前就有人 `Close`/`Shutdown`」的窗口，删掉要靠新的并发终止用例兜底，而不是靠静态观察。

**决策**：

1. **先钉不变量，再谈结构**：新增 `invariants_test.go`，只加测试，不改生产代码。检查方式是锁内一次快照、锁外断言等式与蕴含（客户端 CI-1…CI-11、服务端 SI-1…SI-6，见 `state-invariants.md`）。两条刻意不成立的关系（本地终止不回滚 `recv`、失败路径的 `end` 不 flush headers）写进该文档而不是断言。
2. **8 条建议逐条裁决，按「是否能让 1.0 的承诺失效」切分**：`#3`（一元与帧式共用信封校验）与 `#4`（客户端 `terminateLocked`）在 **1.0 前**完成——前者守住输入边界这条安全承诺（E 批加限值时两处各改一遍，漂移真实发生过），后者守住终止原因的唯一性（四条终止入口各写一遍 sticky 语义与队列清空，新增入口就可能绕过 CI-3/CI-4）。其余：#1 的 `inbox` 已由 `frameQueue` 覆盖，只剩 `pump`/`latch`；#2 共享 `flowCore` 与 ADR-039 冲突，必须显式 supersede 才能重开，且只拆 `recvFlow`/`sendFlow`，不合并 `handleInbound`/`receiveOne`；#5（`poolSub`）、#6（拆长函数）是纯去重；#7 否决；#8 并入 ADR-045 已登记的 `C8#6`。这些排到 1.0 后，每项都带硬触发条件与验收（`optimization-plan.md` §3.2），不允许「以后再说」变成不做。
3. **每步都要重锚定变异**：38 条变异中 9 条在 `client_stream.go`、7 条在 `unary_server.go`、6 条在 `server_stream.go`，#2/#3/#4/#8 正好重写这些片段。每次重构的真实成本是「改代码 + 重写 `find` + 默认与夜间两份证据」，不是一次提交。

**进展（2026-12-08）**：`#3` 已落地——`envelope.go` 的 `parseRequestEncoding`/`parseTimeoutHeader` 由一元与帧式共用，`TestEnvelopeValidationMatchesBothForms` 把 11 组 header 的 `Code` 与文案钉在一起；窗口、`Connect-Has-Message` 与 payload 压缩标志仍属帧形态。该测试并入既有 `protocol` 门禁，未新增 gate、claim 或变异。`#4` 也已落地——`client_stream.go` 的 `terminateLocked` 统一 `Close`、`abort`、`onContextDone` 三条本地入口的终止前缀（置终止态、写 sticky 错误、快照并清空 pending），三条尾部策略与 `handleEnd` 的 peer 路径保持原样；不变量用例与断言未改，`client_stream.go` 的 9 条变异锚点未动。

**进展（2026-12-09）**：`#5`（响应池抽 `poolSub`）经实测**否决**，不单独开工。`openPoolSubscription`/`subscribePool`/`nextPoolDrop` 已经共用，剩下的是一对 `runPool`（共 42 行、4 处差异：`poolDone` 的接收者、`poolGone` 分支的 `abortAll` vs `closePool`、`DataLoss` 文案、投递方法名）与一对 `flushShutdown`（共 20 行、1 处差异：`IsClosed`）。按 8 参数钩子函数重写净减约 15 行；原估的 50 行把两段原文全算成收益，没算替换用的胶水，且两端终止语义会被搬进 lambda 参数。另外 `poolSub` 结构体本身属本条第 2 条保留的「跨端共享大结构体」，为 15 行再开一条 ADR 不划算。裁决改为**并入 `R-P2-04`**：`runPool` 因每条消息读一次 `Dropped()`（订阅锁争用）真要重写这个循环时，同批做胶水成本才为零。

**证据**：`invariants_test.go` 四条用例（6 条客户端终止路径、24 轮四路并发终止、4 条服务端终止路径、逐次 `Receive` 采样）在 `-race` 下通过；两条新变异各自被对应用例杀死（删 `receiveOne` 的 `recv.dequeue()` 后 `received-dequeued` 与队列脱钩；删 `peerCanceled` 的 `aborted = true` 后服务端对已取消的对端发出 end 帧）。`trustlab` 新增门禁 `state-invariants`、claim `C25` 与这两条变异，默认规格 `min_valid_mutants` 36 → 38，夜间 6 → 8。

**做不到的部分**：不变量检查的是「实现自洽」，不是协议合规性证明；不覆盖 `sync.Once` 内部状态、goroutine 与堆泄漏（那是 `goleak` 与 `testgate` 的职责），也不覆盖跨机器时序。采样只发生在测试驱动到的交错上，未被驱动的写点仍是盲区。

**已否决**：把状态机改成显式 `state` 枚举（`ready && sendClosed && !terminal` 与 `opened && !ready && sendClosed` 都是合法格，枚举会把合法格压成非法格）；先做大重构再补测试（评审的前提「N1–N8 未修」已不成立，重构还会同时移动测试与变异锚点）；删 `armed`/`cleanupPending`（见上）。

---

## 问题与裁决

| 编号 | 问题 | 影响 | 状态 |
|---|---|---|---|
| Q1 | 是否需要 `goaway` 帧 | 优雅退出时可让幂等调用主动重试 | **已关闭**：不做，见 ADR-020 |
| Q2 | 是否在消息窗口之外再加字节窗口 | 大消息 × 窗口的内存峰值 | **已关闭**：不做；字节上界由 `WithStreamMaxBytes` 提供（默认关闭，ADR-024） |
| Q3 | 未知方法的 `Spec.StreamType` | 影响 unknown handler 可用的流形状 | **已关闭**：`Server.Call` 对未知方法固定传 `StreamTypeBidi`（`connect.go:357`），传输层无法覆盖；改为在 reader 内按客户端声明的 `Connect-Stream-Type` 判定请求方向结束，见 protocol.md §5.3 |
| Q4 | `Mount` 后动态注册 | 需要 `Service.Reload` | **已关闭**：不做；`Mount` 时静态注册，需要变更时重建 `Service`（ADR-014） |
| Q5a | 客户端响应收件箱多路复用（每 `Transport` 一条通配订阅） | 省掉每个调用 `ChanSubscribe(respInbox)` + flush 的屏障；订阅数 N → 1 | **已完成**（ADR-028）；本机实测每次调用省 11–33µs，真实集群（RTT ≈ 0.25ms）实测 0.40ms/调用、占顺序一元 17–19%，见下方两节「Q5a 收益实测」。**不改线协议**（inbox 已含 3 个 token），后向兼容 |
| Q5b | 服务端请求收件箱多路复用（每实例一条通配订阅 + 进程内 demux） | 同样省掉服务端 `ChanSubscribe(reqInbox)` + flush | **已完成**（ADR-029）：服务端生成 `routeToken` 并在 `ready` 中返回完整 `reqInbox`；实例级池 + 每流有界队列。此处「协议升到 v2 硬切」是原型期编号，1.0 已收口为唯一 v1，见「Q4 补充」 |
| Q6 | 是否内置 unary 重试拦截器 | 幂等方法在 `Unavailable` 时可自动重试 | **已关闭**：不做；重试留在用户侧，传输层保持 at-most-once |
| Q7 | 是否引入 `Connect-Retryable` header | 让服务端诚实表达「未派发就已拒绝」 | **搁置**（2026-12-02）：暂不引入；只在「尚未派发」时置位，`handler` 执行过则绝不置位。作为可选 header 属于兼容变更，需要时重新评估 |
| Q8 | v0.2 兼容矩阵的口径（测试边界、`ready` 版本错误码、未知 header 证据、矩阵位置与范围） | 决定 V2-P1-5 的验收物与发布说法的可信度 | **已裁决**（2026-12-02）：A/E/F/G 关闭（v1.0.0 前不考虑兼容性）；B 保持 `Internal` 并补文档与用例；C 维持 `ready` 版本可选；D 不补测试。详见下方「V2-P1-5 兼容矩阵：待裁决项」与「裁决记录」 |
| Q9 | 池化路由表的 token 生命周期：未知 token 是否会写入内部 map、客户端自选 streamID 撞键、handler 不返回、procedure 缓存无上限、一元无 deadline | 决定四张表的基数上界与「永不释放」的边界；影响 1.0 的安全说法 | **已裁决**（2026-12-04）：撞键拒绝（ADR-031）；僵尸只观测并记录残留（ADR-032）；procedure 缓存上限 4096（ADR-033）；一元 deadline 严格模式为 opt-in（ADR-035）。计划与验收见 `pool-registry-audit.md`（V2-P17） |

### v0.2 范围裁决（2026-12-01）

- **版本号**：`v0.2.0`。当前没有生产使用，不先发 rc。
- **Unary v3**：延后到 v0.3；v0.2 不新增协议版本，四种流型保持现状。
- **客户端校验**：保持对 `ready` 中 `Connect-Request-Subject` 的强制结构校验（`validateRequestSubject`）：非空、无空白/通配符、以 `.req` 结尾、至少 3 个 token、无空 token；失败以 `Internal` 终止。证据见 `TestClientRejectsFramesBeforeReady` 的 `ready without request subject` 与 `ready with wildcard request subject` 子用例。**2026-12-07 由 ADR-038 取代**：客户端改用自己配置的 `inboxPrefix` 做与 `validateInbox` 同构的校验，`validateRequestSubject` 已删除。
- **输入文档**：`docs/v0.2-iteration-input.md`、`docs/v0.2-protocol-simplification-rfc.md`、`docs/v0.2-rfc-gap-analysis.md` 保持未跟踪，不入库。2026-12-02（V2-P14-D）已移到仓库外归档：`E:\Opensource\rpc-labs\_archive\v0.2-rfc-inputs\`（含 README），仓库内对它们的路径引用按「外部输入」理解；归档不改变「不入库」的裁决。
- **Q7**：搁置（2026-12-02 裁决），暂不引入 `Connect-Retryable`；不排进 v0.2 或 v0.3 计划，需要时重新评估。

### Q5 详情：收件箱多路复用

`nats.go` 的 `Request` 就是「一条通配订阅 + 每次请求一个唯一 token」：`respSub = _INBOX.<nuid>.*`（`nats.go:5208-5210`），首次 `Request` 时懒创建（`:5051-5060`），按 subject token 分发（`:5048`），随连接 `Close`/`Drain` 回收（`:6577`）。Q5 说的就是同一件事，但两侧代价差一个量级，必须拆开。

> 下面两段是 Q5a/Q5b 落地前的分析，保留以说明动机；两项均已完成（ADR-028 / ADR-029）。

**收益不是省 SUB/UNSUB，而是省掉每次调用的 flush 屏障。** 池化前一个一元调用有两次「兴趣必须先传播到对端」的同步点：

1. 客户端必须 `ChanSubscribe(respInbox)` + `FlushWithContext` 才能发 `open`（`client_stream.go`）；
2. 服务端必须 `ChanSubscribe(reqInbox)` + `FlushWithContext` 才能发 `ready`（`server_stream.go`）。

单机时两次 flush 近乎空转；集群/leaf 下它们是必需的——兴趣跨 route 传播是异步的，丢一条响应就是 `DataLoss`。改成 mux 后，订阅在 `Mount`/`NewTransport` 时建立并 flush 一次，每个调用都不再有这两次屏障（每调用省 1~2 RTT）。附带地，protocol.md §10.5 的 opening 宽限期之所以存在，前提是「客户端在 `ready` 前无法通知服务端」；mux 会让这个前提部分消失。

订阅数也不是「2×N 降到 1」：正确写法是 2N → **1（每 `Transport`）+ 1（每服务每实例）**。

**两侧必须分开决策。**

| | Q5a 客户端（respInbox） | Q5b 服务端（reqInbox） |
|---|---|---|
| 改线协议 | 不用：inbox 已有两个动态 token，把「每流一个 nuid」改成「每 `Transport` 一个」→ `_INBOX.<transport>.<stream>.resp`，`validateInbox` 规则不变 | 要：请求 inbox 改由服务端分配并在 `ready` 中返回，`open` 不再携带 `Connect-Request-Subject`；原型期写作「协议升到 v2」，1.0 收口为唯一 v1（见「Q4 补充」） |
| 主要工作 | 按 subject token demux + 每流有界队列 + 每流 `DataLoss` 记账 | 服务端 `routeToken` 生成与注册表、实例级池 demux、每流有界队列、池丢失/溢出语义 |
| 主要风险 | 共享 channel 把「慢流只害自己」变成「慢流害所有流」——必须 per-stream 有界队列，只 fail 溢出的那条流 | 背压与终止语义整体重写；`Sub.Dropped()` 从「这条流」变成全局；旧客户端完全不可用 |
| 前置依赖 | 需要明确「谁释放这条 mux 订阅」：今天 `Transport` 没有 `Close`（ADR-022） | 需要新 ADR，并 supersede ADR-013 的「每流一订阅」 |

**结论**：Q5a 可以独立做、后向兼容，已由 ADR-028 完成。当时只看到**每次调用省一次 NATS 往返**，没有把订阅足迹算进来（见下方「关键更正」：`max_subscriptions` 触顶时它是并发正确性问题）。Q5b 的屏障在服务端，绝对值更大，但属于破坏性变更，已在 Q5a 之后按评审 R9 的实例级池完成（ADR-029）。

### Q5a 收益实测（本机 loopback，2026-11）

环境：Windows loopback、i7-13700F、Go 1.27、nats-server 2.15 进程内实例。复现命令（`transport_bench_test.go`）：

```sh
go test -run '^$' -bench 'Flush|SubscribeUnsubscribe|InboxBarrier|Unary' -benchtime=2000x -count=5 .
```

| 基准 | 含义 | 结果（5 次取最小） |
|---|---|---|
| `BenchmarkFlush` | 一次 `Flush()` 往返 | 27.0µs，3 allocs |
| `BenchmarkSubscribeUnsubscribe` | `ChanSubscribe` + `Unsubscribe` 的本地开销 | 2.2µs，36 allocs |
| `BenchmarkInboxBarrier` | 一次调用必须付的完整屏障 | 31.3µs，39 allocs |
| `BenchmarkUnary` | 端到端一元调用（两次屏障） | 189µs，256 allocs |
| 同上，仅去掉客户端 flush | 近似 Q5a 之后 | 170µs，245 allocs |
| 同上，两侧 flush 都去掉 | 近似 Q5a + Q5b 之后 | 130µs，233 allocs |
| `BenchmarkUnaryParallel`（8 路） | 并发吞吐 | 74µs/op，241 allocs |
| 同上，仅去掉客户端 flush | | 66µs/op，232 allocs |
| 同上，两侧 flush 都去掉 | | 20µs/op，226 allocs |

后三行里「去掉 flush」只是测量手段，不能上线：兴趣跨 route 传播是异步的，不 flush 就可能丢首条响应，最终变成 `DataLoss`。可复现的屏障成本以 `BenchmarkInboxBarrier` 为准。

- **屏障 = 一次 NATS 往返**（本机 27µs），与消息体大小无关。所以 Q5a 的收益是「每次调用省 1 RTT」：loopback 上实测占顺序一元调用延迟的 10–17%（189µs → 170µs），跨 AZ / leaf 部署按 RTT 线性放大。
- **并发下 flush 会被部分合并**：8 路并发时客户端屏障的端到端收益降到 8–20µs/op（约 10%），因为多个 goroutine 的 flush 常搭同一次往返。
- **流式调用只付一次屏障**：N=1000 的服务端流把 31µs 摊到 1000 条消息上可忽略。Q5a 真正影响的是短调用与高开流率的场景（CLI、扇出、一问一答的 unary）。
- **分配**：每个屏障 39 allocs（含 flush 的定时器），Q5a 可省掉约 11 allocs/调用。
- **决策不变**：v0.1 不做；M6 的 `Close` 落地后一起做 Q5a，再用真实集群 RTT 复测本表（已复测，见下节）。

### Q5a 收益实测（真实集群，2026-11）

环境：3 节点内网集群（`nats://<node-a>`、`<node-b>`、`<node-c>`，同一集群，测试账号），nats-server 2.15.3；客户端是 Windows 11 / i7-13700F / Go 1.27.4，经网络访问，本机到各节点的一次往返 ≈ 0.24–0.28ms。服务分别挂在与客户端同节点的 `<node-a>`（same-node）和跨节点的 `<node-b>`（cross-node，open 与响应都过 route）。基准在 `cluster_bench_test.go`，未设置 `CONNECTNATS_CLUSTER_URL` 时自动跳过，`go test ./...` 仍是无外部依赖的：

```sh
CONNECTNATS_CLUSTER_URL='nats://<node-a>,nats://<node-b>,nats://<node-c>' \
CONNECTNATS_CLUSTER_USER=... CONNECTNATS_CLUSTER_PASS=... \
go test -run '^$' -bench 'Cluster' -benchtime=2000x -count=5 .
```

| 基准 | 含义 | 结果（5 次取最小） |
|---|---|---|
| `BenchmarkClusterRTT` | 一次 PING/PONG（客户端到接入节点） | 242µs，1 alloc |
| `BenchmarkClusterFlush` | 一次 `Flush()` 往返，空闲连接 | 277µs，1 alloc |
| `BenchmarkClusterSubscribeUnsubscribe` | `ChanSubscribe` + `Unsubscribe` 本地记账，不含 flush | 4.6µs，10 allocs |
| `BenchmarkClusterInboxBarrier` | 一次调用必须付的完整客户端屏障 | 405µs，11 allocs |
| `BenchmarkClusterUnary/same-node` | 端到端一元调用，服务同节点 | 2.05ms，185 allocs |
| `BenchmarkClusterUnary/cross-node` | 端到端一元调用，服务跨节点（过 route） | 2.41ms，185 allocs |
| `BenchmarkClusterUnaryParallel`（8 路） | 并发吞吐，跨节点 | 149µs/op，187 allocs |
| `BenchmarkClusterUnaryLarge64KiB`（200x） | 64 KiB 请求，跨节点 | 16.0ms，4.1 MB/s，243 allocs |

分配数比 loopback 表低（nats.go/Go 版本与测量批次不同），本表内部可比，不与 loopback 表逐项相减。

- **屏障 ≈ 0.40ms/调用**：其中 0.28ms 是 flush 往返，另 ~0.12ms 是把 SUB 送到服务器并等它装好订阅（空闲连接的单次 flush 不含这部分）。Q5a 把这段换成「建 `Transport` 时一次 flush + 每调用一次进程内 demux」，所以每次调用省约 0.40ms，而不是省 SUB/UNSUB（本地记账只有 4.6µs）。
- **占顺序一元调用的 17–19%**：同节点 405µs / 2.05ms ≈ 19%，跨节点 405µs / 2.41ms ≈ 17%。绝对值随 RTT 线性变化，比例随部署变化；这和 loopback 表「屏障 = 一次往返」的结论一致，只是往返从 27µs 变成 250µs。
- **并发的合并效应依旧**：8 路时 ns/op 从 149µs 降到 135µs（≈9%），与 loopback 的 10% 同量级。两组测量相隔数分钟、链路抖动约 ±0.3ms，这个比例只能当参考，不是精确 A/B。
- **大消息不受益**：64 KiB 跨节点一元调用要 16ms，由窗口/流控往返主导，0.4ms 屏障占比 <3%。Q5a 只对短调用、高开流率（CLI、扇出、一问一答 unary）有意义。
- **端到端 A/B 的分辨率不够**：临时去掉客户端 flush（仅本地测量，已还原）后，2000 次/组的顺序一元调用差异被 ±0.3ms 的链路抖动淹没，同节点甚至出现反号。所以本表以隔离基准为准，不引用 A/B 差值。
- **测量注意**：本机单调时钟粒度约 0.5ms（连续 10 万次 `time.Now()` 差值有 99999 次为 0），单次计时会在 0/0.5ms 之间跳变；表中数值都是 ≥2000 次调用的平均（`-benchtime=2000x`），不要用单次样本或中位数复算。

**结论**：真实集群复测支持原决策。Q5a 在 WAN/leaf 部署上每次调用省 ~0.4ms（17–19%），值得在 M6 的 `Close` 落地后一起做；同 AZ（RTT < 0.1ms）收益按比例缩到 ~0.1ms，优先级相应下降。

**实现细节**：服务端 demux 只能信 subject token。`Connect-Stream` 是纯诊断字段（`wire.go`），不要升级成路由键，否则可被伪造后往别人的流里注入。

### Q5 裁决（2026-11-30）

**状态**：Q5a = 已完成（ADR-028）；Q5b = 已完成（ADR-029）。本节写作时的「协议 v2 硬切」是原型期编号，1.0 已收口为唯一 v1（见「Q4 补充」）。前置 `Transport.Close`/`Shutdown` 已完成（ADR-027）。

**关键更正**：本节早前把 Q5a 的收益说成「只是每次省一次往返，不是省 SUB/UNSUB」，这个说法只在订阅数永远不触顶时成立。评审 §2.6 实测：每次调用在每个节点留下 2.00 条兴趣（K=512 → 两节点各 +1024），`max_subscriptions=64` 时 100 并发只有 64 次成功、36 次**静默挂到 deadline**（服务器只回异步 `-ERR`，连接不断，nats.go 把该错误放在连接级 `LastError()`）。所以订阅池不是优化项，是**并发正确性项**：订阅足迹必须与并发无关。

**形态**：

- 客户端：`<inboxPrefix>.<transportToken>.*.resp`，一条/`Transport`，`NewTransport` 建立 + flush 一次。收窄到 `.resp` 而不是 `>`，因为 `>` 会收到自己发布的 `.req`（NATS 会把消息投递给发布者自己的匹配订阅）。
- 服务端：每实例一条 `<inboxPrefix>.<instanceToken>.*.req`，加每方法 endpoint（已是 queue group）。全实例共享一条不行：cancel/credit 必须能路由到持有该 stream 的实例。已在 ADR-029 落地。
- demux 只按 subject token 在进程内查表；每流有界队列（`window + controlSlack`，`window == 0` 时为 `readBuffer + controlSlack`），满时非阻塞地让该流以 `DataLoss` 结束（R11）。控制帧与数据帧共用队列，但容量里为控制帧预留了 `controlSlack`，所以溢出只由数据洪峰造成。服务端复用同一公式；Q5b 没有拆独立控制通道。
- 池订阅在启动时 fail-fast：flush + 前后 `LastError()` 对比，被拒绝的 SUB 映射为 `PermissionDenied`/`ResourceExhausted`，不把运行期悬崖留到调用时。

**顺序**：Q5a（不改线协议，客户端 0 SUB/调用）→ Q5b（`ready` 返回服务端分配的完整 `reqInbox`，服务端 0 SUB/调用；此处「协议升到 v2」是原型期编号，ADR-029 supersede ADR-013 的每流订阅形态；1.0 收口为唯一 v1，见「Q4 补充」）。

### Q3/Q4 前置实测：外部服务端与 connect HTTP 对比（2026-12-02）

**性质**：证据记录，不是裁决。Q3（一元调用是否保留客户端取消语义）仍待裁决，Q4（是否引入协议版本 3）已裁决（见下一节）。本节只给出 v0.3 立项前的量级。本条不改变协议、默认值或代码路径；配套基准为 V2-P1-7。

**环境**：独立进程 `nats-server` 2.16.0-dev（`nats://127.0.0.1:4222`，`-m 8222 -js`）、Windows loopback、i7-13700F（24 线程）、Go 1.27.4。客户端在测试进程内，服务端是另一个进程——这一点是关键：`natstest` 的进程内服务器会把往返成本低估 50–60µs（同一探针：进程内 131µs／68µs，跨进程 166–243µs／123–130µs）。

**复现**（V2-P1-7 新增的外部档，未设置环境变量时跳过）：

```sh
CONNECTNATS_BENCH_URL='nats://127.0.0.1:4222' CONNECTNATS_BENCH_PARALLELISM=8 \
go test -run '^$' -bench 'External' -benchtime=60s -count=1 .
```

**顺序（6×10s，取中位）**：

| 实现 | 延迟 | 分配 | 每调用消息 | 往返 |
|---|---|---|---|---|
| connect HTTP（`connecthttp` + `httptest`） | 80.3µs | 148 allocs / 35KB | 2 | 1 |
| connectnats v2（当前） | 183.6µs | 174 allocs / 15KB | 5 | 2 |
| 两消息地板（v3 的理想形态） | 126.2µs | 25 allocs / 2KB | 2 | 1 |

HTTP 一列是临时 module 的探针，不在仓库内；另外两列可用上面的命令复现。地板即"一请求一响应 + Connect header + protobuf，且无 per-call 状态、demux、keepalive、指标"的成本。

**并发（10s×2，`ns/op` 在并行档是吞吐倒数）**：

| goroutine | connect HTTP | connectnats v2 | 两消息地板 |
|---:|---|---|---|
| 24 | 7.36 / 7.79 µs → 136k / 128k op/s | 35.7 / 37.0 → 28.0k / 27.1k | 11.2 / 12.4 → 89k / 80k |
| 48 | 7.76 / 7.93 → 129k / 126k | 35.3 / 35.2 → 28.3k / 28.4k | 10.5 / 9.59 → 95k / 104k |
| 96 | 8.01 / 7.88 → 125k / 127k | 26.2 / 23.9 → 38.2k / 41.9k | 9.26 / 9.78 → 108k / 102k |
| 192 | 7.59 / 8.11 → 132k / 123k | 19.1 / 18.9 → 52.4k / 52.9k | 8.08 / 8.66 → 124k / 116k |
| 384 | 失败（见第 3 条） | 14.5 / 14.6 → 69.1k / 68.4k | 8.13 / 8.35 → 123k / 120k |
| 768 | — | 12.4 / 12.6 → 80.6k / 79.5k | 8.42 / 8.26 → 119k / 121k |

**读数**：

1. **HTTP 在 24 并发就到顶**（128–136k op/s），之后平坦。服务端峰值连接数 26／50／102／198 与并发数同步增长，说明 HTTP/1.1 下每条在飞请求独占一条 TCP 连接：加并发只是加连接，不增吞吐。
2. **v2 随并发单调上升**（28k → 80k，768 并发仍未饱和）。斜率来自 `open→ready` 那一个 RTT 屏障被并发填满，不是消息数变少。
3. **384 并发时 HTTP 直接失败**：`dial tcp 127.0.0.1:...: connectex: ... actively refused`，384 条并发连接超过默认 listen backlog（约 200）。这是 HTTP/1.1 的结构性上限，不是 connect 的缺陷；HTTP/2 多路复用不存在此问题。同期 NATS 档无异常，500 万条消息流过期间服务端订阅数保持 63→64。
4. **v3 的上界与 HTTP 重合**：地板在 192 并发以上平台化于 ~120k op/s，HTTP 约 130k。也就是说 v3 把 v2 从 52k 拉到 120k（×2.3，169 → 25 allocs），相对 HTTP 只是**追平**，不是反超。
5. **Q3 的实现约束**：任何 per-call SUB 都会把订阅数推到并发量级。若按 RFC 原文让请求头携带客户端生成的 cancel subject、服务端 dispatch 时订阅它，则每个一元调用在服务端多一条订阅，正是 ADR-028/029 禁止的形态（`max_subscriptions` 触顶后静默失效，并发越高越不生效）。保留取消只能走"服务端 ack 携带实例 token + 池化 `<prefix>.<instanceToken>.*.cancel`"，消息数变成 3，地板数字要相应上移。
6. **Q4 的代价可量化但仍需原型**：上表地板是"2 消息、1 RTT、零会话状态"的上界。真实的版本 3 要加取消 ack（3 消息）与 per-call 状态机，落点在这条线与 v2 之间，必须用 V2-P9 原型判定，不能用外推。

**口径与限制**：

- 单机 loopback，不含网络 RTT；HTTP 顺序档 6 次采样 69.0–130.6µs（1.9 倍波动，35KB/op 的 GC 压力所致），并行档约 ±5%。任何 5% 级别的差异在这台机器上不可信。
- HTTP 组客户端与服务端同进程、共用 24 线程；NATS 组服务端是独立进程（合计 48 线程可用）。NATS 侧可用 CPU 更多而仍然更慢，结论不会因此反转。
- HTTP 用 `MaxIdleConnsPerHost=1024` 的调优 transport；默认值 2 会严重串行化并发档。
- HTTP 为 HTTP/1.1，未测 HTTP/2 与 TLS。**以上是本机 CPU/loopback 成本，不是跨机器、跨网络或跨版本的承诺。**

**对 v0.3 的含义**：v3 的收益有量级依据（吞吐 ×2.3、分配约 1/7），但收益全部来自"去掉 `ready` 屏障"而非"打败 HTTP"；且它依赖"保留取消且不引入 per-call 订阅"这一形态。Q3/Q4 的裁决应在这个前提下做：评审里"2 消息 / ≤100µs"的门槛是在放弃取消的前提下测的，不能直接沿用。

### Q4 裁决（2026-12-02）：协议版本 3 硬切，不做兼容性设计

> **原型期编号（2026-12-05 注）**：本节与后续 Q3/Q4 小节里的 Q3（一元取消语义）、Q4（协议版本 3）是原型期编号，与「问题与裁决」登记表的 Q3（未知方法 StreamType）、Q4（Mount 动态注册）同名不同义。1.0 已由下方「Q4 补充」收口为唯一 v1，本节仅作历史记录。

**结论**：Unary v3 引入的协议版本 3 与 v2 **不互通、不双解析、不做能力协商**。v3 服务端对 `Connect-Protocol-Version != 3` 的 `open` 直接回 `Unimplemented`；v2 服务端对 v3 的 `open` 同样回 `Unimplemented`。本裁决取代 v0.2 第一阶段评审（2026-11-30；原文为外部归档，不随仓库分发）中 V2-P10 的"双解析路径 / 新旧互通测试"部分。

**理由**：

- 稳定（v1.0.0）之前不存在兼容性承诺，这是 P1-5 已定的事实；为不承诺的东西提前写兼容层，是把成本付在收益之前。
- 兼容设计会污染架构：每条解析路径、每种流型、每个错误码都要双份实现与双份测试矩阵。v3 的目标是把一元压到 1 个 RTT、3 条消息；双解析会把省下的复杂度从协议搬到实现里，净收益为负。
- 目前没有外部使用者，硬切的迁移成本接近零。

**后果**：

- `protocol.md` §13 只加一句"版本 3 硬切"，不建兼容矩阵（沿用 P1-5-E 的裁决）。
- V2-P10 规模从 ~400 行降到 ~250 行：去掉双解析与互通用例，只保留版本检查、文档更新与测试迁移。
- v3 发布时 v2 客户端必须同步升级；发布说明必须写明不互通（沿用 P1-5-G 的写法）。
- 回滚靠版本控制整体回退，不做运行期开关。feature flag 只存在于 V2-P9 原型，不进入发布路径。

**Q3 的状态**：见下一节。方向已定为 D′，待 V2-P9 实测确认。

### Q3 讨论材料：取消路径的放大维度（2026-12-02）

> **原型期编号（2026-12-05 注）**：这里的 Q3 指一元取消语义，与登记表的 Q3（未知方法 `Spec.StreamType`）不同义；结论以本文「Q3 补充」与 `protocol.md` §13.3 为准。

**性质**：Q3 的第二个独立维度，讨论材料，非裁决。第一个维度（正常成本，`N = 1/r`）见上一节；本节只讨论投递放大与攻击面，不改变协议、默认值或代码。

**两种形态的投递方式**：

| 路径 | 订阅方式 | 一条消息投给几个副本 |
|---|---|---|
| 请求 `<prefix>.<service>.<method>` | queue group | 1 |
| D′ 取消 `<prefix>.<service>._cancel.>` | 普通订阅（必须广播才能命中所属实例） | N |
| B 取消 `<prefix>.<instanceID>.cancel.<streamID>` | 普通订阅（每实例一条常数） | 1 |

取消是系统里唯一必须广播的流量。改 queue group 会让命中率降到 1/N、取消静默失效，所以 D′ 的 N 倍放大是设计固有的，不是配置项。

**ACL 挡不住**：subject 权限管“谁能发布到哪个子树”，但 cancel 子树必须对所有客户端开放写权限，否则取消功能不存在。所以 ACL 挡住外部人，挡不住“已授权客户端发一条、被复制 N 份”。NATS 没有 per-subject 速率限制。

**与取消率无关**：攻击者可以人为制造高取消率，所以“取消低频”在攻击场景下不成立。放大倍数只由 N 决定。

**量化**（假设单条 cancel 的接收 + 查表 ≈ 10µs，与 ack 消息同量级；待 V2-P9 实测）：

- 一条恶意 cancel → N 次 map 查找；
- 攻击者发 M 条/秒 → 每副本 M 条/秒，总计 N×M 次查找/秒；
- 对比：M 条普通请求/秒只由 1 个副本处理（queue group）。

**但危害有限**：

- 不是网络反射放大（NATS 不回打第三方），是服务端 CPU 放大；
- 攻击者必须能直连 NATS 并发消息——那时发普通请求同样构成 DoS，只是放大倍数是 1 而非 N；
- cancel handler 若只做 map 查找、未命中丢弃，单次成本极低。

**缓解（若采用 D′）**：

- cancel handler 必须 O(1)、无分配、不建 stream、不写指标；
- N 保持小（副本数是部署参数）；
- 有网关则在网关限流 `_cancel.>`；无网关（客户端直连）只能靠 handler 廉价与 N 小；
- 监控 cancel 速率（不得使用高基数标签）。

**结论**：放大是 ack 的第二个独立收益，且不随 r 变化。它只在 N 大到“一条 cancel 能被复制成有意义负载”时成立，通常 N ≥ 几十。D′ 以 N 倍放大换取无 ack，B 以 1 条固定消息换取无放大——同一枚硬币的两面。

**待确认**：

- ~~单条 cancel 的实测接收 + 查表成本~~ 已测：未命中 63–71 ns、命中约 60 ns、客户端 publish 184–367 ns，均 0 allocs，见「Q3 实测结论」；
- 部署的 N 上界；
- 是否有网关可限流 cancel subject。

### Q3 方向（2026-12-02）：按 D′ 推进

取消保留，采用 D′：客户端从 respInbox token 派生 cancel 键，服务端每实例订阅 `<prefix>.<service>._cancel.>` 一条常数订阅，无 ack，happy path 仍是 2 消息 / 1 RTT。

实现约束：单消息一元（原型期记为协议 v3，1.0 起即唯一的 v1）与取消共用同一条消费循环，响应按“该 token 上的终止消息”判定，而不是“第一条消息即响应”——后者会让加取消时返工 demux 与状态机。这条是 V2-P9 的实现目标；若 P9 实测的正常成本不优于 v2 的 1.6× 门槛，再回退本方向（门槛口径与结论见下文「Q3 实测结论」：通过）。

### Q3 补充（2026-12-02）：取消的寻址由「是否有每调用的请求方向通道」决定

**性质**：讨论材料，非裁决。记录一条结构性约束与由此产生的未来方向；不改变协议、默认值或代码。协议侧的对应描述在 `protocol.md` §13.3。

v2 的取消是帧（`Connect-Frame: cancel` 发到该调用的 `reqInbox`），v3 的取消是 subject。看起来是「v3 把取消从帧里拆了出去」，实际是 v3 为了省掉 `ready`，连带省掉了 `reqInbox`——而帧需要一条每调用、方向正确的通道。v3 请求里没有任何一条客户端可用的帧通道：方法 subject 是 queue group（只投一个副本，可能不是持有者），`respInbox` 服务端不订阅，`reqInbox` 不存在。

| 组合 | 取消寻址 | 建链往返 | 一条取消的投递数 |
|---|---|---|---|
| v2（现状） | `reqInbox` 上的 `cancel` 帧 | 2 RTT（`open` → `ready`） | 1（精确命中持有者） |
| v3（原型） | 服务级 `_cancel.>` 订阅 | 1 RTT | 该服务的副本数 N |
| v3 复用帧 | 需要每调用 `reqInbox` | 退回 2 RTT | 1 |

**结论**：帧 + 扇出 1 + 1 RTT 不存在。客户端在收到响应前不知道哪个副本持有该调用，要么事先问一次（`ready` 或 ack，多一次往返），要么广播（扇出 N）。所以「v3 复用 `cancel` 帧」等价于放弃 1 RTT；而「沿用 `cancel` 帧名但发到 subject」只是命名，代价是 handler 必须走 header canonicalize 与 `parseFrame` 的分配路径，直接违反本节前面写下的「O(1)、无分配」缓解条件。

**未来方向（未定）**：

1. 若愿意付一次 ack，可把取消收回帧形态、扇出回到 1。它与 v2 的差别是用 ack 替代 `ready`，而不是复用 `reqInbox`。
2. 若坚持「取消必须是帧」，唯一自洽形态是请求携带 `Connect-Cancel-Subject`、服务端按调用订阅——ADR-028/029 明确排除的每调用订阅，订阅数随并发增长，不采纳。
3. 控制指令单独设一个 subject 根：触发条件是**出现第二条控制消息且写者不同**（服务端 → 客户端 ack、服务端主动 drain、真正的 credit 控制），或部署明确要求「开放整个服务数据子树、仅禁止控制写入」。若真要做，控制 subject 必须保留 service token（`<ctl>.<service>.cancel.<id>`），否则一条 cancel 会投给该 prefix 下所有服务的所有副本，把 Q3 的 N 倍放大变成「服务数 × 副本数」倍。

**`$` 前缀（实测，in-process server + JetStream）**：

- `$` 只在**首个 token** 构成保留命名空间；`<prefix>.<service>.$cancel.<id>` 里的 `$` 是普通 token，投递行为与 `_cancel` 完全相同。ACL 里的 `$>` 也只匹配首 token 为 `$` 的 subject，不会因此更安全或更危险。
- JetStream 接受 `$connect.rpc.>` 与 `connect.rpc.$cancel.>` 作为 stream subject；拒绝 `$SYS.>` / `$JS.>`（`overlap with system api`）。也就是说 `$` 既不自动隔离也不自动被拒，只是把自有命名空间放进服务器的保留区，而那块区域会随服务器特性扩张（`$SYS`、`$JS`、`$KV`、`$OBJ`）。
- 因此保留 token 沿用 NATS 对客户端保留空间的既有惯例（`_INBOX`），即 `_cancel`。

**已实测的结构事实（in-process）**：精确订阅 `…_cancel` 与通配 `…_cancel.>` 互不投递；方法名恰好为 `_cancel` 的方法与取消 subject 不会互相投递。因此「需要更硬的保留标记以防撞车」这一理由不成立，选择只关乎可读性。常驻测试见 `TestCancelSubjectDoesNotOverlapMethodSubjects`。

**落地（V2-P10-D）**：真正会被取消子树吞掉的是 `_cancel/<子路径>` 这种带斜杠的方法名，其 subject 形如 `<prefix>.<service>._cancel.status`，与取消广播同形。版本 3 的 `Mount` 以 `InvalidArgument` 拒绝它，版本 2 不做限制；名字恰好为 `_cancel` 的方法两侧都合法（`TestMountReservesTheCancelSubtree`）。proto 层构不成边界：`protoc` 接受首下划线标识符，`buf lint` 的 STANDARD 规则只是报错，手写 `connect.Spec` 可以完全绕过，所以校验只能在 `Mount`。

### Q3 实测结论（V2-P9-D，2026-12-02）：门槛按并发口径判定，通过

**性质**：证据 + 口径记录。本节把「1.6× 门槛」落成可复现的定义（此前它只出现在 Q3 方向那一段，没有说明指标与拓扑），并记录 V2-P9 原型的实测。不改变默认值：版本 3 仍是默认关闭的原型。

> 1.0 的注记：本节记录的是原型期的「版本 3」编号。1.0.0 合并后，同一形态就是唯一的 v1 单消息一元，本节的消息数、延迟与吞吐数字与结论不变；「版本 3」只是当时的编号，不是另一条共存协议。

**环境**：独立进程 `nats-server` 2.16.0-dev（`nats://127.0.0.1:4222`，`-m 8222 -js`）、Windows loopback、i7-13700F（24 线程）、Go 1.27.4。客户端在测试进程内、服务端在另一个进程；两条连接（server / client），与两进程部署一致。

**复现**：

```sh
CONNECTNATS_BENCH_URL='nats://127.0.0.1:4222' \
  go test -run '^$' -bench 'BenchmarkUnary(V3)?External$' -benchtime=3000x -count=6 .

CONNECTNATS_BENCH_URL='nats://127.0.0.1:4222' CONNECTNATS_BENCH_PARALLELISM=8 \
  go test -run '^$' -bench 'BenchmarkUnary(V3)?ExternalParallel$' -benchtime=2s -count=2 .

go test -run '^$' -bench 'BenchmarkCancelPublish|BenchmarkCancelDispatchMiss' -count=3 .
```

**每调用消息数**（`varz` 的 `out_msgs` 增量 ÷ 2000 次调用；代理自己数，与机器无关）：

| 实现 | 增量 | 每调用 |
|---|---|---|
| v2 | 10005 | **5.00** |
| v3 | 4002 | **2.00** |

比值 **2.50×**。两次独立测量（10005/4002 与更早的 10005/4002）一致。

**顺序延迟**（双连接，6×3000x，取中位）：

| 实现 | 本次（µs） | 分配 | 字节/op |
|---|---|---|---|
| v2 | 121.3–146.3，中位 **125.7** | 174 allocs | 15.2 KB |
| v3 | 93.2–107.3，中位 **96.5** | 72 allocs | 5.8 KB |

比值 **1.30×**；更早一次同拓扑测量是 166.6 / 141.6 → **1.18×**。两个会话之间 v2 的绝对值漂移约 25%，所以顺序档只记「1.18–1.30×，不回归」，不记 5% 级差异。

**饱和吞吐**（双连接，`ns/op` 为吞吐倒数，2s×2）：

| goroutine | v2（µs/op） | v3（µs/op） | 比值 |
|---:|---|---|---|
| 24 | 45.8 / 63.2（首样本含预热） | 16.0 / 17.7 | 2.6–3.6（噪声大，不作为判据） |
| 96 | 25.3 / 27.3 | 11.1 / 11.8 | **2.2–2.3×** |
| 192 | 18.9 / 19.5 | 10.0 / 10.0 | **1.9–2.0×** |
| 384 | 16.1 / 16.5 | 8.3 / 8.5 | **1.9–2.0×** |

判据取 96–384 goroutine 区间：**2.0–2.3×**。

**取消路径**（in-process，0 allocs/op）：

| 探针 | 成本 |
|---|---|
| 客户端发一条 cancel（无 reply） | 184–367 ns（`BenchmarkCancelPublish`） |
| 未持有该调用的副本（map 未命中） | 63–71 ns（`BenchmarkCancelDispatchMiss`） |
| 持有该调用的副本（命中 + `cancel()`） | 约 60 ns（早期探针，未入库） |

**门槛口径（本节记录的定义）**：

1. **主判据：每调用消息数 ≥ 1.6×**。这是协议改动直接决定的量，由代理硬计数，不受主机噪声影响。实测 2.50×。
2. **辅判据：饱和吞吐 ≥ 1.6×**（96–384 goroutine）。这是部署形态关心的量。实测 2.0–2.3×。
3. **约束：顺序延迟不得回归**。实测 1.18–1.30×，即更快；记为下限，不用它判通过。

**结论**：三条全部满足，D′（保留取消、无 ack、服务级 `_cancel.>` 订阅）不回退。单次调用只快 18–30%，v3 的价值主要在并发吞吐与每调用成本；这一点必须和「v3 相对 HTTP 只是追平」的既有结论一起读（见「Q3/Q4 前置实测」）。

**限制**：

- 单机 loopback，不含网络 RTT。**以上是本机 CPU/loopback 成本，不是跨机器、跨网络或跨版本的承诺。**
- 顺序档在本机漂移 1.18–1.30×，吞吐档约 ±5%；任何小于该幅度的差异不作结论。
- 进程内单连接拓扑只用于分配对比（198 → 83 allocs、18.1 → 6.7 KB）；它让客户端与服务端共用一条连接，不对应部署，不作为延迟或吞吐证据。
- 版本 3 的取消按「服务副本数 N」扇出；N 是部署参数，本节没有测 N 的上界。

### Q3 补充：取消的可信边界（V2-P11-D，2026-12-02）

**性质**：安全语义记录，不改线协议、默认值或代码。结论是「v3 的取消 subject 不绑定调用者身份，有效边界只有 NATS 账号与 ACL」，以及由此得到的部署约束。协议侧摘要见 `protocol.md` §13.1。

**为什么 v3 比 v2 更容易被冒名取消**：

| | 取消目标 | 目标从哪里来 | 谁能知道它 |
|---|---|---|---|
| v2 | `<inboxPrefix>.<instanceToken>.<routeToken>.req` 上的 `cancel` 帧 | 服务端生成 `routeToken`，只写进 `ready` | 只有订阅了该调用 `respInbox` 的一方；`ready` 不会经过服务 subject |
| v3 | `<prefix>.<service>._cancel.<streamID>` | 客户端从自己 `respInbox` 的 token 派生，而 `respInbox` 就是请求的 `Reply` | 同一账号内任何能订阅服务 subject 的客户端（含 `>` 通配）都能读到 `Reply` |

也就是说，v2 的取消键是「服务端通过私有回执交给调用者的秘密」，v3 的取消键是「随请求一起广播的公开信息」。这不是编码问题：v3 为了省掉 `ready`，也就没有了一条只给调用者本人的下行通道，任何由客户端生成、随请求发送的 token 都对旁观者同样可见。

**三个实现层事实**：

1. `_cancel.>` 是普通订阅（不是 queue group），且必须对调用方开放写权限，否则取消功能不存在；广播不区分发布者，也没有 ack。
2. `dispatchCancel` 只用 `streamID` 查 `cancelRoutes`，不校验 subject 里的服务 token；`cancelRoutes` 按实例共享，所以同一连接挂载多个服务时，向服务 A 的取消子树发布可以命中服务 B 的调用。
3. 取消只在调用仍存活时生效（`!sent && !aborted`）；响应发出之后到达的取消被丢弃。暴露窗口就是调用持续时间。

**攻击者需要什么**：能连上同一个 NATS 服务器、能 subscribe 服务 subject（读到 `Reply`）、能 publish `_cancel.>`。不需要猜 `streamID`——请求的 `Reply` 直接把它交出来，暴破从来不是路径；也不需要知道哪个副本持有调用，广播会到达所有副本。

> 2026-12-07 更正：这段话原先写「nuid 的随机前缀约 96 位，暴破不可行，观察才是路径」。核对 `nuid@v1.0.1` 后，前缀的实际熵约 71 bit，且同一进程的 ID 共享前缀、序列按固定步长递增，所以「观察」不只是看到自己的 `Reply`，合法调用者从两条自己的流就能推出别人的 token。ADR-036 已把所有路由标识改成 `crypto/rand.Text()`，这条推算路径随之消失；但本节的结论不变——取消不绑定调用者身份，能看到 `Reply` 就能重放，真正的边界仍然是账号与 ACL。

**影响**：服务端的 handler 被中止，这次调用在服务端指标里记为 `Canceled`。**受害者客户端收不到任何消息**：对端取消不发响应（v2 与 v3 都是这个约定，理由是正常取消时调用者本地已经结束，`server_stream.go` 的注释就是「the client is gone」）。v2 里这个假设基本成立——取消目标只经 `ready` 交给调用者，旁观者拿不到 `routeToken`；v3 里取消键随请求广播，假设可能不成立，于是被冒名取消的一方只能等自己的 deadline，没有 deadline 就一直等。重复发送不改变结果（首次之后幂等），但每条仍会被所有副本各处理一次，放大只体现在 CPU。除「工作被中断」外不泄露内容：取消消息不读 body，服务端也不回任何东西。

**实测（临时探针，未入库）**：第二条连接不持有任何调用，向服务 A 的取消子树发布 `<prefix>.acme.a.v1.A._cancel.<服务 B 调用的 streamID>`——B 的 handler 立即停止、`StreamEnded` 记为 `Canceled`，而 B 的客户端一秒后仍在等待。这同时确认了两件事：取消 subject 的写权限确实可以跨服务使用，且第三方取消不会给受害者任何信号。

**边界与缓解**：

- **唯一有效的边界是 NATS 账号/权限**。把互不信任的调用方放进不同账号（account import/export）；或同一账号内收窄到「调用方只允许 publish 方法 subject，subscribe 仅限自己的 `_INBOX.<自己的 token>.>`」。后者正好切断「读 `Reply`」这一步。如果 ACL 已经允许调用方 `subscribe: <prefix>.>`（或 `_INBOX.>`），冒名取消就是可达的。
- 若调用方直连 NATS 且共用账号，协议层与 ACL 都无法区分「谁发的取消」：默认投递不携带发布者身份，订阅回调拿不到发送方账号或用户。
- 网关限流 `_cancel.>`；否则只能依赖 handler 的 O(1) 成本与较小的 N（见「Q3 讨论材料」）。
- 监控取消速率，标签保持低基数。

**未来可评估（未实现）**：如果部署确实是多租户共用一个账号，可以把调用者身份放进取消 subject（`<prefix>.<service>._cancel.<caller>.<streamID>`），由 ACL 限制每个调用者只能写自己的 `<caller>` 段；请求带一个 `Connect-Caller` 头，服务端据此建立 subject，写错只会让自己的取消失效，不会削弱别人的边界。代价是多一个头、多一个部署前提（每个调用方一个独立 NATS 用户），并与「不加版本位、不做能力协商」的极简取向有张力，暂不实现。

**部署前提（2026-12-02 确认）**：

- 一个应用一套独立 NATS 账号，不同应用之间账号隔离；同一账号内的调用方视为互信，不承载互不信任的租户。
- 客户端 ACL 已收窄：调用方只 publish 方法 subject 与 `_cancel.>`，subscribe 仅限自己的 `<inboxPrefix>.<自己的 token>.*.resp`。

在这两条前提下，冒名取消不构成可达路径：同账号内的其他调用方看不到请求的 `Reply`（subscribe 被 ACL 挡住），跨账号又根本发不进来。残余风险只剩「同应用内被攻陷的客户端」与「账号凭据泄露」——这两者已经在信任边界之内，不是这一层能解决的问题。

**待确认**：是否有网关可限流 `_cancel.>`（只影响扇出放大的上限，不影响上面的结论）。

### V2-P1-5 兼容矩阵：待裁决项（2026-12-02）

先把待裁决的口径记在这里，再动手改代码或文档正文；未收到明确指令前不改线协议、不改错误码。每项裁决后把状态改为「已裁决」，并在文末「裁决记录」写结论。

**已定事实（不需要再裁决）**

| 事实 | 证据 |
|---|---|
| 原型期编号：v2 服务端对 `Connect-Protocol-Version != 2` 的 `open` 回 `Unimplemented`，该检查早于其他所有 header；v2 已忽略 `Connect-Request-Subject`。**1.0 收口后版本号为 1（`header.go:54`），检查逻辑不变** | `wire.go:216-235`；`TestServerRejectsVersionOneOpen`（`server_pool_test.go:266`）刻意从旧版 `open` 中删掉 request subject，以证明版本检查在前 |
| v0.1.0 服务端对 `version != 1` 的 `open` 同样回 `Unimplemented`，也早于它对 `Connect-Request-Subject` 的必需检查（step 7） | `git show 611766f:wire.go` 的 `openPolicy.validateOpen`：版本在 step 3（`:171`），request subject 在 step 7（`:214-219`）。该 tag 已于 2026-12-02 删除，提交仍在 `main` 历史里 |
| 未知 `Connect-Frame` → `Internal`；`end` 的未知 JSON 字段忽略 | `protocol.md` §13 第 3、5 条；`TestEndStreamUnknownFields`（`status_test.go:119`） |
| 不做能力协商、双版本并行或 per-call 订阅兼容路径 | 上方「v0.2 范围裁决（2026-12-01）」；ADR-029 |

由此可得：**v1 客户端 → v2 服务端、v2 客户端 → v1 服务端都停在版本检查，终止码都是 `Unimplemented`**，与 reqInbox 形态无关。该结论只作事实记录，不再作为验收项（见下方 2026-12-02 裁决）。

**裁决（2026-12-02，Q8-A）**：当前没有生产使用，v0.1 与 v0.2 之间不存在需要处理的互通问题；**发布 v1.0.0 之前不考虑兼容性**——不维护双版本、不做能力协商、不承诺跨版本互通、不提供兼容矩阵。版本号只保留「快速失败」作用：任何非 `1` 的 `Connect-Protocol-Version` 在 `open` 处以 `Unimplemented` 拒绝（`wire.go:227`；原裁决写作「非 2」，1.0 收口后为 1，见「Q4 补充」），不需要为历史形态构造实现或测试。

#### P1-5-A 互通测试的边界 — 已裁决（不做）

- 结论：不引入 v0.1.0、不用 raw 帧模拟 v1、不做新旧互通测试。
- 理由：见上方裁决；v1.0.0 之前不存在兼容性承诺，跨版本行为只需要「拒绝」这一条，已由 `wire.go` 的版本检查与 `TestServerRejectsVersionOneOpen` 覆盖。
- 影响：矩阵中的「v2 → v1」一格从验收项移除，文档不再声称「源码推出、未自动化」。

#### P1-5-B `ready` 版本不匹配的错误码 — 已裁决

- 问题：客户端收到 `ready` 且 `Connect-Protocol-Version` 与 2 不符时，应回 `Internal` 还是 `Unimplemented`？
- 证据：现为 `Internal`（`"server speaks version %d, want %d"`，`wire.go:399-408`）；`open` 方向同性质却是 `Unimplemented`（`wire.go:226-235`）；`protocol.md` §12.5 错误映射表**没有**这一行，即当前行为尚未在协议文档固化。
- 选项：
  - (a) 保持 `Internal`，补 §12.5 一行与一个客户端用例，并把「`ready` 是服务端对本客户端的回应，版本不符属于对端实现错误」写进 §13；
  - (b) 改为 `Unimplemented`，与服务端对称，客户端可据此区分「服务端太新/太旧」；代价是在 v0.2 内改变一条已实现路径的终止码，并同步 §12.5、§14 与 CHANGELOG。
- 倾向：(a)。`Internal` 与 §5.1 中「`ready` 缺必需 header → `Internal`」的既有口径一致；客户端侧的 `Unimplemented` 通常表示「该 RPC 未实现」，与「方法不存在」混淆。
- 注：本项是错误码语义，不属于跨版本兼容，不受 2026-12-02 裁决影响。
- 裁决（2026-12-02）：按 (a)。保持 `Internal`，`protocol.md` §12.5 增加「缺失接受 / 不可解析或不等于 `2` → `Internal`」两行，§13 写明「对端已回应本次调用」，并新增 `TestValidateReadyProtocolVersion` 覆盖 `2`/`3`/`1`/不可解析/缺失。不改线协议行为。
- 状态：已裁决。

#### P1-5-C `ready` 的版本 header 是否强制 — 已裁决

- 问题：`Connect-Protocol-Version` 在 `ready` 上缺失时，客户端继续接受还是拒绝？
- 证据：现在接受（只有 `ok && version != protocolVersion` 才报错，`wire.go:399-401`）；`protocol.md` §5.1 表格把 `ready` 标为「可选」，`open` 标为必需（缺失 → `InvalidArgument`，`wire.go:219-225`）。
- 选项：
  - (a) 维持可选，在 §13 写明理由；
  - (b) 改为必需，更严格，但按 §13 第 1 条属破坏性变更，必须升版本号。
- 倾向：(a)。v0.2 不再改线协议；不对称有依据——客户端在 `open` 里已声明自己的版本，`ready` 的版本是回执而非协商输入。
- 注：本项是协议严格性，不属于跨版本兼容；1.0.0 前收紧也没有兼容成本，但仍是线协议行为变化，需要与 B 一起定。
- 裁决（2026-12-02）：按 (a)。维持可选；`protocol.md` §13 写明「客户端已在 `open` 声明版本，`ready` 的版本是回执而非协商输入」。不升版本、不改校验。
- 状态：已裁决。

#### P1-5-D 未知 `Connect-*` header 的容忍是否要测试 — 待裁决

- 问题：§13 第 2 条要求接收方 MUST 忽略未知 `Connect-*` header，要不要补用例？
- 证据：仓库里没有注入未知 `Connect-*` header 的测试（`end` 的未知字段有 `TestEndStreamUnknownFields`）；`parseFrame` 只读所需 header，不维护白名单，所以「忽略」是结构性的，但没有测试证明。
- 选项：
  - (a) 补表驱动用例：`open`/`ready`/`msg`/`headers` 各注入一个未知 `Connect-*`，断言调用照常完成；
  - (b) 不补，只在 §14 检查清单登记「代码审查结论」。
- 倾向：改为 (b)。按 2026-12-02 裁决，未知 header 的容忍属于前向兼容，不在 v1.0.0 前的验收范围；规则保留为实现约束，不补测试。若以后要把它纳入发布证据，再补这 40 行。
- 裁决（2026-12-02）：按 (b)。不补注入用例；`parseFrame` 只读所需 header 的结构性保证保留，§13 第 2 条的 MUST 继续作为实现约束。
- 状态：已裁决（不做）。

#### P1-5-E 矩阵表放在哪 — 已裁决（随 A 关闭）

- 结论：不建兼容矩阵，也不新建 `docs/compatibility.md`；`protocol.md` §13 只保留一段版本策略说明。
- 理由：矩阵的唯一用途是描述跨版本行为，而 v1.0.0 之前不存在兼容性承诺（2026-12-02 裁决）。

#### P1-5-F 矩阵覆盖范围 — 已裁决（随 A 关闭）

- 结论：不做矩阵。需要覆盖的行为只有一条：非 `2` 的 `open` → `Unimplemented`，已有 `TestServerRejectsVersionOneOpen` 与 `wire_test.go` 的 `unsupported version` 用例；未来版本号走同一路径，不需要为每个版本列格。
- 影响：`v2 客户端 → v3 服务端` 不再作为矩阵的一格；它的终止码由 B 单独裁决。

#### P1-5-G 升级说明的形态 — 已裁决

- 结论：复用 `CHANGELOG.md` 的「升级说明（v0.1 → v0.2，破坏性）」事实陈述，补一句「v1.0.0 之前不承诺跨版本兼容，也不提供兼容矩阵」；不新建发布说明模板。

#### 裁决记录

- **2026-12-02，Q8-A/E/F/G**：当前无生产使用，v0.1 与 v0.2 之间不存在互通问题；发布 v1.0.0 之前不考虑兼容性。据此：A 不做互通测试；E/F 不做兼容矩阵、不新建文件；G 复用 CHANGELOG 的升级说明。版本号只用于快速失败：非 `2` 的 `open` → `Unimplemented`（已有测试）。影响：`docs/protocol.md` §13 增加版本策略一段，`CHANGELOG.md` 升级说明补一句，`docs/development-plan.md` 的 V2-P1-5 收敛为「版本策略说明」。
- **2026-12-02，Q8-B/C/D**：B 按 (a) 保持 `Internal`，补 `protocol.md` §12.5 两行与 `TestValidateReadyProtocolVersion`（`2` 与缺失接受；`3`/`1`/不可解析 → `Internal`）；C 维持 `ready` 的版本 header 可选，理由写进 §13；D 按 (b) 不补未知 header 测试。三项均不改线协议行为。

### V2-P1-4 范围裁决（2026-12-02）

**结论**：本轮只做单节点可复现的故障注入与夜间长稳；hub/leaf 拓扑测试搁置，等具备独立环境后再补。

- **纳入**：服务端在 `ready` 前消失（客户端只能靠保活超时得到 `Unavailable`）、业务提交后实例失联（调用方只见 `Unavailable`）、`CONNECTNATS_SOAK_DURATION` 控制的 1 小时夜间长稳。
- **搁置**：route/leaf 断开、网络延迟/分区的拓扑复现。理由：当前没有可用的外部 hub/leaf 环境。进程内拓扑的可行性已用一次性探针验证（route/leaf 均能在 0.3s 内建链并跨节点投递），但不纳入本轮验收。
- **不新增**：整机重启、滚动重启重试、版本不一致已有等价证据（`reconnect_test.go`、`shutdown_test.go`、`TestServerRejectsVersionOneOpen`、`TestValidateReadyProtocolVersion`）。
- **影响**：`docs/v0.2-gap-analysis.md` §9.4、`docs/development-plan.md` 的 V2-P1-4、`docs/design.md` §8.4、`.github/workflows/nightly.yml`。

### V2 发布验证裁决（2026-12-02）

**结论**：CI 与 nightly 的配置/运行任务搁置；`v0.2.0` 的 tag、Release 与「CI 全绿」类门禁一并暂停，直到明确解除。

- **当时现状（2026-12-02 早）**：仓库没有 remote，`ci` 与 `nightly` 从未运行；本机 `-race` 因 zig 链接缺少 `synchronization` 动态库不可用，竞态证据只能由 CI 提供。
- **更新（2026-12-02 晚）**：remote 已配置为 `github.com/chenjpu/connectnats`，首次 `ci` 全绿（run `46794608389`，含 `-race`）。`nightly`、跨节点自动化与发布动作仍搁置，本条裁决其余部分不变。
- **保留**：本地门禁（`gofmt`、`go vet`、`go test`、`golangci-lint`）仍是每次提交的准入条件。真实 3 节点集群的 Q5b 验收已手工跑过（2026-12-02：5000 次跨节点 unary、512 并发时订阅足迹为常数），但未纳入自动化。
- **未覆盖**：`-race`、nightly soak（1 小时）、nightly 集群任务、发布动作。
- **2026-12-08 更正**：本机 cgo 工具链已从 zig 换成 MinGW-W64 gcc（`go env CC` = `gcc` 16.2.0），「本机 `-race` 不可用、竞态证据只能由 CI 提供」不再成立——Windows 原生 `go test -race -count=1 ./...` 已能跑通（含竞态检测器对故意写出的数据竞争正常报警）。验收口径不变：仍以 WSL2/CI 的 linux/amd64 为准，因为 `internal/testgate` 的 fd 检查只在 Linux 生效（`dev-environment.md` §2、§5）。
- **影响**：`docs/v1.0-release-checklist.md` 第 2、3 节标记搁置；不创建 `v0.2.0` tag，不写发布日期。

### Q8 micro（`$SRV`）兼容裁决（2026-12-02）

> **2026-12-02 追加裁决**：本节初裁的「1.0 不实现、1.0 之后交付」已推翻。micro 适配器**计入 1.0.0**，作为 opt-in 能力随 1.0.0 交付，默认关闭。下方「不纳入 1.0 的原因」保留为当时的论证，不再是当前口径；当前口径见本节末尾「计入 1.0.0」。

**结论**：1.0 不实现 NATS micro 兼容；记录为 1.0 之后的可选能力，以 opt-in 适配器交付。规范口径确认为 `nats.go/micro` 的 `$SRV.PING` / `$SRV.INFO` / `$SRV.STATS` JSON 协议（`io.nats.micro.v1.*_response`），不是 NATS Server 的 `/varz`、`/connz`，也不是 OTel 指标。

- **不纳入 1.0 的原因**：
  - `$SRV` 位于独立命名空间，不改变 `<prefix>.<service>.<method>` 数据面；1.0 冻结后再加不破坏 v1 wire 契约，晚做不欠技术债。
  - micro 的 endpoint 统计是单请求单响应模型；四类流里 client-stream / bidi 的“一条请求”口径（一条流还是一条消息、处理时间如何累计）需要先定死，属于新的冻结面。
  - 每个实例必须对 `$SRV.PING|INFO|STATS` 及其 `<name>`、`<name>.<id>` 变体应答，且**不能**走 queue group；这会增加订阅足迹、`Shutdown` 清理和 `subscribe` 权限白名单（`$SRV.>`），与 ADR-028/029 的足迹结论需要一起重新验收。
  - 当前 1.0 正在收口“唯一 v1”（V2-P12 C1–C5），不宜同时冻结第二个外部 schema。
- **1.0 之后的建议形态**：
  - 新增 opt-in 选项（如 `WithMicroDiscovery(...)`），默认关闭；关闭时零订阅、零行为变化。
  - 复用现有 `Metrics` 回调作为唯一计数源，不引入第二套计数器。
  - 只承诺发现（`PING`/`INFO`）与可映射统计（每 endpoint 请求数、错误数、总处理时长）；流式按“一条流 = 一次请求”计数，并在文档中写明裁剪。
  - `ServiceID` 复用 Mount 的实例 token；`name` / `version` / `metadata` 显式配置，不推断。
- **待确认（进入实现任务前）**：
  1. 所有 Mount 服务都发布，还是由选项逐个服务选择；
  2. streaming 的 `num_requests` 与 `processing_time` 口径；
  3. `$SRV.>` 的订阅权限如何写进部署前提（只影响 subscribe 白名单）。
- **影响**：`docs/design.md` §1.3 保持非目标、§13.4 作为后续扩展；本轮不新增任何 `$SRV` 订阅、选项或测试。实现前的设计草案见 [`micro-adapter.md`](micro-adapter.md)。（其中「1.0 的 README / CHANGELOG 不宣称 micro 支持」已由下文「计入 1.0.0」取代。）
- **实现（2026-12-02）**：`WithMicroDiscovery` 已按 `micro-adapter.md` §10 的裁决落地，默认关闭；关闭时订阅足迹不变，启用时每个 `Service` 恰好 +1 条 `$SRV.>` 订阅（`SubscriptionCount` 同步）。统计复用 `Metrics.StreamEnded` 并与用户回调组合；服务端需要 `subscribe: $SRV.>` 与应答发布权限（`publish: _INBOX.>` 或 `allow_responses`），这一条在 ACL 用例落地时修正。提交为 V2-P13-A..D（`0344c50`、`07ad26c`、`66f7955` 与本条所在提交）。
- **计入 1.0.0（2026-12-02 追加裁决）**：micro 适配器作为 1.0.0 的 opt-in 能力交付，`WithMicroDiscovery` 默认关闭。推翻初裁的理由：
  - `$SRV` 在独立命名空间，数据面仍是 `<prefix>.<service>.<method>`，v1 线协议、`Connect-Protocol-Version: 1` 与四种流型都不变；`protocol.md` 无需改动。
  - 统计复用 `Metrics.StreamEnded`，没有第二套计数器，也没有高基数标签；每条流只在 `StreamEnded` 上按 procedure 累加一次。
  - 订阅足迹增量固定为每 `Service` +1（`2S+1 → 2S+2`），与并发无关，已由 `TestMicro*` 与 `Service.SubscriptionCount()` 验收；`Shutdown` 归零。
  - 四项冻结口径（发布全部 `Mount` 服务、一条流 = 一次请求、`subscribe: $SRV.>` 加应答发布权限、`Version` 必填、`Internal` 计入错误）在实现前已经定死，没有把待定项带进 1.0.0。
- **因此**：`CHANGELOG.md` 的 `[0.9.0]（未发布）/ 新增`（预览期标题，1.0.0 时改名）与 README 明确记录 micro 能力，并写清默认关闭、`subscribe: $SRV.>` 前提与 `Version` 必填；发布清单 §1 增加对应证据行。若 1.0.0 之后要扩展口径（例如 client-stream / bidi 的独立计数语义、按服务开关发布），按 v2.x 兼容规则处理，不在 1.0.x 内改。
- **发布名推导（2026-12-02 裁决）**：`$SRV` 发布名默认取 service token（proto 的 package + service）并把 `.` 换成 `-`，`/acme.files.v1.FileService/Put` 发布为 `acme-files-v1-FileService`；`MicroServiceInfo.Name` 可覆写，用于缩短或消歧。初版要求发布名本身是单 token，但生成代码的 service token 恒含 `.`，等于适配器对标准 protobuf 服务不可用——实测 `Mount` 直接返回 `InvalidArgument`，属于「发布了但用不了」。推导后仍强制单 token 与 Mount 内唯一：两个 token 归一化到同一个发布名（`a.b.Svc` 与 `a-b.Svc`）时 `Mount` 返回 `InvalidArgument`，因为 `$SRV.PING.<name>` 只能有一个应答，否则监控会把两个实现当成同一服务的两条记录。这是放宽输入校验，不改线协议、不改默认值；`TestMicroDerivesDashedServiceName`、`TestMicroRejectsDuplicatePublishedName`、`TestMicroRenamesService` 覆盖。

### Q4 补充（2026-12-02）：版本号收回为唯一的 1，1.0.0 冻结

**结论**：supersede Q4 裁决里「版本 3 与版本 2 并存、互不互通」的前提。1.0.0 只有一条线协议：一元走单消息，流式走帧，两者都声明 `Connect-Protocol-Version: 1`。不存在版本 2 与版本 3 的区分，也不存在需要互通的两种形态。

**理由**：

- Q4 的「硬切」解决的是「两套一元形态如何共存」，但共存本身没有必要：0.x 没有外部使用者，1.0.0 又是第一份冻结规范，可以直接把两套形态合并成一套，而不是为它们维护版本号与互不互通规则。
- 版本号描述的是线协议版本，不是「我们做过几次原型」。把原型期的编号留在规范里，会让 1.0 的读者以为存在 v2 客户端或 v3 客户端需要兼容。
- 合并后只剩一个判别式（有 `Connect-Frame` 即帧，没有即单消息），协议文档、测试与运维前提都少一层分支。

**后果**：

- `protocolVersion = 1`；`WithProtocolVersion3` 删除；帧式一元的入口、测试开关与 `2`/`3` 字面量一并删除，源码里的 `v3_*` 改名为 `unary_*`。
- `protocol.md` §13 按唯一 v1 重写：§13.1 两种形态与判别、§13.2 单消息处理顺序、§13.3 取消寻址与可信边界、§13.4 与 1.0 前形态的关系、§13.5 兼容性规则。
- 兼容性从 1.0.0 起才存在：1.x 只发布兼容变更；真正出现不兼容需求时再定义 v2 的内容与策略，不预埋双版本代码。
- Q4 原文保留为历史记录，本节取代其「版本 3 与版本 2 并存」的部分；Q3 各节里的「版本 3」同样只是原型期编号。

### nightly 集群证据裁决（2026-12-02）：自包含 3 节点，不依赖外部 secrets

**结论**：nightly 的 `cluster` job 在 runner 内用 `nats:2` 容器起 3 个 route 互联的节点，测试连接发布到宿主机的 4225/4226/4227。`CONNECTNATS_CLUSTER_URL` 仍可由 secret 覆盖，用于指向真实部署。

**为什么不是 `services:`**（2026-12-02 修正）：最初写成 `services` 加 `options: --cluster ...`，并以为 `options` 会追加在镜像名之后成为容器参数。查 runner 源码（`DockerCommandManager.DockerCreate`）后否证：`ContainerCreateOptions` 被放在镜像名**之前**，是 `docker create` 的 flag，`--cluster` 会被 docker 当作未知 flag 直接失败。`services` 也没有 `command` 键。改为挂载配置文件同样不可行——service container 在 `actions/checkout` 之前启动，仓库里的配置那时还不存在，docker 会把不存在的文件路径创建成目录。所以节点改在 checkout 之后用一条 `docker run` 步骤启动，参数语义与本地完全一致。

**理由**：

- 外部集群不可控：secret 缺失、过期或指向旧部署时，job 要么假绿，要么只能红着等环境，两种都不产生证据。
- 自包含把「跨节点验收」变成每次运行都成立的事实；`CONNECTNATS_REQUIRE_CLUSTER=1` 让用例拒绝 skip，部署没起来就是失败。
- 成本是三个轻量容器加一次镜像拉取，远低于维护一套常驻集群。

**边界**：单机多进程，有 route，没有 WAN 延迟与网络分区。它能证明路由转发、queue group、兴趣传播与池化订阅，不证明跨机器性能与分区行为；文档与 Release notes 必须保持这一区分。

**后果**：

- `nightly.yml` 不再依赖 `CONNECTNATS_CLUSTER_*` 才能产生正向证据；secrets 降级为覆盖项。
- 发布清单 §2 的跨节点行改为「单机 3 节点」口径，跨机器仍标记未验证。
- 首次真实运行（run `46804079478`）暴露两处只能靠运行发现的问题：`services.options` 是 `docker create` 的 flag 而非容器参数；varz 的 JSON 是带空格的，正则 `"routes":` 匹配不到。前者改为 `docker run`，后者改用 `python3` 解析。
- 该文件本身被 push 修改时也触发一次完整运行：`workflow_dispatch` 需要 token，而当日 03:17 UTC 的计划运行没有产生，没有这条路径就无法验证 workflow 改动。代价是每次改这个文件多一次 1 小时运行。

### 备份裁决（2026-12-02）：依赖 GitHub remote，不做异地 bundle

**结论**：取消 V2-P14-A 的异地备份任务。仓库以 GitHub 上的 `origin` 为唯一远端副本，另加本机完整历史；不再维护仓库外的 bundle。

**理由**：

- 原任务要防的是「整机故障导致历史归零」。remote 接通后，本机与 GitHub 已是两个故障域，这个风险已被覆盖。
- 剩下的是 GitHub 侧的低频事件（强推或历史重写、仓库删除、账号丢失、地区访问中断）。接受该风险，不为它维护第三份副本。
- 第三份副本本身有维护成本：介质、刷新节奏、还原验证，容易变成永远待办的条目。

**后果**：

- 发版不再要求异地备份；`v1.0-release-checklist.md` 与 `development-plan.md` §19.4 的 V2-P14-A 标记为取消。
- `dev-environment.md` §8 保留 bundle 命令，但降级为手动可选操作，不再是发布前提。
- 需要归档或迁移平台时再按需执行，不设周期任务。

### 开放问题（待裁决）：HTTP + sidecar/LB 对照基准

**性质**：待裁决，不改变协议、默认值或代码，也不写入 README 的性能段落。

1.0 的对照数据只有两组：进程内 `httptest` 的 connect HTTP，与本机 loopback 的 NATS（见上一节）。生产里更常见的形态是 HTTP 经 sidecar 或负载均衡器转发。结构性推断是额外一跳与排队会缩小、甚至反转 NATS 在顺序延迟上的优势；但**没有实测**，所以不能作为结论。

若要立任务，最小范围是：一台真实 LB（或 envoy sidecar）前置 connect HTTP 服务，同机同核数；用同一组一元/流式负载与 NATS 组对比消息数、顺序延迟与饱和吞吐；结论仍标注「本机、非跨机器承诺」，只回答「sidecar 是否显著改变量级」。

**待确认**：是否为 1.0 之后的性能叙述补这一组数据。不立任务时，README 与本文继续只引用已有的 loopback 数字，并明确说明未覆盖 sidecar/LB。

### 一元丢响应裁决（V2-P16-C，2026-12-02）：不加看门狗，把「必须带 deadline」写成规则

**结论**：一元调用响应丢失时，传输层不设额外定时器，唯一终止信号是调用方 ctx 的 deadline。规则写入 README §结果不确定性、`docs/protocol.md` §10.1 与 `docs/design.md` §8.4；代码与 API 不变。

**理由**：

- 看门狗必须挑一个超时值。它比业务 deadline 短会误杀正常慢调用，比 deadline 长则永远不会先触发，等于没有；任何固定值都无法同时适用于 10ms 与 10min 的调用。
- 无法区分「慢」与「丢」。两者在客户端看到的现象完全一致，超时后只能报 `DeadlineExceeded`/`Unavailable`，调用方仍然不知道该不该重试。
- 调用方已经拥有更准确的信号：deadline 是业务对「多久算失败」的声明，加一层库内超时只会把两套语义叠在一起。
- 帧形态有保活（`Ping`）可以判定实例消失，单消息形态没有可往返的帧，这是形态差异，不是遗漏。

**后果**：

- `TestUnaryLostResponseHonorsDeadline` 钉住有 deadline 时的行为（`DeadlineExceeded`，不挂起）；
- `TestUnaryWithoutDeadlineBlocks` 钉住没有 deadline 时的行为（一直阻塞到调用方取消，只报 `Canceled`）；
- 若将来要自动兜底，只能在 v2.x 引入协议层保活或 ack，不能在 1.x 里偷偷加定时器。

### ACL 验证裁决（V2-P16-D，2026-12-02）：用真实账号权限跑，并把「无法同步发现」写进文档

**结论**：ACL 用例在进程内起一个只含 `APP` account 的服务器，按 `design.md` §12.2 的收窄矩阵创建 client / service / probe 用户，覆盖一元、服务端流、客户端流、双向流与取消。同时钉住三类权限缺口的表现，并据此给 `Mount` 补一次 flush 后的拒绝检查。

**理由**：

- 权限矩阵是部署前提，且两条 inbox 方向极易写反；没有真实账号的用例等于没验证。
- 原实现只检查两个 inbox 池。方法 subject 或 `$SRV.>` 被拒时 `Mount` 返回成功、服务永远收不到调用——“Mount 成功”是假绿，比直接报错更贵。
- 发布权限的拒绝在 nats.go 里是异步 `-ERR`，`Publish` 不返回错误。这不是能修的缺陷，只能写清楚：`Mount` 成功不等于权限正确，部署后必须跑一次真实调用。

**后果**：

- `server.go` 在 `Mount` 开始时记下 `Conn.LastError()`，`openPool` 成功后再比对一次，任何新的订阅拒绝都返回 `PermissionDenied` 并回滚订阅。
- `acl_test.go` 覆盖：收窄矩阵全流型通过；客户端响应池拒绝 → `NewTransport` 失败；服务端方法 subject 拒绝 → `Mount` 失败；服务端发布拒绝 → `Mount` 成功但调用 `DeadlineExceeded`（服务端连接同时报权限错误）；micro 的 `$SRV.>` 订阅缺失 → `Mount` 失败，reply 发布缺失 → `$SRV.PING` 超时。
- `micro.go` 与 `design.md` §12.2 的权限说明修正：micro 除 `$SRV.>` 订阅外还需要发布到监控方 reply inbox（`_INBOX.>` 或 `allow_responses`）。

### 尺寸默认值裁决（V2-P16-F，2026-12-02）：不动默认值，只暴露有效上限

**结论**：`WithReadMaxBytes`（4 MiB）、`WithMaxConcurrentCalls`（1024）、`WithStreamMaxBytes`（关闭）保持 1.0 前的取值。新增一条 WARN 与内存公式，不改行为。

**理由**：

- 4 MiB 与 connect 的 HTTP 传输对齐，是唯一有外部参照的默认值；NATS 服务端 `max_payload` 默认 1 MiB，两者并存不是矛盾，是两个不同旋钮。
- 降低默认并发会静默降低吞吐，提高会静默增加内存；没有测量支撑的改动不比「让用户按部署条件配置」更安全。
- `WithStreamMaxBytes` 默认关闭是刻意的：开启需要一个与消费速率匹配的值，库无法猜。
- 真正的问题是「配了 4 MiB 却始终收不到那么大的消息」的错觉。一行 WARN 加公式就能解决，不需要动默认值。

**后果**：

- `NewTransport`/`Mount` 在 `WithReadMaxBytes > conn.MaxPayload()` 且配置了 logger 时打 WARN，不失败（服务端设置可能正要调整）。
- README「尺寸与内存预算」与 `design.md` §12.3 统一口径：1 MiB 是服务端默认，4 MiB 是库默认，有效接收上限是两者较小值；每流上界 `WithWindow × 有效接收上限`，总量上界 `WithMaxConcurrentCalls × 每流上界`。
- `TestReadLimitAboveMaxPayloadWarns` 覆盖「超过时告警」与「未超过时不打扰」两条路径。

### 外部评审分诊（2026-12-03）：采纳 6 条，驳回或降级 4 条

**性质**：一次外部评审（基于 `25d0b33` 之前的仓库快照，评审方未能下载 toolchain，未独立复跑任何测试）的分诊记录。评审原文不入库：它与 §19.6 有两套编号，且含内部业务名。下面只留结论与理由，任务落到 `development-plan.md` §19.6 的 V2-P16-M…R。

**采纳**（都是"当前确实缺"的，不是重复项）：

| 任务 | 缺口 | 为什么采纳 |
|---|---|---|
| V2-P16-M | 取消的**负向**测试 | 分析已完成（本案 Q3「取消的可信边界」），缺的是用例：伪造 streamID、重放、跨服务、取消风暴。现有 `acl_test.go` 只验证正路径与无权限拒绝 |
| V2-P16-N | 终止/清理不变量 | 终止原因不被覆盖、cleanup 幂等、metrics 只结束一次，目前靠行为级测试隐含覆盖，没有矩阵与文档 |
| V2-P16-O | 客户端响应池丢弃观测 | **本轮核对发现的真实缺口**：`server.go:283` 把 `sub.Dropped` 接进 `runPool`，`transport.go:204` 的客户端 `runPool` 完全没读；同一个 nats.go 行为两端不对称 |
| V2-P16-P | 生产部署规范 | `production-deployment.md` 不存在，ACL/`_INBOX`/`allow_responses` 散在 `design.md` §12 与 `micro-adapter.md` §7 |
| V2-P16-Q | 一元调用阶段诊断 | 只能靠日志/指标区分「未发送」「已交给连接但无响应」，现在没有；降级为 P2、不改公开错误码。阶段名不得用 `Published`，见下节 |
| V2-P16-R | 两个本地可测的故障用例 | §5.6 的 8 个场景里 6 个已有测试，剩两个不需要跨机器即可补：双端同时重连、慢消费者并存时的资源边界 |

**驳回或降级**（按评审原文的写法会改错）：

1. **「`design.md` 旧章节说 Transport 没有 Close」是误读。** `design.md:59` 说的是 `ServerStream` 没有 `Close`——connect 的 `ServerStream` 契约只有 `Receive/SendHeaders/Send`，这句是对的；`Transport.Close()` 就在同一份文档 `design.md:310`。按评审去"修"会把正确描述改成错误描述。
2. **流式状态机拆成 StateMachine / FlowController / MessageIO / Lifecycle 四层：v1 前不做。** 现有实现测试齐全且在收敛期，打 tag 前重构的回归风险大于可维护性收益。只做审计与不变量测试（并入 N），结构调整留到有 profile 与故障证据之后。
3. **把 Byte Credit 当 v1 的内存缺口：不成立。** `WithStreamMaxBytes` 已经是每流「尚未被应用取走」的 payload 字节上限（`design.md:931`），`design.md:960` 也写明缺的是**按字节的 credit/背压**，不是字节预算。这条仍在 v2（`protocol.md` §13.6 的触发条件），不进 v1.x。
4. **一元阶段诊断按 P0 处理：降为 P2。** 传输层语义早已裁决（`decisions.md`「一元丢响应裁决」、V2-P16-C）：deadline 内无响应 → `DeadlineExceeded`，连接断 → `Unavailable`，不自动重试；`CodeUnknown` 只出现在 `unary_client.go:172` 的 metrics 出口，调用者看不到。补成日志/指标字段是增强，不是发布阻塞。
5. **「取消 token 会泄漏到日志」：核对后不成立。** 全仓非测试代码的 `logger` 调用点里没有一处输出 `streamID`；只有 `server_dispatch.go:159` 与 `unary_server.go:615` 在 `validateInbox` **校验失败**时打 `subject`，那已不是一次正常调用的 inbox。不需要为此改代码。

**§5 专项复核（2026-12-03）** 三条更细的结论：

1. **阶段名的上限被评审高估了。** `Send` 走 nats.go 的缓冲写，且不做逐调用 `Flush`（做了吞吐就没了），返回 nil 只代表消息进了本地连接的发送缓冲，服务端是否收到无法得知。所以阶段只能叫 `Sent`/`Queued`，叫 `Published` 等于让指标宣称一件我们不知道的事。已写入 Q 的定义。
2. **「路由映射能释放」今天不可断言。** `cancelRoutes` 是 `sync.Map` 且注释明写「has no length」（`server.go:94`、`:96`），只能靠 `Shutdown` 不挂住间接推断。N 增加可观测要求（计数或测试钩子）。
3. **`state_matrix_test.go` 容易被误当作终止矩阵。** 它钉的是 `protocol.md` §12 的**帧接受表**（哪些帧在哪个状态可接受）；六种终止源并发的**终止矩阵**仍不存在。N 的实质工作是让不变量可断言，不是补状态机结构。

**纠正**：评审把「1h soak 未通过」当成唯一发布阻塞并推断长期稳定性有问题。实际是判据噪声（`V2-P16-L`：静止态采样后 3m/8m 都是 29 → 29，`goleak` 通过）。发布说明不得把它写成"曾发生稳定性事故"。

### 收包 header 零拷贝（V2-P16-T，2026-12-03）：省掉的是我们自己制造的复制

**问题**：`canonicalizeHeaders` 以前无条件 `make` 一个新 map。profile 里它占 `BenchmarkUnary` 分配字节的 17.1%、对象的 7%；流式更贵，因为 `parseFrame` 对**每一帧**都走一次（`BenchmarkParseFrame` 448 B/op、3 allocs/op）。

**事实**：nats.go 的 `readMIMEHeader` 对每条消息 `make(Header)`，键按报文原样保留大小写，交付后连接不再复用或改写；值切片本来就是别名（旧实现也只复制 map）。我们自己写出的帧，键全部是规范形式。所以对端正常时，收到的那份 map 已经是要的结果。

**裁决**：一遍校验（合法名 + 是否已规范），全部规范就直接返回入参，否则走原来的复制 + 重名检测。返回值因此**可能别名调用方的 map**，已写进函数注释；四个调用点（`parseFrame`、客户端收响应、服务端收请求两处）都只读。键大小写不规范的帧、以及非规范重名，仍走旧路径并报 `Internal`，负向语义不变（`TestCanonicalizeHeaders`）。

**数字**（同机、交替跑，取各轮最小）：`BenchmarkUnary` 6952→5721 B/op、87→81 allocs；`BenchmarkUnaryParallel` 7223→5972 B/op、84→78；`BenchmarkBidiPingPong` 3548→2735 B/op、50→46；`BenchmarkParseFrame` 448→48 B/op、3→1 allocs、约 490→258 ns/op。口径同其他基准：loopback、单机、broker 与进程同机，非跨机器承诺。

### 客户端 subject 缓存（V2-P16-V，2026-12-03）：省一次每调用拼接

**问题**：`newUnaryCall` 与 `newClientStream` 每次调用都执行 `subjectForProcedure`，把 prefix、service、method 拼成新字符串，约 46–80 B、1 次分配。

**裁决**：在 `Transport` 上按 procedure 缓存映射。生成客户端把每个 RPC 的 procedure 固定下来，缓存键空间是应用暴露的方法集，不随流量增长；只缓存映射成功的结果，非法 procedure 每次仍走校验并返回同一错误，不把调用方可构造的键写进长期 map。服务端没有做同样的缓存：接收侧的 procedure 来自报文头，缓存会给出一个由对端控制增长方向的 map；`server.go` 与 `micro.go` 的调用只在挂载时执行，不需要缓存。

**数字**：`BenchmarkUnary` 5721→5675 B/op、81→80 allocs（相对 T 之前为 6952→5675、87→80）；`BenchmarkUnaryParallel` 5972→5888 B/op、78→77；`BenchmarkBidiPingPong` 不变——每条流只查一次，摊到消息上不可见。口径同上。

**未做**：把 `connect.CallInfo` 与 `ClientInfo` 合并成一次分配。`CallInfo` 是 connect 的类型，`TransportInfo any` 只能再存一个指针；要合并必须把一方嵌进另一方，改不了上游类型。收益约一次 134 B 分配，不抵这个约束。

### OTel 示例放在主 module（V2-P16-U，2026-12-03）：用构建图换持续编译

**备选**：独立嵌套 module `example/otel`（自带 `go.mod` + `replace ../..`），库的 `go.mod` 就不会出现 OTel。

**裁决**：放在主 module。嵌套 module 不会被 `go build ./...`、`go vet ./...`、`go test ./...` 与 CI 覆盖，示例会随 API 漂移；`replace` 又让它在本地看起来一直通过，发布后仍要单独维护。代价是 `connectrpc.com/otelconnect` 与 OTel SDK 进入本 module 的直接依赖，但它们只被 `example/otel` import，库本身的 import 图不增加，用户项目 `go mod tidy` 也只保留自己用到的包。

三个接线默认行为（远端 span 默认不可信、客户端流 client span 等 ctx 取消、`rpc.system.name` 非 semconv 枚举）是上游行为，理由与验证方式写在 `docs/observability.md`，不在库里加补偿逻辑。

### 取消的服务 token 收紧（V2-P16-M，2026-12-03）：路由作用域，不是凭据

**起因**：给 Q3「取消的可信边界」补负向用例时，跨服务用例先失败——`dispatchCancel` 只按 `streamID` 查 `cancelRoutes`，不比对 subject 里的 service token。同一 `Service` 挂载多个服务时，写进 A 服务 `_cancel` 子树的取消能命中 B 服务的在途调用。协议 §13.3 原文把这条写成「服务端也不校验」，是已接受行为；这次把它收紧。

**裁决**：`serverUnaryCall` 记录注册服务名，`dispatchCancel` 查表后比对 subject 的 service token，不等则丢弃。不改线格式、不升 `Connect-Protocol-Version`：正确的发送方本来就从 procedure 推导服务名，行为不变；只有写错子树的取消从「可达」变成「静默丢弃」，接收方更严格不构成兼容性问题。

**为什么不算修复了安全边界**：service token 不是凭据，任何能读到方法 subject 的人都能推出它；ACL 若是前缀级 `prefix.>`，伪造者照样写对 token。这次收紧只保证「A 子树的写权限不会顺带取消 B 的调用」，真正的边界仍是 NATS 账号、ACL 与 `Reply` 的可见性，与 §13.3 的结论一致。

**用例**（`cancel_negative_test.go`）：未知 streamID、调用完成后重放、跨服务（另一服务同时在途）、100 条并发取消风暴、同账号伪造实时 streamID。前四者断言不生效或只终止一次；最后一个钉住 §13.3 接受的行为——handler 结束、调用者仍等自己的 ctx——避免后人把已声明的边界当 bug 改掉。取消生效的用例同时断言 handler 看到 `context.Canceled`（不是 deadline），以及服务端与客户端 `StreamEnded` 各一次。

### 终止矩阵的两处修正（V2-P16-N，2026-12-03）：路由可计数，一元中止要通知对端

**做法**：不动状态机结构（评审建议的四层拆分已在分诊中驳回），只把终止规则变成可断言的矩阵。`termination_matrix_test.go` 用真实的 `Mount` + `Transport` 跑四种流型 × 五种本地原因；测试内用 `syncMapLen` 对 `cancelRoutes`/`poolRoutes`/`routes` 计数，不为了可观测性给生产代码加钩子。`deadline` 一格的服务端 code 允许 `DeadlineExceeded` 或 `Canceled`：客户端 deadline 到期时会补发 best-effort cancel，而服务端 deadline 从收到请求才开始，两者本来就会竞争，按集合断言比按其中一个掩盖 flake 更诚实。

**发现 1：一元被本地中止时不通知对端。** 帧形态的 `clientStream.abort` 在 `opened && ready` 后发布 cancel，一元形态的 `unaryCall.abort` 只置终端并清理。结果 `Transport.Close`/`Shutdown` 中止一元调用后，handler 继续跑到自己的 deadline 或 `Service.Shutdown`，而帧形态的 handler 立即退出。修复是让 `unaryCall.abort` 发布同一条 `_cancel.<streamID>`；`sent` 之后、`received` 之前才发，连接已断时发布失败并静默。不改变调用者看到的 `Canceled`，只让对端更早知道。

**发现 2：一元对端取消在指标里记成 `Unknown`。** `serverUnaryCall.outcome` 用 `connectErrorOf(context.Canceled)`，而 `context.Canceled` 不是 `*connect.Error`，被包成 `CodeUnknown`。帧形态走 `contextError`，一直是 `Canceled`。改为 `contextError(context.Canceled)`。这个错误只影响 `StreamEnded` 的 code 归桶，不影响调用者（对端取消本来就不发响应）。

**未改**：`connection_close` 下一元 handler 只能等 deadline/`Shutdown`。这不是遗漏，而是单消息一元去掉每调用请求通道后的直接后果（§13.3 的扇出取舍）；给它补通道等于退回帧式一元。矩阵把这条写成显式缺口，`docs/stream-lifecycle.md` §4 记录。

### 关停不覆盖已终止原因（2026-12-03）：实现补齐先到先得

**问题**：`stream-lifecycle.md` 已写明服务端终止原因先到先得，`aborted`/`endSent` 之后重复的 end、cancel、deadline 只保留第一次。但 `serverStream.abortWith` 只检查 `endSent`：对端 cancel 已把 `terminating` 设为 `context.Canceled`、`finalize` 尚未运行时，`Service.Shutdown` 仍会补发一条 `Unavailable` 的 end，`outcome` 取 `endErr`，于是 handler 看到 `Canceled`、`Metrics.StreamEnded` 却是 `Unavailable`。一元形态同理：`abortWith` 只检查 `sent`/`aborted`，不看 `peerCanceled`，会再写一条 `Unavailable` 状态。CI 的 `TestTerminationMatrix/bidi/transport_close` 偶发命中这个窗口。

**裁决**：帧路径在 `endSent || terminating != nil` 时直接返回；一元路径在 `sent || aborted || peerCanceled || finishing` 时返回，`finish` 在写状态前先用同一个锁置 `finishing`，避免与 `abortWith` 各写一条响应。`abortWith` 只在没有任何一方决定终止原因时发布 `Unavailable`。这不改变 `Shutdown` 对真正在途调用的行为（它们仍收到 `Unavailable`），不改线格式，也不改状态表：`protocol.md` §12.2 本就把 `cancel` 与 `Shutdown` 都归入 `aborted`，先到者拥有终止原因。

**用例**：`shutdown_test.go` 的 `TestShutdownKeepsPeerCanceledOutcome` 在帧与一元两条路径上先模拟对端 cancel，再调用 `Shutdown` 用的同一个 `abortWith`，断言 `StreamEnded` 保持 `Canceled`；旧实现在两个子用例上都稳定失败。`termination_priority_test.go` 把同一规则扩成确定性交错矩阵：帧路径覆盖协议错误、deadline 已发 end、keepalive 到期，一元路径覆盖 `abortWith` 先于与晚于 handler 状态；除了 `StreamEnded` 的 code，测试还在响应 inbox 上另订阅一份，断言 end 帧/状态消息恰好 0 或 1 条，从而同时钉住「不改终止原因」与「不补发第二帧」。把旧守卫临时改回去时，`protocol_error`、`keepalive_expired`、`finish_before_abort` 三格稳定失败（一元一格直接收到 `[internal unavailable]` 两条状态），`deadline_end` 与 `abort_before_finish` 两格按预期通过——旧实现本来就在这两处提前返回。

### 分发串行点登记（2026-12-03）：v1 不分片，先证明瓶颈

**问题**：nats micro 的单个 endpoint 在订阅回调里同步跑 handler，一条 endpoint 订阅同一时刻只处理一个请求，要并发只能多注册。本库不是这个模型：每服务一条通配订阅，回调只解析/校验，handler 在每调用 goroutine 上跑。但分发仍有三个单点：每服务回调（open 与一元请求串行解析）、每实例请求池 demux（`runPool` 单 goroutine）、每 `Transport` 响应池 demux。它们决定单实例的分发上限，而不是 handler 的并发度。

**裁决**：v1 保持现状，只登记。依据是本机 loopback 的现有数字：24 并发一元约 7–8µs/op、已开流 bidi 单次往返约 85µs，延迟仍由两次 NATS 跳转主导；稳态 profile 的样本主要落在调度等待与 NATS 收发，`runPool` 未进入显著项。单 goroutine 的饱和点尚未测得，先分片等于用未量化的收益换订阅数 ×N 的确定成本，而订阅上限刚由 `max_subscriptions=64` 的跨节点验收写成生产约束。触发条件、候选方案与验收要求写在 `design.md` §8.6 与 `development-plan.md` §19.7。

**队列组命名不受影响**：队列组不进 PUB/MSG，只在 SUB 时发送一次、每个订阅各存一份；名称长度不构成每消息开销。取消广播与 `$SRV` 控制订阅本来就不用队列组，分片也不能改变这两条路径的“每副本都看到”语义。

**未做**：每流订阅（Q5a/Q5b 已否决）；把 handler 放回回调（会把串行点从解析扩大到 handler）；在未测到饱和前引入任何分片开关（会让订阅数预算与默认值同时变复杂）。

### credit 不得超过本侧已发送数（P18-K，2026-12-08）

**裁定**：`sendWindow.recordConsumed` 增加上界——`Connect-Consumed > sent` 按 `DataLoss` 终止该流。

**理由**：`Connect-Consumed` 只确认本侧已经发布的 `msg`（§8.2 把 `sent` 定义为该方向 `msg` 条数，含 `open` 内嵌的第一条；`ready` 不是消息）。此前只做 `max` 合并，伪造一次极大的值会让 `sent-consumed` 变成大负数，`canSend()` 永远为真、发送窗口失效；服务端还会在之后每次 `+1` 时 `progress.markSeen()`，无限绕过 `WithStreamIdleTimeout`。用 `DataLoss` 而不是 `Internal`，是因为 §8.3 末条已把「对端流量违约」统一为 `DataLoss`，不为同一现象引入第二个 code。检查是安全的：`recordSent` 只在发布成功后、且在 `mu` 内执行，`mergeConsumed` 也持同一把锁，合法对端不可能越界。剩余盲区收窄为「确认收到但不处理」的合法 credit，仍需 `WithMaxCallDuration` 兜底。

**证据**：`flow.go` 的 `recordConsumed` 与两侧 `mergeConsumed`；`TestSendWindowRejectsCreditBeyondSent`、`TestFlowControlClientRejectsCreditBeyondSent`、`TestServerRejectsCreditBeyondSent`；`protocol.md` §8.3 与 §14 第 9 条；`trustlab` 变异 `credit-beyond-sent`（38 → 39）。

### 一元状态发布失败改为「记录 + 计数 + WARN」（第三轮体检 F1/F3，2026-12-08）

**裁定**：单消息一元服务端把状态响应的发布失败从「静默丢弃」改为「先记终态、再发布；失败写 `msgPublishFailure` 并计数」；不改协议、不改线上字节，对端可见行为不变。

**理由**：`serverUnaryCall.finish` 原来在 `writeStatus` 失败时直接返回，且不设置 `publishedErr`，`outcome()` 因此返回 nil；而 `metrics.go` 的契约是「nil = 干净完成」。对端一个字节都没收到，指标却报成功，属于可观测性缺陷（非安全问题）。帧路径的 `abortWith`/`finishSend` 本来就在发布前设置 `publishedErr`，一元路径与之不一致。单消息形状既没有重试，也没有 end 帧通道，失败无法返回给调用方，所以只能：先记 handler 的终态，再由 `publishStatus` 在失败时计数并写日志，运维仍能发现「对端没学到原因」。

**边界**：`Metrics.StreamEnded` 报的是 handler 的终态，不用 `Unavailable` 覆盖；发布失败通过计数与 WARN 单独观察。trailer 名非法时只丢 trailer、状态照发，日志记 `frame="trailers"`，不计入 `publishFailures`（状态已送达）。一元路径的第二条响应不改变对端可见行为，只计入内部 `duplicateResponses`（保守：只计数、不终止）。`rejectUnary` 的发布失败同样写 WARN，但它不属于某个已注册 call，不参与计数。

**证据**：`unary_server.go` 的 `publishStatus`、`finish`、`finishSend`、`abortWith`、`rejectUnary`；`log.go` 的 `logPanic` 与 `logControlPublishFailure` 字段截断；`TestUnaryStatusPublishFailureIsLoggedAndCounted`、`TestUnaryTrailerNameFailureKeepsStatus`、`TestUnarySecondResponseIsCounted`。

### 响应元数据尽力而为、日志字段统一封顶（第四轮体检 F6–F8，2026-12-08）

**裁定**：一元响应的 header/trailer 无法表示为 NATS header 时（名字非法，或值含 CR/LF/NUL），逐条丢弃并记 WARN（`connectnats: dropping unrepresentable response metadata`），响应照发；同时把日志封顶补齐到 `logPanic` 的 `panic`/`stack`、`logCallbackPanic`、`logMicroError` 与两处「非法 reply inbox」WARN 的 `subject`。

**理由**：`writeTrailers` 此前经 `encodeMetadata` 校验 header 的键与值，却只校验 trailer 的键。同一个 handler 设置的 CRLF 值在 `Connect-Res-*` 上报 `InvalidArgument`、在 `Connect-Trailer-*` 上被 nats.go 静默改写成空格；帧路径在客户端对 `end` 的 trailer 值却是严格校验并返回 `InvalidArgument`。更糟的是成功路径上这条错误会让 `Send` 在发布前失败，把一条本可成功的调用判成 `InvalidArgument`——把服务端 handler 的命名 bug 说成调用方参数错。逐条丢弃 + WARN 让两个形态、两个方向的取向一致，失败面收窄为「元数据缺失」这一条可观测事实。

日志侧：F5 只封了 `logPanic` 的 256 B 身份字段，最大的 `panic` 值（handler 可回显 4 MiB 请求内容）与 `debug.Stack()`（深递归下无实际上限）反而没封；`logCallbackPanic` 是同一形状却完全没封；`logMicroError` 的 subject 来自 `$SRV.>` 通配订阅、由对端选；两处「非法 reply inbox」的 `subject` 本身就是「非法才被丢弃」的对端字段。统一过 `truncateLogValue`：身份字段 256 B、错误与 panic 值 1 KiB、栈 16 KiB。

**边界**：丢弃是逐条的，合法条目照常写出；`publishFailures` 仍只统计状态响应本身发布失败（`frame=status`），元数据丢弃不计入。不改变 wire 格式，不新增 API；状态发布失败记录仍用 `stream`/`procedure`/`frame`，新增的元数据丢弃记录用 `stream`/`procedure`/`kind`/`name`/`error`，所有值都有上限。已知不再修：`cancelFromPeer` 不检查 `finishing`（只在极窄竞态里影响 Metrics 的 code 选择与一次无效发布）；运行时拒绝的 WARN 里 `stream` 可为空（reply 未校验前不解析 token）。

**证据**：`TestUnaryResponseMetadataIsDropped`、`TestUnaryTrailerNameFailureKeepsStatus`、`TestPanicLogIsBounded`；`log.go`、`unary_server.go`、`server_dispatch.go`。

**取代**：上一条 ADR（第三轮 F1/F3）中「trailer 名非法时只丢 trailer、状态照发，日志记 `frame="trailers"`」的处理方式。现在元数据丢弃由 `writeTrailers` 自行完成并记 `msgDroppedMetadata`，不再产生 `frame=trailers` 的发布失败记录；状态发布本身的 `frame=status` 记录不变。

### 响应元数据累计预算的计费口径（2026-12-08）

**裁定**：维持现状，不为此改代码或线协议。`WithHeaderMaxBytes` 的累计响应元数据预算按 key + value 字节计：`ready` 帧在解码后计（key 不含 `Connect-Res-` 前缀），后续 `headers`/`msg` 帧按线格式计（key 含前缀）；三处共用同一个 `responseMetaBytes` 累计值。

**理由**：`ready` 的元数据在 `validateReady` 里先解码进 `connect.Header`，再内联累计；`responseMetadataUsage` 则在原始 frame header 上过滤前缀并整键计长。两条路径都只用于本地预算，差异是每个键少算一个固定前缀长度（12 字节），不会让对端无限放大 map——单帧仍受 `max_payload` 与单帧 header 预算约束，累计值仍单调增长并在越界时以 `ResourceExhausted` 结束。为 12 字节/键的差异增加第二条计费路径或改线协议，收益不足以抵消一致性成本。此前只在评审备忘里留作「待确认」，现按现状关闭。

**边界**：只约束响应元数据；trailer 在 `end` 的 payload 里，仍只受 `max_payload` 约束；请求方向与 `open` 的 header 不走这条累计预算。若将来要统一口径，应让两处都按线格式 key 计（更严格），而不是反过来放宽。

**证据**：`client_stream.go` 的 `handleReady`、`responseMetadataUsage`、`mergeResponseMetadataLocked`；`TestClientBoundsResponseMetadata`；ADR-046 第 2 条；`design.md` §12.3。

---

## ADR-048 方向记账收进 `recvFlow`/`sendFlow`：所有权留在流上，状态机仍对偶（supersede ADR-039 第 3 条）

**背景**：2026-12-09 提出「按字段簇抽子结构体」，目标是 `clientStream` 59 → 49、`serverStream` 45 → 39，并给出三个候选：`flowControl{send,sendSeq,stall,recv,seq}`、`pendingSnapshot{...}`、`openingStop{settled,settledOnce,stopOnce,armed,cleanupPending}`。

三项纯分组都被否决，理由不是「字段太多」而是**访问次数**：这三个簇合计约 76 个访问点，每个都会多一个不携带信息的 token，而声明处的 10 行只被读一次。`flowControl` 还额外有实质损害——`server_stream.go` 已经按方向切分（`seq`/`recv` 属请求方向，`send`/`sendSeq`/`stall` 属响应方向），把两个方向并进一个结构体是撤销已有的正确分组。`openingStop` 的名字也不对：`settled` 在 ready **成功**时同样关闭（`client_stream.go:903`），`armed`/`cleanupPending` 守的是构造期窗口，三者生命周期不同。

真正有依据的是 ADR-047 §3.2 的 #2：拆成 `recvFlow`/`sendFlow` **两个单方向**结构，且把 credit/窗口/队列的记账方法搬进去。ADR-047 给该条的硬触发是「新增 ADR supersede ADR-039 第 3 条，且 #3/#4 已落地」；两者现在都满足（#3 `envelope.go`、#4 `terminateLocked` 已交付），本条即为那次 supersede。

**决策**：

1. **只废止 ADR-039 第 3 条的一个读法**：条目原文「不引入 `flowEndpoint` 大结构体」继续有效。本条不引入跨端共享：`recvFlow`/`sendFlow` 在客户端与服务端各自实例化、各自持有所在流的语义；`handleInbound`、`receiveOne`、`sendLocked`、构造函数**不合并**；类型不持有 `mu`、不接收回调、不在每帧路径上分配闭包。
2. **嵌入叶子类型，不加字段前缀**。`recvFlow` 嵌入 `seqGate` + `recvWindow`，`sendFlow` 嵌入 `sendWindow`；因此 `s.recv.dequeue()`、`s.send.canSend()`、`s.recv.limit` 等约 40 处窗口/credit 访问的写法**不变**，只有搬家的字段改名（`s.pending` → `s.recv.pending`、`s.sendSeq` → `s.send.seq`、`s.sendWait` → `s.send.waited`、`s.finalPending*`/`s.pendingCaptured` → `s.recv.*`，以及 `s.stall` → `s.send.stall`）。
3. **记账方法只有一份**：`admitLocked`（`seq.check → accept → budget.admit → append → bytes +=`）、`popLocked`（取头 → 零槽 → 前移 → `bytes -=` → `dequeue` → `creditDue`）、`clearLocked`（清队列、不动窗口，即 `state-invariants.md` D-1）、`stampConsumedLocked`（有限窗口下 ping 重述累计值）、`finalizeLocked`/`countLocked`（一次性快照或实时队列）；`sendFlow` 侧为 `nextSeqLocked`/`commitLocked`（序号与窗口槽只在发布成功后提交）、`setLimitLocked`、`waitCreditLocked`（累计 `SendWait`，超时后清计时器）。
4. **分批推进，一次只碰一个宿主文件**：本批只加类型与单测（`flow_test.go` 九条用例），不改任何调用点；随后客户端迁移；再服务端迁移；最后同步 `design.md:330` 的字段草图（它现在还写着已废弃的 `frames chan *nats.Msg`）、`state-invariants.md` 的字段路径、`optimization-plan.md` §3.2 与 `code-review-tracker.md`。
5. **证据口径按实验期执行**：每批跑 `gofmt -l .`、`go vet ./...`、`golangci-lint run ./...`（0 issue）、`go test -race -count=1 ./...`，并对改写过的变异逐条「应用 → 跑对应用例 → 还原」手杀；默认与夜间两份 trustlab 证据推迟到冻结提交统一重跑（`sourcehash` 覆盖全部跟踪文件，推迟不增加总量，只是不在中间提交上重复付费）。

**证据**：本批新增 `TestRecvFlowAdmitPopAndCredit`、`TestRecvFlowStartSeqAfterEmbeddedMessage`、`TestRecvFlowRejectsBeyondWindow`、`TestRecvFlowRejectsOverBudget`、`TestRecvFlowClearKeepsWindow`、`TestRecvFlowSnapshotSurvivesClear`、`TestRecvFlowStampsConsumed`、`TestSendFlowCommitsAfterPublish`、`TestSendFlowAccumulatesWait`；门禁四项全绿，`golangci-lint` 0 issue（其间 QF1008 与 `unparam` 的告警通过改用提升选择器、补 `startSeq=2`/`compressed=true` 用例消除，未加 `nolint`）。既有用例与错误文案未改。

**做不到的部分**：不减到第三方评审预估的 400–500 行，净减少预计约 40 行（`admit`/`pop`/`waitCredit`/`stampConsumed` 四处重复各塌成一份）；`dupl` 只能发现逐字重复，量不出「语义对偶」；`Locked` 后缀只是命名约定，编译期无法强制调用方持锁——真正的保证仍是不变量用例与 `-race`；本批不改变任何协议步骤，因此也不声称性能或分配有变化。

**后果**：`flow.go` 成为方向记账的唯一维护点，`len(pending) == received − dequeued`、`bytes == Σ len(raw)`、`lastCredited ≤ dequeued ≤ received` 三条关系由类型方法维护，`clearLocked` 的签名里没有回滚窗口的入口；两端仍各写自己的终止入口与 `writeBlockerLocked` 语义（客户端要等 `ready`，服务端不等）。

**已否决**：`flowControl` 单结构体（合并两个方向，且 5 个成员里 4 个已是有方法的类型，外面再套一层只是命名空间）；`pendingSnapshot` 独立成第三块（快照必须贴着它读的队列，应进 `recvFlow`）；`openingStop`（三个不同生命周期塞进一个名字，且 `armed`/`cleanupPending` 是 ADR-047 §2 #7 明确保留的构造期守卫）；给 `recvFlow`/`sendFlow` 自带 `mutex`（终止路径要在同一临界区里同时清队列与写终止态，两把锁会引入顺序约束，属 ADR-039 已否决的 `sendMu`/`mu` 拆分）；把 `rxEOF`/`rxCardinalityDone`/`singleRequest`/`terminating` 收进类型（它们是流的状态，不是方向的记账）。

**进展（2026-12-09）**：四个批次全部落地。① 类型与单测；② 客户端迁移（`handleMsg` 一次 `admitLocked`、`receiveOne` 一次 `popLocked`、`terminateLocked` 一次 `dropLocked`、`sendLocked` 一次 `nextSeqLocked`/`commitLocked`/`waitCreditLocked`、`metricsEndInfo` 一次 `countLocked`）；③ 服务端迁移（同一组方法；嵌入首消息改由 `newRecvFlow(..., startSeq=2)` + `seedLocked` 表达，`rxEOF` 的置位仍留在 `handleInboundMsg`）；④ 文档同步。字段数 `clientStream` 59 → 49、`serverStream` 45 → 38（客户端 12 个旧字段并成 2 个、服务端 9 个并成 2 个；提案估的 45 → 39 多算了一个）。不变量断言逐字未改，只跟了 8 行字段路径（`invariants_test.go` 6 行、`server_boundary_test.go` 2 行）；`flow_test.go`/`credit_test.go` 断言 0 改动。5 条受影响变异逐条重写并手杀（`client-seq-commit-after-publish`、`server-seq-commit-after-publish`、`credit-rollback` 锚点未变、`ping-consumed-zero` 锚进 `stampConsumedLocked`、`state-queue-not-dequeued` 锚进 `popLocked` 并改述为「任一侧出队不记账」）；`stream-ended-callback-may-close` 与 `opening-slot-early-release` 不受影响。

**实验期的节奏裁定**：本条不再要求「ADR 先于代码」的独立提交——类型本身惰性、无调用点，ADR 与类型同批入库，实质条件（supersede 先于任何迁移）仍满足。默认与夜间两份 trustlab 证据推迟到下一次冻结提交统一重跑：`sourcehash` 覆盖全部跟踪文件，推迟不减少总量，只是不在中间提交上重复付费；代价是这几个 commit 的 HEAD 暂时没有已验证证据，发布清单 §2 的锚点本就待重锚，因此实际损失为零。门禁与「改写过的变异逐条手杀」两项保留。

## ADR-049 冻结提交的证据锚点：证据取自被 tag 的树，锚点落在 tag 之后一个提交

**背景**：发布清单要求打 tag 前重跑默认与夜间两份 `trustlab` 证据并各自 `verify`。`verify` 会重算 `Subject.SHA256`（`git ls-files` 的全部内容）与 `Subject.Commit`，而纯文档提交也会改变源码树哈希（`docs/README.md` 已写明）。于是「把 ci run id 与证据目录名写进仓库」与「证据描述的就是 tag 那棵树」互相排斥：锚点必须先有证据才能写，写了又改变树。

**决策**：

1. **冻结顺序固定**：四项本地门禁 → `trustlab check` → 默认规格 `run` → 夜间规格 `run` → 两份 `verify` → `score` → 提交证据 → push 并等 ci/nightly → 重锚（发布清单 §3.1）。
2. **tag 指向被证据记录的提交**。锚点（ci run id、nightly run id、证据目录名）写在该提交之后的一个文档提交里，并在锚点处注明它描述的是被 tag 的提交；`verify` 在被 tag 的提交上执行，不在锚点提交上执行。
3. **不要求锚点提交自身也有证据**。否则只能「改文档 → 树变 → 重跑 → 又改文档」无限循环；1.0.0 的证据描述 1.0.0 的 tag 树，之后的提交由之后的重跑负责。
4. **不打「没有网络」的 tag**。ci/nightly 锚点无法离线补；第 1–7 步可以离线完成，第 8–9 步与 tag 必须等真实 run。

**证据**：`cmd/trustlab/main.go` 的 `verifyEvidence` 比较 `snapshot.SHA256`、`snapshot.Commit` 与 manifest 的 `Subject`；`sourcehash` 取 `git ls-files`，文档与测试文件都计入。当前 `2134cf5..753e77f` 的 13 个提交只有本地门禁，发布清单 §2 的锚点因此未动。

**已否决**：把锚点写进 tag 提交（只能事后 amend，并接受证据目录名与 tag 哈希不一致，事实链会断）；对每个纯文档提交都重跑两份证据（成本随文档次数线性增长，且仍永远落后一个提交）；省掉 `verify` 只留 `run`（树变了之后无法复核，锚点退化成口头保证）。

**后果**：1.0.0 的 Release 证据与 tag 一一对应；仓库里的锚点文档比 tag 晚一个提交，这是有意的。后续任何 `*.go` 改动都要按新版本重出证据，不能把旧证据补记到 1.0.0。

**补记（2026-12-10，1.0.0 实际执行结果）**：上面「证据」里「`2134cf5..753e77f` 只有本地门禁、§2 锚点未动」是登记时的状态，冻结时已按本条重锚。`v1.0.0` 指向 `f99c39f511cd`，它的 `ci` run `48441181411` 与 `nightly` run `48441191333` 都是 success 且 `head_sha` 就是该提交（`nightly` 用 `workflow_dispatch` 触发，没有退回到定时或 `push` 路径）。两份证据 `20261210T003158Z-f99c39f511cd` / `20261210T005702Z-f99c39f511cd` 的 `source` 同为 `sha256:dcaf4c36…`。锚点文档（发布清单 §2 与本节所在的 §3.1 记录）落在 tag 之后的提交里。

## ADR-050 `StreamTracker` 放进主包，作为 1.0 的标准交付

**背景**：`Metrics` 的 `StreamStarted`/`StreamEnded` 天然成对，但每个用例都得自己记住比对。评估「调用方忘 `Close`」时确认：库只能把泄漏变成有界且可观测（`WithMaxConcurrentCalls` → `ResourceExhausted`、`Shutdown` 的 residue 计数），`go vet` 与 `golangci-lint` 都不认识「流必须 Close」。因此需要一个测试期断言，把「开了流没关」变成用例失败。

**决策**：

1. **放主包**（`tracker.go`，`package connectnats`），不开子目录、不开子模块。断言与 API 同版本发布，不需要 `require` 自引用或 `replace`；`Metrics` 是函数字段结构体，组合只用到 `sync/atomic`，不新增依赖。
2. **断言接收 `TestingT` 接口**（`Helper()` + `Fatalf()`），不 import `testing`：不进生产依赖图，基准测试与自定义 harness 也能用。
3. **`NewStreamTracker(base)` 先计数再转发** `base` 的回调，`StreamReady`/`CreditBlocked` 原样保留；同一个 tracker 可同时传给 `NewTransport` 与 `Mount`，一侧报告即计入活跃。
4. **`WaitNoLeaks` 必须轮询**：`StreamEnded` 可能由清理 goroutine 触发，`Close` 返回与回调之间没有顺序保证。`Fatalf` 之后显式 `return`——真实 `*testing.T` 会 `Goexit`，但只记录失败的 `TestingT` 会返回，少了这句就是死循环（本轮实测踩到）。
5. **静态分析仍排在 1.0 之后**，并放独立 `tools/` 子模块：`connectnats-vet` 需要 `golang.org/x/tools`，进主模块会扩大使用者的依赖图；`go vet -vettool` 只装自有规则，标准 analyzer 仍由另一条 `go vet ./...` 负责。

**已否决**：独立 `connectnatstest/` 子包（多一层目录，且发布形态要么并进主模块、要么自带 `go.mod`，两种都不如主包直接）；用 finalizer / `runtime.AddCleanup` 兜底（注册表持强引用，GC 看不到需要回收的对象，且会破坏「终止原因先到先得」与 `StreamEnded` 恰好一次）。

**后果**：`StreamTracker` 成为 v1.0.0 公开 API 的一部分，签名在 1.0 内冻结；它不改变运行期行为，也不出现在任何非测试路径上。

## ADR-051 `connectnats-vet` 走 `go vet -vettool`，只装自有规则

**背景**：三条检查——流必须 `Close`、一元调用必须有 deadline、handler 必须读 ctx——`go vet` 与 `golangci-lint` 都不提供：`bodyclose` 只认 `http.Response.Body`，`lostcancel` 只认 `context.WithCancel` 的 cancel，没有面向自定义类型的 `streamclose`。库能把调用方的错误变成有界且可观测，但阻止不了写错。

**决策**：

1. **形态**：独立二进制 + `unitchecker.Main(三条)`，用标准协议接入 `go vet -vettool=$(which connectnats-vet) ./...`，与 `x/tools/cmd/shadow` 同一种形态。
2. **不继承标准 analyzer**：`-vettool` 是整体替换，做超集就得逐版本跟进 `printf`/`lostcancel`/`copylocks` 等二十多个标准 analyzer，维护成本全在库这边。因此文档与 CI 都并列两条命令，并写明跑 `-vettool` 那条时标准检查不生效。
3. **放嵌套模块 `tools/`**：检查需要 `golang.org/x/tools`，进主模块会扩大使用者的依赖图；嵌套模块让 `./...` 在模块边界停下，主模块门禁不受影响，代价是 CI 需要一个单独的 `tools` job。
4. **规则只查非测试文件**：测试里的 `context.Background()` 由 `-timeout` 兜底，测试里漏关的流由 `StreamTracker` 在运行期抓。两者分工不重叠。
5. **保守优先**：流只要被 `return`、传参、存进变量/字段或被闭包捕获就放过；`WithCancel` 不报（调用方已有 cancel 句柄）；handler 只跟字面量。误报一次，用户就会关掉检查。
6. **抑制**：被报告那一行加 `// connectnats:allow`，不绑 `//nolint`。

**证据**：`tools/connectnatsvet` 的三个 fixture 包（`example.com/handler`、`example.com/stream`、`example.com/unary`）用 `analysistest` 的正反例钉住每条规则；对库自身与 `example/` 运行零告警；CI 的 `tools` job 跑 build/vet/test 并用工具反过来查库。

**已否决**：把标准 analyzer 一起编进二进制（维护成本全在库这边，收益为零）；做 golangci-lint 插件（用户必须自建 lint 二进制，插件 API 随大版本变）；只发独立 CLI（挂不到 `go vet` 的既有习惯上）；放到 1.0 之后（用户裁决：现在就做）。

**后果**：`tools/` 是 v1.0.0 树的一部分，按子模块规则单独打 `tools/v1.0.0`；它不改变主模块的依赖图、公开 API 或运行期行为。

## ADR-052 `example/` 拆成独立模块，把 OpenTelemetry 移出库的依赖图

**背景**：外部评审 E4/E5 指出 `go.mod` 把只被测试与示例使用的模块列为直接依赖。「OTel 示例的模块归属」（V2-P16-U，2026-12-03）当时裁决留在主 module，理由是嵌套模块不会被 `go build ./...`、`go vet ./...`、`go test ./...` 与 CI 覆盖，`replace` 还会让示例在本地看起来一直通过。这个理由的前提是「没有独立门禁」；现在 `tools/` 已有专属 CI job 与 `trustlab` 门禁，同样的机制可以给 `example/`。另外，用只 import 库的消费者探针核对：OTel 留在主 module 时，这些模块的 `go.mod` 哈希与间接依赖会进入消费者的 `go.sum`；移出后消费者的 `go.sum` 里 `opentelemetry` 条目为 0。

**决策**：

1. `example/` 自带 `go.mod`（`module github.com/chenjpu/connectnats/example`），用 `replace github.com/chenjpu/connectnats => ../` 指回仓库根。`replace` 只对示例模块生效，消费者看不到；示例也永远不会作为依赖被 import。
2. 库的 `go.mod` 只保留库与测试真正 import 的模块：`connect/v2`、`nats.go`、`protobuf`、`nats-server`（测试）、`nuid`（测试）、`goleak`（测试）。
3. 覆盖由三处补上：CI 的 `examples` job（build / vet / `test -race` / lint / `connectnats-vet` dogfood）；`trustlab` 的 `examples-checks` 门禁（C31）；`gofmt -l .` 仍然在根目录遍历文件系统，示例格式依旧被检查。
4. 示例与主模块的依赖版本同批升级，`go` 指令同为 1.27.4。
5. 示例不打独立 tag：它随 `main` 以 `github.com/chenjpu/connectnats/example` 模块路径提供，`go install .../example/server@latest` 解析为伪版本。

**证据**：`trustlab check` 33 gate / 44 mutation / 31 claim；`examples-checks` 在 `example/` 上跑 build、vet、`test -race`、lint、dogfood；消费者探针（只 import 库）的 `go.sum` 无 `opentelemetry` 条目。`go.mod` 从 28 条 require 降到 17 条：移出 13 个模块（`otelconnect`、`connect/v2` 的 v1 间接依赖、`otel`/`sdk`/`sdk/metric`/`trace`/`log`/`metric`、`auto/sdk`、`go-logr` 两件、`xxhash`、`uuid`），tidy 补入 2 个 `nats-server` 测试链上的间接模块（`testify`、`yaml`）。

**已否决**：继续留在主 module（旧理由已被独立门禁解决）；把 `internal/natstest` 也拆出去（测试需要包内访问，`nats-server` 只是测试依赖，拆出的收益小于维护成本）；提交 `go.work`（会把多模块构建状态与证据树耦合，收益主要在 IDE，用 `replace` 已足够）。

**后果**：库的依赖图净减 11 条 require；示例的所有命令必须以 `cd example` 为前提（README、`example/README.md`、`observability.md` 已改）；CI 多一个 `examples` job；冻结证据多一条 `examples-checks` 门禁。ADR-051 的 dogfood 范围相应调整为「主模块零告警，示例由 `examples-checks` 单独跑同一工具」，历史记录不改。

**补记（2026-12-10，发布后实测）**：第 5 条的措辞在 `v1.0.0` 打出来之后不再准确，两件事需要分开说。

- `go get github.com/chenjpu/connectnats/example@main` 解析为伪版本（`v0.0.0-20261210002704-f99c39f511cd`），说明示例模块以 `main` 提供这条路可行。
- `go install .../example/server@latest` 与 `@main` 都不行：父模块已有 `v1.0.0`，`@latest` 会选中父模块，报「does not contain package」；走 `@main` 时又会因为示例 `go.mod` 带 `replace` 而被 `go install` 拒绝（replace 会让模块被解释成与主模块不同的样子）。因此「装示例」只有一条可靠路径，就是 `cd example && go run ./server`，与「后果」里的前提一致。

`tools/` 侧实测相反，可以钉版本：`go install github.com/chenjpu/connectnats/tools/cmd/connectnats-vet@v1.0.0` 走 `tools/v1.0.0` 标签解析为 `github.com/chenjpu/connectnats/tools v1.0.0` 并安装成功，`tools/README.md` 的示例已从 `@latest` 改为 `@v1.0.0`。

---

## ADR-053 发布预算按 payload+header 计；超限后降级重试一次，codec 名构造期缓存

**背景**：1.0.0 发布后确认两项遗留。其一（N10）：`codecNames()` 每次调用都新建切片并逐个调用 `codec.Name()`，一元请求（`unary_server.go` 的 `newServerUnaryCall`）与每个 open 帧（`connectnats.go` 的 `openPolicy()`）都走它；`compressionList` 早已在 `newOptions` 构造期缓存，codec 侧漏了。其二：`encodeEndStream` 只用 `MaxPayload()` 比较 JSON payload 长度，不含 NATS 的帧头开销；nats.go 的预检是 `len(data)+len(hdr)`。因此 trailer 落在 `max_payload` 与 `max_payload-header` 之间时，编码器认为放得下，`PublishMsg` 却报 `ErrMaxPayload`；`publishEndLocked`、一元 `writeStatus` 与一元成功 `Send` 都只发布一次，对端收不到终态，只能等自己的 deadline。此前文档把它写成「发布失败只记 WARN + 计数」，对端可见行为是「什么都没有」。

**决策**：

1. **codec 名构造期缓存**：`options` 增加 `codecList`，由 `newOptions` 调用 `buildCodecNames()` 生成一次；`codecNames()` 返回该只读切片。一元请求与 open 帧共用，行为不变，只去掉每请求分配。
2. **end 帧重试**：`publishEndLocked` 首次发布报 `ErrMaxPayload` 时，用 `minimalEndPayload(err)` 再发一次——错误只保留原 `error.code`，成功发空载荷。仍失败才记 WARN + `publishFailures`。
3. **一元状态重试**：`writeStatus` 首次报 `ErrMaxPayload` 时，重建不带 `Connect-Res-*`/`Connect-Trailer-*` 的 header，并用 code-only 正文再发一次；保留 code 与 message。
4. **一元成功响应重试**：`Send` 首次报 `ErrMaxPayload` 时，去掉 metadata/trailer 重发，保留正文与编码 header。
5. **只重试一次**：重试不是循环；`max_payload` 小于约 30 字节（连 `{"error":{"code":"..."}}` 都放不下）时行为与之前一致，发布失败并计数。非 `ErrMaxPayload` 的错误不重试。
6. **规范口径**：`protocol.md` §7.2 规则 5 与 §12.4、`design.md` §6.2/§9、README「已知限制」统一写成「预算按 `len(data)+len(headers)` 计；首次发布超限时用最小载荷重试一次」。

**证据**：`TestCodecNamesAreCached`（同一底层数组）、`TestEndPublishRetriesWithoutTrailerOnMaxPayload`（payload 恰好放得下、payload+header 放不下，断言 code 到达且 trailer 被丢）、`TestUnaryStatusRetriesWithoutMetadataOnMaxPayload`（状态 code 到达、trailer 消失）、`TestUnarySendRetriesWithoutTrailersOnMaxPayload`（一元成功正文到达、trailer 消失）。`trustlab` 新增 gate `publish-budget`、claim `C32` 与 4 条变异（`codec-names-per-call`、`end-max-payload-no-retry`、`unary-status-no-retry`、`unary-send-no-retry`），四条变异全杀；默认规格为 34 gate / 48 mutation / 32 claim。四项本地门禁（`gofmt`、`go vet`、`golangci-lint` 0 issue、`go test -race`）在补丁提交上全绿。

**做不到的部分**：重试只覆盖 `ErrMaxPayload`；连接关闭、权限拒绝等失败仍只记 WARN + 计数。降级会丢掉 trailer 与 message（状态保留 message），客户端无法区分「服务端没写」与「被降级丢弃」——这与 1.0.0 的 §7.2 规则一致，不新增线字段。`max_payload` 小到连 code 都放不下时没有可用信号。证据仍只来自单机 loopback 与缩小 `max_payload` 的进程内 broker。

**已否决**：在 `encodeEndStream` 里精确扣除 NATS 序列化后的 header 长度（要复制 nats.go 的 header 编码，且 `nats.Header` 的序列化细节不是本库的契约）；把降级做成循环重试（每次只少一个字段，收益有限且会放大失败路径）；把 code 改成 `resource_exhausted`（调用方会误判为资源问题，早前 ADR 已否决）；为一元成功响应保留 trailer 而丢弃正文（正文是调用结果，不能丢）。

**后果**：1.0.1 是兼容补丁，不改线协议、Go API 或默认值；1.0.0 与 1.0.1 可混用。`codecNames()` 的返回值为共享只读切片，内部调用方不得修改；这是一条内部约定，不新增公开 API。

### ADR-053 复盘：门禁为什么没拦住（2026-12-10，只追加）

1.0.0 冻结时 `run` 报告 32 道门禁 + 1 项基准观测、44 个变异、31 条 claim 全绿，但上面两条行为仍不在覆盖范围内。三处原因都不是「测试跑少了」，而是「claim 列表没覆盖」：

1. **变异只锚「实现是否符合规范」，没锚「payload 与 payload+header 的差额」**。`byte-envelope` 只断言发送方把超限映射为 `ResourceExhausted`；`end` 的序列化降级只有「payload 超限」用例，没有「payload 放得下、payload+header 放不下」用例。因此这条路径在门禁与变异全绿时仍是盲区。
2. **评审点名的项没有进台账，等于没提**。N10 在外部评审里已指出，但没有进 `code-review-tracker.md`，也就没有对应的 claim、gate 或变异。台账是发布判据的唯一入口。
3. **文档承诺没人核对对端可见结果**。当时写「发布失败只记 WARN + 计数」，对服务端是准确的，但没有回答「对端看到什么」，读起来像调用方至少能拿到一个错误。规范缺一条对端可见性断言。

据此收紧冻结准入条件，三条同时适用：

1. 评审的每一条必须以「已修 / 不修+理由 / 1.x 候选」三态进台账，否则不算处理过。
2. 终结与错误路径的 claim 必须写对端可见结果，并至少配一条缩小 `max_payload` 或杀掉服务端的对抗性用例。
3. 文档里每个「失败时……」的句子都要有一条对端断言兜底，不能只凭日志与计数。

本次补的四个测试、gate `publish-budget` 与 claim `C32` 按这个口径加入；`rejectUnary` 仍只发布一次，已登记为剩余盲区。补丁与 1.0.0 同日出现，说明冻结前的最后一遍应当按「对端可见行为」重读变更，而不是只看门禁是否全绿。

---

## ADR-054 被拒绝的一元请求也按 payload+header 预算降级重试一次

**背景**：ADR-053 修了 `end` 帧、一元状态与一元成功响应三条路径，`rejectUnary` 留作剩余盲区（tracker §10）。它在三类情况下被调用：协议校验失败（`rejectUnaryRequest`）、运行期拒绝（预算、并发、关停直接调用）、以及未知方法。三者都只发布一次；拒绝文案本身会嵌入 procedure 与 subject，长 procedure 足以让 header 超过预算，于是调用方收不到 code，只能等到自己的 deadline——与 ADR-053 修掉的是同一类洞。

**决策**：

1. `rejectUnary` 拆出 `publishRejection(reply, err, withMessage)`；首次发布报 `ErrMaxPayload` 时用 `withMessage=false` 再发一次，正文用 `minimalEndPayload(err)`。
2. 重试丢弃 message 与 details、保留 code；只重试一次，非 `ErrMaxPayload` 不重试；code-only 仍放不下时与之前一致（WARN + 计数）。
3. 与 `end`/状态/成功响应三条路径共用同一套最小载荷构造，不新增第二套降级逻辑。

**证据**：`TestUnaryRejectRetriesOnMaxPayload`——用 300 字符 service 名让「procedure 与 subject 不匹配」的拒绝文案超限，断言 `InvalidArgument` 到达且 message 为空。`trustlab` 新增 gate `reject-publish-budget`、claim `C33` 与变异 `unary-reject-no-retry`，默认规格 35 gate / 49 mutation / 33 claim。

**做不到的部分**：与 ADR-053 相同——只覆盖 `ErrMaxPayload`；降级后调用方无法区分「服务端没写 message」与「被降级丢弃」；`max_payload` 小到连 code-only 都放不下时没有可用信号；证据仍只来自单机 loopback 与进程内 broker。

**已否决**：为拒绝路径保留 message 而丢弃 code（code 是调用方唯一可编程的信号）；把降级做成循环（每次只少一个字段，收益有限）；把这条路径做成「只记 WARN、不算契约」（与 ADR-053 的口径冲突：拒绝本身就是终态）。

**后果**：1.0.2 是兼容补丁，不改线协议、Go API 或默认值；1.0.0/1.0.1/1.0.2 可混用。服务端四条对端可见的终态发布路径（`end` 帧、一元状态、一元成功响应、一元拒绝）现在都带一次降级重试。

---

## ADR-055 锁外发布留到 1.1：先把窗口与代价变成可复现的数字（C6）

**背景**：外部评审 C6（台账 `R-P1-04`）指出网络 I/O 在流状态锁内。ADR-039 第 3 条在 1.0 前否决拆 `sendMu`/`mu`；ADR-045 把 C6 登记为「1.0 后」，触发条件是「出现背压尾延迟的真实测量（跨机器或网关），且 `readLoop` 阻塞可复现」。当时只有静态判断，没有数字，因此也无法判断修复值不值。现在有两条用例，默认配置下可跑：

| 用例 | 钉住的事实 | 本机实测 |
|---|---|---|
| `TestPublishHoldsStreamLockAcrossSocketWrite` | 32 KiB 响应写满 nats.go 的写缓冲后，写系统调用发生在持 `mu` 的 goroutine 里 | 持锁 400 ms（即 `FlusherTimeout`），并发 `Lock` 等约 350 ms |
| `TestStalledPublishStopsTheReader` | 同一时刻交给 reader 的下一帧连 `late()` 都过不去，因为它的第一步就要 `mu` | 一帧 ping 在 reader 里等了约 350 ms，直到那次发布结束 |

这两个数字都等于写超时，不是固定开销：正常路径上 `PublishMsg` 只把消息追加进 32 KiB 写缓冲、不碰 socket，锁只持有一次缓冲追加的时间。窗口只在「对端不读且缓冲已满」时打开；默认 `FlusherTimeout` 为 1 分钟，最坏窗口与之同量级。一元路径不同：`serverUnaryCall.Send` 在发布前解锁（ADR-041 的 `sending` 守卫要求），所以本条只针对帧式流。

**决策**：

1. **1.0.x 与 1.1 的第一个批次都不修**，C6 留在 `optimization-plan.md` §3.3 的候选表里。今天的数据来自单机合成阻塞（`net.Pipe` 另一端停止读取），不是真实部署的尾延迟测量，ADR-045 的触发没有成立；「reader 停住」在单机可以复现，但那是本用例自己构造的场景。
2. **触发收窄**（supersede ADR-045 的 `C6` 行，不放宽）：出现真实部署里「同进程内一个慢消费者让同一条流的其它操作停顿」的 pprof/trace 证据，**并且**原型证明修复能改善它。后半条是新增的：把发布挪出去会改变 `seq` 顺序与「`end` 是最后一帧」，没有 A/B 就不该承担这个风险。
3. **修法只有两条，都要求独立批次**：
   - **每流写协程**：`Send` 入有界队列，写协程串行发布，`end` 排在队尾。它一次解决顺序与阻塞两件事，代价是每条流多一个 goroutine 与一个队列，`StreamTracker`、`WithMaxConcurrentCalls`、`WithSendStallTimeout` 的语义都要重新写清楚。
   - **推广 ADR-041 的 in-flight 守卫**：发布前在锁内标记，终止帧排队等它完成。它不改 goroutine 数量，但 `seq` 提交、credit 记账、`headersFlushed` 三处后置逻辑要在两端各写一遍对偶版本，仍是两份实现。
4. **不把调小 `FlusherTimeout` 当修复**：那只是缩短窗口，写不动时锁仍被持有，而调小会让正常慢链路误报。

**证据**：`TestPublishHoldsStreamLockAcrossSocketWrite`、`TestStalledPublishStopsTheReader`，裸跑与 `-race` 各 3 次通过（竞态运行时只放大耗时，不改变「谁在等锁」）。前一版只有 `mu` 探针，本 ADR 补的 reader 用例才是 C6 说的问题本身。

**做不到的部分**：没有跨机器、网关或真实 broker 的尾延迟数据；没有写协程原型，因此「修复能改善」在触发成立前无法证明；两条用例断言的是当前行为，修复后必须反转而不是删除；队列填满后的 `DataLoss` 连锁只由既有队列用例覆盖，本批没有再复现一次。

**已否决**：在 1.0.x 里把 `PublishMsg` 直接挪到锁外（两条并发 `Send` 会把 `seq` 发布成乱序，`end` 也可能插在数据帧中间）；用无界异步队列换掉阻塞（把背压换成内存失控，`WithSendStallTimeout` 同时失去意义）；只测小载荷（小响应根本不碰 socket，测不出窗口）。

**后果**：C6 在 1.1 候选表里带着两条用例、两条修法与收窄后的触发；`design.md` §7.6 与台账 §13.3 引用本条。1.0.x 行为不变。

---

## ADR-056 锁外发布的机制用 A/B 验证过；顺序与终态的代价还没付（C6）

**背景**：ADR-055 把 C6 的触发收窄为「真实部署 trace 证据 + 原型证明修复能改善」，并写明当时没有原型。本 ADR 补一个：`lock_scope_writer_test.go` 带构建标签 `c6proto`（默认不编译、不进 CI），用同一个 400 ms 写超时的停滞 socket 跑两臂，唯一差别是发布是否在 `mu` 内。

**证据**：`go test -tags c6proto -run TestWriterPrototypeUnblocksReader -v .`

| 臂 | 发布阻塞 | 200 ms 窗口内 reader 完成 |
|---|---|---|
| 发布在 `mu` 内（现状） | 400 ms（持锁） | 0/200 |
| 发布在写协程里（原型） | 400 ms（不持锁） | 200/200 |

裸跑与 `-race` 各 3 次结果相同。

**决策**：

1. **机制成立**：把发布挪出 `mu` 后，reader 不再被一次停滞的写挡住。调用方的 `Send` 仍然要等这一次写，这是应有的语义——「发布成功后才提交 `seq` 与 credit 记账」不变。
2. **这不满足 ADR-055 的触发**。原型没有碰到写协程真正的难点：`seq` 与 `end` 的顺序、终止帧与数据帧同队、credit 记账的所有权、`StreamTracker` 与 `WithMaxConcurrentCalls` 的生命周期语义。这些仍要独立批次。
3. **构建标签是刻意的**：它是可复跑的实验，不是实现；默认构建、`go vet ./...`、CI 全部看不见它。改动 `publishRawLocked` 的锁范围之前，先跑这条用例取两臂数字。

**做不到的部分**：只有服务端 `serverStream`，没有客户端；没有真实部署的尾延迟 trace，ADR-055 的第一个条件仍未满足；原型不含终止帧，所以「`end` 最后」在原型里没有被证明。

**已否决**：把两臂合成「通过即认为 C6 已修」的用例（第二臂是假设，不是被测代码）；让原型直接长成实现（顺序与终态会在没有证据的情况下进入 `main`）。

**后果**：C6 仍是 1.1 候选；台账 §13.3 引用本条。ADR-055「没有原型」一句由本条更新，其余不变。

---

## ADR-057 补上三处「写了但没生效」的 lint 配置；拆掉全树最复杂的 `options.validate`

**背景**：ADR-039 的「后果」、`dev-environment.md` §2 与台账 §13.1 都把「`//nolint` 必须写理由」「`dupl` 只收敛纯组装」写成了约定，但机器侧没有兑现：`godox` 只在 `settings` 里、从未进 `enable`（与 1.0.0 之前的 `funlen` 同一类空转）；`nolintlint` 从未启用，所以无理由的 `//nolint` 只是「评审时会有人提」；`dupl` 用默认 150，ADR-039 点名可收敛的 `metricsEndInfo` 重复仍在。另外 `options.validate` 的复杂度 28 是全树最高，它当初的 `//nolint` 理由是「分组会掩盖组合冲突」，本轮实测分组后最大只有 10，理由不成立。

**决策**：

1. **`godox` 进 `enable`，关键字保持 `FIXME`**：`TODO` 是「计划中的事」，`FIXME` 是「已知有问题」，只有后者出现即失败。全树 0 命中，启用是免费的。
2. **`nolintlint` 开 `require-explanation` 与 `require-specific`**：现存 6 条全部点名 linter 并写了理由；未使用、没写理由或没点名 linter 的 `//nolint` 直接失败。这样「删 nolint 必须是真拆小了」从文档约定变成机器检查。
3. **`dupl.threshold: 100`**（默认 150）：唯一超线处是两端 `metricsEndInfo` 的 16 行纯组装。抽 `metrics.go` 的 `endSnapshot` 与 `apply`，两端各留 5 行——锁内取数、锁外组装，与既有的「终止路径先快照队列」注释一致。不做 80/60：ADR-039 已论证两端是「同一协议步骤 + 各自状态」，压太低会把合法对偶判成重复。
4. **`options.validate` 拆成四组**：`validateSubjects`（前缀与队列组）、`validateEncoding`（codec / compressor / 压缩阈值）、`validateBuffers`（窗口、字节预算、单帧上限）、`validateTimeouts`（keepalive、并发、stall、调用与流时长）。分组顺序与原实现完全一致，错误文案逐字保留，`validate` 只剩四次调用（复杂度 4），删除该函数的 `//nolint:gocyclo`。
5. **不发版本**：只动 lint 配置、内部组装与一个私有校验函数的形状，模块使用者不可见；`CHANGELOG` 不为内部门禁开版本。

**证据**：四道门禁全绿（`gofmt -l .` 无输出、`go vet ./...`、`golangci-lint run ./...` 0 issue、`go test -race -count=1 ./...` 通过），`TestBenchmarkBudgets` 通过（三条热路径的分配未变）。`gocyclo` 命中从 7 降为 6：`keepaliveLoop.step` 25、`unaryCall.Receive` 24、`dispatchUnary` 22、`Mount` 20、`handleReady` 18、`Service.dispatch` 16；`funlen` 仍是 `Mount` 与 `dispatchUnary`。`dupl` 阈值 100 下 0 issue。`options` 的既有用例覆盖全部错误文案与「第一个错先返回」的顺序。

**做不到的部分**：棘轮只阻止增长，6 条 `//nolint` 仍是 `optimization-plan.md` §3.2 #6 的推迟拆分；`dupl` 只测 token 重复，测不出语义重复；文档防漂移检查（ADR 编号唯一递增、文档里的 gate/mutation/claim 数与 `trustlab` 规格一致）本轮不做。

**已否决**：一次把剩下 6 个函数都拆了（每个都有独立的「为什么拆开更差」理由，混在一批里无法逐条复核，且会掩盖行为变化）；`dupl` 压到 80/60；把 `godox` 关键字放宽到默认全量（`BUG`/`HACK` 常出现在解释「为什么不这么做」的注释里，会误报）；把四组校验做成表驱动（错误文案与顺序会变成数据，读起来离原逻辑更远）；为这批开 1.0.3。

**后果**：`.golangci.yml` 的注释、`dev-environment.md` §2、台账 §13.1/§13.4 与 `optimization-plan.md` §3.2 同步为 6 个 `//nolint`；ADR-039 的「后果」项已兑现，ADR-039 其余裁决不变。

---

## ADR-058 一元调用不再常驻等待 goroutine：`wake` 通道取代 `sync.Cond`（兑现 ADR-045 的 `context.AfterFunc` 行）

**背景**：ADR-045 把「`context.AfterFunc` 替代 `watchContext`」登记为 1.0 后，触发条件是「基准证明每调用一个 goroutine 的成本可测，且 Go 版本下限允许」。成本此前只是估计（外部评审给的量级是亚微秒到约 1 µs）；真正限制机制选择的是另一半：`unaryCall.Receive` 在 `sync.Cond` 上等待，条件变量无法被 `ctx.Done()` 唤醒，所以旧实现必须为每次调用常驻一个 goroutine 去 `<-ctx.Done()`。

**决策**：

1. **用 `wake chan struct{}` + `wakeOnce` 表达「状态变了」**：`deliver`、`abort`、`Close` 在改完状态后关闭它；`Receive` 在 `select { <-wake; <-ctx.Done() }` 上等，醒来后自己检查 `ctx.Err()` 并走 `onContextDone`。等待期间零 goroutine；通道分配与原来的 `sync.Cond` 分配对等，因此这不是「用分配换 goroutine」。
2. **删除 `unaryCall.watchContext`**：一元调用的等待点就是 `Receive`，它自己就能观察 ctx 结束。`cleanup` 不需要 `stop()` 记账，成功路径上也不会因为 `cleanup` 里的 `cancel()` 触发一次多余的回调。
3. **响应校验从 `Receive` 抽成 `decodeResponse`**：只为了让 `Receive` 回到 `funlen` 的 60 条语句以内（不需要给 `Receive` 新加 `//nolint`）。`//nolint:gocyclo` 随之从 `Receive`（24）移到 `decodeResponse`（16），全树仍是 6 条，理由仍是「每条分支对应一种响应形态」。
4. **流式两条路径保留 `watchContext`**：帧式流的 ctx 结束可能发生在应用两次 `Send`/`Receive` 之间，甚至应用根本不在等待，只有常驻 watcher 能把终止推进到线上；一元调用没有这个窗口（`CallUnary` 的顺序是 `Send` → `CloseSend` → `Receive` → `Close`）。
5. **不发版本**：不改线协议、Go API 与选项默认值。

**证据**：新增 `TestUnaryInFlightGoroutines`（32 个在途调用，`caller` + handler 占 64 个 goroutine）：旧实现多出 96 个（= 3×32，含每调用一个 watcher），修复后连续 5 次运行都是 64；上限设为 72，留 8 个调度余量，超出的部分只可能来自 watcher 或泄漏。`BenchmarkUnary` 78 → 77 `allocs/op`、5900 → 5735 B（去掉 `sync.Cond` 与 `go` 的 method value，新增一个 `wake` 通道，净 −1；字节差来自 Cond 结构体与闭包），`bench_budget_test.go` 的记录值随之收窄到 77 / 5800 B，`TestBenchmarkBudgets` 通过。四道门禁：`gofmt -l .` 无输出、`go vet ./...`、`golangci-lint run ./...` 0 issue、`go test -race -count=1 ./...` 通过。

**做不到的部分**：一元调用在 ctx 结束、且调用方既不 `Receive` 也不 `Close` 时，资源不再由库自己释放（旧 watcher 会）；`CallUnary` 有 `defer stream.Close()` 兜底，直接拿 `ClientStream` 的调用方按 connect 的契约本来就要在读完后或放弃时 `Close`，`Transport.Close` 也仍会 abort 全部在途调用。`ns/op` 没有作为验收项：本机 loopback 的这段基准本身就写明「单次采样证明不了时间差」，收益只落在 goroutine 计数与分配数上。

**已否决**：外部建议的 `context.AfterFunc`。实测它把 `BenchmarkUnary` 从 78 抬到 82 `allocs/op`、5900 → 6106 B——每次调用要登记 `afterFuncCtx` 与 `stop` 闭包，而且回调在 ctx 取消时新起 goroutine，`cleanup` 的 `cancel()` 会让成功调用也触发一次，必须再加 `stop()` 记账才能避免；等于用热路径上的 4 次分配换一个异常路径的自愈。保留 `sync.Cond` 只换 watcher 的形式（Cond 不能被 ctx 唤醒，最后还是要一个 goroutine 或轮询）。顺手把流式两条 watcher 也换掉（见决策 4，没有同等的量化收益）。为这批开 1.0.3。

---

## ADR-059 两条 1.0 后候选项按 profile 关闭：`Dropped()` 检查与 `metricsInfo` 惰性构造（supersede ADR-045 的两行）

**背景**：ADR-045 给这两项各写了一个可测量的触发条件——`Dropped()` 检查降频要「profile 证明订阅锁争用来自这里」，`C8#6` 的 `metricsInfo` 惰性构造要「profile 显示每次调用的加锁进入热点，当前仅每次调用一次」。触发条件一直没测，两项就以「1.0 后」的名义挂着，既不能开工也说不清为什么不关。

**决策**：

1. **`R-P2-04` 关闭，不改代码**：`runPool` 每条消息读一次 `sub.Dropped()`，但同一条订阅的锁在 nats.go 侧只做一次非阻塞 `select` 发送或慢消费者判定，本身极短；本机把两个池都打满也量不出争用（见证据）。因此不做降频、不重写 `runPool`，`optimization-plan.md` §3.2 的 `#5 poolSub` 也随之一并关闭——它的前提就是这次重写。
2. **`C8#6` 的剩余半边关闭**：`metricsInfo` 保持每次调用构造。`Service.closed` 原子化已在 1.0 交付（`R-P2-22` 的前半），本 ADR 只关掉「惰性构造」这一半，没有代码改动。
3. **触发条件换成「一条可复现的命令 + 当前数字」**：只有真实部署的 mutex/CPU profile 里这两项进入前列时才重开，重开时按 §3.2 `#5` 的做法一次改到位，不做局部降频。
4. **不发版本**：本条不改代码、不改文档承诺，只换台账状态。

**证据**：`BenchmarkUnaryParallel-24`（i7-13700F，WSL2，进程内 nats-server，loopback，3 s，320,137 次调用，11,002 ns/op）同时压到服务端请求池与客户端响应池：

- mutex profile（`-mutexprofile`，delay 合计 197.48 s）：`(*Subscription).Dropped` 累计 **0.12 ms**（0.00006%），`runPool` 整个循环 **2.94 ms**（0.0015%），其中 1.43 ms 还是 `unaryCall.signalLocked` 的 `closechan`。延迟大头是进程内 nats-server 自己的锁与 inline 的 `sync.(*Mutex).Unlock`（95.37%），不是池循环。
- CPU profile（`-cpuprofile`，19.57 s 样本）：`Dropped` **0 个样本**；`metricsInfo` 累计 **0.02 s**（0.1%），其中 `Service.SubscriptionCount` 0.02 s（0.2% cum）。两者都进不了热点。
- 复现：`go test -run '^$' -bench '^BenchmarkUnaryParallel$' -benchtime 3s -mutexprofile m.out -cpuprofile c.out .`，再 `go tool pprof -top -focus=Dropped m.out` / `-focus=metricsInfo c.out`。

**做不到的部分**：这是单机 loopback；交叉验证需要部署侧的 profile，本机拿不到。mutex profile 只记「等锁」的时间，不记无争用锁的 CPU 成本——所以同时看了 CPU profile，两者都没把这两项排进热点。慢消费者把池队列压满的场景属于 C6（ADR-055/056），有独立探针，不在本条结论里。

**已否决**：按「每 N 条」或定时器给 `Dropped()` 降频。那会把丢包检测的语义从「每条消息前」变成「最多晚 N 条或一个周期」，而这个代价没有任何测量支持；真出现争用时正确做法是 §3.2 `#5` 的单点重写（丢包检测只留一处），不是带陈旧的计数器跑。把 `metricsInfo` 改成惰性构造只为省一次加锁（外部评审也承认「当前仅每次调用一次」），在没有 profile 支持时只是增加状态。

---

## ADR-060 编码/解压缓冲保持每消息分配：分配 profile 不支持池化（supersede ADR-045 的「header/缓冲池化」行）

**背景**：ADR-045 把「header/缓冲池化」登记为 1.0 后，触发条件是「分配 profile 排名靠前，且池化不引入跨流生命周期错误」。ADR-059 的 mutex/CPU profile 不能回答分配问题，所以另外用 `-memprofile -memprofilerate=1` 取了一份 alloc_space。

**决策**：

1. **不池化 `encodeMessage` 的 `bytes.Buffer`**：它在默认路径（无压缩）占 4.29 MB / 115.65 MB（3.71%，按 cum 排第 9），其中 `bytes.Buffer.grow` 2.46 MB（2.13%）。同一份 profile 前面的分配是每次调用的构造（`newUnaryCall` 15.95%、`newServerUnaryCall` 15.44%）与 nats.go 的 `readMIMEHeader`（14.78%），缓冲区不在「排名靠前」这一档。另一方面，这个缓冲区最终以 `[]byte` 交给 `PublishMsg`，池化等于把一块刚交出去的内存放回共享池，正是触发条件里点名的生命周期风险，为 2% 的字节不值得。
2. **不池化解压缓冲**：`decompressMessage` 在 identity 路径直接返回入参切片（0 分配），只有启用压缩时才有 `io.ReadAll` 的 `data`；压缩是显式 opt-in，且 ADR-045 的同一轮已把「压缩本身是优化」证伪。真正与解压路径有关的固定开销是 `bytes.NewReader`（1.83 MB，1.58%），换掉它属于另一个更小的改动，不在本条。
3. **触发条件保留但改写**：只有出现「压缩占主导的部署」且 profile 里缓冲区进入前 5，才重开；重开时的形状是每流 scratch（不跨流复用、不交给 nats.go），而不是全局 `sync.Pool`。
4. **不发版本**：无可观察变化。

**证据**：`BenchmarkUnaryParallel`，20,000 次调用，`-memprofile -memprofilerate=1`，alloc_space 合计 115.65 MB：`encodeMessage` cum 4.29 MB（3.71%），`decompressMessage` 不在前 25（identity 路径 0 分配），`bytes.Buffer.grow` 2.46 MB（2.13%）；前四名是 `readMIMEHeader` 17.09 MB、`newServerUnaryCall` 13.43 MB（15.44% cum）、`newUnaryCall` 13.20 MB（15.95% cum）、`(*Conn).processMsg` 13.12 MB。命令：`go test -run '^$' -bench '^BenchmarkUnaryParallel$' -benchtime 20000x -memprofile m.out -memprofilerate=1 .`，`go tool pprof -sample_index=alloc_space -top m.out`。

**做不到的部分**：这份 profile 只覆盖默认（identity）路径，压缩路径的缓冲区没有被测；也没有跨机器数据——但分配数与机器无关，这一条不受影响。更值得做的分配优化是每次调用的构造分配（两端各约 15%），它不是本行登记的项，需要单独测量与 ADR。

**已否决**：为 `encodeMessage` 引入 `sync.Pool`（交出去的切片与池的生命周期冲突，收益 2%）；用固定大小的栈上数组替代 `bytes.Buffer`（`max_payload` 可到 1 MiB，栈上放不下，逃逸分析也会把它搬到堆上）；把 `bytes.NewReader` 换成自定义 reader（省 1.6%，但为 1 次分配引入一个新类型，收益与维护面不成比例）。

---

## ADR-061 每次调用的构造只留必要对象：`sync.Once` 字段与一元不派生 ctx（supersede ADR-060「做不到的部分」）

**背景**：ADR-060 的 alloc_space 里，两端构造的 cum 排在第二、第三——`newUnaryCall` 15.95%、`newServerUnaryCall` 15.44%。ADR-060 自己写着「更值得做的分配优化是每次调用的构造分配（两端各约 15%），它不是本行登记的项，需要单独测量与 ADR」。这一条把该项补上。

**决策**：

1. **两个 `sync.Once` + 闭包对改成结构体字段 + 方法**。`unaryCall` 与 `clientStream` 为了让 `releaseSlot`/`detach` 幂等，都在构造里先 `var once sync.Once` 再赋一个闭包；两个 `once` 逃逸到堆、两个闭包各分配一次，每次调用/每条流 4 个对象。改成 `slotOnce`/`detachOnce` 字段 + 方法后为 0（`clientStream` 复用已有的 `transport` 字段）。两者都只是释放动作，不引入新状态；结构体大小不变（`unaryCall` 336 B，`clientStream` 688 B，仍在原来的 size class）。
2. **一元不再派生 ctx**。派生 ctx 是 `sync.Cond` 时代给 `watchContext` 用的；现在每个终止路径都先落 `terminal` 再 `signalLocked`，`cleanup` 自己关 `wake` 就足以唤醒等待中的 `Receive`。`unaryCall.ctx` 直接用调用方的 ctx，删掉 `cancel` 字段。唯一的行为变化是：`Send` 里阻塞的自定义 codec 不再看到本地取消（调用方 ctx 仍是上界）；标准 codec 都在内存 buffer 上，不阻塞。
3. **流式保留派生 ctx**。`clientStream` 的 reader 与排队帧依赖它，`cleanup` 也靠它叫停仍在跑的 `Send`/`Receive`。
4. **服务端构造不动**。`CallInfo`/`ServerInfo` 是 handler 可见的每调用状态，而 metadata 的方向校验（N11）就在把它拷进去的同一遍循环里；惰性化会把校验推迟。handler ctx 必须能被 `cleanup` 取消，`WithCancel`/`WithTimeout` 保留。
5. **`ServerURL` 继续每次 `ConnectedUrlRedacted()`**。缓存会在重连后报告旧地址，redaction 又不能省（URL 里可能有凭据）；代价 31 B/次，记为必要成本。
6. **不发版本**：无 API、线协议、选项默认值变化。

**证据**（本机 linux/amd64，i7-13700F，WSL2，进程内 nats-server，loopback）：

- 逐行归因（`-memprofile -memprofilerate=1`，20,000 次一元调用，`alloc_objects`）：`context.WithCancel` **40,002**（2/次）、`slotOnce` **15,340**、`releaseSlot` 闭包 **20,001**、`detachOnce` **19,990**、`detach` 闭包 **20,001**——这五项是全部收益。保留的是每调用状态：`&unaryCall{}` 20,001、`respInbox` 拼接 20,001、`wake` 20,001、`ClientInfo` 20,002、`ConnectedUrlRedacted` 20,082、`attach` 46,120。
- `BenchmarkUnary`：**77 → 70** `allocs/op`，**5735–5750 → 5449–5494 B/op**；`TestBenchmarkBudgets` 收窄到 **70 / 5500 B**。
- 新增 `BenchmarkBidiOpen`（冷 bidi：open + 一次往返 + close；`BidiPingPong` 明确不含 open）：**169–170 → 164** `allocs/op`，约 **14.8 → 14.2 kB/op**，连续 5 次 164。`BenchmarkBidiPingPong` 仍是 46（它不构造流）。
- 复现：`go test -run '^$' -bench '^(BenchmarkUnary|BenchmarkBidiOpen)$' -count 3 .`；分配归因用 `-benchtime 20000x -memprofile m.out -memprofilerate=1` 与 `go tool pprof -sample_index=alloc_objects -list=newUnaryCall m.out`。

**做不到的部分**：

- 剩下的是必要的每调用状态，不是开销：结构体本身、响应 inbox 字符串、`wake` 通道（1 次分配）、`ClientInfo`、服务端 `CallInfo`/`ServerInfo`、handler ctx。再压就要拆结构体（多一次间接）或把「通道关闭」与「ctx 结束」两种终止信号合并，本批不做。
- 服务端构造（15.44%）只做了归因，没有减少；行级对象都是被后续代码引用的状态。
- `BenchmarkBidiOpen` 不进 `TestBenchmarkBudgets`：`-benchtime` 不是整除（如 200x）时 `allocs/op` 会少 1（构造与 setup 的摊销），做成断言就是 flaky；它作为观察基准记录数字。
- 单机 loopback；分配数与机器无关，`ns/op` 不作断言。

**已否决**：用 `sync.Pool` 复用 `unaryCall`（它持有 `nats.Msg`、通道与调用方 ctx，跨 goroutine 的回收点不可判定，这正是 ADR-060 拒绝池化的同一类风险）；在 `Transport` 上缓存 `ServerURL`；把服务端的 `CallInfo` 改成惰性构造；保留一元派生 ctx 只为与流式「对称」。

---

## ADR-062 入站队列排空后复用底层数组（`recvFlow.pending` 的每次收帧分配）

**背景**：ADR-060 的 alloc_space 与 ADR-061 的 alloc_objects 都只覆盖构造与发送侧。`BenchmarkBidiPingPong` 的 alloc_objects 里，`(*recvFlow).admitLocked` 的 append 每次往返固定 2 次分配（20,000 次往返 40,006 个对象，客户端与服务端各一），每次 80 B。原因是 `popLocked` 用 `pending = pending[1:]` 消费：队列深度为 1 时（ping-pong 的常态）一次 append 后 cap 恰好为 1，pop 把 cap 降到 0，下一帧只能重新分配。分配率只与收帧数有关，与队列深度无关。

**决策**：

1. `recvFlow` 增加 `head`，`pending[head:]` 才是未投递消息。`popLocked` 先把槽位置零（保持「不滞留载荷」的既有性质）再前移 `head`；`head == len(pending)` 时把切片截回 0、`head` 归零。
2. `queueLocked` 在 `len == cap` 且 `head > 0` 时先把存活消息拷到数组头部并清零尾部，再 append；只有在没有已消费槽位时才让 append 扩容。这样数组规模跟随「同时排队的条数」而不是「收过的帧数」，避免一个深度恒为 1、永不排空的流把数组涨到与帧数同阶。
3. `len(pending)` 不再等于队列深度：新增 `queuedLocked()`，两端的 `receiveOne`、`finalizeLocked`、`countLocked` 与测试取样都改用它。取值的表达式变了，断言与不变量没有变。
4. 不动 `frameQueue`（通道），不动窗口/预算语义，不引入固定容量的环形缓冲：`head` + 排空回收是能去掉这次分配的最小改动，没有容量上限要调。

**证据**（本机 linux/amd64，i7-13700F，WSL2，进程内 nats-server，loopback）：

- 归因：`go test -run '^$' -bench '^BenchmarkBidiPingPong$' -benchtime 20000x -memprofile m.out -memprofilerate=1 .`，`go tool pprof -sample_index=alloc_objects -list=admitLocked m.out`：append 行 40,006 个对象（2/op）。
- `BenchmarkBidiPingPong`：**46 → 44** `allocs/op`，**2740 → 2576–2582 B/op**（`-benchtime 20000x` 与 `1s` 各 3 次均为 44）。`streamMessage` 为 80 B，2 × 80 = 160 B，与 B/op 的差值一致。
- `TestBenchmarkBudgets` 收窄到 **44 / 2650 B**；`BenchmarkUnary` 仍 70 / 约 5450 B（一元不走这条队列），`BenchmarkBidiOpen` 仍 164。
- 新用例 `TestRecvFlowCompactsInsteadOfGrowing`：128 次「收一帧、弹出到深度 1」后数组不超过 4 个槽；把 `queueLocked` 换回直接 append 时，该用例失败在 153 个槽。

**代价与边界**：数组在流存活期间保留到其高水位，而峰值本来就分配过同样大小；终止时 `clearLocked` 照旧置 nil。有限窗口下高水位受窗口约束，`WithWindow(0)` 下受对端发送量与字节预算约束（与改动前一致）。压实只在队列已满且存在空槽时发生，成本按释放这些槽的 pop 摊销。

**已否决**：`copy` 式弹出（每次 pop 移动整个队列，O(n²)）；预分配固定容量后继续从前端切片（每个 pop 仍烧掉一个槽，只是把分配摊薄）；用 `sync.Pool` 复用数组（ADR-060 的生命周期结论同样适用）；真正的环形缓冲（要取模索引与溢出策略，收益不抵复杂度）。

---

## ADR-063 每帧 header 的值数组不做（`R-P2-06` 按 profile 关闭）

**背景**：外部评审 P4 估计「发送一帧的 header 分配里，每个值各一个 `[]string{value}`；在 `frame` 里放一个 `[4]string`，让各值切同一块数组，一帧省约 3 次分配」。ADR-062 之后重新量一次发送侧，确认它到底省多少、代价在哪。

**实测**（`BenchmarkBidiPingPong`，20,000 次往返；本机 linux/amd64，WSL2，进程内 nats-server）：

- `setHeader` **80,034 个对象（4/op，每个发出帧 2 个）**，行就是 `headers[canonical] = []string{value}`，每处 16 B。
- `newFrame` **40,014 个对象（2/op，每个发出帧 1 个）**，行是 `map[string][]string{headerFrame: {string(kind)}}`。
- `strconv.FormatInt` 23,088 个对象（1.15/op）。
- 接收侧每帧的 `parseFrame` 是 2/op，但它分配的是 `*frame` 本身（收到的 header map 由 nats.go 提供，`canonicalizeHeaders` 在已规范时原样返回）。
- `frame` 为 **48 B**（size class 48）。

**三种改法与代价**：

1. **帧内嵌 `[4]string` + `used int`**（评审原提案）：`frame` 48 → **120 B**。发送侧每个帧的 3 个值切片（48 B）被数组替代，但帧本身多 72 B，净 **+24 B/帧**；接收侧同样多 72 B，且没有任何收益。按每次往返 2 发 2 收算，净 **+192 B/op、约 -6 allocs/op**——字节变差。
2. **帧内放 `*[4]string`**：`frame` 48 → **64 B**（+16 B/帧，4 帧/往返 = +64 B/op）；数组 64 B/帧替换 3 个切片 48 B/帧（+32 B/op），合计 **+96 B/op、-4 allocs/op**。仍然是用字节换对象数。
3. **每流复用一张 header map + 一个值切片**（唯一双向都赢的改法）：省 `setHeader` 4 次 + `newFrame` 2 次，约 **-6 allocs/op、-96 B/op**。nats.go v1.56.0 的 `PublishMsg` 在返回前把 header 序列化进池化的 buffer（`nats.go:4813-4832` 的注释写明「copies the headers into the writer's buffer before returning」），今天复用是安全的；但这让每条发送路径的正确性依赖一个未导出的实现细节，而且 ADR-060 已经以同一理由拒绝把 encode 缓冲区池化。这个交换不做。

**决策**：保持每帧一张 header map、每个值一个 16 B 切片；`R-P2-06` 关闭，不再单独立项。`TestBenchmarkBudgets` 的 44 / 2650 不动（ADR-062 已收窄）。

**边界**：`strconv.FormatInt` 的 1.15/op 要省只能借 `unsafe.String` 把栈上格式化的结果当 string 用，不为 1 次小分配引入 unsafe；`bytes.NewReader` 与 `encodeMessage` 的缓冲已在 ADR-060 裁决。benchmark 的对象数前十仍以 nats.go 的 `readMIMEHeader`/`processMsg`/`DecodeHeadersMsg` 为主，本仓库的每帧分配已经只剩必要的帧对象与协议值。

**已否决**：把 `[4]string` 嵌进 `frame`（接收侧白付 72 B/帧）；用指针数组换分配数（字节仍变差）；每流复用 header map（依赖 nats.go 的序列化时机）；为 `FormatInt` 引入 `unsafe.String`。

---

## ADR-064 每调用的小字符串不再现算（QueueGroup、inbox 校验、编码列表）

**背景**：ADR-061/062/063 之后，`BenchmarkUnary` 剩 70 `allocs/op`。再按 alloc_objects 归因，本仓库里还有三处每次调用现算的字符串，都不是协议要求的对象，只是「用现成的标准库函数最省事」：

- `CallInfo`/`ServerInfo` 的 `QueueGroup`：`queueGroupFor` 的 `base + "-" + service` **20,003 个对象（1/op）、937.64 kB（48 B/op）**。这个值由「实例的队列组基名 + 服务名」决定，`Mount` 时本来就为每个服务算过一次（`QueueSubscribe` 的参数），每次请求再算一遍只为了填 `CallInfo`。
- `validateInbox`：`prefix := inboxPrefix + "."` **10,564 个对象（0.53/op）** 加 `strings.Split(subject[len(prefix):], ".")` **20,001 个对象（1/op）**。函数只需要 token 个数、是否有空 token、最后一个 token，却为此分配一个 `[]string`。
- `headerList`：`strings.Split(value, ",")` **20,001 个对象（1/op）、16 B/op**。同样只需要按逗号走一遍。

三处合计约 **3.5 个对象/调用**，都在服务端一元的稳态路径上（`BenchmarkUnary` 每次调用服务端校验一次 inbox、读一次 `Connect-Accept-Encoding`、构造一次 `CallInfo`）。

**决策**：

1. `Service` 增加 `queueGroups map[string]string`，在 `Mount` 已经遍历 `services` 的同一轮里填好，`QueueSubscribe` 与两处 `CallInfo` 共用。`Mount` 返回前不会再写，读侧无锁；键空间是注册的服务数，不随流量增长。`CallInfo`/`ServerInfo` 的结构与字段不变，只是取值来源从现算改为查表。
2. `validateInbox` 用 `strings.CutPrefix` 取前缀，再按字节扫点号数 token、顺手拒绝空 token，最后用 `LastIndexByte` 取末 token。校验规则与顺序不变：空 subject、前缀、字符集、结尾点号、token 数、空 token、方向后缀；错误分支仍按原顺序返回，错误文案不变。
3. `headerList` 用 `strings.Cut` 逐段取逗号前的元素，`TrimSpace`、跳过空元素、拒绝元素内空白的规则不变；返回值仍是 `[]string`。

**证据**（本机 linux/amd64，i7-13700F，WSL2，进程内 nats-server，loopback）：

- 归因：`go test -run '^$' -bench '^BenchmarkUnary$' -benchtime 20000x -memprofile u.out -memprofilerate=1 .`；上述三处的逐行数字见背景。
- `BenchmarkUnary`：**70 → 66** `allocs/op`，**5454 → 5317–5318 B/op**（`20000x` 三次 66/5317–5318；`TestBenchmarkBudgets` 报 66/5324，预算收窄为 **66 / 5400**）。
- 改动后同一 profile：`validateInbox` 与 `headerList` 的 `strings.Split` 归零（合计只剩测试运行器的 408 个对象与 `Mount` 时 `validateSubjectPrefix` 的 12 个）；`queueGroupFor` 不再出现在对象列表中。
- `headerList` 仍有 1 个对象/调用：那是它返回给 `negotiateCompression` 的结果切片本身，不是拆分用的临时数组。`BenchmarkBidiPingPong` 44 / 2580 B、`BenchmarkParseFrame` 1 / 48 B 不变，`BenchmarkBidiOpen` 164 不变。

**代价与边界**：`queueGroups` 只增不减，生命周期与 `Service` 相同；查表以服务名为键，服务名来自已注册的订阅，不会未命中（未命中得到空串，与「未配置队列组」同义）。三处都不改协议、API、选项默认值；`CallInfo` 仍是每次调用一个新对象（ADR-061 的边界不变）。

**已否决**：把队列组缓存在 `options` 上（队列组按服务名区分，不是每实例一个值）；把 `CallInfo` 改成惰性构造（ADR-061 已裁决保留）；让两个校验函数共用一个手写迭代器（inbox 按点号、编码列表按逗号，且空 token 的处置不同，合并只会多一层条件）；`headerList` 改为返回拼接后的字符串（调用方还要再拆一次，反而多分配）。

---

## ADR-065 测试依赖留在主模块：`internal/natstest` 不拆，不引入 `go.work`

**背景**：外部评审 E4 要求把只被测试/示例使用的模块移出库的 `go.mod`，别放大使用者的依赖图。`example/` 与 OTel 依赖已按 ADR-052 拆出，E4 点名的依赖里只剩 `nats-server`（测试用）。`R-P2-12` 在 1.0 后重新核对：把 `internal/natstest` 拆成嵌套模块，是否真能把 `nats-server` 从根 `go.mod` 去掉，以及消费者侧实际会看到什么。

**事实**（2026-12-11，Go 1.27.4，WSL2 linux/amd64）：

1. **消费者侧的实际影响比评审描述窄。** 用只 import 库的探针模块（`go get github.com/chenjpu/connectnats@v1.9.9` + `go mod tidy`）核对：消费者 `go.mod` 与 `go.sum` 里 `nats-server` 条目均为 **0**，`go build ./...` 通过；只有 `go list -m all` 仍列出 **24** 个模块，其中含 `nats-server v2.15.3` 及其链（`antithesis-sdk-go`、`go-tpm`、`highwayhash`、`jwt/v2`、`testify`、`yaml`、`x/time`）。原因是 `nats-server` 是根模块的直接 require，MVS 要读它的 `go.mod` 参与版本选择；图修剪不会把它写进消费者的 `go.mod`。
2. **只拆 `internal/natstest` 不够。** 根目录仍有 10 个测试文件直接 import `github.com/nats-io/nats-server/v2/server` 来设置 `MaxPayload`、`MaxSubs` 或 ACL 用户：`acl_test.go`、`credit_test.go`、`pool_test.go`、`reconnect_test.go`、`server_boundary_test.go`、`server_pool_test.go`、`single_shot_test.go`、`size_test.go`、`stream_budget_test.go`、`unary_publish_test.go`。要真正去掉 require，`natstest` 必须先隐藏 `*server.Server` 与 `*server.Options`（不透明句柄 + 选项结构 + ACL 用户模型），再改这 10 个文件；这是纯测试重构，不改协议与 API。
3. **两种拆分机制都有硬代价。** 嵌套模块 + `go.work`：`go test ./...`、`go vet ./...`、`golangci-lint run ./...`（v2.15.0）在 workspace 下都通过（双模块探针验证），但 `go mod tidy` 在根模块无法解析嵌套模块——tidy 不读 workspace 的模块，按 import 路径去网络找并 404；根模块从此不能跑 tidy。改成根 `go.mod` `require` + `replace` 本地路径：tidy 能跑，但会把 `nats-server` 重新记为 `// indirect`（双模块探针复现），E4 的目标落空；而且 `replace` 会留在发布出去的 `go.mod` 里（虽被下游忽略）。
4. **ADR-052 已否决过 `go.work`**，理由是「把多模块构建状态与证据树耦合」。本次没有出现推翻该理由的新事实：收益仍只是消费者 `go list -m all` 的条目数，代价是主模块失去 tidy。

**决策**：保持现状。`internal/natstest` 与 `internal/testgate` 留在主模块；不提交 `go.work`；根 `go.mod` 继续把 `nats-server` 作为测试依赖直接 require。`R-P2-12` 关闭：E4 的 `example/`/OTel 部分已由 ADR-052 完成，`natstest` 部分按本条维持。

**证据**：消费者探针（`go.mod`/`go.sum` 各 0 条 `nats-server`、`go list -m all` 24 条、build 通过）；workspace 探针（test/vet/lint 通过，tidy 404）；`require`+`replace` 探针（tidy 后 `nats-server // indirect` 回到根 `go.mod`）；上面 10 个测试文件的直接 import 清单。

**已否决**：`go.work` + 嵌套 `natstest`/`testgate`（主模块失去 `go mod tidy`，且推翻 ADR-052 的裁决）；`require` + `replace`（tidy 把 `nats-server` 记回 `// indirect`，收益归零）；把测试改成外部包再搬到子目录（79/80 个测试文件是 `package connectnats`，需要未导出访问）。

**后果与复查条件**：消费者的 `go.mod`、`go.sum` 与构建产物本来就不含 `nats-server`，唯一可见差别是 `go list -m all` 的图。若将来 Go 让 `go mod tidy` 感知 workspace，或这 10 个文件因别的原因改成统一通过 `natstest` 配置，重开本条；验收标准是消费者 `go list -m all` 里 `nats-server` 消失，且根模块仍能 tidy。

---

## ADR-066 测试文件不按主题合并，重量级用例继续用环境变量跳过

**背景**：外部评审 E8 指出根目录约 100 个文件、约 60 个 `_test.go`，建议按主题合并测试，并把 soak/cluster/bench 用 build tag 或子目录隔离。1.0 后重新核对现状与代价。

**事实**（2026-12-11）：

- 根目录 112 个 `.go`：80 个 `_test.go`、24,949 行，32 个非测试文件；377 个顶层 `Test*`。
- 79/80 个测试文件是 `package connectnats`（只有 `example_test.go` 是 `connectnats_test`），依赖未导出字段与函数；Go 要求同包测试与包同目录，搬到子目录就必须导出内部实现。
- 重量级用例默认不跑：`TestSoak` 在 `CONNECTNATS_SOAK_DURATION` 未设时 `t.Skip`；`TestCluster*` 在 `CONNECTNATS_CLUSTER_URL` 未设时 `t.Skip`（只有 `CONNECTNATS_REQUIRE_CLUSTER=1` 才把跳过变成失败）；benchmark 只有带 `-bench` 才执行。实测 `go test -run '^(TestSoak|TestCluster.*)$' -v .` 只打印 SKIP；`go test -run '^$' ./...`（含编译）6.26 s。
- 61 个测试文件名被 `docs/` 引用，其中 29 个出现在 `docs/decisions.md`。ADR 只追加，按行号引用测试的审计链不能事后改；合并这些文件会让引用指向不存在的路径。
- 把 80 个文件按主题并成十几个，单个文件会到 1,500–2,500 行，`git blame` 与 review 的粒度变粗；收益只是目录里少几个文件，默认测试的编译与运行成本不变。

**决策**：保持「一个行为领域一个测试文件」的划分，不做主题合并；不给 soak/cluster/bench 加 build tag，也不搬到子目录。长用例继续用环境变量自跳过（默认可见、可编译、可 `-list`），nightly 用同一批测试名跑。`R-P2-15` 关闭。

**证据**：文件/行数/测试数统计；默认跳过实测；编译时间 6.26 s；docs 引用统计（61 个文件、29 个在 `decisions.md`）。

**已否决**：按主题合并（blame/review 粒度变粗，29 个 ADR 引用会断，收益只是文件数）；`//go:build soak` 一类 tag（默认 CI 不再编译，代码会腐烂；nightly 还要同步 tag，等于把「跳过」换成「隐藏」）；把测试搬到子目录（同包测试需要未导出访问，只为搬文件导出内部实现不划算）。

**后果与复查条件**：根目录文件数不再作为缺陷指标；若默认 `go test ./...` 的编译时间显著上升（例如超过 30 s）或测试文件超过 120 个，再评估按主题拆分或合并。

---

## ADR-067 常量 header 值共享，procedure 与 subject 同缓存，服务端请求体内嵌

**背景**：ADR-064 之后 `BenchmarkUnary` 仍是 66 `allocs/op`。对 20,000 次调用做 `-memprofile -memprofilerate=1` 归因，库侧还能动的固定开销集中在两处：`setHeader` **5.0/op**（客户端 4 个常量值 + 服务端响应 1 个），服务端 `newServerUnaryCall` 里单独分配的 `&streamMessage{}` **1.0/op**。`acceptEncoding` 从 1.0.2 起就是共享只读切片，其余常量值仍在每个请求上重建。

**事实**（2026-12-11，WSL2 linux/amd64，Go 1.27.4）：

1. `setHeader` 的 5 次分配合计 80 B/op，对应 `unary_client.go` 的 `Connect-Protocol-Version`、`Connect-Procedure`、`Connect-Codec`、`Connect-Content-Encoding` 与 `unary_server.go` 的 `Connect-Content-Encoding`。前三个中，版本号是全局常量，codec 与请求 coding 在 `options` 构造后不变；响应 coding 每请求协商，但取值为 `compressionList` 里的一项或 identity。
2. 共享切片的安全性有两条依据：nats.go 的 `Msg.encodeHeaders` 只遍历写入、`headerSize` 只读，随后 `publish` 在返回前用 `nc.bw.appendBufs(mh, hdr, data, _CRLF_BYTES_)` 拷贝；本库早在 `acceptEncoding` 上依赖同一行为，且 header map 每次发布都是新构造的，不会跨调用复用。
3. 流的 open/ready 帧同样每帧重建 `Connect-Frame` 的 `[]string{kind}` 与若干常量值；`streamTypeToken` 的输出是固定四个字符串之一。
4. `serverUnaryCall.request` 是构造期单独分配的 `*streamMessage`，只用于承载 `msg.Data` 与 `compressed`；`Receive` 把它置 nil 以尽快释放请求载荷。

**决策**：

1. **常量值全局共享**：`protocolVersionValue`、`headerValueTrue`、`frameKindValues`（九种帧）、`streamTypeValues`（四个名字）为包级只读切片；`options` 增加 `sendCodecValue`、`codecValues`、`codingValues`，在 `newOptions` 里一次建好。`setHeaderBool(true)` 直接写 `headerValueTrue`。
2. **procedure 与 subject 同缓存**：`Transport.subjects` 的缓存值由 `string` 改为 `methodRoute{subject, procedure}`，`routeFor` 一次返回两者；`unaryCall` 与 `clientStream` 各存一份 `procedureHeader`，发布时直接赋给 `Connect-Procedure`。缓存上界与失败不缓存的行为不变，`subjectFor` 保留为只取 subject 的薄包装，测试不改。
3. **新增 `setHeaderValue`**：把已规范化的保留名与只读值切片直接写入 map，跳过 `canonicalHeaderName` 的重复校验；键仍是本文件里的常量，`setHeader` 的程序员错误检查留给动态键。
4. **请求体内嵌**：`serverUnaryCall` 增加 `requestData streamMessage` 字段，`request` 指针指向它；`Receive` 仍然把指针置 nil 来丢弃载荷，`call.request == nil` 的既有断言与「零消息」分支语义不变，构造期少一次独立分配。

**证据**：

- `BenchmarkUnary`：**66 → 60** `allocs/op`，5317 → **5293–5302 B/op**（`20000x`，三次）；`TestBenchmarkBudgets` 收窄到 **60 / 5330 B**。
- `BenchmarkBidiPingPong`：43 → **42** `allocs/op`，2574 → 2547–2550 B；预算收窄到 **42 / 2570 B**。
- `BenchmarkBidiOpen`（观察项，不进预算）：164 → **145** `allocs/op`，约 14.2 → 13.8 kB/op；open/ready 两帧的常量值与帧名都命中共享切片。
- 归因复核：改动后 `setHeader` 不再出现在 `alloc_objects` 前列；服务端构造的 `streamMessage` 项消失。

**已否决**：把 procedure 值放进独立的全局/transport map（`routeFor` 已有有界缓存，第二次查表只为省 1 个 16 B 切片不划算）；把 `ServerInfo` 内嵌进调用对象（`CallInfo.TransportInfo` 是 handler 可见指针，会把整个调用连同请求载荷延长到用户丢弃 CallInfo 为止，ADR-061 的边界不变）；给 `setHeader` 增加共享值参数（动态键仍要走校验，两个函数比一个多分支清楚）。

**后果与复查条件**：共享切片是只读约定——只允许整片赋值，不允许 `append` 或原地改元素；违反会污染后续帧，且现有测试只在极端场景下才可能发现。若将来需要 per-call 可变 header 值，必须重新分配而不是复用。收益与机器无关；`ns/op` 只记录不断言。

**修正**：ADR-060「已否决 `sync.Pool` 复用编码缓冲」只针对缓冲池化，本条不涉及；编码缓冲仍是每次新建。

---

## ADR-068 两个每调用路由表改用普通 map + 锁，去掉 `sync.Map` 的节点与键装箱

**背景**：ADR-067 之后 `BenchmarkUnary` 为 60 `allocs/op`。`alloc_objects` 里还剩 `sync.Map` 的两处写入：客户端 `Transport.routes` 的 `Store`（`attach`）与服务端 `Service.cancelRoutes` 的 `LoadOrStore`（`registerUnary`）。每次写入贡献 2 个对象：一个 `internal/sync` 的 entry 节点，一个把 string 键装箱成 `any` 的 16 B 副本。两处合计 **4.0/op**，比 ADR-067 估算表里的「约 2」大一倍。

**事实**（2026-12-11，WSL2 linux/amd64）：

1. 这两个表都是「写一次、读一次」的调用登记表，不是读多写多的缓存：`routes` 在 attach 写、detach 删，demux 每条响应读一次；`cancelRoutes` 在 `registerUnary` 写、`unregisterUnary` 删，取消帧与 Shutdown 快照读。
2. `dispatch` 不能改读 `Transport.streams`（同一批键已存在那张表里），因为 `streams` 由 `mu` 保护，而 demux 每条消息取 `mu` 会与 attach/detach/Shutdown 争用；注释里原本就写明这一点。
3. 服务端 `cancelRoutes` 与 `unaryLive` 本来就要一起变动（注册时先查重再计数，注销时删除再减计数），共用 `mu` 后一次锁就能让路由与计数处在同一瞬态，`Shutdown` 的残留日志也不必再分两次采样。
4. `subjects`（procedure 缓存）与 `poolRoutes`（每条流一个、取消时读）继续用 `sync.Map`：前者是读多写少且写入只在 miss，后者不是每调用路径。

**决策**：

1. **客户端**：`Transport.routes` 改为 `map[string]clientCall`，由新的 `routesMu sync.RWMutex` 保护；`dispatch` 取 `RLock` 读出后立即释放再投递，`attach`/`detach` 取 `Lock`。锁序固定为 `mu → routesMu`（只有 `attach` 嵌套），`detach` 先动 `routesMu` 再取 `mu`，不存在反向嵌套。
2. **服务端**：`Service.cancelRoutes` 改为 `map[string]*serverUnaryCall`，复用既有的 `s.mu`；`registerUnary` 用存在性检查替代 `LoadOrStore`，`unregisterUnary` 在锁内删除并减计数，`dispatchCancel` 在锁内取指针后立即释放，`snapshotUnaryCalls` 在锁内拷贝，`logShutdownResidue` 一次读三个数。
3. **测试钩子**：`Transport.routeCount()` 与 `Service.cancelRouteCount()` 供测试断言「没有调用泄漏」，替代对 `sync.Map` 的 `Range` 计数；`syncMapLen` 仍用于 `poolRoutes`。

**证据**：

- `BenchmarkUnary`：**60 → 56** `allocs/op`，5302 → **5159–5167 B/op**（`20000x`，五次）；预算收窄到 **56 / 5200 B**。
- `BenchmarkBidiPingPong` 不变：42 / 2546 B（它不构造调用，路由表只在 open 时写一次）。
- `ns/op` 仍在 116–138k 区间，与改动前同分布；没有可测的锁开销。
- 全量 `-race` 通过；`registry_ceiling`/`registry_injection`/`termination_matrix`/`unary_collision`/`shutdown_residue` 的计数断言只换了取值方式，语义未改。

**已否决**：把 `routes` 分片（键空间是并发调用数，分片只会多一层间接与更多锁）；让 `dispatch` 读 `streams`（争用 `mu`，见事实 2）；把 string 键预装箱存进调用对象（读路径仍要 entry 节点，且给每个调用多加一个字）；对 `cancelRoutes` 单独加一把锁（`unaryLive` 与它必须同时变动，共用 `mu` 更简单）。

**后果与复查条件**：demux 每条响应多一次 `RLock`/`RUnlock`（两个原子操作），换掉每调用两次堆分配；如果真实部署里并发 attach 很高、`routesMu` 出现可测争用，再评估分片或回到 `sync.Map`。不改协议、API、选项默认值。

---

## ADR-069 一元调用复用编码缓冲：`PublishMsg` 返回即归还（supersede ADR-060 决策 1 与「已否决」第一条）

**背景**：ADR-068 之后 `BenchmarkUnary` 为 56 `allocs/op`。`alloc_objects` 里剩下的库侧固定开销是 `encodeMessage` 的 `bytes.Buffer`：客户端与服务端各一次，每次一个逃逸的 `Buffer` 结构体加一次 `grow`，合计 **4.0/op**。ADR-060 决策 1 明确否决过「池化 `encodeMessage` 的 `bytes.Buffer`」，理由是「缓冲区最终以 `[]byte` 交给 `PublishMsg`，池化等于把刚交出去的内存放回共享池」。这条把该前提按当前 nats.go 与当前发送路径重新核对。

**事实**（2026-12-11，WSL2 linux/amd64，Go 1.27.4；nats.go v1.56.0）：

1. `nats.go:4885 publish` 在返回前执行 `nc.bw.appendBufs(mh, hdr, data, _CRLF_BYTES_)`，把 header 与 payload 拷进写缓冲；`PublishMsg` 返回后调用方不再持有 `data`。ADR-067 已按同一行为共享 header 值切片，本轮把结论用到 payload 上。
2. 一元调用只发布一次：客户端 `Send` 一次、服务端 `Send` 一次（服务端在 `ErrMaxPayload` 时重发一次 header，payload 不变）。发布返回即可回收，回收点唯一且可判定。
3. 帧流不能照搬：`client_stream.go` 的 `outboundFrame.payload` 要等到窗口 credit 才发布，回收点跨 goroutine、不可判定。ADR-060 对这条路径的结论仍然成立。
4. `sync.Pool` 在每次 GC 清空私有/共享槽，池不会无限增长；再加 64 KiB 容量上限，避免单条大消息把大块内存钉在 P 上直到进程结束。

**决策**：

1. **拆出 `encodeMessageInto(buffer, …)`**：`encodeMessage` 保留原签名，内部新建 `bytes.Buffer` 后调用它；帧流的两个调用点不改。
2. **一元两处走池**：`unaryCall.Send` 与 `serverUnaryCall.Send` 从 `encodeBufferPool` 取 `*bytes.Buffer`，用 `defer releaseEncodeBuffer(buffer)` 在 `PublishMsg`（含重试）全部返回后归还。压缩路径的 marshal 缓冲在压缩完成后已不被 payload 引用，但仍在函数返回时归还，保证只有一条回收路径。
3. **上限与形状**：`releaseEncodeBuffer` 对 `Cap() > 64 KiB` 的缓冲直接丢弃，不 `Reset` 不入池；入池前 `Reset`，保留容量。
4. **只改一元**：`clientStream.encode` 与 `serverStream.marshalMessage` 继续每消息新建。

**证据**：

- `BenchmarkUnary`：**56 → 52** `allocs/op`，5166 → **4941–4950 B/op**（`20000x`，三次）；预算收窄到 **52 / 5000 B**。
- `BenchmarkBidiPingPong`：不变，42 / 2548–2550 B（流式仍每消息新建，符合 ADR-060 对帧流的结论）。
- `BenchmarkBidiOpen`（观察项）：143，与本轮无关——它不经过一元发送，143 是 ADR-068 路由表改动带来的（在 `1c97240` 上复测即为 143）。
- 全量 `go test -race -count=1 ./...` 通过：池化缓冲在 `PublishMsg` 返回前不可见给其他 goroutine，race 检测器未报告复用。

**被 supersede 的旧记录**（ADR-060 原文不改，仅在此标注作废范围）：

- 决策 1「不池化 `encodeMessage` 的 `bytes.Buffer`」——对一元调用作废，对帧流仍有效。
- 决策 3 末尾「重开时的形状是每流 scratch（不跨流复用、不交给 nats.go），而不是全局 `sync.Pool`」——对一元调用作废：事实 1 推翻了「交给 nats.go 就不能复用」的前提。
- 「已否决」第一条「为 `encodeMessage` 引入 `sync.Pool`（交出去的切片与池的生命周期冲突）」——对一元调用作废；对帧流仍成立。
- ADR-067 末尾「编码缓冲仍是每次新建」——对一元调用作废，对帧流仍成立。
- ADR-064「边界」里「`encodeMessage` 的缓冲已在 ADR-060 裁决」——指向的裁决已按本条对一元调用改写。

**已否决**：给帧流也池化（回收点不可判定，ADR-060 的生命周期风险在这一路径上仍然真实）；把压缩缓冲也入池（压缩是显式 opt-in，当前 profile 里不在前列，收益不抵一份所有权约定）；在 `encodeMessageInto` 内部归还（压缩与非压缩的回收时机不同，函数内归还等于让调用方拿到已失效的 payload）；无上限池（大消息会把大块内存钉在 P 上）。

**后果与复查条件**：一元调用的 payload 只保证在 `PublishMsg` 返回前有效——这是本条的硬前提。若将来一元发送改走异步队列、或换成不保证同步拷贝的客户端，必须先撤销本条。池化只省分配，不改协议、API、选项默认值；`ns/op` 只记录不断言。

---

## ADR-070 分发串行点的饱和基准：32 条流下吞吐仍随并发增长，暂不分片

**背景**：`design.md` §8.6 把三处单 goroutine 分发点登记为已知限制：每服务订阅回调、每实例请求池 demux（`Service.runPool`）、每 Transport 响应池 demux（`Transport.runPool`）。同一节写明「做任何分片前必须先有能测到饱和的基准（多流并发 + CPU profile）」；`development-plan.md` §19.7 也只登记了方向。此前只有单流 bidi 往返（约 85µs）和「`runPool` 未进入显著项」的定性描述，没有多流曲线，因此无法回答「单 goroutine 是否已经是上限」。

**事实**：2026-12-11，WSL2 linux/amd64，Go 1.27.4，24 个逻辑核，进程内 nats-server v2.15.3。新基准 `BenchmarkBidiConcurrentStreams`（`transport_bench_test.go`）先打开 N 条 bidi 流并各预热一次，再把 `b.N` 轮往返分摊到各流，报告聚合 `msgs/s`；打开握手与首帧在计时之外，所以测的是稳态分发。

**证据**：

- `-benchtime 2s -count 1`：1/2/4/8/16/32 条流分别为 **11 735 / 19 503 / 27 969 / 39 528 / 57 220 / 82 495 `msgs/s`**，每翻倍约 1.4–1.7 倍，32 条流仍未见平台；分配从 43 降到 40 `allocs/op`，2.6–3.0 KiB/op。
- 追加一次 64 条流：约 **104 652 `msgs/s`**，仍高于 32 条，曲线没有在该点翻转。
- 16 条流、3 s、`-cpuprofile`：`Transport.runPool` 1.11%、`Service.runPool` 1.01%，两个单 goroutine 合计约 **2.1%** 样本；`linux.Syscall6` 32.0%、进程内 nats-server 的 goroutine 23.6%。两个 demux 都没有进入前十。
- 这些数字只回答「有没有可测的饱和点」，不进分配预算，也不做 CI 断言：`msgs/s` 跨机器、跨 broker 形态都会漂移。

**决定**：

1. 保留 `BenchmarkBidiConcurrentStreams` 作为 §8.6 的前置基准，默认不跑（基准本来就不进 `go test ./...` 的时间），复现命令写在基准注释与 `dev-environment.md` 的基准清单里。
2. **暂不分片**：三处单 goroutine demux 保持现状；本轮不动 `runPool`、`dispatchPool`、服务订阅结构。
3. 复评触发条件沿用 `design.md` §8.6，并把它当作硬前提：真实部署的 pprof/trace 里某个 demux 进入前列（>10% CPU）**且**吞吐随流数停止增长；或池出现 `Dropped() > 0` 而 handler 与 broker 都不忙；或 p99 随流数上升但单流 RTT 不变。满足任一条再按 §8.6 的候选 1→2 顺序评估分片，并保持同流内顺序、取消路由、`Dropped`→`DataLoss` 语义与订阅数预算。

**已否决**：

- 用本基准的绝对 `msgs/s` 做预算或 CI 断言（与 ADR-058 的「只对稳定项设上限」一致；时间类数字在共享 runner 上只会制造 flake）。
- 现在就按哈希或 token 前缀分片（没有饱和证据；每实例订阅数 ×N 与 `max_subscriptions` 预算冲突，收益不抵一份新 ADR）。
- 用单流 `ns/op` 推断 demux 饱和（单流 85–89µs 由往返延迟主导，测不到分发吞吐）。

**后果与复查条件**：基准是进程内 broker，客户端、服务端与 nats-server 共享一个 Go 运行时，syscall 与调度占比与真实部署不同；它只能用于相对判断「有没有饱和点」，不能当容量数字。若真实部署证据推翻本条，按 §8.6 的候选顺序重开，并在新 ADR 里注明 supersede 本条的「暂不分片」。

---

## ADR-071 把 leaf 与 WAN/分区边界补成可复现测试：进程内 leaf + 环回代理，nightly 跑延迟与客户端断链

**背景**：2026-12-02 的 V2-P1-4 裁决把 route/leaf 断线与网络延迟/分区复现搁置，理由是没有可用的外部 hub/leaf 环境；`design.md` §8.4 与 `v0.2-gap-analysis.md` §9.4 如实记着这一点，P16-H 的剩余格与 P16-R 的验收都指向同一缺口。本轮要把能单机复现的部分补成测试，而不是继续以「需要外部部署」为由留空。

**事实**：2026-12-11，WSL2 linux/amd64，Go 1.27.4，nats-server v2.15.3。

1. hub + leaf 可以在同一进程里起：hub 设 `LeafNode.Host/Port`，leaf 设 `LeafNode.Remotes` 指向该端口；`NumLeafNodes() > 0` 后跨节点投递可用（本次约 60ms 建链，`TestLeafNodeCrossesInterestAndStreams` 全流程 0.06s）。
2. 环回 TCP 代理（`internal/natstest/proxy.go`）可在每个 Write 前注入固定单向延迟，也可关闭全部连接并拒绝新连接；nats.go 按 `ReconnectWait` 重连，恢复后池订阅自动重建。`CONNECTNATS_WAN=1` 下两条用例在 `-race -count=2` 通过（1.5s 与 3.0s）。

**决定**：

1. 新增 `TestLeafNodeCrossesInterestAndStreams`，默认进常规 CI：服务在 hub，客户端连 leaf，一元与 bidi 都要跨 leaf 成功；不引入容器或外部进程。
2. 新增 `wan_test.go` 两条，`CONNECTNATS_WAN=1` 门控，nightly 的 `wan` job 以 `-race` 运行：
   - `TestWANLatencyKeepsCallsCorrect`：20ms 单向（40ms RTT），window=1 的 20 条服务端流、10 次 bidi 往返与一次一元；断言正确性与「观测耗时 ≥ 注入延迟」，不设上限。
   - `TestPartitionEndsInflightCallAndRecovers`：handler 运行中切断代理；在途调用必须在 6s 内结束，路由计数回到 0；恢复链路后 20s 内新一元调用成功，不重建 transport。
3. 代理只在测试内使用（`internal/natstest`，不拆包），生产代码不引入任何延迟或故障注入开关。

**已否决**：

- 用 toxiproxy / `tc netem` / 一次性容器：需要权限或新服务，而 nightly 已有一个 docker 集群 job；这里要的是能本地复现的最小注入，不是第二套基础设施。
- 为延迟用例断言上限耗时：共享 runner 上只会变成 flake；注入延迟是下界，失败只可能来自功能错误。
- 为断链用例断言具体错误码：nats.go 在重连期间可能缓冲 publish，最终错误取决于计时；本例只要求「在途调用结束且有错误」，并记录实际 code。

**supersede 的范围**：

- 2026-12-02 V2-P1-4 裁决中「搁置 route/leaf 断开、网络延迟/分区」的范围收窄：leaf 跨节点与客户端侧延迟/断链已进入测试与 nightly；仍未覆盖的是 route 切换（节点间链路断开/重连）、NATS 服务器之间的分区，以及真实跨机器 WAN。
- `design.md` §8.4 与 `v0.2-gap-analysis.md` §9.4 中「没有可用的外部环境」的结论按新证据改写，旧句保留日期，不改写历史判断。

**后果与复查条件**：代理是单进程环回，40ms 是注入值而不是测量值，不能当容量或 SLA 数字；断链在客户端边缘，不等于集群分区。若 nightly 出现 flake，先检查 20s 恢复窗口在共享 runner 上是否过紧：只允许放宽等待上限，不放宽「在途调用必须结束、路由必须释放、链路恢复后必须可用」三条断言。route 切换与真实跨机器 WAN 仍按原计划（`TestRouteLoss…`）待补。

---

## ADR-072 关闭 `latch`/`pump` 的独立重构：8 处 `chan + Once` 复算为净增行数

**背景**：`optimization-plan.md` §2 #1 与 §3.2 顺序 3 把 `latch`（`chan struct{} + sync.Once` 的固定搭配）与 `pump` 骨架登记为「1.0 冻结后第一个功能批次之前」的可选重构，收益按评审估为约 40 行，验收是「不新增不变量例外」。开工前先按当前树复算行数与胶水成本，结论与原估相反。

**事实**：2026-12-11，`main` `c1a5a17`。

1. 当前共有 8 处同类组合：`clientStream.settled`/`settledOnce`、`clientStream.finished`/`finishOnce`、`frameQueue.overflow`/`closeOnce`、`Service.poolGone`/`poolGoneOnce`、`Service.drained`/`drainedOnce`、`Transport.poolGone`/`poolGoneOnce`、`Transport.drained`/`drainedOnce`、`unaryCall.wake`/`wakeOnce`。每处换成一个 `latch` 字段只省一个 chan 字段，合计 −8 行。
2. `latch` 本体（结构体、构造、`open`、`done` 与说明为什么零值不可用的注释）约 30 行；8 处初始化（`make(chan struct{})` → `newLatch()`）、关闭（`once.Do(close)` → `open()`）与读取（`<-ch` → `<-done()`）各自行数不变。净增约 22 行。
3. `pump` 不能只靠参数收容两端：客户端读循环在 `finished` 与 `queue.overflow` 上终止，服务端读循环在 `ctx.Done()` 与 `queue.overflow` 上终止，终止策略不同。共用骨架要么传 5 个参数，要么把策略搬进回调，读一遍要看两处——与 `poolSub`（ADR-059、`R-P2-04`）是同一笔账：胶水成本大于行数收益。

**决定**：

1. 不做独立重构批次。计划里的「收益约 40 行」保留原文与日期，由本条更正为净增约 22 行。
2. 开工条件改为「下次真正修改某条终止路径时顺带」，与 #6 拆长函数同一条规则；`settled`/`finished` 的 `Once` 语义、`cleanup` 的 `claimed` 重入守卫、构造期守卫均不动，不新增不变量例外。
3. `optimization-plan.md` §2 #1 与 §3.2 顺序 3 标注「已关闭（ADR-072）」并写入复算；本轮不产生代码、API、线协议或选项默认值变化。

**已否决**：

- 把 `latch` 做成零值可用以省掉构造：需要 mutex/cond 或懒建 chan，等待方会与创建方竞态，行数更多且更难读。
- 只替换 8 处中的一部分（如只做 `settled`/`finished`）：类型收益摊不薄，留下「有的地方用 latch、有的地方用 chan」的半途状态，后续改动更容易出错。
- 共用 `pump` 但用回调传终止策略：胶水成本不小于行数收益，且把两端不同的终止语义藏进闭包（ADR-059 已对 `poolSub` 作过同样判断）。

**后果与复查条件**：这是一条「不做」的裁决，没有代码改动，行为与对外契约不变。若同类组合在后续功能里明显增多（足以摊薄类型本体），或某条终止路径本来就要重写，按当时的实际行数重新复算再决定；不在本条上追加例外。

---

## ADR-073 profile 复核：帧头内联与流池化只备案，共享 Transport 写进部署建议

**背景**：1.0.0 发布后，对「本机 `example/server` + 5 节点 dev NATS 集群」的 100 并发压测抓了客户端与服务端各 30 秒 CPU profile 与一次堆采样，目的是回答「还有没有值得动的性能项」。上一轮同类工作（ADR-059、ADR-060、ADR-061、ADR-067、ADR-068、ADR-069）都是按 `BenchmarkUnary` 的 alloc profile 逐项收敛，本次换到「真实调用形状 + 真实 NATS 路径」，需要重新判断三项候选的优先级。

**事实**：2026-12-14，Windows 本机（i7-13700F，24 逻辑核），Go 1.27.4，nats.go v1.56.0。压测 180 秒、100 并发、四方法轮转，5 573 rps、1 003 214 次调用、0 错误。

1. **CPU 没有库内热点**。服务端采样 17.5 s（约 0.58 核）：`connectnats` 合计 13.9%，其中 `serverStream.run` → `connect.Server.Call` → `callServer` 8.6%、protobuf `Marshal` 3.5%、`parseFrame` 3.4%、`Send` + `publishRawLocked` 5.2%；nats.go `flusher` 14.6%、`parse` 6.3%；`runtime.cgocall`（Windows 套接字）15.5%。客户端采样 38.9 s（约 1.30 核）：`connectnats` 9.3%，其中调用路径 9.0%、demux 2.2%。两侧用户态 mutex 竞争分别 1.2% 与 0.4%。
2. **分配集中在 nats.go 解 header**。105 秒窗口内客户端累计分配约 3.53 GB、服务端约 2.87 GB；`readMIMEHeader` 占 20% / 29%，`DecodeHeadersMsg` 占 24% / 35%，流构造占 23% / 21.5%，`newFrameQueue` 占服务端 5%。存活堆约 12.6 MB / 3.5 MB，GC 未进前列（客户端 `gcDrain` 7.35%、`scanObject` 0.75%）。
3. **根因是每帧都带 `Connect-Frame`**。`wire.go` 的 `newFrame` 给每个帧都建一个 header map，数据帧再加 `Connect-Seq`，因此每帧都是 HPUB，接收端必须解 header。四方法一轮 20 帧、线上 2 809 B，其中 14 帧是数据帧；Ping 239 B、Sum 790 B、CountUp 792 B、CumSum 988 B。
4. **每调用构造成本**：一元 5 021 B/52 allocs；`clientStream` 720 B、`serverStream` 592 B、每流队列约 424 B（24 槽）。100 并发常驻约 216 KB，其中 `conn`/`opts` 两指针冗余合计 3.2 KB（1.5%）。
5. **共享连接的形状不是库的问题**。压测器默认每个 worker 一条连接，100 并发 = 100 个 `Transport` = 772 个 goroutine，客户端 86% 的 CPU 花在 runtime 调度上；而基准里一个 `Transport` 带 32 条流可到 95k msgs/s、demux 只占 2.1%。用 `-conns` 把 100 并发压到 1/10/100 条连接上，结果见第 6 条。
6. **共享连接不改变吞吐，但一条连接能跑满 100 并发**。同一档 100 并发、同一服务端，`-conns` 为 1 / 10 / 100（每档 60 s 测量 + 5 s 预热，均 0 错误）：6 509 / 5 079 / 6 666 rps；Ping p50 5.19 / 6.75 / 6.73 ms、p99 36.9 / 69.8 / 26.0 ms；CumSum p50 24.6 / 27.5 / 26.6 ms。三档都落在前两轮 100 并发（7 032 与 7 264 rps）的波动范围内，差异不能归因于连接数——瓶颈是到 dev 集群的路径延迟，不是客户端 goroutine 数。单连接承载 100 条并发流、0 错误、无 `DataLoss`，说明单 `Transport` 的 demux 在这个并发度下不是限制。

**决定**：

1. 方向 1（把数据帧的帧类型与序号内联进 payload，控制帧仍用 header）与方向 2（每调用流对象池化）只登记为候选，写入 `optimization-plan.md` §3.4，各自带硬触发与验收，不在 1.0.x 开工。方向 2 的优先级低于方向 1。
2. 方向 3（共享 `Transport`）不改库：`example/loadgen` 新增 `-conns`，用同一档并发跑 1/10/100 条连接，把两种形状的差异钉成可复现数据；`production-deployment.md` §7 补一条部署建议，明确「按进程共享一个 `Transport`，不要每个 worker 一个」。A/B 的结论是**吞吐不变、收益在协程数与 broker 侧连接数**，因此这条建议按资源形状而不是 rps 表述。
3. `example/loadgen` 入库：无编译期地址与凭据（`-url`/`-user`/`-pass`/`-creds`/`-token` 全部由命令行或环境变量提供，输出里的 userinfo 已脱敏），用法写进 `example/README.md`。压测工具本身不是库的 API 承诺。

**已否决**：

- **立刻改线协议**：当前 5.5k rps 只用 0.58 核、41 Mbit/s，瓶颈在到 dev 的网络路径而不是 CPU 或带宽；改协议要做 v2 协商、fuzz 覆盖「header 缺失/截断」、混版本兼容矩阵，收益（带宽 −15%、分配 −20%）与风险不成比例。
- **给流做对象池**：复用要复位 `Once`/`cond`、重建队列、确认没有悬挂的路由引用，风险在正确性；收益集中在一元，长流场景摊薄后接近零，且 GC 7.35% 未到触发线。
- **去掉每流 reader goroutine 换更少 goroutine**：那会把解码搬回 demux，一条慢流就会阻塞全池，是倒退。共享连接靠部署形状解决，不靠删 goroutine。

**后果与复查条件**：本轮不改变 API、线协议、选项默认值与任何运行时行为；唯一的生产建议是部署形状，唯一的新代码是 `example/` 下的压测器。方向 1 的触发条件是「单核 <10k rps 且 CPU 已满」「WAN 带宽或流量成本成为约束」「单节点目标 >50k rps」三者之一；方向 2 的触发条件是「GC 稳定 >15% 且 p99 出现与 GC 相关的抖动」。两条都以真实部署 profile 为准，本机合成数据不算满足。届时按 `optimization-plan.md` §3.4 的验收项重新复算，不在本条上追加例外。

## ADR-074 单消息一元路径与帧路径的严格度对齐：取消令牌只在发布时消费、响应标量头严格读、丢帧全量计数

**背景**：1.0 后对根包 32 个生产文件逐行评审了一次（记录见 `docs/code-review-tracker.md` §14）。帧路径与单消息一元路径是两套实现，一元路径在三个边界上比帧路径宽松：取消令牌的消费时机、响应标量头的读法、有界队列的丢帧计数。三处都不改线协议，但前两处会让调用方看到与事实相反的结果。

**事实**：

1. `unaryCall.publishCancel` 先把 `cancelSent` 置真再判断是否跳过，而 `Send` 在 `PublishMsg` 返回后才置 `sent`。`Close`/`abort`/ctx 结束落在这段窗口内时，取消被记成「已发送」却没有发布，之后任何路径都因 `cancelSent` 直接返回。服务端 handler 只在 `Connect-Timeout-Ms` 或 `WithMaxCallDuration` 下才有界，两者都没配时它会跑到自己返回，持续占一个并发槽，`Service.Shutdown` 等 `unaryLive` 也会被拖住。
2. 响应侧用 `singleHeaderValue`（重复值读成「缺失」）读 `Connect-Error-Code`、`Connect-Error-Message`、`Connect-Content-Encoding`、`Connect-Compressed`。重复的 `Connect-Error-Code` 因此走成功分支：body 是 end-stream JSON 时调用方拿到 `InvalidArgument` 并丢掉真实 code；body 为空时 proto 把空 payload 解成空消息，调用方拿到 **nil error**，错误态被报成成功。反向验证：把四条读取换回宽松版后，新增用例分别得到 `decodeResponse = <nil>` 与端到端 `want code internal, got nil error`。
3. `frameQueue.deliver` 只在「队列已满、本帧触发溢出」时 `dropped.Add(1)`，溢出后到达的帧走早退分支不计数。一次洪峰里后续被丢弃的帧全部漏计，`DroppedMessages` 恒为 1，低估慢消费者的严重程度。

**决定**：

1. `publishCancel` 只在真正发布时置 `cancelSent`；尚未发送时直接返回，保留唯一一次机会。`Send` 在置 `sent` 后重查 `terminal && !cancelSent`，命中就补发取消——请求已经上线，此时补发是告诉对端丢弃的最后机会。
2. 响应侧四个标量头改用 `headerSingle`/`headerBool`，重复或非 `0`/`1` 一律 `CodeInternal` 结束调用；`singleHeaderValue` 的注释收窄为「仅用于缺失即取默认、且默认仍会校验失败的请求侧头」。帧路径本来就是严格读法，一元不再有例外。
3. `frameQueue.deliver` 在早退分支同样计数：触发溢出的帧与溢出后到达的帧都是被有界队列丢弃的，指标按整段洪峰计数，字段注释同步说明范围。
4. `Send` 入口补 `terminal`/`ctx` 检查（`sendBlockerLocked`），已结束的调用报 `io.EOF`、已取消的报 `Canceled`，不再白付一次 marshal 并把请求发出去。顺带修正 `token.go` 注释（CSPRNG 失败是进程级 panic，不是「让调用失败」），并把服务端 `publishRawLocked` 的错误映射补齐 `ErrConnectionDraining`/`ErrHeadersNotSupported`，与客户端及 `mapPublishError` 一致。

**已否决**：

- **把 `sent` 置真提前到 `PublishMsg` 之前**：取消可能先于请求到达，服务端 `dispatchCancel` 查不到路由而丢弃，随后请求照常执行，问题比不补发更糟。
- **溢出后不再计数、只改注释**：`DroppedMessages` 会退化成「是否溢出」的布尔语义，与 `design.md` §9 和 `metrics.go` 的字段定义（丢弃帧数）不符。早退分支本来就在终止路径上，原子加的成本可忽略。
- **给 `randomToken` 的 panic 加 recover 并转成 `CodeInternal`**：CSPRNG 失败是进程级故障，`randomToken` 也在 NATS dispatch goroutine 上运行；把它降级成单个调用失败只会让不可信的令牌继续流向后续调用，并不恢复可信性。

**后果与复查条件**：线协议、Go API、选项默认值均不变，`CHANGELOG` 不改、不发版本。新增用例：`TestUnaryCancelSurvivesCloseDuringSend`、`TestUnarySendRejectsAFinishedCall`、`TestUnaryResponseScalarHeadersAreStrict`、`TestUnaryResponseScalarHeadersAcceptSingles`、`TestUnaryDuplicateErrorCodeIsAProtocolError`、`TestFrameQueueCountsEveryDiscardedFrame`。复查条件：若一元发送改成异步队列（ADR-069 的边界），`sent` 与 `PublishMsg` 的先后关系变化，决定 1 必须重算；若 `crypto/rand.Text` 改为返回错误，`randomToken` 的失败语义按新签名重新裁决。

---

## ADR-075 接收队列排空后按阈值收缩，并修正 ADR-067 的请求体释放机制（supersede ADR-067 决策 4 的机制部分）

**背景**：一份对照 v1.0.0 的外部评审提出五条（R-1 请求体释放被内嵌字段破坏、R-2 取消路由改持 `s.mu`、R-3 客户端路由改单把 `RWMutex`、R-4 队列排空不收缩、R-5 一元语义变化）。逐条按当前 `15d298c` 复核：R-1 的代码与测试在 `4529a4c` 已经落地，评审快照早于该提交；R-4 成立；其余三条是既定裁决，需要把复核结论写清楚，避免下一轮再被当成新发现。

**事实**：

1. `4529a4c` 之后 `Receive` 在 `c.request = nil` 之外，还用 `defer` 清空内嵌的 `c.requestData`（`unary_server.go:387-398`）；`TestUnaryReceiveReleasesTheRequestPayload` 断言 `requestData.raw == nil`。变异验证：删掉清零后该用例失败于 `requestData.raw still holds 2 bytes after Receive`，而 `TestUnaryReceiveClearsRequestPayload` 仍通过——旧断言只覆盖指针，这正是评审看到的现象。ADR-067 决策 4 的「`Receive` 仍然把指针置 nil 来丢弃载荷」与当前实现不符。
2. `popLocked` 排空时把 `pending` 截回 0 但保留底层数组。默认 `window=16` 时深度上界只有 16 槽，问题只在 `WithWindow(0)`：`WithStreamMaxBytes` 只算 payload 字节，条目本身约 32 B 不计入，极小消息打满字节预算时数组可以远大于预算，并在排空后保留到流结束（只影响保留量，不影响峰值）。
3. `cancelRoutes` 复用 `s.mu` 是 ADR-068 决策 2 的取舍。取消订阅不是 queue group（`server.go:251-253`），每个副本都要看到每条取消，但回调只做一次查表，临界区与注册/注销同级；能发取消的账号本来也能发请求，锁面没有新增。
4. `routes` 用 `routesMu sync.RWMutex` 是 ADR-068 决策 1；demux 每条消息一次 `RLock`，写者优先造成的读阻塞只在极高建流速率下才可能可测。
5. 一元不派生 context、没有常驻 watcher（ADR-058 决策 4），ctx 结束在 `Send` 入口与阻塞中的 `Receive` 里观察；直接使用 `NewClientStream` 放弃调用必须 `Close`，该契约在 ADR-058「做不到的部分」已写明，但 README 的已知限制没有重复。

**决定**：

1. 作废 ADR-067 决策 4 的机制表述：请求体内嵌保留，但释放必须同时清指针与内嵌字段。`TestUnaryReceiveClearsRequestPayload` 的断言补上 `requestData.raw == nil`，与 `TestUnaryReceiveReleasesTheRequestPayload` 一起钉住，前者覆盖真实调用路径，后者覆盖单元路径。
2. `popLocked` 排空时若 `cap(pending) > maxRetainedQueueSlots`（1024）则置 nil，否则截回 0 保留复用；新增 `TestRecvFlowDropsALargeQueueWhenItDrains` 同时钉住「大数组丢弃」与「小数组复用」两半。`design.md` §12.3 补条目开销与收缩口径。
3. R-2/R-3 不改：ADR-068 的复查条件（并发 attach 很高且出现可测争用）仍未满足，本轮没有 profile 或基准证据，按「不凭直觉改锁」处理。
4. R-5 不改代码，README「已知限制」补一条底层接口的 `Close` 义务与一元 ctx 的观察点。

**已否决**：

- **每次排空都置 nil**：小队列会每来一条重新分配，ADR-062 去掉的正是这种反复分配；阈值让小数组继续复用。
- **给 `cancelRoutes` 单独加一把锁**：ADR-068 已否决（`unaryLive` 与它必须同时变动），本轮也没有新的争用证据。
- **按条目字节数而不是槽数设阈值**：阈值只需挡住「一次洪峰留下的数组」，1024 槽约 32 KiB；按字节算只多一层换算和一个可调参数。

**后果与复查条件**：线协议、Go API、选项默认值均不变，`CHANGELOG` 不改、不发版本。`BenchmarkBidiPingPong` 的队列深度恒为 1，不会触发收缩，预算 42 / 2570 B 不变。复查条件：若 `WithWindow(0)` 的真实 profile 显示收缩后的重新分配成为热点，再调阈值或改成按字节计算；若 ADR-068 的复查条件被真实部署满足，重新评估 R-2/R-3。

---

## ADR-076 一批正确性修复：构造期校验、可重试的 close-send、终态 trailer 过滤、池订阅探针

**背景**：一轮对照 1.0.0 的全仓扫描提出 82 条，其中 7 条落在核心正确性上。逐条按 `ec31b8f` 复核后确认成立：

1. `WithCodecs(nil)`/`WithCompressors(nil)` 在构造期不报错，`buildCodecNames`/`buildCompressionNames` 遍历到 nil 元素时 panic；调用方拿到的是进程崩溃而不是配置错误。
2. `CloseSend` 先把 `sendClosed` 置真再发布：发布失败后重试直接返回 nil，服务端永远等不到请求方向结束。
3. 帧式流的 `metadataToMap` 原样拷贝 trailer。值含 CR/LF 时接收方 `decodeEndStream` 判 `InvalidArgument`，整条 `end`（含 handler 的 code、message 与其余 trailer）被丢弃；ADR-046 第 3 条只覆盖了解码侧。
4. `parseTimeoutHeader` 走 `headerInt` 后把「重复出现」的 `Internal` 改写成 `InvalidArgument + must be a decimal integer`，与 `Connect-Codec`、`Connect-Content-Encoding`、`Connect-Window` 的报告方式不一致。
5. `validateSubjectPrefix` 允许 `/`，而 `validateInbox` 拒绝 `/`，于是 `WithInboxPrefix("a/b")` 构造成功、之后每次调用都失败。
6. `dispatch` 的 `reject` 只发布一次且丢弃错误。拒绝文案嵌入 procedure 与 subject，`len(payload)+len(headers)` 超过 `max_payload` 时对端收不到任何终态，也没有 WARN；`rejectUnary` 早已有重试与 WARN。
7. `poolRejection` 用 `errors.Is(current, previous)` 判断是否是新错误，而 `nats.go` 对同类拒绝共用同一个哨兵且从不清理 `LastError`：同一连接上的第二次 mount 既可能把旧错误当成本次拒绝，也可能把本次拒绝当成旧错误而静默放行。

**决定**：

1. **构造期拒绝 nil 编解码器**：`validateEncoding` 先遍历 `codecs`/`compressors`，nil 元素分别报 `codec N is nil` / `compressor N is nil`。`newOptions` 在校验之后才构建名字缓存，因此错误不会退化成 panic。
2. **`CloseSend` 发布成功后才置位**：`ready` 分支先 `publishLocked` 再置 `sendClosed`，失败直接返回错误并保持可重试；outbox 分支 append 后置位；`terminal` 分支不变。重复发布 `close-send` 对服务端是幂等的，而谎报成功会让服务端一直等一个不可能到来的结束。
3. **终态 trailer 在编码与发布两侧过滤**：新增 `trailerDropReason`（键不是合法 header 名，或值含 CR/LF/NUL）、`metadataToMap` 静默丢弃、`representableTrailer` 在 `finalize` 锁外过滤并逐条 `logDroppedMetadata`。编码侧的过滤是兜底：即使调用方绕过帧路径，也不会让对端丢掉整条 `end`。
4. **标量 header 的重复一律 `Internal`**：`parseTimeoutHeader` 改用 `headerSingle` + `parseDecimal`；不是十进制整数仍是 `InvalidArgument`，重复出现保留 `headerSingle` 的 `Internal` 文案。一元与帧式两个入口因此一致。
5. **配置期校验 inbox 前缀**：新增 `validateInboxPrefix`（`validateSubjectPrefix` + 拒绝 `/`），由 `validateSubjects` 使用。构造成功但每次调用都失败的配置，必须在拿到连接之前失败。
6. **帧式拒绝的重试与 WARN**：`reject` 增加 `streamID`/`procedure` 两个参数（只用于日志），首次 `ErrMaxPayload` 时用 `minimalEndPayload` 重试一次，仍失败才 `logControlPublishFailure(..., "end", err)`。这条路径没有每调用对象，不计数；WARN 是唯一信号。
7. **池订阅用探针判定重复拒绝**：`flushPool`/`flushMount` 发现 `LastError` 与上次相同且属于 `max_subscriptions` 或 ACL 拒绝时，调用 `probePoolSubscription`：把池 subject 的通配 token 换成 `randomToken()` 后发布，`Flush` 后按 `Delivered()` 轮询最多 1s。收到即放行（连接上的旧错误与本次无关），收不到才记 `msgPoolRejectionAmbiguous` 并返回原来的 `ResourceExhausted`/`PermissionDenied`。探针消息没有对应路由，两侧 demux 都按未知 token 丢弃。

**已否决**：

- **只把重复的 `LastError` 当作旧错误而放行**：`LastError` 从不清理，一次拒绝之后这台连接上每次 mount 都会放行，池缺失时所有调用挂到 deadline，日志也会在每次 mount 重复。
- **用 `NumSubscriptions()`/`sub.IsValid()`/`Pending()` 判定**：实测被拒的 `ChanSubscribe` 仍返回 `IsValid() == true`，`NumSubscriptions()` 把未确认的订阅也算进去；只有探针的 `Delivered()` 能区分。
- **探针失败时也放行**：`Flush` 成功说明连接可用，此时「探针没回来」只可能是这条订阅不存在；放行等于把静默挂起写进契约。
- **放宽 `validateInbox` 允许 `/`**：它是防止对端把服务端发布导向 `$SYS.>` 或通配 subject 的校验（ADR-038），为一个可疑的配置值削弱它不划算。
- **给帧式拒绝路径加计数器**：这条路径没有 `serverStream`，计数器无处安放；新增全局计数会把不同调用混在一起，交给日志更诚实。

**后果与复查条件**：线协议、Go API、选项默认值均不变，`CHANGELOG` 不改、不发版本。`WithInboxPrefix` 含 `/` 的配置从「构造成功、调用必失败」改为「构造失败」，属于收紧非法输入。新增/更新用例：`TestMountRejectsInvalidOptions`（nil codec/compressor、含 `/` 的前缀）、`TestEnvelopeValidationMatchesBothForms/duplicate_timeout`、`TestClientCloseSendRetriesAfterPublishFailure`、`TestEncodeEndStreamDropsUnrepresentableTrailer`、`TestServerStreamDropsUnrepresentableTrailer`、`TestRejectDegradesToCodeOnlyOnMaxPayload`、`TestRejectPublishFailureIsLogged`、`TestTransportReportsRepeatedPoolDenial`、`TestMountReportsRepeatedPoolDenial`。复查条件：若 `nats.go` 给订阅错误补上 subject 或提供每订阅可读的错误，探针可以删除，`poolRejection` 直接按 subject 判定；若 `connect.Header` 允许非 token 键，第 3 条的过滤条件随之调整。

---

## ADR-077 `connectnats-vet` 的七处判定修正（细化 ADR-051 第 5、6 条，不改其结论）

**背景**：同一轮扫描对 `tools/connectnatsvet` 提出 7 条，逐条按 `ec31b8f` 复核后确认成立。它们有一个共同点：规则声称只报「能证明的形状」，实际却因为实现偷懒同时产生误报与漏报。

1. `WithoutCancel` 在 `deadlineLess` 里和 `WithValue` 一样递归父 ctx。它显式移除 deadline，无论父 ctx 有没有，结果都没有 deadline，于是 `WithoutCancel(WithTimeout(...))` 被当成有 deadline。
2. `definingExprs` 只保留每个对象「源码顺序最后一次」的赋值，并跳过左右数量不等的赋值。这不是 reaching definition：`ctx, cancel := WithTimeout(ctx, ...)` 这种多值赋值被跳过而留下旧的 `Background`；`ctx = WithValue(ctx, ...)` 递归回同一赋值直至深度上限；调用之后的赋值又会被读回到调用之前。
3. `streamIsReleased` 把所有 `AssignStmt`/`ValueSpec` 中的使用都当作所有权转移。`stream = nil` 只是覆盖句柄，流本身仍要 `Close`，却被判为已释放。
4. `runStreamClose` 只识别 `AssignStmt`，`var stream, err = t.NewClientStream(...)` 完全漏报。
5. `allowed` 只比较行号、不比较文件名，任意文件同一行的 `//connectnats:allow` 都能压掉本文件的诊断；handler 规则又在 `FuncLit.Pos()`（`func(` 那一行）检查抑制，而 `Reportf` 落在 context 参数那一行。
6. `isRPCShape` 仅凭 `(context.Context, *connect.Request)` 就把函数当作 RPC，服务端 handler 与同签名的本地 helper 会被当成客户端方法调用。
7. `contextParam` 要求参数有名字；`func(context.Context, *connect.Request[req])` 这种写法返回 nil，规则漏报，而未命名参数根本不可能使用 ctx。

**决定**：

1. **`WithoutCancel` 恒无 deadline**：`deadlineLess` 对它直接返回 true，不再递归。
2. **按位置解析定义**：`definingExprs` 改为 `map[types.Object][]contextDef`，每项记录赋值表达式、语句位置与最内层块；`resolveDef` 取「位置严格在前、且块包含调用点」的最后一次写入。单右值多左值（多值调用）把同一个表达式绑定给所有左值；其余按位配对。赋值语句自身的右值按语句位置解析，因此自引用读到的是更早的写入。
3. **左值不是释放**：`streamIsReleased` 遇到 `AssignStmt` 时，标识符若在该语句的 `Lhs` 中只表示句柄被覆盖，继续扫描；在 `Rhs` 中才是所有权转移。`ValueSpec` 中的使用必然在右值，仍按转移处理。
4. **声明形式纳入检查**：`runStreamClose` 抽出 `reportUnclosedStream`，`AssignStmt` 与 `ValueSpec`（单值）都走同一条判定。
5. **抑制按文件与行精确匹配**：`allowed` 同时比较 `Filename` 与行号；handler 规则在 `contextParam` 返回的报告位置检查抑制。
6. **客户端方法需要接收者证据**：`isRPCShape` 要求 `fn` 是方法、接收者类型名以 `Client` 结尾，再检查第二个参数是 `*connect.Request`。`Transport.NewClientStream` 保留独立分支。
7. **未命名参数照报**：`contextParam` 返回报告位置、名字（可能为 nil）与对象；没有名字时位置取 `field.Type.Pos()`，规则仍报「ignores its context」，因为这样的参数按语言规则无法使用。

**已否决**：

- **引入完整数据流/SSA**：规则只需要判断「这次调用的 ctx 是否源于 Background/TODO」，`go/analysis` 已带类型信息，按位置 + 外层块足够；接入 SSA 会把 `tools/` 的依赖与复杂度抬高一个量级，收益只是覆盖少数分支交错。
- **`stream = nil` 视为释放**：那正是漏报本身；覆盖句柄不会关闭它持有的并发名额与路由。
- **按签名区分客户端方法与服务端 handler**：两者的参数完全同形，只能靠接收者；包路径会随生成器与用户目录变化，不稳定。
- **抑制只按行号**：跨文件同行误伤难以排查，而比较文件名没有成本。

**后果与复查条件**：只影响 `tools/` 子模块，主模块的 Go API、线协议与选项默认值不变，`CHANGELOG` 不改、不发版本（`tools/` 按自己的 tag 线发布）。新增 fixture：`WithoutCancelContext`、`ReassignedByMultiValueCall`、`SelfReferentialValue`、`ReassignedAfterCall`、`TimedOnOneBranchOnly`、`ReassignedInBranch`、`LeaksDeclaredStream`、`ClosesDeclaredStream`、`OverwritesStream`、`CopiesStreamToLocal`、`UnnamedContextParam`、`SuppressedOnParameterLine`、`CallsHandlerWithBackground`/`CallsHandlerMethodWithBackground`，以及 `example.com/handler/directive.go`（同行跨文件抑制必须无效）。复查条件：若后续把规则迁到 SSA，第 2 条的位置/块模型由 SSA 的 reaching definition 取代；若生成的客户端方法改回 `*connect.Request` 之外的信封，第 6 条的第二个参数判断随之调整。

---

## ADR-078 CI 与 nightly 的八处门禁修正：逐节点 varz、soak 时长上限、三模块漏洞扫描、并发控制

**背景**：同一轮扫描对两个 workflow 与 `.gitignore` 提出 8 条，逐条复核后全部成立。它们不是风格问题：有三条会让门禁给出「假绿」或「假红」——不可达节点的 varz 校验、超长 soak 被 `go test` 超时杀掉、`tools`/`example` 的漏洞从未被扫描；其余是缓存键、缺 `-timeout`、缺并发控制与凭据忽略。

1. 集群校验循环在每次尝试前不删除 `/tmp/varz.json`。某个节点 30 次都失败时，Python 读的是上一个节点留下的文件，不可达节点用邻居的 routes/max_subscriptions 通过校验；`curl` 也没有 `--max-time`，监控端点不响应时会挂到 job 超时。
2. `soak_duration` 接受任意 Go duration，但 `go test -timeout=75m` 与 job 的 90m 是写死的。dispatch 传 2h 会被 `go test` 杀掉，看起来像产品失败而不是输入越界。
3. `vuln` 作业只扫根模块：`./...` 在模块边界停下，`tools`（`x/tools`）与 `example`（OTel）的漏洞永远不会被报告。
4. `govulncheck-action` 没有 `go-version-file`，用自身的 stable 工具链；而 stdlib 漏洞判定与工具链版本强相关。该 action 默认还会自己 checkout 一遍。
5. `tools` 作业的 `go-version-file` 指向根 `go.mod`，两个子模块作业也没有 `cache-dependency-path`，`tools/go.sum`、`example/go.sum` 的变化不会让缓存失效。
6. 集群基准没有 `-timeout`，默认 10m 可能被 `-count=5` 提前杀死。
7. `.gitignore` 不含 `.env`、`*.creds`、`*.pem`、`*.key`，而示例与负载生成器读 `NATS_*` 环境变量、集群测试读 `CONNECTNATS_CLUSTER_USER`/`_PASS`，本地联调留下的凭据文件会被 `git add .` 带走。
8. 两个 workflow 都没有 `concurrency`。

**决定**：

1. **varz 每次重新取**：循环内 `rm -f /tmp/varz.json`，`curl -fsS --max-time 5`，循环后要求文件非空，否则 `::error::` 并非零退出；整步加 `set -euo pipefail`。
2. **时长上限显式校验**：新增一步，用仓库工具链 `go run` 一个内联小程序，按 `time.ParseDuration` 解析输入，超过 75m 直接失败并提示「更长的 soak 在本地跑」。job 仍是 90m、`go test` 仍是 85m，留 10m 给启动、泄漏检查与收尾；24h 的跑法保留在注释里，属于手动长跑。
3. **三个模块都扫**：`vuln` 作业在根模块之外追加 `work-dir: tools` 与 `work-dir: example` 两次扫描。
4. **工具链跟随 go.mod**：每次调用都显式传 `go-version-input: ''`——action 的默认值是 `stable`，它作为 setup-go 的 `go-version` 传下去，而 setup-go 在两者同时存在时优先 `go-version`，只传 `go-version-file` 等于没改。`repo-checkout: false` 省掉重复 checkout。三次调用共用一个包含三份 `go.sum` 的 `cache-dependency-path`：action 每步都会调一次 setup-go，按模块分键会让后两次恢复落空。
5. **子模块用子模块的 go.mod/go.sum**：`tools` 作业改 `go-version-file: tools/go.mod`，`tools` 与 `examples` 各自设 `cache-dependency-path`。
6. **基准显式超时**：集群基准加 `-timeout=30m`，与 job 的 90m 留出余量。
7. **忽略本地凭据**：`.gitignore` 增加 `.env`、`.env.*`、`*.creds`、`*.pem`、`*.key`，并注明当前没有任何已跟踪文件命中（否则会被静默移出索引）。
8. **并发控制**：`ci` 以 `github.ref` 分组，只在 `pull_request` 上 `cancel-in-progress`；推 `main` 改为排队而不是互相取消，分支结果始终对应当前 head 的完整运行。`nightly` 单组、`cancel-in-progress: true`，workflow 文件推送与定时运行不再叠加数小时。

**已否决**：

- **只给 `govulncheck-action` 传 `go-version-file`**：setup-go 的实现是 `go-version` 优先，action 的默认值 `stable` 会赢，等于没改；必须同时把 `go-version-input` 置空。
- **用 `go install govulncheck@vX` 取代 action**：能一次固定工具版本，但偏离 F-6「Actions 按 SHA 固定」的记录，还要额外维护一个版本号；action 安装 `@latest` 的代价登记在复查条件里。
- **把 75m 上限写进 `TestSoak`**：本地 `CONNECTNATS_SOAK_DURATION=24h` 是文档化的手动长跑，写进测试会把它一起拦掉。上限是 CI 作业的边界，不是测试的性质。
- **用表达式从 duration 推导 `timeout-minutes`**：GitHub 表达式没有 duration 解析，凑不出来。
- **`main` 上也 `cancel-in-progress: true`**：会让被取代的提交留下 cancelled 的运行，而 release 只认 head；排队的代价是一次 30 分钟以内的等待。
- **把凭据文件名写进文档而不加忽略**：`git add .` 不读文档。

**后果与复查条件**：只动两个 workflow 与 `.gitignore`，Go API、线协议、选项默认值与测试都不变，`CHANGELOG` 不改、不发版本。这些改动要在 GitHub 上跑过才算数；本地只能证明 actionlint 通过，以及时长校验对 `1h`/`10s` 放行、对 `90m`/`2h`/`abc` 拒绝。复查条件：若 `govulncheck-action` 支持固定 govulncheck 版本，第 4 条去掉对 `@latest` 的依赖；若 `nats` 镜像固定到 digest（发布清单里的已知问题），第 1 条的地址与端口一并核对；若 job 时限调整，75m/85m/90m 三个数字一起改，并同步手动长跑的注释。

---

## ADR-079 `example/` 的十处修正：调用 deadline、错误口径、凭据脱敏与有界 handler

**背景**：同一轮扫描对 `example/` 提出 10 条，逐条复核后全部成立。示例是用户照抄的模板，这里的每一处都会被复制进真实服务：

1. `client/` 的四种调用共用 `context.Background()`，没有 deadline；响应丢失时一元 `Receive` 永久阻塞，服务端未启动或没有订阅者时示例只能 Ctrl-C。`otel/` 早已用 30 秒 deadline，两个示例不一致。
2. `client/` 与 `loadgen/` 在 `CloseSend` 之后只判断 `err != nil`：服务端多发一条消息被静默丢弃并当作正常结束，恰好掩盖了示例要演示的 `io.EOF` 契约。
3. `loadgen` 的 `record` 每次调用都拿方法级互斥锁，即使既没有错误也没有命中 1/16 采样；高并发下统计代码把同一方法的 worker 串行化。
4. `loadgen` 的失败判定只用同步错误数，异步 NATS 错误只打印；权限或慢消费者错误时进程仍以 0 退出，与 README「错误率超过 `-max-error-percent` 时非零退出」不符。异步计数也不在预热后清零。
5. `loadgen` 的 `redact` 只在地址带 scheme 时去掉 userinfo；`user:pass@host:4222` 会把密码原样打进启动行。
6. `otel` 的 `CountUp` 按请求里的数字循环且无上限；超大值长时间占用 goroutine 与 NATS 带宽，`MaxInt64` 时 `i++` 溢出成负值、循环不终止。`server/` 的同一段逻辑有同样的问题。
7. 生成的 `PingServiceSumClientStream` 没有 `Close`，`CloseAndReceive` 在 `CloseSend` 失败时也不关闭；调用方在 `Send` 失败时无法释放流。
8. `server/` 用裸 `nats.Connect`，默认重连预算（60 次、间隔 2 秒）在约两分钟中断后永久关闭连接；订阅、取消子树与 inbox 池消失而进程仍在等信号。
9. `NATS_URL` 可含 `user:pass@host`，`server/` 的启动日志与连接错误、`otel/` 的连接错误、`client/` 的连接错误都会原样输出。
10. `loadgen` 只校验 `-duration`/`-conns`；负的 `-max-errors` 会在预热路径上生成 `%!w(<nil>)`，`-timeout<=0` 让每次调用立刻超时，负的 `-max-error-percent` 让所有运行最终失败。

**决定**：

1. **示例的每个调用都带 deadline**：`client/` 用一条 30 秒的 `context.WithTimeout` 覆盖四种调用，与 `otel/` 一致；`loadgen` 保持每次调用的 `-timeout`。
2. **`CloseSend` 之后只接受 `io.EOF`**：`client/` 与 `loadgen/` 都把「收到一条消息」当作协议违规返回错误，而不是当作结束。`server/main_test.go` 本来就这样断言，示例与之对齐。
3. **只在需要写时加锁**：`record` 在「没有错误且未命中采样」时直接返回，锁只保护 `first` 与 `samples`。吞吐与错误数仍然精确。
4. **异步错误计入错误率**：最终比率 =（调用错误 + 异步 NATS 错误）/ 调用数，flag 帮助、输出行、README 与失败信息四处一起改；预热之后两类计数一起清零，口径一致。
5. **脱敏覆盖无 scheme 的地址**：`redact` 在 `at >= 0` 且没有 scheme 时截掉 `@` 之前的部分；`server/`、`otel/`、`client/` 各加一个单地址的 `redactURL`，日志与错误都走它。
6. **`CountUp` 有界**：`n < 0 || n > 1000` 返回 `InvalidArgument`，`server/` 与 `otel/` 用同一个上限常量。上限同时挡住 int64 溢出。
7. **生成代码的缺口写进文档**：不手改 `DO NOT EDIT` 文件（下次 `go generate` 会覆盖，且会与生成器版本产生无法解释的 diff）。README 说明该包装没有 `Close`、错误路径靠调用 deadline 释放，并把「生成器升级后补 `Close`」列为复查条件。
8. **断线要么重连要么退出**：`server/` 改用 `nats.MaxReconnects(-1)`，异步错误进日志，`ClosedHandler` 通过缓冲 channel 让 `run` 在「不可重试的关闭」时以非零码退出；`select` 同时等信号与关闭。
9. **凭据不进日志**：同第 5 条。`client/` 与 `otel/` 的连接错误也一并改，避免只修被点名的一处。
10. **数值参数一起校验**：`-max-errors`、`-timeout`、`-max-error-percent` 与 `-duration`/`-conns` 在同一处校验，错误信息直接说明哪个边界不对。

**顺带修复门禁**：`example` 子模块的 lint 在 `loadgen` 入库后一直是红的，本轮一并改绿——`gci` 的导入排序、`errorlint` 的 `%w`、`net.Listen` 改 `net.ListenConfig`（`noctx`）、`http.Serve` 改带 `ReadHeaderTimeout` 的 `http.Server`（G114）、pprof 导入按 `-pprof` 语义加带理由的 `//nolint:gosec`（G108）。

**已否决**：

- **手改 `ping.connect.go` 给流补 `Close`**：它是 `protoc-gen-connect-go` v2.1.0 的输出，仓库提交生成文件正是为了可复现；改了会在下次 `go generate` 静默丢失，也会让「版本一致」的说明失效。
- **`redact` 改用 `url.Parse`**：`user:pass@host:4222` 会被解析成 scheme `user`、opaque `pass@host:4222`，`u.User` 为 nil，密码照样输出。按 `@` 与 `://` 的位置截断才能两种形态都覆盖。
- **异步错误只写文档不计入判定**：README 已经承诺按错误率非零退出，而权限/慢消费者不一定会让调用失败，进程会以 0 退出，恰好是最需要报警的场景。
- **保留 nats.go 默认重连并让进程继续等信号**：两分钟中断后连接永久关闭，进程看起来在跑、实际不再服务；这才是要找的「静默僵尸」。
- **给 G114 加 `//nolint` 而不设超时**：慢客户端占住连接是真实风险，加 `ReadHeaderTimeout` 是实际修复；只有「按 `-pprof` 显式开启 pprof」这种设计选择用带理由的 nolint。
- **只给 `otel` 的 `CountUp` 加校验**：`server/` 是同一份 handler 逻辑的参考实现，两处必须一致，否则读者会抄到没修的那份。

**后果与复查条件**：只影响 `example/` 子模块与 `example/README.md`；库的 Go API、线协议与选项默认值不变，主模块的 `CHANGELOG` 不动、不发版本。`loadgen` 的错误率口径变化只影响这个演示工具：只有异步错误的运行以前退出 0，现在会失败。复查条件：`protoc-gen-connect-go` 升级后删除 README 的 `Close` 说明，并给 `Sum` 流补上释放路径；nats.go 若改动默认重连策略，重新核对 README「运行」一节的说明；错误率口径再变时，flag 帮助、README、输出行与本 ADR 四处同步。

---

## ADR-080 文档与实现的十三处对齐：发送 codec 回退、上界估算与死状态

**背景**：同一轮扫描里另有 13 条严重度偏低、但形状相同的问题：注释或规范承诺了一件实现不做的事。逐条按 `c979e0e` 复核后全部成立：

1. `WithCodecs` 文档说「第一个 codec 是客户端未表达选择时的首选」，但 `sendCodec` 固定为 `proto`，于是 `WithCodecs(connectproto.NewJSONCodec())`——完全按文档写的最短配置——构造时报 `send codec "proto" is not registered`。
2. `warnLargeMemoryBudget` 的注释说「先判断再相乘，极端取值不会溢出」，实现却是先 `window * effective` 再判溢出：乘积回绕成小正数时两个判断都为假，错误的「上界」被当成真值，恰好跳过这条告警。
3. `ClientInfo` 的注释说字段在打开流时填好、之后不再变化。流式调用实际先用空 `RequestSubject` 构造，`ready` 到达后才在读循环 goroutine 上写入（同时改写同一 `CallInfo` 的 `Codec`/`ResponseEncoding`）：打开期间读到的是空值，并发读取还是数据竞争。
4. `warnLargeMemoryBudget` 在 `window <= 0`、`readMaxBytes <= 0`、`maxConcurrent <= 0` 时直接返回，风险最高的三种配置反而一条日志都没有。
5. `doc.go` 说 `NewTransport` 与 `Mount` 会记录一条警告，漏了 `opts.logger == nil` 时直接返回的前提，默认配置下用户什么也看不到。
6. `LICENSE` 附录的版权行只有 `chenjpu`，没有作品名，仓库也没有 `NOTICE`，衍生分发时「Work」的范围只能靠猜。
7. `Metrics` 的注释说回调在「stream goroutine」上执行。服务端的 `StreamStarted` 实际跑在 NATS 订阅回调上、早于 `go stream.run()`，阻塞它会拖住同一订阅上后续所有 open 的分发。
8. `microServer.targets` 的注释宣称 id 校验用的是「roots the request-inbox pool」的 token。实际 `microID` 与 `instanceID` 是两次独立 `randomToken()`，这条注释描述了一个不成立的安全不变量。
9. `awaitCredit` 成功返回 `nil` 时并不停表，定时器要靠调用方在「有进展」和「返回错误」两条路径上分别调 `resetLocked`；漏调一次就会让下一次等待跳过装表并读到上一轮的 `fired`，误报停滞。
10. `awaitCredit` 的注释没写清返回值语义：`nil` 只代表这次等待结束（广播或虚假唤醒都会结束），不代表窗口已有空间。
11. `unaryCall.outcome` 的注释说「收到响应即 nil」，实现是 `terminalErr` 优先：响应已投递、随后被 `Close` 或 decode 失败终止的调用会记成失败。
12. `openRequest.declaredType` 只被写入、全仓库没有读取点，注释所说的「for diagnostics」并不存在。
13. `docs/protocol.md` §4.2 把 `Connect-Stream` 列为 `open` 的必需头，§12 又声明该文档为规范性；实现却把缺失值静默填成 `"unknown"`。

**决定**：

1. **发送 codec 回退到列表首位**：新增非导出字段 `sendCodecSet`，只有 `WithSendCodec` 置位；`validateEncoding` 在元素校验之后，若调用方没指定就取 `codecs[0].Name()`。默认列表首位仍是 proto，因此默认值不变；显式指定的名字仍然严格校验，拼错还是报错。
2. **先除后乘**：抽出 `perStreamBudget`，用 `window > math.MaxInt64/effective` 判断再相乘；每流上界同时取 `min(window × 有效上限, WithStreamMaxBytes)`，与 README 与 `design.md` §12.3 已有的公式一致。
3. **文档写清两种时机**：一元调用一次性填好；流式调用的 `RequestSubject` 由读循环在 `ready` 后写入，建立后或结束后再读。`docs/observability.md` 同步一句。
4. **三个「0」不再跳过估算**：`window == 0` 时用 `WithStreamMaxBytes`（`validateBuffers` 已要求它非零），`readMaxBytes == 0` 时用 `conn.MaxPayload()`，`maxConcurrent == 0` 时总量无上界，改打新消息 `connectnats: receive budget is unbounded because the call limit is unlimited` 并带上每流字节数。README 与 `production-deployment.md` 的表格同步。
5. **补前提**：`doc.go` 写明只有配置了 `WithLogger` 才会有这条日志。
6. **版权行补作品名**：`LICENSE` 附录改为 `Copyright 2026 chenjpu (connectnats-go)`，与源码头部的版权声明保持同一持有人与年份。
7. **补服务端回调事实**：`Metrics` 注释写明服务端的流开始回调跑在订阅分发回调上，阻塞它同时拖慢同一订阅上的后续 open。
8. **注释改成事实**：`targets` 说明比较的是独立生成的 `microID`，与路由 `instanceID` 不同源，因此发现流量拿不到 inbox token。
9. **写明定时器所有权**：`awaitCredit` 说明成功后由调用方 `resetLocked` 停表；`resetLocked` 说明每条发送路径都必须调用，并写出漏调的后果。
10. **写明返回值语义**：`awaitCredit` 说明 `nil` 只代表本次等待结束，调用方必须重新检查窗口后才能发布。
11. **写明优先级**：`outcome` 说明 `terminalErr` 优先，并给出原因（响应已到但被本地终止或解码失败的调用应报失败）。
12. **删除死字段**：去掉 `declaredType`，`validateOpen` 直接把解析出的字符串交给 `streamTypeFromToken`。
13. **按规范收紧**：缺失或空的 `Connect-Stream` 返回 `InvalidArgument`。`protocol.md` §4.2/§12 早已如此规定，本包客户端也始终发送；收紧后实现与规范一致，异构实现不会对同一帧给出不同结论。

**已否决**：

- **把「发送 codec 必须是第一个」写成无条件覆盖**：会连显式 `WithSendCodec("proto")` 也静默改成列表首位，拼错的名字不再报错。
- **把 `WithCodecs` 文档改成「列表必须包含 proto」**：与「第一个是首选」的承诺相反，还强迫只用一个 codec 的调用方多写一个选项；改实现比改承诺更小。
- **在 `validateOpen` 里继续容忍缺失的 `Connect-Stream`**：规范声明它是必需头，容忍只会让「什么是合法帧」取决于对端实现；它虽然是诊断字段，但也是服务端日志与 `CallInfo.StreamID` 的关联键。
- **把 `declaredType` 接进日志**：日志字段已由 `streamID`、`procedure`、`subject` 提供，多接一个字段只是再制造一次「看起来有诊断能力」的误解。
- **给 `maxConcurrent == 0` 编一个假想上限参与估算**：没有依据的数字比一句「无上界」更容易被当成容量规划输入。
- **把 `outcome` 改成「收到响应即成功」**：那会把解码失败和「响应到了但调用已被取消」记成成功，指标会掩盖真实失败。

**后果与复查条件**：Go API 不变（新增的是非导出字段），线协议不变（收紧的是规范早已要求的头），选项默认值不变（默认列表首位仍是 proto），`CHANGELOG` 不动、不发版本。可见行为变化两处：`WithCodecs` 不含 proto 且未指定发送 codec 时，由「构造失败」变为「用第一个 codec」；`WithMaxConcurrentCalls(0)` 且配置了 logger 时新增一条 WARN。ADR-044 第 2 条中「`0`（不限）或无限窗口不参与估算」被本 ADR 取代，该 ADR 的其余决定不变。

**证据**：`TestWithCodecsDefaultsSendCodecToFirst` 钉住回退与显式名字仍被校验；`TestValidateOpenFailures` 新增 `missing stream` 与 `empty stream` 两个用例；`TestMountWarnsAboutUnboundedMemoryBudget` 钉住「并发不限」与「只有字节窗口」两种配置的告警；`TestMountWarnsAboutLargeDefaultMemoryBudget` 与 `TestReadLimitAboveMaxPayloadWarns` 保持原口径。

复查条件：若将来实现字节窗口（`design.md` §12.3 的 Q2），`perStreamBudget` 的估算要一并改；若协议改为允许 `Connect-Stream` 可选，`validateOpen` 与 `protocol.md` §4.2 必须同时改，否则规范与实现再次分叉；`LICENSE` 的持有人或首次发布年份变化时只改那一行，不要改成区间。

---

## ADR-081 第六批低危修正：调用方 context、token 校验、关停与统计的一致性

**背景**：同一轮扫描的第六批共 28 条，覆盖调用期上下文、测试设施、关停状态机、协议严格性、可观测性与并发单次发送。它们单独看都是低危，但共同点是「实现与注释/规范承诺的边界不一致」，且大多只在竞态、32 位平台或关停窗口里出现：

1. 客户端 clean end 释放调用 `ctx` 后，已排队响应的解码仍用 `s.ctx`，尊重取消的 codec 会把成功响应当成取消（`#5`）。
2. `headerList` 只拒绝内部空白，`headerListValue` 不校验 token；非法 compressor 名能构造成功，却写出对端无法解析的列表（`#29`）。
3. natstest 的连接默认自动重连，测试中途关服务器时发布被缓冲；proxy 不校验 target Host、丢弃上游拨号错误、延迟转发阻塞 `Close`、`URL()` 丢失 scheme 与 userinfo；`RequireCode` 对 typed-nil 会空指针；启动失败只报 10 秒超时；testgate 把「测量失败」当成「平台不支持」（`#30`–`#34`、`#61`–`#63`）。
4. `finalize` 先 `cancel()` 后释放锁，`watchContext` 可能把「end 帧发布失败」改写成 `Canceled`；并发 `Shutdown` 可能在 flush 之前返回；`flushShutdown` 只在调用方有 deadline 时才限时；`Transport.Shutdown` 不等 demux 退出（`#41`–`#43`、`#77`）。
5. end 元数据的两个拼写可规范化到同一 trailer 名，后写者覆盖先写者；`splitProcedure` 接受空 token 而映射出非法 subject；关停窗口内的请求被静默丢弃（`#44`、`#76`、`#72`）。
6. `StreamTracker.Live` 由两次原子读相减，断言可跨两个瞬间；一元重复响应只计数不可观测；32 位平台把大计数器窄化成负数；micro 扇出在第一个错误处截断其余服务（`#50`、`#79`、`#69`、`#70`）。
7. header 副本未做 CR/LF/NUL 清洗；日志截断先整份转字符串；预算小于标记长度时反而超预算；指标快照在判空之前构造（`#58`、`#67`、`#66`、`#73`）。
8. `Send` 的检查与置位分处两个临界区，并发第二次 `Send` 可各发一条请求（`#80`）。

**决定**：

1. **解码用调用方 context**：`clientStream` 新增 `callerCtx`，`unmarshalMessage` 传它给 `codec.UnmarshalRead`。clean end 的 `cancel()` 只结束等待，不再影响已排队响应的解码。
2. **token 规则双向共用**：`headerList` 与 `headerListValue` 都走 `validListElement`（逐字节 `isTokenByte`），非法元素不写成 header；`newOptions` 在构造期拒绝非 token 的 compressor 名。
3. **测试设施可诊断**：natstest 的连接用 `nats.NoReconnect()`；proxy 校验 target Host、记录上游拨号错误、延迟转发用可被 `done` 中断的 timer、`URL()` 保留 scheme 与 userinfo；`RequireCode` 同时判 `ok && connectErr != nil`；启动失败时打印服务器日志尾部（有上限的环形缓冲）；testgate 的 `openDescriptors` 返回 error，Linux 读失败按测量失败报错，其它平台返回 `(-1, nil)` 表示不支持。
4. **关停状态机**：`serverStream.finished` 在 `finalize` 内、`cleanup` 的 `cancel` 之前置位，`watchContext` 据此忽略；`Service.Shutdown` 新增 `teardownDone`，并发调用者等 flush 完成（自己的 ctx 先过期则放行）；`flushShutdown` 统一 `context.WithTimeout(ctx, mountFlushTimeout)`；`Transport.Shutdown` 成功路径等 `poolDone`，ctx 过期路径不等，差异写入注释。
5. **协议严格性**：`decodeEndStream` 遇到两个规范化后同名的 trailer 键返回 `CodeInternal`；`splitProcedure` 拒绝 service 与 method 中的空 token；关停窗口内到达的帧式 open 回 end 帧、单消息请求回 status，均为 `CodeUnavailable`。
6. **可观测性一致**：`StreamTracker` 用单一 `live` 原子计数，`Live` 只读一次，断言与超时消息共用该快照；一元 `duplicateResponses` 计入 `ProtocolErrors`；`DroppedMessages`、`NumRequests`、`NumErrors` 用 `saturateInt` 饱和而非回绕；micro 扇出对单服务失败 `continue`，只有连接级错误（`ErrConnectionClosed`/`ErrConnectionDraining`）中断。
7. **日志与指标开销**：`truncateUTF8` 把 CR/LF/NUL 换成空格，header 副本始终合法；`truncateLogValue` 接受 `string` 或 `[]byte`，字节切片先切再转字符串，`limit` 小于标记时返回不带标记的前缀；`StreamStarted`/`StreamEnded` 先判回调非空再构造快照（构造器与结束时同办）。
8. **并发单次发送**：`unaryCall.sending` 占位，第二次并发 `Send` 返回 `CodeInternal` 且不触网；失败路径清除占位，`sent` 仍只在发布成功后置位。
9. **文档声明**：`Metrics` 注释明确禁止在回调内调用 `Transport.Close` 或无 deadline 的 `Shutdown`（`#52`）；实现层死锁改写暂缓。

**已否决**：

- **在 `#52` 同时改写回调死锁检测**：等待关系横跨 transport、service 与回调，改写风险高于收益；先用文档把禁止项说清楚。
- **把 `DroppedMessages`/`NumRequests`/`NumErrors` 改成 `int64`**：会改变公开 API；饱和处理保留字段类型，且只在 32 位平台触发。
- **`Transport.Shutdown` 在 ctx 过期后也等 `poolDone`**：违背调用方的时间预算；成功路径已经与 `Close` 对齐。
- **继续接受非 token 的 `Connect-Accept-Encoding` 元素**：本端写出的列表对端无法解析，等价于自造不互通。
- **micro 扇出在第一个错误处返回**：多响应集合会静默缺项，调用方却看起来成功。
- **对重复 canonical trailer 键取「最后一个」**：结果依赖 JSON map 迭代顺序，同一帧可能解码出不同 trailer。

**后果与复查条件**：Go API、线协议、选项默认值均不变，`CHANGELOG` 不动、不发版本。可见行为变化集中在更严格的一侧：非 token 的 compressor 名在构造期失败；非 token 的 accept-encoding 元素与空 subject token 被拒绝；关停窗口内的请求由静默改为 `Unavailable`；32 位平台上超大计数器饱和而不是变负。`#58` 会让 header 副本与 end-stream 正文在 CR/LF/NUL 处不同（正文保留原文），这是有意的降级口径。复查条件：若将来公开计数器改为 64 位，删除 `saturateInt`；若 codec 契约允许取消，`#5` 的用例继续作为回归；若 `Transport.Shutdown` 的 ctx 语义调整，`poolDone` 的等待策略与注释一起改。

**证据**：`TestClientCleanEndDrainsQueuedResponsesWithCancelAwareCodec`（`#5`）；`TestHeaderList`/`TestSetHeaderListRejectsNonToken` 与 `TestMountRejectsInvalidOptions` 的新 compressor 用例（`#29`）；`TestRejectClosedAnswersBothForms`（`#72`）；`TestEndStreamDuplicateCanonicalTrailerKey`（`#44`）；`TestTruncateUTF8MakesHeaderValue`（`#58`）；`TestTruncateLogValueBudget`（`#66`/`#67`）；`TestSplitProcedure` 新增空 token 用例（`#76`）；`TestUnaryConcurrentSendIsRejected`（`#80`）；`TestEnvelopeValidationMatchesBothForms` 更新了 token 错误消息（`#29`）。

---

## ADR-082 外部深审复核：一元终止竞态、请求压缩标志、帧式 unary 判定与队列容量上界

**背景**：一份针对 `f2f4e4b` 的外部深审提出 3 条 P1 与 3 条 P2；报告自身声明未运行 `go test`/`-race`/`vet`/Benchmark。逐条对照代码，并用真实 ACL 账号与真实 `max_subscriptions` 写临时探针验证后：四处成立、一处部分成立、一处不成立。

1. 一元客户端终止状态机的两个窗口（P1-02）。`onContextDone` 先 `publishCancel` 再置 `terminal`：`publishCancel` 因 `sent` 尚未置位而直接返回、不消费令牌，随后 `Send` 在发布后的复查里读到 `terminal == false`（`unary_client.go:366`），请求已上线但取消永不发布。`Receive` 又在解锁后才进 `onContextDone`，`deliver` 可在间隙写入 `received`，随后 `terminal` 被置成 ctx 错误，已到达的响应被丢弃，与 `444-445` 的「响应优先」注释相反。
2. 一元服务端请求的 `Connect-Compressed` 用 `singleHeaderValue` 读取（P2-01）。该 helper 把重复值读成缺失；压缩体因此绕过解压（proto 解码失败报 `InvalidArgument`），未压缩体标 `true` 则被接受。帧式 `open` 与一元响应路径都用 `headerBool`，只有这里宽松。
3. 帧式 `open` 的 unary 拒绝按 `req.streamType` 判定（P2-02），而不是注册表 `spec.StreamType`。声明 `server` 可让注册为 unary 的方法走帧式并被正常服务；声明 `unary` 会让注册的 server 流方法被错误拒绝。`protocol.md` §5.3 明写注册表为权威。
4. `WithWindow`/`WithReadBuffer` 只有下界（P2-03）。`window + controlSlack`、`readBuffer + controlSlack` 在 32 位 int 上溢出为负，`make(chan, 负数)` 直接 panic；`poolQueueCapacity` 直接把 `readBuffer` 当 channel 容量。
5. Mount 的订阅拒绝检测（P1-01）：报告称健康池会掩盖 ACL 拒绝，机制描述正确，但复现路径不成立。`poolRejection` 的 `errors.Is(current, previous)` 只解 `current` 的链；nats.go 的 ACL 拒绝是 `fmt.Errorf("%w: %s", ErrPermissionViolation, ne)` 包装体，上一条也是包装体，两个权限错误永不相等，本次拒绝仍落入第二段 switch 并报 `PermissionDenied`。真实缺口只在 `max_subscriptions`：`processTransientError(ErrMaxSubscriptionsExceeded)` 存的是裸哨兵，`errors.Is` 成立，池健康即放行，方法/取消订阅虽被拒也不报错。

**决定**：

1. **一元终止状态机收进一个临界区**。`Receive` 在已持锁的循环里同时检查 `received` 与 `terminal`；`ctx` 结束时在同一次持锁内置 `terminal`/`terminalErr` 并 `signalLocked`，解锁后才 `publishCancel` 与 `cleanup`；删除 `onContextDone`。这样 `deliver` 与终止在同一把锁下二选一，且 `Send` 的发布后复查一定能看到终止态并补发取消。
2. **请求压缩标志严格读取**。`newServerUnaryCall` 改用 `headerBool`：重复或非布尔值为 `CodeInternal`，与帧式 `open`、一元响应一致；解析失败走 `cancel()` 清理已构造的 context。
3. **注册表判定形态**。`dispatch` 的 unary 拒绝改判 `spec.StreamType`；未注册方法仍由 `req` 构造 `spec`，行为不变。`protocol.md` §5.3 的拒绝条件同步改为「注册表（未知 procedure 时为声明值）为 unary」。
4. **队列容量上界**。新增 `maxBufferCount = maxFrameWindow - controlSlack`（2^31 - 9），`validateBuffers` 拒绝超过它的 `window` 与 `readBuffer`，两个选项的注释写明原因。`maxConcurrent` 不改：`callLimiter` 是 0 字节元素的 channel，容量再大也不分配缓冲区，且 `warnLargeMemoryBudget` 已用 int64 夹取。
5. **P1-01 记录为已知限制，不改探针**。方法/取消订阅是队列组订阅，探针消息可能被同组其它副本取走，`Delivered()` 无法可靠判定；池探针的结论只覆盖池本身。`design.md` §6.1 写明该边界与 ACL 仍能报出的原因，复查条件沿用 ADR-076。

**已否决**：

- **为 P1-02 造一个失败前用例**：两个窗口都落在两次函数调用之间，没有可注入的钩子；阻塞 codec 只能停在 `PublishMsg` 之前，那是 ADR-074 F-1 已覆盖的大窗口。修复以锁内不变量为准，回归靠全量 `-race` 与终止路径用例。
- **把 `previous` 的包装体解链后比较**：仍只能区分「不同 subject 的 ACL 拒绝」，无法知道本次方法订阅是否被拒；真正的判据是每订阅错误，而 nats.go 不提供。
- **调低 `maxFrameWindow` 以限制内存**：那会改变线协议接受范围与容量策略，属于独立裁决；本 ADR 只阻止溢出，不评估 2 GiB 窗口是否合理。
- **给 `maxConcurrent` 加同样的上界**：它不参与 channel 缓冲分配，加一个与实现无关的魔法数只会让配置更难解释。
- **把对端 `Connect-Window` 夹到本地上界**：本地队列容量取自本地选项（`serverQueueCapacity`/`clientStream` 都读 `opts`），对端窗口只喂发送信用，不参与 `make(chan, ...)`。

**后果与复查条件**：Go API、线协议、选项默认值不变，`CHANGELOG` 不动、不发版本。可见行为变化四处：`window`/`readBuffer` 超过 2^31-9 由「构造成功后在建流时 panic」变为「构造失败」；帧式 unary 拒绝、以及「注册为流方法却被声明为 unary」的判定改为按注册表；一元请求的重复/非布尔 `Connect-Compressed` 由「读成未压缩」变为 `Internal`。P1-01 的静默放行仍是已知限制，只在「连接已满 + 腾出一个槽 + 此前已有 `max_subscriptions` 错误」时可达。复查条件：若 `nats.go` 提供每订阅可读的拒绝原因，删除池探针并直接按订阅判定，同时关闭 P1-01；若 32 位平台不再支持，`maxBufferCount` 可放宽；若 `Connect-Window` 的语义从「un-consumed 条数」改为其它单位，队列容量公式与本上界一起改。

**证据**：`TestUnaryRequestCompressedFlagIsStrict`（重复与非布尔值；修前两者都被当作未压缩并成功响应）；`TestServerRejectsFrameOpenForRegisteredUnaryDeclaredAsStream` 与 `TestServerServesRegisteredServerStreamDeclaredAsUnary`（修前前者放行 handler、后者回 `Unimplemented`）；`TestMountRejectsInvalidOptions` 新增两个超上界用例（修前构造成功，`NewClientStream` 时 panic）；`TestServerRejectsFrameUnaryOpen` 保持通过；P1-02 无失败前用例，`TestUnaryCancelSurvivesCloseDuringSend`、`TestClientInvariantsAcrossTerminationPaths`、`TestClientInvariantsUnderConcurrentTermination` 与全量 `-race` 作回归。

---

## ADR-083 1.0.3 发布裁决：1.0.2 后累积的用户可见兼容修复进入单一补丁

**背景**：1.0.2 之后 `main` 累积了 38 个提交（`v1.0.2..73c32f8`），从内部门禁与 profile 收敛（ADR-057–073）过渡到多批对模块使用者可见的正确性修复（ADR-074–082）。各 ADR 在「后果」中分别写了「不发版本 / `CHANGELOG` 不动」，其含义是各批不单独开版本；`code-review-tracker.md` §13 也写明改动「随下一次有实质内容的发布一起进入 tag」。本轮已确认线协议、Go API 与选项默认值不变，但行为收紧与修复已足够构成实质内容；继续让这些提交停在未版本化的 `main` 上，会让使用者无法通过模块版本获得修复。

**决定**：

1. **作为 1.0.3 兼容补丁发布**：`v1.0.3` 覆盖 `v1.0.2` 之后的全部累积提交，不改线协议、Go API 或选项默认值；按发布清单 §3.1 在冻结提交上重跑默认与夜间证据，`ci` 与 `nightly` 在该提交上通过后打签名 tag 并创建 Release。
2. **CHANGELOG 汇总可见变化**：`[1.0.3]` 按主题归并 ADR-074–082 的可见修复与兼容性说明；`example/` 与 `tools/` 改动只注明为独立模块变更，仍按各自 tag 线发布，`tools/v1.0.0` 不动。
3. **仅作废各批「不发版本」的处置**：本 ADR supersede ADR-057–082 中「不发版本 / `CHANGELOG` 不改」的按批处置（仅此句），使这些改动随本兼容补丁进入 `CHANGELOG` 与 `v1.0.3`。各 ADR 的技术裁决、既有 supersede 关系、C6 排除（ADR-055/056）、测试/性能范围（ADR-070/071/072/073）、`tools`/`example` 独立发布与线协议/API/默认值不变的结论全部保持有效。
4. **已知限制不因发布而关闭**：C6（背压时网络 I/O 在流状态锁内，缺真实部署 pprof/trace 触发）、P1-01（`max_subscriptions` 苛刻条件下静默放行）、`Shutdown` 不排空、无调用方身份、nightly `nats:2` 镜像浮动与跨主机 route/leaf、WAN、网络分区未验证，继续按 `code-review-tracker.md` §16 与发布清单 §6 登记，Release notes 保留。
5. **发布锚点后置**：冻结提交只写 CHANGELOG、ADR、README 与发布清单 §9 正文；证据目录名、`ci`/`nightly` run id 与 Release id 落在 tag 之后的文档锚点提交，不回头改被 tag 的树。

**已否决**：

- **等下一次改 API/线协议/默认值的版本再一起发**：这批修复包含调用方可观察的竞态、错误码、资源释放与配置校验修正，不是纯内部门禁；继续累积只会扩大一次发布要承担的行为面与回滚难度。
- **为每批修复单独开版本**：单批已有各自测试与 ADR，但每个 tag 都要重跑全量证据与夜间 1h soak，按批发布只会把同一棵树的验证成本重复支付；合并为一个兼容补丁更符合 1.0.1/1.0.2 的节奏。
- **把 C6 或 P1-01 作为发布前置一起修**：两者都缺触发证据或可靠探针（ADR-055/056、ADR-082 决策 5），本版不扩大范围；已知限制照常保留。
- **只改 `CHANGELOG` 而不追加 ADR**：与 ADR-057–082 的「不发版本」处置直接冲突，违反 `decisions.md` 只追加与 supersede 须显式记录的规则。

**后果与复查条件**：1.0.3 是兼容补丁，1.0.0–1.0.3 可混用；Go API、线协议、选项默认值不变。`example/`/`tools/` 仍独立发布，工具使用者需等 tools 自己的 tag。若后续发布再次改变「按批不发版本」的节奏，应在新 ADR 中说明；C6 的第一条件（真实部署 pprof/trace 证明锁内 I/O 影响）满足前不重开。

**证据**：`CHANGELOG.md` 的 `[1.0.3]` 条目；冻结提交上默认规格（当前为 35 gate / 49 mutation / 33 claim）与夜间规格（8/8/8）的 `trustlab run`、`verify`、`score -max-rate 0`；`ci` 与 `nightly` 在冻结提交上的 run id 与证据目录名在 tag 后的发布清单 §9 与 tracker §17 记录。

---

## ADR-084 1.0.3 发布前修复：最低 Go 补丁版本提升到 1.27.5，热路径分配回到预算

**背景**：1.0.3 首个冻结提交（`b12194f`）的 `ci` 与本地 `trustlab` 默认规格在 `govulncheck` 上失败：按模块要求的 Go 1.27.4 扫描时，标准库 `net/http`、`encoding/json`、`mime/multipart` 带有 GO-2026-7037/7038/7039/7049/7051/7052，修复版本为 1.27.5；`go.mod`、`example/go.mod`、`tools/go.mod` 的 `go 1.27.4` 指令会让 CI 与 WSL 自动选用这个有漏洞的补丁版本。此外 `ci` 的 `TestBenchmarkBudgets` 在 linux/amd64 上测得 `BenchmarkUnary` 为 58 allocs/op、约 5.5 KiB/op，超过 ADR-069 记录的 52 / 5000 B：`splitProcedure` 的新校验在客户端构造与分发路径各调用一次 `strings.Split`（每次 2 次分配），`unaryCall.Send` 拆出的 `requestHeader` 又让 header map 逃逸到堆。

**决定**：

1. **提升最低 Go 补丁版本到 1.27.5**：三个 `go.mod` 的 `go` 指令由 `1.27.4` 改为 `1.27.5`；README、`docs/dev-environment.md`、`docs/development-plan.md` 与 `CHANGELOG.md` 的当前版本要求同步，历史 ADR 与记录中的 `1.27.4` 文本与数字不变（含 ADR-043）。此项只提升工具链下限，不改变 Go API、线协议或选项默认值，ADR-083 的兼容补丁定性继续有效。
2. **消除新增热路径分配，不放宽预算**：`hasEmptyToken` 与方法段校验改为原地扫描；header 仍由 `Send` 在栈上分配一个 map，`fillRequestHeader` 只负责填充。`BenchmarkUnary` 回到 52 allocs/op / 5000 B 以内，`TestBenchmarkBudgets` 的既有上限不变。
3. **重新冻结**：以上改动形成新的冻结提交，默认与夜间证据、`ci` 与 `nightly` 均在该提交上重跑；`b12194f` 上的失败运行与证据作废，不进入发布记录。

**已否决**：

- **放宽 `TestBenchmarkBudgets` 上限**：会撤销 ADR-069 的收窄并把回归固化进基线；分配回归来自新增校验与传参方式，属于可修的实现细节。
- **只在 CI 中安装 1.27.5 而保留 `go 1.27.4`**：本地、下游与 WSL 仍会按模块指令选择有漏洞的标准库，冻结树上的 `govulncheck` 失败不能被 CI 特例掩盖。
- **重写已推送的 `b12194f`**：`origin/main` 已指向该提交，重写历史不是修复；在其上追加修正并在新提交上重新验证。

**后果与复查条件**：`tools/v1.0.0` 保持不动；`example/` 与 `tools/` 随各自 tag 线发布时继承 1.27.5 下限。若未来 Go 标准库再出现影响传入依赖的 CVE，按同一方式提升 `go` 指令并重新冻结。热路径新增任何校验都必须在 linux/amd64 上通过 `TestBenchmarkBudgets`；若确实无法避免新增分配，应另立 ADR 说明并重新测量，而不是静默放宽。

**证据**：新冻结提交上的 `go test -run '^TestBenchmarkBudgets$' -count=1 -v .`（linux/amd64：`BenchmarkParseFrame` 1 alloc / 48 B；`BenchmarkUnary` 52 alloc / 不超过 5000 B；`BenchmarkBidiPingPong` 在 42 alloc / 2570 B 以内）与 `govulncheck ./...`（`No vulnerabilities found.`）；`trustlab` 与 `ci`/`nightly` 结果按 ADR-083 记录在 tag 后的锚点提交。

---

## ADR-085 1.0.3 后四项低危修正：无回复请求静默丢弃、一元提前返回释放请求体、暴露 `StreamMetrics.PublishFailures`、响应元数据预算并入规范化遍历

**背景**：1.0.3 发布后复核发现四处低危问题。①（N12）`Service.rejectClosed` 在关停窗口内对没有 `Reply` inbox 的请求仍调用 `rejectUnary`/`reject`，因无法回复而写入 `msgDroppedStatus`/`msgDroppedEnd` WARN；正常路径的 `dispatchUnary` 对空 `Reply` 早已静默丢弃，两者不一致。②（N13）`serverUnaryCall.Receive` 在 `aborted || peerCanceled` 分支直接返回，没有清空 `request` 与内嵌的 `requestData.raw`，handler 从未读取请求时载荷会随调用保留到释放。③ 服务端 `publishFailures` 只写不读，调用方无法按调用聚合「终态没送达」，WARN 日志也无法接入告警；同时暴露出两处计数与 `StreamEnded` 的竞态：帧流的 `timeout`/`abortWith`/`keepaliveIdleExpired` 在解锁后才计数，一元 `abortWith` 在取消 handler 后才发布并计数状态，handler 可能先进入清理并上报 `StreamEnded`。④（N11 复开）客户端 `mergeResponseMetadataLocked` 对每条消息调用 `responseMetadataUsage` 扫描全部 header 计算响应元数据存在性与字节数；之前「不修」的理由是校验遍历同时完成拷贝与方向校验，但无响应元数据的普通数据消息上，这次扫描是独立于 `decodeMetadata` 的额外遍历。

**决定**：

1. **N12 关闭窗口的拒绝路径与正常路径对齐**：`rejectClosed` 在 `msg.Reply == ""` 时立即返回，既不发布也不写 `msgDroppedStatus`/`msgDroppedEnd` WARN。带 `Reply` 的帧式与单消息请求仍按原行为回复 `Unavailable`。只影响日志噪声，不改变对端可见结果。
2. **N13 提前返回也释放请求体**：`serverUnaryCall.Receive` 的 `aborted || peerCanceled` 分支在解锁前清空 `c.request = nil` 与 `c.requestData = streamMessage{}`，与解码路径的 `defer` 一致。
3. **暴露服务端每调用发布失败数**：`StreamMetrics` 新增兼容字段 `PublishFailures int`，只在服务端 `StreamEnded` 报告每个调用终态发布失败的次数：帧流统计 `headers` 与 `end` 控制帧（一次失败计 1，二者都失败可为 2；含单次 `ErrMaxPayload` 重试后的失败），单消息一元统计唯一的 `status` 响应（最多 1）。`StreamStarted` 与客户端回调恒为零，其余字段口径不变，计数经 `saturateInt` 饱和。不新增回调、不改 wire、不改选项默认值。此条只取代 ADR-038 决策 6、ADR-040 决策 4 中「`publishFailures` 计数不对外暴露」的边界，以及 ADR-047、ADR-053 边界说明中「只用 WARN 与内部计数观察」的对应表述；日志文案、计数对象与重试语义不变。`duplicateResponses` 与 `lateFrames` 仍不暴露：前者是防御性计数，后者属于池级、无法归属到单流。
4. **消除计数与 `StreamEnded` 的竞态**：帧流把计数拆到 `countControlPublishFailure`，`timeout`/`abortWith`/`keepaliveIdleExpired` 在持有 `mu` 时、`cancel`/`Broadcast` 之前计数，`finalize` 在 `cleanup` 之前计数，因此 `service.finish` 读取 `publishFailures` 时不会漏掉本次终止的失败。一元 `abortWith` 在取消 handler 前设置 `statusPublishDone`，`publishStatus` 返回后关闭；`cleanup` 在注销与 `StreamEnded` 前等待该通道（`finish`/`finishSend` 与 handler 同 goroutine，发布先于 `cleanup`，无需等待）。`abortWith` 仍在锁外发布，不引入新的锁内网络 I/O，C6 的取舍不变；等待只发生在被中止调用的清理路径。
5. **N11 将响应元数据预算并入既有规范化遍历**：新增 `canonicalizeHeadersWithResponseMetadata`，在 `parseFrame` 校验 header 名的同一次遍历中统计 `Connect-Res-*` 的存在性与 key+value 字节数（需要重新规范化的键按规范化后的名字计，名字不可解析但前缀匹配的键仍计入，保证垃圾键不能绕过预算），结果存入 `frame.responseMetaPresent`/`frame.responseMetaBytes`；`mergeResponseMetadataLocked` 改为接收 `*frame` 并直接使用缓存值，普通数据消息不再二次扫描全部 header。此条取代 ADR-046 决策 2 的 `responseMetadataUsage` 实现方式与 `code-review-tracker.md` §10/§11 中 N11 的「不修」裁决（历史文本保留）：首帧后封口、累计预算上限、元数据方向校验与晚到元数据拒绝的语义全部不变，`decodeMetadata` 仍只在确实存在元数据时运行并完成拷贝与方向检查。
6. **版本与证据节奏**：以上改动在 `v1.0.3` 之后进入 `main`，不属于 1.0.3。由于新增公开字段 `StreamMetrics.PublishFailures`，按 SemVer 下一次发布应作为新的次版本（兼容新增）而不是补丁；在用户确认版本策略前不打 tag、不创建 Release，`CHANGELOG.md` 记在 `[Unreleased]` 下。版本冻结时按 ADR-048/ADR-049 在新的冻结提交上重跑默认与夜间 `trustlab` 证据及 `ci`/`nightly`，`tools/v1.0.0` 不动。

**已否决**：

- **删除只写不读的 `publishFailures` 而不暴露**：会丢掉按调用聚合「终态没送达」的唯一信号；既有日志与测试依赖该计数，暴露为可选字段的兼容成本更低。
- **把 `lateFrames` 或 `duplicateResponses` 一并暴露**：二者「不暴露」的依据仍成立，不借本次扩展 API 面。
- **新增 `Metrics.PublishFailure` 回调**：每调用字段已能在 `StreamEnded` 聚合与告警，新增回调只会增加调用路径与锁外回调面。
- **去掉响应元数据的校验或推迟方向检查**：方向错误仍是协议错误，封口与预算也必须保持；可消除的只是无元数据消息上的第二次遍历。
- **只暴露计数而不处理竞态**：`StreamEnded` 会偶发读到 0，公开字段的口径将不可测试也不可信；必须在同一批修掉计数顺序。

**后果与复查条件**：Go API 兼容新增 `StreamMetrics.PublishFailures`，线协议、选项默认值与既有字段语义不变；1.0.x 可继续混用。新增回归见 `TestRejectClosedWithoutReplyIsSilent`、`TestUnaryReceiveEarlyReturnReleasesTheRequestPayload`、`TestMetricsPublishFailuresFrameStream`、`TestMetricsPublishFailuresUnaryCall`、`TestUnaryCleanupWaitsForAbortStatusPublish`、`TestCanonicalizeHeadersWithResponseMetadata`，并复用既有响应元数据封口/预算/方向测试。热路径不得回归 `TestBenchmarkBudgets` 的 52 allocs/op、5000 B 上限（linux/amd64）；为把缓存字段留在既有 48 字节 `frame` 内，`frameKind` 收紧为 `uint8` 枚举并提供 `String()`（仅包内类型，测试中对应的 `string(frameX)` 同步为 `frameX.String()`），实测 `BenchmarkParseFrame` 48 B/op、`BenchmarkUnary` 52 allocs/op / 约 4.95 KB/op、`BenchmarkBidiPingPong` 42 allocs/op / 约 2.55 KB/op，预算断言未放宽。若未来需要暴露 `lateFrames` 或改变 `PublishFailures` 的计数口径，应另立 ADR 并同步 `protocol.md` 与 `design.md`。

**证据**：上述测试与 `docs/protocol.md` §12.4、`docs/design.md` §11、`docs/optimization-plan.md` §3.3、`CHANGELOG.md` `[Unreleased]`；本地四道门禁与基准预算在提交前验证，默认/夜间 `trustlab` 证据与 `ci`/`nightly` 留到版本冻结提交生成。

---

## ADR-086 终态发布失败按尝试计数；一元 cleanup 等待状态发布的取舍

**背景**：1.0.3 后复核提出两条低危问题。①（N14）`serverUnaryCall.cleanup` 现在会等待 `abortWith` 的状态发布完成，再执行 `unregisterUnary`、释放并发名额和上报 `StreamEnded`。推演确认不会死锁：`cleanup` 只由 handler goroutine 的 `defer` 调用，`done` 由 `abortWith` 自己的 goroutine 关闭，`aborted` 守卫保证只赋值一次；代价是在连接背压时，名额释放被推迟到该次发布返回，受 NATS 写超时约束（约一分钟量级）。②（N15）`PublishFailures` 计的是失败的发布尝试，不是失败的帧：帧流上 `abortWith`/`timeout`/`keepaliveIdleExpired` 的 `end` 发布失败后不会置 `endSent`，`finalize` 还会重试一次；若重试也失败会再计一次，同一个 `end` 帧可计 2。ADR-085 决策 3 与 tracker §18 写的「一次失败计 1，二者都失败可为 2」只覆盖 `headers` 与 `end` 各失败一次，没有覆盖同一 `end` 的两次失败尝试。

**决定**：

1. **N14 接受该取舍并留痕**：保留 `cleanup` 对 `statusPublishDone` 的等待；它换来 `StreamEnded` 能读到最终的 `publishFailures` 与终态码。等待只发生在被中止的一元调用清理路径，且只推迟注销、名额释放与 `StreamEnded` 回调，不阻塞其他调用；最坏延迟受 NATS 写超时约束。`unary_server.go` 的 `cleanup` 注释与 `code-review-tracker.md` §19 记录此代价与无死锁理由，不新增超时或异步释放。
2. **N15 保留「按失败发布尝试计数」的口径**：不改变 `StreamMetrics.PublishFailures` 的字段名或语义，也不把同一帧的多次失败合并成 1。一次发布尝试（含 `publishEndLocked`/`writeStatus` 内部单次 `ErrMaxPayload` 降级重试后仍失败）只计 1；同一 `end` 帧在终止路径与 `finalize` 的两次尝试都失败时计 2。因此帧流单次调用最多 3（`headers` 1 次 + `end` 最多 2 次），单消息一元最多 1（唯一 `status`）。该口径是 ADR-085 决策 3 的澄清而非行为变更；ADR-085 原文保留，由本 ADR 补充。
3. **文档与测试同步**：更新 `metrics.go` 的字段注释、`server_stream.go`/`unary_server.go` 的计数注释、`docs/protocol.md` §12.4、`docs/design.md` §11、`docs/optimization-plan.md` §3.3 与 `CHANGELOG.md` `[Unreleased]`；新增 `TestMetricsPublishFailuresCountsFailedAttempts`，用 `abortWith` 与 `finalize` 连续两次发布失败钉住同一 `end` 计 2 的预期。`docs/code-review-tracker.md` 追加 §19，§18 历史文本保留不改。

**已否决**：

- **把计数改成「失败的帧数」**：会丢掉「重试也失败」的信号，且需要额外记录哪些帧已计过数；现有 `StreamEnded` 聚合按尝试计数更直接，也便于与 WARN 日志逐条对应。
- **取消 cleanup 对状态发布的等待以立即释放名额**：会重新引入 `StreamEnded` 偶发读到旧 `publishFailures`/终态码的竞态，且释放延迟仍受同一次发布的 NATS 写超时影响，收益有限。
- **给 cleanup 等待加独立超时或异步释放**：增加状态与定时器复杂度，还可能让 `StreamEnded` 在状态发布仍进行时触发；当前没有证据表明该延迟造成实际容量问题。

**后果与复查条件**：Go API、线协议与选项默认值不变，仅文档口径与测试补充；`PublishFailures` 的上限由 2 改为 3（帧流）的说明进入协议与设计文档，既有字段值语义不变。若未来连接背压导致名额释放延迟成为可观测问题，应另行测量后决定是否引入异步清理，而不是直接去掉等待；若未来把计数口径改为去重，需另立 ADR 并同步字段注释、`protocol.md` 与 `design.md`。

**证据**：`TestMetricsPublishFailuresCountsFailedAttempts`、`TestMetricsPublishFailuresFrameStream`、`TestMetricsPublishFailuresUnaryCall`、`TestUnaryCleanupWaitsForAbortStatusPublish` 与 `TestDocumentationConsistency`；`docs/protocol.md` §12.4、`docs/design.md` §11、`docs/optimization-plan.md` §3.3、`CHANGELOG.md` `[Unreleased]`、`docs/code-review-tracker.md` §19；本地门禁在提交前验证。

---

## ADR-087 Go 版本策略：拆分 `go` 与 `toolchain`，最低次版本按 n-1 跟随，依赖要求更高时取较高值

**背景**：1.0.3 发布前为纳入标准库安全修复，ADR-084 把三个 `go.mod` 的 `go` 指令从 `1.27.4` 提升到 `1.27.5`；更早的 ADR-043 同样把 `go` 指令当作安全补丁下限。对库来说，`go` 指令是使用者的硬下限，会通过依赖图传播到下游主模块：任何依赖都会把使用者主模块的 `go` 行抬到 `1.27.5`，禁用自动切换（`GOTOOLCHAIN=local`）的环境会直接拒绝加载；而 `toolchain` 行只影响主模块自身，依赖的 `toolchain` 行不会被消费者用于选择工具链。外部评审 E5 早已指出把补丁号写进 `go` 指令会强制所有下游升级（`docs/code-review-external.md` E5），1.0.3 当时为发布安全基线保留该写法；1.0.3 已发布后，应按库的职责把两者拆开，并把后续升级规则固定下来。本批同时升级依赖（`connectrpc.com/connect/v2` 2.1.0 → 2.2.0、`nats-server/v2` 2.15.3 → 2.15.4 等），其中 `nats-server/v2 v2.15.4`、`nkeys v0.5.1`、`jwt/v2 v2.9.1` 要求 `go 1.27.0`，抬高了根模块与 `example/` 的依赖下限；`tools/` 的依赖（`x/tools v0.53.0` 等）最高只要求 `1.26.0`。

**决定**：

1. **拆分 `go` 与 `toolchain`**：根与 `example/` 的 `go.mod` 由 `go 1.27.5` 改为 `go 1.27.0` + `toolchain go1.27.5`，`tools/go.mod` 改为 `go 1.26.0` + `toolchain go1.27.5`。`go` 行只声明模块最低支持的 Go 版本与语言版本；`toolchain` 行声明本仓库开发、测试、CI 与证据使用的补丁版本。
2. **最低版本按 n-1 跟随，依赖要求更高时取较高值**：`go` 指令取「当前最新稳定 Go 次版本（n）的前一个次版本（n-1），写成 `x.y.0`」与「直接/间接依赖的 `go` 指令最高值」两者中的较大者，不把补丁号写进 `go` 指令。当前最新稳定为 Go 1.27，n-1 为 `1.26.0`；`tools/` 依赖最高要求 `1.26.0`，故为 `go 1.26.0`；根与 `example/` 受 `nats-server/v2 v2.15.4` 等依赖约束为 `go 1.27.0`。只有新的稳定次版本发布（且依赖不要求更高）时才提升到新的 n-1（例如 Go 1.28 发布后升到 `go 1.27.0`）；`toolchain` 行跟随当前验证过的稳定补丁版本并随安全补丁更新。此项取代 ADR-043 决策 3 及其「把 `go.mod` 降到 1.27.0」的否决、ADR-084 决策 1 及其「若未来 Go 标准库再出现影响传入依赖的 CVE，按同一方式提升 `go` 指令并重新冻结」的后果条款；两条 ADR 的历史文本、ADR-043 决策 1/2 与 ADR-084 决策 2/3 不变（其中 1.27.5 修复 GO-2026-7037/7038/7039/7049/7051/7052 的事实仍成立）。
3. **安全修复的提示放在工具链与文档，不放在 `go` 指令**：本仓库的 CI、`govulncheck` 与 `trustlab` 证据继续使用 1.27.5：`actions/setup-go` v7.1.0 与 `govulncheck-action` v1.1.0 内嵌的 setup-go v6.2.0 在 `GOTOOLCHAIN != local` 时都优先解析 `go.mod` 的 `toolchain` 行，WSL 默认 `GOTOOLCHAIN=auto` 同样选用 1.27.5。README、`docs/dev-environment.md`、`docs/development-plan.md`、`SECURITY.md` 与 `CHANGELOG.md` 写明当前最低版本（根与 `example/` 为 1.27.0，`tools/` 为 1.26.0），并强烈建议（本仓库开发与 CI 必须）使用 1.27.5+：1.27.0–1.27.4 的标准库带 GO-2026-7037/7038/7039/7049/7051/7052，而库在 `status.go`/`micro_server.go` 实际使用 `encoding/json`，在低补丁上运行 `govulncheck` 会失败。
4. **发布与证据节奏**：`v1.0.3`（冻结提交 `ecd3696`、tag 与 Release `482589753`）保持原样，仍以 `go 1.27.5` 发布；本次改动在 `a49fa53` 之后进入 `main`，包含依赖升级与最低版本放宽，属于兼容变更，随下一次版本（按 ADR-085 为 1.1.0）发布。不重打 1.0.3、不更新既有证据；下次冻结时在冻结提交上重跑默认/夜间 `trustlab` 证据与 `ci`/`nightly`。`tools/v1.0.0` 不动。

**已否决**：

- **保留 `go 1.27.5`**：会把下游锁在最新补丁上，离线或 `GOTOOLCHAIN=local` 的消费者被一个库阻断；依赖模块的 `toolchain` 行对消费者不起作用，不能靠它替代。
- **所有模块一律写 `go 1.26.0`**：`nats-server/v2 v2.15.4` 等依赖要求 `go 1.27.0`，写 1.26.0 会违反「模块 `go` 行不低于依赖 `go` 行」的约束，`go mod tidy` 也会回写为 1.27.0。
- **拆分后不在 CI/文档保留安全提示**：停在旧补丁的下游会误以为没有安全要求；`toolchain` 下限、README/SECURITY 提示与 `govulncheck` 门禁必须保留。
- **把 `go` 指令降到依赖下限以下**：同上，模块无法通过 tidy 与构建。

**后果与复查条件**：根与 `example/` 按 Go 1.27 语言版本编译，`tools/` 按 Go 1.26 语言版本编译，工具链均为 1.27.5；三个模块 `go mod tidy -diff` 均无输出。后续提交不得使用高于各模块 `go` 行的语言特性或标准库 API（语言特性由编译器按 `go` 行限制，过新的标准库符号由 `go vet`/CI 提示）；依赖再次抬高 `go` 行时同步更新三个模块与文档，并在新 ADR 记录。CI 或本地若设置 `GOTOOLCHAIN=local`，`setup-go` 会忽略 `toolchain` 行而只按 `go` 行安装 1.27.0/1.26.0，必须保证该环境的实际工具链 ≥1.27.5，否则 `govulncheck` 失败；`docs/dev-environment.md` 已写明。

**证据**：根与 `example/go.mod` 为 `go 1.27.0`、`tools/go.mod` 为 `go 1.26.0`，三者均为 `toolchain go1.27.5`；`go version` 输出 `go1.27.5 windows/amd64`；`go list -m` 显示根与 `example/` 的 `GoVersion=1.27.0`、`tools/` 的 `GoVersion=1.26.0`；三个模块 `go mod tidy -diff` 无输出；`gofmt -l .`、`go vet ./...`（含 `example/`、`tools/`）、`golangci-lint run ./...`、`go test -race -count=1 ./...`、`TestDocumentationConsistency`、linux/amd64 `TestBenchmarkBudgets` 与 `govulncheck ./...` 结果见本次提交与 `code-review-tracker.md` §20。

---

## ADR-088 CI `vuln` job 显式指定 Go 1.27.5：嵌套 `setup-go` 在 `GOTOOLCHAIN=local` 时会回退到 `go` 行

**背景**：ADR-087 拆分 `go` 与 `toolchain` 后，`6656ce5` 的 CI `vuln` job 先运行顶层 `actions/setup-go` v7.1.0（`go-version-file: go.mod`），再运行三次 `golang/govulncheck-action` v1.1.0。2026-12-18 的 `5b9fe61` CI run `50220818516` 中 `vuln` job 失败：govulncheck 报告代码受 17 个标准库漏洞影响（另有 2 个 imported packages、2 个 required modules 漏洞未被调用），退出码 3。用 go1.27.0 运行 `govulncheck v1.11.0` 可复现完全相同的 17 条结果（GO-2026-6603、6605、6607、6608、6610、6611、6612、6613、6617、6809、6859、7037、7038、7039、7049、7051、7052，修复版本在 1.27.2–1.27.5），而三个模块在 go1.27.5 下均为 `No vulnerabilities found`。根因是 `actions/setup-go` 安装完成后会把 `GOTOOLCHAIN=local` 写入 `GITHUB_ENV`；`govulncheck-action` v1.1.0 内嵌的 `setup-go` v6.2.0 在读取 `go-version-file` 时，`parseGoVersionFile` 见 `GOTOOLCHAIN=local` 就跳过 `toolchain` 行，只按 `go` 行安装（根与 `example/` 为 1.27.0，`tools/` 为 1.26.0）。因此顶层本来安装的 1.27.5 被第一次扫描实际使用的 1.27.0 取代（后续调用还会按 `tools/go.mod`、`example/go.mod` 的 `go` 行安装 1.26.0/1.27.0）。ADR-087 决策 3 的“`setup-go` 在 `GOTOOLCHAIN != local` 时优先读 `toolchain` 行”本身正确，但没有覆盖外层 `setup-go` 导出 `GOTOOLCHAIN=local`、嵌套 `setup-go` 继承该环境的情况；版本政策不变。

**决定**：

1. **`vuln` job 显式指定扫描工具链并移除外层 `setup-go`**：`.github/workflows/ci.yml` 的 `vuln` job 删除顶层 `actions/setup-go` 步骤；三次 `govulncheck-action` 调用均改为 `go-version-input: '1.27.5'` 且不再传 `go-version-file`。`setup-go` 的 `resolveVersionInput` 优先采用显式 `go-version`，不再解析 `go.mod`，因此无论外层是否设置 `GOTOOLCHAIN=local`、也无论扫描哪个模块，三段扫描都安装并使用 go1.27.5。`checkout`、`repo-checkout: false`、覆盖三个 `go.sum` 的 `cache-dependency-path` 与 `work-dir: tools`/`example` 保持不变。
2. **最低版本与扫描版本各司其职**：三个 `go.mod` 的 `go` 行保持当前最低支持版本（根与 `example/` 为 `1.27.0`，`tools/` 为 `1.26.0`），不写补丁号；`toolchain go1.27.5` 与 CI 的 `go-version-input: '1.27.5'` 共同表示经验证的开发/CI 补丁版本。后续升级 `toolchain` 补丁版本时，须同步更新三个 `go.mod` 与 `.github/workflows/ci.yml` 中的显式版本；新增 ADR 时一并记录。CI 只做扫描，不改变模块语言版本。
3. **文档与留痕**：更新 `ci.yml` 注释说明为何不能保留外层 `setup-go` 或仅传 `go-version-file`；`CHANGELOG.md` `[Unreleased]` 增加修复与证据说明；`docs/code-review-tracker.md` 追加 §21。ADR-043、ADR-084、ADR-087 的历史文本保留不改；`v1.0.3` 的 tag、Release、既有证据与文档不改，不另打新 tag，`trustlab` 证据仍在下次冻结提交上生成。

**已否决**：

- **保留顶层 `setup-go`，仅继续传 `go-version-file`**：嵌套 `setup-go` 仍会读到 `GOTOOLCHAIN=local` 并按 `go` 行安装 1.27.0/1.26.0，问题不解决。
- **把 `go` 行写回 `1.27.5`**：直接违背 ADR-087，会把下游硬下限抬到最新补丁，`GOTOOLCHAIN=local` 的下游会被阻断。
- **保留 `go-version-file` 并设置步骤级 `GOTOOLCHAIN=auto` 或每次扫描前重置环境变量**：依赖 `setup-go` 与环境变量的覆盖顺序，且后续 action 仍会再次导出 `GOTOOLCHAIN=local`；显式 `go-version-input` 更直接、可审计。
- **把 `go-version-input` 设为 `stable` 或动态读取 `toolchain` 行**：`stable` 会随最新稳定发布漂移，扫描工具链不再是验证过的固定补丁；动态 shell 解析增加隐式步骤。当前三个模块共用同一验证补丁，显式固定并在补丁升级时同步更符合本仓库做法。

**后果与复查条件**：`vuln` job 的三个模块扫描固定使用 go1.27.5，本次失败恢复为通过；`go` 行仍只表示最低支持版本。后续 `toolchain` 补丁升级时若漏改 `ci.yml` 的 `go-version-input`，扫描会停留在旧补丁，需在升级步骤中一并核对。若 `govulncheck-action` 未来升级改变了内嵌 `setup-go` 的输入语义，或仓库需要为不同模块指定不同扫描工具链，应另立 ADR 调整。

**证据**：本地 `go version` 固定为 `go1.27.5 windows/amd64`（`GOTOOLCHAIN=local`）时，根、`example/`、`tools/` 三个模块运行 `govulncheck v1.11.0 ./...` 均输出 `No vulnerabilities found`；切换 PATH 到 go1.27.0 时根模块复现 17 条标准库漏洞与退出码 3；`.github/workflows/ci.yml` 已移除 `vuln` job 顶层 `setup-go` 并将三段 `go-version-input` 设为 `1.27.5`；提交后以 GitHub Actions 的 `vuln` job 复核。详见本次提交与 `code-review-tracker.md` §21。

---

## ADR-089 终态守卫补齐与一元 cleanup 不再等待失败日志

**背景**：对 `ecd3696..7ef4764` 的复核发现两处低危边界。① 帧流 `finalize` 只在发布 `end` 后置 `finished`，而 `end` 发布失败时 `endSent` 仍为 false、`terminating` 仍为 nil；`abortWith`/`timeout`/`keepaliveIdleExpired` 的守卫只检查 `endSent`/`terminating`，不检查 `finished`。handler 返回后 `Service.finish` 会在同一 goroutine 调用 `finalize` 再上报 `StreamEnded`，但 `Shutdown` 的快照仍可能持有流指针，或 deadline/keepalive 恰好触发，使迟到的终止路径在终态决定之后再发布一次 `end` 并在失败时追加 `publishFailures`（可能发生在 `StreamEnded` 之后）；`late()`/`terminate`/`peerCanceled`/`keepaliveExpired` 同样没有检查 `finished`，`metricsEndInfo` 还在解锁后才读取 `publishFailures`。② 一元 `abortWith` 用 `defer close(done)` 在 `publishStatus` 返回后才关闭 `statusPublishDone`，而 `publishStatus` 在失败计数后同步写 WARN；慢或阻塞的 `slog` handler 会拖住 `cleanup` 的注销、名额释放与 `StreamEnded`，与 ADR-086 决策 1「最坏延迟受 NATS 写超时约束」的描述不符。

**决定**：

1. **帧流所有终态/迟到路径都观察 `finished`**：`server_stream.go` 的 `timeout`、`abortWith`、`keepaliveIdleExpired`、`keepaliveExpired`、`terminate`、`peerCanceled` 与 `late()` 守卫加入 `finished`；`finalize` 在持锁时将 `headerErr`/`endErr` 计入 `publishFailures`，再置 `finished = true`；`metricsEndInfo` 在同一 `mu` 临界区内读取 `publishFailures`。终态决定之后不会再发布 `end`、改变 `protocolErrors`/`terminating`，也不会追加计数。可直接观察到的失败尝试上限不变：终止路径失败后 `finalize` 仍会重试一次，因此帧流单次调用最多 3（`headers` 1 + `end` 2）、一元最多 1（ADR-086 决策 2 不变）。
2. **一元 `cleanup` 只等状态发布尝试与计数，不等失败日志**：`publishStatus` 返回失败发布错误，计数仍在其中完成；`abortWith` 在 `statusPublishDone` 关闭前完成计数（用带 `defer close(done)` 的内联调用保证异常时也释放等待），关闭后再写 WARN；`finish` 与 `finishSend` 仍在计数后同步写 WARN。`cleanup` 等待 `statusPublishDone` 的语义保留，但延迟现在只受 NATS 写超时约束，慢日志 handler 不再推迟注销、并发名额释放与 `StreamEnded`。ADR-086 决策 1 的保留等待与无死锁理由不变，等待范围由本条澄清；ADR-086 历史文本保留不改。
3. **文档与测试**：更新 `unary_server.go`/`server_stream.go` 注释、`docs/protocol.md` §12.4、`docs/design.md` §11、`docs/optimization-plan.md` §3.3、`CHANGELOG.md` `[Unreleased]`；新增 `TestFinalizeClaimsTerminalState`，更新 `TestUnaryCleanupWaitsForAbortStatusPublish` 以钉住「失败日志阻塞时 `cleanup` 仍完成且 `StreamEnded` 已读到 `PublishFailures=1`」；`docs/code-review-tracker.md` 追加 §22。`v1.0.3` 的 tag/Release/历史证据与历史文档文本不改，`tools/v1.0.0` 不动。

**已否决**：

- **保留 `finalize` 解锁后计数，靠调用顺序保证不竞态**：`Shutdown`/keepalive/deadline 可在 handler goroutine 之外并发触发；`StreamEnded` 的契约是按调用报告最终值，必须由锁内状态与计数保证。
- **只在终止路径守卫加 `endSent`/`terminating`，在 `finalize` 失败时补置其中一个**：会把「终止原因」与「终态已决定」混在一起，且 `outcome()` 的错误码会改变；复用显式 `finished` 语义更清楚。
- **为关闭日志等待而取消 `cleanup` 对 `statusPublishDone` 的等待**：会重新引入 `StreamEnded` 读到旧计数的竞态；把关闭信号移到计数之后、日志之前即可同时满足两者。
- **在 `cleanup` 等待上加独立超时**：同 ADR-086，当前没有证据表明 NATS 写超时内的延迟造成容量问题。

**后果与复查条件**：两处都是低危边界修正，不改 Go API、线协议、选项默认值或预算断言；`TestBenchmarkBudgets` 的 52 allocs/op、5000 B 上限不变。若未来把失败 WARN 改为异步日志或调整终态发布路径的计数口径，应另立 ADR 并同步字段注释与 `protocol.md`/`design.md`。

**证据**：`TestFinalizeClaimsTerminalState`、`TestUnaryCleanupWaitsForAbortStatusPublish`、`TestMetricsPublishFailures*`、`TestLateFrameAfterEndIsDropped` 与 `TestDocumentationConsistency`；本地在 go1.27.5 下通过定向测试与既有门禁，详见本次提交与 `code-review-tracker.md` §22。

---

## ADR-090 评审测试缺陷修复：32 位常量溢出、32 位编译门禁与覆盖率补齐

**背景**：最新一轮评审提出三处测试、门禁与覆盖率问题，均不改变库功能结论。①（T1）`TestKeepaliveStampsAreElapsedDurations` 曾把相对包级 `keepaliveEpoch` 的已过时间与固定 `time.Minute` 比较，`t.Parallel()` 在整套测试运行超过一分钟后（如 `-count=5` 的后续轮次）会失败；`5b9fe61` 已把断言改为与 `clock.start` 前后的 `time.Since(keepaliveEpoch)` 比较，并检查 `markSent` 推进了时间戳，本次复核当前代码已是该相对断言。②（T2）`size_test.go` 的 `WithStreamMaxBytes(2 << 30)` 在 32 位 `int` 溢出，库在 linux/386 可编译但测试包编译失败；CI 只跑 amd64，未发现。③（T3）覆盖率统计显示 `Transport.Shutdown` 41.7%、`flushShutdown` 66.7%、`mapPublishError` 40%，客户端 `keepaliveIdle`/`keepaliveIdleExpired` 为空实现；后两者注释已在 `8543593`/`497bb12` 说明客户端不会调度空闲检查，但 `Shutdown`/`flushShutdown`/`mapPublishError` 的等待、超时与错误映射分支缺少直接回归用例。

**决定**：

1. **T1 保持相对时间断言并复验**：不修改已正确的断言；以 `go test -count=5 -shuffle=on -run '^TestKeepaliveStampsAreElapsedDurations$' .` 与全量回归复核。后续 keepalive 时间戳断言必须相对 `keepaliveEpoch` 或同一测试内的 `time.Since`，不得假设测试进程存活时间。
2. **T2 消除 32 位测试常量溢出**：`TestMountWarnsAboutUnboundedMemoryBudget` 的 byte-only 子项改用 `WithStreamMaxBytes(1 << 30)`（1 GiB，在 32 位 `int` 内）并保留 `WithMaxConcurrentCalls(4)`；最坏上界 4 GiB 仍超过 `memoryBudgetWarnBytes`（1 GiB），测试意图不变且无需 build tag。不修改库 API、线协议与选项行为。
3. **CI 新增 32 位编译检查**：`.github/workflows/ci.yml` 的 `build` job 增加 `CGO_ENABLED=0 GOARCH=386 go vet .`；`go vet` 会编译包与测试但不执行 386 测试二进制，`CGO_ENABLED=0` 避免 ubuntu-latest 交叉编译依赖 32 位 gcc/libc。既有 amd64 build/vet、test、lint、vuln、tools 与 examples job 不变。
4. **T3 补齐覆盖率与注释**：`client_stream.go` 的 `keepaliveIdle`/`keepaliveIdleExpired` 注释明确为设计上不会被调用（never called by design），继续保持空实现以满足 `keepalivePeer`。新增 `TestTransportShutdownWaitsForPendingSetup`（pending 预约阻塞 `Shutdown`，无 deadline 时走 `FlushTimeout`，`abandon` 后正常返回）、`TestTransportShutdownHonorsContextWhilePending`（已取消与超时 ctx 的返回，覆盖 `flushShutdown` 早退与 `FlushWithContext`）、`TestTransportShutdownWithClosedConnection`（连接已关闭时跳过 flush 并释放池订阅）和 `TestMapPublishError`（`ErrMaxPayload`、`ErrHeadersNotSupported`、`ErrConnectionClosed`/`ErrConnectionDraining` 与兜底分支的 code、message 与 cause）。不改变 `Shutdown` 不排空的已知限制，不新增生产代码路径。
5. **文档与证据节奏**：追加本 ADR、`docs/code-review-tracker.md` §23 与 `CHANGELOG.md` `[Unreleased]`；`docs/decisions.md` 只追加，历史 ADR 与既有 tracker 文本不改。`v1.0.3` 的 tag、Release、历史证据与 `tools/v1.0.0` 不动，暂不打新 tag；下次版本冻结提交再跑默认与夜间 `trustlab` 证据。

**已否决**：

- **给 `size_test.go` 加 `//go:build !386 && !arm` 或按 `strconv.IntSize` 分支**：测试只需在 32 位也能表达「大字节预算触发告警」；直接用 1 GiB 常量更简单，且保留 32 位下的测试编译覆盖，无需按平台跳过或分叉。
- **CI 执行 `GOARCH=386 go test .`**：32 位测试执行需要 32 位工具链或模拟环境，成本与收益不成比例；本项目只要求 32 位可编译，`go vet` 编译测试包足以抓住常量溢出与构建错误。
- **为 `Transport.Shutdown` 未覆盖的「ctx 与 drain 同时完成」竞态分支加生产钩子或压力循环**：该分支返回成功或 ctx 错误两条主路径均已覆盖，二者同时就绪时按文档「完成优先」处理，语义等价；不引入生产钩子或 flaky 循环。
- **把 `keepaliveIdle`/`keepaliveIdleExpired` 从客户端类型删除或改为 panic**：客户端通过 `keepalivePeer` 接口注册到 keepalive loop，空实现是接口要求；panic 会在未来误装配时扩大故障面，注释已写明设计边界。

**后果与复查条件**：仅测试、CI 与注释变化，不改 Go API、线协议、选项默认值与预算断言；`TestBenchmarkBudgets` 的 52 allocs/op、5000 B 上限不变。amd64 覆盖率（`go test -coverprofile`）：`Transport.Shutdown` 41.7% → 83.3%、`flushShutdown` 66.7% → 100%、`mapPublishError` 40% → 100%（`Shutdown` 剩余未覆盖为 ctx 与 drain 同时完成的等价分支）；客户端两个空实现仍为 0%，由注释说明设计上不会调用。若未来把 32 位列为运行时支持目标，应把 `GOARCH=386 go test` 纳入 CI；若新增客户端 keepalive 调用路径，必须同步实现而非依赖空桩。

**证据**：`TestKeepaliveStampsAreElapsedDurations`（`-count=5 -shuffle=on`）、`TestMountWarnsAboutUnboundedMemoryBudget`、`TestTransportShutdownEndsCalls`、`TestTransportShutdownWaitsForPendingSetup`、`TestTransportShutdownHonorsContextWhilePending`、`TestTransportShutdownWithClosedConnection`、`TestMapPublishError`；`CGO_ENABLED=0 GOARCH=386 go vet .` 在本机 go1.27.5 与 WSL 均通过；`docs/code-review-tracker.md` §23；提交后以新 CI run 复核。

---

## ADR-091 一元调用用 `context.AfterFunc` 兜底被放弃的调用：`received` 优先、不派生 ctx（修订 ADR-058「做不到的部分」与 ADR-075 第 5 条的事实描述）

**背景**：ADR-058 删除了一元的常驻 watcher，并声明「ctx 结束且调用方既不 `Receive` 也不 `Close` 时资源不自动释放」的缺口（ADR-075 第 5 条、README 已知限制）。直接使用 `Transport.NewClientStream` 的调用方如果在一个可取消 ctx 上发出请求后放弃调用，即使 ctx 取消或超时，路由与并发名额也要等到 `Transport.Close()` 才释放。ADR-058 当时否决 `context.AfterFunc` 的依据是每调用无条件多 4 次分配（`BenchmarkUnary` 78→82 allocs/op）；该基准传入的是 `context.Background()`，其 `Done()` 为 nil、永远不会结束，本不需要注册。

**决策**：

1. **只对可结束的 ctx 注册**：`newUnaryCall` 在 `StreamStarted` 构造回调与清理保护之后调用 `watchContext`；`ctx.Done() == nil`（`Background`/`TODO` 或 `WithoutCancel` 等）直接跳过。注册在 `c.mu` 内完成，已 `cleaned` 的调用不再注册；`watchStop` 存入调用状态，由 `cleanup` 在锁内取出并在锁外调用 `stop()`，清除对调用方 ctx 的持有。
2. **`received` 优先**：`onContextDone` 在同一把 `mu` 下先检查 `cleaned`/`received`/`terminal`。响应已经由 `deliver` 交付（`received == true`）时不置终态、不清理，后续 `Receive` 仍解码并交付该响应，由 `Receive`/`Close` 收尾；已有本地终止原因（`Close`/`abort`/panic 清理/等待中的 `Receive`）同样先到先得，不被 ctx 覆盖。
3. **其余情况与 `Receive` 观察到 ctx 结束走同一状态转换**：置 `terminal` 与 `terminalErr = contextError(ctx.Err())`，`signalLocked()` 唤醒等待中的 `Receive`，解锁后 `publishCancel()` 再 `cleanup()`。`sent` 尚未置位时取消令牌留给 `Send` 发布后的复查补发（ADR-074），因此 `Send` 在途（例如阻塞 codec）时不会在请求前发布取消。
4. **不改变现有一元契约**：仍然不派生 context，`unaryCall.ctx` 是调用方 ctx；不新增公开 API、选项、指标或日志；`received` 后放弃调用仍要 `Receive`/`Close`，`ctx.Done()==nil` 且永不 `Close` 的调用仍占到 `Transport.Close`。服务端与帧式流不受影响。

**证据**：`unary_context_watch_test.go` 覆盖：不 `Receive`/`Close` 时 cancel 与 deadline 自动释放（路由/名额归零、`StreamEnded` 一次、服务端 handler 被取消）、`received` 优先返回响应且不提前清理、ctx 先结束丢弃迟到响应且不二次结束、构造时 ctx 已取消、`Send` 在途时取消延后到请求之后、调用结束后停止 watcher 不再响应 ctx、`Background` 不注册 watcher。`TestUnaryInFlightGoroutines` 继续钉住 32 个在途一元调用不增加常驻 goroutine。

**成本**：`BenchmarkUnary` 使用 `context.Background()`，走 `Done()==nil` 跳过路径，linux/amd64 预算维持 52 allocs/op、5000 B（本机 Windows/amd64 同次测得 52 allocs/op、4920 B）。同一基准把 ctx 换成循环外创建的 `context.WithCancel(context.Background())` 后为 55 allocs/op、约 5062 B/op（+3 allocs、约 +142 B，连续 3 次一致）：只有实际带 `Done()` 的调用承担 `AfterFunc` 的登记/停止成本，换来取消后的异常路径自愈。

**已否决**：

- **所有 ctx 都注册 `AfterFunc`**：`Background()` 不可能结束，为它登记只会把分配成本摊到最常见的热路径，并重现 ADR-058 量到的额外分配。
- **恢复派生 ctx 或常驻 watcher goroutine**：派生 ctx 会改变 `Send` 阻塞自定义 codec 的可见行为（ADR-061），常驻 goroutine 则回到每调用一个等待者；`AfterFunc` 在取消前不占 goroutine，回调只在 ctx 结束时执行一次。
- **`received` 后也立即清理**：响应已进入 `inbound` 但尚未解码，提前释放并上报 `StreamEnded` 会把一次正常响应报成终态甚至取消，且清理后再 `Close`/再次 `Receive` 的语义不再对称。保留 `received` 优先，代价是放弃已交付调用的调用方仍要 `Close`。
- **为回调另造错误码或吞掉异常**：回调与 `Receive` 路径共用 `terminalErr`、上下文错误映射和既有清理流程；不新增公开错误面。

**后果与复查条件**：修订 ADR-058「做不到的部分」中「ctx 结束且不 `Receive`/`Close` 时资源不自动释放」的结论，以及 ADR-075 第 5 条与 README 对现状的描述；ADR-058 的其余结论（不派生 ctx、`wake` 通道、流式保留 watcher）不变。若以后把一元调用改成异步发送队列或给 `AfterFunc` 增加每次调用的预算约束，重算 `sent` 与取消的先后及可取消 ctx 的分配成本。`TestBenchmarkBudgets` 仍以 `context.Background()` 的 `BenchmarkUnary` 为准。

---

## ADR-092 服务端一元调用在连接永久关闭时随 `closePool` 自动收尾（修订 `stream-lifecycle` 的 `connection_close` 契约）

**背景**：ADR-091 让客户端一元调用在 ctx 结束时能释放本地资源；服务端一元调用仍只把 ctx 绑在客户端 `Connect-Timeout-Ms` 与 `WithMaxCallDuration` 上，没有 keepalive 或连接状态监听（`unary_server.go:183-194`）。连接永久关闭时 `poolGone` 触发 `closePool`，但它只调用 `abortStreams` 处理帧式流（`server.go:420-463`），`cancelRoutes` / `unaryLive` 只有 `Service.Shutdown` 才会处理（`server.go:503-519`）。因此连接关闭后若进程不 `Shutdown`，且没有 deadline / `WithMaxCallDuration`、handler 又不自己返回，handler goroutine、并发槽、`cancelRoutes` 与 `unaryLive` 会一直保留；而池已消失，客户端既收不到响应，也无法再送达取消。此前 `docs/stream-lifecycle.md` 的 `connection_close` 行把这条写成由 `Shutdown` 收尾的显式边界。

**决策**：

1. **`closePool` 同时中止一元调用**：在 `s.mu` 下设置 `poolClosed = true`，并在同一临界区快照 `s.streams` 与 `s.cancelRoutes`；解锁后分别对帧式流与一元调用执行 `abortWith(err)`（`Unavailable`）。一元 `abortWith` 置 `aborted`/`publishedErr`、取消 handler ctx、尝试发布状态并关闭 `statusPublishDone`；handler 返回后既有 `cleanup` 注销 `cancelRoutes`/`unaryLive`、释放并发槽并上报 `StreamEnded`。连接已断时状态发布失败按既有口径计入 `publishFailures`/日志，不阻碍本地清理。
2. **`Shutdown` 优先，不产生第二条中止路径**：`closePool` 发现 `s.closed` 已置位时只记录 `poolClosed` 并返回，由 `Shutdown` 用自己的 `Unavailable` 文案中止全部调用；`Shutdown` 在此之前已置 `closed`，新调用无法再注册。连接关闭先发生时 `closePool` 设置 `poolClosed` 并 abort 调用；随后进入的 `Shutdown` 由 `abortWith` 的 first-wins 守卫（`unary_server.go:603-608`）保证不会重复取消或重复上报。不在 `closePool` 里置 `closed`，以免破坏 `Shutdown` 的 `first` 分支与 `teardownDone`。
3. **`registerUnary` 拒绝已关闭的池**：在 `s.closed` 之外检查 `s.poolClosed`，返回 `Unavailable`（`request inbox pool closed`），与帧式 `register`（`server_dispatch.go:264-272`）一致；并发注册要么已被快照 abort，要么注册失败并释放槽。
4. **`Service.SubscriptionCount` 与 `Transport` 对齐**：`poolGone` 已关闭时返回 0，不再把 NATS 已关闭的订阅计为有效；`s.subs`/`s.poolSub` 的引用释放仍留给 `Shutdown`/GC，属有界保留。
5. **只处理永久关闭，不改变短时断连契约**：短时断连/重连中 `poolGone` 不关闭，帧式流仍由 keepalive 或 deadline/`WithMaxCallDuration` 兜底，一元调用仍依赖客户端 deadline、`WithMaxCallDuration`、handler 返回或 `Service.Shutdown`；`_cancel` 在断连期间仍可能丢失。handler 忽略 ctx 永不返回时资源仍无法回收（`docs/stream-lifecycle.md` §4）。不新增 API、选项、线协议或默认值。

**证据**：`unary_server_disconnect_test.go` 覆盖：服务端连接关闭取消无 deadline 的一元 handler、释放 `cancelRoutes`/`unaryLive`/并发槽并使 `SubscriptionCount` 归零且 `StreamEnded` 为 `Unavailable`；`Shutdown` 与连接关闭竞态时只结束一次；handler 忽略 ctx 时 `closePool` 不阻塞 demux、残留仍由 handler 返回或 `Shutdown` 收尾；`poolClosed` 后 `registerUnary` 被拒绝。既有 `TestCallsResumeAfterNATSRestart`、`TestInflightStreamSurvivesBothSidesReconnect` 与 `testgate` 覆盖短时断连不回归。

**已否决**：

- **短时断连也立即取消服务端一元调用**：库不拥有 `nats.Conn`，不应覆盖用户的连接回调；短暂断连后 nats.go 可能重连并完成调用，立即取消会误杀仍可完成的请求，也破坏“双方重连后旧流可继续”的既有语义。
- **只改文档、要求每个应用在 `ClosedHandler` 调用 `Service.Shutdown`**：连接永久关闭后池已不可用，库能自行完成的收尾不应依赖每个使用方都不遗漏；`Shutdown` 仍是进程退出与短时断连的兜底，但不是唯一自愈路径。
- **在 `closePool` 里直接置 `s.closed = true`**：`Shutdown` 用 `first := !s.closed.Load()` 决定是否执行退订、中止、flush 与关闭 `teardownDone`；提前置位会让后续 `Shutdown` 跳过 teardown 并可能永久等待。用 `poolClosed` 单独表达池/连接不可用更清晰。
- **连接关闭时跳过所有状态发布与 WARN**：会改变 `PublishFailures` 口径并与帧式 `abortWith` 行为不一致；当前保留失败计数与日志。

**后果与复查条件**：`docs/stream-lifecycle.md` 的 `connection_close` 行由“由 `Shutdown` 收尾 / handler 只在 deadline 或 `Shutdown` 退出”改为“`closePool` 自动中止并取消 handler ctx”，§4“单消息一元 + 连接断开”拆分为永久关闭与短时断连两种情形；`docs/production-deployment.md` §7 同步。行为变化是连接永久关闭时服务端一元 handler 会更早收到 ctx 取消，客户端是否收到错误仍取决于客户端自己的连接/ctx。若将来给一元增加保活或连接级信号（协议 v2），重新评估短时断连路径与 `WithMaxCallDuration` 的必要性。

---

## ADR-093 异常终止的残余边界用标准用法 note 与 `Mount` 启动 WARN 表达，不改协议或强制默认上限

**背景**：ADR-092 已让服务端一元调用随自身池关闭自动收尾；客户端一元由 ADR-091 的 ctx watcher 与连接永久关闭的 `abortAll` 收尾。仍存在的边界是“远端进程死掉但对端 NATS 连接仍活”、`WithKeepalive(0,0)`、`MaxReconnects(-1)`，以及 handler 忽略 ctx 或永久阻塞：前者没有连接关闭信号，后者 Go 无法终止 goroutine。是否应改协议（给一元加保活/每调用通道）或把 `WithMaxCallDuration` 改成强制默认，需要明确裁决。

**决策**：

1. **不改协议、不强制默认 `WithMaxCallDuration`**：协议 v1 已冻结，给一元加每调用通道/保活属于 v2 级变更，且即使有取消信号也不能终止忽略 ctx 的 handler；默认强制调用时长会误杀合法的长调用，库无法替业务选定合法时长（`connectnats.go:666-676`）。`WithMaxCallDuration`、`WithStreamIdleTimeout`、`WithUnaryDeadlineRequired` 保持 opt-in。
2. **补标准用法 note**：在 `docs/production-deployment.md` §8.1 集中写明异常终止场景的标准配置（客户端一元 deadline、`WithUnaryDeadlineRequired`、直接流 `Close`、服务端 `WithMaxCallDuration`/`WithStreamIdleTimeout`、keepalive 双侧开启、有界 NATS 重连、`ClosedHandler`/supervisor 后 `Shutdown` 并重建、指标观测），并明确“忽略 ctx 的 handler 仍只能靠进程重启回收”的残余边界；README 硬限制段引用该节。
3. **加一个零 API/零协议变化的启动提示**：`Mount` 在 `WithMaxCallDuration` 与 `WithStreamIdleTimeout` 均为 0 且配置了 `WithLogger` 时记录一条 `connectnats: calls have no service-side duration bound` WARN（`msgCallDurationUnbounded`，带两个配置值）；只提醒、不拒绝、不改默认值，任一上界已配置则保持静默。`NewTransport` 不打印该提示，因为两项仅服务端生效。
4. **残余边界继续由指标与进程生命周期兜底**：`StreamStarted`/`StreamEnded` 差值、`Shutdown` residue、`ReconnectFailure`、`SubscriptionCount` 与 handler 执行时长用于发现异常；`Transport.Close` 对未 detach 流记 residue 的 X-3 另一半仍留待后续，不在本条范围。

**证据**：新增 `TestMountWarnsAboutUnboundedCallDuration`（`size_test.go`）：两项均未配置时 `Mount` 通过 `WithLogger` 记录该 WARN；仅配置 `WithMaxCallDuration` 或仅配置 `WithStreamIdleTimeout` 时不再记录；既有 `TestMountWarnsAboutLargeDefaultMemoryBudget` 等日志测试不回归。`TestDocumentationConsistency` 校验 ADR 编号、引用与链接。标准用法 note 在 `docs/production-deployment.md` §8.1 与 README 硬限制段。

**已否决**：

- **强制默认 `WithMaxCallDuration`**：改变既有调用语义，长调用会被业务外的时间上限截断；且不解决忽略 ctx 的 handler，只会让运维误以为已有强杀保证。
- **现在给一元加协议保活（v2）**：协议不兼容，且对不返回的 handler 仍无解；等出现第二方使用或线上 `StreamStarted`/`StreamEnded` 持续失衡（`docs/code-review-tracker.md` X-5）再评估。
- **只写文档不加启动提示**：默认配置仍然静默，使用方容易漏配；启动 WARN 在已接入 `WithLogger` 的部署中给出一次性提醒，不增加正常配置的日志噪声。
- **在 `NewTransport` 也打印该提示**：两个上限只对 `Mount` 生效，客户端提示会产生误导。

**后果与复查条件**：无 API、协议、默认值变化；启用 `WithLogger` 且两个上界均关闭的 `Mount` 会多一条 WARN。标准用法 note 是异常终止场景的权威说明；若未来协议 v2 引入一元保活、或强制默认上界被证明安全（有业务时长分布证据），另立 ADR 修订。`docs/code-review-tracker.md` X-3 的 Mount WARN 项标记为已落地，`Transport.Close` residue 项保持未做。

---

## ADR-094 每消息解 reader 复用、帧流编码缓冲复用与栈上解析帧（supersede ADR-069 事实 3 与决策 4）

**背景**：1.0 冻结了线协议、Go API 与选项默认值；ADR-073 的真实 100 并发压测显示库内 CPU 只占 9–14%、GC 不在前列，因此这一轮只做不改协议/API/默认值的局部小清理，不做协议 v2、自研 NATS 解析器或大对象池。候选从 `BenchmarkServerStreamWindow/window=16` 的 `alloc_objects` 与常规基准选出：`bytes.NewReader`、帧流每消息新建的 `encodeMessage` 缓冲、每收帧新建的 `*frame`，以及两个被实测否决的候选（自定义 `sliceReader`、预分配出站 header map）。同时重新核对默认窗口 16 的取舍与部署调优文档。

**事实**（2026-12-21，WSL2 linux/amd64，Go 1.27.5，nats.go v1.56.0，`taskset -c 0-3`，进程内 NATS）：

1. `Codec.UnmarshalRead` 的契约写明 `dst` 与 `src` 只在调用期间有效，codec 返回后不得保留或继续使用；因此把传给它的 `*bytes.Reader` 放回 `sync.Pool` 是契约允许的。原先每解一条消息调用一次 `bytes.NewReader`（48 B/次）。
2. 帧流的 `Send` 并不是异步排队：客户端 `clientStream.Send` 在 `sendLocked` 里同步等待 ready/credit 后立即 `publishLocked`，首条消息随 `open` 同步发布；服务端 `serverStream.Send` 同样等 credit 后同步 `publishLocked`。nats.go `PublishMsg`/`publish` 在返回前已把 header 与 payload 拷进写缓冲（ADR-069 事实 1）。客户端的 `outbox`/`outboundFrame.payload` 只在 `flushOutboxLocked` 被读，两处 append 都只写 `outboundFrame{frame: frame}`，没有任何写入 payload 的生产路径；outbox 实际只排 `close-send`/`credit` 控制帧。因此 `Send` 返回即可归还 `encodeBufferPool` 的 `*bytes.Buffer`，打开帧、压缩与非压缩、发布失败路径都成立。
3. `parseFrame` 每个收到的帧都 `new(frame)`（48 B/次）；生产调用点可以把 `frame` 放在栈上，由 `parseFrameInto(f *frame, …)` 填充。
4. **自定义 `sliceReader` 不做**：`&sliceReader{…}` 传入 `io.Reader` 接口仍逃逸到堆（`go build -gcflags=-m` 显示 `moved to heap`），只可能把 48 B 降到 24 B，分配次数不变，还多一个新类型。
5. **预分配 header map 不做**：微基准对比 map literal 与 `make(map[string][]string, 8)`：2 键 79.55 vs 79.30 ns、均 79 B/6 allocs；4 键 55.71 vs 55.84 ns、均 64 B/4 allocs，零收益。真正开销在 `setHeader` 的每键 `[]string` 与 `setHeaderInt` 的 `FormatInt`；每流复用 header map 仍按 ADR-063 否决。
6. **默认 `WithWindow(16)` 不改**：实测窗口 1 为 20.5–21.2k msgs/s、16 为 192–201k、64 为 320–333k、不限为 615–632k（每次调用 1000 条）；16 已避开窗口 1 的约 10 倍悬崖，同时保持 `window × 有效接收上限` 的默认最坏上界（NATS 默认 1 MiB 时每流 16 MiB，改 64 则 64 MiB，1024 并发上界从 16 GiB 变 64 GiB）并钉住 `TestByteEnvelopeSentinel`。窗口属于接收侧配置，按方向生效；批量响应用户可在消费侧显式调 `WithWindow(64)` 并按公式重算预算，调优步骤写入 `production-deployment.md` §5.1，应用层合批仍由业务用 `repeated`/批量一元显式表达，库不做透明合并。

**决策**：

1. **解 reader 复用**：`message.go` 新增 `unmarshalReaderPool`、`acquireUnmarshalReader`、`releaseUnmarshalReader`（归还前 `Reset(nil)`）。`clientStream.unmarshalMessage`、`serverStream.unmarshalMessage`、`unaryCall.decodeResponse`、`serverUnaryCall.Receive` 四处 `UnmarshalRead` 调用改用池化 reader；`TestReleaseUnmarshalReaderResets` 钉住归还清空。
2. **帧流编码缓冲复用**：`clientStream.Send` 与 `serverStream.Send` 从 `encodeBufferPool` 取缓冲并 `defer releaseEncodeBuffer`，`clientStream.encode`/`serverStream.marshalMessage` 改走 `encodeMessageInto`；原 `encodeMessage` 包装已无调用方，删除（所有发送路径都传缓冲）。`message.go` 的池注释同步说明一元与帧流都同步发布。
3. **栈上解析帧**：`wire.go` 新增 `parseFrameInto`，生产入站路径（`client_stream.go`、`server_stream.go`、`server_dispatch.go`）改用栈上 `var frame frame`；`parseFrame` 保留为包装，供测试/基准使用并保留 `BenchmarkParseFrame` 的 1 alloc/48 B 预算。
4. **只改这三项**：`sliceReader`、预分配 header map、header map 复用不做；不做 `sync.Pool` 复用 `frame`；不改默认窗口、不新增自动调优选项、不加透明合批 API；线协议、Go API、`WithWindow(16)` 及其他默认值不变。

**证据**（同机 `-count=3`，基线与本树对比；耗时为区间，分配数为确定值）：

| 基准 | 基线 allocs / B | 本树 allocs / B | 耗时 |
|---|---|---|---|
| `BenchmarkUnary`（默认 GOMAXPROCS） | 52 / 4,960–4,963 | **50 / 4,869–4,876** | 约 -4%（约 120 µs → 105–120 µs/op，受噪声影响） |
| `BenchmarkBidiPingPong`（默认 GOMAXPROCS） | 42 / 2,548–2,550 | **34 / 2,137** | 约 -3% |
| `BenchmarkBidiPingPong`（`taskset -c 0-3`） | 41–42 / 2,531–2,535 | **33–34 / 2,117–2,120** | 约 66–69 µs → 30–65 µs/op（噪声大） |
| `BenchmarkBidiOpen`（`taskset -c 0-3`） | 140 / 13,411–13,416 | **130 / 12,898–12,912** | 约 -3% |
| `ServerStreamWindow/window=16`（`taskset -c 0-3`） | 18,409–18,413 / 约 1.56 MB | **14,278–14,284 / 约 1.35 MB**（-22% 对象、-14% 字节） | 约 5.02–5.18 ms → 4.85–5.00 ms（-3%） |

- `BenchmarkBidiPingPong` 的 33/34 差异来自 `GOMAXPROCS`：基线上同样有 41（单 P）与 42（多 P）的差别，预算按上限取 34。
- `BenchmarkParseFrame` 保持 1 alloc/48 B（包装本身）。
- 基准预算收紧：`bench_budget_test.go` 的 `BenchmarkUnary` 52/5000 → **50/4920**，`BenchmarkBidiPingPong` 42/2570 → **34/2170**；`BenchmarkParseFrame` 1/48 不变。
- 原型先通过 `go test -short` 与 `go test -race -short`，移植后通过 `go test -short`、全量 `-race` 与文档一致性测试；详见 `code-review-tracker.md` §24。

**被 supersede 的旧记录**（旧文不改，仅在此标注作废范围）：

- ADR-069 事实 3「帧流不能照搬：`outboundFrame.payload` 要等到窗口 credit 才发布，回收点跨 goroutine、不可判定」——与当前代码不符，`outboundFrame.payload` 没有写入点，outbox 只含控制帧；帧流 `Send` 同步发布，作废。
- ADR-069 决策 4「只改一元：`clientStream.encode` 与 `serverStream.marshalMessage` 继续每消息新建」——作废，帧流两处已改走 `encodeMessageInto` 与池。
- ADR-069「已否决」第一条中「给帧流也池化（回收点不可判定）」——编码缓冲部分作废；header map 复用与压缩缓冲池化的否决不受影响（ADR-063 与 ADR-069 其余部分仍有效）。
- ADR-069 supersede 清单里「ADR-060 决策 1/3 与 ADR-067 末尾『编码缓冲仍是每次新建』对一元作废、对帧流仍成立」——对帧流也改为作废；ADR-060 决策 2（不池化解压缓冲）不受影响。
- ADR-060 决策 1「不池化 `encodeMessage` 的 `bytes.Buffer`」与 ADR-067 末尾的「编码缓冲每次新建」——经本条对帧流也作废。

**已否决**：自定义 `sliceReader`（接口传参仍逃逸，不减 alloc，增类型）；预分配出站 header map（零收益）；`sync.Pool` 复用 `*frame`（`parseFrameInto` 栈帧已消除分配，池反而给每条消息加一次 Get/Put 与生命周期约束）；把 `unmarshalReaderPool` 的记录切片与 reader 一起放回（reader 的 `Reset(nil)` 已断开引用）；改默认窗口或增加自动窗口/透明合批（改动默认预算与消息边界语义，见事实 6）。

**后果与复查条件**：无 API、线协议、选项默认值变化；`BenchmarkUnary`/`BenchmarkBidiPingPong` 预算下调，分配数增加会被 `TestBenchmarkBudgets` 拦住。若将来 `Send` 改成异步队列、或换用不保证 `PublishMsg` 同步拷贝的客户端，必须先撤销本条；若 `Codec` 契约改为允许保留 `src`，reader 复用同样必须先撤销。部署调优文档见 `docs/production-deployment.md` §5.1；上游 nats.go header 解析优化（`readMIMEHeader`/`DecodeHeadersMsg` 占 profile 大头）不在本仓库范围，需单独向上游提交。

---

## ADR-095 服务端流无条件清理与日志 Handler panic 边界隔离

**背景**：对“服务端 Streaming Logger Panic 清理缺口”的复核确认：`serverStream.run()` 原先只有 `defer s.service.finish(s)`，清理只在正常路径由 `finalize` 的 `finishOnce.Do` 末尾调用 `cleanup()`。若自定义 `slog.Handler` 在 `callServer()` 的 panic 恢复路径（`logPanic`）再次 panic，该 panic 会逃出 `callServer`/`run`，跳过 `finalize()` 与 `cleanup()` 且无人 recover，直接终止进程；即使只绕过 `cleanup`，也会残留 `poolRoutes` 路由、keepalive 条目与调用 ctx。其他日志调用点（协议错误、控制帧发布失败、元数据丢弃、指标回调 panic、构造期告警、拒绝路径等）同样运行在 NATS 回调或流 goroutine 上，handler panic 会以相同方式逃逸。一元 `run()` 已有 `defer c.cleanup()`，但其 `callServer()` 的 `logPanic` 仍有同一进程级逃逸。

**决策**：

1. **`serverStream.run()` 无条件清理**：在 `defer s.service.finish(s)` 之后增加 `defer s.cleanup()`（LIFO 下 cleanup 先于 finish，`cleanupOnce` 幂等；正常路径仍由 `finalize` 调用 cleanup）。任何异常退出都会先删除池路由、注销 keepalive、取消调用 ctx，再由 `finish` 移除活跃流与释放并发名额。
2. **日志边界集中 recover**：`log.go` 增加 `options.logWarn` / `options.logError`，在调用 `logger.Warn` / `logger.Error` 时用 `defer recover()` 隔离 `slog.Handler` panic，丢弃该条记录（不能用已经 panic 的 logger 再报告失败）。库内所有 logger 调用统一改走这两个 helper：`log.go` 的 8 个日志 helper、`connectnats.go` 的 4 处构造期 WARN、`server_dispatch.go` 的 `reject` 与 `unary_server.go` 的 `rejectUnary` 丢弃 WARN，不再直接调用 `logger.Warn/Error`。
3. **对外语义不变**：handler panic 仍使调用以固定 `Internal` / `"panic in server"` 结束（一元为同一错误状态），panic 值与 stack 不上线；正常日志照常输出。指标回调 panic 的既有隔离与测试不变。不改线协议、Go API、选项默认值或指标。

**已否决**：

- **只在 `run()` 套顶层 `recover` 吞掉所有 panic**：会掩盖库自身 bug 并让半注册状态继续运行；需要保证的是清理与日志边界，不是把任意 panic 变成正常返回。
- **异步日志队列/独立 goroutine 或自定义 slog 包装器**：引入额外 goroutine、缓冲与关停语义，超过日志边界隔离的问题面。
- **依赖调用方保证 `slog.Handler` 不 panic**：库在 NATS 回调与流 goroutine 中调用用户 handler，必须在库边界隔离。

**证据**：新增 `server_panic_test.go`：`TestServerHandlerPanicCleansUpAllStreamTypes` 覆盖 Unary/Client/Server/Bidi 四类 handler panic，断言调用方得到 `Internal`/`panic in server`，且 `streams`/`unaryLive`/`cancelRoutes`/`poolRoutes`/keepalive/并发名额/`SubscriptionCount` 均释放；`TestLoggerHandlerPanicDoesNotSkipServerCleanup` 用每次 `Handle` 都 panic 的 `slog.Handler` 覆盖四类流；`TestLogHelpersContainHandlerPanic` 覆盖 Warn/Error 两级。验证见 `docs/code-review-tracker.md` §25。

**后果与复查条件**：正常路径不增加日志或分配；不改变线协议、Go API、选项默认值与指标。若将来引入异步日志或更换日志抽象，仍须满足两条：每条流退出前无条件幂等清理；任何用户实现的日志 sink panic 不得逃逸到 NATS 回调或流 goroutine。

---

## ADR-096 `opening` 阶段本地取消时阻塞 `Receive` 保留宽限期路由

> **状态（2026-12-26）**：决策 3 中「`abort`/`abortPanic` 仍立即清理」对连接/池丢失、keepalive、协议违规与 codec panic 继续有效；显式 `Transport.Close`/`Shutdown` 对 opening 调用的行为已由 ADR-098 修订（改走 `closeByTransport` 保留 §10.5 宽限期，并在所有流释放后停止池订阅）。

**背景**：F-001（GitHub issue #11）在 `chaoslab` 的 `client-cancel` 实跑与最小复现中确认：调用在 `opening` 阶段（`open` 已发、`ready` 未到）被 `context` 取消或 `Close()` 终止时，若调用方正阻塞在 `Receive`，`receiveOne` 的终态分支会无条件调用 `s.cleanup()`，立即 `stopReader()` 并 `detach()` 响应池路由。这绕过了 `protocol.md` §10.5 要求的宽限期（`min(keepaliveInterval, 5s)`，默认 5s）：已在途的 `ready` 到达 `Transport.dispatch` 时因路由已删而被静默丢弃，`handleReady` 不执行，`StreamReady` 不上报，`cancel` 不会发布到 `ready.reqInbox`；服务端流一直存活到 keepalive 超时（默认 90s），handler 与并发名额被占用，压力下可击穿 `maxConcurrent` 导致后续健康调用 `ResourceExhausted`。`onContextDone` 与 `Close` 本身都已调用 `stopInOpening`，缺陷只在 `Receive` 观察终态后的提前清理。

**决策**：

1. **`receiveOne` 的终态分支不再提前 `cleanup`**：持锁快照 `opened`/`ready`/`peerEnded` 后，若 `opened && !ready && !peerEnded`，解锁后调用 `stopInOpening()`（`openingStopOnce` 幂等），再照旧返回 `terminalErr` 或 `io.EOF`。`stopInOpening` 立即释放并发槽，并由后台 goroutine 保留池路由直到 `settled` 关闭（收到 `ready` 或 `end`）或宽限期到期，随后 `publishCancel()` + `cleanup()`。`Receive` 自身立即返回本地终止错误，不等待宽限期。
2. **保留其他分支语义**：`peerEnded`（服务端在 `ready` 前发了 `end`）没有可等待的 `ready`，仍可直接 `cleanup`；`ready` 之后的本地终止继续由原路径发布 `cancel` 并清理；`handleEnd`、`readLoop` 的 defer `cleanup` 不变。`handleReady` 在 `terminal` 已置位时照旧接受 `ready`、上报 `StreamReady`、调用 `settle()`、向 `reqInbox` 发布 `cancel` 并清理。
3. **`abort` / `abortPanic` 仍立即清理，并明确不进入 §10.5 宽限期**：`abort` 用于 `Transport.Close`/`Shutdown`、连接或池关闭、池/队列丢帧或溢出、keepalive 到期与协议违规，`abortPanic` 用于用户 codec/compressor panic；这些不是调用方取消，宽限会拖住 `Transport.Close`/`Shutdown` 的排空并保留已失败调用的路由。`abort` 在 `terminateLocked` 返回 false 时继续直接 `cleanup()`，使已处于 opening 宽限期的流在 `Transport.Close` 时立即结束宽限；相关注释写明该取舍。
4. **不改线协议、Go API、选项默认值、宽限期公式、并发槽释放时机或指标口径**；不新增状态字段，因此 `docs/state-invariants.md` 的 CI-1…CI-11 不需要新增等式。该决策细化 ADR-047 的终止尾部策略与 `Receive` 观察终态的交互，不取代任何既有 ADR。

**证据**：新增 `opening_grace_test.go`：
- `TestOpeningCancelWithBlockedReceiveKeepsGracePeriod`：通过 `internal/natstest.Proxy` 延迟在途 `ready`；阻塞 `Receive` 后分别以 `context` 取消和 `Close()` 终止，断言 `Receive` 立即返回 `Canceled`、延迟 `ready` 仍使客户端 `StreamReady=1`、`cancel` 使服务端 `StreamEnded=1` 且 code 为 `Canceled`、客户端 `StreamEnded=1`、池路由与双方 live 归零（默认 keepalive 宽限期 5s 下约 2s 内完成）。
- `TestOpeningCloseWithBlockedReceiveKeepsRouteUntilGraceExpires`：单个并发槽 + `WithKeepalive(time.Second, 2*time.Second)`，`Close()` 后 `Receive` 读终态；断言宽限期内 `routeCount=1` 且 `StreamEnded` 尚未触发、第二个调用可立即取得名额，宽限期到期后路由/live 归零且两条流各触发一次 `StreamEnded`。
- `TestOpeningAbortReleasesRouteImmediately`：`Transport.Close` 在 opening 中以及已进入 opening 宽限期后都在 2s 内返回（默认 5s 宽限期不会阻塞关闭），池路由、streams 与订阅归零。
- 回归前先运行上述用例确认失败（集成用例等待延迟 `ready` 取消服务端超时；单测 `routeCount=0, want 1`），修复后通过；`-race` 下三组用例通过。`chaoslab/repro/openingcancel`（`CHAOSLAB_REPRO=1`）的 `receive-blocked` 与 `close-control` 均通过，`-race` 同样通过。既有 `TestOpeningCancelReleasesSlot`、`TestClientStreamCancelDuringOpening`、`TestClientInvariantsAcrossTerminationPaths`、`TestClientInvariantsUnderConcurrentTermination`、`TestCommittedButCanceled` 继续通过。本地 Go 1.27.5 下 `task check`（`fmt-check`、`docs`、`budgets`、`vet`、`lint`、`test`）、`task race`、`task tools`、`task examples` 通过；`budgets` 在 windows/amd64 按设计自跳过（linux/amd64 由 CI 把关），`task vuln` 未运行（本地 `govulncheck` 与 Go 版本不匹配，由 CI `vuln` job 把关）。
- `chaoslab` 修复后实跑：`heavy --seed 1 --duration 16s --workers 24 --services 5 --faults client-cancel` strict/lenient 均 PASS（84,673 调用，此前 `dev-linger-cancelonly` strict 40,894 / lenient 5,317 违规）；`heavy --seed 1 --duration 25s --workers 24 --services 5 --faults nats-kill,client-restart,client-cancel,client-shutdown` strict/lenient 均 PASS（51,953 调用，此前 `dev-linger-heavy1` lenient 21 项 `streams-not-drained`）；`smoke --seed 1`、`smoke --seed 2` 与 `light --seed 1` 默认故障 strict/lenient 均 PASS（23,261 / 37,145 / 97,618 调用；`light` 仅记录 Windows `nats-stop` 回退 Kill 的预期 warning）。

**已否决**：

- **在 `receiveOne` 里等待 `settled`/宽限期后再 `cleanup`**：会把调用方的 `Receive` 阻塞到宽限结束，违反 `protocol.md` §10.5 第 3 条「立即返回本地 `context.Canceled`」的要求。
- **让 `cleanup()` 在 opening 宽限期内统一延迟 `detach`/`stopReader`**：会同时拖住 `Transport.Close`/`Shutdown`、协议违规与池/队列失败路径，破坏立即中止与排空语义，并让失败流的路由滞留；把取舍藏在单一清理函数里也更难审计。
- **让 `abort`/`abortPanic` 也走 `stopInOpening`**：`Transport.Close` 将等待最长 5s 宽限期，`Shutdown(ctx)` 容易因此超时；panic 或协议故障的调用也没有等待迟到 `ready` 的理由。
- **只改 `Close` 路径或只修 `context` 路径**：两条路径都会经 `receiveOne` 的终态分支唤醒，必须同时覆盖并保留 `peerEnded` 与 `ready` 之后的分支。

**后果与复查条件**：阻塞在 `Receive` 的 opening 取消现在与 `Close` 路径一致，迟到 `ready` 会被正常取消，服务端 handler 不必等到 keepalive 超时；并发槽仍在宽限期开始前释放，`StreamEnded` 仍由 `cleanupOnce` 保证一次。若未来新增本地终止入口，必须区分「调用方取消（宽限期保留路由）」与「中止/失败（立即清理）」；改动宽限期公式或取消路由保留语义时需同步 `docs/protocol.md` §10.5、`docs/design.md`、`docs/stream-lifecycle.md` 与本条。

---

## ADR-097 终态后迟到帧不得改写 `CallInfo` 响应元数据

**背景**：`chaoslab` 的 `go run -race` 压测（`heavy --seed 3 --duration 16s --workers 16 --services 5 --faults client-cancel`）在 oracle strict/lenient 均 PASS 时报告 4 处 data race：调用返回后读取 `CallInfo.ResponseHeader().Get("Connect-Req-..."/echo)` 与 `clientStream.readLoop` 的 `handleHeaders` → `mergeResponseMetadataLocked` → `decodeMetadata` → `Header.Add` 写同一 `connect.Header` map 竞争。`protocol.md` §12.4 已规定本地终止后的迟到帧不可见；但 `handleHeaders()` 未检查 `s.terminal`，而 `cleanup()` 的 `stopReader()` 只关闭 `finished`/`settled`、不等待 reader 退出，已入队的迟到 `headers` 帧仍可能写入调用方可见的 map。另 `handleReady()` 在 opening 宽限期收到迟到 `ready`（`s.terminal` 已为 true）时，会在检查 `canceled` 之前写 `ResponseHeader`、`Codec`、`ResponseEncoding` 与 `ClientInfo.RequestSubject`。ADR-096 保留宽限期路由使该窗口更容易到达，但缺陷本身在终态帧处理路径。

**决策**：

1. **`handleReady()` 在锁内先记录 `canceled := s.terminal`**：已取消的调用仍完成 `ready` 状态、延迟统计、`StreamReady` 回调、`settle()`、发布 `cancel` 与 `cleanup()`，但不写任何调用方可见的 `CallInfo` 字段（含 `ready.responseHeader`），也不累加该调用的元数据预算。
2. **`handleHeaders()` 在持锁后先检查 `s.terminal`**：本地终态后到达的 `headers` 帧直接丢弃并返回 `false`（由 `readLoop` 清理），不再 `abort` 或写入 `CallInfo`；`handleMsg()`/`handleEnd()` 既有的终态检查与锁内写入顺序保持不变。
3. **终态写入的时序原则**：`ResponseHeader`/`ResponseTrailer` 等调用方可能无锁读取的字段，只能在 `s.mu` 内写入且写入后通过同一把锁发布终态/唤醒 `Receive`；`cleanup()` 不等待 reader 退出，因此 reader 绝不能依赖 `stopReader()` 之后再抢锁检查来保证不可见。不改线协议、Go API、选项默认值或指标；不新增状态字段，CI 不变量不变。

**证据**：新增 `terminal_metadata_test.go` 的 `TestClientLateMetadataAfterTerminalIsInvisible`：
- `late ready`：`Close()` 后向 opening 宽限期路由发布带 `Connect-Res-Late` 的 `ready`，断言 `ready` 被处理（用于取消）但 `ResponseHeader().Get("Late")` 为空。
- `headers after terminal`：`ready` 后 `Close()`，直接让 `handleHeaders` 处理一个带 `Connect-Res-Late` 的合法 `headers` 帧，断言返回 `false` 且元数据未写入。
- 修复前两个子用例均失败（`late ready metadata reached CallInfo` / `handleHeaders accepted a frame after terminal`），修复后通过；`chaoslab` 同命令 `go run -race` 在修复后 oracle strict/lenient PASS 且无 data race。完整本地门禁在提交前按 `AGENTS.md` 复核。

**已否决**：

- **只在 chaoslab 侧避免读取 `ResponseHeader`**：调用方/interceptor 在 `Receive` 或 `Close` 返回后读取 `CallInfo` 是合法契约；库必须保证迟到帧不可见。
- **让 `cleanup()` 同步等待 `readLoop` 退出**：会引入等待/退出协议与潜在自等待（reader 可能正调用 `cleanup`），且在打开宽限期仍需保留 reader 处理 `ready`；应先在帧处理边界拒绝终态写入。
- **在 `mergeResponseMetadataLocked` 里统一检查 `terminal`**：`handleReady` 的 `Codec`/`ClientInfo` 写入与预算计算发生在该 helper 之外，且 `handleEnd` 对 peer end 的 trailer 写入必须在锁内完成；按入口显式检查更清晰。
- **丢弃 `ready` 不做握手/不发布 `cancel`**：会退化为 F-001；迟到 `ready` 仍必须完成取消流程，只是不能改 `CallInfo`。

**后果与复查条件**：取消后调用方读取 `CallInfo` 不再与 reader 竞争；迟到 `headers` 仍被丢弃且实际调用早于 F-001 修复时可能触发的终态后协议错误日志也不再出现。若未来在 `CallInfo` 上增加调用方可读字段，所有写入点都必须位于终态发布之前并遵守同一锁时序。

---

## ADR-098 `opening` 阶段的 `Transport.Close`/`Shutdown` 保留宽限期并在排空后释放池订阅

**背景**：ADR-096 修复后，扩展混沌回归仍间歇发现 `streams-not-drained`（issue #13）。`chaoslab` 全 11 故障 heavy 一次运行出现 `server:primary#g2 /svc02/Collect live=1`；`go run -race` 的 `client-cancel,client-restart,client-shutdown` 组合出现 `/svc05/Collect` 与 `/svc04/Collect` 各 1 条服务端流滞留（服务端 `started = ended + 1`，维持到默认 90s keepalive 超时）。原因是 `Transport.beginClose` 对 opening 流调用 `stream.abort(err)`，按 ADR-096 的 `abort` 立即清理语义立刻 `detach` 路由；随后 `beginClose` 又立即 `stopPool()` 退订响应池。此时客户端尚未收到 `ready`、没有 `reqInbox` 可发布 `cancel`，在途 `ready` 即使到达也因路由/池已释放而丢弃，服务端只能等待 keepalive 回收。显式 `Transport.Close`/`Shutdown` 与连接丢失不同：前者仍持有可用的 NATS 连接与池订阅，只要把池保留到流排空，就能在 §10.5 宽限期内完成取消。

**决策**：

1. **新增内部 `clientCallCloser` 能力**：`clientStream` 实现 `closeByTransport(error)`，与 `abort(error)` 共用 `stopStream(err, openingGrace bool)`。`openingGrace=true` 时，新终止或已终端的 `opened && !ready && !peerEnded` 流都交给 `stopInOpening()`：立即释放并发槽，由后台 goroutine 保留响应池路由直至 `settled`（收到 `ready`/`end`）或 `min(keepaliveInterval, 5s)` 到期。已 ready 的流仍立即 `publishCancel()` + `cleanup()`；未 opened 的流立即清理。`unaryCall` 与连接/池失败继续走 `abort()` 的立即清理语义。
2. **延迟释放池订阅**：`Transport.beginClose` 对实现 `clientCallCloser` 的流调用 `closeByTransport`，不再在循环后立即 `stopPool()`；新增 `stopPoolAfterDrain()`（`poolStopWatchOnce`）在 `drained` 关闭后释放池订阅，已排空时内联执行。`drained` 仍要求 `closed && pending == 0 && len(streams) == 0`。`Close` 调用 `beginClose` 后等待 `drained` 与 `poolDone` 再 flush；`Shutdown` 在 `beginClose` 后先 flush 一次，成功排空后再 flush 一次，使宽限期里由 `handleReady` 发布的 `cancel` 在返回前可见。`Shutdown(ctx)` 的 ctx 先到期时仍返回 `ctx.Err`，宽限期在后台完成并释放池订阅。
3. **边界与不变性**：连接/池丢失（`poolGone` 触发的 `abortAll`）、池丢帧（`abortStreams`）、keepalive 到期、协议违规、codec/compressor panic 与 `abortPanic` 继续立即清理——这些路径没有可用响应池可等迟到 `ready`，服务端由 keepalive 超时兜底，属于已声明的连接丢失边界。显式 `Transport.Close`/`Shutdown` 对无 `ready` 的 opening 流最多等待一个宽限期（默认 5s，`Shutdown` 受自身 ctx 约束）；有 `ready` 时通常在一个 RTT 内完成取消并返回。不改线协议、Go API、选项默认值、宽限期公式或指标；不新增状态字段，CI 不变量不变。

**证据**：新增 `transport_opening_grace_test.go`：
- `TestTransportStopDuringOpeningKeepsGraceAndCancelsServer`：代理延迟 300ms 的在途 `ready`；分别以 `Close()` 与 2s 超时的 `Shutdown(ctx)` 终止 opening 调用，断言 stop 返回 nil、`Receive` 返回 `Canceled`、客户端 `StreamReady=1`、服务端 `StreamEnded=1` 且 code 为 `Canceled`、路由/live/池订阅归零；修复前两个子用例均超时失败。
- `TestTransportCloseWaitsForOpeningGraceWithoutReady`：`WithKeepalive(1s, 2s)` 与永不回 `ready` 的裸订阅；断言 `Transport.Close` 期间路由与池订阅仍保留、未提前返回，宽限期到期后释放路由/live/池并触发一次 `StreamEnded`；修复前 `routeCount during opening grace = 0, want 1`。
- `opening_grace_test.go` 的 `TestOpeningAbortReleasesRouteImmediately` 改为直接验证内部 `abort()` 仍立即释放路由并保留池（连接/池失败路径）。
- `chaoslab` 重跑 `go run -race` `heavy --seed 3 --duration 16s --workers 16 --services 5 --faults client-cancel,client-restart,client-shutdown`：oracle strict/lenient 均 PASS 且无 data race（修复前 lenient 2 项 `streams-not-drained` 并伴随 ADR-097 的 4 处 data race）；`client-cancel` alone 的 `go run -race` 也无 race 并 PASS。普通 `heavy --seed 1 --duration 35s --workers 24 --services 5` 与 `heavy --seed 2 --duration 25s --workers 24 --services 5` 全 11 故障重跑均 strict/lenient PASS（此前 seed 1 首次运行 lenient 1 项 `/svc02/Collect`）。`go run -race` 全 11 故障仍可能出现个别 `streams-not-drained`（来自 `nats-kill`/`nats-stop`/`max-payload` 等连接丢失窗口，而非显式 `Transport.Close`/`Shutdown`），符合决策 3 的边界。
- 本地 Go 1.27.5 下 `task check`（`fmt-check`、`docs`、`budgets`、`vet`、`lint`、`test`）、`task race`、`task tools`、`task examples` 通过；`budgets` 在 windows/amd64 按设计自跳过，`task vuln` 未运行（本地 govulncheck 与 Go 版本不匹配，由 CI 把关）。

**已否决**：

- **仅把 `abort()` 改成 `stopInOpening()`**：`beginClose` 仍会立刻 `stopPool()`，`ready` 到达时已无订阅可收；无 `ready` 时还会让 `Close`/`Shutdown` 白等宽限期。必须同时把池订阅保留到流排空。
- **`Transport.Close` 仍然立即清理 opening 流**：保留 ADR-096 的旧取舍会把服务端 handler 与并发槽滞留到 keepalive 超时，正是 issue #13 的 `streams-not-drained`。
- **让连接丢失路径也保留宽限期**：`poolGone` 后没有响应池可接收迟到 `ready`，等待只会延迟本地资源释放；服务端只能靠 keepalive 超时，这是协议 v1 的既有边界。
- **给 `Transport.Close` 增加新的 ctx/超时 API**：改变 1.x 公开 API；`Close` 无界等待、`Shutdown(ctx)` 有界等待的既有契约保持不变。

**后果与复查条件**：显式关闭 Transport 或 `Shutdown` 时，opening 调用不会再遗留服务端流到 keepalive 超时；代价是 `Transport.Close` 对“已发 open 但永远等不到 ready”的调用最多等待一个宽限期（默认 5s），`Shutdown(ctx)` 可能以 `ctx.Err` 提前返回而宽限期仍在后台完成。若未来改变 §10.5 宽限期公式或池订阅释放顺序，需同步 `docs/design.md`、`docs/stream-lifecycle.md`、`transport.go` 注释与本条；若需要消除连接丢失后的 keepalive 等待，只能通过协议 v2 的连接级终止/重连语义解决。

---

## ADR-099 一元取消广播在请求注册前短暂保留

> **状态**：满表清理扫描频率由 ADR-106 收紧（`pendingCancelPruneInterval` 内每实例至多扫描一次）；其余决策不变。

**背景**：`chaoslab` 的一元取消压力探针发现，客户端在 `Send` 返回后立即取消（例如 `ctx` 取消，或 `Transport.Close`/`Shutdown` 发布 best-effort 取消）时，请求与 `<prefix>.<service>._cancel.<streamID>` 广播几乎同时上线。服务端方法 subject 使用队列组订阅，`_cancel.>` 使用每服务一条普通订阅；nats.go 为不同订阅分配独立的分发 goroutine，两条消息在服务端连接上虽然按发布顺序到达，进入两个订阅后被并发处理。`dispatchCancel` 若先于 `dispatchUnary` 的 `registerUnary` 执行，会在 `cancelRoutes` 找不到路由并按“未知 streamID 静默丢弃”；随后请求才注册并启动 handler。调用方已经返回 `Canceled`，服务端 handler 却从未收到取消，在默认配置（一元无 keepalive、无 `WithMaxCallDuration`）下若 handler 等待 ctx，会永久占用并发名额与 `cancelRoutes`/`unaryLive`，直到 `Service.Shutdown`；有 deadline 时则一直占用到 deadline。既有 `cancel_negative_test.go` 只覆盖已完成调用的重放与未知 streamID，没有覆盖“取消先于注册到达”的分发竞态。

**决策**：

1. **按 `(service, streamID)` 短暂保留未命中的取消**：`Service` 新增 `pendingCancels map[pendingCancelKey]time.Time`（`mu` 保护，`pendingCancelKey{service, streamID}`）。`dispatchCancel` 在 `cancelRoutes` 未找到路由时调用 `rememberPendingCancelLocked`，记录 `now + pendingCancelTTL`；路由存在但 `call.serviceName` 不匹配时仍直接忽略，跨服务取消不会落到其他服务。
2. **注册时消费**：`registerUnary` 在已持有 `s.mu` 的同一临界区内检查并删除同键条目，返回 `pendingCancel`；`dispatchUnary` 在 `StreamStarted`/启动 handler 前调用 `call.cancelFromPeer()`，使 handler 启动时 ctx 已取消、`peerCanceled` 与 `StreamEnded` 记 `Canceled`，随后正常走 `go call.run()` 与清理路径。已存在的“注册后收到取消”`cancelRoutes` 路径保持不变，两条路径的重复触发由 `cancelFromPeer` 与终态幂等性吸收。
3. **有界与失效**：`pendingCancelTTL = 5s`、`pendingCancelLimit = 1024`；达到上限时先清理过期条目，仍然满则丢弃新条目，保证内存上界且热路径（路由命中）不分配。条目按服务作用域校验，`Service.Shutdown`（首次调用）与 `closePool` 清空表；已完成调用的重放使用新的随机 streamID，不会命中后续调用；同一 `(service, streamID)` 在 TTL 内被重放且随后被新请求复用时仍会取消该请求，这是取消不绑定调用者身份这一既有 ACL 边界的延续（`docs/protocol.md` §13.3）。
4. **兼容性**：不改线协议格式、Go API、选项默认值或指标字段；`dispatchCancel` 的已知路由路径保持 O(1) 无分配；仅未知取消路径新增有界状态。`docs/protocol.md` §13.3、`docs/design.md` §5.7/§6.2 与 `docs/stream-lifecycle.md` 同步更新语义与缓存边界。

**证据**：新增 `unary_cancel_pending_test.go`：
- `TestImmediateUnaryCancelDoesNotLeakHandler`：独立服务端/客户端连接，一元 handler 阻塞在 `<-ctx.Done()`；客户端 `Send` 后立即 `cancel()` 并 `Flush`，循环 200 次，每次等待服务端 `StreamStarted` 后断言 `cancelRouteCount()==0` 且 handler 观察到 `context.Canceled`。修复前同一探针在 3–9 次内失败（`iteration 3: 4 unary call(s) survived an immediate cancel`），修复后通过。
- `TestPendingUnaryCancelCancelsLateRegistration`：先向 NATS 发布固定 streamID 的取消并确认进入 `pendingCancels`，再发送对应一元请求；断言 handler 收到 `context.Canceled`、调用无响应、表条目被消费且路由归零。
- `TestPendingCancelTableIsBoundedAndExpires`：验证表不超过 `pendingCancelLimit`、过期条目被清理、命中时消费并删除；`TestServerUnaryPoolClosedRejectsRegistration` 适配 `registerUnary` 的新返回值。
- 回归：`go test -count=1 ./...` 通过（见 CHANGELOG/PR 验证记录）；本地 Go 1.27.5 下按 `AGENTS.md` 运行格式、文档一致性、vet、lint、test 与 race 门禁。

**已否决**：

- **只让客户端延迟重发取消或 flush**：NATS 连接内发布顺序已保持，竞态来自服务端不同订阅 goroutine 的处理顺序；延迟无法给出确定性上界，且 `Transport.Close` 也不能等待。
- **让服务端方法分发与取消分发共享同一把全局串行锁/单订阅**：会改变队列组订阅语义与吞吐，并需要把 `_cancel.>` 改成队列组之外的合并订阅；对现有架构代价过高。
- **把未知 streamID 的取消做成永久 tombstone**：会无界增长内存并在 streamID 被复用（恶意或测试）时改变重放语义；有界 TTL 足够覆盖请求与取消的短窗口，过期条目丢弃。
- **忽略该竞态并要求一元调用必须带 deadline / `WithMaxCallDuration`**：这只能是残余兜底；正常取消不应依赖服务端等到 deadline 才释放 handler，尤其默认配置没有服务端时长上界。

**后果与复查条件**：请求与取消几乎同时上线时，handler 会在启动前收到取消，并发槽与注册表及时释放；未注册取消的短暂保留最多占 1024 条、每条 5s。若未来把 `pendingCancelTTL` 缩短到低于订阅调度延迟，或引入未知取消更严格的限流语义，需重新评估 `protocol.md` §13.3 与跨副本取消边界；若 streamID 改为可预测/可复用标识，必须同时调整 pending cancel 的作用域或引入调用者绑定。

---

## ADR-100 已结束的调用 context 不得发布帧式 `open`

**背景**：`chaoslab` 的 #18 选项/生命周期探针发现，帧式客户端流在 context 已取消或已过期后仍可能把 `open` 发到 NATS 并启动服务端 handler。`clientStream.sendLocked` 在 `!opened` 分支只检查 `s.terminal`，而 `watchContext` 是异步 goroutine：`CallClientStream`/`CallServerStream` 返回后立即调用 `Send` 时，`Send` 可能先于 watcher 取得 `s.mu`，于是已结束的 context 仍发布 `open`、触发远端 handler 的业务副作用，调用方却随后得到 `Canceled`/`DeadlineExceeded`。`SendHeaders`/`CloseSend`/`Receive` 的首次 `open` 也共用 `publishOpenLocked`，存在同一窗口；一元路径在 `Send` 前检查 `ctx.Err()`，不受影响。

**决策**：

1. **在 `publishOpenLocked` 入口检查 `s.ctx.Err()`**：该函数在持有 `s.mu` 时调用，是 `Send`/`SendHeaders`/`CloseSend`/`Receive` 发布首个 `open` 的唯一出口。若 context 已结束，直接返回 `contextError(err)`，不构造/发布 `open`，不推进 `opened` 或发送序号；由既有的 `watchContext`/调用方 `Close` 完成本地清理。若取消发生在检查之后、发布之前，仍按在途请求处理并由 `ready` 后发布的 `cancel` 终止。
2. **保持一元与回调边界不变**：一元 `unaryCall.Send` 已在 `sendBlockerLocked` 检查 `ctx.Err()`，不改；不修改线协议、Go API、选项默认值、指标字段或 `Send`/`Receive` 的锁外回调规则。`docs/design.md` §5.4 补充上述语义。
3. **测试**：新增 `TestPrecanceledContextDoesNotPublishFrameOpen`，在持有 `clientStream.mu` 时取消/让 deadline 过期并直接调用 `sendLocked`，使 `watchContext` 无法抢先置终态；断言返回 `Canceled`/`DeadlineExceeded`、`opened` 仍为 false、服务端 handler 未启动且路由已释放。修复前该测试因 `sendLocked` 返回 nil 并发布 `open` 而失败；公开探针在 20 次中约 7 次复现 handler 被启动。

**已否决**：

- **只在公开 `Send` 入口检查一次 `ctx.Err()`**：`SendHeaders`/`CloseSend`/`Receive` 也会触发 `open`，且检查与 `publishOpenLocked` 之间的调度窗口仍会漏掉；放在唯一发布出口可覆盖所有入口并在持锁状态下判定。
- **让 `watchContext` 同步先于首次 `Send` 执行**：`NewClientStream` 返回时无法保证任意调度下 watcher 先运行；同步等待会引入额外握手/锁顺序并改变构造延迟。
- **在 `publishOpenLocked` 内直接调用 `onContextDone`/`cleanup`**：调用方已持有 `s.mu`，重入会把局部清理与终止发布复杂化；返回 context 错误后既有的 watcher/Close 路径会完成同样的终止与清理。

**后果与复查条件**：已取消或已过期的帧式调用不会再让远端 handler 启动，也不消耗服务端并发槽；代价是每次首次 `open` 增加一次 `ctx.Err()` 检查。若未来新增绕过 `publishOpenLocked` 的首帧出口，或把 context watcher 改为同步语义，需重新评估本条并同步 `docs/design.md` §5.4 与 `precancel_test.go`。

---

## ADR-101 自定义 codec 名称必须是 token，压缩器不得占用保留名 `identity`

**背景**：`chaoslab` 的 #18 选项矩阵探针发现两类构造期校验缺口。① `validateEncoding` 校验了压缩器名称必须是 HTTP token，却没有校验 `WithCodecs` 的 codec 名称：`connect.Codec.Name()` 返回空串、空格、逗号或 CR/LF 都被接受。协议 §5.4 规定 `Connect-Codec` 是 token；`nats.go` 发送 header 时会把 CR/LF 清洗为空格，于是注册名 `bad\r\nname` 上线变成 `bad  name`，服务端按未知 codec 返回 `Unimplemented`，每次调用必失败。② `WithCompressors` 允许压缩器占用保留名 `identity`。`identity` 的语义是「不压缩且没有压缩器」，但默认 `WithSendCompression("identity")` 会按名称查到该自定义压缩器并对帧载荷压缩、仍写 `Connect-Content-Encoding: identity`；帧式路径因此按协议以 `Internal`（`frame open sets Connect-Compressed but the content coding is identity`）拒绝，而一元路径缺少同等的 identity+compressed 交叉校验，反而静默走自定义压缩器，造成路径不一致。

**决策**：

1. **codec 名称按 token 校验**：`options.validateEncoding` 对每个 `WithCodecs` 条目调用 `validListElement(codec.Name())`，不合法时返回 `connectnats: codec %d name %q is not a token`；空串、空格、逗号与 CR/LF 均在 `newOptions` 构造期拒绝（`Mount` 与 `NewTransport` 同源）。
2. **压缩器名称除 token 外拒绝保留名 `identity`**：合法 token 名为 `identity` 时返回 `connectnats: compressor %d name %q is reserved for no compression`。其余 token 压缩器名称语义不变；`WithCompressors()` 仍表示禁用压缩，`WithSendCompression` 与协商逻辑不变。
3. **文档与兼容性**：`WithCodecs`/`WithCompressors` 的 Godoc 写明名称约束；不改线协议、Go API 签名、选项默认值或指标。此前这些非法名称能通过构造，但会在首次调用以 `Unimplemented`/`Internal` 失败或违反对称编码语义；收紧后属于构造期 fail-fast，与 1.0.3 的非法 compressor 名称校验保持同一口径。

**证据**：新增 `encoding_validation_test.go` 的 `TestEncodingOptionNamesAreValidated`，表驱动覆盖 codec 名含空格/逗号/CRLF/空串以及压缩器名 `identity`，分别断言 `newOptions`、`Mount`、`NewTransport` 均拒绝且错误包含预期片段。修复前五个子用例在 `newOptions` 均返回 nil 而失败；修复后通过。独立探针还确认修复前 `WithCompressors(identity-name)` 的帧式调用收到 `Internal`、一元调用却成功，`WithCodecs("bad\r\nname")` 首次调用收到 `Unimplemented`；修复后均在构造期被拒绝。

**已否决**：

- **只校验 `WithSendCodec` 引用的名称**：问题在注册列表本身；任意 codec/compressor 名称都会进入 `Connect-Codec`/`Connect-Accept-Encoding`，必须逐项校验。
- **在 `WithCompressors` 中静默丢弃名为 `identity` 的压缩器或改名**：会改变调用方设置的压缩器列表与名称解析，隐式行为比构造期错误更难诊断。
- **只给一元路径补上 identity+compressed 校验**：仍会保留自定义 `identity` 压缩器能通过构造、帧式路径必失败的不可用配置；正确修复点是拒绝保留名。

**后果与复查条件**：非法 codec/压缩器名称的失败点从首次调用提前到 `Mount`/`NewTransport` 构造期；合法 token 名称（如 `json-v1`）与默认 gzip/proto/json 不受影响。若未来协议允许非 token 的 codec 名称或引入新的保留编码名，需同步 `header.go` 的 token 规则、`docs/protocol.md` §5.4 与本条。

---

## ADR-102 一元服务在 `WithMaxCallDuration` 到期后拒绝迟到响应并主动发布 `deadline_exceeded`

**背景**：`chaoslab` 的 #18 生命周期探针发现，一元服务端只在 `newServerUnaryCall` 把 handler ctx 设为 `min(客户端 Connect-Timeout-Ms, WithMaxCallDuration)`，没有任何 context watcher；`serverUnaryCall.Send` 也不检查 `ctx.Err()`，`finish` 在 handler 返回 `nil` 时只看是否发送过响应。结果：当服务端 `WithMaxCallDuration(50ms)` 短于客户端 deadline（或无客户端 deadline），而 handler 忽略 ctx 睡到 200ms 后再 `Send("late")`，服务端在 200ms 仍发布成功响应，调用方收到成功而不是 `DeadlineExceeded`；handler 在 ctx 到期后返回 `nil` 则被报成 `Unimplemented`（零消息）。帧式路径有 `watchContext` + `timeout()` 主动发布 `end(deadline_exceeded)` 且 `Send` 拒绝过期响应，两条路径行为不一致。

**决策**：

1. **为服务端调用上限安装 context watcher**：`newServerUnaryCall` 创建的 timeout/parent deadline 在 `run` 中通过 `context.AfterFunc` 监听（仅当 `WithMaxCallDuration > 0` 且有 deadline 时注册），到期调用 `onDeadline` → `abortWith(errorf(CodeDeadlineExceeded, "call deadline expired"))`。它复用现有 `abortWith` 对 `sending`/`sent`/`aborted`/`peerCanceled`/`finishing` 的仲裁：即使 handler 仍在运行，客户端也会在服务端上限处收到 `DeadlineExceeded` 状态；若 handler 的 `Send` 已在途并成功，已发布响应仍获胜；若发布失败，`finishSend` 发布 `deadline_exceeded`。`defer stop()` 在 `cleanup` 取消 ctx 前注销 watcher；默认 `WithMaxCallDuration(0)` 不会在 `BenchmarkUnaryDeadline` 热路径上新增分配。
2. **`Send` 在发布前拒绝已过期的 deadline**：`serverUnaryCall.Send` 在既有 `sent`/`aborted`/`peerCanceled` 检查之后检查 `errors.Is(c.ctx.Err(), context.DeadlineExceeded)`，命中则 `abortWith(unaryDeadlineError())` 并返回 `context.DeadlineExceeded`，不编码、不发布迟到成功响应。客户端声明但未被 watcher 覆盖的 deadline 也由此兜底。
3. **`finish` 在 handler 返回 nil 但 ctx 已过期时报告 `DeadlineExceeded`**：否则保留既有的 `Unimplemented("unary stream has zero messages")` 语义（仅当 ctx 未过期且 handler 未发送/未转发错误时）。`abortWith` 已抢先终止时 `finish` 保持早退。
4. **兼容性**：不改线协议、Go API 签名、选项默认值或指标字段；仅影响服务端一元调用在上限/过期 deadline 之后的行为。`docs/design.md` §8.3 同步。

**证据**：新增 `unary_deadline_send_test.go`：
- `TestUnaryMaxCallDurationRejectsLateSend`：`WithMaxCallDuration(50ms)`、handler 阻塞在 release 后调用 `Send("late")`、客户端 deadline 2s；断言调用方在 500ms 内收到 `DeadlineExceeded`（不等待 handler 返回），释放后 handler 的 `Send` 返回错误。修复前失败：`the unary call did not end when WithMaxCallDuration expired`。
- `TestUnaryMaxCallDurationSilentHandlerReturn`：handler 等 `<-ctx.Done()` 后返回 nil；断言客户端收到 `DeadlineExceeded`。修复前失败：`got unimplemented (unimplemented: unary stream has zero messages)`。
- 修复后 `go test -count=3 -race -run '^TestUnaryMaxCallDuration' -v .` 通过；完整门禁见 CHANGELOG/PR。

**已否决**：

- **只在 `Send` 检查 `ctx.Err()`、不安装 watcher**：能阻止迟到成功，但客户端仍要等到慢 handler 返回才拿到 `DeadlineExceeded`，与帧式路径在上限处主动终止不一致。
- **为所有一元调用无条件安装 `AfterFunc`**：会改变 `BenchmarkUnaryDeadline` 等热路径的分配预算；没有 `WithMaxCallDuration` 时客户端自己的 deadline 会约束调用，服务端仅在 `Send`/`finish` 检查过期即可。
- **在 `abortWith` 之外新增一元专用的终止状态机**：现有 `abortWith` 已处理发送中、已完成、对端取消、Shutdown 与 `statusPublishDone` 等待，复用它可保持单次状态发布与 `StreamEnded` 配对。

**后果与复查条件**：启用 `WithMaxCallDuration` 的一元调用在到达上限时会立即以 `DeadlineExceeded` 结束（即使 handler 仍阻塞），迟到 `Send` 不再成功，handler 忽略 ctx 时仍占 goroutine/名额直到返回（既有 handler 契约不变）。若未来为一元增加句柄级取消/强制回收语义，或改变 `StreamMetrics`/`PublishFailures` 计数口径，需重新评估 watcher 与 `abortWith` 的仲裁；若 benchmark 预算变化，需同步 `BenchmarkUnaryDeadline` 的分配上界。

---

## ADR-103 一元错误响应也解码 `Connect-Res-*` 到 `CallInfo.ResponseHeader`

**背景**：一元服务端的唯一响应消息同时承载成功响应与错误状态。`serverUnaryCall.writeTrailers` 在两条路径上都会写入 handler 的 `Connect-Res-*` 响应头与 `Connect-Trailer-*` trailer；客户端 `unaryCall.decodeResponse` 的成功分支先 `decodeMetadata` 再 `applyTrailers`，错误分支却只调用 `applyTrailers`，跳过了响应头解码。结果：一元 handler 设置 `CallInfo.ResponseHeader()` 后返回错误时，服务端已经把 `Connect-Res-*` 发到线上，调用方读到的 `ResponseHeader` 却是空的，而同一响应的 `ResponseTrailer` 正常。帧式路径在错误 `end` 前仍会发 `headers` 帧，connecthttp 的错误响应也会交付响应头，只有一元错误路径漏了这一步；`docs/protocol.md` §13.1 也声明一元响应的 `Connect-Res-*` 来自唯一响应消息。

`chaoslab` 探针最小复现（默认配置，一元 handler 设置 `X-RateLimit`、回显请求头并设置 trailer 后返回 `resource_exhausted`）修复前实际输出：

```text
call err=resource_exhausted: slow down (code=resource_exhausted) header="" echo="" trailer="done"
ResponseHeader X-RateLimit = "", want "7"
```

**决策**：

1. **错误分支解码响应元数据**：`unaryCall.decodeResponse` 在 `hasCode` 分支构造 remote 错误后、`applyTrailers` 之前，当 `c.info != nil` 时调用 `decodeMetadata(header, headerResponsePrefix, headerRequestPrefix, c.info.ResponseHeader())`。成功路径、帧式路径与一元错误路径由此对 `Connect-Res-*` 采用同一规则：合法条目写入 `CallInfo.ResponseHeader()`，值含 CR/LF/NUL 或出现错方向的 `Connect-Req-*` 时返回解码错误（与成功路径一致）。
2. **预算与兼容性**：一元响应只有一条消息，`checkHeaderBytes` 已在解码前约束整条消息的 header 总量，因此不需要额外的累计预算；不改线协议、Go API 签名、选项默认值与指标字段，trailer 处理不变。

**证据**：`connectnats-go/unary_test.go` 新增 `TestUnaryErrorResponseMetadata`（默认配置的 handler 在返回 `ResourceExhausted` 前设置 `ResponseHeader` 回显与 `ResponseTrailer`，断言错误码、两个响应头与 trailer 都到达调用方）；`chaoslab/repro/unaryerrormeta` 的 `TestUnaryErrorResponseHeaderReachesClient` 修复前输出如上、修复后 `header="7" echo="hello" trailer="done"`。

**已否决**：

- **把响应头塞进 end-stream JSON 的 metadata**：那是 trailer 语义，会改变线协议与 `ResponseHeader`/`ResponseTrailer` 的边界。
- **只在服务端错误路径去掉 `Connect-Res-*`**：会让 handler 设置的响应头在错误时静默消失，与 connecthttp 及其他传输不一致，也违背协议对唯一响应消息的描述。

**后果与复查条件**：handler 在错误响应上设置的 `ResponseHeader` 对调用方可见；依赖响应头做限流、追踪或错误上下文的拦截器在失败调用上不再丢数据。若未来一元引入多条响应或累计响应元数据预算，需同步本决策与 `docs/protocol.md` §13.1。

---

## ADR-104 服务端请求解码不得跳过零长度载荷的 codec 校验

**背景**：服务端两条请求解码路径——`serverUnaryCall.Receive` 与 `serverStream.unmarshalMessage`——此前只在 `len(data) > 0` 时调用 `codec.UnmarshalRead`。对 protobuf 零值消息，编码结果确实可以是 0 字节，跳过看似只是省一次调用；但这条规则被套用到了所有 codec。`connectproto.JSONCodec.UnmarshalRead` 明确拒绝零长度输入（`zero-length payload is not a valid JSON object`，connecthttp 的 `TestJSONCodec` 同样要求报错），自定义 codec 也可以赋予空输入自己的语义或错误。结果：异常对端发送 `Connect-Codec: json` 加零长度正文时，服务端跳过解码，handler 的 `Receive` 返回 `nil` 与零值消息，甚至返回成功响应；帧式 `msg` 空载荷同样。协议 §5.2 已说明 0 字节既可能是合法 proto 消息，也可能不是合法 JSON，所以必须由协商出的 codec 判断，传输层不能按长度代替。

`chaoslab` 探针最小复现（默认配置，原始 NATS 请求带 `Connect-Codec: json`、零长度正文）修复前实际输出：

```text
handler invoked with zero-length JSON payload; response code="" data="\"pong:\""
Connect-Error-Code = "", want "invalid_argument" (response data "\"pong:\"")
```

帧式复现（`client` 流 `msg` 帧空载荷、JSON codec）修复前 handler 的 `Receive` 返回 `<nil>`，服务端发出 `msg` 成功响应而不是 `end(invalid_argument)`。

**决策**：

1. **零长度载荷仍调用 codec**：`serverUnaryCall.Receive` 与 `serverStream.unmarshalMessage` 去掉 `len(data) > 0` 守卫，始终用（可能为空的）payload 构造 reader 并调用 `codec.UnmarshalRead`；错误仍按既有口径映射为 `InvalidArgument`。`connectproto.BinaryCodec` 对空输入解码出零值 proto 消息，`connect` 的零值请求（`unary_empty_message`）行为不变；JSON 空载荷被 codec 拒绝；自定义 codec 的 `UnmarshalRead` 不再被跳过。
2. **兼容性**：客户端一元/流式解码本来就始终调用 codec，无需改动；`ReceiveStats` 的 Size/CompressedSize 仍来自解压后的字节数（零长度时为 0）。不改线协议、Go API 签名、选项默认值或指标字段。

**证据**：`connectnats-go/empty_payload_test.go` 新增 `TestUnaryEmptyJSONRequestIsInvalidArgument` 与 `TestStreamEmptyJSONMessageIsInvalidArgument`（修复前分别失败于 `want an error response, got a message with 7 bytes` 与 `want end frame, got msg`，修复后通过）；`TestConformance/unary_empty_message` 继续验证空 proto 请求成功。`chaoslab/repro/emptyjson` 修复后输出 `handler not invoked; response code="invalid_argument"`。

**已否决**：

- **按 codec 名特判，只对 proto 跳过**：硬编码 codec 名称，且会继续跳过用户自定义 codec 对空输入的校验；codec 目录是可扩展的（ADR-101）。
- **把零长度载荷当成没有消息**：协议用 `Connect-Has-Message` 区分有无消息（§5.2），零长度是合法的 proto 消息，不能凭长度丢弃。

**后果与复查条件**：格式不合法或不被 codec 接受的空请求正文在进入 handler 前以 `InvalidArgument` 拒绝；合法空 proto 请求不受影响。若未来引入新的内置 codec，需明确其零长度语义并由本路径的 `UnmarshalRead` 校验；`docs/protocol.md` §5.2/§13.1 已补说明。

---

## ADR-105 一元错误响应正文的 end-stream 元数据与校验必须交付

**背景**：单消息一元的错误响应正文是 §7 的 end-stream JSON（`{"error":...,"metadata":...}`），`decodeEndStream` 已经返回 `(error, trailer, err)`。但 `unaryCall.decodeResponse` 的错误分支此前写成 `if decoded, _, decodeErr := decodeEndStream(raw.Data); decodeErr == nil && decoded != nil { remote = decoded }`：既丢弃了正文的 `metadata`（协议 §7.3 规定它映射到 `CallInfo.ResponseTrailer`），也忽略了 `decodeErr`（§7.3 要求非法值 MUST 判为 `InvalidArgument`，且写明「帧式与一元路径使用同一条规则」）。结果：按 §7 在错误正文里携带 trailer 的合法对端，调用方读到空 trailer；在正文 metadata 里放 CR/LF/NUL 的异常对端，调用方拿到 header 的原始错误而不是协议错误。`chaoslab` 探针最小复现修复前输出：`call err=internal: boom (code=internal) trailer=""`、`ResponseTrailer X-Body = "", want "v"`。

**决策**：

1. **解码错误正文时保留 trailer**：`decodeResponse` 的 `hasCode` 分支保存 `decodeEndStream` 返回的 trailer，并在 header trailer（`Connect-Trailer-*`）之后写入 `CallInfo.ResponseTrailer()`；正文 metadata 是 §7 的规范 trailer 来源，若同名键同时出现则以正文为准。
2. **不吞正文解码错误**：`decodeEndStream` 返回错误时直接返回该错误（非法 trailer 值 `InvalidArgument`、坏 JSON/非法 detail 等沿用 `decodeEndStream` 的 code），与帧式 `handleEnd` 在 `end` 损坏时的处理一致；不再用 header 状态掩盖协议违规。
3. **兼容性**：空正文仍走 header 状态；本库服务端错误正文目前不带 metadata（trailer 走 `Connect-Trailer-*` header），行为不变；只有提供 §7 正文 metadata 或损坏正文的对端受影响。不改线协议、Go API、选项默认值或指标。

**证据**：新增 `connectnats-go/unary_error_body_test.go`：`TestUnaryErrorBodyMetadataIsDecoded`（修复前 `ResponseTrailer X-Body = "", want "v"`）与 `TestUnaryErrorBodyBadMetadataIsInvalidArgument`（修复前得到 `internal: boom` 而非 `InvalidArgument`），修复后均通过；`chaoslab/repro/unaryerrorbody` 修复后输出 `trailer="v"`。

**已否决**：只在正文里解码 error 而继续忽略 trailer/校验错误（原状，违反 §7.3）；把正文 metadata 合并进 `ResponseHeader`（§7.3 明确是 trailer）。

**后果与复查条件**：一元错误响应的 trailer 与校验与帧式路径一致；第三方或未来服务端若把 trailer 放入 end-stream 正文，调用方能看到。若协议未来修改一元错误正文的 metadata 语义，需同步本条与 `docs/protocol.md` §13.1。

---

## ADR-106 满表 `pendingCancels` 的清理扫描限频（N16）

**背景**：ADR-099 的 `pendingCancels` 在满表（1024 条）且新 `(service, streamID)` 未命中时，会在持有 `s.mu` 的情况下遍历整张 map 删除过期条目，仍满则丢弃新条目。评审微基准（N16）测得：空表一次未匹配取消约 246 ns，饱和（1024 条未过期）约 8,900 ns，慢约 36 倍；每次取消广播都会到达每个服务实例，未命中部分进入该表，超过约 205 条/秒即可饱和。饱和后每条未匹配取消都可能触发一次约 9 µs 的持锁整表遍历，而 `_cancel.>` 订阅是单 goroutine，约 11 万条/秒就能占满 `s.mu`，同时拖慢调用注册、注销和完成。攻击者无法猜中 128 位 streamID，不影响正确性，但这是认证的调用方即可触发的锁占用放大。

**决策**：

1. **满表清理扫描按固定间隔限频**：`Service` 新增 `pendingCancelPruneAt time.Time`（与 `pendingCancels` 同受 `s.mu` 保护）；`rememberPendingCancelLocked` 在表满且新键未命中时，仅在 `pendingCancelPruneAt.IsZero()` 或 `now.Sub(pendingCancelPruneAt) >= pendingCancelPruneInterval`（100ms）时扫描整表清理过期项，并记录本次时间。窗口内的新未匹配取消直接丢弃，与真实满表时的既有有界退化一致；首次满表仍立即扫描。
2. **重置与既有语义不变**：`Shutdown` 首次调用与 `closePool` 清空 `pendingCancels` 时同时把 `pendingCancelPruneAt` 归零；TTL 5s、上限 1024、已存在键的更新、`consumePendingCancelLocked`、路由命中 O(1) 路径均不变。
3. **不新增 API/协议/指标**：只改变满表时的清理频率与窗口内的接纳时机；条目仍最多保留 1024 条，过期条目在下次允许的扫描（至多 TTL + 100ms 的突发下）被删除。

**证据**：新增 `TestPendingCancelFullTableThrottlesPruneScans`（`unary_cancel_pending_test.go`）：满表首次未命中记录扫描时间；把所有条目改成已过期后，在 50ms 窗口内再发新键不会扫描、表仍 1024 条且新键被丢弃；到 100ms 窗口结束后再次发送，过期项被清理、表剩 1 条且新键被接纳。既有 `TestPendingCancelTableIsBoundedAndExpires`、`TestPendingUnaryCancelCancelsLateRegistration` 与 `TestImmediateUnaryCancelDoesNotLeakHandler` 回归通过。

**已否决**：

- **环形缓冲/FIFO 队列按插入顺序 O(1) 淘汰**：TTL 固定时可行，但需要额外维护顺序结构、删除/重放/刷新条目的失效处理与更多状态；限频只需一个时间戳字段，风险更小。
- **单独一把锁**：不减少每次 1024 条遍历的 CPU/持锁时长，只是把争用从 `s.mu` 移走；在单 goroutine 取消订阅上仍会放大处理成本。
- **不做处理**：只占锁时间、不影响正确性，但认证调用方可用低成本取消洪水拖慢正常调用注册与完成，属于 reviewer 已测量的锁占用放大。

**后果与复查条件**：无 Go API、线协议、选项默认值或指标变化。饱和后每个 100ms 窗口内到达的新未匹配取消会被丢弃，可能延迟至多一个窗口才被后续扫描接纳；ADR-099 的 TTL 5s 竞态保护仍成立（该窗口仅影响表已满的异常场景）。若未来出现大量合法的高频未匹配取消，或需要更强的最坏延迟保证，再评估 FIFO/环形缓冲方案。