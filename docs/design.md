# connectnats 设计文档

| 项目 | 内容 |
|---|---|
| 状态 | v1.0.0 已发布（唯一 v1 线协议，设计已收敛） |
| 适用版本 | connect-go v2（`connectrpc.com/connect/v2`）、nats.go v1.56+ |
| 语义基准 | connect 协议与服务端/客户端契约；不引入 connect 之外的概念 |
| 关联文档 | [protocol.md](protocol.md)、[development-plan.md](development-plan.md)、[decisions.md](decisions.md) |

---

## 1. 背景与目标

### 1.1 背景

connect-go v2 把 handler 与传输解耦：

- core 不再依赖 `net/http`；
- 客户端通过 `connect.Transport` 打开 `ClientStream`，由传输层负责把消息送达；
- 服务端由传输层枚举 `connect.Server.Specs()` 安装路由，并在收到调用时执行 `connect.Server.Call(ctx, procedure, info, stream)`；
- 生成的客户端/服务端代码只依赖 `connect` core，不感知具体传输。

这为 NATS 传输提供了干净的扩展点。NATS 具备 subject 路由、queue group 负载均衡、请求/响应、集群与账号体系，适合承载 RPC；但它与 connect 的流语义存在几处结构性差距：

- core NATS 是 **at-most-once**，没有持久化；
- 没有 **半关闭**（half-close）；
- 没有 **端到端流控**；
- 单条消息受 `max_payload` 限制（默认 1 MiB）；
- 发布到没有订阅者的 subject 会静默丢弃（request/reply 场景会返回 503）。

本项目把这些差距显式建模，而不是掩盖它们。

### 1.2 目标

1. 支持一元、服务端流、客户端流、双向流；三种流式共用同一套会话与流控机制，一元是单消息（不建会话、无 credit/keepalive），bidi 自 v0.2 起不再标记 experimental。
2. 与 connect 的流语义完全对齐：`io.EOF`、`CloseSend`（请求方向半关闭）、终止错误、header/trailer、一元基数校验（服务端保证恰好一条响应）、remote error scrub、`CallInfo` 字段。
3. 多实例：queue group 负载均衡，单条流严格粘性。
4. 端到端背压（流式）：credit 窗口，不依赖 NATS 的 pending 限制。
5. 可运维：deadline、取消、保活、优雅退出、错误码映射、可观测性。
6. **不修改 connect 核心**。

### 1.3 非目标

- v1 不提供 at-least-once 与断点续传（JetStream 作为扩展，见 §13）。
- v1 不支持超过 `max_payload` 的单条消息（chunk 作为扩展，见 §13）。
- 不实现 NATS micro 的服务注册与端点模型（`micro.AddService`/`AddEndpoint`）；只提供默认关闭的 `$SRV` 发现与统计适配器（`WithMicroDiscovery`，见 [`micro-adapter.md`](micro-adapter.md)）。
- 不替代 NATS 自身的鉴权、TLS、账号与权限模型。

---

## 2. 约束

### 2.1 connect-go v2 契约

| 约束 | 出处（connect-go） | 对传输的含义 |
|---|---|---|
| `Transport.NewClientStream(ctx, spec) (ClientStream, error)` | `connect.go` 的 `Transport` | 每次 RPC 打开一个客户端半边，传输层自建会话 |
| `ClientStream`：`SendHeaders/Send/CloseSend/Receive/Close` | `connect.go` | 支持半关闭、幂等 `Close`、`Receive` 到 `io.EOF` 释放资源 |
| `ServerStream`：`Receive/SendHeaders/Send`，**没有 `Close`** | `connect.go` | 服务端以 handler 返回作为 RPC 结束，传输层收尾 |
| `Server.Call(ctx, procedure, info, stream)` 同步执行 handler | `connect.go:348` | 传输层构造 `*CallInfo`（含 `Spec`）并传入；`Call` 把 `CallInfo` 挂到 ctx，不负责协议收尾 |
| 客户端 `CallInfo` 只能从 ctx 取 | `connect.go:1092`、`connectinprocess/stream.go:196` | `NewClientStream` 没有 `CallInfo` 参数，用 `CallInfoForClientContext` 取出后填字段 |
| `Server.Specs()` 枚举已注册方法 | `connect.go` | 传输层据此安装路由 |
| 单方向同一时刻只允许一个活跃 `Send`/`Receive`，两个方向可并发 | `connect.go` | 允许“后台 reader + 前台 Send”的并发模型 |
| `Server.Call` 用注册时的 `method.Spec` 调 handler | `connect.go` | 传输层的 Spec 主要影响 `CallInfo` 与流形状 |
| 客户端流的响应基数校验 | `connecthttp/client_stream.go`、`connectinprocess/stream.go` | 客户端 `Receive` 要做到“恰好一条，否则 `Unimplemented`”；单消息一元由服务端保证恰好一条响应（§5.7） |
| 服务端一元请求基数校验 | `connecthttp/server_stream.go` | 服务端 `Receive` 要区分“0 条/多条” |
| handler 错误上线前必须 scrub | `connecthttp/error.go` 的 `scrubHandlerError` | remote error → `Internal`，普通 error → `Unknown` 且不带 message |
| `ServerStream` 的第一个 `Send` 刷响应头 | `connect.go` | 响应头随首个响应帧发送，或由 `SendHeaders` 单独发 |
| `CallInfo` 的 request/response header 与 trailer | `connect.go` | 传输层负责从线协议映射 |

### 2.2 NATS 语义与限制（按 nats.go v1.56 / nats-server v2.12 核对）

| NATS 事实 | 影响 |
|---|---|
| core NATS 是 at-most-once，无持久化 | 丢消息只能检测、不能恢复；需要序号检测 |
| 没有半关闭 | 必须显式 `close-send` 帧 |
| 没有端到端流控 | 必须自建 credit 窗口，或用订阅 pending 限制兜底 |
| `ChanSubscribe` 的 channel 满时**非阻塞丢消息**并标记 slow consumer | 可作为“窗口被违反”的硬边界与检测点 |
| `SubscribeSync` 默认分配 65536 容量的 channel（`SubChanLen`） | **不要**为每个流用 `SubscribeSync`，否则每流约 512 KiB |
| `nats.Header` 是**大小写敏感**的 `map[string][]string` | 与 `connect.Header` 互转时必须自行 canonicalize |
| 单条消息受 `max_payload` 限制（默认 1 MiB），header 也计入 | 需要 `sendMaxBytes` 与 `ResourceExhausted` 映射 |
| 无响应时向 reply subject 回 `Status: 503` 状态消息 | 可据此把“没有服务实例”映射为 `Unavailable` |
| 同一 subject 同一发布者顺序有保证 | 两 subject 设计使每个方向单发布者，序号才成立 |
| queue group 只在“订阅某 subject”时生效 | open 走 queue group，后续帧走 per-RPC subject，保证粘性 |
| 连接断开期间发布的消息受 `ReconnectBufSize` 限制，重连后订阅会恢复 | 断线期间的消息丢失，序号缺口会暴露为 `DataLoss` |

### 2.3 由此推导出的硬性需求

以下六条针对**帧形态**（流式调用）。单消息一元不使用会话 subject、`ready`、`close-send`、credit 或 keepalive，见 §4.5 与 `protocol.md` §10.1。

1. 每个流式 RPC 必须有独立的双向会话 subject，不能把多帧数据继续发到 procedure subject。
2. 每个帧式流必须有显式 `ready`，否则客户端在服务端订阅建立前发送的消息会被静默丢弃。
3. 每个帧式流必须有 `close-send`、`cancel`、`end` 三类控制帧。
4. 必须有每方向序号与丢弃检测，才能把“静默丢消息”暴露成 `DataLoss`。
5. 每个帧式流的每个方向必须有 reader 协程，否则调用方阻塞在 `Send` 时无法处理对端的 `end`/`cancel`/credit。
6. 每个帧式流必须有端到端 credit，否则 server-streaming 会把慢客户端打爆，client-streaming 会把慢服务端打爆。

---

## 3. 总体架构

### 3.1 组件图

```
+---------------------+          +----------------------+
| generated client    |          | generated server     |
|  connect.Client     |          |  connect.Server      |
+----------+----------+          +----------+-----------+
           | ClientStream                       | ServerStream
+----------v----------+          +----------v-----------+
| connectnats client  |          | connectnats service  |
|  - open/ready       |          |  - Mount/Specs       |
|  - reader per RPC   |          |  - dispatch per RPC  |
|  - credit/keepalive |          |  - credit/keepalive  |
+----------+----------+          +----------+-----------+
           |                                |
           |   reqInbox / respInbox         |
           +------------+  +----------------+
                        |  |
                   +----v--v----+
                   |    NATS    |
                   |  core / JS |
                   +------------+
```

> 上图是**帧式流**的组件与交互。单消息一元只有 `client → <prefix>.<service>.<method> → server → respInbox` 这一条请求/响应，不建立会话，也没有 reader、credit 或 keepalive（§4.5）。

### 3.2 方案选型

| 方案 | 做法 | 优点 | 问题 | 结论 |
|---|---|---|---|---|
| **A. 每 RPC 两 subject 会话** | 流式：open 到 procedure subject，两方向各一个 inbox，订阅由两侧池共享；一元：单消息到 method subject + respInbox | 流亲和、有序、可半关闭、天然支持 bidi；订阅足迹与并发无关 | 需要自建流控与 demux | **采用** |
| B. JetStream 持久化 | 请求/响应落到 JetStream stream，consumer 拉取 | at-least-once、可恢复 | ack 开销、per-RPC consumer 很重、动态 inbox 难纳入 stream | v2.x 扩展 |
| C. NATS micro services | `micro.AddService` + endpoint | 自带发现/统计 | endpoint 是单请求单响应模型，与多帧流不匹配 | 仅用于默认关闭的 `$SRV` 发现/统计适配器（1.0.0） |
| D. 全部帧走 procedure subject + queue group | 每帧都发到同一 subject | 简单 | 同一流的不同帧可能被不同实例消费，流直接破裂 | 否决 |

### 3.3 会话模型

一个**帧式** RPC = 一个 session；单消息一元不是 session，不进入本节模型：

```
procedure subject  : <prefix>.<service>.<method>              // open（流式）与单消息一元请求
pool (C)           : <inboxPrefix>.<transportToken>.*.resp    // 客户端一条订阅
pool (S)           : <inboxPrefix>.<instanceToken>.*.req      // 服务端每实例一条订阅
reqInbox           : <inboxPrefix>.<instanceToken>.<routeToken>.req   // C→S：数据 + close-send + cancel + credit + ping
respInbox          : <inboxPrefix>.<transportToken>.<streamToken>.resp // S→C：ready + headers + msg + end + credit + ping
```

一元只使用 `procedure subject`（请求，走 queue group）与 `respInbox`（响应）：没有 `reqInbox`、没有 `ready`，也不参与下面的 demux。

- `open` 是唯一走 queue group 的帧；它决定哪个实例处理该 RPC。
- 之后所有帧都走该实例专属的两个 `routeToken` / `streamToken`，其他实例没有对应路由，因此不会漂移。
- 两条池订阅分别把 `routeToken`、`streamToken` demux 到调用；`Connect-Stream` 只用于诊断，不参与寻址。
- `cluster_test.go` 验证：1000 次 unary 在两个同组实例间分摊，单条 bidi 的 handler 只在一个实例上启动。
- 每个 inbox 只有一个发布者：`reqInbox` 由客户端发布，`respInbox` 由服务端发布。这保证了顺序，也让 `Connect-Seq` 的连续性检查成立。
- 一个 session 的生命周期从 `open` 开始，到 `end`（服务端）或 `cancel`（客户端）结束。

---

## 4. 线协议摘要

> 规范性定义见 [protocol.md](protocol.md)。本节只给出实现所需的摘要。

### 4.1 Subject 命名

```
procedure:  /pkg.Service/Method
open:       <prefix>.pkg.Service.Method          // prefix 默认 "connect.rpc"
service:    <prefix>.pkg.Service.>               // 服务端按服务子树订阅，一个服务一个订阅
pool:       _INBOX.<instanceToken>.*.req         // 服务端每实例一条请求池订阅
reqInbox:   _INBOX.<instanceToken>.<routeToken>.req   // 服务端生成，在 ready 中返回
respInbox:  _INBOX.<transportToken>.<streamToken>.resp
```

映射规则：

- 去掉 procedure 的前导 `/`，把第一个 `/` 之前的部分作为服务 token，之后的部分作为方法 token；
- service 与 method 不得为空，不得包含空白、`*`、`>`；
- 方法部分中的 `/` 替换为 `.`（保护 subject 层级），且**原始方法部分不得含 `.`**：`/a/B.c` 与 `/a/B/c` 不会撞车，服务端在**同一 service 内**可反解；
- 跨 service 的重叠无法靠编码消除（`prefix.a.B.c` 既可能是 service `a.B` + method `c`，也可能是 service `a` + method `B.c`），因此服务端 MUST 同时校验「procedure 的 service 等于订阅所属 service」（不符则静默丢弃）与「收到的 subject 等于由 `Connect-Procedure` 正向计算的结果」（不符则 `InvalidArgument`）；
- 服务端路由键是完整 subject，服务子树是 `<prefix>.<service>.>`；
- **不要**为每个方法单独订阅再加一个通配订阅：NATS 没有最长匹配，同一条消息会被两个订阅同时收到，导致重复调用。
- service 名本身含 `.`，所以 `connect.rpc.connect.ping.>` 也会收到 `connect.rpc.connect.ping.v1.PingService.Ping`。当两个前缀重叠的服务同时挂载时，一条 `open` 会被两个订阅各投递一次。因此服务端 MUST 校验 `Connect-Procedure` 的 service 与当前订阅所属 service 相同，不一致时**静默丢弃**（不回复、不占并发名额）。不能回 `Unimplemented`：真正的实例也会收到同一条 `open`，两个 `end` 会让客户端提前终止。详见 protocol.md §2.2.1。

### 4.2 帧

| `Connect-Frame` | 方向 | 说明 |
|---|---|---|
| `open` | C→S | 首帧，承载元数据；payload 可选携带第一条请求消息。`ready` 之前唯一允许发布的帧 |
| `ready` | S→C | 服务端已注册请求路由；携带选定 codec、响应编码、服务端接收窗口与服务端分配的 `reqInbox` |
| `headers` | 双向 | 只发一组 header，无消息（对应 `SendHeaders`） |
| `msg` | 双向 | 一条 codec 编码后的消息，带 `Connect-Seq` |
| `close-send` | C→S | 请求方向结束（对应 connect 的 `CloseSend`） |
| `end` | S→C | 终止帧；payload 是 connect 的 end-stream message（error + metadata） |
| `cancel` | C→S | 客户端放弃整个 RPC；服务端取消 handler ctx |
| `credit` | 双向 | 累计已消费条数，做窗口补充 |
| `ping` | 双向 | 保活；收到任意帧即刷新 `lastSeen` |

`open` 是唯一可以在 `ready` 之前出现在线路上（且只在 procedure subject 上）的帧。本节与下表只适用于帧式流；一元是单消息，不使用任何帧（§4.5、`protocol.md` §10.1）。`CallServerStream` 以及 client/bidi 的首次 `Send` 之后会立刻 `CloseSend`（`connect.go:282` 起），此时 `ready` 还没到，`close-send` MUST 排队到 `ready` 之后再发布；否则服务端路由尚未写入池，该帧会被 NATS 静默丢弃。

服务端池订阅在 `Mount` 时建立并 flush，因此每调用的 `ready` 不需要再 flush 任何订阅；`ready` 只需确保路由表已写入（§6.2）。

### 4.3 Header 命名空间

> 「出现帧」一列按**帧式流**记帧名。单消息一元只有一条请求消息和一条响应消息：请求 header 携带 `Connect-Protocol-Version`、`Connect-Procedure`、`Connect-Stream-Type: unary`、`Connect-Codec`、`Connect-Timeout-Ms` 与用户 metadata；响应 header 携带 code 与 `Connect-Res-*`。一元没有 `Connect-Frame`、`Connect-Stream`、`Connect-Seq`、`Connect-Consumed`、`Connect-Window`（`protocol.md` §10.1）。

| Header | 出现帧 | 语义 |
|---|---|---|
| `Connect-Protocol-Version` | 单消息请求（必需）/open（必需）/ready（可选回显） | Connect-over-NATS 协议版本，本文为 `1` |
| `Connect-Stream` | open | 流 ID（26 字符 base32 随机串，`crypto/rand.Text()`） |
| `Connect-Procedure` | open | 完整 procedure（冗余，便于排障） |
| `Connect-Stream-Type` | open | `unary/server/client/bidi`；注册表冲突时以注册表为准，未知方法时供传输层 reader 判定请求方向何时结束（protocol.md §5.3） |
| `Connect-Codec` | open/ready | `proto` / `json` |
| `Connect-Content-Encoding` | open/ready | 该方向消息载荷的压缩算法，`identity` 表示不压缩 |
| `Connect-Accept-Encoding` | open | 客户端可接受的响应编码 |
| `Connect-Compressed` | open/msg | 该帧 payload 是否已压缩（等价于 connect envelope 的 flags 位） |
| `Connect-Timeout-Ms` | open | 剩余预算（相对时长，避免时钟偏差） |
| `Connect-Has-Message` | open | payload 是否是第一条请求消息 |
| `Connect-Request-Subject` | ready | 服务端分配的 `reqInbox`；open 中出现时被忽略（1.0 起；一元没有这个 header） |
| `Connect-Window` | open/ready | 该方向的接收窗口（消息条数） |
| `Connect-Seq` | msg | 该方向单调递增序号，从 1 开始 |
| `Connect-Consumed` | 任意帧 | 该方向累计已消费条数（单调） |
| `Connect-Req-<Key>` / `Connect-Res-<Key>` | 各帧 | 用户 metadata（request header / response header） |
| 以 `-Bin` 结尾的 key | 各帧 | base64（RawStdEncoding，与 connect 一致） |

- 词汇表刻意复用 connect 协议已有的名字：`Connect-Protocol-Version`、`Connect-Content-Encoding`、`Connect-Accept-Encoding`、`Connect-Timeout-Ms` 与 `connecthttp/protocol_connect.go:42-46` 完全一致。
- **不存在** `Connect-Trailer-*`（trailer 随 `end` 的 `metadata` 走）与 `Connect-Code`（状态码在 `end` 的 payload 里），避免同一个语义出现两个来源。
- 用户 header 与保留 header 通过前缀隔离，用户即使设置 `Connect-Frame` 也只会变成 `Connect-Req-Connect-Frame`。
- `nats.Header` 大小写敏感，写入/读出都统一 `textproto.CanonicalMIMEHeaderKey`。
- header 值不能含 `\r`/`\n`；发送前校验，失败返回 `InvalidArgument`。
- 只有携带消息的帧（带消息的 `open` 与 `msg`）以及一元请求/响应消息可以设置 `Connect-Compressed`；`ready`、`headers`、`close-send`、`end`、`cancel`、`credit`、`ping` 一律明文，`end` 里的 trailer 也是明文。这样控制帧的解析不依赖方向编码协商结果。
- `compressMinBytes` 按未压缩消息大小判断：编码协商成功但消息小于阈值时该帧明文，允许同一流内逐帧混合。`compression_test.go` 的端到端用例覆盖上述边界与两侧阈值。

### 4.4 状态载荷（end）

`end` 直接采用 connect 协议的 end-stream message（`connecthttp/protocol_connect.go:1322` 的 `connectEndStreamMessage`），不另造格式：

```json
{
  "error": {
    "code": "not_found",
    "message": "user 42",
    "details": [
      {"type": "google.rpc.RetryInfo", "value": "CgIIPA", "debug": {"attempt": 1}}
    ]
  },
  "metadata": {
    "X-Trace-Id": ["abc123"]
  }
}
```

- `error` 缺省或 `null` 表示成功；零长度 payload 等价于「成功、无 trailer」。
- `error.details[].value` 是 raw-std base64；`debug` 是任意 JSON 值（**不是** base64）。
- `metadata` 就是 `CallInfo.ResponseTrailer()`，因此 trailer 不受 header 预算限制，也不需要单独的帧。
- `error.code` 未知时保留 `message`/`details`，code 落到 `Unknown`（与 connect 的宽松反序列化一致）。
- 超限降级顺序：先去 `details`，仍超限则去 `metadata` 与 `message`、保留原 `code`。code 是调用方分支的依据，任何一步都不改它；只有 code 的载荷仍放不下时该响应无法发送。
- 服务端可以在 `ready` 之前就发 `end`（提前终止，如版本不符、codec 不支持、并发超限）；客户端必须接受，此时没有 `ready`。单消息一元没有 `end` 帧：成功时 trailer 与 `error: null` 由响应消息的 header/正文承载，失败时响应正文就是 end-stream JSON（`protocol.md` §10.1）。
- 没有订阅者时 nats-server 会回一条 `Status: 503` 状态消息（不是帧），映射为 `Unavailable`。

### 4.5 四种 RPC 的时序

**一元（单消息）**

```
client                                  NATS                                 server
  （Transport 创建时已 SUB *_INBOX.<transportToken>.*.resp 并注册 streamToken 路由）
  PUB <prefix>.<service>.<method> (Reply=respInbox) payload=req ─────────>
                                                                    （方法 subject 是 queue group，选中一个实例）
                                       <──────────────────────────────  一条响应消息（无 Connect-Frame）
  Receive→res, Receive→io.EOF
  （调用结束：移除路由，不 UNSUB）
```

一元没有 `open`、`ready`、`reqInbox`、`close-send`、`credit`、`ping` 或 `end`：请求与响应各一条消息，请求 header 携带版本、过程、codec、流类型、超时与元数据，响应的错误与 trailer 也由这一条消息承载（`protocol.md` §10.1）。服务端在方法 subject 上按 queue group 接单，不需要知道、也没有一条通道去感知客户端的请求方向何时结束。

**服务端流**（帧式）：`open`（`HasMsg=1`）→ `ready` → `msg(seq=1..N)` → `end`；客户端在 `Receive` 返回后补 credit。

**客户端流**

```
client                                          server
 PUB open (HasMsg=0/1)  ─────────────────────> （池中注册 route）
                                     <───────── ready(window=16, content-encoding, Request-Subject)
 PUB msg(seq=1..N)  ──────────────────────────> reader 入队；handler Receive()
                                     <───────── credit(Consumed=k)
 PUB close-send  ─────────────────────────────> Receive → io.EOF
                                     <───────── msg(seq=1)   ← 唯一响应
                                     <───────── end
 Receive→res, Receive→io.EOF
```

**双向流**：两个方向同时跑上面的发送/接收循环；`close-send` 只结束请求方向，服务端仍可继续 `Send`；服务端以返回结束整个 RPC。详见 §7。

---

## 5. 客户端设计

### 5.1 结构

```go
type Transport struct {
    conn *nats.Conn
    opts *options

    poolPrefix string              // <inboxPrefix>.<transportToken>.
    poolSub    *nats.Subscription  // ChanSubscribe(poolPrefix + "*.resp")
    routesMu   sync.RWMutex
    routes     map[string]clientCall // streamToken → 调用；由 routesMu 保护（ADR-068）
}

// conn 由调用方持有，Transport 不负责关闭它。
func NewTransport(conn *nats.Conn, options ...Option) (*Transport, error)
func (t *Transport) NewClientStream(ctx context.Context, spec connect.Spec) (connect.ClientStream, error)
func (t *Transport) Close() error
func (t *Transport) Shutdown(ctx context.Context) error
```

> `connect.Transport` 只有 `NewClientStream` 一个方法，但 `Transport` 持有流级资源：响应 inbox 池订阅、共享 keepalive 条目、并发槽位。`Close` 结束全部在飞调用（`Canceled`）并同步等待释放，`Shutdown` 额外受 ctx 约束；两者都不关闭调用方的 `*nats.Conn`（ADR-027）。关闭后 `NewClientStream` 直接返回 `Canceled`，不会建订阅。

### 5.2 响应 inbox 池

每个 `Transport` 在 `NewTransport` 时订阅一次 `<inboxPrefix>.<transportToken>.*.resp` 并 flush，此后每个 RPC 只往 `<inboxPrefix>.<transportToken>.<streamToken>.resp` 发布；订阅足迹与并发无关（ADR-028）。

- **启动期 fail-fast**：订阅后 flush，并比较 flush 前后的 `conn.LastError()`（`nats.go` 的异步 `-ERR` 只有连接级）。被拒的池订阅映射为 `PermissionDenied`（ACL）或 `ResourceExhausted`（`max_subscriptions`），而不是留到第一次调用时静默挂起。
- **demux 只信 subject token**：`Connect-Stream` 是诊断字段，不能用于路由（否则可伪造后往别人的流里注入）。路由表是 `map + routesMu`（查询取 `RLock`、增删取 `Lock`，ADR-068），投递路径不阻塞在 `Transport` 的主锁上。
- **每流有界队列**：容量 `window + controlSlack`（`WithWindow(0)` 时为 `readBuffer + controlSlack`）。队列满时 demux 非阻塞地关闭该流的 `overflow` 信号，reader 以 `DataLoss` 结束该流，其他流不受影响；控制帧与数据帧共用队列，但 `controlSlack` 为它们预留容量，所以「队列满」只可能由数据洪峰造成。
- **连接级错误**：池订阅的 closed handler 只关闭一个 channel；demux 在 channel 上醒来后把全部在飞流以 `Unavailable` 结束。重连由 `nats.go` 自动恢复同一条订阅，transport 不重建池。

```go
type clientStream struct {
    conn *nats.Conn
    opts *options
    spec connect.Spec
    info *connect.CallInfo // 取自 ctx：connect.CallInfoForClientContext(ctx)

    streamID  string
    subject   string // procedure subject，open 发往这里
    reqInbox  string // C→S：ready 返回的服务端路由；ready 之前为空
    respInbox string // S→C：poolPrefix + streamID + ".resp"

    codec          connect.Codec      // 请求方向：open 时确定
    compressor     connect.Compressor // 请求方向
    decompressor   connect.Compressor // 响应方向：ready 时确定
    requestCoding  string
    responseCoding string

    queue *frameQueue // 由 demux 投递，容量 = window + controlSlack

    ctx    context.Context
    cancel context.CancelFunc

    mu   sync.Mutex
    cond *sync.Cond

    // 请求方向 / 响应方向的状态位
    opened      bool
    ready       bool
    sendClosed  bool
    closed      bool
    terminal    bool   // 终止态，粘性
    terminalErr error  // nil 表示正常结束（Receive 返回 io.EOF）
    peerEnded   bool   // 收到过 end，之后不得再发 cancel

    outbox          []outboundFrame // ready 之前只能发 open，其余帧在此排队
    cardinalityDone bool            // 客户端流已做过响应基数校验

    // 两条方向的记账：消息队列、字节预算、序号门、credit 状态
    recv recvFlow // 响应方向：seqGate + recvWindow + pending/bytes/budget
    send sendFlow // 请求方向：sendWindow + seq/stall/waited
}
```

> `recvFlow` / `sendFlow` 是 ADR-048 引入的单方向记账类型。它们嵌入 `seqGate`/`recvWindow`/`sendWindow`（所以 `s.recv.limit`、`s.send.canSend()` 这类访问写法不变），并把 `admit`/`pop`/`clear`/`stampConsumed`/`commit`/`waitCredit` 收成各一份实现。两者**不自带锁**、不接收回调：所有方法以 `Locked` 结尾，由流的 `mu` 保护。`opened`/`ready`/`terminal` 这些状态位仍留在流上，因为客户端与服务端的终止入口不同（ADR-039 第 2 条未被取代）。

> `Transport.NewClientStream` 的签名只有 `(ctx, spec)`，`CallInfo` 不在参数里：MUST 用 `connect.CallInfoForClientContext(ctx)` 取出（与 `connectinprocess/stream.go:196` 相同），然后把 `Spec`、`Protocol`、`Codec`、`RequestEncoding`、`ResponseEncoding`、`TransportInfo` 填进去（`TransportInfo` 是 `*ClientInfo`，见 §11）。ctx 里没有 `CallInfo` 时（用户直接使用 `Transport`）各字段留空，不得 panic。

> §5.3–§5.6 描述**帧式流**（服务端流、客户端流、双向流）的客户端状态机、操作语义与后台 reader。单消息一元不复用这些状态，见 §5.7。

### 5.3 状态机

| 状态 | 进入条件 | `Send` | `Receive` | `CloseSend` | `Close` / ctx |
|---|---|---|---|---|---|
| `new` | 构造 | 发 open（带本条消息） | 发 open（无消息）后等待 | 发 open（无消息），记录待发 | 本地清理 |
| `opening` | open 已发、未 `ready` | 阻塞等 `ready`（首条已随 open 发出的除外） | 阻塞 | 记录，待 `ready` 后发 | 进入 protocol.md §10.5 的宽限期（后台执行；阻塞的 `Receive` 与 `Transport.Close`/`Shutdown` 也保留该路由） |
| `open` | 收到 `ready` | 受 credit 约束发 `msg` | 从 pending 取 | 发 `close-send` → `send-closed` | 发 `cancel` + 释放路由 |
| `send-closed` | `close-send` 已发 | `io.EOF` | 继续收（并继续补 credit） | no-op | 发 `cancel` + 释放路由 |
| `ended` | 收到 `end` | `io.EOF` | 耗尽 pending 后返回 `endErr`/`io.EOF` | no-op | no-op |
| `aborted` | cancel/ctx/协议错/keepalive | 返回终止错误（不是 `io.EOF`） | 丢弃 pending，返回终止错误 | no-op | no-op |

本表是 handler/调用方可见的操作摘要；每个状态允许的入站帧、错误码与迟到帧语义以 `protocol.md` §12.1–§12.4 为准。

### 5.4 操作语义

| 操作 | 行为 |
|---|---|
| `SendHeaders` | 首次调用发布 `open`（无 payload）；之后幂等返回 nil。header 在 open 发布后即视为冻结（connect 约定） |
| `Send` | 未 open：发布 `open` 并把本条消息放进 payload（`HasMsg=1`）；已 open 未 ready：阻塞等 ready；已 `send-closed`：`io.EOF`；收到远端 `end`：`io.EOF`；本地已 aborted：返回终止错误；窗口满：阻塞等 credit |
| `CloseSend` | 发一次 `close-send`（未 ready 时排队）；发布成功后才置 `sendClosed`，因此发布失败可安全重试；幂等；已 terminal 则 no-op。server-stream 的调用方同样会发，服务端把 `close-send` 当作请求方向结束 |
| `Receive` | 首次调用也会触发 `open`（connect 契约：第一个 `Send` **或** `Receive` 都会 flush 请求头并开流，`connect.go:437` 起）；取一条 `msg` 解码；到达 `end` 时先把 `metadata` 写入 trailer，再返回 `endErr` 或 `io.EOF`；客户端流做「恰好一条」校验 |
| `Close` | 若已 ready 则发 `cancel` + 释放路由 + `cancel()` ctx；未 ready 时进入 §10.5 的宽限期——宽限在后台协程执行，`Close` 立即返回，宽限结束（或先收到 `ready`/`end`）后再发 `cancel` 并回收；幂等；唤醒 pending 调用 |
| 并发 | `Send` 与 `Receive` 可并发；`Send` 自身串行化；`Close` 可并发于 `Receive` |

> `end` 之后 `Close` 不发 `cancel`：`end` 已经是服务端的终止帧，再发 `cancel` 只会打到已经消失的 `reqInbox`。

> 若调用方 ctx 在 `open` 发布前已经结束，`Send`/`SendHeaders`/`Receive` 触发的首次 `open` 会直接返回对应的 `Canceled`/`DeadlineExceeded`，不发布 `open`，服务端 handler 不会启动（ADR-100）。

**`opening` 取消与阻塞中的 `Receive`**：`Close`、ctx、`Transport.Close`/`Shutdown` 在 `ready` 之前终止调用时，`stopInOpening` 立即释放并发槽，并在后台保留响应池路由至 `min(keepaliveInterval, 5s)` 宽限期结束或 `settled` 关闭（先收到 `end` 或 `ready`）；阻塞在 `Receive` 的调用方被唤醒后立即返回本地终止错误，必须委托同一入口而不能直接 `cleanup` 掉路由（ADR-096）。宽限期内到达的 `ready` 由 `handleReady` 正常处理：上报 `StreamReady`、向 `reqInbox` 发布 `cancel`，再清理；没有 `ready` 则宽限期到期后移除路由。显式 Transport 停止通过 `closeByTransport` 进入这条路径，并在 `drained` 后释放池订阅与 flush，因此 `Close` 最多等待一个宽限期、`Shutdown(ctx)` 仍受自身 ctx 约束（ADR-098）。`abort`（连接/池丢失、池/队列失败、keepalive 到期、协议违规）与 codec/compressor panic 仍立即清理，不进入宽限期，避免延迟没有可用响应池的失败路径。

**终态后的 `CallInfo` 写入**：本地终止后 `Receive`/`Close` 可立即返回，reader 可能仍在处理已入队的帧；`handleReady` 对已取消调用仍完成握手与 `cancel`，但不写 `ResponseHeader`/`Codec`/`ResponseEncoding`/`ClientInfo.RequestSubject`；`handleHeaders` 在 `terminal` 后直接丢弃帧，保证调用方无锁读取的 `ResponseHeader` 等字段不再变化（ADR-097）。`end` 与首个 `msg` 的元数据仍在锁内先写、再唤醒 `Receive`。

**客户端流的响应基数校验**（对齐 connecthttp）：

- 第一条 `Receive` 拿到消息后，再 `Receive`：
  - 又拿到一条 → `CodeUnimplemented, "unary stream has multiple messages"`；
  - EOF → 正常。
- 第一条就是 EOF → `CodeUnimplemented, "unary stream has zero messages"`。
- 失败之后：客户端流（`StreamTypeClient`）的每次 `Receive` 都返回同一个错误（connecthttp 的流式客户端行为）。

单消息一元的响应基数由服务端保证（正好一条；handler 没有 `Send` 时服务端回 `Unimplemented`）。客户端第二次 `Receive` 恒返回 `io.EOF`，不会看到「多条」错误；详情见 §5.7。

**`Send` 的错误返回**：

- 服务端已结束 → `io.EOF`（让调用方去 `Receive` 拿真正的错误）；
- 本地取消 → `context.Canceled`；
- 发布失败 → 映射后的 `*connect.Error`（见 §9）。

### 5.5 后台 reader

调用方可能阻塞在 `Send`（等 credit），此时对端的 `end`/`cancel` 仍然必须被处理，否则会一直卡到 ctx 超时。所以每个客户端流启动一个 reader 协程：

```
for:
    refresh lastSeen
    if the pool demux signaled overflow: fail(DataLoss); return   // 本流队列满，别的流不受影响
    msg = next frame from this stream's queue（finished 关闭时退出）
    if msg has no Connect-Frame and has Status: fail(Unavailable); return   // NATS 503 状态消息
    switch frame:
      ready:   window, codec, responseEncoding = parse(); ready = true
               copy Connect-Res-* to CallInfo.ResponseHeader()（计入本调用元数据预算）
               flush outbox (close-send / credit / ping 按序发布); broadcast
      headers: // 首个 msg 之前才合法；之后 → fail(Internal)
               copy Connect-Res-* to CallInfo.ResponseHeader()
      msg:     if seq != lastSeq+1: fail(DataLoss); return
               lastSeq = seq
               copy Connect-Res-*（仅首个 msg；之后 → fail(Internal)）并封住 ResponseHeader
               pending.push(raw bytes + compressed flag); maybeCredit()
      credit:  consumed = max(consumed, n); broadcast
      ping:    // no-op，仅刷新 lastSeen
      end:     err, trailer = decodeEndStreamMessage(payload)
               info.ResponseTrailer() = trailer
               endErr = err; broadcast; return  // 允许 ready 之前到达（提前终止）；资源由 reader 退出时的 cleanup 释放
      default: fail(Internal); return
```

`Receive` 只负责从 `pending` 取一条、解压与大小校验、解码、更新 `ReceiveStats`，然后返回。

`end` 之后 reader 只停止收帧并清理路由、**不** cancel 派生的 ctx：已入队消息还要交给 `Receive` 解压和解码，而 codec 调用需要仍然存活的 ctx。终止态与 `cancel()` 由 `Receive` 消费终止态时统一回收（见 §5.6）。

**连接关闭**：`ChanSubscribe` 的 channel 在 NATS 连接关闭时不会关闭，因此客户端给池订阅注册 `SetClosedHandler`。该回调运行在连接的关闭路径上（持有连接锁），只能关闭一个 channel；demux 协程醒来后把全部在飞流置为 `Unavailable`，并由各流 reader 清理路由与 `cancel()` 回收。否则一条跨 `conn.Close()` 存活的流会永久泄漏 reader 协程。单条流自然结束时也必须由 reader 自己 `cleanup`，因为池化后没有 per-stream channel 关闭来兜底。

**不变式**：reader 只“记录终止状态”，不清空已入队的消息。`Receive` 必须先耗尽 `pending`，再返回终止错误。见 §5.6。

### 5.6 终止顺序不变式

| 类型 | 触发 | 对已入队消息的处理 |
|---|---|---|
| **优雅终止** | 客户端 `close-send`；服务端 `end` | **先耗尽已入队消息，再返回 `io.EOF`/终止错误** |
| **中止** | `cancel`、ctx 取消、连接断开、协议错误、序号缺口 | **立即丢弃已入队消息**，返回对应错误 |

这条区分是流式传输最容易写错的地方：收到 `end` 时如果直接清空 pending，客户端会丢掉“服务端在 `end` 之前已经发出的最后几条消息”。

### 5.7 单消息一元

单消息一元的客户端不复用 §5.3–§5.6 的帧状态机：它没有 `new/opening/open/send-closed/ended`，也没有 reader 协程、credit 或 keepalive。

- 构造时先检查 ctx 是否带 deadline（开启 `WithUnaryDeadlineRequired()` 时缺失直接 `InvalidArgument`，见 ADR-035），再解析 method subject、占用并发名额，并把 `<streamToken>` 路由注册进 `Transport.routes`；
- `Send` 只发布一条请求消息：header 携带 `Connect-Protocol-Version`、`Connect-Procedure`、`Connect-Codec`、`Connect-Stream-Type`、`Connect-Timeout-Ms` 与用户元数据，正文是 codec 编码后的请求。请求发到 `<prefix>.<service>.<method>`（queue group），`Reply` 是 `<inboxPrefix>.<transportToken>.<streamToken>.resp`；
- `Receive` 等待响应池 demux 投递的那一条消息：成功响应解析消息与响应 header/trailer，错误响应从 header 取 code、从正文取 end-stream JSON，并把 `Connect-Res-*` 与 `Connect-Trailer-*` 解码进 `CallInfo`（错误路径同样交付 `ResponseHeader`，ADR-103）；错误正文里的 `metadata` 按 §7.3 写入 `ResponseTrailer`，正文损坏或 trailer 值非法直接返回解码错误而不再忽略（ADR-105）。第二次 `Receive` 返回 `io.EOF`；第一条之后到达的响应仍被丢弃，但会计入内部 `duplicateResponses`，不改变对端可见行为（设计上由服务端保证恰好一条，计数只是防御性诊断）；服务端一元 `Receive` 与帧式 `Receive` 对零长度 payload 同样调用 `codec.UnmarshalRead`，由 codec 决定空输入是否合法（ADR-104）；
- `SendHeaders` 与 `CloseSend` 都是一元的 no-op：没有独立的 header 帧，请求方向在请求消息发布时已经结束；
- 取消与清理：`Close`/ctx 取消时尽力发布一条 `<prefix>.<service>._cancel.<streamToken>`（`protocol.md` §13.3），然后释放路由与名额。服务端对被取消但尚未注册的 `(service, streamID)` 在 `pendingCancels` 中短暂保留（TTL 5s、上限 1024，`Shutdown`/`closePool` 清空；满表清理扫描每 100ms 至多一次，ADR-106），`registerUnary` 消费该条目并在 handler 启动前 `cancelFromPeer()`，避免方法订阅与 `_cancel.>` 订阅的并发分发竞态丢掉取消（ADR-099）。仍不派生 context；构造后由 `context.AfterFunc` 观察带 `Done()` 的 ctx（ADR-091）：ctx 结束且响应尚未交付时置终态、唤醒 `Receive`、按需发布取消并清理；已交付响应（`received`）优先，回调不清理，仍由 `Receive`/`Close` 收尾；`ctx.Done()==nil` 不注册 watcher；`Send` 在途时取消令牌留到发布后由 `Send` 复查补发；
- 指标：`StreamStarted`/`StreamEnded`，`UnaryStage` 记录 `Created`/`Sent`/`Responded`；服务端回调的 `UnaryStage` 恒为 `None`（§11）。

---

## 6. 服务端设计

### 6.1 Mount 与路由

```go
func Mount(conn *nats.Conn, server *connect.Server, options ...Option) (*Service, error)

type Service struct { ... }
func (s *Service) Shutdown(ctx context.Context) error
```

- 遍历 `server.Specs()`，按“服务子树”分组；
- 每个服务一个 `QueueSubscribe(serviceSubject, queueGroup, callback)`；
- 每个 `Service` 再建立一次实例级请求池 `ChanSubscribe(<inboxPrefix>.<instanceToken>.*.req)`，每调用用服务端生成的 `routeToken` 分发；**订阅足迹与并发无关**（ADR-029）。池在 `Mount` 内 flush 并比较前后 `LastError()`，被 ACL 或 `max_subscriptions` 拒绝时直接让 `Mount` 失败（`PermissionDenied` / `ResourceExhausted`），不在运行期静默挂起；若连接此前已带着同类拒绝，`LastError()` 无法区分「这次也失败」与「还是上次那条」，此时向池 subject 发布一条带随机 token 的探针并按 `Delivered()` 判定（ADR-076）；探针只覆盖池本身：方法/取消订阅走队列组，同组消息可能落到别的副本，`Delivered()` 无法判定，所以连接上已有 `max_subscriptions` 同哨兵错误时，池健康会放行一次实际缺了个别方法订阅的 `Mount`（ADR-082）。ACL 拒绝是包装错误，`errors.Is` 不与上一条匹配，本次失败仍会被报出；
- **队列组名按服务加后缀**（`<queueGroup>-<service>`）：NATS 对一条消息只投递给「每个匹配的队列组」中的一个成员，如果两个服务的 subject 子树重叠（如 `acme.ping.>` 与 `acme.ping.v1.>`）而共用同一个队列组，消息会被其中一个订阅抢走，另一个服务即使才是真正的属主也收不到。按服务后缀后，每个重叠服务各收到一份副本，非属主静默丢弃（见 §6.2 第 1 步），既保留同一服务内的负载均衡，又不会互相抢消息；
- 进程内维护 `map[fullSubject]connect.Spec`；
- `dispatch` 先看消息是否带 `Connect-Frame`：带帧走 §6.2 的帧式 `open` 路径；不带帧是单消息一元，走 `dispatchUnary`（版本/过程/codec 校验 → 并发名额 → `Server.Call` → 恰好一条响应或错误响应），不生成 `routeToken`、不发 `ready`（`server_dispatch.go:35-39`、`unary_server.go`）；
- 未知方法：直接交给 `Server.Call`。core 会以 `Spec{Procedure, StreamType: StreamTypeBidi}` 调用 unknown handler（`connect.go:357`），这个 `Spec` 无法被传输层覆盖；因此需要「按客户端声明决定请求方向何时结束」的是**传输层自己的 reader**（见 §6.3），而不是 unknown handler 拿到的 `Spec`；
- `Mount` 是同步安装：任一订阅失败立即返回错误；`Server.Register` 之后不得再变更注册表。

### 6.2 dispatch

NATS 异步回调跑在订阅自己的协程里，**不要**在回调里做重活或阻塞。以下步骤只针对**帧式 `open`**；单消息一元见本节末尾。

1. 解析 `open`，校验 `Connect-Protocol-Version`、流类型、subject 前缀、service 归属（不一致则静默丢弃）；
2. 查路由表取 `Spec`（未注册时用 open subject 对应的 `Spec` 占位，`StreamType` 取客户端声明值）；
3. 用信号量限制并发（`WithMaxConcurrentCalls`）；超限直接回 `end` + `ResourceExhausted`。拒绝发生在注册路由之前：被拒调用不建任何订阅或路由，也不占并发槽；槽在流 `finalize` 后释放（流式调用按整个流计）；
4. 生成 `routeToken` 与 `reqInbox = <inboxPrefix>.<instanceToken>.<routeToken>.req`，把该调用注册进实例池的 `poolRoutes`（`sync.Map`；ADR-068 只把每调用的 `routes` / `cancelRoutes` 改为普通 map + 锁）；
5. 起一个 goroutine：先发 `ready`（含 codec、响应编码、服务端窗口与 `Connect-Request-Subject`），再构造 `*connect.CallInfo{Spec: spec, Protocol: "nats", Codec: ..., RequestEncoding: ..., ResponseEncoding: ..., TransportInfo: &ServerInfo{...}}`，调 `server.Call(ctx, spec.Procedure, info, stream)`；
6. handler 返回后走统一 `finalize(err)`：发 `end`、从池路由表移除、取消 ctx、释放信号量、注销 keepalive。

> 注册必须发生在 `ready` 之前：客户端只会在收到 `ready` 后才向 `reqInbox` 发布，因此「ready 可见」蕴含「路由可见」。

> `Server.Call` 的签名是 `Call(ctx, procedure string, info *CallInfo, stream ServerStream) error`（`connect.go:348`）——不接收 `Spec`，`CallInfo` 由传输层构造。`Procedure` 必须与 `CallInfo.Spec.Procedure` 一致。

**单消息一元**不进入上述步骤：`dispatchUnary` 直接在方法 subject 的 queue group 回调里校验请求 header（版本、`Connect-Procedure`、`Connect-Stream-Type`、codec/编码与 `Reply` 合法性）、占用并发名额、构造 `CallInfo` 并调用 `server.Call`；handler 的 `Send` 或错误被写成那条唯一响应，然后释放名额与 `cancelRoutes` 条目。`registerUnary` 在同一临界区消费 `pendingCancels` 中同 `(service, streamID)` 的取消并在启动 handler 前调用 `cancelFromPeer()`（TTL 5s、上限 1024，`Shutdown`/`closePool` 清空，满表清理扫描每 100ms 至多一次，ADR-099/ADR-106），避免请求与取消在两条订阅 goroutine 上乱序丢失。它没有 `ready`、`routeToken`、`reqInbox`、credit 或 keepalive。这条唯一响应没有 end 帧通道；首次发布若报 `ErrMaxPayload`，先去 metadata/trailer 重试一次（状态保留 code 与 message，成功响应保留正文），重试仍失败才写一条 `msgPublishFailure` WARN 并计入该调用的发布失败数，`StreamEnded` 仍报 handler 的终态。响应元数据里无法表示为 header 的条目（名字非法，或值含 CR/LF/NUL）逐条丢弃并记 WARN，响应照发。

### 6.3 ServerStream

| 成员 | 行为 |
|---|---|
| `Receive` | 先返回 open 里的预取消息（若有）；之后从内部队列取 `msg` 解码；队列已 EOF 则返回 `io.EOF`；已 terminating 则返回终止错误。**请求方向何时结束由 reader 判定**（下表），`Receive` 只消费结论 |
| `SendHeaders` | 若尚未发送过任何响应帧，发 `headers` 帧；之后幂等 |
| `Send` | 首次自动 flush 响应头；等 credit；按响应编码压缩（必要时带 `Connect-Compressed`）；发布 `msg`（带 seq）；更新 `SendStats` |
| 结束 | 由 handler 返回触发，不是由 stream 触发 |

服务端的完整状态表与「帧 × 状态」矩阵见 `protocol.md` §12.2/§12.3；上表只描述 handler 可见的操作语义。

**后台 reader 同样必需**：服务端流式 handler 通常不调用 `Receive`，但客户端的 `cancel`/`ping`/`credit` 仍要处理。reader 负责：

- `credit` → 唤醒 `Send`；
- `ping` → 刷新 `lastSeen`；
- `cancel` → 取消 handler ctx；
- `close-send` → 标记 rxEOF；
- `msg` → 入队；若该 RPC 是 **single-request**（注册表为 `unary`/`server`，或未知方法时客户端声明为 `unary`/`server`）且这是第 1 条，则同时标记 rxEOF，随后的 `close-send` 被忽略；若在 rxEOF 之后仍收到 `msg`，single-request 判 `Unimplemented`（`"unary request has multiple messages"`，与 `connecthttp` 的基数校验用词一致），多请求 RPC 在 `close-send` 之后收到 `msg` 判 `Internal`。对 `unary` 来说这是**防御路径**：1.0 的一元客户端不发帧（§4.5/§5.7），只有异常或旧客户端才可能在 unary 方法上开帧；
- 序号缺口 → `finalize(DataLoss)`；每调用有界队列（容量同客户端公式）满时，demux 关闭该流的 `overflow`，reader 以 `DataLoss` 结束该流；池订阅 `sub.Dropped() > 0` 时无法归因到单个流，所有在飞调用以 `DataLoss` 结束。

> 把 cardinality 判断放在 reader 而不是 `Receive` 里，是因为 handler 可能一次都不调用 `Receive`（服务端流、bidi 的纯发送场景）。`connecthttp` 的 `singleRequest` 同样是 transport 侧的控制位（`connecthttp/server_stream.go:122`）。

### 6.4 finalize

`finalize` 用 `sync.Once` 保证只发一次 `end`：

1. 若已被取消（收到 `cancel`、ctx 到期、keepalive 判定对端死亡）：不发 `end`；
2. 否则 `scrubHandlerError(err)`，与 `CallInfo.ResponseTrailer()` 一起序列化为 end-stream message；
3. 若尚未发送过响应头且 `CallInfo.ResponseHeader()` 非空，先发一条 `headers` 帧（`end` 只承载 trailer）；
4. 发布 `end`（payload 里带 `error` 与 `metadata`）；
5. 从实例池路由表移除该调用、停止 keepalive、取消 ctx、释放并发名额。

**panic**：dispatch goroutine 内 `recover`，映射为 `CodeInternal`，本地日志保留堆栈。NATS 回调没有 net/http 那样的兜底，不 recover 会直接崩进程。日志经由 `logPanic` 写往 `WithLogger` 的 `slog.Handler`，该调用在日志边界隔离自定义 `Handler` 的 panic（丢弃该条记录），使 handler panic 路径仍能走到 `finalize` 并返回固定 `Internal` / `"panic in server"`。

**清理兜底**：`cleanup`（删除池路由、注销 keepalive、取消调用 ctx）由 `cleanupOnce` 保证幂等；`serverStream.run()` 除正常路径由 `finalize` 调用外，还无条件 `defer s.cleanup()`，且其先于 `defer s.service.finish(s)` 执行。异常退出或日志 Handler panic 不会残留路由、keepalive 条目或调用 ctx，`finish` 随后移除活跃流并释放并发名额。

**scrub**：复制 `connecthttp/error.go:109` 的 `scrubHandlerError` 逻辑（约 20 行），后续可考虑向 core 提一个导出 helper：

- 本地 `*connect.Error`（`!IsRemote()`）：保留 code/message/details；
- remote error：`Internal` 且 message 为空；
- `context.Canceled` → `Canceled`；`context.DeadlineExceeded` / `os.ErrDeadlineExceeded` → `DeadlineExceeded`；
- 其他：`Unknown` 且 message 为空；
- 原始 error 一律用 `WithCause` 挂在新错误上，只留本地（cause 不上线）。

对称地，客户端从 `end` 解出的错误 MUST 调 `WithRemote()`（`connect.go:1068`），否则用户侧拦截器再次 scrub 时会把服务端错误当成本地 handler 错误，message 与 details 被抹掉。

### 6.5 优雅退出

`Service.Shutdown(ctx)`：

1. 退订所有 procedure 订阅与请求池订阅（新 open 会得到 503 → `Unavailable`）；池消失会唤醒 demux，把仍注册的调用全部以 `Unavailable` 结束；
2. 对活跃流发 `end` + `Unavailable`，并取消对应 handler ctx；
3. flush 一次，让 UNSUB 与 `end` 在返回前到达 NATS server（调用方随后关闭连接也不会丢）；
4. 等待所有 handler 返回；`ctx` 到期则提前返回 `ctx.Err()`；并发或重复调用共享同一次完成，已完成时即使 `ctx` 已取消也返回 nil；
5. 不主动关闭用户传入的 `*nats.Conn`（连接所有权归调用方）。

不做连接级的 drain 广播（即 gRPC 的 GOAWAY 类信号）：NATS 没有共享连接、没有流序，发布者也无法据此改变路由；`Unavailable` 就是唯一的重试信号。见 decisions.md ADR-020。

因此在滚动重启中：旧实例退出时，在途调用收到 `end` + `Unavailable`；客户端重试只要另一个同 queue group 实例已订阅同一 subject 就会成功，无需等待连接级信号或重连。

---

## 7. 双向流设计

### 7.1 全双工模型

bidi 复用两-subject 会话：`reqInbox` 与 `respInbox` 方向独立，客户端 `Send` 与服务端 `Send` 互不阻塞。`connecthttp` 对 bidi 有 HTTP/2 限制（`requireHTTP2`）；NATS 传输没有这个限制，bidi 与一元调用可以并发在同一条连接上。

| 方向 | subject | 唯一发布者 | 唯一订阅者 |
|---|---|---|---|
| C→S 数据 + C 侧控制（close-send/cancel/credit/ping） | `reqInbox` | 客户端 | 服务端 |
| S→C 数据 + S 侧控制（ready/headers/end/credit/ping） | `respInbox` | 服务端 | 客户端 |

生成代码完全不变：`PingService.CumSum` 的客户端/服务端 wrapper 只暴露 `SendHeaders/Send/CloseSend/Receive/Close` 与 `Receive/SendHeaders/Send`。

### 7.2 请求方向结束（`close-send`）

> **不变式**：`close-send` 只结束**请求方向**，不关闭 subject，也不停止 credit/ping。客户端在 `CloseSend` 之后仍然要为自己收到的服务端消息继续补 credit，否则服务端的 `Send` 会在窗口耗尽后永久阻塞。

- `close-send` 之后客户端不再发 `msg`，但继续发 `credit`/`ping`/`cancel`；
- 服务端收到 `close-send` 后 `Receive` 返回 `io.EOF`（先耗尽已入队请求），但仍可 `Send`；
- 服务端保留该调用的路由，直到 `finalize`；
- `close-send` 后再收到 `msg` 视为协议错误（`Internal`）；
- `ready` 之前不发布 `close-send`：它必须排队到 `ready` 之后（见 §4.2 的说明）。

### 7.3 服务端状态机（bidi）

| 状态 | 进入条件 | `Receive` | `Send` | 终止 |
|---|---|---|---|---|
| `starting` | open 解析、路由注册完成前 | 返回预取消息 | 不可（`ready` 未发） | 失败 → `end` |
| `active` | `ready` 已发 | 从 pending/通道取 | 受 credit 约束发布 | handler 返回 → `end` |
| `rx-closed` | 收到 `close-send` | 耗尽 pending 后 `io.EOF`（粘性） | **继续可用** | 同上 |
| `ended` | `finalize` | `io.EOF` 或终止错误 | 返回终止错误 | no-op |
| `canceled` | 收到 `cancel`/ctx | ctx 错误，丢弃 pending | ctx 错误 | 尽力发 `end`（通常无订阅者） |

### 7.4 credit 复用

bidi 的 credit 帧如果每条消息都单独发，会把消息数翻倍。规则：

1. 每个方向的 `Connect-Consumed` 是**累计值**，单调递增。
2. 任意出站帧（`msg`/`headers`/`close-send`/`credit`/`ping`）都可以携带它。接收方在 `parseFrame` 之后、按帧类型分派之前统一合并，因此搭在 `msg`/`end` 上的 credit 不会丢（ADR-026）。`window > 0` 时 `ping` MUST 携带当前累计值，即使该值此前已经告知过：接收方取 `max`，重复无副作用，而这是独立 `credit` 帧在网络上丢失后唯一不依赖业务流量的补带路径（ADR-037）。
3. `Receive` 弹出一条消息后 `recvTotal++`：
   - 若 `recvTotal - creditedTotal >= max(1, window/2)`，立即发独立 `credit`；
   - 否则标记 dirty，等下一次 `Send` 把它挂上去，然后更新 `creditedTotal`。
   - 两条路径都只在帧**发布成功**之后才推进 `creditedTotal`；发布失败保持 dirty，由后续帧或 `ping` 重新携带同一个累计值，不忙等重试。
4. 发送方判定：`sent - consumed < window`。
5. `window == 0`（不限）时不发 credit、也不挂 `Connect-Consumed`：对端永不阻塞，credit 只是噪声（protocol.md §8.3）。

效果：

- ping-pong 场景下，credit 完全搭在响应的 `msg` 上，不产生额外消息；
- 只收不发（或已 `close-send`）的场景下，每半个窗口补一次独立 credit，不会饿死对端；
- credit 帧单独丢失（没有数据丢失）不再导致永久停滞：失败或丢失的累计值会由下一帧或下一个 `ping` 重述；若同 channel 的数据也丢了，序号缺口仍会先触发 `DataLoss`。

**内存不变式**：接收侧 `pending` 容量 = `window`，channel 容量 = `window + controlSlack`。因为 `sent - consumed <= window`，且 credit 只在 `Receive` 弹出后推进，所以 reader 永远不需要阻塞在 pending 上，控制帧也不会被数据饿死。

### 7.5 死锁与背压

典型死锁：

```
客户端：循环 Send，不 Receive
服务端：循环 Send，不 Receive
```

两边都卡在 credit 上。双方进程都活着，keepalive 不会触发，最终只能等 ctx 超时。这是应用层死锁，gRPC/HTTP2 同样存在。

处理方式：

- 文档明确：**每个方向都必须有接收者；只发不收的 bidi handler 在窗口耗尽后必然阻塞**。
- 提供可选 `WithSendStallTimeout(d)`：`Send` 等待 credit 超过 d 且期间无任何消费，返回 `ResourceExhausted`（默认关闭）；两侧 `Send` 都生效，错误只终止该次 `Send`，流本身仍打开，由调用方决定 `Close` 或等待 ctx。
- 不要试图用“无限窗口”规避：那只是把死锁换成内存失控。

单向慢消费：

- 服务端慢：客户端的 `Send` 被 credit 挡住，不丢消息；
- 客户端慢：服务端的 `Send` 被挡住，服务端流式 handler 自然减速；
- 只有对端无视 credit 时才会触发 NATS 的 channel 满 → 丢消息 → `sub.Dropped() > 0` → `DataLoss`。

### 7.6 服务端没有 `CloseSend`

`connect.ServerStream` 没有 `CloseSend`，所以：

- 服务端不能表达“我已经发完了，但还想继续收”；
- 服务端结束输出 = handler 返回 = 整个 RPC 结束；
- 如果业务需要“单向结束”，只能在消息层表达（例如响应里带 `done` 字段），或把 RPC 拆成两条流。

这是 connect API 的约束，不是 NATS 传输的缺陷，文档里要写清楚。

### 7.7 终止竞态

handler 返回 → 发 `end` → 从实例池移除该调用的路由。客户端可能还有若干 `Send` 已经发布但服务端未读：

- 客户端 `Send` 在观察到 `end` 之前可能仍返回 `nil`；
- 这些消息会被静默丢弃（core NATS at-most-once）。

文档必须写明：**`Send` 返回 `nil` 只代表已交给 NATS，不代表对端已处理**；需要可靠投递请使用 JetStream 或应用层 ack。

### 7.8 与 HTTP 传输的差异

| 维度 | connecthttp | connectnats |
|---|---|---|
| bidi 前提 | HTTP/2 全双工 | 无额外前提，NATS 天然全双工 |
| 连接与多路复用 | 每条 RPC 一条 HTTP 请求/流，共享底层连接 | 每 RPC 两个 subject，所有 RPC 共享一条 NATS 连接 |
| 请求方向结束 | HTTP/2 END_STREAM（由 `CloseSend` 触发） | 显式 `close-send` 帧（同样由 `CloseSend` 触发） |
| 流控 | HTTP/2 字节窗口（连接级 + 流级） | 自建 credit 窗口（v1 按消息条数） |
| 背压单位 | 字节 | 消息条数（v1），字节窗口为扩展 |
| `Send` 返回时的保证 | 消息已写入请求体，受 HTTP/2 流控与缓冲影响，不等待对端读取 | 帧已交给 NATS（at-most-once），之前可能等待对端 credit，不等待对端读取 |
| 丢消息 | 连接错误（流被重置等） | 序号缺口 → `DataLoss` |
| 状态与 trailer | HTTP 状态 + trailer header / end-stream message | `end` 的 end-stream message（两者合一） |
| 编码协商 | `Content-Type` + `Connect-Content-Encoding`，可逐消息变化 | `open`/`ready` 各方向定一次，帧级 `Connect-Compressed` 标记 |
| Connect GET | 幂等调用可用 GET | 不支持，全部经 `open` 建立 |
| 取消传播 | 取消请求 context，传输层重置流 | `cancel` 帧 + 本地 context 取消 |
| 重试语义 | HTTP 层可按状态/连接错误重试 | 无传输层重试；由调用方按 `connect.Code` 决定 |
| 互操作 | Connect / gRPC / gRPC-Web 客户端可直接调用 | 只有 connectnats 客户端；HTTP 客户端不能直连，跨网关需翻译 metadata 与方法 subject |
| `CallInfo.Protocol` | `connect` / `grpc` / `grpcweb` | `nats`（`connectnats.ProtocolName`） |
| `CallInfo.PeerAddr` | 对端地址可用 | 空字符串：NATS 没有 HTTP 连接的对端概念 |
| `CallInfo.TransportInfo` / 客户端类型 | `connecthttp.*` | `*connectnats.ClientInfo` / `*connectnats.ServerInfo` |
| 用户 metadata 形状 | 裸 HTTP header | 请求侧 `Connect-Req-*`、响应侧 `Connect-Res-*`、trailer `Connect-Trailer-*` |
| 一元响应基数 | 客户端发现 0/多条响应 → `Unimplemented` | 0 条由服务端报 `Unimplemented`；多条时首条已发布，第二条 `Send` 返回 `io.EOF` |
| 并发闸门 | 无内置上限，由服务器/代理限流 | `WithMaxConcurrentCalls` 默认 1024，超限立即 `ResourceExhausted`，不排队 |
| 无订阅者 | 连接被拒绝或 HTTP 5xx | nats-server 的 `503` 状态消息映射为 `Unavailable` |

两者的共同契约是 connect 的 `ClientStream`/`ServerStream` 语义：`Send` 成功不代表对端已处理，`Receive` 读到 `io.EOF` 才释放资源，失败统一以 `*connect.Error` 暴露。差异集中在背压与可靠性边界：connecthttp 的背压来自 HTTP/2 字节窗口，connectnats 的背压来自消息条数 credit；core NATS 不重传，因此传输层只检测序号缺口并报 `DataLoss`，不保证重放。按 `CallInfo.Protocol`、`PeerAddr` 或 `TransportInfo` 分支的拦截器、指标和追踪必须显式处理上表的后三行，不能假设 HTTP 传输的字段形状。

---

## 8. 流控与保活

### 8.1 窗口

- `open` 带客户端接收窗口 `Connect-Window`；`ready` 带服务端接收窗口。
- 两侧窗口独立，允许非对称配置。
- 发送方维护 `sent` 与 `consumed`，仅当 `sent - consumed < window` 时才允许 `Send`，否则阻塞。
- 接收方每消费一条（`Receive` 从 pending 取走）就推进本地 `recvTotal`；按 protocol.md §8.3 的阈值发布 `Connect-Consumed`（累计值，单调、幂等，可挂在任意出站帧上）。
- 默认窗口 16；`WithWindow` 可调。

### 8.2 与 NATS pending 限制的关系

- channel 容量是硬边界，credit 是“让发送方主动配合”的软协议；
- 不依赖 `SetPendingLimits` 的默认值（chan sub 也受 pending 限制，但 channel 先满）；
- 每流 channel 容量 = `window + controlSlack`，避免 credit/ping 被数据挤掉导致误判。

### 8.3 保活与超时

- 默认 `WithKeepalive(30s, 90s)`：30s 无出帧则发 `ping`，90s 无入帧则判定对端死亡；
- 任一侧死亡（进程崩溃、网络断开且未重连）时，另一侧最多 90s 内释放 handler/流；
- `WithKeepalive(0, 0)` 关闭；
- 构造时校验 `timeout ≥ 2×interval`（ADR-034）：`WithKeepalive(30s, 31s)` 直接返回错误；默认 30/90 有 3× 余量。数字合法不等于余量合理，库只能拒绝明显不够的配置；
- 两个**默认关闭**的服务端上界，用来约束「对端活着但调用不结束」：`WithMaxCallDuration(d)` 把 handler ctx 收紧到 `min(客户端声明, d)`，到期走既有 `deadline_exceeded` 终帧；`WithStreamIdleTimeout(d)` 在 d 内没有任何进展时结束流并回 `deadline_exceeded`（消息为 `stream made no progress`）。进展指**任一方向的数据帧，或让发送窗口前进的 credit**（重复同一累计值的 credit 不算，否则对端可以用重复 credit 无限续命）：客户端发数据、客户端消费响应并推进 credit、服务端发响应都算，`ping` 不算。因此无限窗口（`WithWindow(0)`）下持续发数据的服务端流不会被误杀，而只发 `ping` 的流会被回收；反过来，无限窗口没有 credit 可观察，客户端既不消费也不发帧时 idle 无法察觉，要靠 `WithStreamMaxBytes` 的丢弃计数或保留有限窗口发现。两者只对 `Mount` 生效，`Transport` 忽略；`WithMaxCallDuration` 同时作用于一元调用（客户端没带超时也会套用），到期由一元侧 context watcher 发布 `deadline_exceeded` 状态，迟到的 `Send` 返回错误（ADR-102）；`WithStreamIdleTimeout` 只覆盖帧式流；
- 活动时间以**相对进程起点的 `time.Duration`**记录（`time.Since` 带单调读数），不用挂钟：系统时钟跳变不会把健康流判死，也不会把到期推迟几个小时；keepalive 堆条目在注销时释放对流的引用，`sendKeepalivePing` 用 `TryLock`，拿不到锁时返回 `errPingDeferred`、**不推进发送时钟**，循环在 `min(interval/4, 1s)`（下限 10ms）后重试，因此只接收、不主动出帧的流也不会被对端误判为失联；
- 以上只适用于**帧式流**。一元没有保活；客户端默认要求调用方自己带 deadline。需要硬约束时开 `WithUnaryDeadlineRequired()`（ADR-035，默认关闭）：`newUnaryCall` 在解析 subject 与占用名额之前检查 `ctx.Deadline()`，缺失返回 `InvalidArgument`；
- 用**一个共享的 keepalive 循环 + 最小堆**管理所有流的 deadline，不要每流起一个 ticker goroutine；循环随第一条流注册启动、随最后一条流注销退出；
- 客户端 deadline 由 `Connect-Timeout-Ms` 传给服务端；服务端用 `context.WithTimeout` 派生 handler ctx；客户端侧仍以自己的 ctx 为准；
- 终止原因决定是否发 `end`：deadline 到期由服务端发 `end`（`deadline_exceeded`），客户端则同时受本地 ctx 约束；对端保活判死、peer cancel、协议违规（丢帧/序号缺口/超窗）都是**中止**，不发任何终止帧。

### 8.4 重连

- nats.go 自动重连并恢复订阅；断线期间发布的消息可能丢失；
- 跨越重连的流若序号出现缺口 → `DataLoss`；若对端进程或流的订阅一并消失（服务端实例重启、客户端重连失败）→ 客户端在保活超时内以 `Unavailable` 终止，不挂起；
- 若只有 broker 重启、两端进程与流状态都在，且重连后没有序号缺口，流可以继续；`TestInflightStreamSurvivesBothSidesReconnect` 钉住这条，`TestStreamFailsAfterNATSRestart` / `TestCallsResumeAfterNATSRestart` 钉住对端消失与池化订阅恢复两种边界；
- `fault_test.go` 覆盖两个没有终止帧可等的故障：服务端在 `ready` 前消失（客户端只能靠保活超时得到 `Unavailable`），以及业务已提交后实例失联（调用方看到 `Unavailable`，不能据此判断业务是否执行）；
- `uncertainty_test.go` 覆盖一元没有保活的那一格：`TestUnaryLostResponseHonorsDeadline` 证明 deadline 到期即返回 `DeadlineExceeded`，`TestUnaryWithoutDeadlineBlocks` 证明没有 deadline 时 `Receive` 只等响应或 ctx、会一直阻塞到调用方取消。据此 v1 的规则是一元必须带 deadline，不加看门狗；
- `soak_test.go` 由 `CONNECTNATS_SOAK_DURATION` 开启，夜间跑 1 小时：四种 RPC 加传输层 churn；在截止前一个调用超时处停止发新调用，因此任何错误都判失败，并比对运行中的堆与 goroutine 增长；24 小时长稳在长驻机器上手动执行；
- route/leaf 与延迟/分区：2026-12-02 按「没有可用的外部 hub/leaf 环境」搁置；2026-12-11（ADR-071）把可单机复现的部分补进测试——进程内 leaf 跨节点（一元 + bidi）已进常规 CI（`TestLeafNodeCrossesInterestAndStreams`），至少 40ms RTT 与客户端侧断链由 `wan_test.go` 覆盖、nightly 的 `wan` job 用 `-race` 运行；route 切换（节点间链路断开/重连）、NATS 服务器之间的分区与真实跨机器 WAN 仍未覆盖。整机重启与滚动重试仍由上面的 `shutdown_test.go`/`reconnect_test.go` 保留等价证据；
- v1 不做断点续传；需要续传用 JetStream 或由应用重新开流。

### 8.5 窗口调优实测（M6-T11）

`transport_bench_test.go` 在进程内 NATS 上测量，服务端每次调用发 1000 条消息，两侧窗口相同；取 3 次运行的最小值（Windows/amd64，i7-13700F）。

| 窗口 | 服务端流耗时 | 吞吐 | 内存/调用 | 分配/调用 |
|---:|---:|---:|---:|---:|
| 1 | 119.8ms | 8.3k msgs/s | 3.78MB | 43.1k |
| 16（默认） | 15.7ms | 63.6k msgs/s | 2.16MB | 22.7k |
| 64 | 8.0ms | 124.7k msgs/s | 2.02MB | 20.6k |
| 0（不限） | 4.6ms | 218.2k msgs/s | 1.97MB | 19.8k |

一元调用的窗口对照（历史：帧式一元，每次调用 1 条消息；1.0 的单消息一元不使用窗口与 credit，此表仅用于对比池化前的成本）：

| 窗口 | 耗时 | 内存/调用 |
|---:|---:|---:|
| 1 | 215µs | 24.9KB |
| 16 | 258µs | 23.4KB |
| 64 | 218µs | 24.3KB |
| 0 | 298µs | 42.2KB |

结论：

- 小窗口的代价主要是 credit 往返：窗口 1 每条消息一次往返，吞吐只有窗口 64 的 1/15；窗口 16 借 `creditDue` 半窗阈值把往返压到约 1/8。
- 上表的一元是池化前的帧式形态，成本被 inbox 屏障（Q5a）主导，窗口差异落在噪声内；`WithWindow(0)` 会把订阅 channel 扩到 `readBuffer`（默认 1024），每次调用多约 18KB 内存。1.0 的单消息一元没有 `Connect-Window`，也不建立 per-call channel，因此这些数字不再适用于当前一元路径。
- 默认 16 是通用折中：内存有界、往返可接受。批量流式（生成大量响应）可提到 64；只有在可信内网、消费端确定跟得上时才用 0，否则溢出会按慢消费者判 `DataLoss`。部署时如何按方向选择窗口、重算预算与合批边界见 [production-deployment.md](production-deployment.md) §5.1。

### 8.6 分发路径的串行点（已知限制）

四种流型的 handler 都运行在每调用 goroutine 上，`Send` 也直接 publish，所以“同一个方法被串行执行”不是本库的模型。真正的串行点在消息交给 handler 之前，共有三处：

| 串行点 | 实现 | 覆盖的消息 |
|---|---|---|
| 每服务订阅回调 | `Mount` 每服务一条 `QueueSubscribe`（`server.go:192-206`）；nats.go 为每条异步订阅起一个 `waitForMsgs` goroutine 串行调用回调 | 所有 open 帧与单消息一元请求，每流/每调用一条 |
| 每实例请求池 demux | `Service.runPool` 单 goroutine 读 `poolFrames`，按 route token 查 `poolRoutes` 后投递（`server.go:300-343`） | 客户端→服务端的流式数据帧 |
| 每 Transport 响应池 demux | `Transport.runPool` 与 `dispatch`（`transport.go:236-279`） | 服务端→客户端的所有响应帧 |

- 订阅回调只做 header 解析、版本/codec/压缩/subject 校验与查表，随后 `go stream.run()` / `go call.run()`；handler 的耗时不占住订阅。流式的 open 只经过一次服务订阅，之后的数据帧不再走它。
- 两个池的 channel 容量是 `max(readBuffer, minPoolQueue)`。demux 跟不上时 nats.go 按慢消费者丢弃，随后由 `Dropped()` 判 `DataLoss`，不会静默积压。
- 一元响应和流式的 `Send` 都直接 publish，不经过池；它们共享的只有 nats.go 的连接写锁与同一条 TCP 连接。nats.go 的 `readLoop` 也是每连接一个，属于上游，不在本库的优化范围（除非改用多连接）。两者在流锁上的行为不同：一元路径在发布前解锁（ADR-041 的单响应守卫），帧式路径的 `Send` 则整段持 `mu`。nats.go 写缓冲是 32 KiB，通常 `PublishMsg` 只是往里追加；缓冲满或 socket 写不动时，写系统调用发生在调用方 goroutine，于是这条锁最多持到 `FlusherTimeout`（默认 1 分钟），同流的 `Receive`、`Close` 与指标快照都在等它，同一时刻到达的下一帧也停在 reader 的第一步（`late()` 要同一把锁）。`TestPublishHoldsStreamLockAcrossSocketWrite` 与 `TestStalledPublishStopsTheReader` 把窗口钉成数字（32 KiB 响应 + 400 ms 写超时：持锁 400 ms，并发 `Lock` 与 reader 各等约 350 ms），缩小它属于 1.1 候选，见 `code-review-tracker.md` §13.3 与 ADR-055/056。

现状（本机 loopback、进程内 broker，只用于回归对比）：24 并发一元约 7–8µs/op；已开流 bidi 单次往返约 85µs，两端各经过一次 demux。`BenchmarkBidiConcurrentStreams` 把饱和点测到了 32 条流：1/2/4/8/16/32 条分别约 11.7k / 19.5k / 28.0k / 39.5k / 57.2k / 82.5k `msgs/s`，曲线仍随并发上升；16 条流时 `Transport.runPool` 与 `Service.runPool` 合计约 2.1% CPU 样本，syscall 与进程内 broker 才是大头（ADR-070）。这个量级下三个串行点都不是瓶颈，**饱和点尚未在 64 条流（约 105k `msgs/s`）之前出现**，因此只登记方向，不把它记成已发生的问题。

触发条件（满足任一再评估分片，裁决见 `decisions.md`「分发串行点登记」）：

- 增加并发流后 QPS 不随空闲核增长，且 CPU profile 里 `runPool` 或服务订阅回调成为显著项；
- 池出现 `Dropped() > 0`（以 `DataLoss` 暴露），同时 handler 与 broker 都不忙；
- p99 随流数上升，但单流 RTT 不变（排队在 demux，不在网络）。

候选方向，按改动面排序：

1. 只调 `WithReadBuffer` 吸收突发。不改变单 goroutine 上限，先排除配置问题。
2. 按 stream token 前缀把池拆成 N 条订阅，例如 `<prefix>.<token>.<shard>*.req`。NATS 支持 token 内的前缀通配；同一流的 token 固定落一个分片，流内顺序不变。服务端 route token 与客户端 streamID 都由本库生成，分片键可控。代价是每实例订阅数 ×N，与 `max_subscriptions` 预算冲突，必须一起算。
3. 服务订阅按 procedure 哈希拆成 N 条。只有 open/一元请求量证明它才是瓶颈时才做；它把“每服务 1 条”变成“每服务 N 条”。
4. 退回每流订阅（Q5a/Q5b 之前）。订阅足迹随并发增长，已被否决，除非方向 2 不可行。

做任何分片前必须先有能测到饱和的基准（多流并发 + CPU profile），并保持：同流内顺序、取消路由、`Dropped`→`DataLoss` 语义、订阅数预算；`-race` 全绿。该基准已补（`BenchmarkBidiConcurrentStreams`，ADR-070）：32 条流内吞吐仍随并发增长，两个 demux 合计约 2.1% CPU 样本，因此暂不分片。

---

## 9. 错误处理

### 9.1 映射表

| 来源 | connect.Code |
|---|---|
| `nats.ErrNoResponders` / 503 状态帧 | `Unavailable` |
| `nats.ErrMaxPayload` | `ResourceExhausted` |
| `nats.ErrHeadersNotSupported` | `Unimplemented`（部署/版本问题） |
| `nats.ErrConnectionClosed` / `ErrConnectionDraining` / 重连缓冲溢出 | `Unavailable` |
| `sub.Dropped() > 0` 或 `Connect-Seq` 缺口 | `DataLoss` |
| 帧格式错误、缺必需 header、`Connect-Compressed` 与编码矛盾、metadata 方向串台 | `Internal` |
| `Connect-Protocol-Version` 缺失或不可解析 | `InvalidArgument`（与 connect 一致） |
| `Connect-Protocol-Version` 不是本实现支持的版本 | `Unimplemented`（NATS 无法做内容协商降级） |
| 未知 codec | `Unimplemented` |
| 不支持的 `Connect-Content-Encoding` / `Connect-Accept-Encoding` | `Unimplemented` |
| `end` 的 `error.code` 未知 | `Unknown`，保留 message/details |
| 非法 header（含 CR/LF、非法 subject） | `InvalidArgument` |
| 客户端 ctx 取消 | `Canceled`（本地） |
| 客户端 deadline | `DeadlineExceeded`（本地） |
| 服务端 deadline（handler 看到） | `DeadlineExceeded` |
| handler 普通 error | `Unknown`，空 message |
| handler remote error | `Internal`，空 message |
| handler 未 `Send` 任何响应（一元） | `Unimplemented`（`unary stream has zero messages`，与 connecthttp 的客户端判定一致） |
| handler 发送多条响应（一元） | 首条已发布，第二条 `Send` 返回 `io.EOF`；单消息形态无法回写 cardinality 错误 |
| handler `*connect.Error` | 原样 |
| server 并发超限 | `ResourceExhausted` |
| `end` 序列化超过 `max_payload` | 按 protocol.md §7.2 两步降级：先丢 details，仍超限则去 metadata 与 message 并保留原 code；首次发布仍报 `ErrMaxPayload` 时用 code-only 载荷再试一次 |
| 请求被拒绝（协议校验/预算/并发/关停/未知方法） | `rejectUnary` 发一条状态；首次发布报 `ErrMaxPayload` 时用 code-only header 与正文重试一次，保留 code、丢弃 message 与 details |
| 客户端消失/keepalive 超时 | 服务端本地 `Canceled`，无需回帧 |

### 9.2 终止载荷

`end` 的 payload 就是 connect 的 end-stream message：`{"error": {...}, "metadata": {...}}`。规范见 [protocol.md](protocol.md) §7。超限时的降级顺序（先丢 `details`，再去 `metadata`/`message`、保留原 code）与发布失败后的 code-only 重试也在那里定义，实现不得自行发挥。

### 9.3 客户端错误标记

客户端从 `end` 解码出的错误一律标记 `WithRemote()`，避免下游把远端错误当成本地 handler 的结论再次转发（与 connect 的约定一致）。

---

## 10. 语义对齐清单

> 下表按**帧式流**的 connect 契约逐条对齐。单消息一元只在两处有差异：没有「首个 `Send`/`Receive` 开流」与 header 帧，请求 header 随唯一请求消息发出；`ResponseHeader`/`ResponseTrailer` 直接来自唯一响应消息。一元 handler 未发送或多发响应的服务端行为见 §9.1 的两行（`Unimplemented` / 第二条 `Send` 返回 `io.EOF`）。

| 语义 | 实现 |
|---|---|
| `Send` 在服务端结束后返回 `io.EOF` | reader 收到 `end` 时置 terminal 并唤醒 `Send` |
| `Receive` 读到 `io.EOF` 释放资源 | `end` 时移除池路由、停 keepalive、释放 pending |
| 首个 `Send` **或** `Receive` 都会 flush 请求头并开流 | `new` 状态的两个入口都调用 `publishOpen` |
| 终止错误 sticky | `endErr` 只写一次，后续 `Receive` 返回同一错误 |
| `Close` 幂等、可并发于 `Receive` | `sync.Once` + `cancel()` 先于移除池路由 |
| `SendHeaders` 幂等，且 header 在 flush 后冻结 | `opened` 标志 + 发布前快照 header |
| header 只在首帧发送一次 | `headersSent` 标志 |
| `CallInfo.ResponseHeader` 在首帧后可用，且此后不再变更 | `ready`/首个 `msg`/首个 `msg` 之前的 `headers` 时写入；首个 `msg` 后封住，晚到的元数据 → `Internal` |
| `CallInfo.ResponseTrailer` 在 EOF 时可用 | `end` 的 `metadata` 在 `Receive` 返回 `io.EOF` **之前**写入 |
| `CallInfo.Codec` / `RequestEncoding` / `ResponseEncoding` | 反映 `open`/`ready` 的协商结果，`identity` 也显式写入 |
| `SendStats`/`ReceiveStats` | marshal/unmarshal 前后记录未压缩/压缩大小 |
| `CallInfo.Protocol` | `"nats"` |
| `CallInfo` 的来源 | 客户端：`connect.CallInfoForClientContext(ctx)`；服务端：传输层构造后作为 `Server.Call(ctx, procedure, info, stream)` 的参数传入（`connect.go:348`） |
| `CallInfo.PeerAddr` | 空（NATS 不暴露发布者地址），细节放 `TransportInfo` |
| unary 0/2 条消息 | 客户端与服务端各自做基数校验，错误文案与 `connecthttp` 一致 |
| handler panic | recover → `Internal`，message 不含 panic 值 |
| remote error 不转发 | `scrubHandlerError`；客户端从 `end` 解出的错误 `WithRemote()` |
| 拦截器/otelconnect | 全部通过 `CallInfo` 的 header 工作，无需感知 NATS |

---

## 11. 可观测性

```go
type ClientInfo struct {
    StreamID        string
    RequestSubject  string
    ResponseSubject string
    ServerURL       string
}

type ServerInfo struct {
    StreamID        string
    Subject         string
    RequestSubject  string
    ResponseSubject string
    QueueGroup      string
}

func ClientInfoForContext(ctx context.Context) (*ClientInfo, bool)
func ServerInfoForContext(ctx context.Context) (*ServerInfo, bool)
```

- 与 `connecthttp.ClientInfo/ServerInfo` 的用法一致，放在 `CallInfo.TransportInfo`；
- 值在流打开（客户端）或 `open` 派发（服务端）时一次性写入，之后不再变化，因此无需加锁；客户端若要在调用返回后读取，先用 `connect.NewClientContext` 把 `CallInfo` 附着到 ctx（与 `connecthttp` 相同的模式）；
- 对端地址与身份不可得：NATS 不暴露发布者地址，`CallInfo.PeerAddr` 留空，`ServerURL` 是打开时的连接 URL（密码已脱敏，重连后可能不再是当前服务器），跨端关联靠 `StreamID`；
- 两个查找函数在非本侧上下文返回 `(nil, false)`，不会 panic。

日志是显式开关：默认 `logger` 为 `nil`，库不输出任何日志；`WithLogger(*slog.Logger)` 打开后只记录**协议异常**、**handler panic** 与**流建立失败**（如订阅失败），不记录正常路径，也不记录取消、deadline、连接关闭这类预期结果（滚动重启时 `Unavailable` 不会刷屏）。字段固定为 `stream`（`Connect-Stream`，帧不可信时为空）、`procedure`、`subject`（`open` subject）以及 `code`+`error`；panic 记录改为 `panic`+`stack`。panic 仍然只向对端返回 `Internal`，panic 值不会上线。库内日志统一经 `options.logWarn`/`options.logError` 调用 `slog.Logger`，在边界 `recover` 自定义 `slog.Handler` 的 panic（该条记录被丢弃），因此慢/崩溃的 handler 不会逃逸到 NATS 回调、流 goroutine 或清理路径，调用仍以固定 `Internal` 结束。
- 传输层不主动注入 trace header，交给 `otelconnect` 拦截器；
- 建议在流式 `open` 上记录 `Connect-Stream`，一元则记录请求 header 里的 `Connect-Stream`；所有服务端日志带上它。

指标走显式回调，零值（默认）即关闭：

```go
type StreamMetrics struct {
    StreamID      string
    Procedure     string
    StreamType    connect.StreamType
    Server        bool // true = Service 侧，false = Transport 侧
    Subscriptions int  // 本侧当前订阅数：Transport 恒为 1；Service 为 1 + 2S（每服务一条方法订阅 + 一条 _cancel.>），启用 $SRV 再 +1
    // StreamStarted 只带 StartedAt；StreamEnded 补齐其余时间字段
    StartedAt   time.Time
    Duration    time.Duration
    OpenLatency time.Duration // ready 完成前结束则为 0
    SendWait    time.Duration // 仅累计 Send 等待对端窗口的时间
    // 仅 StreamEnded 有意义
    DroppedMessages  int  // 本流有界队列溢出丢弃的帧数
    ProtocolErrors   int  // 本地帧/header/状态违规次数
    PublishFailures  int  // 服务端终态发布失败尝试次数（仅 StreamEnded；客户端与 StreamStarted 恒为 0）
    ReconnectFailure bool // 以 Unavailable 结束且当时连接仍在重连
    PendingMessages  int
    PendingBytes     int
    UnaryStage       UnaryStage // 仅客户端单消息一元调用；其余为零值
}

// UnaryStage 是客户端单消息一元调用已到达的最远阶段。
type UnaryStage uint8

const (
    UnaryStageNone      UnaryStage = iota // 零值：回调不对应客户端单消息一元调用
    UnaryStageCreated                     // 调用已创建，请求未进入本地连接发送缓冲
    UnaryStageSent                        // 请求已被本地连接接收，服务端是否收到未知
    UnaryStageResponded                   // 响应已到达客户端，可能携带服务端错误
)

type Metrics struct {
    StreamStarted func(StreamMetrics)
    StreamReady   func(StreamMetrics, time.Duration) // ready 握手完成时各侧一次
    StreamEnded   func(StreamMetrics, *connect.Error) // nil = 正常结束
    CreditBlocked func(StreamMetrics)
}

func WithMetrics(Metrics) Option
```

- `StreamStarted`/`StreamReady`/`StreamEnded` 的顺序固定为 Started → Ready → Ended，两侧各一次并共享同一个 `StreamID`；活跃流数即 Started 与 Ended 之差，流持续时间取 `StartedAt`/`Duration`，无需额外字段；单消息一元没有握手，只发 `StreamStarted` 与 `StreamEnded`，不发 `StreamReady`；
- `StreamReady` 只在握手完成时触发：客户端接受 `ready`、服务端成功发出 `ready`；未完成握手就结束的流没有该回调，其 `StreamEnded.OpenLatency` 为 0。回调携带的延迟与 `StreamEnded.OpenLatency` 是同一个值；
- `SendWait` 只统计 `Send` 因对端窗口满而阻塞的时间，等 `ready` 不算；它与 `CreditBlocked` 描述同一次等待，前者是累计时长，后者是事件；
- `DroppedMessages` 只统计本流有界队列溢出的帧；池级 `sub.Dropped()` 无法归属到单个流，因此池丢帧体现为终止码 `DataLoss`，不进入该字段；
- `ProtocolErrors` 只统计本地帧、header 或状态校验失败（`Internal`/`InvalidArgument`/`Unimplemented`/`ResourceExhausted`）。`DataLoss` 不计入：它既可能来自本流溢出，也可能来自池/网络丢帧，而序号缺口无法与后者区分；handler 业务错误、取消、deadline、连接关闭同样不计；
- `PublishFailures` 只在服务端 `StreamEnded` 有意义，统计该调用**失败的终态发布尝试次数**（不是失败的帧）：帧流统计 `headers` 与 `end` 控制帧，单消息一元统计唯一的 `status` 响应；一次发布尝试（含单次 `ErrMaxPayload` 降级重试后仍失败）只计 1。同一 `end` 帧在 `abortWith`/`timeout`/`keepaliveIdleExpired` 中发布失败后由 `finalize` 重试，再次失败会再计 1，因此帧流单次调用最多 3（`headers` 1 次 + `end` 最多 2 次），一元最多 1；`finalize` 作出终态决定后迟到的终止路径不再发布或计数，一元 `cleanup` 只等待状态发布尝试与计数、不等失败日志落盘；`StreamStarted` 与客户端回调恒为 0。`duplicateResponses` 与 `lateFrames` 仍不暴露（前者是防御性计数，后者属于池级、无法归属到单流）；
- `ReconnectFailure` 按失败调用数计，不按重连次数计：仅当终止码为 `Unavailable` 且流释放时 `nats.Conn.IsReconnecting()` 为真；重连已完成之后才失败的调用不计入；
- `Subscriptions` 与 `Transport.SubscriptionCount()`/`Service.SubscriptionCount()` 一致：Transport 恒为 1（关闭后 0）；Service 为 `1 + 2S`（请求 inbox 池 1 + 每服务一条方法订阅与一条 `_cancel.>`），启用 `$SRV` 为 `2S+2`，`Shutdown` 后 0，与并发无关；
- `StreamEnded` 的 `*connect.Error` 为 `nil` 表示正常结束，否则用 `connect.CodeOf` 分桶终止码；
- `PendingMessages`/`PendingBytes` 只在 `StreamEnded` 有意义：报告流结束时仍未交给应用的消息数与线上 payload 字节（压缩后、不含 header）；`StreamStarted` 恒为 0，正常排空的流也为 0；
- `UnaryStage` 只在客户端单消息一元调用的 `StreamEnded` 中有意义，`StreamStarted` 与其他回调为 `UnaryStageNone`：`Created` 表示调用已创建但请求未进入本地连接发送缓冲，`Sent` 表示 `PublishMsg` 已把请求交给 nats.go 的写缓冲（不是对端确认，故没有也不会有 `Published`），`Responded` 表示响应已到达客户端（可能携带服务端错误，最终结果看终止码）。服务端回调、帧式流与非一元调用恒为 `UnaryStageNone`。它只做诊断，不改变 `DeadlineExceeded` 与 `Unavailable` 的判定；
- `CreditBlocked` 只在 `Send` 真正因对端窗口满而阻塞时触发，等待 `ready` 不算；回调在该 `Send` 返回前执行，但已在流锁之外；
- 回调从流 goroutine 调用、可能并发，且**不在流锁内**，因此可以安全调用该流的 `Close`；仍必须快速、不可阻塞、不可调用会等待同一流进展的方法（如 `Receive`）；
- 所有字段都是固定枚举或数值，不含 request ID、用户 ID 等高基数标签；`metrics_test.go`、`metrics_pending_test.go`、`metrics_timing_test.go`、`metrics_failure_test.go`、`metrics_publish_test.go` 覆盖成对与顺序、终止码传播、两侧 credit 阻塞、时序、一元阶段、丢弃/协议/重连分类、发布失败与订阅数。

---

## 12. 安全与运维

### 12.1 subject 校验（必须）

服务端收到帧式 `open` 后必须校验（完整 13 步顺序见 [protocol.md](protocol.md) §11，subject 细则见 §2.3）：

- `msg.Reply`（respInbox）必须以配置的 inbox 前缀开头；
- 不得包含 `*`、`>`、空白、`/`，不得以 `.` 结尾；
- 配置的 `inboxPrefix` 同样不得含 `/`，在 `Mount`/`NewTransport` 构造期即拒绝：前缀会拼进每个 inbox，放宽到调用期只会让每次调用都失败；
- 去掉 inbox 前缀后至少要有 3 个非空 token（`<transport>.<stream>.resp`），且最后一个 token 为 `resp`；
- `open` 里的 `Connect-Request-Subject` 不参与校验，1.0 直接忽略（一元没有这个 header）；
- 服务端生成的 `reqInbox` 形如 `<inboxPrefix>.<instanceToken>.<routeToken>.req`，必然无通配符，且与 `respInbox` 不同；
- 客户端收到 `ready` 后用自己配置的 `inboxPrefix` 对 `Connect-Request-Subject` 做与 `validateInbox` 同构的校验（前缀内、无通配符/空白、`<pool>.<stream>.req` 至少 3 个非空 token），失败即 `Internal`；因此两端必须配置相同前缀。

否则恶意客户端可以让服务端向 `$SYS.>` 发布。历史：v0.1 还能让服务端订阅 `>`；1.0 的请求 inbox 由服务端自己生成，这个注入面已被移除。

以上校验都在 `dispatch` 注册路由之前完成；`security_test.go` 覆盖 `>`、`*`、`$SYS.>`、错误前缀、token 数不足、空 token、方向错误与结尾点，并断言被注入 `Connect-Request-Subject` 的调用仍按服务端分配的路由正常完成、且不增加服务端订阅。respInbox 非法时没有可回复的安全 subject，因此服务端保持静默（`TestServerInjectedReplyInboxIsSilent`）。

单消息一元没有 `open`，校验的是请求消息本身：`Connect-Procedure` 必须与 method subject 的正向计算结果一致，`Connect-Stream-Type` 必须是 `unary`，`Reply` 必须是合法的 `respInbox`。一元不涉及 `reqInbox`，因此没有「客户端选择服务端路由」这一注入面。

### 12.2 权限

**帧式流**有两条 inbox：`reqInbox`（C→S，1.0 由服务端分配）与 `respInbox`（S→C，客户端分配）。两侧都需要 inbox 空间的**双向**权限，而不只是订阅或发布一侧：

| 主体 | publish | subscribe |
|---|---|---|
| 客户端 | `<prefix>.>`（`open` 与一元请求）、`<inboxPrefix>.>`（发往服务端分配的 `reqInbox`，仅流式） | `<inboxPrefix>.>`（自己的 `respInbox` 池） |
| 服务端 | `<inboxPrefix>.>`（客户端的 `respInbox`） | `<prefix>.>`（`open` 与一元请求）、`<inboxPrefix>.>`（自己的请求池 `<inboxPrefix>.<instanceToken>.*.req`） |

> 只给「客户端 subscribe / 服务端 publish」是错的：流式调用里客户端的 `close-send`/`credit`/`cancel` 会发往服务端分配的 `reqInbox`，服务端必须能接收。
>
> 1.0 流式的请求 inbox 不再由客户端选择，因此客户端凭据必须显式允许向 `<inboxPrefix>.>` 发布；`allow_responses` 只对本端收到的请求授予「回给该 Reply」的权限，覆盖不到服务端自己生成的请求 subject。
>
> 单消息一元只有 respInbox：客户端 publish 方法 subject、subscribe 自己的 `respInbox`；服务端 subscribe 方法 subject、publish 到 `respInbox`。若服务端用 `allow_responses`，这一条响应正好落在「回给该 Reply」的授权范围内；否则需要显式 `publish: <inboxPrefix>.>`。

若部署能保证**帧式流**的 token 结构固定（本仓库两侧都是 4 个非空 token：`<inboxPrefix>.<owner>.<stream>.{req,resp}`），可以按方向收窄：

- 客户端 `publish: <inboxPrefix>.*.*.req`、`subscribe: <inboxPrefix>.*.*.resp`；
- 服务端 `subscribe: <inboxPrefix>.*.*.req`、`publish: <inboxPrefix>.*.*.resp`。

注意 `validateInbox` 要求前缀之后**至少** 3 个非空 token（`<pool>.<stream>.<dir>`），所以收窄 ACL 隐含「inbox 恰好 4 个非空 token」的假设；若 `inboxPrefix` 自身含 `.` 或允许自研客户端生成更深的 subject，应先改用上面的宽松规则，否则会被 ACL 拒绝。客户端也用同一前缀校验 `ready` 的 `reqInbox`，因此两侧前缀必须一致。

- 若使用 `allow_responses`，注意默认 **每个请求只允许 1 条响应**，服务端流/双向流会失败；需要把 `max` 调大。1.0 流式还需要给客户端显式 `publish: <inboxPrefix>.>`（或收窄后的请求子树），因为后续帧不再是对 `open` 的响应；一元不需要这一项（它的响应就是对请求 Reply 的回复）；
- TLS、账号、NKey/JWT 全部由 NATS 连接层负责；传输层不重复造鉴权。

能同步发现的拒绝只有订阅：`Mount` 与 `NewTransport` 在 flush 后比对 `Conn.LastError()`，被拒绝的请求池、响应池、方法 subject 与 `$SRV.>` 都返回 `PermissionDenied`，不会返回一个收不到调用的服务（`acl_test.go` 的三类用例）。

发布权限的拒绝无法同步发现：nats.go 的 `Publish` 不返回服务端的 `-ERR`，连接看起来正常，调用方只在 deadline 到期时看到 `DeadlineExceeded`。因此「`Mount` 成功」不等于权限配好；部署后必须跑一次真实调用。

micro 适配器除 `$SRV.>` 订阅外，还需要能发布到监控方的 reply inbox（通常是 `_INBOX.>`，或在用户配置里用 `allow_responses`），否则 `$SRV.PING` 无响应。

### 12.3 资源边界

- `WithMaxConcurrentCalls`：同时限制服务端并发处理数与客户端活跃调用数（帧式流与单消息一元共用同一名额），默认 1024，`0` = 不限；超限立即返回 `ResourceExhausted`，客户端在注册路由前失败；预算开启时最坏内存 ≈ `streamMaxBytes × maxConcurrent`；
- `WithReadMaxBytes`/`WithSendMaxBytes`：单消息上限。接收上限默认 4 MiB，与 connect 的 HTTP 传输一致，按解压后大小判断；发送上限默认 0（交给 NATS 的 `max_payload`），按上线字节判断（压缩后）。超限返回 `ResourceExhausted`。**有效接收上限 = `min(WithReadMaxBytes, conn.MaxPayload())`**：`max_payload` 更小时消息在对端发布前就被拒，本库的上限不会生效；此时 `NewTransport`/`Mount` 在配置了 logger 的情况下打一条 WARN，但不失败（服务端设置可能正要调整）；
- `WithStreamMaxBytes`：每流**未消费**消息的 payload 字节上限（压缩后、不含 header），默认 0（关闭）；超限 `ResourceExhausted` 并停止读取。默认窗口 16 × 4 MiB 已给出约 64 MiB 上界，显式设置更小的值会在正常流控下失败；`WithWindow(0)` 时必须显式设置，否则配置校验失败；
- `WithHeaderMaxBytes`：单帧 header 总字节（key 与 value 长度之和）上限，默认 64 KiB，`0` 关闭；服务端在 `open`、一元请求与后续请求帧上判定，客户端在响应帧与一元响应上判定，超限 `ResourceExhausted`。累计响应元数据（`Connect-Res-*`）共用同一预算：`ready` 按解码后的 key 计（不含协议前缀），后续 `headers`/`msg` 帧按线格式 key 计（含前缀）。trailer 在 `end` 的 payload 里，不受此预算限制；
- 每流 pending 队列以消息窗口为上界：`WithWindow × 有效接收上限`；`WithWindow(0)` 时以 `WithStreamMaxBytes` 为唯一上界；单消息一元不建 pending 队列（响应最多一条，直接存放），因此不受这条公式约束；服务端总量上界 ≈ `WithMaxConcurrentCalls × 每流上界`，默认 1024 × 16 MiB（服务端 `max_payload` 仍为 1 MiB 时）是**上界而非常态**，实际占用由发送与消费速率决定。队列条目本身（`streamMessage` 约 32 B）不计入 `WithStreamMaxBytes`，该预算只算 payload 字节；`WithWindow(0)` 配极小消息时条目开销会明显大于 payload，评估内存要把两者相加。队列排空后底层数组超过 1024 槽即丢弃，否则保留复用（ADR-075）；
- 大消息（> `max_payload`）在 v1 明确拒绝：nats.go 在写连接前按 `len(data)+len(headers)` 预检并返回 `ErrMaxPayload`，传输层映射为 `ResourceExhausted`（两侧 `Send` 相同）；`end` 帧超限时按「去 details → 去 metadata/message、保留原 code」降级。

### 12.4 语义声明

必须在包文档显著位置说明：**core NATS 模式是 at-most-once**。进程、网络或订阅故障都可能丢消息，接收侧以 `DataLoss` 暴露序号缺口；需要 at-least-once 时使用 JetStream 模式或应用层幂等键。

传输层没有任何信号能证明「业务未执行」：

- `Unavailable`/`Canceled`/`DataLoss` 都可能是「handler 已提交、响应丢失」；
- `StreamID` 只用于日志关联，跨重试不稳定；
- 传输层不自动重试，也不提供「可安全重试」标志；重试策略属于调用方或拦截器，与 connect 的 `IdempotencyLevel` 分工一致。

六阶段语义表与操作规则见 [README §结果不确定性与重试](../README.md#结果不确定性与重试)。

---

## 13. 扩展方向

1. **chunk 帧**：`Connect-Msg-Id`、`Connect-Chunk-Index`、`Connect-Chunk-Count`，接收侧按 `readMaxBytes` 重组；用于突破 `max_payload`。
2. **JetStream 模式**：
   - 只把 C→S 方向持久化（unary、客户端流、可恢复上传）；
   - 用 `Connect-Stream` + `Connect-Seq` 做去重窗口；
   - 增加 `Connect-Resume-From` 与 `ack` 帧（新增帧属于破坏性变更，需提升 `Connect-Protocol-Version`，见 protocol.md §13）；
   - 代价是每流 consumer、清理策略（max age）与吞吐下降，建议独立开关。
3. **单连接多路复用**：客户端响应池与服务端请求池均已完成（ADR-028 / ADR-029）；进一步可按客户端前缀缓存服务端路由，但需要额外的“前缀注册”握手，收益仅是省去每实例一条通配订阅。
4. **NATS micro 发现**：自 1.0.0 起提供 `WithMicroDiscovery`（默认关闭），只发布 `$SRV` 元数据与可映射统计，供监控/发现，不参与数据面。发布名默认由 service token 按点换横线得到（`acme.files.v1.FileService` → `acme-files-v1-FileService`），`MicroServiceInfo.Name` 可覆写；重名在 `Mount` 时报错。
5. **字节窗口**：以字节计的 credit/背压尚未实现；当前的 `WithStreamMaxBytes` 只是接收缓冲的本地上界（design.md §12.3），不是端到端流控。

---

## 14. API

```go
package connectnats

// 客户端
const ProtocolName = "nats"
func NewTransport(conn *nats.Conn, options ...Option) (*Transport, error)
func (t *Transport) NewClientStream(ctx context.Context, spec connect.Spec) (connect.ClientStream, error)
func (t *Transport) Close() error
func (t *Transport) Shutdown(ctx context.Context) error

// 服务端
func Mount(conn *nats.Conn, server *connect.Server, options ...Option) (*Service, error)
func (s *Service) Shutdown(ctx context.Context) error

// 可观测性
type ClientInfo struct{ ... }
type ServerInfo struct{ ... }
func ClientInfoForContext(ctx context.Context) (*ClientInfo, bool)
func ServerInfoForContext(ctx context.Context) (*ServerInfo, bool)

// 指标
type StreamMetrics struct{ ... }
type Metrics struct{ ... }

// 选项
type Option interface{ apply(*options) }
func WithSubjectPrefix(string) Option
func WithInboxPrefix(string) Option
func WithQueueGroup(string) Option
func WithCodecs(...connect.Codec) Option
func WithCompressors(...connect.Compressor) Option
func WithSendCodec(string) Option
func WithSendCompression(string) Option
func WithCompressMinBytes(int) Option
func WithReadMaxBytes(int) Option
func WithSendMaxBytes(int) Option
func WithHeaderMaxBytes(int) Option
func WithStreamMaxBytes(int) Option
func WithWindow(int) Option
func WithReadBuffer(int) Option
func WithKeepalive(interval, timeout time.Duration) Option
func WithMaxCallDuration(time.Duration) Option
func WithStreamIdleTimeout(time.Duration) Option
func WithMaxConcurrentCalls(int) Option
func WithUnaryDeadlineRequired() Option
func WithSendStallTimeout(time.Duration) Option
func WithLogger(*slog.Logger) Option
func WithMetrics(Metrics) Option
func WithMicroDiscovery(MicroConfig) Option
```

设计取舍：

- `NewTransport` 返回具体类型 `*Transport, error`（而不是接口），便于类型断言与后续扩展；它满足 `connect.Transport`。`*nats.Conn` 的生命周期由调用方持有；`Transport` 自己的池订阅、在飞流与 keepalive 条目由 `Close`/`Shutdown` 释放（ADR-027，supersede ADR-022 第 2、3 条）。
- `Option` 与 `connecthttp` 一样，客户端/服务端共用一套，另一侧忽略不相关项。
- 服务端不接管 `*nats.Conn` 的生命周期。

---

## 15. 测试策略

### 15.1 分层

| 层 | 内容 | 依赖 |
|---|---|---|
| 单元 | 帧编解码、header 映射、subject 映射/校验、状态载荷、credit、序号 | 无 NATS |
| 集成 | 进程内 NATS（`nats-server/v2/test`），四种 RPC、错误、deadline、取消、慢消费者 | 本地 nats-server |
| 契约 | 同一套用例分别跑 `connectinprocess` 与 `connectnats` | connect core |
| 故障注入 | 重连、订阅被拒、慢消费者、panic、非法帧 | nats-server |
| 基准 | unary QPS、单流吞吐、ping-pong 延迟、窗口影响 | nats-server |

`conformance_test.go` 覆盖：unary 的 `io.EOF`、带 details 的错误、请求/响应 header 与 trailer、server-streaming、client-streaming 与 bidi；每个用例分别在 `connectinprocess` 与 `connectnats` 上执行，结果必须一致。

### 15.2 测试矩阵

见 [development-plan.md](development-plan.md) 的“测试矩阵”一节（M0–M7 中逐项列出）。

### 15.3 不做什么

- 不做跨协议版本线兼容：0.x 与 1.0.0 不互通，版本不符以 `Unimplemented` 快速失败（`TestServerEarlyTermination` 的 `unsupported protocol version` 子用例）。
- 不承诺 at-least-once 场景下的“无丢失”测试；对应用 `DataLoss` 的检测与暴露。

### 15.4 发布基线（M8-T3）

`go test -run '^$' -bench 'BenchmarkUnary$|BenchmarkBidiPingPong$|BenchmarkServerStreamWindow' -count=3`，取三次最小值。进程内 NATS，Windows/amd64，i7-13700F；数字只用于回归对比，不是跨机器承诺。

| 场景 | 耗时 | 吞吐 | 内存/次 | 分配/次 |
|---|---:|---:|---:|---:|
| 一元（单并发） | 196µs | ~5.1k QPS | 22.9KB | 263 |
| bidi ping-pong（已开流） | 130µs | ~7.7k RTT/s | 3.55KB | 50 |
| 服务端流 1000 条，window=16 | 13.1ms | 76k msgs/s | 2.13MB | 22.3k |
| 服务端流 1000 条，window=64 | 7.09ms | 141k msgs/s | 2.01MB | 20.3k |
| 服务端流 1000 条，window=0 | 3.93ms | 254k msgs/s | 1.98MB | 19.7k |

上表是池化前的基线：当时一元调用的主要成本是每流的 inbox 屏障（订阅 + flush），bidi ping-pong 只包含已开流的一次往返，因此两者相差约 60µs。Q5a/Q5b 之后两侧都不再为单个调用建立订阅：对帧式流，这个差值缩小到一次路由注册与 `ready` 往返；一元是单消息，没有 `ready`，只剩一次路由注册与一条请求/响应（见 ADR-028 / ADR-029 的基准）。

---

## 16. 风险

| 风险 | 影响 | 缓解 |
|---|---|---|
| core NATS at-most-once | 故障时丢消息 | 序号检测 + `DataLoss`；文档明示；JetStream 扩展 |
| 无端到端流控（若实现错误） | 慢消费者丢消息/内存膨胀 | credit + channel 容量 + `Dropped()` 检测 |
| per-stream 订阅成本 | 池化前每个调用多一次 SUB/UNSUB 与一次 flush 屏障（本机 ~31µs，跨 route 时为 1 RTT） | 已由 Q5a（客户端响应池）与 Q5b（服务端请求池）消除，订阅足迹与并发无关（ADR-028 / ADR-029） |
| 分发路径单 goroutine | 单实例吞吐上限由每服务回调与每实例池 demux 决定；handler 本身不串行 | 已登记 §8.6；按实测触发分片，v1 不预做 |
| `allow_responses` 默认只允许 1 条响应 | 流式部署失败 | 文档 + 启动时检测/告警（可选） |
| `ServerStream` 没有 `CloseSend` | 某些 bidi 业务无法表达“先停止发送、继续接收” | 文档说明；消息层表达或拆流 |
| 重连导致流中断 | 长连接 bidi 不可用 | 明确 v1 不支持续传；应用重开流 |
| 大消息超过 1 MiB | 调用失败 | `ResourceExhausted` + 文档；chunk 扩展 |
| `nats.Header` 大小写敏感 | metadata 丢失/重复 | 统一 canonicalize + 测试 |
| 服务端被恶意 subject 注入 | 订阅/发布越权 | 前缀 + 通配符校验 |

---

## 17. 开放问题

已定稿与仍待决的取舍集中记录在 [decisions.md](decisions.md) 的「问题与裁决」一节，避免两处漂移：

> **编号说明**：下表与 decisions.md 的「问题与裁决」表是**当前登记表**（Q1–Q9）。decisions.md 正文里另有「Q3 讨论材料 / Q4 裁决 / Q3 补充 / Q4 补充」等小节，用的是**原型期编号**（那里的 Q3 = 一元取消语义、Q4 = 协议版本 3），与登记表同名不同义；原型期编号只作历史记录，当前口径以「Q4 补充」收口后的唯一 v1 为准。

| 编号 | 问题 | 状态 |
|---|---|---|
| Q1 | 是否需要 `goaway` 帧（优雅退出时引导客户端重试） | 已关闭：不做，见 ADR-020 |
| Q2 | 是否在消息窗口之外引入字节窗口 | 已关闭：不做；字节上界由 `WithStreamMaxBytes` 提供（默认关闭） |
| Q3 | 未知方法的 `Spec.StreamType` 是否允许客户端声明 | 已关闭：core 固定 `Bidi`，改由传输层 reader 按声明值判定（protocol.md §5.3） |
| Q4 | `Mount` 之后如何支持动态注册（`Service.Reload`） | 已关闭：不做；`Mount` 时静态注册（ADR-014） |
| Q5a | 客户端是否对响应收件箱做多路复用（每 `Transport` 一条通配订阅） | 已关闭：已实现（ADR-028）。实测收益 ≈ 每次调用省 1 RTT：本机 11–33µs，真实集群（RTT 0.25ms）0.40ms、占顺序一元 17–19%，见 decisions.md「Q5a 收益实测」 |
| Q5b | 服务端是否对请求收件箱做多路复用（每服务一条通配订阅） | 已关闭：已实现（ADR-029），1.0 沿用；订阅足迹与并发无关 |
| Q6 | 是否内置 unary 重试拦截器（仅当 `IdempotencyLevel` 允许） | 已关闭：不做；重试留在用户侧 |
| Q7 | 是否引入 `Connect-Retryable` header（仅未派发时置位） | 搁置（2026-12-02）：暂不引入，不排进 1.0 计划，1.0 后按需重开（decisions.md「v0.2 范围裁决」） |
| Q8 | 兼容矩阵的口径（测试边界、`ready` 版本错误码、未知 header 证据、矩阵范围） | 已裁决（2026-12-02）：1.0.0 前不做兼容矩阵，版本号只用于快速失败，见 decisions.md「Q8-A」 |
| Q9 | 池化路由表的 token 生命周期（撞键、handler 不返回、procedure 缓存上限、一元无 deadline） | 已裁决（2026-12-04）：ADR-031–ADR-035；验收见 `pool-registry-audit.md`（V2-P17） |

已经定稿的取舍见 decisions.md 的 ADR-001 ~ ADR-049。
