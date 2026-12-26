# connectnats 线协议规范

| 项目 | 内容 |
|---|---|
| 状态 | 已冻结并发布：`v1.0.0`（2026-12-10），本文是该版本随包发布的 v1 规范 |
| 协议版本 | `1`（`Connect-Protocol-Version: 1`），唯一的线协议版本 |
| 语义基准 | connect-go v2 的 `connect.Spec` / `connect.ClientStream` / `connect.ServerStream` / `connect.CallInfo` / `connect.Error` |
| 关联文档 | [design.md](design.md)、[development-plan.md](development-plan.md)、[decisions.md](decisions.md) |

本文中的 **MUST**、**MUST NOT**、**SHOULD**、**MAY** 按 RFC 2119 解释。

> **设计准则**：本协议不定义 connect 没有的概念。凡 connect 已经定义的（流生命周期、三组 header、错误模型、codec 与压缩协商），一律照搬其语义与词汇；凡是 connect 没有的（`ready`、credit 窗口、序号、`cancel`、`ping`），都必须在文中注明「NATS 缺少 X，因此补充 Y」，不得借用其他 RPC 框架的概念。

---

## 1. 术语

| 术语 | 含义 |
|---|---|
| procedure | connect 的 RPC 路径，形如 `/pkg.Service/Method`，首字符为 `/` |
| open subject | 由 procedure 派生、承载 `open` 帧的 NATS subject |
| `reqInbox` | 单个 RPC 内客户端发布、服务端订阅的 subject；由服务端分配并在 `ready` 中返回（仅流式调用有） |
| `respInbox` | 单个 RPC 内服务端发布、客户端订阅的 subject |
| C→S / S→C | 客户端到服务端 / 服务端到客户端 |
| 数据方向 | 只承载 `msg` 帧的语义方向；由 `close-send` 结束 |
| 控制帧 | 不带用户消息的帧：`ready`、`headers`、`close-send`、`end`、`cancel`、`credit`、`ping` |
| 帧 | 一条 NATS 消息，header 至少含 `Connect-Frame` |
| 窗口 | 接收方允许在途未消费的消息条数 |

约定：

- 所有 subject 使用 `.` 分隔 token，token 语义与 NATS 一致。
- 所有整数 header 值使用十进制 ASCII，无符号、无前导 `+`、无前导零（`0` 本身除外）。
- 所有 header 名在发送时 MUST 已按 `textproto.CanonicalMIMEHeaderKey` 规范化。
- 正文（payload）长度为 0 时，NATS 消息的 payload 必须为空而不是 `"\n"`。

---

## 2. Subject 空间

### 2.1 派生规则

```
open subject : <subjectPrefix>.<serviceToken>.<methodToken>
unary request: <subjectPrefix>.<serviceToken>.<methodToken>   （无 Connect-Frame）
cancel       : <subjectPrefix>.<serviceToken>._cancel.<streamToken>
service sub  : <subjectPrefix>.<serviceToken>.>
server pool  : <inboxPrefix>.<instanceToken>.*.req
reqInbox     : <inboxPrefix>.<instanceToken>.<routeToken>.req
respInbox    : <inboxPrefix>.<transportToken>.<streamToken>.resp
```

一元请求与 `open` 共用方法 subject，因此同为一条 queue group 订阅；区别只在 payload 形态（§13）。取消 subject 由客户端从 `respInbox` 的 `streamToken` 派生，用同一 token 指代一次调用（§13.3）。

- `subjectPrefix` 默认 `connect.rpc`，可配置，MUST 不含通配符与空白。
- `serviceToken` = procedure 去掉前导 `/` 后、第一个 `/` 之前的部分。
- `methodToken` = 第一个 `/` 之后的部分，将其中的每个 `/` 替换为 `.`（保护 subject 层级）；**原始方法部分 MUST NOT 含 `.`**（替换产生的 `.` 不受此限）。
- `serviceToken`、`methodToken` MUST 非空，MUST NOT 含空白、`*`、`>`。
- `inboxPrefix` 默认 `_INBOX`，MUST 不含空白、通配符与 `/`。配置值在 `Mount`/`NewTransport` 构造期校验：前缀会拼进每个 inbox，若含 `/`，构造能通过却让之后每次调用都被 `validateInbox` 拒绝。
- `instanceToken` 为每个服务端 `Service` 一个的 22 字符以上不可预测随机串，在 `Service` 生命周期内不变。
- `routeToken` 为每个 RPC 一个的 22 字符以上不可预测随机串，**由服务端生成**。客户端不能选择或碰撞它，因此一次 `open` 无法把后续帧路由到另一个调用。
- `transportToken` 为每个客户端 `Transport` 一个的 22 字符以上不可预测随机串，在 `Transport` 生命周期内不变。它把同一个 `Transport` 的全部响应 inbox 聚到 `<inboxPrefix>.<transportToken>.*.resp` 下，使客户端只需一条通配订阅（§2.2）。
- `streamToken` 为每个 RPC 一个的 22 字符以上不可预测随机串。实现固定为 `crypto/rand.Text()`：128 位 CSPRNG，26 个 base32 字符；同一生成器也用于 `instanceToken`、`routeToken` 与 `transportToken`，互相独立（ADR-036）。

> `reqInbox` 由服务端生成，服务端实例级池订阅 `<inboxPrefix>.<instanceToken>.*.req` 加每调用一个 `routeToken`，因此订阅足迹与并发无关（§2.2）。客户端在 `open` 里给出的 `Connect-Request-Subject` 被忽略：请求路由不能再由对端选择，否则一次 `open` 就能把后续帧投到另一个调用的通道上。一元调用没有请求方向的后续帧，也就不需要 `reqInbox`（§13.1）。

> 为什么 method 里不允许 `.`：protobuf 生成代码的 method 名恒为单个标识符，不含 `.` 也不含 `/`。禁止 `.` 消除了**同一 service 内**的碰撞——否则 `/a/B.c`（method `B.c`）与 `/a/B/c`（method `B/c`）会落到同一个 subject 上，服务端拿到 `prefix.a.B.c` 时无法知道客户端想调哪个方法。
>
> 跨 service 的重叠无法靠编码消除（service 名本身含 `.`，`prefix.a.B.c` 既可以理解为 service `a.B` + method `c`，也可以理解为 service `a` + method `B.c`）。协议用两项校验共同消歧：**subject 必须等于由 `Connect-Procedure` 正向计算的结果**（§11 第 6 步），且 **procedure 的 service 必须等于当前订阅所属 service**（§11 第 5 步）。两项同时成立时，只有一种解释能通过；其余解释要么静默丢弃（service 不符），要么 `InvalidArgument`（subject 不符）。

示例：

```
procedure   /connect.ping.v1.PingService/Ping
open        connect.rpc.connect.ping.v1.PingService.Ping
service sub connect.rpc.connect.ping.v1.PingService.>
pool sub    _INBOX.INSTANCE.*.req
reqInbox    _INBOX.INSTANCE.ROUTE.req          （服务端在 ready 中返回）
respInbox   _INBOX.A1B2C3.<streamToken>.resp
```

非常规但合法的 procedure（method 内含 `/`）：

```
procedure   /acme.Admin/Users/List
open        connect.rpc.acme.Admin.Users.List
```

> `/acme.Admin/Users.List` 是非法 procedure：method 部分含 `.`，与上例产生同一 subject。

### 2.2 订阅规则

- 服务端 MUST 按 **service 子树**订阅（一个服务一个订阅），并在进程内按完整 open subject 路由到 `connect.Spec`。
- 服务端 MUST NOT 同时订阅「每个方法一个精确 subject」与「catch-all 通配」，因为 NATS 无最长匹配，同一条消息会被多个订阅各投递一次。
- 服务端 MUST 在同一个订阅上使用 queue group，使 `open` 只在实例间负载均衡一次。
- 服务端 MUST 每个 `Service` 只订阅一次 `<inboxPrefix>.<instanceToken>.*.req`，并在进程内按 `routeToken` 分发给对应调用；MUST NOT 为每个 RPC 单独订阅请求 inbox。池订阅 MUST 在 `Mount` 返回前建立并 flush；被 NATS 拒绝（ACL 或 `max_subscriptions`）时 MUST 让 `Mount` 失败，而不是留到第一次调用时静默挂起。`nats.go` 把这类拒绝记在连接级的 `LastError` 上，且同类拒绝共用一个哨兵，因此当连接已经带着同类错误时，实现 MUST 用一个落在池 subject 上的探针确认订阅是否真的存在，再决定失败还是放行（ADR-076）。
- `open` MUST NOT 被再次转发；同一 RPC 的后续帧 MUST 只出现在 `reqInbox` / `respInbox` 上，其中 `reqInbox` 取自 `ready`。
- 客户端 MUST 每个 `Transport` 只订阅一次 `<inboxPrefix>.<transportToken>.*.resp`，并在进程内按 `streamToken` 分发；MUST NOT 为每个 RPC 单独订阅响应 inbox。
- 客户端通配订阅 MUST 以 `.resp` 结尾，MUST NOT 使用 `>`：NATS 会把发布者自己的消息投递给它的匹配订阅，`>` 会让 `cancel` / `credit` 等发往 `.req` 的帧回流到客户端。
- 服务端池订阅以 `.req` 结尾，同理只会收到 C→S 帧，不会收到自己发布的 `ready`/`msg`/`end`。

### 2.2.1 前缀重叠的订阅

service 名本身含 `.`（如 `connect.ping.v1.PingService`），因此订阅 `connect.rpc.connect.ping.>` 也会收到 `connect.rpc.connect.ping.v1.PingService.Ping`。当同一进程同时挂载 `connect.ping` 与 `connect.ping.v1.PingService` 两个服务时，一条 `open` 会被两个订阅各投递一次。

处理规则（MUST）：

- 服务端在解析 `open` 后，MUST 校验 `Connect-Procedure` 的 service 部分与「当前订阅所属 service」完全相等；
- 不相等时 MUST **静默丢弃**：不回复 `end`、不占用并发名额、不注册路由、不计为协议错误（可加计数指标）；
- 之所以不能回复 `Unimplemented`：真正的实例也会收到同一条 `open`，两个 `end` 竞争会让客户端提前终止。静默丢弃是唯一安全的选择。

区分两种「不一致」：

| 情形 | 处理 |
|---|---|
| service 与订阅不符（跨订阅投递，§2.2.1 本节的场景） | 静默丢弃 |
| service 与订阅相符，但收到的 subject 不等于由完整 procedure 正向计算的 subject（§2.1） | `InvalidArgument` 终止（同一订阅内的伪造/实现错误） |

第二种必须回错，而不是丢弃：这条 `open` 只被当前服务收到，没有别的实例会处理它，静默丢弃会让客户端白等一个 keepalive 周期。

### 2.3 对 subject 的校验（安全）

`open` 阶段，服务端 MUST 校验 `msg.Reply`（即 `respInbox`），任一失败即 `Internal` 终止：

1. `msg.Reply` 存在、非空、以 `<inboxPrefix>.` 开头；
2. 该值 MUST NOT 含空白、`*`、`>`、`/`、以 `.` 结尾；
3. 去掉 `<inboxPrefix>.` 前缀后，剩余部分 MUST 形如 `<transport>.<stream>.resp`（即至少 3 个非空 token），且最后一个 token MUST 为 `resp`。`inboxPrefix` 本身 MAY 含 `.`，因此校验必须按前缀拼接后的相对部分判断，不能假设总 token 数。

`open` 中的 `Connect-Request-Subject` **不参与校验**：服务端 MUST 忽略它的值，即使它缺失、越界或含通配符。`reqInbox` 完全由服务端生成，形如 `<inboxPrefix>.<instanceToken>.<routeToken>.req`，MUST 不含通配符、MUST 与 `respInbox` 不同。

`ready` 是客户端唯一获知 `reqInbox` 的位置。客户端收到 `ready` 后 MUST 用**自己配置的** `inboxPrefix` 做与 `respInbox` 同构的校验，任一失败即 `Internal` 终止：

1. `Connect-Request-Subject` 存在、以 `<inboxPrefix>.` 开头；
2. MUST NOT 含空白、`*`、`>`、`/`，MUST NOT 以 `.` 结尾；
3. 去掉前缀后 MUST 形如 `<pool>.<stream>.req`（至少 3 个非空 token），且最后一个 token 为 `req`。

因此客户端与服务端 MUST 配置相同的 `inboxPrefix`（默认 `_INBOX`，见 `production-deployment.md §4`）。与 `respInbox` 不同，这一侧用的是客户端自己的前缀，所以伪造的 `ready` 无法把请求重定向到本前缀之外（例如 `$SYS.>` 或通配符）。授权边界仍由 NATS ACL 承担：前缀校验只保证「发布目标落在双方约定的 inbox 空间内」，不保证客户端凭据对此子树有写权限，后者由 NATS 返回错误。

理由：若请求 inbox 由对端提供，客户端可让服务端订阅 `>`；现在它是服务端自行生成的值，这半边攻击面随之消失，只剩 `respInbox` 仍需防注入（否则客户端可让服务端向 `$SYS.>` 发布）。

---

## 3. 消息结构

一条帧 = 一条带 header 的 NATS 消息：

```
header:
  Connect-Frame: <frame-name>          # 单消息一元没有这一行
  Connect-Protocol-Version: 1          # 单消息请求与 open 必需，ready 可选回显
  ...（见 §5）
payload:
  由 Connect-Frame（或无帧的单消息请求）决定（见 §4、§13）
```

- 发送方 MUST 使用带 header 的发布（`PublishMsg` / `RespondMsg`），MUST NOT 使用 `Publish(subject, data)` 这类无 header 形式。
- 若服务端或客户端连到不支持 header 的服务器（`nats.ErrHeadersNotSupported`），MUST 立即失败为 `Unimplemented`，不得降级为无 header 编码。
- header 名在接收侧 MUST 逐项 canonicalize。若两个不同的原始 key canonicalize 后相同，接收方 MUST 判为协议错误（`Internal`），不得自行合并，避免歧义。
- header 名 MUST 只含 ASCII 可见字符；以 `-Bin` 结尾的 key 的值 MUST 是 base64（见 §6.3）。
- 单条帧（含 header 与 payload）MUST 小于等于服务端的 `max_payload`。超限的发送 MUST 在本地失败为 `ResourceExhausted`，而不是交给 NATS 报 `ErrMaxPayload`。

### 3.1 NATS 状态消息不是帧

当 `open` 的 subject 上没有任何订阅者时，nats-server 会向 `Reply`（即 `respInbox`）投递一条 **状态消息**：只有 header（`Status: 503`、`Description: No Responders`）、没有 payload、没有 `Connect-Frame`。这是 NATS 协议层的能力，不是本协议定义的帧。

- 接收方 MUST 在解析帧之前先识别状态消息；识别条件是「无 `Connect-Frame` 且存在 `Status`」。
- `Status: 503` → 本地终止为 `Unavailable`（与 connect 在 HTTP 上映射 503 的做法一致）。
- 其他 `Status` → 终止为 `Unavailable`，并把 `Status`/`Description` 写入日志。
- 状态消息 MUST NOT 被当作协议错误（`Internal`），否则「没有服务实例」这一最常见部署情况会变成难排查的错误。
- 该行为依赖客户端连接开启 `no_responders`（nats.go 在服务器支持 header 时默认开启）。若连接关闭了它，`open` 只会静默无响应，由 §9 的 keepalive 超时兜底。

---

## 4. 帧

### 4.0 为什么需要这些帧与 header

本协议的每个「connect 没有」的元素，都对应 NATS 缺失的一项能力。除此之外不得新增：

| 本协议的补充 | NATS 缺什么 | connect 上由什么承担 |
|---|---|---|
| `ready` 帧 | 没有「订阅已建立」的确认，发布到无人订阅的 subject 会被静默丢弃 | HTTP 的请求已送达服务端，无需握手 |
| `close-send` 帧 | 没有半关闭 | HTTP/2 的 `END_STREAM`（由 `CloseSend` 触发） |
| `cancel` 帧 | 没有流级取消信号 | HTTP/2 的 `RST_STREAM`；`Close` 只需断开请求 |
| `end` 帧 | 没有「响应结束 + 状态 + trailer」的原子载体 | HTTP 状态行 + trailer header / end-stream message |
| `ping` 帧 + keepalive 超时 | 没有订阅者消失通知，发布者无法感知对端死亡 | TCP/HTTP/2 连接断开可被观测 |
| `Connect-Window` + `credit` 帧 | 没有端到端流控（订阅 pending 不是协议） | HTTP/2 流量窗口 |
| `Connect-Seq` | core NATS 是 at-most-once，且没有消息序号 | HTTP/2 的有序可靠流 |
| `Connect-Has-Message` | 一条空 payload 无法区分「零字节消息」与「没有消息」 | envelope 的长度前缀 |
| `Connect-Compressed` | 没有 envelope 头可放逐消息 flags 位 | envelope 的 flags 字节 |
| `end.metadata` | 没有 trailer 通道 | trailer header / end-stream message |

### 4.1 帧清单

> 本节描述**帧形态**，即流式调用（服务端流、客户端流、双向流）。一元调用不是帧：一条请求消息、一条响应消息，没有 `open`/`ready`/`reqInbox`，形状见 §13.1。下列依赖 `reqInbox` 或 `ready` 的规则（规则 2、4、6、10 等）只适用于流式调用。

| `Connect-Frame` | 方向 | payload | 说明 |
|---|---|---|---|
| `open` | C→S | 可选：一条请求消息 | 会话首帧；唯一走 open subject 的流式帧；`Connect-Request-Subject` 被忽略 |
| `ready` | S→C | 空 | 服务端已建立请求路由；携带响应编码、接收窗口与 `Connect-Request-Subject`（服务端分配的 `reqInbox`） |
| `headers` | 双向 | 空 | 只发布一组 header，无消息（对应 `SendHeaders`） |
| `msg` | 双向 | 一条请求/响应消息 | 必须带 `Connect-Seq` |
| `close-send` | C→S | 空 | 请求方向结束（对应 `CloseSend`） |
| `end` | S→C | end-stream message（§7） | 终止帧，`respInbox` 上的最后一条 |
| `cancel` | C→S | 空 | 客户端放弃整个流式调用，`reqInbox` 上的最后一条。一元调用没有 `reqInbox`，取消走服务级 subject（§13.3） |
| `credit` | 双向 | 空 | 携带 `Connect-Consumed` |
| `ping` | 双向 | 空 | 保活；NATS 无连接级存活通知，因此显式化 |

`end` 的载荷形状直接采用 connect 协议的 **end-stream message**（`connecthttp/protocol_connect.go` 的 `connectEndStreamMessage`），不另造格式。

规则：

1. `open` MUST 是该流发布的第一条帧，且 MUST 只在 open subject 上出现一次（`reqInbox`/`respInbox` 上永远不会出现 `open`）。
2. `ready` MUST 是 `respInbox` 上第一条帧，**除非**服务端在 `ready` 之前就判定该调用失败（§11 中除第 5 步「静默丢弃」之外的任何失败）：此时 `end` 是该 `respInbox` 上第一条也是唯一一条帧，称为**提前终止**。
3. `end` MUST 是 `respInbox` 上最后一条帧；发出后服务端 MUST NOT 再发布任何帧到该 `respInbox`。
4. `cancel` MUST 是 `reqInbox` 上最后一条帧；发出后客户端 MUST NOT 再发布任何帧到该 `reqInbox`。
5. `end` 与 `cancel` 互斥：客户端收到 `end` 后 MUST NOT 再发 `cancel`（实现 MAY 静默丢弃）。
6. **`open` 是客户端唯一可以在 `ready` 之前发布的帧。** 其余所有帧（`msg`/`close-send`/`cancel`/`credit`/`ping`）MUST 在收到 `ready` 之后、且 MUST 发布到 `ready` 返回的 `reqInbox`，否则服务端池中没有对应路由，帧会被静默丢弃。
7. 客户端 MUST 接受提前终止：在 `ready` 之前收到 `end` 时，直接按该 `end` 的 `error` 终止（`error` 缺省表示成功终止，行为与正常收到 `end` 一致，由基数校验决定最终错误）。提前终止之后到达的帧由 NATS 丢弃，传输层不可见也不计数（§12.4）。
8. 未知的 `Connect-Frame` 值 MUST 被判为协议错误（`Internal`）。
9. 任何缺少 `Connect-Frame` 的帧 MUST 被判为协议错误（`Internal`），但 §3.1 的 NATS 状态消息除外。
10. `credit`/`ping` 在 `ready` 之前到达属于发送方违规。接收方当前宽容接受（合并 `Connect-Consumed` 或只刷新 `lastSeen`），以便从丢帧或重排中恢复；未来如收紧为 `Internal`，MUST 提升协议版本或在 §12.5 记录为兼容性变更。

> 规则 6 对客户端流与双向流同样成立：`CloseSend` 可能在 `ready` 到达前被调用（首条消息随 `open` 发出后立即半关闭）。传输层 MUST 把 `close-send` 排队到 `ready` 之后再发布，并把目标 subject 换成 `ready` 返回的 `reqInbox`。

### 4.2 各帧的必需与可选 header

| 帧 | 必需 | 可选 |
|---|---|---|
| `open` | `Connect-Frame`、`Connect-Protocol-Version`、`Connect-Stream`、`Connect-Procedure`、`Connect-Stream-Type`、`Connect-Codec`、`Connect-Window` | `Connect-Content-Encoding`、`Connect-Accept-Encoding`、`Connect-Timeout-Ms`、`Connect-Has-Message`、`Connect-Compressed`、`Connect-Req-*`、`Connect-Request-Subject`（忽略） |
| `ready` | `Connect-Frame`、`Connect-Protocol-Version`、`Connect-Codec`、`Connect-Content-Encoding`、`Connect-Window`、`Connect-Request-Subject` | `Connect-Res-*` |
| `headers` | `Connect-Frame` | `Connect-Consumed`、`Connect-Req-*` / `Connect-Res-*` |
| `msg` | `Connect-Frame`、`Connect-Seq` | `Connect-Compressed`、`Connect-Consumed`、`Connect-Req-*` / `Connect-Res-*` |
| `close-send` | `Connect-Frame` | `Connect-Consumed` |
| `end` | `Connect-Frame` | — |
| `cancel` | `Connect-Frame` | — |
| `credit` | `Connect-Frame`、`Connect-Consumed` | — |
| `ping` | `Connect-Frame` | `Connect-Consumed` |

---

## 5. Header 定义

### 5.1 保留 header

| Header | 类型 | 帧 | 语义 |
|---|---|---|---|
| `Connect-Frame` | token | 全部 | 帧名 |
| `Connect-Protocol-Version` | int | 单消息请求（必需）；`open`（必需）、`ready`（可选回显） | Connect-over-NATS 协议版本，本文为 `1` |
| `Connect-Stream` | token | `open` | 流 ID，用于日志/追踪；后续帧 MAY 省略 |
| `Connect-Procedure` | string | `open` | 完整 procedure，含前导 `/`；服务端 MUST 校验与订阅路由一致 |
| `Connect-Stream-Type` | token | `open` | `unary` / `server` / `client` / `bidi` |
| `Connect-Codec` | token | `open`、`ready` | 消息编码：`proto`、`json` 等 |
| `Connect-Content-Encoding` | token | `open`、`ready` | 该方向消息载荷的压缩算法；`identity` 表示不压缩 |
| `Connect-Accept-Encoding` | list | `open` | 客户端可接受的响应压缩，逗号分隔，按偏好降序 |
| `Connect-Compressed` | bool | `open`、`msg` | `1` 表示该帧 payload 已按本方向的 `Connect-Content-Encoding` 压缩 |
| `Connect-Timeout-Ms` | int | `open` | 客户端剩余预算（毫秒）；`0` 或缺省表示无 deadline |
| `Connect-Has-Message` | bool | `open` | `1` 表示 payload 是第一条请求消息 |
| `Connect-Request-Subject` | subject | `ready` | 服务端分配的 `reqInbox`；`open` 中出现时 MUST 被忽略 |
| `Connect-Window` | int | `open`、`ready` | 该发送方的接收窗口（消息条数），`0` 表示不限 |
| `Connect-Seq` | int | `msg` | 该方向的消息序号，首个数据消息为 `1`，严格递增 1 |
| `Connect-Consumed` | int | 任意 | 该方向累计已消费的消息条数，单调不减 |
| `Connect-Req-<Key>` | string | `open`、`msg`、`headers` | 请求元数据（→ `CallInfo.RequestHeader`） |
| `Connect-Res-<Key>` | string | `ready`、首个 `msg`、首个 `msg` 之前的 `headers` | 响应头（→ `CallInfo.ResponseHeader`）；首个 `msg` 之后出现的 `Connect-Res-*` MUST 判为协议错误 |

- 响应元数据一次交付：接收方在 `ready`、首个 `msg`、以及首个 `msg` 之前的 `headers` 帧上把它们合并进 `CallInfo.ResponseHeader`，首个 `msg` 之后不再改动该 map。这条约束来自 connect 的调用约定（调用方在响应到达后读取一次头部），也让调用方的读取不必与 reader 的写入同步。
- 接收方 MAY 对累计响应元数据设实现上界（本实现用 `WithHeaderMaxBytes`，超限以 `ResourceExhausted` 结束调用）；这是本地预算，不是线协议约束。
- 响应 trailer 的键 MUST 是合法 header 名（RFC 7230 token）；不合法时接收方 MUST 丢弃该键。trailer 的值仍按 §7.3 校验，含 CR、LF 或 NUL 时 MUST 判为协议错误。

- 响应 trailer **不占用 header**：它随 `end` 的 `metadata` 字段传递（§7.3）。
- 状态码 **不占用 header**：它是 `end` payload 的一部分（§7.1）。
- `bool` 只接受 `0` / `1`；其他值 MUST 判为协议错误。
- `list` 的值 MUST 用 `,` 分隔，元素不得含逗号与空白；接收方 MUST trim 后忽略空元素。
- 数值 header 超过 `int64` 可表示范围时 MUST 判为协议错误。
- `Connect-Window` 小于 `1` 且不为 `0` 时 MUST 判为协议错误。
- **实现安全上限**：本实现接受 `Connect-Window ≤ 2147483647`（`math.MaxInt32`）与 `Connect-Timeout-Ms ≤ 9223372036854`（`math.MaxInt64 / 1ms`，约 292 年）。前者避免窗口进入 `int` 后溢出或耗尽内存，后者避免换算成 `time.Duration` 时乘法溢出。超限值在 `open`/一元请求上返回 `InvalidArgument`，在 `ready` 上返回 `Internal`。这是本实现的上界，不是协议对所有实现的约束；错误信息会回显该上限。
- `Connect-Seq` MUST 从 `1` 开始；服务端与客户端各自维护独立计数。
- 接收方 MUST 忽略未知的 `Connect-*` header（`Connect-Frame` 除外），以便向前兼容。

词表来源：本协议只有流式形态，因此 `Connect-Protocol-Version`、`Connect-Content-Encoding`、`Connect-Accept-Encoding`、`Connect-Timeout-Ms` 直接取 connect 的 **streaming** header 常量（`connecthttp/protocol_connect.go:42-45`）。两处差异必须解释清楚：

- connect 用 `Content-Type: application/connect+<codec>` 承载编码名；NATS 没有 `Content-Type`，因此拆出 `Connect-Codec: <codec>`。
- connect 用 envelope 的 flags 位（`0b1`）标记单条消息是否压缩；NATS payload 前面没有 envelope 头，因此改为 header `Connect-Compressed: 1`（§5.4）。

### 5.2 序号与 `open` 内嵌消息

`open` 的 payload 如果是第一条请求消息，则它 **占用 C→S 方向的 `Seq = 1`**，尽管该帧本身不带 `Connect-Seq`。后续 `msg` 帧必须从 `2` 开始。

```
open   (Has-Message=1)                ← 隐式 Seq 1
msg    Connect-Seq: 2
msg    Connect-Seq: 3
close-send
```

`open` 不带消息时，首个 `msg` 的 `Connect-Seq` 为 `1`。

`open` 带消息时，`Connect-Has-Message: 1` 与 payload 必须同时出现；只出现其一是协议错误。注意 `Connect-Has-Message` 不能用「payload 是否为空」替代：一个零值 protobuf 消息编码后长度就是 0 字节。connect 用 envelope 的长度前缀区分这两种情况（§4.0），NATS 一条消息就是一帧、没有额外 framing，因此必须用显式布尔位。

零长度 payload 的消息（一元请求或帧式 `msg`/内嵌消息）仍 MUST 交给协商出的 codec 解码，不得因长度为 0 跳过 `UnmarshalRead`：proto 二进制接受空输入并得到零值消息，JSON 与自定义 codec 可拒绝空输入；拒绝时按解码失败返回 `InvalidArgument`（ADR-104）。

### 5.3 `Connect-Stream-Type` 的权威性

- 服务端 MUST 以自身注册表（`Server.Specs()`）中的 `StreamType` 为权威；`Connect-Stream-Type` 只用于排障与「未知 procedure」这一条路径。
- 若两者冲突，服务端 MUST 用注册表的值继续，SHOULD 记录一条警告。
- 未知 procedure 时，`Server.Call` 会以 `Spec{Procedure, StreamType: StreamTypeBidi}` 调用 unknown handler（`connect.go:357`），传输层无法改变这个 `Spec`。但传输层**自己**的「请求方向何时结束」判定 MUST 使用客户端声明的 `Connect-Stream-Type`（缺省或非法时为 `bidi`）：
  - 声明为 `server`：收到第 1 条请求即视为请求方向结束，不等 `close-send`；
  - 声明为 `client` / `bidi`：只由 `close-send` 结束。

  否则客户端按服务端流语义只发一条请求、不发 `close-send`，服务端按 `bidi` 处理会永久等待请求方向结束。
- 当注册表（未知 procedure 时为声明值）把调用判为 `unary` 时，帧式 `open` 不是本协议服务的形态：一元调用必须是单消息（§13.1），服务端 MUST 以 `Unimplemented` 拒绝该 `open`，不运行 handler。

### 5.4 压缩协商

connect 的压缩是「每条流协商一次编码，每条消息决定是否压缩」。本协议照搬这两层：

1. `open` MAY 带 `Connect-Content-Encoding`（请求编码，缺省 `identity`）与 `Connect-Accept-Encoding`（响应编码偏好列表，按偏好降序）。
2. `ready` MUST 带 `Connect-Content-Encoding`，该值用作 **所有** S→C 消息的编码。选择顺序与 connect 的 `negotiateCompression`（`connecthttp/protocol.go:277`）完全一致：
   1. 请求编码不是 `identity` 时，响应编码 **等于请求编码**（非对称压缩）；
   2. 否则取 `Connect-Accept-Encoding` 中第一个服务端支持的编码；
   3. 都不满足时为 `identity`。`identity` 始终可接受，因此「客户端偏好的编码我都不支持」不是错误，退化为不压缩即可。
3. 只有带用户消息的帧（`open` 携带消息时、`msg`）可以压缩；控制帧与 `end` MUST NOT 压缩，保证 `nats sub` 可直接读取终止状态。
4. `Connect-Compressed: 1` 表示该帧 payload 已压缩。编码为 `identity` 时该 header MUST NOT 出现；出现即判 `Internal`。编码非 `identity` 时该 header 缺省表示该帧未压缩（对应 connect 的 `compressMinBytes` 行为）。
5. 压缩/解压失败 MUST 判为 `Internal`（与 `connecthttp` 的 codec/compression 错误一致）。
6. `CallInfo.Codec`、`RequestEncoding`、`ResponseEncoding` MUST 反映协商结果，`identity` 也要显式写入。

---

## 6. 用户元数据映射

### 6.1 命名空间

```
Connect-Req-<Key>  →  CallInfo.RequestHeader()["<key>"]
Connect-Res-<Key>  →  CallInfo.ResponseHeader()["<key>"]
```

- 方向即语义：`reqInbox` 上的 `Connect-Req-*` 只会是请求头，`respInbox` 上的 `Connect-Res-*` 只会是响应头。反向出现（如 `reqInbox` 上出现 `Connect-Res-*`）MUST 判为协议错误（`Internal`），这能抓到实现里的方向串台。
- `<Key>` MUST 满足 HTTP header 名语法（`textproto.CanonicalMIMEHeaderKey` 后与原值可比较的 ASCII token）。
- 映射时 MUST 去掉前缀，并把剩余部分 canonicalize 后再写入 `connect.Header`。因此 `Connect-Req-X-Trace-Id` 与 `Connect-Req-x-trace-id` 落到同一个 `connect.Header` key。
- 用户即使设置名为 `Connect-Frame` 的 header，也会因为前缀规则变成 `Connect-Req-Connect-Frame`，不会与协议冲突。
- 接收方 MUST 丢弃无法解析的 `<Key>`（例如含非法字符），并 SHOULD 记录一次计数指标；单个非法 key MUST NOT 导致整条 RPC 失败。

### 6.2 多个值

NATS 的 header 值是 `[]string`，因此同一 key 的多个值 MUST 用多值表达，而不是逗号拼接：

```
Connect-Req-Cookie: a=1
Connect-Req-Cookie: b=2
```

接收方映射到 `connect.Header` 时 MUST 保持顺序。

### 6.3 二进制值

- key 以 `-Bin` 结尾（大小写不敏感）时，每个值 MUST 是 base64 编码的二进制。
- 编码使用 `connect.EncodeBinaryHeader`（无 padding 的标准 base64），解码使用 `connect.DecodeBinaryHeader`（兼容 padding）。
- 解码失败 MUST 判为 `InvalidArgument`。

### 6.4 Header 值的合法性

- 值 MUST NOT 含 `\r` 或 `\n`；发送方在编码阶段 MUST 校验，失败返回 `InvalidArgument`（本地）。
- 值 MUST NOT 含 NUL。
- 单条帧的 header 总量计入 `max_payload`；接收方 SHOULD 限制单帧 header 总字节（各 key 与 value 长度之和，默认 64 KiB），超限 MUST 返回 `ResourceExhausted`。服务端在 `open` 与后续请求帧上判定（`open` 直接回 `end`），客户端在响应帧上判定并中止调用；`0` 表示不限（`WithHeaderMaxBytes`）。

---

## 7. 终止载荷（`end` 帧）

### 7.1 结构

`end` 承载 connect 协议的 **end-stream message**：

```json
{
  "error": {
    "code": "not_found",
    "message": "user 42",
    "details": [
      {
        "type": "google.rpc.RetryInfo",
        "value": "CgIIPA",
        "debug": {"attempt": 1}
      }
    ]
  },
  "metadata": {
    "X-Trace-Id": ["abc123"],
    "X-Blob-Bin": ["3q2-7w"]
  }
}
```

| 字段 | 类型 | 必需 | 语义 |
|---|---|---|---|
| `error` | object | 否 | 缺省或 `null` 表示成功 |
| `error.code` | string | 否 | `connect.Code` 的小写 token；缺省表示 `unknown` |
| `error.message` | string | 否 | 错误消息 |
| `error.details` | array | 否 | 错误详情 |
| `metadata` | object | 否 | 响应 trailer，`name → [values]` |

`error.details[]`：

| 字段 | 类型 | 语义 |
|---|---|---|
| `type` | string | 类型名，对应 `connect.ErrorDetail.Type` |
| `value` | string | base64（raw-std，无 padding）编码的字节，对应 `.Value` |
| `debug` | any | 任意 JSON 值，对应 `.Debug`（Go 侧 `[]byte`）；**不是** base64。发送方 MUST 只在内容为合法 JSON 时携带，否则省略 |

payload 为空（零长度）等价于「成功、无 trailer」，用于省略成功路径的字节数。

### 7.2 规则

1. `error.code` 未知或无法解析时，接收方 MUST 把 code 视为未设置并落到 `CodeUnknown`（对端可能更新），MUST NOT 判为 `Internal`，也 MUST NOT 丢弃 `message`/`details`。
2. `error` 存在但 `code` 缺省时，同样是 `CodeUnknown`，并保留 `message`。
3. 客户端从 `end` 解出的错误 MUST 标记 `WithRemote()`（`connect.go:1068`），这样拦截器再次 scrub 时不会把它当成本地 handler 的错误外泄。
4. 服务端 MUST 先对 handler 错误做 scrub（见 design.md §6.4），再序列化；MUST NOT 把本地错误的 message 原样透出给非本进程的调用方。
5. 服务端 MUST 先按 payload 预算降级：序列化结果超过 `max_payload` 时，依次去掉 `error.details`，再去掉 `metadata` 与 `error.message`（**保留原 `error.code`**），并在本地日志记录完整内容。降级后的载荷仍放不下时该响应无法发送。
   NATS 的实际上限按 `len(payload)+len(serialized headers)` 计，编码阶段只能看到 payload，因此首次发布仍可能以 `ErrMaxPayload` 失败。此时服务端 MUST 用最小载荷再发布一次：错误响应只保留 `error.code`，成功响应发空载荷；仍失败才按发布失败处理（WARN + 计数）。
   这是本协议中唯一可能丢失 trailer 与 message 的情况（成功的单消息响应仍保留正文；请求被拒绝时的状态响应同样只保留 `code`），且对客户端可见（`code` 保持原值，`message` 为空）。MUST NOT 把 code 改成 `resource_exhausted`，否则调用方会误判为资源问题而不是原始业务错误。
6. 接收方 MUST NOT 因为 payload 中的未知 JSON 字段而失败（向前兼容）。
7. `metadata` 的 key MUST 已 canonicalize；`-Bin` 后缀的值 MUST 是 base64（同 §6.3）。
8. `end` 的 payload MUST NOT 经过消息 codec（不是 proto/json codec 的输出），也 MUST NOT 压缩。它是固定的 JSON 形状，这样即使 codec 协商失败（§11 第 8 步）也能把错误表达出来。

### 7.3 trailer 映射

| `end.metadata` | `CallInfo.ResponseTrailer()` |
|---|---|
| `{"X-Trace-Id": ["a","b"]}` | `SetValues("X-Trace-Id", ["a","b"])` |

- 客户端 MUST 在 `Receive` 返回 `io.EOF` **之前**把 `metadata` 写入 `ResponseTrailer`，因为 connect 约定「读到 `io.EOF` 后 trailer 可用」（`connect.go:437` 起）。
- 服务端在 handler 返回后读取 `CallInfo.ResponseTrailer()` 并序列化；之后的修改 MUST 被忽略。
- trailer 不参与压缩，也不进入 header，因此不受 header 总字节预算限制。
- `metadata` 的键 MUST 是合法 header 名（RFC 7230 token）；不合法时接收方 MUST 丢弃该键，而不是终止调用。值不得含 CR、LF 或 NUL；违反时接收方 MUST 判为 `InvalidArgument`。帧式与一元路径使用同一条规则。发送方因此 MUST 在序列化前丢弃这类条目并记 WARN：留着它们会让接收方把整条 `end` 判为 `InvalidArgument`，handler 的 `code`、`message` 与其余 trailer 一起丢失。

---

## 8. 序号、窗口与 credit

### 8.1 序号

connect 没有序号，因为它假设传输是可靠有序的；core NATS 是 at-most-once 且不携带序号，因此本协议自行补充一个只用于**检测**的序号。

- 每个数据方向独立计数，`msg` 的 `Connect-Seq` 必须严格等于「上一条 + 1」。
- 接收方 MUST 在以下情况判定为 `DataLoss` 并终止：`Connect-Seq` 与期望不符；或 `subscription.Dropped() > 0`。
- 序号不承载重传语义；v1 无重传。

### 8.2 窗口

connect 本身不做端到端流控（HTTP/2 的窗口在传输层，且对 RPC 层不可见）；NATS 的 `pending` 限制只在**本地**丢弃消息、不会通知对端，因此本协议必须补充应用层窗口。

- `open` 的 `Connect-Window` 声明 **客户端** 能缓冲多少条 S→C 未消费消息。
- `ready` 的 `Connect-Window` 声明 **服务端** 能缓冲多少条 C→S 未消费消息。
- 发送方 MUST 保证：`sent - consumed <= peerWindow`。`peerWindow == 0` 表示不限（仅用于基准测试），此时接收方 MUST 通过 `WithStreamMaxBytes` 给出字节预算。
- `sent` 为该方向已发布的 `msg` 条数（含 `open` 内嵌的第一条）。
- `consumed` 取自对端最近一次 `Connect-Consumed`，按 `max` 合并（幂等、可丢帧）。

### 8.3 credit 的发送

- `Connect-Consumed` 是累计值，不是增量。
- 接收方 MUST NOT 接受超过本侧在该方向已发布 `msg` 条数的 `Connect-Consumed`：credit 只确认已经发出的消息，超出属于对端违约，终止为 `DataLoss`（与本节末条同一口径，不为同一种违约引入第二个 code）。
- 接收方在 `Receive` 从内部队列取走一条后 MUST 推进本地 `recvTotal`。
- 发送时机：
  - 若 `recvTotal - lastSent >= max(1, window/2)`，立即发独立 `credit` 帧；
  - 否则 SHOULD 把当前 `recvTotal` 挂到下一个出站帧（`msg`/`headers`/`close-send`/`ping`）上。
  - `window > 0` 时，每个 `ping` MUST 携带当前累计 `recvTotal`，不论上面的阈值是否已触发。接收方按 `max` 合并，重复无副作用；这是独立 `credit` 帧已在本地发出、但在网络上丢失后唯一不依赖业务流量的补带路径。
- 记账顺序：接收方只有在出站帧**发布成功**之后才 MUST 推进 `lastSent`。发布失败时 MUST 保持该值未告知，由后续出站帧或下一个 `ping` 重新携带同一个累计值。
- 接收方 MUST 从**每个**入站帧解析 `Connect-Consumed`，而不只是 `credit` 帧——credit 允许搭在任意出站帧上，只解析 `credit` 帧会在窗口耗尽后死锁。`credit` 帧缺少该 header 属于协议错误，终止为 `Internal`。
- `window == 0`（不限）时接收方 MUST NOT 发送 credit，也 MUST NOT 在出站帧上携带 `Connect-Consumed`：对端永不阻塞，credit 只是噪声。
- 接收方 MUST NOT 让 `pending` 队列长度超过自己声明的窗口；若因对端违规而超出，MUST 终止为 `DataLoss`（`ResourceExhausted` 不会用于流量违约，以免同一现象出现两个 code）。

### 8.4 内存不变式

```
接收侧 channel 容量 = window + controlSlack        (controlSlack >= 8)
接收侧 pending 上限 = window
```

`controlSlack` 用于保证 credit/ping/cancel 不被数据帧挤掉。若 `window == 0`（不限），channel 容量 MUST 由 `WithReadBuffer` 显式给出，默认 1024。

字节预算是本地的接收缓冲保护，不改变线上格式、不参与 credit：

- `WithStreamMaxBytes` 限制一个流中**尚未被应用取走**的消息 payload 字节总量（按上线字节计，压缩后、不含 header）；
- 超限 MUST 终止为 `ResourceExhausted`（这是本地资源上界，不是对端违约，因此不用 `DataLoss`），其他流不受影响；
- 默认关闭：默认 `window=16` 与 `WithReadMaxBytes` 的 4 MiB 已给出上界，显式设置更小的值会在正常流控下误杀 HTTP 传输能完成的流；
- `window == 0` 时该预算 MUST 显式设置，否则 `NewTransport`/`Mount` 返回配置错误。

每侧的活跃流数还受 `WithMaxConcurrentCalls` 约束（默认 1024，`0` = 不限）：客户端的 `NewClientStream` 在超限时立即返回 `ResourceExhausted`，不建订阅；预算开启时单 Transport 的内存上界约为 `WithStreamMaxBytes × WithMaxConcurrentCalls`。

---

## 9. 保活

NATS 不提供「订阅者消失」的通知，发布者无法感知对端死亡，因此本协议显式化存活信号。

- 任一侧在 `keepaliveInterval` 内没有发布任何帧时，MUST 发一条 `ping`；`window > 0` 时该 `ping` MUST 携带当前 `Connect-Consumed`（见 §8.3）。
- 实现 MUST 在本侧发送锁被占用、这次 `ping` 没能发布时**尽快重试**，而不是把这次尝试当作已发送：只接收、不主动出帧的一侧不会靠自己的业务帧刷新时钟，连续错过 interval 就会被对端按 `keepaliveTimeout` 判死。
- 任一侧在 `keepaliveTimeout` 内没有收到任何帧时，MUST 中止该流：
  - 客户端：`Receive` 返回 `Unavailable`；终止是粘性的，`Send` 也返回同一个 `Unavailable`（不是 `io.EOF`，否则调用方会把「对端失联」误当正常结束）；
  - 服务端：取消 handler ctx（`context.Canceled`），不发布 `end`（对端已被判死）。
- 默认 `keepaliveInterval = 30s`、`keepaliveTimeout = 90s`；`(0, 0)` 表示关闭。
- `ping` 不需要响应；它只用于刷新对端的 `lastSeen`。因此保活是单向可判定的：只要对端活着，它就会在 interval 内发点东西。
- `ping` 仍然受 §4 规则 6 约束：`ready` 之前不发布。

---

## 10. 各流型的规范序列

记号：`→` 为 C→S，`←` 为 S→C。

§10.1 描述一元调用；§10.2–§10.5 描述帧形态，只适用于流式调用。流式调用可能在 `ready` 之前收到 `end`（§4.1 的提前终止）。客户端在发布 `open` 之前必须已具备响应池订阅（`Transport` 创建时建立）并注册好该 `streamToken` 的路由，在 reader 里把这种 `end` 与正常 `end` 同等处理——区别只在于它之前没有 `ready`，因此 `CallInfo.ResponseEncoding`/`Codec` 保持未协商状态。

### 10.1 Unary（单消息）

```
client: （响应池已订阅；注册 streamToken 路由）
client: → <prefix>.<service>.<method>  Reply=respInbox   一条请求消息（无 Connect-Frame）
server: ← respInbox                                      一条响应消息（无 Connect-Frame）
client: Receive → res ；Receive → io.EOF
```

- 请求消息的 header 携带 `Connect-Protocol-Version`、`Connect-Procedure`、`Connect-Codec`、`Connect-Stream-Type`、超时与元数据；成功响应的 header 携带 `Connect-Res-*` 与 `Connect-Trailer-*`，正文是 codec 编码的消息。
- 错误响应没有消息正文：`Connect-Error-Code` / `Connect-Error-Message` 在 header 上，正文是 §7 的 end-stream JSON，因此 `details`、`debug` 与正文 `metadata` trailer 都不丢失（§13.1）。正文 `metadata` 按 §7.3 写入 `CallInfo.ResponseTrailer()`，损坏或值非法的正文 MUST 报协议错误（不被 header 状态掩盖）；错误响应同样可以携带 `Connect-Res-*` 响应头与 `Connect-Trailer-*` trailer，客户端 MUST 像成功响应一样把 `Connect-Res-*` 解码到 `CallInfo.ResponseHeader()`、把 `Connect-Trailer-*` 解码到 `CallInfo.ResponseTrailer()`（ADR-103、ADR-105）。header 里的 message 只是正文 message 的前 1 KiB（UTF-8 边界内），完整 message MUST 以正文为准；这样长错误不会先撞上 header 预算而变成 `ResourceExhausted`。
- 服务端 MUST 恰好发布 1 条响应。handler 正常返回但未 `Send` 时，服务端发布 `Unimplemented`（`"unary stream has zero messages"`），与 connecthttp 客户端对零条响应消息的判定一致；单消息形态没有第二条消息可以承载这个信号，只能由服务端报告。handler 第二次 `Send` 是编程错误，返回 `io.EOF` 且不再发布；首条响应已经上线，单消息形态无法再把它改写成错误。
- 客户端 MUST 恰好 `Receive` 1 条消息；第二次 `Receive` 返回 `io.EOF`，与帧形态 `end` 之后的行为一致。
- 服务端 MUST 恰好 `Receive` 1 条请求；第二次返回 `io.EOF`。请求已随该条消息完整到达，不需要 `close-send`。
- 两侧都不是按调用的订阅：请求发布到方法 subject（queue group），响应发布到请求方给定的 `respInbox`（`<inboxPrefix>.<transportToken>.<streamToken>.resp`）。
- 客户端放弃调用时发布一条取消到 `<prefix>.<service>._cancel.<streamToken>`，见 §13.3。
- 一元没有保活：帧形态靠 `Ping`/保活判定服务端消失（§8.4），单消息形态没有可往返的帧，因此响应丢失时唯一的终止信号是调用方 ctx 的 deadline。客户端 MUST 为一元调用设置 deadline；没有 deadline 且响应丢失时，`Receive` 只等响应或 ctx，会一直阻塞到调用方主动取消。

### 10.2 服务端流

```
client: → open   Has-Message=1
server: ← ready
client: → close-send
server: ← msg Seq=1..N   (每 N 条等待 credit)
server: ← end
```

- 服务端只接受 1 条请求：`StreamType` 为 server-stream 时，收到 1 条请求后即视为请求结束。
- `Close`（客户端提前放弃）时 MUST 发 `cancel`。

### 10.3 客户端流

```
client: → open   Has-Message=0
server: ← ready
client: → msg Seq=1..N
client: → close-send
server: ← msg Seq=1        (唯一响应)
server: ← end
```

- 服务端 `Receive` 在 `close-send` 之前返回 `io.EOF` 是**错误**的：`StreamType` 为 client-stream 时，只有 `close-send` 才结束请求方向。
- 服务端需要提前结束时可返回错误；客户端 `Send` 之后 MUST 仍能通过 `Receive` 拿到该错误。
- 响应侧仍是「0 或 1 条 `msg`」：0 条按 `Unimplemented` 处理。

### 10.4 双向流

```
client: → open   Has-Message=0/1
server: ← ready
client: → msg Seq=1..      server: ← msg Seq=1..
client: → close-send                （服务端仍可继续 ←）
server: ← end
```

- `close-send` 只结束请求方向；客户端 MUST 继续处理 `msg`/`credit`/`ping`，并继续为收到的消息补 credit。
- 服务端收到 `close-send` 后 MUST 保持请求路由直到 `finalize`，以便接收 `credit`/`ping`/`cancel`。
- 服务端在 `close-send` 之后收到 `msg` MUST 判为协议错误（`Internal`）。
- `end` 是唯一结束整个 RPC 的帧。

### 10.5 客户端在 `opening` 阶段取消

`ready` 到达之前客户端只能发布 `open`，因此「取消」无法立刻通知服务端（此时服务端可能尚未建立该调用的请求路由）。

规则：

1. 客户端在 `opening` 阶段被取消时 MUST 保持该 `streamToken` 的池路由一小段宽限期（默认 `min(keepaliveInterval, 5s)`），以便接收迟到的 `ready`。
2. 若宽限期内收到 `ready`，MUST 立即向 `ready` 返回的 `reqInbox` 发布 `cancel`，然后移除路由。
3. 若宽限期结束仍未收到 `ready`，MUST 直接移除路由并返回本地 `context.Canceled`；服务端最终由 keepalive 超时释放 handler。

这条规则是 §4 规则 6 的直接后果，必须与「`ready` 之前不发任何帧」一起实现，否则会出现「取消丢了、handler 还在跑」的静默泄漏。

---

## 11. 与服务端 `open` 处理相关的判定

服务端在 `open` 阶段按顺序执行，任一失败立即发布 `end`（不注册请求路由）：

| 序号 | 检查 | 失败码 |
|---|---|---|
| 1 | 帧可解析、含 `Connect-Frame` | `Internal` |
| 2 | `Connect-Protocol-Version` 存在且可解析为整数 | `InvalidArgument` |
| 3 | `Connect-Protocol-Version == 1` | `Unimplemented` |
| 4 | `Connect-Procedure` 存在、以 `/` 开头、可拆成非空 service/method，且 method 不含 `.` | `InvalidArgument` |
| 5 | `Connect-Procedure` 的 service 与当前订阅所属 service 相同 | 静默丢弃（不回 `end`，见 §2.2.1） |
| 6 | 收到的 subject 等于由 `Connect-Procedure` 正向计算的 `<subjectPrefix>.<serviceToken>.<methodToken>`（§2.1） | `InvalidArgument` |
| 7 | `respInbox` 校验（§2.3） | `Internal` |
| 8 | `Connect-Codec` 在支持列表内 | `Unimplemented` |
| 9 | `Connect-Content-Encoding` 在支持列表内（`identity` 恒支持） | `Unimplemented` |
| 10 | `Connect-Window` 合法：非负、不超过实现上限 `2^31-1`；`Connect-Timeout-Ms` 非负且不超过实现上限 | `InvalidArgument` |
| 11 | `Connect-Has-Message` / payload 一致；`Connect-Compressed` 与编码一致 | `Internal` |
| 12 | 声明的 `Connect-Stream-Type` 不是 `unary`（一元必须是单消息，§13.1） | `Unimplemented` |
| 13 | 并发信号量可获取 | `ResourceExhausted` |
| 14 | 请求路由注册成功（实例池仍在接受调用） | `Unavailable` |

> 第 2、3 行的拆分是对 connect 的一处有意扩展：connect 对「缺 header」和「版本不符」都返回 `InvalidArgument`（`connecthttp/protocol_connect.go:1497`）。NATS 没有 HTTP 内容协商可做降级，因此需要把「服务端根本不认识这个版本」区分出来，让客户端有机会换实现或换版本。

除第 5 步外，任一失败都发生在 `ready` 之前，因此发布的 `end` 属于 §4.1 的**提前终止**：它不是 `ready` 的后续，而是 `respInbox` 上的第一条帧。客户端仍然能收到它，因为它在发布 `open` 之前就已经订阅了 `respInbox`（§10 开头）。

通过全部检查之后：已知方法按注册表派发；未知方法走 unknown handler，core 传入的 `Spec.StreamType` 固定为 `bidi`（§5.3），但传输层 reader 仍按客户端声明值判定请求方向何时结束。

这也意味着 `end` 的编码 MUST 不依赖任何协商结果（不压缩、不需要 `ready` 中的 codec），只用 §7 的 JSON 形状。否则「codec 不支持」这类错误将无法表达。

`end` 之后服务端 MUST NOT 为该 `respInbox` 保留任何请求路由或 goroutine。

---

## 12. 状态机、协议错误与终止

本节是规范性的。实现与本节不一致时以本节为准；新增帧或状态 MUST 先修改本节。

### 12.1 客户端状态

| 状态 | 进入条件 | 允许的入站帧 | `Send`/`CloseSend` | `Receive` | 终止归属 |
|---|---|---|---|---|---|
| `new` | 构造完成，未发布 `open` | 同 `opening`（对端不得先发） | 发布 `open`（可内嵌本条消息） | 发布 `open`（无消息）后等待 | 本地 |
| `opening` | `open` 已发布，未收到 `ready` | `ready`；`end`（提前终止）；`credit`/`ping` 宽容接受；`msg`/`headers` → `Internal` | 首条已随 `open`；其余阻塞等 `ready`；`CloseSend` 排队 | 阻塞 | 本地/远端 |
| `open` | 收到 `ready` | `headers`/`msg`/`credit`/`ping`/`end`；重复 `ready` → `Internal` | 受 credit 约束，发布到 `ready` 返回的 `reqInbox` | 从 pending 取 | 远端/本地 |
| `send-closed` | `close-send` 已发布 | 同 `open` | `io.EOF` | 继续接收并补 credit | 远端/本地 |
| `ended` | 收到 `end`（含 `ready` 之前的提前终止） | 无：reader 立即移除该 `streamToken` 的路由 | `io.EOF` | 先耗尽 pending，再返回 `end` 的 error 或 `io.EOF` | 远端 |
| `aborted` | 本地 `Close`/ctx、协议错、keepalive、连接关闭 | 无：reader 已停止 | 终止错误（不是 `io.EOF`） | 丢弃 pending，返回终止错误 | 本地 |

`ended` 与 `aborted` 丢弃的 pending 通过 `StreamMetrics.PendingMessages`/`PendingBytes` 在 `StreamEnded` 中报告。

### 12.2 服务端状态

服务端在 `open` 校验通过后**先把该调用注册进实例级请求池、再发布 `ready`**（§11），因此不存在「拒绝 `ready` 之前入站帧」的状态：帧到达时池订阅已经存在，路由也在 `ready` 之前写好，握手期间到达的帧留在每调用队列里，由 reader 按序处理。

| 状态 | 进入条件 | 允许的入站帧 | `Send`/`SendHeaders` | `Receive` | 终止归属 |
|---|---|---|---|---|---|
| `starting` | `open` 通过校验，注册路由/`ready` 进行中 | 帧可先入队；任一步失败 → 回 `end`（`Unavailable`）后清理 | 阻塞：handler 尚未开始或等 `ready` 发出 | 阻塞 | 服务端 |
| `active` | `ready` 已发布，请求方向未结束 | `msg`/`close-send`/`credit`/`ping`/`cancel` | 受 credit 约束；首帧 flush headers | 从 pending 取 | 双方 |
| `rx-ended` | 收到 `close-send`，或 single-request 的首条消息 | `credit`/`ping`/`cancel`；`close-send` 幂等；`msg` → single-request `Unimplemented`、多请求 `Internal` | 正常 | 返回 `io.EOF` | 双方 |
| `ending` | handler 返回或 `end` 已发布（`finalize`、deadline `timeout`、空闲 `idle`、`abortWith`） | `cancel` 不再改变状态；其他帧忽略或不可见 | `io.EOF` 或终止错误 | 终止错误 | 服务端 |
| `aborted` | 收到 `cancel`、ctx 到期、keepalive、`Shutdown` | 无：reader 停止并移除路由 | 终止错误 | 终止错误 | 对端/服务端 |

### 12.3 帧 × 状态

「不可见」表示 reader 已停止或服务端已移除该调用的路由；此时池订阅仍存在，但 demux 找不到 token，帧在传输层被丢弃。传输层既不处理也不计数（§12.4）。

| 帧 | 客户端 `new`/`opening` | 客户端 `open`/`send-closed` | 客户端 `ended`/`aborted` | 服务端 `starting`/`active` | 服务端 `rx-ended` | 服务端 `ending`/`aborted` |
|---|---|---|---|---|---|---|
| `ready` | 握手；重复 → `Internal` | `Internal`（重复） | 不可见 | `Internal`（方向错误） | `Internal` | 不可见 |
| `headers` | `Internal` | 合并响应头；首个 `msg` 之后 → `Internal` | 不可见 | `Internal`（方向错误） | `Internal` | 不可见 |
| `msg` | `Internal` | 入队（受窗口/字节预算约束） | 不可见 | 入队；single-request 首条后转 `rx-ended` | 见 §12.2 | 忽略/不可见 |
| `close-send` | `Internal`（方向错误） | `Internal`（方向错误） | 不可见 | 标记 `rxEOF` | 幂等 | 忽略/不可见 |
| `credit` | 携带 `Connect-Consumed` 则合并；缺失 → `Internal` | 推进发送窗口；缺失 → `Internal` | 不可见 | 推进发送窗口；缺失 → `Internal` | 同左 | 忽略/不可见 |
| `ping` | 刷新 `lastSeen` | 刷新 `lastSeen` | 不可见 | 刷新 `lastSeen` | 同左 | 忽略/不可见 |
| `cancel` | `Internal`（方向错误） | `Internal`（方向错误） | 不可见 | 中止，不发 `end` | 同左 | `cancel` 不再改变状态 |
| `end` | 接受（提前终止） | 终止；pending 保留供 `Receive` 排空 | 不可见 | `Internal`（方向错误） | `Internal` | 不可见 |

### 12.4 迟到帧

迟到的定义是「该方向已经结束」：

- 客户端收到 `end` 或本地 abort 后，reader 在终止路径内立即停止并把该 `streamToken` 从 `Transport` 的池路由表移除。此后到达的帧由 demux 丢弃，`Receive` 不会看到，也不会计数；已入队的 pending 仍按 §12.1 的 `Receive` 语义读完。
- 服务端 `finalize` 发布 `end`、收到 `cancel`、deadline、keepalive 或 `Shutdown` 之后，`cleanup` 把该调用从实例池的路由表移除；池订阅本身仍在，但此后到达的帧在 demux 处被丢弃，同样不可见。
- 服务端还存在一个**路由已移除之前**的窗口：`end` 已发布、终态决定已作出（`finished`）或已进入 `terminating`，但 reader 仍可能收到已入队的帧。`handleInbound` 在入口处直接丢弃这些帧并计入内部 `lateFrames`；它们不推进接收窗口、不增加 pending、不触发任何指标。终态决定之后迟到的 `abortWith`/`timeout`/keepalive/`terminate` 也不会再发布 `end` 或追加 `publishFailures`。路由移除之后到达的帧仍由 demux 丢弃且不计数（那属于 NATS 层，不能算作传输层指标）。
- `end`/`headers` 这类终结帧发布失败时，调用仍然结束。`end` 在 `ErrMaxPayload` 时会先用 code-only 载荷重试一次（§7.2 规则 5）；重试仍失败、或失败原因不是超限时，记一条 WARN（`connectnats: failed to publish a control frame`，含 stream、procedure、帧类型与错误）并计入该调用的 `publishFailures`，同时在该调用的服务端 `StreamEnded` 中通过 `StreamMetrics.PublishFailures` 报告，解释对端为何没看到终止帧。
- 单消息一元没有帧通道：唯一响应发布失败时记同一条 WARN（`frame=status`），由该调用自己计数，并在服务端 `StreamEnded` 的 `StreamMetrics.PublishFailures` 中报告。首次发布若报 `ErrMaxPayload`，状态响应与成功响应都会先去掉 metadata/trailer 重试一次（状态保留 code 与 message，成功响应保留正文）；重试仍失败才 WARN + 计数。`StreamEnded` 仍报 handler 的终态，降级只改变对端看到的内容，不改变调用结果。
- 请求还没成为调用时的拒绝（协议校验、缺 procedure、预算/并发/关停、未知方法）由 `rejectUnary` 发布一条状态：拒绝文案会嵌入 procedure 与 subject，可能让 `len(payload)+len(headers)` 超过 `max_payload`。首次发布报 `ErrMaxPayload` 时改用 code-only header 与 code-only 正文重试一次（§7.2 规则 5），保留 `error.code`、丢弃 message 与 details；仍失败才 WARN（`frame=status`）+ 计数。这条路径没有 `StreamEnded` 回调，调用方只能从收到的 code 或自己的 deadline 推断结果。
- 请求还没成为调用时的帧式拒绝（协议校验、缺 procedure、预算/并发/关停、未知方法）由 `reject` 发布一条 `end`：拒绝文案会嵌入 procedure 与 subject，可能让 `len(payload)+len(headers)` 超过 `max_payload`。首次发布报 `ErrMaxPayload` 时改用 code-only 载荷重试一次（§7.2 规则 5），保留 `error.code`、丢弃 message；这条路径没有每调用对象，重试仍失败、或失败原因不是超限时只记 WARN（`frame=end`，含 stream 与 procedure），不计数。调用方只能从收到的 code 或自己的 deadline 推断结果。
- 一元响应的 `Connect-Res-*` 与 `Connect-Trailer-*` 无法表示为 header 时（名字非法，或值含 CR/LF/NUL），逐条丢弃并记一条 WARN（`connectnats: dropping unrepresentable response metadata`，含 `kind`、`name` 与原因）；若整条消息因这些 header 超过 `max_payload`，则整体去掉 metadata/trailer 后重试一次（§7.2 规则 5），响应本身照发。这与帧路径丢弃非法 trailer 键与值的取向一致（§7.3），也避免把 handler 的命名错误报成调用方的 `InvalidArgument`。
- `opening` 阶段的取消不是迟到帧：按 §10.5 的宽限期处理，宽限期内收到 `ready` 仍会发布 `cancel`。

`lateFrames` 仍是内部计数，不对外暴露 API。`publishFailures` 通过 `StreamMetrics.PublishFailures` 仅在服务端 `StreamEnded` 报告，计的是**失败的终态发布尝试次数**，不是失败的帧：帧流统计 `headers`/`end` 控制帧，单消息一元统计唯一的 `status` 响应；一次发布尝试无论内部是否做过单次 `ErrMaxPayload` 降级重试，失败后只计 1。同一 `end` 帧在 `abortWith`/`timeout`/`keepaliveIdleExpired` 中发布失败后，`finalize` 仍会再试一次，若再次失败会再计 1；因此帧流单次调用最多 3（`headers` 1 次 + `end` 最多 2 次），一元最多 1。`finalize` 作出终态决定后，迟到的终止路径不再发布或计数；一元 `cleanup` 只等待状态发布尝试及其计数，不等失败 WARN 日志落盘。`StreamStarted` 与客户端回调恒为零，不新增回调。1.0 只冻结日志消息与字段名（含 `stream`、`procedure`、`frame`，以及元数据丢弃记录的 `kind`、`name` 与 `error`），不冻结日志实现细节；`StreamMetrics.PublishFailures` 的口径由本节与字段注释定义。

### 12.5 错误映射

| 情况 | 判定方 | 结果 |
|---|---|---|
| 未知 `Connect-Frame` | 双方 | `Internal`，本地终止 |
| 缺 `Connect-Frame` | 双方 | `Internal`（NATS 状态消息除外，见 §3.1） |
| NATS 状态消息 `Status: 503` | 客户端 | `Unavailable` |
| NATS 状态消息，其他 `Status` | 客户端 | `Unavailable`，记录 `Status`/`Description` |
| 对端在本端 keepalive 超时内没有任何帧 | 双方 | 客户端 `Unavailable`；服务端取消 handler ctx 且不发 `end`（§9） |
| `ready` 之前收到 `end` | 客户端 | 接受（提前终止），按 payload 的 `error` 终止 |
| `ready` 重复出现 | 客户端 | `Internal` |
| `ready` 缺 `Connect-Protocol-Version` | 客户端 | 接受（该 header 在 `ready` 上可选，见 §13.5） |
| `ready` 的 `Connect-Protocol-Version` 不可解析或不等于 `1` | 客户端 | `Internal`（对端已回应本次调用，不是「方法未实现」） |
| `msg` 或 `headers` 在 `ready` 之前出现 | 客户端 | `Internal` |
| `credit` 或 `ping` 在 `ready` 之前出现 | 客户端/服务端 | 宽容接受（发送方仍 MUST NOT 提前发送，见 §4.1 规则 10） |
| `Connect-Seq` 跳号 | 双方 | `DataLoss` |
| `sub.Dropped() > 0` | 双方 | `DataLoss` |
| `end` 之后收到任何帧 | 客户端 | 不可见（§12.4） |
| 重复 `close-send` | 服务端 | 幂等（`rxEOF` 已置时忽略） |
| `close-send` 之后收到 `msg` | 服务端 | single-request `Unimplemented`；多请求 `Internal` |
| `cancel` 之后收到任何帧 | 服务端 | 不可见（§12.4） |
| `end` 负载非法 JSON | 客户端 | `Internal` |
| `end` 负载 `error.code` 未知 | 客户端 | `Unknown`（保留 message/details） |
| `reqInbox` 上出现 `ready`/`headers`/`end` | 服务端 | `Internal` |
| `Connect-Compressed: 1` 但编码为 `identity` | 双方 | `Internal` |
| 压缩/解压失败 | 双方 | `Internal` |
| `reqInbox` 上出现 `Connect-Res-*`（或反之） | 双方 | `Internal` |
| header 值含 CR/LF | 接收方 | `InvalidArgument` |
| 标量 header 重复出现（含 `Connect-Timeout-Ms`、`Connect-Window`） | 双方 | `Internal` |
| 池订阅被拒（ACL / `max_subscriptions`），包括连接此前已报过同类错误 | 双方 | `PermissionDenied` / `ResourceExhausted`（判定见 §2.2） |

### 12.6 终止后的行为

- 客户端：`Receive` 返回终止错误（粘性）；`Send` 的返回值取决于终止来源——远端 `end` 之后返回 `io.EOF`（connect 约定），本地检测到的故障（`DataLoss`、keepalive 超时、ctx 取消）返回同一个终止错误；资源在首次终止时释放一次。
- 服务端：`Receive` 返回终止错误；`Send` 返回终止错误；`finalize` 只执行一次。

---

## 13. 版本、形态与取消

### 13.1 唯一版本：`1`

本协议只有一个线协议版本：`Connect-Protocol-Version: 1`。1.0.0 冻结它；不兼容的修改必须提升版本号并在那时才定义下一版的内容与兼容策略（§13.5）——1.x 不维护双版本、不做能力协商、不提供兼容矩阵。

同一版本内有两种请求形态，由消息是否带 `Connect-Frame` 区分：

| 流型 | 形态 | 请求方向 | 响应方向 |
|---|---|---|---|
| Unary | 单消息 | 一条消息发布到 `<prefix>.<service>.<method>`（参与 queue group） | 一条消息发布到请求方的 `respInbox` |
| Server / Client / Bidi | 帧 | `open` + 帧序列（§4） | `ready` + 帧序列 + `end` |

判别是结构性的：服务端先看 `Connect-Frame`。带该 header 的按 §11 走帧式 `open`；不带则按单消息一元处理。两者不互相降级——声明为 `unary` 的 `open` 回 `Unimplemented`（§11 步骤 12），流式方法收到单消息请求同样回 `Unimplemented`（`"the single-message form is unary only"`），都不会运行 handler。

单消息形态不是「帧形态的子集」：它没有 `open`、`ready`、`reqInbox`、`close-send`、`credit`、`ping`、`end`。请求方向与响应方向的结束、状态与 trailer 都由那一条消息承担（§10.1）。

| 成员 | 载体 | 说明 |
|---|---|---|
| 请求 | 一条消息发布到 `<prefix>.<service>.<method>` | 无 `Connect-Frame`；`Connect-Protocol-Version`、`Connect-Procedure`、`Connect-Codec`、`Connect-Content-Encoding`、`Connect-Accept-Encoding`、`Connect-Timeout-Ms`、`Connect-Req-*` 在 header 上 |
| 响应 | 一条消息发布到请求方给出的 `respInbox` | 成功：正文是 codec 编码的消息，header 带 `Connect-Res-*` 与 `Connect-Trailer-*`；失败：`Connect-Error-Code` / `Connect-Error-Message` 在 header 上，正文是 end-stream JSON（§7），因此 `details` 与 `debug` 不丢失 |
| 取消 | `<prefix>.<service>._cancel.<streamID>` | 客户端从 `respInbox` 的 token 派生 `streamID`；服务端每个实例对该子树一条常数订阅，无 ack，未持有该调用的副本直接丢弃（§13.3） |

单消息请求的 header 校验：

- `Connect-Protocol-Version` 必需：缺失或不可解析为整数是 `InvalidArgument`，不等于 `1` 是 `Unimplemented`。与帧形态一致，理由见 §11 第 2、3 行的拆分。
- `Connect-Procedure` 必需，且 MUST 能解析为 `/service/method`、正向映射回收到的 subject、service 等于当前订阅所属服务。服务名可嵌套，同一 subject 可能命中多条订阅（§13.2）。
- `Connect-Codec` 与压缩沿用 §5.4 的协商：响应编码由 `negotiateCompression` 选出，错误码与帧形态相同。
- 请求元数据用 `Connect-Req-*`，trailer 用 `Connect-Trailer-*`；值的合法性同 §6.4。

### 13.2 单消息一元的服务端处理顺序

服务端按顺序判定，任一失败只发一条状态消息，或在无法安全回复时直接丢弃；不运行 handler：

| 序号 | 检查 | 失败处理 |
|---|---|---|
| 1 | `msg.Reply` 非空 | 丢弃（没有可回复的地址） |
| 2 | subject 的属主是当前订阅 | 丢弃（非属主不应答） |
| 3 | header 可 canonicalize | `Internal` |
| 4 | header 总量不超过 `WithHeaderMaxBytes` | `ResourceExhausted` |
| 5 | `Connect-Protocol-Version` 存在且可解析 | `InvalidArgument` |
| 6 | `Connect-Protocol-Version == 1` | `Unimplemented` |
| 7 | `Connect-Procedure` 存在、可解析为 `/service/method` | `InvalidArgument` |
| 8 | procedure 的 service 等于当前订阅所属 service | 丢弃（嵌套服务的另一条订阅会应答） |
| 9 | procedure 正向映射回收到的 subject | `InvalidArgument` |
| 10 | 注册的流型是 `unary` | `Unimplemented` |
| 11 | 请求正文不超过 `WithStreamMaxBytes` | `ResourceExhausted` |
| 12 | 并发信号量可获取 | `ResourceExhausted` |
| 13 | `Connect-Codec` 在支持列表内、压缩可协商、`Connect-Timeout-Ms` 合法、`respInbox` 结构合法 | `Unimplemented` / `InvalidArgument` / `Internal` |
| 14 | 调用登记成功（服务未关闭） | `Unavailable` |

**服务名嵌套时只有一个属主**：服务名允许含点，`acme.ping` 与 `acme.ping.v1.PingService` 可以同时挂载，此时对后者的调用也会命中前者的订阅。单消息请求携带 `Connect-Procedure`，服务端像校验 `open` 一样校验它：能解析为 `/service/method`、映射回收到的 subject、且 service 等于当前订阅的服务名；非属主订阅在解码前静默丢弃（`TestUnaryNestedServiceNamesExecuteOnce`）。少了这条判断，同一个请求会被两条订阅各执行一次 handler，客户端只看到其中一条响应，副作用却发生了两遍。`Mount` 同时维护 `subject → 属主服务名` 的表，用于已注册方法的快速判定；未注册方法由 procedure header 判定归属并交给 `Server` 的 unknown handler。

**拒绝路径也要校验回复地址**：未知版本、不支持的流型、并发超限，以及 unknown handler 拒绝的方法，最终都只发一条状态消息，地址取自请求的 `Reply`。它来自对端，所以发布前必须通过 `validateInbox`（必须以 `<inboxPrefix>.` 开头、无通配符、以 `.resp` 结尾）；非法地址直接丢弃，否则服务端会被当成任意 subject 的发布者（`TestRejectUnaryDropsInvalidReply`）。帧形态的 `reject` 一直如此，单消息形态必须自己补上。

**关闭与排空**：单消息一元没有 `end` 帧，因此 `Shutdown` 对每个在途调用发布一条 `Unavailable` 状态，作为它唯一的响应，同时取消 handler 的 ctx，并等 handler 真正退出后才返回——与帧形态的 `end` + `Unavailable` 同义（`TestShutdownAbortsUnaryCalls`）。登记发生在 `closed` 检查之内，所以与 `Shutdown` 竞态的请求会被拒绝，而不是在排空开始后启动 handler。

### 13.3 取消寻址与可信边界

取消的信道取决于是否存在每调用的请求方向通道：

| 形态 | 取消寻址 | 建链往返 | 一条取消的投递数 |
|---|---|---|---|
| 流式（帧） | `reqInbox` 上的 `cancel` 帧 | 2 RTT（`open` → `ready`） | 1（精确命中持有者） |
| 一元（单消息） | 服务级 `_cancel.>` 订阅 | 1 RTT | 该服务的副本数 N |

流式调用已经有 `ready` 建立的每调用 `reqInbox`，取消沿用它，代价为零；一元调用刻意去掉了 `ready`，也就没有那条通道。客户端在收到响应前不知道哪个副本持有该调用，要么先问一次（一次 ack，多一个往返），要么向该服务的所有副本广播（扇出 N）。因此「帧 + 扇出 1 + 1 RTT」不存在。当前的取舍是保留「无握手、1 RTT」，接受取消扇出 N：N 由 queue group 的副本数决定，取消是低频事件。

留待后续讨论的选项（未定，不改变当前实现）：

1. 若愿意付一次 ack，可把取消收回帧形态，扇出回到 1；与流式取消的差别是用 ack 替代 `ready`，而不是复用 `reqInbox`。
2. 若坚持「取消必须是帧」的命名，唯一自洽的形态是请求里携带 `Connect-Cancel-Subject`、由服务端按调用订阅；那是 ADR-028/029 明确排除的每调用订阅，订阅数随并发增长，不采纳。
3. 若未来出现第二条控制消息且写者不同（服务端 → 客户端 ack、drain、真正的 credit 控制），再评估是否为控制指令单独设一个 subject 根；触发条件与 `$` 前缀的实测结论见 `decisions.md` Q3。

**取消不绑定调用者身份**：`streamID` 来自请求的 `Reply`，同一账号内能看到该请求的客户端都能拼出 `<prefix>.<service>._cancel.<streamID>`。服务端把 subject 里的 service token 与调用的注册服务名比对，相等才生效，因此写进另一个服务子树的取消不会误伤该调用（`TestCancelOtherServiceDoesNotCancelCall`）；但 service token 不是凭据——它可以从任何方法 subject 推出，前缀范围可写的发布者照样能伪造。能取消的前提是「能看到请求 + 能写目标服务的 `_cancel.>`」，不需要猜 token，也不需要知道哪个副本持有调用。因此这一层的边界只能由 NATS 账号与 ACL 提供；当前部署是一个应用一个账号、调用方 subscribe 只到自己的 inbox，`Reply` 对其他调用方不可见，这条路径不可达，残余风险是同应用内被攻陷的客户端。取消在响应发出后失效，暴露窗口等于调用持续时间。对端取消不回响应（正常取消时调用者本地已经结束），所以被冒名取消的一方看到的是：服务端 handler 被中止、指标记为 `Canceled`，自己却仍在等，直到自己的 deadline。未知、已完成与跨服务的 streamID 一律静默丢弃，重放不影响后续调用，取消风暴只终止一次（`TestCancelUnknownStreamIDIsIgnored`、`TestCancelReplayAfterCompletionIsIgnored`、`TestCancelStormEndsCallOnce`）。细节、实测与一个未实现的将来选项见 `decisions.md`「Q3 补充：取消的可信边界」。

同一 `streamID` 在同一个服务实例内只允许一个活跃的一元调用：后到的请求在安装路由前被拒绝（`InvalidArgument`），不会覆盖先到的路由，因此上面「未知与已完成一律静默丢弃」的规则不会被撞键变成串话（`TestUnaryStreamIDCollisionIsRejected`）。这条拒绝只覆盖本实例的活跃调用；不同副本之间不共享 `cancelRoutes`，同一 `streamID` 落在不同副本上仍然各自独立。

方法订阅与 `_cancel.>` 订阅在服务端是两条普通 NATS 订阅，nats.go 用不同的分发 goroutine 处理；客户端在请求发出后立刻取消时，取消可能先于请求的 `registerUnary` 被处理。为消除这个竞态，服务端把未命中路由的取消按 `(service, streamID)` 短暂保留（TTL 5s、最多 1024 条，`Shutdown`/`closePool` 清空；满时先清理过期条目，仍满则丢弃新条目），该请求随后注册时消费该条目并在 handler 启动前取消（handler ctx 为 `context.Canceled`，`StreamEnded` 记 `Canceled`，不发送响应）。跨服务取消与路由已存在但服务名不匹配的取消仍然忽略；已完成调用的重放要影响后续调用，必须命中同一随机 `streamID` 且落在 TTL 内——新调用的随机 streamID 不受影响（`TestCancelReplayAfterCompletionIsIgnored`、`TestPendingUnaryCancelCancelsLateRegistration`）。

客户端在本地中止调用时（`Transport.Close`/`Shutdown`、响应池丢失）也会发布同一条取消：帧形态在 `ready` 之后、单消息形态在请求发出之后尽力而为，连接已断时发布失败。服务端因此能在 `Shutdown` 之前停止 handler，而不是等自己的 deadline；连接已断时没有通道，只能等 deadline 或 `Service.Shutdown`（`docs/stream-lifecycle.md` §2、§4）。

**`_cancel` 是保留 token**：它占据方法名的位置，后接 `streamID`。取消 subject 比同服务的方法 subject 多一个 token，且 `._cancel.>` 至少要求 `_cancel` 后还有一段，因此名字恰好为 `_cancel` 的方法与取消 subject 不会互相投递——这一点由 NATS 的精确匹配加通配语义保证，由 `TestCancelSubjectDoesNotOverlapMethodSubjects` 覆盖（§14 条目 26）。具体约束有三条：

- 方法名以 `_cancel/` 开头（例如 `/svc/_cancel/status`）时，subject 会落进取消子树：每一条取消广播都会同时被当作一次该方法的调用。`Mount` 直接以 `InvalidArgument` 拒绝这种注册（`TestMountReservesTheCancelSubtree`）；名字恰好是 `_cancel` 的方法仍然合法。
- Proto 侧挡不住这条：`protoc` 接受以 `_` 开头的标识符（实测 `rpc _cancel` 编过，描述符与生成代码都保留 `_cancel`），但 `buf lint` 的 STANDARD 规则要求 PascalCase 并报错。规范工具链会劝退、`protoc` 不会、手写 `connect.Spec` 更不会，所以校验只能落在 `Mount`。
- 服务名中不得出现 `._cancel.` 这一段（服务名允许含点）。它不会影响路由，但会让取消 subject 出现两个 `_cancel` 标记；当前实现取最后一个标记，因此只是可读性问题。

**标识不可预测**：本节的 `streamID` 就是 `respInbox` 的 `streamToken`（一元）或服务端生成的 `routeToken`（流式），两者都是 `crypto/rand.Text()` 的 128 位随机串（§2.1、ADR-036）。因此“猜下一个 token”不是路径：旁观者要么直接读到请求的 `Reply`，要么无从上手。这并不改变本节的结论——取消不绑定调用者身份，能看到 `Reply` 且能写目标服务 `_cancel.>` 的发布者照样可以伪造，边界仍在 NATS 账号与 ACL。

1.0.0 固定为上表第 2 行（一元 = 服务级取消广播），理由是去掉 `ready` 屏障正是单消息一元的收益来源；消息数与饱和吞吐的门槛（≥1.6×、顺序延迟不回归）与实测见 `decisions.md` 的「Q3 实测结论」一节。

### 13.4 与 1.0 之前形态的关系

1.0.0 之前，同一份代码里存在过两种一元写法：v0.2 的帧式一元（`open`/`ready`/`reqInbox`，`Connect-Protocol-Version: 2`），与原型中的版本 3 单消息一元。1.0.0 把它们合并成 §13.1 的两种形态：

- 一元 = 单消息（原版本 3 的形状）；
- 流式 = 帧（原版本 2 的形状，服务端持有 `reqInbox`）；
- 两者都声明 `Connect-Protocol-Version: 1`。

这次合并不提供任何兼容代码：帧式一元的入口、`WithProtocolVersion3`、版本的字面量都已删除。0.x 的线协议没有承诺过稳定，1.0.0 是第一份冻结的规范。

### 13.5 兼容性规则

`Connect-Protocol-Version` 的强制程度两侧不对称：帧形态中 `open` 上必需，缺失或不可解析为 `InvalidArgument`（§11 步骤 2）；`ready` 上可选，理由是客户端已在 `open` 中声明自己的版本，`ready` 的版本只是回执而非协商输入；出现时必须等于 `1`，不可解析或不符按本地协议错误 `Internal` 终止（§12.5），而不是 `Unimplemented`——对端已经回应了本次调用，说明方法存在。单消息形态只有一条请求，版本在请求上必需，判定见 §13.1。

1. 破坏性变更 MUST 提升 `Connect-Protocol-Version`。该版本号描述的是「Connect-over-NATS」这一协议的版本，不是 Connect 协议本身的版本，也不与 HTTP 上的 `Connect-Protocol-Version` 互相约束。沿用同名是因为两者都表示「本次交互所用的 Connect 系线协议版本」；本协议只跑在 NATS subject 空间上，与 HTTP 上的 Connect 报文互不交集，因此同名不会产生跨传输的歧义。
2. 新增 **可选 header** 属于兼容变更；接收方 MUST 忽略未知的 `Connect-*` header（`Connect-Frame` 除外）。
3. 新增 **帧名** 不属于兼容变更：接收方 MUST 把未知 `Connect-Frame` 判为 `Internal`。因此新帧必须通过提升版本号引入，而不是「忽略即兼容」。
4. 新增 `Stream-Type` 值属于兼容变更；接收方按注册表权威处理（§5.3）。
5. `end` 的 JSON 允许新增字段；接收方 MUST 忽略未知字段。
6. `end` 的顶层结构（`error` / `metadata`）与 connect 的 end-stream message 一致，因此**不得**在本协议内改名或重排语义；若要换编码，MUST 提升版本号。

下一版（出现不兼容需求时）才定义 v2 的内容与兼容策略；1.x 只发布兼容变更，不预埋双版本代码。

### 13.6 什么会触发 v2

v2 不是「有空就加功能」的版本。只有下面这些**线协议层面**的需求出现时才提升 `Connect-Protocol-Version`，且一次只提升到 `2`，不并行维护两套：

| 需求 | 为什么 1.x 做不到 |
|---|---|
| 逐帧可靠投递（at-least-once） | core NATS 不重传；要 ack 就必须给每帧加确认帧与重传窗口，等于换一套流控 |
| 超过 `max_payload` 的大消息分块 | v1 规定一条消息一条帧，分块需要新的帧头标识与重组状态 |
| 单 subject 多路复用 | v1 用两个 per-RPC subject 把流钉在接单实例上；共享 subject 需要帧内 `stream_id` 与派发层重写 |
| 保留 `end` 结构以外的终止语义 | `end` 与 connect 的 end-stream message 同形（§13.5 第 6 条），改名或改编码必须提版本 |
| 新增必选帧或改既有帧语义 | 未知 `Connect-Frame` 是 `Internal`（§13.5 第 3 条），「忽略即兼容」不成立 |

不属于上表的需求走 1.x 的兼容变更：新增可选 header、新增 `Stream-Type` 值、`end` 新增字段、新增 `WithXxx` 选项与默认值调整。JetStream、自动重试、服务注册中心不在 v1.0 范围内，也不构成 v2 的理由——它们是传输之外的能力（见 `design.md` §1.3）。

---

## 14. 一致性检查清单（实现自测）

「证据」列指向覆盖该条的测试；`go test -count=1 ./...` 全绿即表示这些条目通过。`TestServerEarlyTermination` 的 `unknown codec` 子用例只通过 `end` 回传错误，不经过消息 codec。

| # | 检查项 | 证据 |
|---|---|---|
| 1 | `Connect-Seq` 严格递增：`open` 内嵌消息占用 `Seq=1`，后续帧从 `2` 开始；缺口、重复、乱序按 `DataLoss` 终止 | `TestSeqGate`、`TestServerUnaryRoundTrip`、`TestClientRejectsSequenceFaults`、`TestServerRejectsSequenceGap` |
| 2 | `ready` 之前只允许 `open`，`close-send`/`credit`/`ping` 均排队到 `ready` 之后 | `TestClientRejectsFramesBeforeReady`、`TestClientToleratesControlFramesBeforeReady` |
| 3 | `open` 内嵌消息时 `Connect-Has-Message: 1` 与 payload 同时存在；空消息不被误判为「无消息」 | `TestValidateOpenEmptyMessage`、`TestValidateOpenExtras`、`TestServerEarlyTermination` |
| 4 | `end` 是 `respInbox` 的最后一条，`cancel` 是 `reqInbox` 的最后一条 | `TestServerFramesAfterCancelInvisible`、`TestClientLateFrameAfterEndInvisible` |
| 5 | `end` 的 `metadata` 在 `Receive` 返回 `io.EOF` 之前写入 `ResponseTrailer` | `TestServerStreamTrailers` |
| 6 | `end` 的 `error.code` 未知时保留 message/details 并落到 `Unknown` | `TestEndStreamUnknownCode` |
| 7 | 客户端从 `end` 解出的错误标记了 `WithRemote()` | `TestEndStreamRoundTrip` |
| 8 | `Connect-Consumed` 单调不减，丢一帧不会导致永久卡死 | `TestSendWindow`、`TestFlowControlDetectsDroppedFrames` |
| 9 | `sent - consumed <= peerWindow` 在发送前校验；`consumed <= sent`，超出按 `DataLoss` 终止 | `TestFlowControlPeerExceedsWindow`、`TestFlowControlClientRejectsExcessMessages`、`TestSendWindowRejectsCreditBeyondSent`、`TestFlowControlClientRejectsCreditBeyondSent`、`TestServerRejectsCreditBeyondSent` |
| 10 | header 名 canonicalize 后再比较；CR/LF 在发送前拒绝 | `TestCanonicalizeHeaders`、`TestMetadataRejectsCRLF` |
| 11 | `-Bin` 值使用 `connect.EncodeBinaryHeader`；`error.details[].debug` 是 JSON 值而非 base64 | `TestMetadataRoundTrip`、`TestEndStreamRoundTrip` |
| 12 | `Connect-Window`/`Connect-Seq`/`Connect-Consumed` 的数值解析拒绝负数与溢出 | `TestParseDecimal`、`TestHeaderInt` |
| 13 | 服务端对 `respInbox` 做前缀与通配符校验；`ready` 中的 `reqInbox` 用客户端自己的 `inboxPrefix` 做同构校验 | `TestServerIgnoresInvalidReply`、`TestValidateReadyRejectsBadRequestSubject`、`TestValidateInbox`、`TestClientRejectsReadyOutsideInboxPrefix` |
| 14 | `open` 中出现 `Connect-Request-Subject` 时被忽略，不影响路由或校验 | `TestValidateOpenIgnoresRequestSubject`、`TestServerIgnoresInjectedRequestInbox` |
| 15 | `open` 的 `Connect-Protocol-Version` 缺失或不可解析为 `InvalidArgument`，不等于 `1` 返回 `Unimplemented` | `TestServerEarlyTermination`、`TestValidateOpenFailures` |
| 16 | 控制帧与 `end` 不压缩；`Connect-Compressed` 只在编码非 `identity` 时出现 | `TestCompressionOnlyWrapsMessages` |
| 17 | `end` 的 JSON 不经过消息 codec，因此 codec 协商失败时错误仍能表达 | `TestServerEarlyTermination`（`unknown codec` 子用例只靠 `end` 回传错误） |
| 18 | `ready` 之前的 `end`（提前终止）被当作正常终止处理，reader 不会卡在等 `ready` | `TestClientAcceptsEarlyEnd` |
| 19 | `Status` 状态消息（尤其 `503`）在解析帧之前被识别，映射为 `Unavailable` | `TestClientUnaryNoResponders` |
| 20 | 客户端响应池与服务端请求池都检查 `subscription.Dropped()`；每流队列满时以非阻塞方式报告 `DataLoss`，不影响其他流 | `TestNextPoolDrop`、`TestTransportRunPoolAbortsCallsOnNewDropOnce`、`TestTransportPoolDropKeepsAcceptingCalls`、`TestTransportPoolOverflowIsIsolated`、`TestStreamBudgetClientRejectsSlowConsumer`、`TestServicePoolDropKeepsAcceptingCalls` |

条目 1–20 针对帧形态（流式调用）。单消息一元（§13.1）由下列条目覆盖：

| # | 检查项 | 证据 |
|---|---|---|
| 21 | 一元是一条请求、一条响应，不存在 `open`/`ready`/`reqInbox` | `TestUnaryRoundTrip` |
| 22 | 错误码与 trailer 由那一条响应承载，不经 `end` 帧 | `TestUnaryMethodError`、`TestUnaryMetadataAndTrailer` |
| 23 | 沿用同一套消息编码与压缩；无订阅者时 `503` 映射为 `Unavailable` | `TestUnaryCompressed`、`TestUnaryNoResponders` |
| 24 | 帧式一元 `open` 被拒为 `Unimplemented`，且不运行 handler | `TestServerRejectsFrameUnaryOpen` |
| 25 | 取消经服务级 `_cancel.>` 广播，只有持有该调用的副本被取消，其余丢弃 | `TestUnaryCancelReachesTheReplicaThatHoldsTheCall`、`TestUnaryClientCancel` |
| 26 | 名为 `_cancel` 的方法与取消 subject 互不投递；`Mount` 拒绝落在取消子树里的方法名 | `TestCancelSubjectDoesNotOverlapMethodSubjects`、`TestMountReservesTheCancelSubtree` |
| 27 | 一元调用在客户端与服务端各报告一次 `StreamStarted` 与 `StreamEnded` | `TestUnaryReportsMetrics` |
| 28 | 一元调用被 `Shutdown` 终止：客户端收到 `Unavailable` 作为唯一响应，`Shutdown` 等 handler 退出后才返回 | `TestShutdownAbortsUnaryCalls` |
| 29 | 服务名嵌套时只有属主订阅应答，非属主在解码前丢弃，同一请求不会执行两次 | `TestUnaryNestedServiceNamesExecuteOnce` |
| 30 | 单消息形态的拒绝状态只发往通过 `validateInbox` 的回复地址；非法地址丢弃，服务端不会向任意 subject 发布 | `TestRejectUnaryDropsInvalidReply` |
| 31 | 取消的负向空间：未知/已完成 streamID 静默丢弃，跨服务（service token 不符）不命中，取消风暴只终止一次 | `TestCancelUnknownStreamIDIsIgnored`、`TestCancelReplayAfterCompletionIsIgnored`、`TestCancelOtherServiceDoesNotCancelCall`、`TestCancelStormEndsCallOnce`、`TestCancelSameAccountCanForgeLiveStreamID` |
