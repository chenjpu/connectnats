# connectnats 线协议规范

| 项目 | 内容 |
|---|---|
| 状态 | Draft v0.1（规范性文档） |
| 协议版本 | `1`（`Connect-Nats-Version: 1`） |
| 依赖 | connect-go v2 的 `connect.Spec` / `connect.Code` 语义；nats.go v1.56+ 的 header 支持 |
| 关联文档 | [design.md](design.md)、[development-plan.md](development-plan.md) |

本文中的 **MUST**、**MUST NOT**、**SHOULD**、**MAY** 按 RFC 2119 解释。

---

## 1. 术语

| 术语 | 含义 |
|---|---|
| procedure | connect 的 RPC 路径，形如 `/pkg.Service/Method`，首字符为 `/` |
| open subject | 由 procedure 派生、承载 `open` 帧的 NATS subject |
| `reqInbox` | 单个 RPC 内客户端发布、服务端订阅的 subject |
| `respInbox` | 单个 RPC 内服务端发布、客户端订阅的 subject |
| C→S / S→C | 客户端到服务端 / 服务端到客户端 |
| 数据方向 | 只承载 `msg` 帧的语义方向；由 `close-send` 关闭 |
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
service sub  : <subjectPrefix>.<serviceToken>.>
reqInbox     : <inboxPrefix>.<nuid>.<streamToken>.req
respInbox    : <inboxPrefix>.<nuid>.<streamToken>.resp
```

- `subjectPrefix` 默认 `connect.rpc`，可配置，MUST 不含通配符与空白。
- `serviceToken` = procedure 去掉前导 `/` 后、第一个 `/` 之前的部分。
- `methodToken` = 第一个 `/` 之后的部分。
- procedure 中出现第二个 `/` 时，`methodToken` 为其后全部内容，且 `/` MUST 被替换为 `.`（保护 subject 层级）。
- `serviceToken`、`methodToken` MUST 非空，MUST NOT 含空白、`*`、`>`。
- `inboxPrefix` 默认 `_INBOX`。
- `streamToken` 为 22 字符以上的不可预测随机串（推荐 NUID 或 16 字节 base32）。
- `nuid` 为该连接级随机串，可由 `nats.Conn.NewInbox()` 派生，仅用于让同一客户端的 inbox 聚在同一子树，便于 ACL 收窄。

示例：

```
procedure   /connect.ping.v1.PingService/Ping
open        connect.rpc.connect.ping.v1.PingService.Ping
service sub connect.rpc.connect.ping.v1.PingService.>
reqInbox    _INBOX.A1B2C3.<streamToken>.req
respInbox   _INBOX.A1B2C3.<streamToken>.resp
```

### 2.2 订阅规则

- 服务端 MUST 按 **service 子树**订阅（一个服务一个订阅），并在进程内按完整 open subject 路由到 `connect.Spec`。
- 服务端 MUST NOT 同时订阅「每个方法一个精确 subject」与「catch-all 通配」，因为 NATS 无最长匹配，同一条消息会被多个订阅各投递一次。
- 服务端 MUST 在同一个订阅上使用 queue group，使 `open` 只在实例间负载均衡一次。
- `open` MUST NOT 被再次转发；同一 RPC 的后续帧 MUST 只出现在 `reqInbox` / `respInbox` 上。

### 2.2.1 前缀重叠的订阅

service 名本身含 `.`（如 `connect.ping.v1.PingService`），因此订阅 `connect.rpc.connect.ping.>` 也会收到 `connect.rpc.connect.ping.v1.PingService.Ping`。当同一进程同时挂载 `connect.ping` 与 `connect.ping.v1.PingService` 两个服务时，一条 `open` 会被两个订阅各投递一次。

处理规则（MUST）：

- 服务端在解析 `open` 后，MUST 校验 `Connect-Procedure` 的 service 部分与「当前订阅所属 service」完全相等；
- 不相等时 MUST **静默丢弃**：不回复 `end`、不占用并发名额、不建立订阅、不计为协议错误（可加计数指标）；
- 之所以不能回复 `Unimplemented`：真正的实例也会收到同一条 `open`，两个 `end` 竞争会让客户端提前终止。静默丢弃是唯一安全的选择。

这项校验同时也把「procedure 与 subject 不一致」的伪造请求挡在路由之外。

### 2.3 服务端对 subject 的校验（安全）

服务端收到 `open` 后 MUST 校验，任一失败即 `Internal` 终止且不建立订阅：

1. `Connect-Request-Subject` 存在、非空、以 `<inboxPrefix>.` 开头；
2. 该值 MUST NOT 含空白、`*`、`>`、`/`、以 `.` 结尾；
3. `msg.Reply`（即 `respInbox`）同样满足 1、2；
4. `reqInbox` 与 `respInbox` MUST 不同；
5. 去掉 `<inboxPrefix>.` 前缀后，剩余部分 MUST 由至少 2 个 token 组成（`<nuid>.<stream>`），且最后一个 token MUST 与方向一致（`reqInbox` 以 `.req` 结尾，`respInbox` 以 `.resp` 结尾）。`inboxPrefix` 本身 MAY 含 `.`，因此校验必须按前缀拼接后的相对部分判断，不能假设总 token 数。

理由：否则客户端可让服务端订阅 `>`，或让服务端向 `$SYS.>` 发布。

---

## 3. 消息结构

一条帧 = 一条带 header 的 NATS 消息：

```
header:
  Connect-Frame: <frame-name>
  Connect-Nats-Version: 1              # 仅 open 必需
  ...（见 §5）
payload:
  由 Connect-Frame 决定（见 §4）
```

- 发送方 MUST 使用带 header 的发布（`PublishMsg` / `RespondMsg`），MUST NOT 使用 `Publish(subject, data)` 这类无 header 形式。
- 若服务端或客户端连到不支持 header 的服务器（`nats.ErrHeadersNotSupported`），MUST 立即失败为 `Unimplemented`，不得降级为无 header 编码。
- header 名在接收侧 MUST 逐项 canonicalize。若两个不同的原始 key canonicalize 后相同，接收方 MUST 判为协议错误（`Internal`），不得自行合并，避免歧义。
- header 名 MUST 只含 ASCII 可见字符；以 `-Bin` 结尾的 key 的值 MUST 是 base64（见 §6.3）。
- 单条帧（含 header 与 payload）MUST 小于等于服务端的 `max_payload`。超限的发送 MUST 在本地失败为 `ResourceExhausted`，而不是交给 NATS 报 `ErrMaxPayload`。

---

## 4. 帧

### 4.1 帧清单

| `Connect-Frame` | 方向 | payload | 说明 |
|---|---|---|---|
| `open` | C→S | 可选：一条编码后的请求消息 | 会话首帧；唯一走 open subject 的帧 |
| `ready` | S→C | 空 | 服务端已订阅 `reqInbox`，可以开始发数据 |
| `headers` | 双向 | 空 | 只发布 header，无消息 |
| `msg` | 双向 | 一条编码后的消息 | 必须带 `Connect-Seq` |
| `close-send` | C→S | 空 | 关闭 C→S 数据方向 |
| `end` | S→C | 状态 JSON（§7） | 终止帧，`respInbox` 上的最后一条 |
| `cancel` | C→S | 空 | 客户端放弃整个 RPC，`reqInbox` 上的最后一条 |
| `credit` | 双向 | 空 | 携带 `Connect-Consumed` |
| `ping` | 双向 | 空 | 保活，无响应要求 |

规则：

1. `open` MUST 是 `reqInbox` 上第一条被发送的帧，且在 open subject 上只出现一次。
2. `ready` MUST 是 `respInbox` 上第一条帧。
3. `end` MUST 是 `respInbox` 上最后一条帧；发出后服务端 MUST NOT 再发布任何帧到该 `respInbox`。
4. `cancel` MUST 是 `reqInbox` 上最后一条帧；发出后客户端 MUST NOT 再发布任何帧到该 `reqInbox`。
5. `end` 与 `cancel` 互斥：客户端收到 `end` 后 MUST NOT 再发 `cancel`（实现 MAY 静默丢弃）。
6. `msg` MUST NOT 出现在 `ready` 之前（`respInbox`）或 `open` 之后由服务端确认订阅之前（`reqInbox`）。
7. 未知的 `Connect-Frame` 值 MUST 被判为协议错误（`Internal`）。
8. 任何缺少 `Connect-Frame` 的帧 MUST 被判为协议错误（`Internal`）。

### 4.2 各帧的必需与可选 header

| 帧 | 必需 | 可选 |
|---|---|---|
| `open` | `Connect-Frame`、`Connect-Nats-Version`、`Connect-Stream`、`Connect-Procedure`、`Connect-Stream-Type`、`Connect-Codec`、`Connect-Request-Subject`、`Connect-Window` | `Connect-Encoding`、`Connect-Accept-Encoding`、`Connect-Timeout-Ms`、`Connect-Has-Message`、`Connect-Half-Close`、`Connect-Req-*` |
| `ready` | `Connect-Frame`、`Connect-Codec`、`Connect-Window` | `Connect-Encoding`、`Connect-Res-*` |
| `headers` | `Connect-Frame` | `Connect-Encoding`、`Connect-Consumed`、`Connect-Res-*` / `Connect-Req-*` |
| `msg` | `Connect-Frame`、`Connect-Seq` | `Connect-Encoding`、`Connect-Consumed`、`Connect-Res-*` / `Connect-Req-*` |
| `close-send` | `Connect-Frame` | `Connect-Consumed` |
| `end` | `Connect-Frame` | `Connect-Code`、`Connect-Encoding`、`Connect-Trailer-*` |
| `cancel` | `Connect-Frame` | — |
| `credit` | `Connect-Frame`、`Connect-Consumed` | — |
| `ping` | `Connect-Frame` | `Connect-Consumed` |

---

## 5. Header 定义

### 5.1 保留 header

| Header | 类型 | 帧 | 语义 |
|---|---|---|---|
| `Connect-Frame` | token | 全部 | 帧名 |
| `Connect-Nats-Version` | int | `open` | 协议版本，本文为 `1` |
| `Connect-Stream` | token | `open` | 流 ID，用于日志/追踪；同一 `respInbox` 内的后续帧 MAY 省略 |
| `Connect-Procedure` | string | `open` | 完整 procedure，含前导 `/`；服务端 MUST 校验与订阅路由一致 |
| `Connect-Stream-Type` | token | `open` | `unary` / `server` / `client` / `bidi` |
| `Connect-Codec` | token | `open`、`ready` | 消息编码：`proto`、`json` 等 |
| `Connect-Encoding` | token | `open`、`ready`、`headers`、`msg`、`end` | 载荷压缩：`identity` 或压缩器名 |
| `Connect-Accept-Encoding` | list | `open` | 客户端可接受的响应压缩，逗号分隔，按偏好降序 |
| `Connect-Timeout-Ms` | int | `open` | 客户端剩余预算（毫秒）；`0` 或缺省表示无 deadline |
| `Connect-Has-Message` | bool | `open` | `1` 表示 payload 是第一条请求消息 |
| `Connect-Half-Close` | bool | `open` | `1` 表示 C→S 数据方向在 `open` 后即关闭 |
| `Connect-Request-Subject` | subject | `open` | `reqInbox` |
| `Connect-Window` | int | `open`、`ready` | 该发送方的接收窗口（消息条数），`0` 表示不限 |
| `Connect-Seq` | int | `msg` | 该方向的消息序号，首个数据消息为 `1`，严格递增 1 |
| `Connect-Consumed` | int | 任意 | 该方向累计已消费的消息条数，单调不减 |
| `Connect-Code` | token | `end` | 状态码镜像（权威值在 payload） |
| `Connect-Req-<Key>` | string | `open`、`msg`、`headers` | 请求元数据 |
| `Connect-Res-<Key>` | string | `ready`、`msg`、`headers` | 响应头 |
| `Connect-Trailer-<Key>` | string | `end` | 响应 trailer |

- `bool` 只接受 `0` / `1`；其他值 MUST 判为协议错误。
- `list` 的值 MUST 用 `,` 分隔，元素不得含逗号与空白；接收方 MUST trim 后忽略空元素。
- 数值 header 超过 `int64` 可表示范围时 MUST 判为协议错误。
- `Connect-Window` 小于 `1` 且不为 `0` 时 MUST 判为协议错误。
- `Connect-Seq` MUST 从 `1` 开始；服务端与客户端各自维护独立计数。

### 5.2 序号与 `open` 内嵌消息

`open` 的 payload 如果是第一条请求消息，则它 **占用 C→S 方向的 `Seq = 1`**，尽管该帧本身不带 `Connect-Seq`。后续 `msg` 帧必须从 `2` 开始。

```
open   (Has-Message=1)                ← 隐式 Seq 1
msg    Connect-Seq: 2
msg    Connect-Seq: 3
close-send
```

`open` 不带消息时，首个 `msg` 的 `Connect-Seq` 为 `1`。

`open` 带消息时，`Connect-Has-Message: 1` 与 payload 必须同时出现；只出现其一是协议错误。

### 5.3 `Connect-Stream-Type` 的权威性

- 服务端 MUST 以自身注册表（`Server.Specs()`）中的 `StreamType` 为权威。
- `Connect-Stream-Type` 仅用于排障与拒绝明显非法请求：若与注册表冲突，服务端 MUST 用注册表的值继续，SHOULD 记录一条警告。
- 未知 procedure 走 unknown handler 时，服务端按 `StreamTypeBidi` 构造 `Spec`，此时 `Connect-Stream-Type` 不产生约束。

---

## 6. 用户元数据映射

### 6.1 命名空间

```
Connect-Req-<Key>      →  CallInfo.RequestHeader()["<key>"]
Connect-Res-<Key>      →  CallInfo.ResponseHeader()["<key>"]
Connect-Trailer-<Key>  →  CallInfo.ResponseTrailer()["<key>"]
```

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
- 单条帧的 header 总量计入 `max_payload`；服务端 SHOULD 在 `open` 阶段限制 header 总字节（默认 64 KiB），超限返回 `ResourceExhausted`。

---

## 7. 状态载荷（`end` 帧）

### 7.1 结构

`end` 的 payload 是一个 UTF-8 JSON 对象；payload 为空等价于「成功、无 trailer」。

```json
{
  "code": "not_found",
  "message": "user 42",
  "details": [
    {
      "type": "google.rpc.RetryInfo",
      "value": "CgIIPA",
      "debug": "eyJhdHRlbXB0IjoxfQ"
    }
  ]
}
```

| 字段 | 类型 | 必需 | 语义 |
|---|---|---|---|
| `code` | string | 否 | `connect.Code` 的小写 token；缺省或 `""` 表示成功 |
| `message` | string | 否 | 错误消息 |
| `details` | array | 否 | 错误详情 |

`details[]`：

| 字段 | 类型 | 语义 |
|---|---|---|
| `type` | string | 类型名，对应 `connect.ErrorDetail.Type` |
| `value` | string | base64（无 padding）编码的字节，对应 `.Value` |
| `debug` | string | base64 编码的字节，对应 `.Debug` |

### 7.2 规则

1. `code` 未知或无法解析时，接收方 MUST 使用 `CodeUnknown`，不得使用 `CodeInternal`（对端可能更新）。
2. `end` 的 `Connect-Code` 仅作镜像，便于 `nats` CLI 观察；接收方 MUST 以 payload 为准。
3. 服务端 MUST 先对 handler 错误做 scrub（见 design.md §6.4），再序列化；MUST NOT 把本地错误的 message 直接透出给非本进程的调用方。
4. 序列化后超过 `max_payload` 时，服务端 MUST 退化为不带 `details` 的最小状态；若仍超限（极端情况），改为 `ResourceExhausted` 且 `message` 为空。
5. 成功时服务端 MAY 省略 payload（零长度），等价于 `{"code":""}`。
6. 接收方 MUST NOT 因为 payload 中的未知 JSON 字段而失败（向前兼容）。

---

## 8. 序号、窗口与 credit

### 8.1 序号

- 每个数据方向独立计数，`msg` 的 `Connect-Seq` 必须严格等于「上一条 + 1」。
- 接收方 MUST 在以下情况判定为 `DataLoss` 并终止：`Connect-Seq` 与期望不符；或 `subscription.Dropped() > 0`。
- 序号不承载重传语义；v1 无重传。

### 8.2 窗口

- `open` 的 `Connect-Window` 声明 **客户端** 能缓冲多少条 S→C 未消费消息。
- `ready` 的 `Connect-Window` 声明 **服务端** 能缓冲多少条 C→S 未消费消息。
- 发送方 MUST 保证：`sent - consumed <= peerWindow`。`peerWindow == 0` 表示不限（仅用于基准测试）。
- `sent` 为该方向已发布的 `msg` 条数（含 `open` 内嵌的第一条）。
- `consumed` 取自对端最近一次 `Connect-Consumed`，按 `max` 合并（幂等、可丢帧）。

### 8.3 credit 的发送

- `Connect-Consumed` 是累计值，不是增量。
- 接收方在 `Receive` 从内部队列取走一条后 MUST 推进本地 `recvTotal`。
- 发送时机：
  - 若 `recvTotal - lastSent >= max(1, window/2)`，立即发独立 `credit` 帧；
  - 否则 SHOULD 把当前 `recvTotal` 挂到下一个出站帧（`msg`/`headers`/`close-send`/`ping`）上。
- 接收方 MUST NOT 让 `pending` 队列长度超过自己声明的窗口；若因对端违规而超出，MUST 丢帧并判 `DataLoss`（或 `ResourceExhausted`，实现可配置，但 MUST 终止流）。

### 8.4 内存不变式

```
接收侧 channel 容量 = window + controlSlack        (controlSlack >= 8)
接收侧 pending 上限 = window
```

`controlSlack` 用于保证 credit/ping/cancel 不被数据帧挤掉。若 `window == 0`（不限），channel 容量 MUST 由 `WithReadBuffer` 显式给出，默认 1024。

---

## 9. 保活

- 任一侧在 `keepaliveInterval` 内没有发布任何帧时，MUST 发一条 `ping`（可携带当前 `Connect-Consumed`）。
- 任一侧在 `keepaliveTimeout` 内没有收到任何帧时，MUST 中止该流：
  - 客户端：`Receive` 返回 `Unavailable`，`Send` 返回 `io.EOF`；
  - 服务端：取消 handler ctx（`context.Canceled`），不发布 `end`（对端已被判死）。
- 默认 `keepaliveInterval = 30s`、`keepaliveTimeout = 90s`；`(0, 0)` 表示关闭。
- `ping` 不需要响应；它只用于刷新对端的 `lastSeen`。因此保活是单向可判定的：只要对端活着，它就会在 interval 内发点东西。

---

## 10. 各流型的规范序列

记号：`→` 为 C→S，`←` 为 S→C。

### 10.1 Unary

```
client: SUB respInbox
client: → open   Reply=respInbox  Has-Message=1  Half-Close=1  Window=Wc
                                         payload = req
server: SUB reqInbox
server: ← ready  Window=Ws
server: ← msg    Seq=1   (响应头随此帧)
server: ← end    (trailer)
client: Receive → res ；Receive → io.EOF
```

- 服务端 MUST 恰好发布 1 条 `msg`；0 条或多条时，客户端按 connect 语义报 `Unimplemented`（"unary stream has zero/multiple messages"）。
- 服务端 `Receive` MUST 恰好读到 1 条；0 条或多条时，服务端 `finalize` 为 `Unimplemented`。
- 客户端在 `end` 之后 MUST 退订两个 inbox。

### 10.2 服务端流

```
client: → open   Has-Message=1  Half-Close=1
server: ← ready
server: ← msg Seq=1..N   (每 N 条等待 credit)
server: ← end
```

- `Close`（客户端提前放弃）时 MUST 发 `cancel`。

### 10.3 客户端流

```
client: → open   Has-Message=0  Half-Close=0
server: ← ready
client: → msg Seq=1..N
client: → close-send
server: ← msg Seq=1        (唯一响应)
server: ← end
```

- 服务端 `Receive` 在 `close-send` 之前返回 `io.EOF` 是**错误**的；只有 `close-send`（或 `Half-Close=1`）才产生 `io.EOF`。
- 服务端需要提前结束时可返回错误；客户端 `Send` 之后 MUST 仍能通过 `Receive` 拿到该错误。
- 客户端 MUST 恰好发布 0 或 1 条 `msg`… 注意：这是 **S→C** 方向，因此唯一响应是 1 条 `msg`；0 条按 `Unimplemented` 处理。

### 10.4 双向流

```
client: → open   Has-Message=0/1  Half-Close=0
server: ← ready
client: → msg Seq=1..      server: ← msg Seq=1..
client: → close-send                （服务端仍可继续 ←）
server: ← end
```

- `close-send` 只关闭 C→S 数据方向；客户端 MUST 继续处理 `msg`/`credit`/`ping`，并继续为收到的消息补 credit。
- 服务端收到 `close-send` 后 MUST 保持 `reqInbox` 订阅直到 `finalize`，以便接收 `credit`/`ping`/`cancel`。
- 服务端在 `close-send` 之后收到 `msg` MUST 判为协议错误（`Internal`）。
- `end` 是唯一结束整个 RPC 的帧。

---

## 11. 与服务端 `open` 处理相关的判定

服务端在 `open` 阶段按顺序执行，任一失败立即发布 `end`（不建立 `reqInbox` 订阅）：

| 序号 | 检查 | 失败码 |
|---|---|---|
| 1 | 帧可解析、含 `Connect-Frame` | `Internal` |
| 2 | `Connect-Nats-Version == 1` | `Unimplemented` |
| 3 | `Connect-Procedure` 的 service 与当前订阅所属 service 相同 | 静默丢弃（不回 `end`，见 §2.2.1） |
| 4 | `Connect-Procedure` 的方法存在于路由表（否则走 unknown handler） | —（走 unknown handler） |
| 5 | subject 校验（§2.3） | `Internal` |
| 6 | `Connect-Codec` 在支持列表内 | `Unimplemented` |
| 7 | `Connect-Encoding` 与 `Accept-Encoding` 可满足 | `Unimplemented` |
| 8 | `Connect-Window` 合法 | `InvalidArgument` |
| 9 | `Has-Message` / payload 一致 | `Internal` |
| 10 | 并发信号量可获取 | `ResourceExhausted` |
| 11 | `reqInbox` 订阅成功 | `Unavailable` |

`end` 之后服务端 MUST NOT 为该 `respInbox` 保留任何订阅或 goroutine。

---

## 12. 协议错误与终止

| 情况 | 判定方 | 结果 |
|---|---|---|
| 未知 `Connect-Frame` | 双方 | `Internal`，本地终止 |
| 缺 `Connect-Frame` | 双方 | `Internal` |
| `ready` 重复出现 | 客户端 | `Internal` |
| `msg` 在 `ready` 之前出现 | 客户端 | `Internal` |
| `Connect-Seq` 跳号 | 双方 | `DataLoss` |
| `sub.Dropped() > 0` | 双方 | `DataLoss` |
| `end` 之后收到任何帧 | 客户端 | 忽略并计数 |
| `close-send` 之后收到 `msg` | 服务端 | `Internal` |
| `cancel` 之后收到任何帧 | 服务端 | 忽略并计数 |
| `end` 负载非法 JSON | 客户端 | `Internal` |
| `end` 负载 `code` 未知 | 客户端 | `Unknown` |
| header 值含 CR/LF | 接收方 | `InvalidArgument` |

终止后的行为：

- 客户端：`Receive` 返回终止错误（粘性）；`Send` 返回 `io.EOF`；资源在首次终止时释放一次。
- 服务端：`Receive` 返回终止错误；`Send` 返回终止错误；`finalize` 只执行一次。

---

## 13. 版本演进

1. 破坏性变更 MUST 提升 `Connect-Nats-Version`。
2. 新增 **可选 header** 属于兼容变更；接收方 MUST 忽略未知的 `Connect-*` header（`Connect-Frame` 除外）。
3. 新增 **帧名** 不属于兼容变更：v1 接收方 MUST 把未知 `Connect-Frame` 判为 `Internal`。因此新帧必须通过提升版本号引入，而不是「忽略即兼容」。
4. 新增 `Stream-Type` 值属于兼容变更；接收方按注册表权威处理。
5. `end` 的 JSON 允许新增字段；接收方 MUST 忽略未知字段。
6. 未来若把 `end` 切换为 proto，MUST 通过 `Connect-Encoding` 或新版本号表达，不得静默改变解读方式。

---

## 14. 一致性检查清单（实现自测）

- [ ] `open` 内嵌消息占用 `Seq=1`，后续帧从 `2` 开始。
- [ ] `ready` 之前不发送任何 `msg`。
- [ ] `end` 是 `respInbox` 的最后一条，`cancel` 是 `reqInbox` 的最后一条。
- [ ] `Connect-Consumed` 单调不减，丢一帧不会导致永久卡死。
- [ ] `sent - consumed <= peerWindow` 在发送前校验。
- [ ] header 名 canonicalize 后再比较；CR/LF 在发送前拒绝。
- [ ] `-Bin` 值使用 `connect.EncodeBinaryHeader`。
- [ ] `Connect-Window`/`Connect-Seq`/`Connect-Consumed` 的数值解析拒绝负数与溢出。
- [ ] 服务端对 `reqInbox`/`respInbox` 做前缀与通配符校验。
- [ ] 未知 `code` 映射为 `Unknown`。
- [ ] 所有帧都检查 `subscription.Dropped()`。
