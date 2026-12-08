# 池化路由表边界与 token 生命周期审计（V2-P17）

| 项目 | 内容 |
|---|---|
| 状态 | 已完成（2026-12-04，ADR-031–035）；批次 1（A/B/C）、批次 2（F/I/D）与批次 3 的 E/G/H/J/K 全部落地，证据见 C7–C15；跨机器/网络分区真值仍属 P16-H 的未验证边界 |
| 基线 | `connectnats-go` `3ce6b0a`（本文所有行号都以此为准） |
| 目标版本 | A–F、I、J 在 `v1.0.0` 冻结前完成；G/H/K 可延后（K 不做则一元只能靠部署文档约束） |
| 关联 | [design.md](design.md) §12、[protocol.md](protocol.md) §13.3、[stream-lifecycle.md](stream-lifecycle.md)、[production-deployment.md](production-deployment.md) |
| 证据链 | `trustlab/specs/connectnats-go.json` 新增 C7–C15（见 §6） |
| 性质 | 安全与健壮性审计；不改变默认值，除非 §8 裁决为「改」 |

## 0. 结论摘要

1. **网络输入不写入任何内部 map。** 四条写入路径都只由本地代码触发，且都在拿到并发名额之后；入站报文只有 `Load`，未命中即丢弃（`server.go:334`、`transport.go:270`、`unary_server.go:716`）。
2. **条目数量上界是 `WithMaxConcurrentCalls`（默认 1024），与 token 差异无关。** 攻击者用任意多个不同 token 打进来，结果仍是 1024 个被接受，其余在注册前 `ResourceExhausted`。
3. **释放条件比想象中窄：帧式与一元、客户端与服务端，最终都收敛到「调用 goroutine / handler 返回」。** 取消、deadline、keepalive 过期、连接关闭、`Shutdown` 都只负责**通知**，不负责**删除条目**。因此「handler 不返回」是唯一一类会真正永久占用条目的情形。
4. **已确认三类异常路径会留条目**（§4.1）：客户端指标回调 panic（`transport.go:228`、`unary_client.go:138`）、忽略 ctx 的 handler、以及一元客户端没有 keepalive。客户端指标回调 panic 已在批次 2 修复（证据 C12）；handler 不返回与一元无 keepalive 仍属契约/选型问题。

## 1. 范围

**在范围内**

- `Service.poolRoutes`、`Service.cancelRoutes`、`Service.streams`、`Service.unaryLive`
- `Transport.routes`、`Transport.streams`、`Transport.pending`、`Transport.subjects`
- 上述结构的写入/删除点、释放事件、异常路径（panic、半初始化、对端消失、`Shutdown` 超时）
- 与之配套的可执行门禁与 `trustlab` 主张

**不在范围内**

- 跨机器/网络分区真值（P16-H 的未验证边界）、24 小时 soak、真实内存压测
- NATS Account/ACL 的部署本身（P16-D/P 已有）；本文只说明 ACL 是哪些风险的正确落点
- 协议帧格式与 v2 演进

## 2. 事实基线：四个注册表

| 注册表 | 键的来源 | 唯一写入点 | 删除点 | 数量上界 |
|---|---|---|---|---|
| `Service.poolRoutes` (`server.go:90`) | **服务端生成**的 `randomToken()`（`server_dispatch.go:115`） | `register` (`server_dispatch.go:198`) | `server_stream.go:841` | ≤ 活跃流数 ≤ `maxConcurrent` |
| `Service.streams` (`server.go:100`) | `*serverStream` 指针 | 同上 `:197` | `finish` (`server_dispatch.go:206`) | 同上 |
| `Service.cancelRoutes` (`server.go:94`) | **客户端生成**的 streamID（`unary_client.go:113`） | `registerUnary` (`unary_server.go:485`) | `unregisterUnary` (`unary_server.go:492`) | 同上 |
| `Transport.routes` / `streams` | **客户端生成**的 `randomToken()`（`client_stream.go:177`、`unary_client.go:113`） | `attach` (`transport.go:505-506`) | `detach` (`transport.go:512-519`) | 本地 `maxConcurrent` |
| `Transport.subjects` | 本地传入的 procedure 字符串 | `subjectFor` (`transport.go`) | **无**（生命周期 = Transport） | **上限 4096**（ADR-033；超限后不缓存，见 §4.4） |

服务端的并发名额由 `newCallLimiter(opts.maxConcurrent)` 统一持有（`server.go:181`），一元与帧式**共用同一个信号量**：`acquire()` 在 `register`/`registerUnary` 之前（`server_dispatch.go:104→121`、`unary_server.go:630→644`），失败路径立刻 `release()`。这是「先占名额、再建条目」的硬顺序。

网络侧的三个入口全是只读：

- `dispatchPool`：切 token → `poolRoutes.Load` → 未命中 `return`（`server.go:325-343`）。
- `Transport.dispatch`：同一形状（`transport.go:261-279`）。
- `dispatchCancel`：`cancelRoutes.Load` → 未命中 `return`（`unary_server.go:698-727`）。

## 3. 释放事件矩阵

「释放」指条目从 map 消失且名额归还；只发通知、不删条目的路径标为**否**。

### 3.1 服务端帧式（`serverStream`）

| 事件 | 代码动作 | 是否释放 | 备注 |
|---|---|---|---|
| handler 返回（含 panic，被 `callServer` 恢复） | `finalize` → `cleanup` + `finish` | 是 | `server_stream.go:227`、`:818` |
| `sendReady` 失败 | `cleanup` + `return` | 是 | `server_stream.go:215-218` |
| 客户端 cancel / deadline / keepalive 过期 / 池关闭 | 仅 `cancel()` 上下文 | **否** | 等 handler 返回 |
| `Service.Shutdown(ctx)` 到 ctx 超时 | 返回 `ctx.Err()` | **否** | 条目仍在，无日志 |
| `poolGone`（连接关闭/订阅丢失） | `closePool` → `abortStreams` | **否** | 同上 |

### 3.2 服务端一元（`serverUnaryCall`）

| 事件 | 代码动作 | 是否释放 |
|---|---|---|
| handler 返回（`cleanup` 是 `run` 的 defer） | `unregisterUnary` + `release` | 是（`unary_server.go:466-473`） |
| `finish` 内发布失败/panic | defer 仍执行 | 是（比帧式更稳） |
| cancel / Shutdown / 池关闭 | 仅 `cancel()` | **否** |

### 3.3 客户端帧式（`clientStream`）

| 事件 | 是否释放 | 依据 |
|---|---|---|
| 对端 end（干净或错误） | 是 | `client_stream.go:987-1017` → readLoop defer `cleanup` |
| ctx 结束 | 是 | `onContextDone` → `cleanup` 或 `stopInOpening` |
| 协议错 / 队列溢出 / NATS 无响应者 | 是 | `abort` → `cleanup` |
| keepalive 过期（默认 90 s） | 是 | `keepaliveExpired` → `abort` |
| 连接关闭 / 池丢失 / `Close`·`Shutdown` | 是 | `abortAll` → `abort` |
| 调用方丢弃 stream、不 Close、ctx 不结束、对端不发声 | 是，但**上界 ≈ 90 s** | 仅当 keepalive 开启 |
| 同上但 `WithKeepalive(0, 0)` | **否** | `keepalive.go:143-153` 返回 nil |

### 3.4 客户端一元（`unaryCall`）

| 事件 | 是否释放 | 依据 |
|---|---|---|
| 收到响应 / ctx 结束 / `Close` | 是 | `unary_client.go:423-463` |
| 连接关闭 / 池丢失 | 是 | `runPool` → `abortAll` |
| 服务端收下但永不响应、ctx 无 deadline、不 `Close` | **否（永久）** | 一元**没有** `keepalive.register`（对照 `client_stream.go:232`） |

`TestUnaryWithoutDeadlineBlocks`（`uncertainty_test.go:158`）已经把这个行为固定为「已知」，所以它是**声明过的边界**，不是回归。

## 4. 「永远不结束」的判定

### 4.1 会永久留下条目（3 条）

1. **handler 不返回。** 所有通知路径只 `cancel()` 上下文，删除由 handler 返回触发。一个 `select{}` / 阻塞在外部 IO / 忽略 ctx 的 handler，会永久占 1 个名额 + 1 条 `poolRoutes`（帧式）或 `cancelRoutes`（一元）。累积到 1024 个，服务即不可用。`Shutdown(ctx)` 到点后返回 `ctx.Err()`，条目一个不少。
2. **客户端指标回调 panic 在 attach 之后。** 顺序是 `attach`（`transport.go:223` / `unary_client.go:133`）→ `streamStarted`（`:228` / `:138`）→ `arm`（`:235`）。用户 hook panic 时构造函数没有 defer，条目与名额都留下；若调用方 recover，进程继续，泄漏持续，而且 `Close()` 会卡在 `drained`（`transport.go:524`）上**永不返回**。一元同样受影响。这是本文新发现的缺口，也是唯一一个「非恶意、纯用户代码」就能触发的泄漏，所以 I 定为 P1。
3. **一元客户端静默等待。** 见 §3.4 最后一行。对流式调用，keepalive 给了 90 s 硬上界；一元没有。生产语义是「必须给 deadline」，但库本身不兜。

### 4.2 不会永久留下条目

- 未知 pool token / 未知 resp token / 未知 cancel ID 的注入与重放：只 `Load`，不插入（`server.go:334`、`transport.go:270`、`unary_server.go:716`）。
- 连接关闭、进程存活但订阅丢失：两侧都有 `poolGone` 路径，`abort` 后由各自 cleanup 释放。
- `Service.Shutdown` / `Transport.Close`：显式快照 + abort；`termination_matrix_test.go:430-449` 断言四张表归零。
- 客户端丢弃流式调用：keepalive 90 s 兜底（默认配置）。
- 客户端进程消失、服务端 handler 遵守 ctx：服务端 keepalive 30 s ping / 90 s 超时后取消，handler 返回即释放。

### 4.3 不是泄漏，但必须分开说

| 现象 | 性质 | 上界 |
|---|---|---|
| 客户端恶意保持 1024 条静默调用（每 89 s 发一个 ping 续命） | 名额饱和，不是泄漏 | 恰好 `maxConcurrent`；一条连接即可占满 |
| `cancelRoutes` 键碰撞（客户端自选同一 streamID） | 条目数不变，但后写覆盖先写、先结束后删掉后写 | 取消路由失效，不增长（§5-F / ADR-031） |
| `sync.Map` 达到峰值后不缩容 | 峰值常驻，不是泄漏 | 峰值 ≈ `maxConcurrent` |
| 服务端指标回调 panic | 进程级崩溃（NATS 回调 goroutine 无 recover） | 不产生遗留条目，但比泄漏更严重；暂不在本任务修 |

### 4.4 唯一的无界字符串表

`Transport.subjects`（`transport.go` 的 `subjectFor`）按 procedure 缓存、永不删除，条目上限 4096（ADR-033）。值来自**本地调用方**，正常使用是一个常量集合。只有把库当网关用、把外部路径直接当 procedure 名时才会增长；超限后新名字不再缓存，退化为每次拼接，已有条目继续命中。原为 P2 无界项，现已加上限，见 §5-G / ADR-033。

### 4.5 字节边界（与 map 无关，但同属「挤爆」）

- 服务端帧式：`maxConcurrent 1024 × window 16 × min(readMax 4 MiB, MaxPayload≈1 MiB) ≈ 16 GiB` 理论峰值。
- 服务端一元：`1024 × 1 MiB ≈ 1 GiB`。
- 共享池通道：`max(readBuffer 1024, minPoolQueue 256) × 1 MiB ≈ 1 GiB` 瞬时，另加 nats.go 每订阅 64 MB pending。
- `WithStreamMaxBytes` 默认 **0（关闭）**（`stream_budget_test.go:40-41`）。

这些常数已由 `TestByteEnvelopeSentinel`（`envelope_test.go`）锁定：改任一默认值都会让它失败，必须同步重算本节与 `production-deployment.md` §5 的反算表。

### 4.6 keepalive 的 90 s 上界是否误伤

**结论：90 s 本身合理，误伤面窄，问题在配置自由度与文档。** 它测的是**帧的静默**，不是业务的静默：双方空闲 30 s 后各自发 ping（`keepalive.go:270-277`），任何一帧都刷新 `seen`（`server_stream.go:317`、`client_stream.go:749`），而 ping 是控制帧、不受数据窗口限制（`client_stream.go:1249-1257`）。所以「一条跑 10 分钟、中间不发业务数据」的流不会到 90 s 就被杀。

误伤只可能来自「让对端 90 s 收不到任何帧」的原因：

| 情形 | 误伤 | 说明 |
|---|---|---|
| 业务长时间静默 | 否 | 被 ping 填满 |
| 单侧 `WithKeepalive(0, 0)` | 是 | 关闭侧不发 ping，静默时开启侧按 90 s 判死。运行期**无法**检测：`ready` 与帧头都没有保活能力位，只能靠部署约定 |
| `timeout` 只比 `interval` 大一点（如 30/31 s） | 是（配置） | 校验现要求 `timeout ≥ 2×interval`（ADR-034），30/31 在构造时被拒绝 |
| 进程 / VM 挂起 > 90 s（笔记本睡眠、调试暂停） | 是（物理） | 双方各自按 `seen` 过期；恢复后流已死，需要重建。服务端按设计不发 end |
| 对端 keepalive goroutine 长时间得不到调度 | 是（极端） | 3× 余量通常够；`GOMAXPROCS=1` 加持续满载才有风险 |

另有一条**不是误伤但容易被误读**：`sendKeepalivePing` 返回错误时立即过期（`keepalive.go:273-276`），不等 timeout。这个错误基本等价于「这条流已经发不出去」，连接关闭还有更快的 `poolGone` 兜底，所以保留原行为；但文档要写明「过期 ≠ 对端进程崩溃」，也可能是本端发布失败。

判断依据：NATS 跑在 TCP 上，帧的丢失基本等价于连接已坏（池内丢弃会走 `DataLoss`，不靠 keepalive）；30/90 的 3× 余量足够覆盖调度抖动，比 HTTP/2/gRPC 常见的分钟到小时级更激进，换来更快的死连接回收。真正的改进不是改数字，而是约束配置：

- **E1 文档**：`WithKeepalive` 注释与 `production-deployment.md` 写明「必须双侧同时开启；进程挂起超过 timeout 会断流，恢复后重建」。
- **E2 校验**：把 `timeout > interval` 收紧为 `timeout ≥ 2×interval`（默认 3× 不变）；用例：30/31 被拒、30/60 通过。已实现（`connectnats.go` 的 `validate`；`TestKeepaliveValidatesOptions`）。
- **E3 用例**：短配置（50/250 ms）下断言「空闲 20 个 interval 不被杀」与「单侧关闭后对端按 timeout 判死」，把误伤面钉成事实而不是口头结论。已实现（`TestKeepaliveIdleStreamSurvivesManyIntervals`、`TestKeepaliveOneSidedDisableKillsTheEnabledSide`；证据 C10）。
- **E4 不改**：不引入「发布错误即宽限」逻辑；错误路径已由连接状态覆盖。
- **E5 新增上界（默认关闭）**：`WithMaxCallDuration` 限制调用总时长，`WithStreamIdleTimeout` 回收「只保活、不推进」的流（任务 B-2）。keepalive 本身仍然只测帧静默，不测业务进展；两者可以同时开启。

### 4.7 三类永久占用有没有解决方案

先给结论，避免「知道有风险但不知道能不能修」：

| # | 泄漏 | 库内能否解决 | 方案与状态 |
|---|---|---|---|
| 1 | handler 不返回 | **否** | 只能限定上界 + 观测 + 部署契约；无根治方案（`Shutdown` 超时记录残留，证据 C9）。B-2 的 `WithMaxCallDuration` / `WithStreamIdleTimeout` 只让遵守 ctx 的 handler 及时返回，不改变这一结论 |
| 2 | 指标回调 panic（`attach` 之后、`arm` 之前） | **是** | 已完成：`attach` 成功后 defer 兜底，清理后原样 re-panic（任务 I，批次 2，证据 C12） |
| 3 | 一元客户端无 keepalive | **是（需选型）** | opt-in deadline 校验（推荐）或改协议；任务 J/K，B 方案留到 v2 |

三条都发生在**合法调用路径**上，不是入口校验能拦住的：未知 token 已被 §4.2 排除。所以防护点只能是配额、观测和调用契约。

**1. handler 不返回：没有库内根治方案。**

Go 没有终止 goroutine 的原语，唯一能让 handler 结束的是它自己返回。看似可行的替代是「到期后由库强制删除路由、释放名额」，但它有三个无法同时满足的代价：

- **误伤**：库分不清「handler 在做长尾工作」和「handler 已死循环」，强删会把正常的长调用一起判死。
- **串话**：一元响应 subject 由客户端侧的 streamID 派生；删除后 handler 若再 `Send`，而该 ID 又被新调用复用，响应会投递给错误的调用方。本库的 streamID 已是随机串（ADR-036），碰撞可以忽略，但一元 ID 仍由客户端提供，恶意客户端可以故意复用；帧式按服务端生成的 route token 分发，没有这个入口。两套路径不应有两种语义。
- **更糟的上界**：释放名额后真实 goroutine 数不再受 `maxConcurrent` 约束，泄漏从「1024 个条目」变成「无界 goroutine」，后者更难收拾。

因此只做三件不改变语义的事：**上界**（名额与条目都停在 `maxConcurrent`，最多耗尽一个服务，C3 门禁）、**观测**（`Shutdown(ctx)` 超时记录残留数，任务 D / ADR-032）、**契约**（handler 必须尊重 ctx，部署清单硬规则，任务 J）。这一条接受为已知边界，不设「待修复」。

**2. 指标回调 panic：有方案，成本低。**

现状是 `attach`（`transport.go:223` / `unary_client.go:133`）→ `streamStarted`（`:228` / `:138`）→ `arm`（`:235`）；用户 hook 在 `arm` 里 panic 时构造函数没有 defer，`detach` 不执行，条目和名额都留下，且 `Close()` 卡在 `drained` 上。

修法：`attach` 成功后立即 `defer` 一个兜底，panic 时先 `detach` / 走 cleanup（删路由、还名额），再**原样 re-panic**，不吞用户的 bug。`Close` 本身不需要改：残留被消除后 `drained` 自然关闭；保留「真实调用还没结束时 `Close` 会等」的原有语义。代价是两处构造函数各几行，正常路径不受影响。验收：hook panic 一次、调用方 recover 后，`Close()` 返回且四张表归零。范围：任务 I，批次 2。

**实现（2026-12-04）**：`newUnaryCall` 与 `newClientStream` 在 `attach` 成功后设置 `constructed = false` 并在 defer 中调用各自的 `cleanup()`；流式路径先 `arm()`，否则 `cleanup()` 只会记下待释放。`StreamStarted` 抛出的 panic 不被 recover，调用方看到的仍是原始 panic；`StreamEnded` 在展开过程中照常报告一次，保持「每个 Started 一个 Ended」的配对。证据 C12。

**3. 一元无 keepalive：有两条路，默认行为不动。**

- **路 A（推荐，任务 K）**：提供 opt-in 严格模式，例如 `WithRequireDeadline(true)`，在 `Invoke` 入口检查 `ctx.Deadline()`，缺失即返回 `InvalidArgument`。默认关闭以保持兼容，`TestUnaryWithoutDeadlineBlocks` 继续钉住默认行为。不改协议、不动服务端，成本最低。
- **路 B（高成本，v2 再议）**：给一元注册 keepalive。需要在 `ready` 之后定义 ping/pong、服务端在 handler 执行期间回应、双端能力协商；一元通常短命，收益远低于帧式。1.0 冻结前不做。
- **路 C（非库内，任务 J）**：部署文档把「一元必须带 deadline」写成硬规则，调用方 middleware 统一注入。

即使有 deadline，handler 仍可能在 deadline 后继续运行一段——那是第 1 条的契约问题，不是一元特有。结论：**有方案，但只能做到「默认不变 + 可选收紧 + 文档强制」**，不承诺库内自动兜底。

## 5. 任务分解

| ID | 优先级 | 任务 | 改动面 | 验收（可执行断言） | 变异（必须被杀死） |
|---|---|---|---|---|---|
| A | P0 | 把 §2–§4 的矩阵写进本文 + `stream-lifecycle.md` §3/§4；每个删除点标明代码锚点 | 文档 | `git grep` 能定位每个删除点；`stream-lifecycle.md` 与本文无矛盾 | —（文档不设变异） |
| B | P0 | 未知 token 注入门禁：向两侧池与 `_cancel.>` 各打 10⁴ 个未知名，混合合法调用 | 新测试文件 | 三张表基数前后不变；无 goroutine 增长；合法调用不受影响 | 把入口的 `Load` 改成 `LoadOrStore` → 基数断言必须红 |
| C | P0 | 上限门禁：`maxConcurrent=64`，2000 条一元 + 帧式混合 | 新测试 | 两张表峰值 ≤ 64；拒绝全部 `ResourceExhausted`；结束后归零 | 把 `acquire` 移到 `register` 之后 → 峰值断言必须红 |
| D | P1 | 僵尸可见性：`Shutdown` ctx 超时时记录残留条目数；测试用「忽略 ctx 且阻塞」的 handler | 生产代码（日志）+ 测试 | `Shutdown` 返回 ctx 错误且残留 = 1；放开 handler 后归零 | 删掉残留计数 → 断言失败 |
| E | P1 | keepalive 误伤面：E1 文档（双侧对称、挂起）、E2 校验（`timeout ≥ 2×interval`）、E3 用例（空闲不误杀 / 单侧关闭必误杀） | 测试 + 文档（E2 改校验） | 空闲 20 个 interval 不被杀；单侧关闭按 timeout 判死；30/31 被拒 | 去掉过期判断 → 空闲用例红；放开校验 → 30/31 通过 |
| F | P1 | `cancelRoutes` 撞键：`registerUnary` 用 `LoadOrStore`，命中即 `InvalidArgument` | 生产代码 + 协议注记 | 两条连接同 ID：第二条被拒、第一条取消仍可达、表仍 1 条 | 删掉撞键检查 → 第二条被接受，用例红 |
| G | P2 | `Transport.subjects` 上限：超过 4096 后不再缓存 | 生产代码 | 10⁴ 个不同 procedure 后条目 ≤ 4096；调用仍成功 | 删 cap 判断 → 条目断言红 |
| H | P2 | 字节包络哨兵：把 §4.5 的乘积写成常量断言 + 部署文档反算表 | 测试 + 文档 | 默认值变化会直接破坏断言 | 调大任一默认值 → 断言红 |
| I | P1 | 构造函数 panic 安全：`attach` 到 `arm` 之间加 defer 兜底；`serverStream.run` 加 `defer cleanup` | 生产代码 | 指标 hook panic 一次后 `Close()` 仍返回、表归零 | 去掉 defer → `Close` 阻塞，用例红 |
| J | P2 | 文档收口：`production-deployment.md` 写「一元必须带 deadline」「keepalive 必须双侧对称」「procedure 不得来自不可信输入」 | 文档 | 三条都能在部署清单里被勾选 | — |
| K | P2 | 一元 deadline 严格模式（opt-in）：`WithUnaryDeadlineRequired()` 在入口检查 `ctx.Deadline()`，缺失即 `InvalidArgument`；默认关闭（ADR-035） | 生产代码 + 文档 | 默认行为不变（现有一元无 deadline 挂起用例仍绿）；开启后无 deadline 被拒、带 deadline 正常 | 去掉校验 → 拒绝用例红 |

## 6. 门禁与证据链

新增主张（`trustlab/specs/connectnats-go.json`），每条一个 gate + 一个 mutant：

| 主张 | 内容 | 依赖任务 |
|---|---|---|
| C7 | 未知 pool / resp / cancel token 的注入不改变任何注册表基数，也不产生 goroutine | B |
| C8 | 在 `maxConcurrent` 饱和时，注册表峰值不超过该值，拒绝码为 `ResourceExhausted` | C |
| C9 | 正常与异常终止后注册表归零；`Shutdown` 超时后的残留数可解释 | D、I |
| C10 | keepalive 关闭与不对称配置的后果被测试固定，不是隐含行为 | E |
| C11 | 同一活跃 streamID 的第二个一元调用被拒绝，不覆盖已有取消路由 | F |
| C12 | 客户端构造函数在 `attach` 之后、返回之前的 `StreamStarted` panic 不留下路由与名额，`Close` 仍能返回 | I |
| C13 | `Transport` 的 procedure 缓存条目 ≤ 4096，超限的 procedure 仍能解析并完成调用 | G |
| C14 | §4.5 发布的字节包络由测试锁定：默认值变化会直接失败，强制重算审计与部署表格 | H |
| C15 | opt-in 的一元 deadline 严格模式在入口拒绝缺失 deadline 的调用，默认行为不变 | K |

约束：

- 每条主张单独一次提交（spec + gate + mutant + 证据），避免大 diff 与大锚点漂移。
- F、I、G 改动源码后，源码锚点变化，默认与夜间两份证据都要重跑；重跑前先确认 `go.mod` 与本地 `nats-server` 版本一致（沿用现有门禁脚本）。
- 夜间规格只在 D 需要长跑时新增主张，其余进 5 分钟合并门禁。
- 默认规格同时约束变异逃逸率：`max_escape_rate = 0`、`min_valid_mutants` 等于当前规格的变异总数（夜间规格为 8，P18-H 起；此前 6）。新增变异要同步抬下限，删变异会让门禁失败——这是有意的，防止靠删变异把比率做低；确需容忍的等价变异必须在 `known_survivors` 里登记 id 与理由，且仍计入逃逸率。

## 7. 批次与依赖

| 批次 | 内容 | 产品代码 | 前置 |
|---|---|---|---|
| 1 | A、B、C | 无 | 无（可立即开始） |
| 2 | F、I、D | 是，小改 | §8 的 1、2 裁决 |
| 3 | E、G、H、J、K | E2、G、K 改代码；其余文档/测试 | §8 的 4 项裁决 |

批次 1 只加测试与文档，不改变任何默认值。新增测试文件同样会改变 `trustlab` 记录的源码树哈希，因此批次 1 的每个提交也要重跑两份证据；批次 2 起每条单独提交、跑完整门禁（`gofmt`、`go vet`、`golangci-lint`、`go test -race ./...`），并重跑 `trustlab` 证据。

## 8. 裁决（2026-12-04）

1. **F 撞键策略：拒绝重复的活跃 streamID。** `registerUnary` 用 `LoadOrStore`，命中返回 `InvalidArgument`，并在 `protocol.md` §13.3 补一句。见 ADR-031。
2. **D 僵尸策略：只观测 + 文档。** 不改释放时机；`Shutdown(ctx)` 超时记录残留条目数，测试把「残留可解释」钉成断言。见 ADR-032。

**实现（2026-12-04）**：超时分支在返回 `ctx.Err()` 前记录一条 `msgShutdownResidue`（`level=ERROR`），字段为 `streams`、`unary_calls`、`cancel_routes`。三个计数按顺序读取，不是原子快照：一次并发释放可能只落在其中一两个上，日志用于解释残留，不是审计账本。测试让一元与帧式 handler 同时忽略 ctx，断言超时返回 `DeadlineExceeded`、三个计数均为 1、释放 handler 后四张表归零且再次 `Shutdown` 返回 nil。证据 C9。
3. **G procedure 缓存：上限 4096。** 达到上限后不再写缓存，退化为每次拼接。见 ADR-033。

**G 实现（2026-12-04）**：`transport.go` 新增 `subjectCount` 与 `maxSubjectCache = 4096`；`subjectFor` 在 `Load` 未命中且计数未满时用 `LoadOrStore` 写入，只有真正创建条目的 goroutine 递增计数，因此并发同名查找不会多计。已缓存的名字仍直接命中；未达上限前行为不变。测试 `TestProcedureCacheIsBounded` 用 10⁴ 个不同 procedure 断言条目 ≤ 4096，并验证超限名字仍解析出正确 subject、满缓存下真实一元调用仍成功；变异「删掉 cap 判断」被杀死。证据 C13。

**E2 已裁决（ADR-034）**：把 keepalive 校验从 `timeout > interval` 收紧为 `timeout ≥ 2×interval`。默认 30/90 不变；收紧只会拒绝「一次抖动就判死」的配置。§4.6 给出误伤面与理由。

**E 实现（2026-12-04）**：`connectnats.go` 的 `validate` 以 `timeout/2 < interval` 判定并返回「timeout must be at least twice the interval」；`WithKeepalive` 注释同步写明 2× 下限。用例新增两条：`TestKeepaliveIdleStreamSurvivesManyIntervals`（50/250 ms，静默 20 个 interval 只靠 ping 存活）与 `TestKeepaliveOneSidedDisableKillsTheEnabledSide`（服务端 `WithKeepalive(0,0)`、客户端 50/250 ms，客户端按 timeout 判死健康流）。`TestKeepaliveValidatesOptions` 增加 30/31 拒绝与 30/60 通过。变异「去掉过期判断」「放回 `timeout > interval`」均被杀死。证据 C10。

4. **K：提供 opt-in 的一元 deadline 严格模式。** `WithUnaryDeadlineRequired()` 在客户端入口拒绝没有 deadline 的调用，返回 `InvalidArgument`；默认关闭，不改协议、不改现有行为。见 ADR-035。

**K 实现（2026-12-04）**：`connectnats.go` 新增 `unaryDeadlineRequired` 与 `WithUnaryDeadlineRequired()`；`newUnaryCall` 在解析 subject 与占用名额之前检查 `ctx.Deadline()`，缺失即返回 `CodeInvalidArgument`，因此被拒的调用不会留下路由或名额。`unary_deadline_test.go` 覆盖开启后的拒绝 + 同一 Transport 上带 deadline 的调用仍成功，以及默认关闭时无 deadline 的调用不受影响；变异「关掉选项判断」被杀死。证据 C15。

**J 实现（2026-12-04）**：`production-deployment.md` §1 的清单保留五条硬规则，新增 §1.1「五类硬规则的验收动作」，把每条映射到「违反后的症状」与「上线前怎么验」，使它们从说明变成可勾选动作；§8 的 deadline 条目同步指向 `WithUnaryDeadlineRequired()`。J 只改文档，不新增门禁；对应事实分别由 C12（指标 panic）、C9（Shutdown 残留）、C10（keepalive）、C15（deadline）与 procedure 缓存的 C13 覆盖。

**H 实现（2026-12-04）**：新增 `envelope_test.go` 的 `TestByteEnvelopeSentinel`，把 §4.5 的四个乘积（每流 16 MiB、帧式 16 GiB、一元 1 GiB、响应池 1 GiB）写成断言，并按 NATS 默认 `max_payload = 1 MiB` 取有效接收上限——因为默认部署先撞到的是它，而不是 4 MiB 的 `WithReadMaxBytes`。同时断言 `WithStreamMaxBytes` 默认仍为 0（关闭）。`production-deployment.md` §5 增加按预算反算 `WithMaxConcurrentCalls` 的表。变异「`defaultWindow` 16→8」被杀死。证据 C14。

四条已定项已记入 `decisions.md`，不再回改；若实现中发现新事实，另开新 ADR 而不改写这四条。

## 9. 与现有文档的关系

- `stream-lifecycle.md` §3 已列出四张表归零的测试断言；本次已给它补上「异常路径」和「永不释放」两节，不重复终止矩阵。
- `design.md` §12 已给出 ACL 边界与尺寸公式；本次已把公式变成测试（`envelope_test.go`），不重复推导。
- `production-deployment.md` 已有部署清单；本次已补齐 procedure、deadline、keepalive 对称性、handler 契约与指标回调五类硬规则（§1、§1.1、§7、§8）。
- `README.md`「硬限制（用前必读）」是面向使用者的同一组结论，保持与本文 §4.7 一致；本文负责代码锚点与推导，README 负责让人不踩。
- 本文的代码锚点是 `88b79ed`（P18-F2）。A–K 与 C7–C15 的结论仍由 2026-12-04 那两份证据复验：默认 `evidence/20261204T080900Z-ad5e10214975`（15/15、17/17、19/19，逃逸率 0/19），夜间 `evidence/20261204T075536Z-ad5e10214975`（7/7、6/6，逃逸率 0/6）。B-2 的调用上界（E5 行）、C 的标识随机化、D 的 credit 记账、E 的输入边界与 F2 的存活判定/一元预算已由 `88b79ed` 复跑：默认 `evidence/20261207T090345Z-88b79ed27e08`（22/22、23/23 + 1 观测、31/31，逃逸率 0/31），夜间 `evidence/20261207T091617Z-88b79ed27e08`（7/7、7/7、6/6，逃逸率 0/6）；两份均带源码/规格锚点与日志摘要，可用 `trustlab verify` 复验。任何后续代码改动都要重跑两份证据；跨机器/网络分区仍不在证据范围内（P16-H）。
