# 复杂度评审与重构计划

| 项目 | 内容 |
|---|---|
| 来源 | 2026-12-08 第三方复杂度评审（按 `f7d3940` 基线用脚本近似，非 `gocyclo`；沙箱无 Go 工具链） |
| 复核基线 | `5e15a9d`（P18-G2 后） |
| 状态 | 计划。**1.0 前只做两项与正确性相关的收敛（#3、#4）**，其余全部 1.0 后并带硬触发；`#3`（P18-I）与 `#4`（P18-J）均已完成（2026-12-08）；不变量测试（`state-invariants.md`）已实施 |
| 裁决 | `decisions.md` ADR-047 |
| 记账 | `code-review-tracker.md` §3 `P18-H` |

## 1. 度量复核

评审的定性结论成立：负担在**两端重复实现**与**分散的终止状态**，不在单个函数。数字随基线漂移，按 `5e15a9d` 实测如下。

| 指标 | 评审值 | `5e15a9d` 实测 | 说明 |
|---|---|---|---|
| `clientStream` 字段 | 60（11 bool / 5 `Once` / 4 chan） | 59（12 bool / 4 `Once` / 2 chan） | 量级一致 |
| `serverStream` 字段 | 48 | 45（6 bool / 2 `Once` / 0 chan） | 高估约 3 |
| `Mount` | 149 行 | 150 行 | 一致 |
| `newServerUnaryCall` | 112 行 | 119 行 | 基线不同 |
| 生产代码行 | 未给 | 10 584（测试 20 965） | 「少 400–500 行」约 4–5%，成立 |
| 变异数 | 28/28 | 36/36（本批后 38/38） | 评审过时 |

两处事实需要纠正，避免把已完成的工作重新做一遍：

1. **N1–N8 已全部关闭**：N1–N3 由 P18-F2（`88b79ed`）修复，N4–N7 由 P18-G2（`5e15a9d`）修复，N8 由 F2-4 覆盖。当前没有待修项。
2. **`inbox` 已经存在**：`frame_queue.go` 的 `frameQueue` 就是「有界队列 + overflow 一次信号 + 原子丢弃计数 + 不阻塞 demux」，P18-D 起两端共用。剩余可抽的只有 `pump` 骨架和 `latch`（`chan struct{} + sync.Once` 的固定搭配）。

## 2. 逐条裁决

| # | 建议 | 判定 | 理由与边界 |
|---|---|---|---|
| 1 | 抽 `inbox` + `latch` | **已关闭（ADR-072）** | `inbox` 已由 `frameQueue` 覆盖；`latch` 与 `pump` 原估收益约 40 行，2026-12-11 按当前树复算为**净增约 22 行**（8 处各 −1 字段，`latch` 本体约 +30 行），`pump` 两端终止策略不同、胶水成本不小于收益。改为「下次真正修改某条终止路径时顺带」。`settled`/`finished` 保留 `Once` 是有意的（重入安全由 `cleanup` 的 `claimed` 局部标志保证），不因此改变 |
| 2 | 共享 `flowCore` | **已落地（ADR-048，实验期提前执行）** | ADR-039 曾否决「一个大 flow 结构体」，ADR-048 只 supersede 它的所有权条款：拆成 `recvFlow`/`sendFlow` 两个单方向结构，**不**合并 `handleInbound`/`receiveOne`（两端终止语义不同）。`awaitCredit`/`stampOutstandingCredit`/`frameQueue` 的共享保持不变 |
| 3 | 一元与帧式共用信封校验 | **1.0 前** | 输入边界是 1.0 明写的安全承诺，而这两条路径各有一份校验：E 批加 `Connect-Window`/`Connect-Timeout-Ms` 上限时就改了两处，漂移真实发生过。前置是先写「同一 header map 在两条路径产生同一错误码与文案」的表驱动测试，再合并 |
| 4 | 客户端终止收敛为 `terminateLocked` | **1.0 前（已落地，P18-J）** | 四条终止入口（`Close`、`abort`、ctx、opening 宽限）各自重复 sticky 语义与队列清空，新增一条入口就可能绕过 CI-3/CI-4。只抽公共前缀（置终止态、快照 pending、清空、广播），三个尾部策略保留；不变量 CI-1…CI-4 已把语义钉住，重构才有「不改变行为」的机器证据 |
| 5 | 响应池抽 `poolSub` | **否决（2026-12-09 实测），并入 `R-P2-04`** | 原判「相似度 0.98/0.95、收益约 50 行」把两段原文全算成收益，没算替换用的胶水。实测：`runPool` 一对 42 行、4 处差异（`poolDone` 接收者、`poolGone` 分支的 `abortAll` vs `closePool`、`DataLoss` 文案、投递方法名），`flushShutdown` 一对 20 行、1 处差异（`IsClosed`）；按 8 参数钩子重写净减约 15 行，代价是两端终止语义被搬进 lambda，读一遍要看两处。`openPoolSubscription`/`subscribePool`/`nextPoolDrop` 已共用，`poolSub` 结构体本身属跨端共享大结构体（ADR-048 保留的 ADR-039 条款），为 15 行再开一条 ADR 不划算。`R-P2-04` 的 profile 结论（ADR-059）已把此行的重开前提一并关掉 |
| 6 | 拆长函数 | 1.0 后（最低优先） | 不减行、不改行为；只在正好要改这几个函数时顺带做。`unary_server.go` 有 7 条变异锚点，独立为「拆函数」批次不划算 |
| 7 | 删 `armed`/`cleanupPending` | **否决** | 这两个字段是「`attach` 之后、`StreamStarted`/保活/goroutine 启动之前就有人 `Close`/`Shutdown`」窗口的守卫；`metrics-panic-*` 与 `opening-slot-early-release` 变异正打在这里。要动必须先有构造期并发终止的新测试，收益为负 |
| 8 | 抽 `callMetrics` | 并入既有项（**已关闭**） | 与 ADR-045 的 `C8#6`（指标参数惰性构造，8 处调用点）是同一件事，不新开条目；`C8#6` 已按 profile 关闭（ADR-059） |

## 3. 执行顺序与硬触发

判断标准不是「结构是否整齐」，而是**这处重复会不会让 1.0 的承诺失效**：输入边界（#3）与终止原因唯一性（#4）会，其余只影响维护成本。因此 1.0 前只做这两项。

每步都按仓库既有节奏：一次签名提交 → 重锚定受影响的变异 → 默认 + 夜间两份证据 → `verify`。每次重构的真实成本是「改动 + 变异锚点 + 约 35 分钟机器时间」。

### 3.1 1.0 前

| 步 | 内容 | 前置 | 验收 |
|---|---|---|---|
| 0 | 已完成：不变量测试 | — | gate `state-invariants` + claim `C25`；CI/SI 全部通过 |
| 1 | #3 信封校验共用（**已落地，P18-I**） | 跨路径一致性表驱动测试先绿 | 同一非法 header 在两条路径给出同一 `Code` 与文案；`wire.go`/`unary_server.go` 各自的变异仍被杀 |
| 2 | #4 `terminateLocked`（**已落地，P18-J**） | 步 0；与步 1 无依赖 | 不变量测试全绿且不改断言；`Close`/`abort`/`ctx`/`end` 四条路径的既有用例不改断言 |

步 1 的落地记录：`envelope.go` 的 `parseRequestEncoding`/`parseTimeoutHeader` 由一元与帧式共用，`TestEnvelopeValidationMatchesBothForms` 钉住 11 组 header 的 code 与文案；窗口、`Connect-Has-Message` 与 payload 压缩标志仍属帧形态。该测试并入既有 `protocol` 门禁，未新增 gate、claim 或变异（`code-review-tracker.md` §3 `P18-I`）。

步 2 的落地记录：`client_stream.go` 新增 `terminateLocked`，由 `Close`、`abort`、`onContextDone` 三条本地入口共用；它只做「置终止态 + 写 sticky 错误 + 快照并清空 pending」，三条尾部策略（开窗宽限/发 cancel、协议日志、静默返回）原样保留，`handleEnd` 的 peer 路径不并入。`-race -count=3` 全绿、`FuzzProtocolValidation` 30 s 通过、不变量四条用例未改断言，`client_stream.go` 的 9 条变异锚点无需重写；计数仍为 27/38/25 与 8/8/8（`code-review-tracker.md` §3 `P18-J`）。

### 3.2 1.0 后（带硬触发）

「1.0 后」不等于「以后再说」：每一项都有触发条件，没有触发条件就不作为独立批次开工，只在正好碰到它时顺带做。

| 顺序 | 内容 | 硬触发 | 验收 |
|---|---|---|---|
| 3 | #1 `latch`/`pump`（**已关闭，ADR-072**） | 复算为负收益（见下方），开工条件改为「下次真正修改某条终止路径时顺带」 | 净增约 22 行；`pump` 胶水成本不小于行数收益；不新增不变量例外 |
| 4 | #5 `poolSub`（**已关闭，ADR-059**） | 原并入 `R-P2-04`：那次要重写 `runPool`，胶水成本才为零。实测 `Dropped()` 不在 profile 前列（mutex 0.00006%、CPU 0 样本），重写前提不成立，详见台账 §13.7；只有真实部署 profile 里 `Dropped` 进入前列时才重开 | 重开时按单点重写验收：丢包检测只有一处；`pool_test.go` 不改断言 |
| 5 | #6 拆长函数 | 只在该函数本来就要改时顺带 | 圈复杂度下降可复算；不减行 |
| 6 | #2 `recvFlow`/`sendFlow`（**已落地，ADR-048**） | 新增 ADR supersede ADR-039，且 #3/#4 已落地 | credit 语义只有一份实现；两端变异各自仍有锚点；`flow_test.go`/`credit_test.go` 不改断言 |
| — | 一元 `watchContext` → `wake` 通道（**已落地，ADR-058**） | ADR-045 的触发：每调用一个 goroutine 的成本可测 | 32 在途调用 96 → 64 goroutine；`BenchmarkUnary` 78 → 77 `allocs/op`、5735 B；流式两条 watcher 按 ADR-058 保留 |
| — | 每调用构造的两个 `sync.Once` 闭包对与一元派生 ctx（**已落地，ADR-061**） | ADR-060 的 alloc_space：两端构造各约 15% cum | `BenchmarkUnary` 77 → 70 `allocs/op`、5750 → 5449 B；新增 `BenchmarkBidiOpen` 169 → 164；服务端构造只归因未改 |
| — | 入站队列排空后丢弃底层数组（**已落地，ADR-062**） | `BenchmarkBidiPingPong` 的 alloc profile：`admitLocked` 的 append 每次收帧 1 次分配 | `BenchmarkBidiPingPong` 46 → 44 `allocs/op`、2740 → 2580 B；不变量断言只改取值方式（`queuedLocked()`），语义未改 |
| — | 每调用小字符串：`CallInfo.QueueGroup`、inbox 校验的 token 切片、编码列表的 `strings.Split`（**已落地，ADR-064**） | `BenchmarkUnary` 的 alloc profile：`queueGroupFor` 1/op + `validateInbox` 1.5/op + `headerList` 1/op | `BenchmarkUnary` 70 → 66 `allocs/op`、5454 → 5318 B；`CallInfo` 与校验规则不变，队列组在 `Mount` 时按服务算好 |
| — | 每调用常量 header 值、procedure 缓存与请求体内嵌（**已落地，ADR-067**） | `BenchmarkUnary` 的 alloc profile：`setHeader` 5.0/op、服务端 `&streamMessage{}` 1.0/op | `BenchmarkUnary` 66 → 60 `allocs/op`、5317 → 5293–5302 B；`BidiPingPong` 43 → 42；共享切片只读，协议与 API 不变 |
| — | 每调用路由表的 `sync.Map` 开销（**已落地，ADR-068**） | `BenchmarkUnary` 的 alloc profile：`attach` 与 `registerUnary` 各 1 个 entry 节点 + 1 次键装箱，合计 4.0/op | `BenchmarkUnary` 60 → 56 `allocs/op`、5302 → 5159–5167 B；`BidiPingPong` 不变，全量 `-race` 通过 |
| — | 一元编码缓冲复用（**已落地，ADR-069**） | `BenchmarkUnary` 的 alloc profile：两端各 1 个逃逸的 `bytes.Buffer` + 1 次 `grow`，合计 4.0/op | `BenchmarkUnary` 56 → 52 `allocs/op`、5166 → 4941–4950 B；帧流仍每消息新建（ADR-060 对帧流的结论不变） |
| — | 每消息解 reader、帧流编码缓冲与栈上解析帧（**已落地，ADR-094**） | `ServerStreamWindow/window=16` 的 alloc profile：`bytes.NewReader`、帧流 `encodeMessage`、`parseFrame` 各 1 alloc/消息；复核实测 `outboundFrame.payload` 无写入点，帧流 `Send` 同步发布 | `BenchmarkUnary` 52 → 50、`BidiPingPong` 42 → 33–34（预算按 GOMAXPROCS 上限取 34）、`ServerStreamWindow/window=16` 18,409–18,413 → 14,278–14,284 allocs/op（-22% 对象、-14% 字节）；`sliceReader` 与预分配 header map 实测无收益不做；默认窗口 16 不变 |
| — | #8 `callMetrics` | 随 `C8#6`（ADR-045）一起 | 不单独排期 |

`#7` 不做，除非先有构造期并发终止的新用例；它的收益是负的（删的是正确代码）。

`#1` 的复算（2026-12-11，未开工）：`latch` 在当前树上是**净增约 22 行**，不是净减 40。8 处 `chan struct{} + sync.Once` 各少一个字段（`settled`、`finished`、`frameQueue.overflow`、`Service.poolGone`/`drained`、`Transport.poolGone`/`drained`、一元 `wake`，共 −8 行），新增的 `latch` 类型、构造与三个方法与注释约 30 行；初始化、关闭与读取三处的行数不变（`make(chan)` → `newLatch()`、`once.Do(close)` → `open()`、`<-ch` → `<-done()`）。`pump` 要同时收容客户端读循环（`finished` + overflow → `abort`）与服务端读循环（`ctx.Done()` + overflow → `terminate`），两条终止策略不同，要么传 5 个参数、要么把策略搬进回调；这与 `poolSub`（R-P2-05）是同一笔账：胶水成本大于行数收益。因此本项不独立开工，等下一次真正修改某条终止路径时顺带处理；`settled`/`finished` 的 `Once` 语义不因此改变。

步 6 的落地记录：`flow.go` 新增 `recvFlow`/`sendFlow` 及 11 个记账方法，两端各自迁移，`clientStream` 59 → 49、`serverStream` 45 → 38 字段（客户端 12 个旧字段并成 2 个、服务端 9 个并成 2 个；提案估的 45 → 39 多算了一个），净减约 40 行。不变量断言逐字未改（只跟了 8 行字段路径），`flow_test.go`/`credit_test.go` 断言 0 改动；5 条受影响变异重写并逐条手杀，另 2 条（`stream-ended-callback-may-close`、`opening-slot-early-release`）未受影响；`trustlab check` 仍是 27 gate / 39 mutation / 25 claim。默认与夜间证据推迟到下一次冻结提交统一重跑（见 ADR-048「实验期的节奏裁定」）。

2026-12-11：`gocyclo`（阈值 15）与 `funlen`（100 行 / 60 语句）已启用为棘轮，6 个函数带 `//nolint` 并各自写明「为什么拆开更差」，都指向本行的 #6；新增超限函数会直接让 `golangci-lint` 失败。这条只阻止增长，不替代拆分。`example/` 与 `tools/` 不在棘轮范围内（配置按路径排除这两个目录的两条 linter），理由见 `dev-environment.md` §2。同批还让 `godox`（只盯 `FIXME`）与 `nolintlint`（必须点名 linter 并写理由）真正生效，把 `dupl` 阈值降到 100，并拆掉全树最复杂的 `options.validate`（28 → 4），详见 ADR-057 与台账 §13.4。

另有一条跨批次硬约束：**冻结后若再次改动信封（新增 header、收紧限值），必须确认校验只有一处实现**——这正是 #3 排到 1.0 前的原因，不要在冻结后把它重新拆开。

### 3.3 1.1 候选（1.0.0 发布后复核，2026-12-10）

这三项来自 1.0.0 发布后的外部复核。它们都不是缺陷，所以没有进 1.0.1；只有触发条件成立才开工，避免把补丁做成功能批次。

| 项 | 硬触发 | 验收 | 状态 |
|---|---|---|---|
| `StreamMetrics.PublishFailures` | 有人需要按调用聚合「终态没送达」，或 WARN 日志无法接入告警 | 只在 `StreamEnded` 非零，计失败的终态发布尝试次数（同一 `end` 帧可由终止路径与 `finalize` 各失败一次；帧流最多 3，一元最多 1）；不新增回调；不改 wire | 已落地（ADR-085/ADR-086；待随下一次版本发布） |
| `WithShutdownGrace`（排空） | 有使用方在滚动升级中观察到「已摘流量仍有 Canceled」 | 先写 ADR supersede ADR-042：定义流与一元各自的排空边界（at-most-once、无 resume），再谈选项 | 候选，ADR-042 不反转 |
| `Transport.Close` 超时 | 无 | `Transport.Shutdown(ctx)` 已是带预算的版本，`Close` 保持无限等待并写进文档 | 已有，不新增 |
| `C6` 锁外发布（每流写协程或 in-flight 守卫） | 真实部署里「同进程一个慢消费者让同条流其它操作停顿」的 pprof/trace 证据，且原型证明修复能改善（ADR-055 supersede ADR-045 的 `C6` 行）；单机合成停顿不算满足 | 一条慢连接不再让 `Receive`/`Close`/指标等待 reader；`seq` 顺序与「`end` 最后」不变；`TestPublishHoldsStreamLockAcrossSocketWrite` 与 `TestStalledPublishStopsTheReader` 反转 | 候选 |

明确不做：把 `duplicateResponses` 与 `lateFrames` 暴露到 `Metrics`。前者是防御性计数，不是契约；后者属于池级、无法归属到单流，暴露后会被当成承诺。

2026-12-15（ADR-085）：`StreamMetrics.PublishFailures` 已落地到服务端 `StreamEnded`（客户端与 `StreamStarted` 为零；帧流统计 `headers`/`end`，一元统计 `status`，含单次 `ErrMaxPayload` 重试后的失败）。因为新增公开字段，下一次发布按 SemVer 应为兼容次版本；已定为 `v1.1.0`（2026-12-25），见 `CHANGELOG.md` 的 `[1.1.0]` 与发布清单 §10。`duplicateResponses` 与 `lateFrames` 的「不做」结论不变。

2026-12-16（ADR-086）：明确 `PublishFailures` 计的是失败的终态发布尝试次数而非失败的帧：一次尝试（含单次 `ErrMaxPayload` 降级重试）失败计 1；同一 `end` 帧在 `abortWith`/`timeout`/`keepaliveIdleExpired` 失败后由 `finalize` 重试仍失败会计 2，因此帧流单次调用最多 3（`headers` 1 + `end` 2），一元最多 1；`TestMetricsPublishFailuresCountsFailedAttempts` 钉住该口径。

2026-12-18（ADR-089）：补齐帧流终态守卫：`finalize` 在锁内先计数再置 `finished`，迟到的终止/入站路径不再重发 `end` 或追加 `PublishFailures`，`metricsEndInfo` 在锁内读取计数；一元 `abortWith` 在计数后先关闭 `statusPublishDone` 再写失败 WARN，`cleanup` 不再等待慢日志 handler。上限口径与预算断言不变。

### 3.4 profile 复核后的性能候选（2026-12-14）

1.0.0 发布后对「本机 `example/server` + dev NATS」的 100 并发压测抓了 30 秒 CPU profile 与一次堆采样（ADR-073）。结论是库本身没有热点：服务端 `connectnats` 合计 13.9%（最大单项是 protobuf 序列化 3.5%），客户端 9.3%，用户态 mutex 竞争 ≤1.2%。有量级收益的只有下面两项，都属于「改一次、收益可测、但当前不划算」，因此只登记不排期。

| 项 | 依据（同一轮 profile） | 硬触发 | 验收 | 状态 |
|---|---|---|---|---|
| 数据帧的帧类型/序号内联进 payload，控制帧仍用 header | 每帧都带 `Connect-Frame`，nats.go 收包必须 `readMIMEHeader` 建 map：`readMIMEHeader` 占客户端分配 20%、服务端 29%；`DecodeHeadersMsg` 占 24%/35%。每数据帧可省 30–40 B，四方法一轮 2 809 → 约 2 300–2 400 B | 单核跑不到 10k rps 且 CPU 已满，或 WAN 带宽/流量成本成为约束，或单节点目标 >50k rps | 线协议 v2 与 v1 并存有协商路径；`protocol.md` 同步；fuzz 覆盖「header 缺失/截断」；分配降 14–20% 且 p50 不退 | 候选（ADR-073） |
| 每调用流对象池化 | 一元调用 5 021 B/52 allocs，其中 `clientStream` 720 B、`serverStream` 592 B、每流队列约 424 B；构造占客户端分配 23%、服务端 21.5% | GC 稳定超过 15%，且 p99 出现与 GC 相关的抖动（当前客户端 `gcDrain` 7.35%、`scanObject` 0.75%） | 复用后无残留状态（`Once`/`cond` 重建、无悬挂路由引用）；一元分配降 20–25% 而混合负载不掉 | 候选，优先级低于上一项 |

两项都不改变对外 API 与默认值。共享 `Transport` 的部署形状不属于库改动：`-conns` 的 A/B 显示吞吐不变（1 / 10 / 100 条连接为 6 509 / 5 079 / 6 666 rps，差异在路径波动内），收益在协程数与 broker 连接数，已写进 `production-deployment.md` §7，见 ADR-073。


## 4. 保护清单（评审同意、也与既有裁决一致）

以下结构看起来复杂，但是修复的直接产物，重构时保持原样：

- `keepaliveLoop` 的最小堆 + 单 goroutine；`step` 可拆纯函数，堆结构不动。
- `serverUnaryCall.sending`/`abortPending`：一元双发布的守卫（R-P0-02）。
- end 之后的迟到帧丢弃、`seq` 在发布成功后才提交、credit 在发布成功后才记账（R-P0-03、R-P0-05）。
- 客户端 opening 宽限期（`stopInOpening`）：取消时 `ready` 可能已在路上。
- 一元单消息与帧式流两条路径：不为统一代码把一元退回帧式。

## 5. 成本模型

| 项 | 估算 |
|---|---|
| 变异的文本锚点 | 39 条中 9 条在 `client_stream.go`、7 条在 `unary_server.go`、6 条在 `server_stream.go`、1 条在 `flow.go`；建议 2/3/4/8 正好重写这些文件的核心片段，锚点必然要重写 |
| 变异与源码的一致性 | 每次改完先跑 `trustlab check`；`find` 对不上会直接失败，不会拖到证据阶段 |
| 证据 | 默认规格约 17 分钟、夜间约 12–15 分钟，一轮「改动 + 重锚定 + 两份证据 + `verify`」约 35 分钟；纯文档/测试提交同样要重跑，因为 `sourcehash` 覆盖全部跟踪文件 |
| 回归基线 | 每步前后 `go test -race -count=3 ./...`，重点 `state_matrix_test`、`termination_matrix_test`、`credit_test`、`flow_test`、`lifetime_test`、`opening_slot_test`、`single_shot_test`、`FuzzProtocolValidation` |

## 6. 结论

评审方向对，但它按旧基线度量，且「先修 N1–N8 再做结构」的前提已不成立。1.0 前的结构工作只保留两项：`#3`（信封校验单一实现）与 `#4`（终止入口收敛）——它们能让 1.0 的承诺失效，其余只影响维护成本。`#2` 已由 ADR-048 supersede ADR-039 并落地；`#7` 不做；`#5` 经 2026-12-09 实测否决（净收益约 15 行，非原估 50 行），并入 `R-P2-04`；`#1`/`#6`/`#8` 带硬触发排到 1.0 后。

因此 1.0 的质量口径是「已知的正确性风险为零 + 每一处剩余债务都有触发条件与验收标准」，不是「结构债清零」。在跨机器、网络分区、24h soak 仍未验证的阶段，把预算从覆盖面挪到纯去重是错误的方向。

2026-12-09 复测测试文件整理（`E8`）：71 个测试文件、最大 944 行，`termination_*`、`state_matrix`、`single_shot`、`fault` 等已按主题切分，再拆只是搬运行数、不改变证据；因此 `E8` 维持 1.0 后。同一轮补的是队列组语义的证据（`P18-R`）：`WithQueueGroup` 从未被真正执行，两条分摊用例也不在任何 gate 里。
