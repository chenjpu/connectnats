# connectnats 代码评审问题台账与修复计划（V2-P18）

| 项目 | 内容 |
|---|---|
| 版本 | v1.0（2026-12-06 裁决） |
| 基线 | `connectnats-go` 提交 `f7d3940`（代码同 `bd76de7`，工作树干净） |
| 输入 | `docs/code-review-external.md`（外部三轮静态评审）、`docs/code-review-self-implementation.md`（白盒自查）、`docs/code-review-self-crosscheck.md`（逐条核验） |
| 关系 | 本文是问题台账 + 修复计划；三份评审原文保留为证据，不改写 |
| 目标 | 1.0.0 前清掉全部 P0 与 1.0 范围内的 P1；其余进入显式待办 |
| 约定 | 行号为 2026-12-06 快照，会随修复漂移；定位以符号名为主，行号为辅 |
| 已修标注 | 必须引用测试名或提交；只改文档、行为未变的条目写「已文档化」，不得写「已修」 |

状态取值：`待办` / `进行中` / `已修` / `部分修` / `已裁决不修` / `1.0 后`。

---

## 1. 合并结论

三份评审的 P0 互不相交：外部评审命中并发时序、威胁模型、锁粒度、时钟单调性；白盒自查命中回调重入、失败路径计数、一元双发布。合并后 P0 共 6 项，P1 共 12 项，P2 共 21 项，另有 4 条被证伪或明确不采纳的结论。

两处外部事实错误已由上游源码纠正，不再进入修复范围：

| 结论 | 核验 | 处置 |
|---|---|---|
| 「ping 不携带 credit」 | `sendKeepalivePing` 走 `publishLocked`，后者在 `outstandingCredit()` 为真时搭载 `Connect-Consumed`（`client_stream.go:668/1269`、`server_stream.go:710/915`） | 证伪；真问题是「credit 发布失败后不回滚」，并入 R-P0-05 |
| 「connectgzip 没有池化压缩器」 | `connectrpc.com/connect/v2@v2.0.0/connectgzip/connectgzip.go:53-54` 有 `writers`/`readers` 两个 `sync.Pool` | 证伪；P8 压缩项降级为「待实测」 |

---

## 2. 问题台账

### 2.1 P0（1.0.0 前必须修）

| ID | 严重度 | 问题 | 来源 | 锚点（快照） | 批次 | 状态 |
|---|---|---|---|---|---|---|
| R-P0-01 | 高 | `StreamEnded` 回调中调用同一流 `Close()` 永久死锁：回调在 `cleanupOnce.Do` 内，`Close → cleanup` 重入同一个 `sync.Once` | 自查 | `client_stream.go:1159-1178`、`unary_client.go:504-512`；承诺见 `metrics.go:128-130` | A | 已修 |
| R-P0-02 | 高 | 一元双发布：`Send` 锁外 `PublishMsg`，`sent` 之后才置位，`abortWith` 可在窗口内发第二条响应 | 自查 | `unary_server.go:380-414`、`:449-462`、`:300-306` | A | 已修 |
| R-P0-03 | 中 | 序号/发送计数在可失败步骤前推进：`encodeMetadata`/`publishLocked` 失败后 seq 已消耗，重试被判 `DataLoss` | 自查 | `server_stream.go:568-619`、`client_stream.go:358-368` | A | 已修 |
| R-P0-04 | 高 | `Mount` 期间数据竞态：先建订阅，后无锁写 `subs`/`poolSub`/`opts.metrics`，回调并发读 | 外部 C1 | `server.go:186-245`、`server_dispatch.go:126`、`server.go:376-384` | B-1 | 已修 |
| R-P0-05 | 中 | credit 发布失败后不回滚，发送方可能永久停滞；ping 未无条件携带累计 consumed | 外部 C2 | `client_stream.go:544-580/668/713-726`、`server_stream.go:494-500/696-710`、`flow.go:105-115` | D | 已修 |
| R-P0-06 | 高 | 路由 token 可预测：`routeToken`/`instanceID`/`streamID`/池前缀全部来自同一 `nuid` 生成器，合法调用者可从 `ready` 取样本还原步长 | 外部 S1 | `server_dispatch.go:115`、`server.go:175`、`client_stream.go:177`、`unary_client.go:113`、`transport.go:148` | C | 已修 |

### 2.2 P1（1.0 范围内修，或先文档写死）

| ID | 严重度 | 问题 | 来源 | 锚点（快照） | 批次 | 状态 |
|---|---|---|---|---|---|---|
| R-P1-01 | 高 | opening 阶段取消后并发名额被占用最长 5s：`releaseSlot` 绑在 `cleanup` 上 | 外部 C4 | `client_stream.go:1113-1127`、`:1159-1178` | B-1 | 已修 |
| R-P1-02 | 高 | 无「最长调用时长」与「空闲数据超时」：只发 ping 的流可无限占用名额 | 外部 S2 | `server_stream.go` 超时装配处、`WithMaxConcurrentCalls` 默认 1024 | B-2 | 已修（默认关闭） |
| R-P1-03 | 高 | keepalive 三问题：堆条目保留 `peer`、挂钟非单调、ping/过期在单 goroutine 内联 | 外部 C5 | `keepalive.go:41/51/181/267/273` | B-2 | 已修 |
| R-P1-04 | 高 | 网络 I/O 在流状态锁内：背压时 `readLoop` 被 `mergeConsumed` 卡住，尾延迟拉长 | 外部 C6 | `client_stream.go:677-698`、`server_stream.go:720-741` | G | 1.0 后（ADR-045/055） |
| R-P1-05 | 高 | 客户端对 `ready.reqInbox` 校验过松：只查形状，不查自己的 inbox 前缀 | 外部 S4 | `wire.go:416`、`subject.go:171`、`production-deployment.md §4` | E | 已修 |
| R-P1-06 | 高 | micro 回复未校验 subject，且 `id` 与路由 token 同源 | 外部 S5 | `micro_server.go:60-108`、`server.go:174` | C + E | 已修 |
| R-P1-07 | 中 | NATS 回调入口无 `recover`；fuzz 只覆盖 `parseFrame`/`decodeEndStream` | 外部 S7 | `server_dispatch.go`、`micro_server.go:60`、`unary_server.go:521` | E | 已修 |
| R-P1-08 | 中 | 输入上界缺失：`Connect-Timeout-Ms` 乘法溢出、`Connect-Window` 32 位截断 | 外部 S6 | `wire.go:365`、`unary_server.go:169` | E | 已修 |
| R-P1-09 | 中 | 一元服务端请求体滞留：`Receive` 解码后未置空 `c.request` | 外部 P10 | `unary_server.go:340` | E | 已修 |
| R-P1-10 | 高 | `Shutdown` 是立即中止而非排空，命名与 README 暗示不一致 | 外部 C3 | `server.go:386-397`；`README` 示例 | F | 已修（ADR-042） |
| R-P1-11 | 中低 | `subjectCount` 上限存在并发竞态，注释「never exceeds」不准确 | 自查 | `transport.go:355-376`、`:88-91` | B-1 | 已修 |
| R-P1-12 | 中低 | 一元成功路径未走 `validateInbox`，与错误路径不对称 | 自查 | `unary_server.go:521-524`、`:663-681` | E | 已修 |
| R-P1-13 | 中 | keepalive 的 `TryLock` 失败后 `markSent`：只接收、不出帧的流会连续错过 ping，被对端按 timeout 判死 | 外部 N1 | `client_stream.go` `sendKeepalivePing`、`server_stream.go` `sendKeepalivePing`、`keepalive.go` `step` | F2 | 已修 |
| R-P1-14 | 中低 | 空闲超时被重复 credit 刷新：`handleInbound` 的 `credit` 分支无条件 `progress.markSeen()`，不检查累计值是否前进 | 外部 N2 | `server_stream.go` `handleInbound`/`mergeConsumed` | F2 | 已修 |
| R-P1-15 | 低 | `WithMaxCallDuration` 不作用于一元调用：不带 `Connect-Timeout-Ms` 的请求没有 deadline | 外部 N3 | `unary_server.go` `newServerUnaryCall` | F2 | 已修 |

### 2.3 P2（文档、供应链、性能与结构；1.0 前只做零风险部分）

| ID | 问题 | 来源 | 处置 | 状态 |
|---|---|---|---|---|
| R-P2-01 | `Transport.Close` 可能无限等待；`poolRejection` 同类型旧错误会误判；丢包检测只在下一消息到达时；`NewTransport` flush 忽略调用方 ctx；双状态来源与注释矛盾 | 外部 C7 | 文档写明 `Close` 无超时、慢消费者爆炸半径与单连接口径；`poolRejection`/丢包检测/`NewTransportContext` 留 1.0 后（ADR-045） | 部分修 |
| R-P2-02 | 流控逻辑两端复制、`clientStream` 状态机分散、长函数 | 外部 C8 | 已抽出 `awaitCredit`（`stall.go`）、`recvWindow.stampOutstandingCredit`（`flow.go`）、`frameQueue`（`frame_queue.go`）三处机械重复；方向记账进一步收进 `recvFlow`/`sendFlow`（ADR-048，P18-N）；`sendLocked`/`receiveOne`/`handleInbound` 的对偶状态机刻意保留（ADR-039）；终止入口已收敛为 `terminateLocked`（ADR-047 #4，P18-J），长函数与其余结构项留 1.0 后 | 部分修 |
| R-P2-03 | 每次一元调用多一个 `watchContext` goroutine | 外部 P1 | 一元客户端改 `wake` 通道 + `select { <-wake; <-ctx.Done() }`，等待期间零 goroutine（32 在途调用 96 → 64）；机制不是 `context.AfterFunc`，理由见 ADR-058；流式两条仍保留 watcher | 已修（ADR-058） |
| R-P2-04 | `runPool` 每条消息读 `Dropped()`（订阅锁争用） | 外部 P2 | 不修（profile 证伪，ADR-059）：`Dropped` 0.12 ms / 197 s delay（0.00006%）、CPU 0 样本；`#5 poolSub` 同批关闭 | 不修（§13.7） |
| R-P2-05 | 单连接吞吐瓶颈更可能是 nats.go 读协程，而非 `runPool` | 外部 P3 | 文档补「一个 Transport = 一条连接 + 一个读协程」+ 慢消费者共享池队列的爆炸半径；饱和基准见 `transport_bench_test.go` | 已修 |
| R-P2-06 | 每帧 header 分配可再省约 3 次 | 外部 P4 | 实测 `setHeader` 4/op + `newFrame` 2/op + `FormatInt` 1.15/op；任何帧内值数组都让接收侧的 `frame` 从 48 B 涨到 120 B（2 帧/往返），字节是负收益；每流复用 header map 又要依赖 nats.go 的序列化时机。按 ADR-059/060 口径关闭（ADR-063、§13.10） | 已结（§13.10） |
| R-P2-07 | 默认内存上界偏大（1024×16×1 MiB ≈ 16 GiB） | 外部 P7 | `Mount` 在 `≥1 GiB` 时打 WARN；不改默认值（ADR-044） | 已修 |
| R-P2-08 | 编码/解压缓冲未池化；压缩项已被证伪 | 外部 P8 | 不修（分配 profile 未证明，ADR-060）：无压缩路径 `encodeMessage` 占 3.71%（第 9），identity 解压 0 分配；池化会把交给 `PublishMsg` 的切片放进共享池 | 不修（§13.7） |
| R-P2-09 | 没有调用方身份，`Connect-Req-*` 身份 header 不可信 | 外部 S3 | README「已知限制」与 `production-deployment.md` §7 单列；不改代码 | 已修 |
| R-P2-10 | Actions 用 tag 固定，`nats:2` 浮动 | 外部 E1 | Actions 固定到提交 SHA + Dependabot；镜像 digest 需访问镜像仓库，登记为发布清单已知问题 | 部分修 |
| R-P2-11 | 缺 `SECURITY.md`、`dependabot.yml`、`CODEOWNERS` | 外部 E2 | 补前两项；`CODEOWNERS` 单人项目可免 | 已修 |
| R-P2-12 | 根模块带测试/示例依赖（`nats-server`、`otel*`） | 外部 E4 | E4 的 `example/`/OTel 部分已由 ADR-052 完成；`internal/natstest` 保留主模块，不引入 `go.work`（ADR-065、§13.12） | 已结（§13.12） |
| R-P2-13 | 提交信息与注释用内部编号，脱离计划文档不可读 | 外部 E6 | 提交信息改为自描述标题（`docs:`/`fix:` + 说明），内部编号只放正文；注释引用改符号名或文档锚点（`dev-environment.md` §4） | 已修 |
| R-P2-14 | 计划类文档与使用者文档混在 `docs/` | 外部 E7 | 新增 `docs/README.md` 索引（类型/状态/入口），不搬迁文件 | 已修 |
| R-P2-15 | 根目录 60+ 测试文件 | 外部 E8 | 不按主题合并、不加 build tag；长用例继续环境变量自跳过（ADR-066、§13.13） | 已结（§13.13） |
| R-P2-16 | `Option` 的 0 值语义不一致（不限/关闭） | 外部 E9 | README「`0` 值语义」矩阵 + ADR-044；API 收敛留 v2.x | 已修 |
| R-P2-17 | README 的「已冻结」口径与预览定位冲突 | 外部 E10 | 统一为「协议 v1 冻结、API 预览」；README/CHANGELOG/清单复核一致 | 已修 |
| R-P2-18 | `end` 之后、ctx 取消前迟到帧未统一拦截 | 自查 | `handleInbound` 入口加 `endSent`/`terminating` 判定 + 计数 | 已修 |
| R-P2-19 | 终结帧发布失败被静默吞掉，无日志 | 自查 | 记 WARN + 计数；不改返回语义；P18-E 覆盖 `finalize`/`abortWith`/`timeout`，F2 补齐空闲超时路径 | 已修 |
| R-P2-20 | `WithReadBuffer` 文档称「仅 `WithWindow(0)` 生效」，实际无条件影响池队列容量 | 自查 | 修 `connectnats.go` 注释与 README：池队列下限 256，有限窗口时每流队列仍随窗口 | 已修 |
| R-P2-21 | 陈旧注释：`M6 adds the timer`、`reader 退订` | 自查 | 改注释：keepalive 指向 `keepalive.go`，`design.md` §5.5 改为「停止收帧并清理路由」 | 已修 |
| R-P2-22 | `Service.isClosed()` 每次 dispatch 取 `service.mu`；`metricsInfo()` 在判空之前求值 | 外部 C8#5/#6 | `closed` 改 `atomic.Bool`（1.0 已交付）；`metricsInfo` 惰性构造按 profile 关闭：CPU 累计 0.02 s / 19.57 s（0.1%），不进热点（ADR-059） | 已结（§13.7） |
| R-P2-23 | 每次调用的构造分配（两端各约 15% cum） | 自查（ADR-060 遗留） | 两个 `sync.Once` + 闭包对改为字段 + 方法；一元删掉派生 ctx 与 `cancel`，`cleanup` 直接关 `wake`。`BenchmarkUnary` 77 → 70 `allocs/op`，新增 `BenchmarkBidiOpen` 169 → 164（ADR-061） | 已修（§13.8） |
| R-P2-24 | 入站队列每收一帧分配一次底层数组（`popLocked` 从前端切片，深度 1 时 cap 归零） | 自查（ADR-062） | `recvFlow` 加 `head`，排空后截回 0；队列满且有空槽时先把存活消息压实到头部再扩容。`BenchmarkBidiPingPong` 46 → 44 `allocs/op`、2740 → 2580 B（ADR-062） | 已修（§13.9） |
| R-P2-25 | 每调用现算小字符串：`CallInfo.QueueGroup`、inbox 校验的 token 切片、编码列表的拆分 | 自查（ADR-064） | 队列组在 `Mount` 按服务算好放进 `Service.queueGroups`；`validateInbox` 与 `headerList` 改为无分配的切分。`BenchmarkUnary` 70 → 66 `allocs/op`、5454 → 5318 B（ADR-064） | 已修（§13.11） |

### 2.4 不采纳 / 已证伪

| 编号 | 结论 | 裁决 | 记录 |
|---|---|---|---|
| N-01 | 预览版也打 `v0.x` tag（E3） | 维持不打任何 tag；1.0.0 才打 | ADR |
| N-02 | `go.mod` 降到真实最低版本（E5） | 维持 `go 1.27.4`（GO-2026-6859） | ADR |
| N-03 | connectgzip 未池化 | 证伪，不改 | 台账 §1 |
| N-04 | ping 不携带 credit | 证伪；只修「失败不回滚」 | 台账 §1 |

---

## 3. 修复批次

每批 = 一个签名提交（B 拆两次）+ 全套门禁 + 两份证据 + 同步台账状态。

### P18-A 一次性语义与失败路径（P0，1.0）

| 子项 | 改动 | 关键测试 |
|---|---|---|
| A-1 R-P0-01 | `cleanup` 只做资源释放；`StreamEnded` 由 `cleanupOnce` 的那个唯一执行者在 Once 返回后调用（`claimed` 局部标志判定），客户端流与一元客户端各一份 | `TestStreamEndedCallbackMayClose`、`TestUnaryStreamEndedCallbackMayClose`；回调内 `Close` 并发 `Receive` 跑 `-race` |
| A-2 R-P0-02 | 增加 `sending bool` + `abortPending *connect.Error`：`Send` 锁内置位，成功后置 `sent`；`abortWith` 见 `sending` 只记 pending，失败后补偿发布 | `TestUnaryAbortWhileSendingSkipsPublish`、`TestUnarySendAbortRaceExactlyOneResponse`（40 轮断言恰 1 条） |
| A-3 R-P0-03 | 先算 `next := sendSeq+1` → 编码 → 发布 → 成功后提交 `sendSeq`/`recordSent`/`headersFlushed`；客户端 `Send` 同构 | `TestServerSendSeqNotConsumedOnHeaderEncodeFailure`、`TestClientSendSeqNotConsumedOnPublishFailure` |

验收：`StreamEnded` 每流恰好一次；回调内 `Close`/`Send` 不死锁；`respInbox` 至多一条响应；失败后重试不触发 `DataLoss`；`-race` 全绿。

提交：`fix: make end callbacks and send counters single-shot`

### P18-B-1 竞态与名额（P0/P1，1.0）

| 子项 | 改动 | 关键测试 |
|---|---|---|
| B1-1 R-P0-04 | `opts` 在订阅前完全组合；先 `openPool()`，再方法订阅、`_cancel`、`$SRV`；`subs`/`poolSub` 读写全在 `service.mu` 下；全部订阅建完后一次 `flushMount` | `TestMountConcurrentOpenRace`（Mount 中并发 open，`-race`；规格 gate `mount-race`） |
| B1-2 R-P1-11 | 未命中路径加 `subjectMu`，进入锁后再查一次，保证同名并发查找只计数一次、`len(subjects)` 与 `subjectCount` 同时 ≤ 4096；改注释 | `TestSubjectCacheConcurrentBound`（同名并发 + 64×2000 跨上限） |
| B1-3 R-P1-01 | 名额释放与路由拆除拆成 `releaseSlot` / `detach`：终止即还名额，响应路由保留到 opening 宽限期结束；一元同构 | `TestOpeningCancelReleasesSlot`（`maxConcurrent=1`，取消 opening 调用后下一次调用不被拒）；名额计数归零 |

状态：已修（2026-12-07）。

提交：`fix: close mount and quota races`

### P18-B-2 配额与保活（P1，1.0）

| 子项 | 改动 | 关键测试 |
|---|---|---|
| B2-1 R-P1-02 | 新增 `WithMaxCallDuration(d)`：服务端取 `min(客户端声明, d)`；新增 `WithStreamIdleTimeout(d)`：任一方向的数据帧或 credit 都算进展，`ping` 不算，到期发 `deadline_exceeded`（`stream made no progress`）；默认关闭，仅服务端生效 | `TestMaxCallDurationTruncatesStream`、`TestStreamIdleTimeoutReapsPingOnlyStream`、`TestStreamIdleTimeoutCountsCreditAsProgress`、`TestStreamIdleTimeoutCountsServerSends`（规格 gate `lifetime-bounds`） |
| B2-2 R-P1-03 | `unregister` 锁内置 `entry.peer = nil`（`step` 锁内取局部引用，避免 nil-deref）；活动时间改相对 `keepaliveEpoch` 的 `time.Duration`（`time.Since` 单调读数），到期比较不再混用挂钟；`sendKeepalivePing` 用 `TryLock`（F2 起失败返回哨兵并短退避重试，见 ADR-040） | `TestKeepaliveUnregisterReleasesPeer`、`TestKeepalivePingSkipsBlockedSender`、`TestKeepaliveStampsAreElapsedDurations`、`TestKeepaliveIdleReapsPingOnlyPeer` |

状态：已修（2026-12-07）。两点如实记录：① 挂钟跳变无法在进程内注入（单调读数不受影响，改 `keepaliveEpoch` 等于改单调时间），因此由「活动时间类型为 `time.Duration` + 无挂钟比较」的结构用例钉住，而不是行为用例；② `TryLock` 跳过 ping 时记一次「已发送」——这一判断被第二轮评审 N1 证伪（只接收的流会连续错过 ping，见 `R-P1-13`），F2 已改为返回 `errPingDeferred` 并短退避重试（ADR-040）。

提交：`fix: bound call lifetime and keepalive bookkeeping`

### P18-C 标识随机化（P0 安全，1.0）

| 子项 | 改动 | 关键测试 |
|---|---|---|
| C-1 R-P0-06 | 新增 `randomToken()`（`crypto/rand.Text()`，26 字符 base32），替换 `routeToken`/`instanceID`/`streamID`/池前缀；micro `id` 单独生成 | `TestTokensNotPredictableFromSamples`、`TestTokenShape`、`TestTokenNoCollision` |
| C-2 R-P1-06（id 部分） | micro `id` 与路由 token 不同源 | micro 用例断言 `id` 不出现在路由 subject |
| C-3 文档 | `protocol.md §2.1/§13.3`、`production-deployment.md §2.5`、`decisions.md` 威胁结论更正为「nuid 前缀共享 + 步长可推」，并新增 ADR-036 | 锚点复核；协议 v1 不变 |

状态：已修（2026-12-07）。`randomToken()` 的实现是 `crypto/rand.Text()`（标准库，无新依赖）；micro `id` 拆成 `Service.microID`，`instanceID` 只留在路由路径。如实记录：不可预测性无法用行为测试证明，`TestTokensNotPredictableFromSamples` 能自动判定的只是「共享前缀 + 递增序列」这个旧形状，真正的保证由 gate `token-random` 锚定 `token.go` 的源码路径（claim C18）。

提交：`fix: draw routing tokens from crypto/rand`

### P18-D 流控健壮性（P0，1.0）

| 子项 | 改动 | 关键测试 |
|---|---|---|
| D-1 R-P0-05 | 记账后置到发布成功之后（独立 `credit` 帧与 piggyback 两条路径）；失败保持 outstanding，下一帧自动重带；未 ready 时入 `outbox`，同样走发布成功后才记账 | `TestCreditDueStaysOutstandingUntilMarked`（flow 层）、`TestFailedPublishKeepsCreditOutstanding` |
| D-2 R-P0-05 | `window > 0` 时 ping 无条件携带当前累计 `dequeued`（接收方取 max，幂等，只多一个 header）；`window == 0` 不带 | `TestPingCarriesConsumedWhenWindowLimited`、`TestServerPingCarriesConsumedWhenWindowLimited` |
| D-3 | 故障注入：丢弃第 N 个 credit 帧后流可恢复 | **只做可控失败覆盖**：`MaxPayload` 调小让携带 credit 的帧发布失败；真实网络丢帧没有可靠注入点（`*nats.Conn` 无 publish 钩子），标注为未验证 |

状态：已修（2026-12-07）。补偿路径是「下一个出站帧 / 下一个 ping 重述同一累计值」，依赖保活开启（默认 `30s/90s`）；`WithKeepalive(0, 0)` 时只能等下一次业务帧。如实记录：真实丢帧未注入，测试证明的是「失败不记账 + 补带同一值」，见 ADR-037 与 claim C19。

提交：`fix: do not lose credit when its publish fails`

### P18-E 边界与防御（P1，1.0）

| 子项 | 改动 | 关键测试 |
|---|---|---|
| E-1 R-P1-05 | 客户端对 `ready.reqInbox` 走 `validateInbox(opts.inboxPrefix, reqInbox, clientToServer)`，删除了只查形状的 `validateRequestSubject`；`ready.reqInbox` 必须落在客户端自己的 inbox 前缀内 | `TestClientRejectsReadyOutsideInboxPrefix`；`TestValidateReadyRejectsBadRequestSubject`（补前缀外/`$SYS`/斜杠） |
| E-2 R-P1-08 | `Connect-Timeout-Ms` 转换 `time.Duration` 前限幅到 `math.MaxInt64/1ms`；`Connect-Window` 在 `open`/`ready`/一元服务端统一限幅到 `math.MaxInt32`；客户端生成 `Connect-Timeout-Ms` 时同样 clamp | `TestValidateOpenFailures`（超 window/超 timeout 负向用例）、`TestUnaryTimeoutAboveLimitIsRejected`、`TestValidateReadyRejectsWindowAboveLimit` |
| E-3 R-P1-12 | 一元成功路径在 `newServerUnaryCall` 先 `validateInbox(..., serverToClient)`，与 `rejectUnary` 对齐；`Reply` 不合规不再进入 handler | `TestUnaryRejectsWildcardReplyInbox` |
| E-4 R-P1-07 | 在用户回调边界统一 `recover`：四个 Metrics helper 用 `recoverCallback` 记日志（`connectnats: panic in callback`）并累加内部 `callbackPanics`；客户端构造器路径的 `StreamStarted` 保留「清理后重新抛出」契约（`streamStartedFromConstructor`）；新增 `FuzzProtocolValidation` 覆盖 `validateInbox`/`validateMicroReply`/`streamIDFromResponseInbox`/`decodeMetadata`/`validateOpen`/`validateReady` | `TestCallbackPanicIsContained`、`TestCallbackPanicInStreamEndedIsContained`、`TestMetricsPanicDuringConstructionReleasesTheSlot`；fuzz 冒烟无 crash |
| E-5 R-P1-09 | 一元 `Receive` 取走请求后立即释放载荷：`c.request = nil`，并清空内嵌的 `c.requestData`（`4529a4c` 起，ADR-075），大请求体不再随调用存活 | `TestUnaryReceiveReleasesTheRequestPayload`、`TestUnaryReceiveClearsRequestPayload` |
| E-6 R-P2-18/19 | `handleInbound` 入口在 `endSent`/`terminating` 后直接丢弃迟到帧并计数 `lateFrames`；`finalize`/`abortWith`/`timeout` 的 headers/end 发布失败记 WARN 并计数 `publishFailures` | `TestLateFrameAfterEndIsDropped`、`TestEndPublishFailureIsLoggedAndCounted` |
| E-7 R-P1-06 | micro 发现回复前校验 `msg.Reply`：至少两 token、无通配符/空白、拒绝 `$` 根命名空间（`$SYS`/`$JS` 等）；兼容 `_INBOX.<nuid>` 监控回复 | `TestMicroReplyInSystemNamespaceIsDropped` |

状态：已修（2026-12-07）。两处设计取舍需如实说明：

1. **panic 隔离放在用户回调边界，而不是每个 NATS 入口或整段 goroutine。** 入口级 `recover` 会把库自身的 bug 也吞掉，并可能留下半注册状态；goroutine 级 `recover` 则会让调用永远不结束。因此恢复只包住 4 个 Metrics 回调，记录 `callback`、`panic` 与 `stack`，调用继续。唯一例外是客户端构造器里的 `StreamStarted`：调用方还没拿到可用的 call，panic 清理半成品后必须回到调用方，否则它无从得知回调坏了（该契约由既有 `metrics_panic_test.go` 钉住）。
2. **E-7 只做结构过滤，不替代授权。** 谁能向哪个 subject 写入由 NATS ACL 决定；这里的过滤只阻止「一条极小请求让服务端把 JSON 发布进 `$SYS` 或通配符」。文档需同时写明这层不是鉴权。

`Connect-Window`/`Connect-Timeout-Ms` 的上界是**实现安全上限**，不是运维建议值；协议本身仍允许更大值，因此该限制写在 `protocol.md §4.2` 与 `production-deployment.md`，并在拒绝错误里回显上限。

提交：`fix: bound unparsed input and contain callback panics`

### P18-F 文档、口径与供应链（P1/P2，1.0）

| 项 | 内容 |
|---|---|
| F-1 R-P1-10 | 文档写死 `Shutdown` 语义：停止接新调用 + 立即中止在飞调用；`WithShutdownGrace` 作为 1.0 后增强登记 |
| F-2 R-P2-09 | README「已知限制」补：无调用方身份、`Connect-Req-*` 身份 header 不可信、回调串行执行、Mount 修复前不要滚动发布 |
| F-3 R-P2-01/05/16 | 补 `Transport.Close` 可能阻塞、慢消费者爆炸半径、单连接单读协程、Option 0 值矩阵 |
| F-4 R-P2-20/21 | 修 `WithReadBuffer` 文档与 `M6`/「reader 退订」陈旧注释 |
| F-5 R-P2-07 | `Mount` 默认配置内存上界 WARN |
| F-6 R-P2-10/11/13/14/17 | Actions 固定 SHA（需联网，可拆单独提交）、`SECURITY.md`、`dependabot.yml`、提交信息自描述约定、`docs/` 索引与状态头、冻结口径复核 |
| F-7 | 三份评审加状态头（快照 `f7d3940`、行号会漂移）+ 稳定 ID + 修复状态列 |
| F-8 | `decisions.md` 追加 ADR：token 随机化、一元单响应守卫、Shutdown 语义、版本与 tag 口径、配额选项、1.0 后重构登记 |
| F-9 | `v1.0-release-checklist.md` 增加「已知问题」行，链接台账 |

状态：已修（2026-12-08）。逐项落地：

1. **F-1**：`Shutdown` 语义在 `decisions.md` ADR-042、README 硬限制、`production-deployment.md` §9 统一为「停止接新调用 + 立即中止」，`WithShutdownGrace` 明确登记为 1.0 后增强。
2. **F-2/F-3**：README「已知限制与非目标」补无调用方身份、`Shutdown` 不排空、`Transport.Close` 可能无限等待、慢消费者共享池队列的爆炸半径、指标回调同步执行；新增「`0` 值语义」矩阵；`production-deployment.md` §7 同步同一口径。
3. **F-4**：`WithReadBuffer` 注释与 README 改为「池队列（下限 256）+ 无限窗口时的每流容量」；`client_stream.go`/`server_stream.go` 的 `M6` 注释改指 `keepalive.go`；`design.md` §5.5 的「reader 退订」改为「停止收帧并清理路由」。
4. **F-5**：`Mount` 在默认上界 ≥1 GiB 时打 `connectnats: default memory budget is large`，只提示、不改默认值；`TestMountWarnsAboutLargeDefaultMemoryBudget` 钉住「默认有、收窄后无」。
5. **F-6**：Actions 固定到提交 SHA（checkout v4.4.0、setup-go v5.6.0、golangci-lint-action v8.0.0、govulncheck-action v1.1.0）；新增 `SECURITY.md` 与 `.github/dependabot.yml`；`docs/README.md` 提供索引与状态；`dev-environment.md` §4 改为自描述提交标题。`nats:2` 的 digest 未固定，因为评审环境访问不到镜像仓库，登记为发布清单已知问题。
6. **F-7**：三份评审加状态头（基线 `f7d3940`、行号会漂移）；自查条目标为 `SI-1`–`SI-8` 并附台账 ID 与状态表；外部评审沿用 `C*`/`S*`/`E*`/`P*` 稳定 ID。
7. **F-8**：新增 ADR-041（一元单响应与计数后置）、ADR-042（`Shutdown` 语义）、ADR-043（tag/版本/`go 1.27.4`）、ADR-044（配额与 `0` 值）、ADR-045（1.0 后重构触发条件）；token 随机化仍由 ADR-036 覆盖。
8. **F-9**：发布清单新增 §6「已知问题（未关闭）」并更新 ADR 范围到 001–045（G2 后为 001–046）。

提交：`docs: close the P18-F documentation and supply-chain items`

### P18-F2 存活判定与一元预算（P1，1.0）

| 子项 | 改动 | 关键测试 |
|---|---|---|
| F2-1 R-P1-13（N1） | `sendKeepalivePing` 拿不到发送锁时返回 `errPingDeferred`，**不** `markSent`；`keepaliveLoop.step` 识别哨兵后把条目重排到 `now + min(interval/4, 1s)`（下限 10ms），不判死、不忙转。终态/未 ready 的跳过仍 `markSent`（没有可 ping 的对象，不是争用） | `TestKeepalivePingSkipsBlockedSender`（断言哨兵且时钟未前进）、`TestKeepaliveDeferredPingReschedulesSoon` |
| F2-2 R-P1-14（N2） | `mergeConsumed` 返回 `recordConsumed` 是否前进；`handleInbound` 的 `frameCredit` 分支只在前进时 `progress.markSeen()`。数据帧仍无条件算进展，`ping` 仍不算 | `TestStreamIdleTimeoutIgnoresRepeatedCredit`；保留 `TestStreamIdleTimeoutCountsCreditAsProgress` 证明前进时续命 |
| F2-3 R-P1-15（N3） | 抽出 `effectiveCallTimeout(client, limit)`，帧式与一元共用：一元即使没带 `Connect-Timeout-Ms` 也取 `min(0, d) = d` | `TestUnaryMaxCallDurationAppliesWithoutClientTimeout` |
| F2-4 R-P2-19 | `keepaliveIdleExpired` 收集 `publishEndLocked` 的错误并走 `logControlPublishFailure`，与 `finalize`/`abortWith`/`timeout` 一致 | `TestIdleEndPublishFailureIsLoggedAndCounted` |
| F2-5 R-P2-22 | `Service.closed` 改 `atomic.Bool`，`isClosed()`/`register`/`registerUnary` 读原子值；写入仍持 `mu` | 既有 `-race` 用例 |

状态：已修（2026-12-07）。如实记录：短退避的 `interval/4`、`1s` 上限与 `10ms` 下限是经验值，没有在极端锁争用下证明 ping 一定能在对端 timeout 内发出；`WithStreamIdleTimeout` 只拒绝重复同一累计值的 credit，逐次抬高 `Connect-Consumed` 的对端仍算进展，这种对抗性调用方必须配 `WithMaxCallDuration`（2026-12-08 更正：K 批次已加上界，超过本侧已发送数的 credit 按 `DataLoss` 终止；剩余盲区只剩「确认收到但不处理」）。指标参数的惰性构造（C8#6，8 处调用点）仍未做。

提交：`fix: keep deferred pings and idle progress honest`

### P18-G2 第二轮评审 N4–N7（P1，1.0）

| 项 | 内容 |
|---|---|
| G2-1 N4 | 客户端只在首个响应消息之前合并 `Connect-Res-*`：`responseMetaSealed` 封口，晚到的独立 `headers` 帧或 `msg` 上的元数据 → `Internal`；`handleHeaders` 整体进锁 |
| G2-2 N4/N5 | 响应元数据累计计入 `WithHeaderMaxBytes`（`0` 不限），超限 → `ResourceExhausted`；`headers` 帧不占 credit，无上限时 map 只受调用时长约束 |
| G2-3 N7 | `decodeEndStream` 的 trailer 键过 `canonicalHeaderName`，非法键丢弃（与一元 `applyTrailers` 同口径）；值仍拒绝 CR/LF/NUL |
| G2-4 N6 | 抽出 `Service.adopt`：`register` 失败先 `stream.cancel()`（停 deadline 定时器）再 `release()` + `reject` |
| G2-5 N5 | `logProtocolError` 的 `stream`/`procedure`/`subject` 封顶 256 字节、`error` 封顶 1 KiB，UTF-8 边界截断并带 `...` |

状态：已修（2026-12-08）。`N8`（空闲终结帧发布失败只丢错误）已由 F2-4 修复，本批不再改动。如实记录：封口是 v1 的收紧，第三方服务端在首条消息后继续发元数据会被判 `Internal`，不提供兼容开关；预算只管元数据字节，不管 trailer；日志截断不限速率。

提交：`fix: seal response metadata and bound protocol logs`

### P18-H 状态机不变量与重构计划（P2/计划）

| 项 | 内容 |
|---|---|
| H-1 | 新增 `invariants_test.go`：锁内一次采样 `clientStream`/`serverStream`，锁外断言 CI-1…CI-11、SI-1…SI-6（见 `docs/state-invariants.md`）；只加测试，不改生产代码 |
| H-2 | 两条刻意偏差不写成断言：本地终止不回滚 `recv` 计数；`timeout`/`abortWith`/`keepaliveIdleExpired` 发的 `end` 不先 flush headers |
| H-3 | 第三方复杂度评审 8 条建议逐条裁决，按「是否能让 1.0 的承诺失效」切分：#3（信封校验单一实现）与 #4（`terminateLocked`）提到 1.0 前；#1/#5/#6 纯去重、#2 需 supersede ADR-039、#8 并入 `C8#6`，全部排到 1.0 后并带硬触发；#7 否决（`docs/optimization-plan.md`、ADR-047） |

状态：不变量测试已做（2026-12-08）；#3 已做（P18-I）、#4 已做（P18-J）、#2 已做（P18-N，ADR-048，实验期提前执行）；#5 经 2026-12-09 实测否决（净收益约 15 行，非原估 50 行）并并入 `R-P2-04`，不单独开工；其余重构排到 1.0 后，触发条件与验收见 `optimization-plan.md` §3.1/§3.2。不变量只证明实现自洽，不覆盖跨机器时序、`sync.Once` 内部状态与泄漏（后者由 `goleak`/`testgate` 负责）。

提交：`test: pin stream state invariants`

### P18-I 信封校验单一实现（P1/已修）

| 项 | 内容 |
|---|---|
| I-1 | 新增 `envelope.go`：`parseRequestEncoding`（codec、`Connect-Content-Encoding`、`Connect-Accept-Encoding`）与 `parseTimeoutHeader`（整数、int64 范围、`maxTimeoutMillis` 上限）成为两条路径唯一实现 |
| I-2 | 帧式 `validateOpenEncoding` 改为调用共用函数；`validateOpenPayload` 的 timeout 段改为 `parseTimeoutHeader`，窗口、`Connect-Has-Message` 与 payload 压缩标志仍留在帧形态 |
| I-3 | 一元 `newServerUnaryCall` 改为调用共用函数；重复标量 header 与非法 timeout 的错误码/文案随帧式路径对齐（见 CHANGELOG「变更」） |
| I-4 | 新增 `TestEnvelopeValidationMatchesBothForms`：同一 header map 走两条入口，比较客户端看到的 `Code` 与 `Message`；11 组用例覆盖缺失/未知/重复 codec、未知/重复 content-encoding、非 token accept 元素、带符号/前导零/负数/超 int64/超上限 timeout |

状态：已修（2026-12-08）。只统一受检逻辑，不合并投递路径，一元单消息形态未回退为帧；无 API 与 wire 格式变化。测试入口并入既有 `protocol` 门禁（`C4`），不新增 gate、claim 或变异，规格计数保持 27/38/25 与 8/8/8。

提交：`fix: share request envelope validation`

### P18-J 客户端终止入口收敛（P1/已修）

| 项 | 内容 |
|---|---|
| J-1 | 新增 `terminateLocked`：在 `mu` 内把流置为 sticky 终止态、写入 `terminalErr`、快照 pending 并清空；已经终止时返回 `false`，调用方保留各自尾部策略 |
| J-2 | `Close`、`abort`（含 keepalive 超时与协议违规）、`onContextDone` 三条本地入口改用它；`handleEnd` 是 peer 路径（保留 pending 供 `Receive` 排空、置 `peerEnded`），不并入 |
| J-3 | 尾部差异保持原样：`Close` 在未 ready 时走 `stopInOpening` 宽限、否则在 peer 未 end 时发 cancel；`abort` 记协议违规计数并写协议日志；ctx 入口静默返回；开窗宽限的槽位释放与后台 goroutine 未改 |
| J-4 | 不变量断言未改：CI-3/CI-4 在 6 条客户端终止路径、24 轮四路并发终止与逐次 `Receive` 采样下继续成立；`-race -count=3` 全绿，`FuzzProtocolValidation` 30 s 通过 |

状态：已修（2026-12-08）。只收敛公共前缀，未合并投递路径，未动 `sendLocked`/`handleInbound`/`receiveOne`/构造函数与 P18-A/B-1 构造期守卫；无 API、wire 格式或错误码变化。不新增 gate、claim 或变异，计数保持 27/38/25 与 8/8/8；`client_stream.go` 的 9 条变异锚点全部未受影响。

提交：`refactor: funnel local termination through one helper`

### P18-K 第三轮评审 N9（P1，1.0）

| 项 | 内容 |
|---|---|
| K-1（N9） | `sendWindow.recordConsumed` 增加上界：`value > sent` 按 `DataLoss` 终止。此前只合并更大的值，伪造一次极大的 credit 就使 `sent-consumed` 变成大负数、发送窗口永久失效；服务端还会在每次 `+1` 时 `progress.markSeen()`，无限绕过 `WithStreamIdleTimeout`。两侧 `mergeConsumed` 改为返回错误并走各自的终止路径 |
| K-2 | 错误码用 `DataLoss` 而不是 `Internal`：§8.3 末条已规定「对端流量违约 → `DataLoss`，不为同一现象引入第二个 code」 |

状态：已修（2026-12-08）。规范收紧：`protocol.md` §8.3 新增一条 MUST、§14 第 9 条补证据；`README` 与 `C22` 的「逐次抬高仍算进展」改为「超过已发送数按 `DataLoss`；剩余盲区是确认收到但不处理」。新增变异 `credit-beyond-sent`，`min_valid_mutants` 38 → 39，计数 27/39/25 与 8/8/8。

提交：`fix: reject credits beyond the sent message count`

### P18-N `recvFlow`/`sendFlow` 方向记账（P2/已做）

| 项 | 内容 |
|---|---|
| N-1 | `flow.go` 新增 `recvFlow`（嵌入 `seqGate`+`recvWindow`，持 `pending`/`bytes`/`budget`/快照）与 `sendFlow`（嵌入 `sendWindow`，持 `seq`/`stall`/`waited`）；`admitLocked`/`popLocked`/`clearLocked`/`dropLocked`/`seedLocked`/`stampConsumedLocked`/`finalizeLocked`/`countLocked` 与 `nextSeqLocked`/`commitLocked`/`setLimitLocked`/`waitCreditLocked` 各一份实现 |
| N-2 | 两端迁移后 `clientStream` 59 → 49 字段、`serverStream` 45 → 38（客户端 12 个旧字段并成 2 个、服务端 9 个并成 2 个）；窗口与 credit 访问（`s.recv.limit`、`s.send.canSend()`、`s.recv.stampOutstandingCredit` 等约 40 处）写法不变，只有搬家的字段改名 |
| N-3 | 不变量断言逐字未改：只跟了 8 行字段路径（`invariants_test.go` 6 行、`server_boundary_test.go` 2 行）；`flow_test.go`/`credit_test.go` 断言 0 改动 |
| N-4 | 5 条变异重写并逐条手杀：`client-seq-commit-after-publish`、`server-seq-commit-after-publish`、`credit-rollback`（锚点未变）、`ping-consumed-zero`（锚进 `stampConsumedLocked`）、`state-queue-not-dequeued`（锚进 `popLocked`，改述为「任一侧出队不记账」）；`stream-ended-callback-may-close`、`opening-slot-early-release` 未受影响 |

状态：已做（2026-12-09）。属实验期提前执行：ADR-048 与类型同批入库（类型无调用点，等同于「ADR 先于任何迁移」）；默认与夜间两份 trustlab 证据推迟到下一次冻结提交统一重跑。无 API、wire 格式、错误码或日志文案变化；`terminating`/`rxEOF`/`singleRequest`/`armed` 等状态位未动。

提交：`refactor: land recvFlow/sendFlow with their bookkeeping methods`、`refactor: move the client stream onto recvFlow and sendFlow`、`refactor: move the server stream onto recvFlow and sendFlow`

### P18-P 解压后大小的证据链（P1/安全，1.0）

| 项 | 内容 |
|---|---|
| P-1 | 新增 `message_test.go` 的 `TestDecompressMessageBounds`：七个分支覆盖「压缩后超限」「恰好等于上限」「未压缩超限」「限制为 0」「压缩帧无解压器」「坏 gzip」「已解码幂等」，把 `decompressMessage` 的每条返回路径钉住 |
| P-2 | `size_test.go` 新增三条端到端用例：服务端一元拒绝压缩请求、客户端一元拒绝压缩响应、帧式路径（客户端→服务端中途）同样拒绝。三者的输入压缩后约 1 KiB、解压后 1 MiB，因此既能过 NATS `max_payload` 与流字节预算，又必须被解压后大小拦住 |
| P-3 | `trustlab` 新增 gate `decompress-bound`、claim `C26` 与两条变异：`decompress-limit-ignored`（删掉解压后的复核）、`decompress-limit-off-by-one`（`>` 改 `>=`）；默认规格 `min_valid_mutants` 39 → 41，计数 28 gate / 41 mutation / 26 claim |
| P-4 | 两条变异逐条手杀：前者让单元用例拿到 `nil` error、端到端拿到 `invalid_argument: unmarshal message`（截断的 protobuf）；后者只让「恰好等于上限」子用例失败 |

状态：已做（2026-12-09）。README 与 `design.md` 早已承诺「按解压后大小判断」，但此前所有大小用例都用未压缩载荷，压缩分支没有任何用例覆盖，承诺等于没有机器证据；`decompressMessage` 的两条复核也因此没有变异锚点。`io.LimitReader` 只削峰值内存、改变不了可观察结果（后置复核仍会拒绝），所以不为它设变异，只把这点写进 `C26` 的 note。无 API、wire 格式或错误码变化；`gofmt`/`go vet`/`golangci-lint`（0 issues）/`go test -race` 全绿。

提交：`test: pin the decoded-size limit on both ends`

### P18-Q 序号缺口与丢失信号的端到端证据（P1/安全，1.0）

| 项 | 内容 |
|---|---|
| Q-1 | 新增测试替身 `scriptedServer`：订阅方法 subject，收到 open 后按脚本向客户端 respInbox 发布 ready/msg/end；测试因此能指定哪一帧被丢、重复或乱序，而不是让 flood 决定 |
| Q-2 | `TestClientRejectsSequenceFaults` 三个子用例（丢帧留缺口、重复序号、乱序到达）：客户端以 `DataLoss` 终止、丢弃已入队消息，`Receive` 返回同一错误而不是 `io.EOF` 或部分结果 |
| Q-3 | `TestServerRejectsSequenceGap`：handler 成功消费第一条消息后，第二条 `Connect-Seq` 从 1 跳到 3；handler 的 `Receive` 得到 `DataLoss`，end 帧回传 `DataLoss`，因此失败不能归因于解码 |
| Q-4 | `trustlab` 新增 gate `sequence-gap`、claim `C27` 与变异 `seq-gap-accepted`（删掉 `seqGate.check` 的缺口比较）；手杀后客户端用例以「`terminalErr` 为 nil」失败，服务端用例以「end 成功」失败 |
| Q-5 | `TestServerExitsBeforeReady` 与 `TestCommittedButServerCrash` 此前不在任何 gate 里；新增 gate `unavailable-on-loss` + claim `C28` + 变异 `silence-is-internal`（把沉默超时的 code 从 `Unavailable` 改成 `Internal`），两条用例在 0.53s 内以「want unavailable, got internal」失败 |
| Q-6 | 计数：`min_valid_mutants` 41 → 43，30 gate / 43 mutation / 28 claim |

状态：已做（2026-12-09）。`protocol.md` §8.1 规定「`Connect-Seq` 与期望不符 ⇒ `DataLoss`」、§9 规定「客户端沉默超时 ⇒ `Receive` 返回 `Unavailable`」，但前者只有不在 gate 里的 `TestSeqGate` 单元用例，后者只有两条未被任何 claim 引用的用例；flood 制造的 `TestFlowControlDetectsDroppedFrames` 只能证明「有帧丢了」，不能证明「丢哪一帧都以 `DataLoss` 终止」。无 API、wire 格式或错误码变化。

提交：`test: pin the sequence-gap and Unavailable contracts`

### P18-R 队列组语义的证据（P2/可维护性，1.0）

| 项 | 内容 |
|---|---|
| R-1 | `WithQueueGroup` 此前 0% 覆盖：唯一的调用点在 `example_test.go` 的无输出 Example（不执行）与 soak（默认不跑）。新增 `TestWithQueueGroupNamesTheMountedGroup`，断言 `ServerInfo.QueueGroup == "lab-<service>"`，钉住选项到 `CallInfo` 的传递与服务 token 后缀 |
| R-2 | 文档承诺「不同组的实例各收到一份 request/open」没有用例：新增 `TestDistinctQueueGroupsEachReceiveTheCall`，两个不同组的实例各执行一次同一元调用，调用方仍只拿到一个响应 |
| R-3 | `mountInstance` 改为可变参数 `options ...Option`，既有用例不传选项、行为不变 |
| R-4 | 顺手把 `serverUnaryCall.SendHeaders` 的 no-op 契约钉进 `TestUnaryRoundTrip`：handler 先 `SendHeaders` 再 `Receive`/`Send`，若它开始发布独立 headers 帧，往返用例会失败 |
| R-5 | `trustlab` 新增 gate `queue-group` + claim `C29` + 变异 `queue-group-ignored`（`queueGroupFor` 返回空组名）；手杀后同组分摊用例报「handled 2000 calls, want 1000」，选项用例报 `QueueGroup = ""`；`min_valid_mutants` 43 → 44，计数 31 gate / 44 mutation / 29 claim |

状态：已做（2026-12-09）。队列组是 README 明确写出的负载均衡机制，但此前没有 claim：`TestQueueGroupBalancesUnaryCalls` 与 `TestQueueGroupPinsBidiToAcceptedInstance` 都不在任何 gate 里，公开选项 `WithQueueGroup` 本身也从未被真正执行。无 API、wire 格式或错误码变化；只新增测试与一处测试助手签名变更。同轮复测测试文件整理（`E8`）：71 个测试文件、最大 944 行，已按主题切分，再拆只是搬运行数，因此仍留 1.0 后。

提交：`test: pin the queue-group contract and the unary SendHeaders no-op`

### P18-S 冻结前的离线收口（P2/发布，1.0）

| 项 | 内容 |
|---|---|
| S-1 | 复核 `2134cf5..753e77f` 的 13 个提交：3 个修复都已有 CHANGELOG 条目，3 个 `recvFlow`/`sendFlow` 搬迁行为不变，3 个测试、4 个文档；因此 `[0.9.0]（未发布）` 不需要新增行为条目，改名与日期按 ADR-043 留到打 tag 的同一次动作 |
| S-2 | 发布清单 §2 不再暗示 `2134cf5` 之后的提交已通过 CI：新增一行「之后的提交只有本地门禁」，ci/nightly 锚点保持 `2134cf5` |
| S-3 | 发布清单新增 §3.1「冻结提交的证据 checklist」：四项本地门禁 → `check` → 默认 `run` → 夜间 `run` → 两份 `verify` → `score` → 提交证据 → push 并等 ci/nightly → 重锚 §2 |
| S-4 | ADR-049 固定锚点节奏：证据取自被 tag 的树，锚点落在 tag 之后一个文档提交。`verify` 核对 `Subject.SHA256` 与 `Subject.Commit`，所以「纯文档提交也要重跑」是机制约束而非纪律口号；冻结时必须显式打破这个循环 |
| S-5 | 三处文档描述同一机制：发布清单 §3.1、ADR-049、`docs/README.md` 的证据约定；不再各说各的 |
| S-6 | 复测 C1 的剩余覆盖缺口：`Transport.Shutdown` 当前 44.4%，未覆盖分支只在 `pending > 0`（调用处于 setup 中途）时才可达；`TestTransportCloseRacesNewCalls` 已用 `Close` 覆盖同一竞态与注册表行为，为 `Shutdown` 复刻需要可阻塞的订阅钩子，因此随 T1 评估，不作为发布门禁 |

状态：已做（2026-12-09）。只改文档，无代码、测试、API 或 wire 变化；`trustlab` 规格未变（31 gate / 44 mutation / 29 claim），两份证据仍按 ADR-048 第 5 条推迟到冻结提交。CHANGELOG 不改名：预览期不宣称已发布（ADR-043）。

状态（2026-12-10，发布后）：README 与 CHANGELOG 已不再自称预览，否则会被当成未冻结版本。S-1 里「改名与日期留到打 tag 的同一次动作」已经做掉：`CHANGELOG.md` 的 `[0.9.0]（未发布）` 现在是 `[1.0.0] - 2026-12-10`，Go API 与默认值一并在 1.x 内冻结。S-2 里「锚点保持 `2134cf5`」的记录按 §3.1 第 9 步重锚到 `f99c39f`：`ci 48441181411` 与 `nightly 48441191333` 的 `head_sha` 就是冻结提交本身，没有用「其后仅含文档变更」的宽松判据。证据规模随 `tools-checks` 与 `examples-checks` 两条门禁涨到 33 gate / 44 mutation / 31 claim。

### P18-T 门禁的空转漏洞（P0/证据链，1.0 前）

背景：`go test -run '^TestX$'` 在测试被改名或删除后仍以退出码 0 结束，只在输出里写 `[no tests to run]`。默认规格 31 个门禁里有 26 个是这种按名选测的形态，而 `Expect` 只能断言退出码与「包含某串」，于是一个被删掉的测试会让门禁变绿、主张仍被判为通过——证据链里最不该有的失败模式：什么都没跑，却报告跑了。

| 项 | 内容 |
|---|---|
| T-1 | 实测确认：`go test -count=1 -run '^TestThisNameDoesNotExist$' .` 退出码 0、输出 `ok ... [no tests to run]`；旧 `Expect` 对这种输出无感 |
| T-2 | `Expect` 新增 `output_excludes`（合并输出里不得出现的子串）。`Evaluate` 命中即失败，失败项写明被禁止的串 |
| T-3 | `check` 强制规则：命令不含 `./...`、或带 `-run`/`-fuzz` 过滤的门禁（含脚本门禁）必须在 `output_excludes` 里同时禁止 `no tests to run`、`no test files`、`no fuzz tests to fuzz`；漏写就是规格错误，不是运行时惊喜。默认 27 条、夜间 8 条带排除项，4 个不带过滤的 `./...` 门禁豁免——整模块运行本来就会为没有测试的包打印 `? pkg [no test files]`、为只有 `TestMain` 的包打印 `[no tests to run]`，强制排除会误杀正确门禁；叠上过滤后仍可能一个都不匹配，所以豁免不延伸到带过滤的 `./...`。代价是整模块门禁不能单独证明「确实跑了测试」，这一点由按名选测的门禁与变异证据承担。变异测试不需要（未被杀死即逃逸，本身就是失败） |
| T-4 | 端到端双向验证：把门禁指向不存在的测试名 → `run` 的 `verdict: fail`（日志 `ok ... [no tests to run]`）；换成真实测试名 → `verdict: pass`。证明拦截发生在运行时判定，而不只是 `check` 的静态规则 |
| T-5 | 顺手修两处自身卫生：`internal/evidence` 的 `switch` 触发 staticcheck `QF1002`（`trustlab` 自身 lint 从 1 issue 到 0 issue）；`bench` 门禁补 `output_contains: "ns/op"`，基准被过滤空时不再静默通过 |
| T-6 | 发现并修掉夜间规格漂移：`state-queue-not-dequeued` 仍锚在 `server_stream.go` 的旧内联代码（P18-N 把它搬进 `flow.go` 的 `recvFlow.popLocked` 后只改了默认规格），`check` 报 `mutation target occurs 0 times`。如果冻结当天才第一次跑夜间 `run`，就会停在这里。对齐默认规格后夜间 `check` 为 8/8/8 |
| T-7 | 台账 §4.1 的变异表同步：`credit-rollback` 只锚 `client_stream.go`，`ping-always-consumed` 已改名 `ping-consumed-zero` 并锚 `flow.go`，`state-queue-not-dequeued` 锚 `flow.go` |

状态：已做（2026-12-09）。只改 `trustlab`（`internal/spec`、`internal/gates`、`internal/evidence`、两份规格）与本仓库文档，`connectnats-go` 的 `.go` 一行未动。计数不变：默认 31 gate / 44 mutation / 29 claim，夜间 8/8/8。规格内容变了，规格锚点随之改变，两份证据仍按 ADR-048 第 5 条在冻结提交上重跑。

### P18-U 脚本门禁也会空转（P0/证据链，1.0 前）

背景：P18-T 的规则落在 trustlab 侧，但夜间规格有 5 个门禁是 `bash ../trustlab/scripts/*.sh`，脚本自己调 `go test`。trustlab 看不到脚本选了哪些用例，只能读输出——所以同一条不变量必须覆盖到脚本门禁，脚本自己也要数通过的用例。

| 项 | 内容 |
|---|---|
| U-1 | `go test -run '^$' -fuzz '^FuzzDoesNotExist$' -fuzztime=2s .` 实测：退出码 0、打印 `PASS`，只有一行 `testing: warning: no fuzz tests to fuzz`。原 `fuzz-gate.sh` 只检查 `^PASS$`，所以 fuzz 目标被改名后夜间 `fuzz` 门禁仍然绿 |
| U-2 | `check` 规则从「只覆盖带 `-run` 的命令」扩到「所有单包门禁」，脚本门禁一并覆盖；不带过滤的 `./...` 门禁豁免（理由见 T-3）。脚本包装的命令无法静态识别，统一到「单包门禁」这一条才没有漏网 |
| U-3 | `cluster-gate.sh`：原来是 `go test -run '^TestCluster' .`，既没有 `-v` 也不数通过数；改为 `-v` + 日志 + 断言恰好 5 个 `--- PASS:` 且 0 个 `--- SKIP:`——跳过的集群用例什么都不证明 |
| U-4 | `netem-inner.sh`：每轮断言恰好 3 个 `--- PASS:`、0 个 `--- SKIP:`，跨 `NETEM_REPEAT` 轮次累计 |
| U-5 | `fuzz-gate.sh`：新增两条硬失败——输出含 `no fuzz tests to fuzz`，或缺少 `fuzz: elapsed:` 进度行。`-fuzz` 匹配空集合时不再算通过 |
| U-6 | 双向验证（本机 WSL）：真实 fuzz 目标各跑 2 秒 → `fuzz-gate=ok`；换成 `FuzzNotThere` → 退出 1、`matched no fuzz target`。`cluster-gate.sh` 实跑 5 个集群用例 → `cluster-gate=ok passes=5`；把选择改成 `^TestClusterDoesNotExist` → 退出 1、`saw 0 passing ... want 5`。`netem-gate.sh` 在 100ms 延迟 + 1% 丢包的 netns 里实跑（`rtt_avg_ms=199.871`）→ `netem-gate=ok passes=3` |
| U-7 | `repeat-gate.sh` 原本就断言 `count × cpus × 用例数`，`repro-gate.sh` 比较两次构建的 sha256（空产物会让 `sha256sum` 直接失败），两者不动 |
| U-8 | 首版把规则写成「所有门禁」，随即被自己的证据打回：`go test -count=1 -run '^$' ./...` 会为 5 个没有测试文件的包打印 `? pkg [no test files]`，为只有 `TestMain` 的 `internal/natstest` 打印 `ok pkg [no tests to run]`。规则因此收紧为「单包门禁 + 带过滤的 `./...`」，并补 `TestValidateExemptsModuleWideGates` 与 `TestValidateRejectsFilteredModuleWideGate` 把豁免的两侧一起钉住；随后 `run -skip-mutation` 的 30/30 门禁与 1 个观测全部通过 |

状态：已做（2026-12-09）。只改 `trustlab`（`internal/spec`、两份规格、`scripts/cluster-gate.sh`、`scripts/netem-inner.sh`、`scripts/fuzz-gate.sh`）与本仓库文档，`connectnats-go` 的 `.go` 一行未动。计数不变：默认 31/44/29，夜间 8/8/8。脚本是 `support_files`，内容计入规格锚点，两份证据仍按 ADR-048 第 5 条在冻结提交上重跑。

### P18-V 终止矩阵的测试侧竞态（P1/证据链，1.0 前）

背景：冻结提交上的夜间 `repeat` 门禁失败一次：`termination_matrix_test.go:496: client StreamEnded code = code_0, want deadline_exceeded`（`bidi/deadline`）。调用方拿到的是 `DeadlineExceeded`，`StreamEnded` 回调却读到 0。排查中先误判为「门禁跑了另一份源码」，最后定位到测试自己的原子写顺序，两处误判一并记在这里。

| 项 | 内容 |
|---|---|
| V-1 | **行号不是证据**：`exercise` 定义在 364 行，365 行就是 `h.t.Helper()`；框架把 helper 内部的 `Fatalf` 归到**调用者**那一行，而 496 行正是 `h.exercise(cause)`。抽查过的三个历史提交里该断言都在 385 行，Windows 与 WSL 的文件哈希也一致。所以日志确实来自被锚定的树，「编译了另一份源码」的判断撤回 |
| V-2 | **`code_0` 是唯一线索**：connect v2 的 `CodeOf` 只返回 `(*Error).Code()` 或 `Unknown(2)`，注释明确「passing nil also returns CodeUnknown」，**永不返回 0**；而 `Code(0).String()` 正好打印 `code_0`。因此 0 只能是「计数器已 +1、附带值还没写入」时读到的零值 |
| V-3 | 旧顺序是 `clientEnded.Add(1)` → `clientCode.Store(code)`（服务端同理）。同一批测试里的 `termination_priority_test.go` 写的是正确顺序（先 `Store` 后 `Add`）。已改为先存 code、再把计数器当 release 标记 +1，并在回调上注明原因 |
| V-4 | 复现与反证：失败只出现在完整 `repeat` 门禁（同进程含 `TestShutdown*`）里；`bidi/deadline` 单跑 `-race -count=100 -cpu=1,2` × 5 轮（500 次）全绿，整矩阵此前 3×20 次也全绿——窄窗口 + 负载相关，符合「测试读零值」而非「库丢终止原因」。修复后 24 格 × 20 轮 `-race -cpu=1,2 -shuffle=on`（126 s）通过 |
| V-5 | 连带撤回一项计划：曾打算给 `trustlab` 加 runner 侧 sourcehash 校验来防「跑到别的源码」。该收益随 V-1 消失，本次不做；若以后要防同类问题，另立批次，不在冻结前动测量工具 |

状态：已修（2026-12-09）。只改 `termination_matrix_test.go` 的回调写入顺序与注释，库代码一行未动。

### P18-W 不可信调用方的上界口径（P1/文档，1.0 前）

背景：评估「不被 `Close` 的异常流会不会等到 `Transport.Close`」时，顺带确认了一类真实的资源占用型拒绝服务：服务端 `WithMaxConcurrentCalls`（默认 1024）是唯一硬上界，而 `WithMaxCallDuration` / `WithStreamIdleTimeout` 默认关闭。攻击者只要能在 RPC subject 上发布，开满 1024 个流式调用、每 30 s 发一个 `ping` 保活，就能让所有正常调用收到 `ResourceExhausted`；成本近乎为零，且 keepalive 只看「有没有帧」不看「有没有进展」，90 s 超时对它无效。

| 项 | 内容 |
|---|---|
| W-1 | 事实错误：`connectnats.go` 的 `maxCallDuration` 字段注释与 `WithMaxCallDuration` 首句都写「framed call」，但 `unary_server.go` 对一元同样套用（ADR-040 第 3 条，`effectiveCallTimeout` 两条路径共用）。已改为「call, framed or unary」/「a call」 |
| W-2 | 文档原有内容已经讲清机制（`README` 硬限制表、`production-deployment.md` §1/§7、`SECURITY.md`），但口径都是「需要时开」。已在 `production-deployment.md` §1 与 §7、`README.md` 补一句硬口径：**调用方不可信时两项都不是可选项**，并写明默认配置的后果是 1024 个名额占满后全体 `ResourceExhausted` |
| W-3 | 如实记录：这不是新漏洞，也不改默认值——默认关闭是因为库无法知道合法调用有多长，开小了会误杀长流。本次只把「什么时候算必须」写死，并保留两个已知盲区（`WithStreamIdleTimeout` 不覆盖一元；`WithWindow(0)` 时看不到 credit） |

状态：已修（2026-12-09）。两处注释 + 三处文档措辞，无行为变化。

### P18-X 把「必须 Close / 必须带 deadline / 必须尊重 ctx」变成机器检查（运行期断言与静态检查已进 1.0，其余 1.0 后）

背景：评估「异常流会不会等到 `Transport.Close`」时确认：库能保证**自己**不漏（注册表归零、`goleak`、`-race` 都有断言），也能把调用方的泄漏变成有界且可观测的（`WithMaxConcurrentCalls` → `ResourceExhausted`、`StreamStarted`/`StreamEnded` 差值、`Shutdown` 的 residue 计数）。但「调用方忘了 `Close`」「一元调用没带 deadline」「handler 忽略 ctx」这三件事，`go vet` 与 `golangci-lint` 都不会报：vet 只有一处相邻能力——`lostcancel` 检查 `context.WithCancel` 返回的 cancel 是否在所有路径被调用，它并不认识「流必须 Close」。`golangci-lint` 里同类检查有 `bodyclose`（`http.Response.Body`）与 `rowserrcheck`，但没有面向自定义类型的 `streamclose`。

| 项 | 内容 |
|---|---|
| X-1 | 缺的能力：`Transport.NewClientStream` 返回 `connect.ClientStream`，漏掉 `Close` 不会编译报错，只会在对端结束、调用方不再 `Receive` 之后静默占一个并发槽与一条路由；`CallUnary` 接受任意 ctx，`context.Background()` 合法且静默；server handler 的 `ctx` 形参没用上，编译器也不报 |
| X-2 | **已交付（2026-12-09）**：`tools/connectnatsvet` 的三条规则，经 `unitchecker.Main` 接入 `go vet -vettool=$(which connectnats-vet) ./...`，**只装自有规则**、不枚举标准 analyzer；标准检查仍是另一条 `go vet ./...`。规则只查非测试文件（测试 ctx 由 `-timeout` 兜底，测试漏关的流由 `StreamTracker` 抓），保守优先（流被返回/传参/存字段/闭包捕获即放过，`WithCancel` 不报，handler 只跟字面量），同行 `// connectnats:allow` 抑制。三个 fixture 包用 `analysistest` 钉住正反例；对库自身零告警，示例由 `examples-checks` 单独跑同一工具（ADR-051、ADR-052） |
| X-2b | **已交付**：独立子模块 `tools/`（自带 `go.mod`），`golang.org/x/tools` 不进主模块依赖图；`go install .../tools/cmd/connectnats-vet@vX` 安装，按子模块打 `tools/v1.0.0`。CI 新增 `tools` job：build/vet/test/lint + 用工具反过来查库；示例的 dogfood 在 `examples` job 里跑 |
| X-3 | 零 API 变化的两个信号：`Mount` 在 `WithMaxCallDuration` 与 `WithStreamIdleTimeout` 都为 0 时打一条 WARN，让默认配置不再沉默（**已落地，ADR-093**）；`Transport.Close` 对未 detach 的流记 residue（现有 residue 日志只在服务端 `Shutdown`）仍待做 |
| X-4 | 已明确不做：用 finalizer / `runtime.AddCleanup` 兜底。流的注册表持强引用，GC 永远看不到需要兜底的对象；而且 finalizer 在任意 goroutine、任意时刻执行，会破坏「终止原因先到先得」与 `StreamEnded` 恰好一次这两条已被证据锚定的不变量 |
| X-5 | 触发条件：出现第二方使用（不是作者自己写调用点），或线上出现「`StreamStarted` 远多于 `StreamEnded`」。在此之前靠 `WithUnaryDeadlineRequired`（把缺 deadline 变成 `InvalidArgument`）、两道服务端 timeout 与指标差值兜底 |
| X-6 | 运行期断言（**已随 1.0 交付**）：主包 `NewStreamTracker(Metrics)` → `(Metrics, *StreamTracker)`，`AssertNoLeaks`/`WaitNoLeaks` 断言 `StreamStarted`−`StreamEnded` 归零；同一个 tracker 同时传给 `NewTransport` 与 `Mount`，先计数再转发 `base` 的回调，`TestingT` 接口让它不 import `testing`（ADR-050）。部署验收探针仍在 1.0 后：起一条只 `ping` 不推进的流，断言服务端在 `d` 内回收，再起一条无 deadline 的一元调用，断言 `InvalidArgument`。静态查「写错」、运行查「跑漏」、探针查「配置没开」，三者不重叠 |

状态：X-2/X-2b（`tools/`）与 X-6 的运行期断言（`tracker.go`）已随 1.0 交付（2026-12-09）；X-3 的 `Mount` 启动 WARN 已落地（ADR-093），`Transport.Close` residue 与部署验收探针仍在 1.0 后。

### P18-G 1.0 后（登记，不阻塞）

`C6` 锁分离、`C8` 流控结构抽取与状态机收敛、`P4` header 分配、`P8` 缓冲池化、`E4` 测试依赖拆模块、`E8` 测试文件整理、`E9` Option API 收敛、`C7` 的 `Close` 超时与 `NewTransportContext`。

ADR-047 把 `C8` 中的终止入口收敛（#4）与信封校验单一实现（#3）提到 1.0 前（见 `optimization-plan.md` §3.1），两项均已落地（P18-I、P18-J）；`#2` 方向记账也已落地（P18-N，ADR-048，实验期提前执行）；ADR-045 的 `P1` `context.AfterFunc` 行已兑现（一元调用，机制改为 `wake` 通道，ADR-058，台账 §13.6），流式两条的 watcher 仍按 ADR-058 决策 4 保留。本节其余项仍为 1.0 后。

每项在 `decisions.md` 记一条「为什么现在不做 + 触发条件」，避免被误读为遗漏。

---

## 4. `trustlab` 规格与证据

### 4.1 新增变异（每批递增，`min_valid_mutants` 必须等于当前总数）

| 批次 | 变异 | 目标 | 对应测试 | 默认规格总数 |
|---|---|---|---|---|
| A | `stream-ended-outside-once` | `client_stream.go` | `TestStreamEndedCallbackMayClose` | 19 → 20 |
| A | `unary-sending-guard` | `unary_server.go` | `TestUnaryAbortWhileSendingSkipsPublish` | → 21 |
| A | `server-seq-commit-after-publish` | `server_stream.go` | `TestServerSendSeqNotConsumedOnHeaderEncodeFailure` | → 22 |
| A | `client-seq-commit-after-publish` | `client_stream.go` | `TestClientSendSeqNotConsumedOnPublishFailure` | → 23 |
| B | `opening-slot-early-release` | `client_stream.go` | `TestOpeningCancelReleasesSlot` | → 24 |
| B | `subject-cache-serialized` | `transport.go` | `TestSubjectCacheConcurrentBound` | → 25 |
| D | `credit-rollback` | `client_stream.go` | `TestCreditRollbackKeepsOutstanding` | → 26 |
| D | `ping-consumed-zero` | `flow.go` | `TestPingCarriesConsumedWhenWindowLimited` | → 27 |
| E | `window-upper-bound` | `wire.go` | `TestValidateOpenFailures`/`TestValidateReadyRejectsWindowAboveLimit` | → 28 |
| F2 | `ping-deferred-marks-sent` | `client_stream.go` | `TestKeepalivePingSkipsBlockedSender` | → 29 |
| F2 | `credit-progress-repeated` | `server_stream.go` | `TestStreamIdleTimeoutIgnoresRepeatedCredit` | → 30 |
| F2 | `unary-ignores-call-duration` | `unary_server.go` | `TestUnaryMaxCallDurationAppliesWithoutClientTimeout` | → 31 |
| G2 | `late-response-metadata-accepted` | `client_stream.go` | `TestClientSealsResponseMetadataAfterFirstMessage` | → 32 |
| G2 | `response-metadata-unbounded` | `client_stream.go` | `TestClientBoundsResponseMetadata` | → 33 |
| G2 | `end-trailer-key-unchecked` | `status.go` | `TestEndStreamDropsInvalidTrailerKeys` | → 34 |
| G2 | `register-failure-skip-cancel` | `server_dispatch.go` | `TestRegisterFailureCancelsTheStreamContext` | → 35 |
| G2 | `protocol-error-log-untruncated` | `log.go` | `TestProtocolErrorLogIsBounded` | → 36 |
| H | `state-queue-not-dequeued` | `flow.go` | `TestServerInvariantsWhenDrainingRequests` | → 37 |
| H | `state-peer-cancel-not-aborted` | `server_stream.go` | `TestServerInvariantsAcrossTerminationPaths` | → 38 |
| K | `credit-beyond-sent` | `flow.go` | `TestSendWindowRejectsCreditBeyondSent` | → 39 |
| P | `decompress-limit-ignored` | `message.go` | `TestDecompressMessageBounds`/`TestServerRejectsCompressedRequestOverReadLimit` | → 40 |
| P | `decompress-limit-off-by-one` | `message.go` | `TestDecompressMessageBounds` | → 41 |
| Q | `seq-gap-accepted` | `flow.go` | `TestClientRejectsSequenceFaults`/`TestServerRejectsSequenceGap` | → 42 |
| Q | `silence-is-internal` | `client_stream.go` | `TestServerExitsBeforeReady`/`TestCommittedButServerCrash` | → 43 |
| R | `queue-group-ignored` | `subject.go` | `TestWithQueueGroupNamesTheMountedGroup`/`TestQueueGroupBalancesUnaryCalls` | → 44 |

- token 随机性无法用文本变异表达，改用 **gate + claim**：`TestTokenShape`/`TestTokenNoCollision`/`TestTokensNotPredictableFromSamples`/`TestMicroIDIsNotARoutingToken` 进默认规格，gate `token-random` 锚定 `token.go`，claim 记入 `C18`。
- `Mount` 的竞态是顺序性质（`opts` 在首个可投递订阅前定稿、pool 先于方法订阅、`subs`/`poolSub` 在 `mu` 下），单条文本变异无法表达；改用 gate `mount-race`（`TestMountConcurrentOpenRace` 在 `-race` 下运行）+ claim `C17` 锚定，理由与 token 随机性相同。
- 新增 claim：`C16` 回调一次性、`C17` Mount 安全、`C18` token 不可预测、`C19` credit 不丢失、`C20` 输入有界、`C21` 调用与空闲有界、`C22` 存活判定与一元预算、`C23` 响应元数据一次交付、`C24` 结束载荷与日志边界、`C25` 两端状态不变量。
- F2 的三条改动由 gate `liveness-budget` + claim `C22` 锚定，并各加一条文本变异；`min_valid_mutants` 随之 28 → 31。
- G2 的五条改动由 gate `metadata-bound`/`call-hygiene` + claim `C23`/`C24` 锚定，并各加一条文本变异；`min_valid_mutants` 31 → 36。`register-failure-skip-cancel` 依赖新抽出的 `Service.adopt`，因此 `adopt` 同时是测试入口。
- H 批次新增 gate `state-invariants` + claim `C25`，两条文本变异锚定 `receiveOne` 的出队记账与 `peerCanceled` 的 `aborted`；`min_valid_mutants` 36 → 38。
- I 批次把 `TestEnvelopeValidationMatchesBothForms` 并入既有 `protocol` gate（claim `C4` 增加一句「两种形态对同一信封 header 给出同一错误码与文案」），不新增 gate、claim 或变异；计数保持 27/38/25 与 8/8/8，`window-upper-bound` 等既有锚点不需要重写。
- B-2 的两个新选项由 gate `lifetime-bounds` + claim `C21` 锚定，不加变异；因此下表 D→26/27、E→28 的编号不变。
- K 批次把 credit 上界并入 gate `credit-no-loss` 与 claim `C19`（不新增 claim），新增一条变异 `credit-beyond-sent`，`min_valid_mutants` 38 → 39；`C22` 只更正「逐次抬高仍算进展」的残留描述。
- P 批次新增 gate `decompress-bound` + claim `C26`，两条变异锚定 `decompressMessage` 的解压后复核与边界比较；`min_valid_mutants` 39 → 41，计数 28 gate / 41 mutation / 26 claim。
- Q 批次新增 gate `sequence-gap` + claim `C27`，一条变异锚定 `seqGate.check` 的缺口比较；另新增 gate `unavailable-on-loss` + claim `C28`，一条变异锚定客户端沉默超时的错误码；`min_valid_mutants` 41 → 43，计数 30 gate / 43 mutation / 28 claim。
- R 批次新增 gate `queue-group` + claim `C29`，一条变异锚定 `queueGroupFor` 的组名拼接；`min_valid_mutants` 43 → 44，计数 31 gate / 44 mutation / 29 claim。
- 夜间规格保持 8 个变异（H 起，此前 6）；若要加 `mount-pool-first`，需先确认夜间预算。

### 4.2 证据

- 每个提交后：`trustlab run` 默认 + 夜间 → `trustlab verify` 两份。
- 证据目录锚定提交哈希，`sourcehash` 只哈希 `git ls-files`，要求干净树。
- 若某批只有文档/注释改动，仍重跑两份（源码锚点会变）。
- 证据提交按路径 stage，禁止 `git add -A`。

---

## 5. 每批执行节奏

1. 先写复现用例，确认在旧实现上失败（除纯文档批）。
2. 改实现，`gofmt -l .` 为空。
3. WSL 门禁：`go vet ./...`、`golangci-lint run ./...`（0 issue）、`go test -race ./...`。
4. 默认 + 夜间 `trustlab run`，`verify` 两份。
5. 签名提交；`trustlab` 规格与新证据单独提交。
6. 回填台账「状态」列 + `development-plan.md` 的 `V2-P18-*` 行。

---

## 6. 风险与边界

| 风险 | 处置 |
|---|---|
| `C6` 不修，背压时单流尾延迟仍可能拉长 | F 批文档写明限制；P16-H 跨机器测量仍是未验证边界 |
| `TryLock` 跳过 ping 可能让空闲流误判 | 第二轮评审 N1 判定为真：F2 改为不推进发送时钟并短退避重试，`TestKeepaliveDeferredPingReschedulesSoon` 钉住 |
| Mount 重排改变 flush 时序 | 保持「全部订阅完成后再一次 Flush」；`ready` 前必须有 pool 路由的断言 |
| token 改源破坏测试里的格式假设 | 先 grep `nuid`/长度断言，再改 |
| credit 回滚造成重复值 | 接收端 `markCredited` 取最大值，幂等 |
| `S2` 新选项在预览期引入 | 默认关闭，`WithMaxCallDuration(0)`/`WithStreamIdleTimeout(0)` 表示不启用 |
| 证据成本（6 批 × 2 次 ≈ 2.5 小时机器时间） | 接受；每批提交后必须重跑，不用「下批一起跑」替代 |

---

## 7. 已裁决（2026-12-06）

| # | 事项 | 裁决 |
|---|---|---|
| D1 | `WithMaxCallDuration` / `WithStreamIdleTimeout` 是否进 1.0 | 进 1.0，默认关闭，不改现有行为 |
| D2 | `Dropped()` 降频 | 先 profile 证明，未证明前不改 |
| D3 | 缓冲池化 | 只做 `encodeMessage` 预估容量与解压初值；压缩先实测 |
| D4 | 三份评审文档落点 | 留在 `docs/`，加状态头与稳定 ID，不改写历史 |
| D5 | `P18-B` 拆两次提交 | 同意，拆 `B-1`（竞态与名额）与 `B-2`（配额与保活） |
| D6 | `C6` 是否 1.0 前做 | 不做；文档写死后果，基准留 1.0 后 |

---

## 8. 完成判据

- P0 六项、1.0 范围内 P1 全部关闭；`P18-G` 每项有登记与触发条件。
- 默认规格变异 39/39 杀死、逃逸率 0；夜间 8/8；两份 `verify` pass。
- `HEAD` 有对应证据目录；工作树干净；所有新提交签名。
- `decisions.md`、`protocol.md`、`README`、发布清单、三份评审状态头互不矛盾。
- 台账每行状态为 `已修`/`部分修（剩余项已标 1.0 前或 1.0 后）`/`已裁决不修`/`1.0 前`/`1.0 后`，无 `待办` 遗留（1.0 范围外除外）。

---

## 9. 第三、四轮体检（2026-12-08）

范围：全部生产代码（31 个文件 / 9 678 行）与测试（70 个文件 / 22 791 行）通读，重点是规范、安全、逻辑错误三者交叉的位置；第四轮增量复核批次 M 并补查响应元数据编码与日志封顶。结论：无 `Critical`/`High`；第三轮一项中级可观测性缺陷（F1）与四项低危/可选（F2–F5），第四轮三项低危（F6–F8），均同批修复。

| ID | 级别 | 位置 | 问题 | 处置 |
|---|---|---|---|---|
| F1 | 中（可观测性） | `unary_server.go` `finish`/`writeStatus` | `writeStatus` 失败时 `finish` 直接返回、不设 `publishedErr`，`outcome()` 返回 nil，`StreamEnded` 把未送达的终态报成干净完成；`abortWith`/`finishSend` 却在发布前就设 `publishedErr`，三处策略不一致 | 已修：新增 `publishStatus`（失败计数 + `logControlPublishFailure`），`finish` 先记终态再发布；`writeTrailers` 失败改为记 WARN 后照发状态 |
| F2 | 低（注释） | `server_stream.go` `abortWith` 注释 | 注释写「Send 报 io.EOF」，实际报中止原因 | 已修：注释改为「只有正常 end 帧才是 io.EOF」 |
| F3 | 低（防御） | `unary_client.go` `deliver` | 第二条响应被静默丢弃，无任何计数 | 已修（保守）：只计 `duplicateResponses`，不改变对端可见行为、不终止 |
| F4 | 低（注释） | `unary_client.go` `Receive` | 校验失败的分支为什么不发 cancel 没有说明 | 已修：补注释（对端已产出唯一响应，`publishCancel` 也会跳过） |
| F5 | 低（日志） | `log.go` `logPanic`/`logControlPublishFailure` | 身份字段与 error 未截断，是日志放大面 | 已修：三个身份字段过 `logProtocolFieldMaxBytes`，error 过 `errorFieldMaxBytes` |
| F6 | 低（一致性） | `unary_server.go` `writeTrailers` | 只校验 trailer 的键；同一个 handler 写的 CRLF 值在 header 上报错、在 trailer 上被 nats.go 静默改写，与帧路径的严格校验也不一致 | 已修：键与值都校验，无法表示的条目逐条丢弃并记 `msgDroppedMetadata` |
| F7 | 低（错误归属） | `unary_server.go` `Send` → `finishSend` | 非法 trailer 名让成功响应在发布前失败，客户端收到 `InvalidArgument`（实为服务端 bug） | 已修（与 F6 同批）：`writeTrailers` 不再返回错误，响应照发 |
| F8 | 低（日志） | `log.go`、`server_dispatch.go`、`unary_server.go` | F5 只封了身份字段；`panic` 值（可含 4 MiB 回显）、`stack`、`logCallbackPanic`、`logMicroError`、两处非法 reply inbox 的 `subject` 仍无界 | 已修：panic 值 1 KiB、栈 16 KiB，其余字段过 `truncateLogValue` |

撤回项：初判「`streamStarted` 缺 panic 守卫」不成立——`metrics.go` 的 `recoverCallback` 已覆盖所有回调。

验证：`TestUnaryStatusPublishFailureIsLoggedAndCounted`、`TestUnaryTrailerNameFailureKeepsStatus`、`TestUnarySecondResponseIsCounted`；`trustlab` 规格锚点因 `log.go` 出现两处相同片段而改为带 `msgProtocolError` 前缀的唯一锚点（变异数不变，仍 39）。

第四轮补充：`TestUnaryResponseMetadataIsDropped`、`TestPanicLogIsBounded`；`TestUnaryTrailerNameFailureKeepsStatus` 改为断言 `msgDroppedMetadata`。未修观察（记录在 `decisions.md`）：`cancelFromPeer` 不检查 `finishing`；运行时拒绝的 WARN 里 `stream` 可为空。

---

## 10. 1.0.1 补丁：发布预算与 codec 名缓存（2026-12-10）

1.0.0 发布后复核遗留项，确认两条并修在 1.0.1（ADR-053）。线协议、Go API 与默认值都不变。

| 项 | 内容 |
|---|---|
| N10（P2，性能） | `codecNames()` 每次调用都新建切片并逐个调用 `codec.Name()`；一元请求（`newServerUnaryCall`）与每个 open 帧（`openPolicy()`）都走它。修法：`options` 增加 `codecList`，`newOptions` 调用 `buildCodecNames()` 生成一次，`codecNames()` 返回共享只读切片；`compressionList` 早已如此，本次补齐 codec 侧 |
| P-1（P1，可达性） | `encodeEndStream` 只用 `MaxPayload()` 比较 payload 长度，不含 NATS 的帧头开销（nats.go 预检 `len(data)+len(hdr)`）。trailer 落在 `max_payload` 与 `max_payload-header` 之间时编码器认为放得下，`PublishMsg` 却报 `ErrMaxPayload`，而 `publishEndLocked` 只发一次，对端收不到终态只能等 deadline |
| P-2（P1，可达性） | 一元状态（`writeStatus`）与一元成功响应（`Send`）同样只发布一次；`ErrMaxPayload` 时调用方收不到 code 或正文 |
| N11（P3，性能） | `decodeMetadata` 对每条消息遍历一遍 header，用前缀判断 `Connect-Res-*`/`Connect-Trailer-*` 等。评审记为未处理；复核后**不修**：这一遍同时完成元数据拷贝与方向校验（错方向是协议错误），去掉它等于去掉检查；剩余成本只是对非元数据 header 的 `HasPrefix`，且每条消息只扫一次，没有 profile 证据前不值得引入索引 |

状态：N10 与 P-1/P-2 已修（2026-12-10）。`publishEndLocked`、`writeStatus` 与 `Send` 在首次发布报 `ErrMaxPayload` 时各降级重试一次：`end` 与状态用 `minimalEndPayload(err)` 保留原 `error.code`（状态还保留 message），成功响应去掉 metadata/trailer 但保留正文。只重试一次，非 `ErrMaxPayload` 不重试，code-only 仍放不下时行为与之前一致（WARN + 计数）。

验证：`TestCodecNamesAreCached`、`TestEndPublishRetriesWithoutTrailerOnMaxPayload`、`TestUnaryStatusRetriesWithoutMetadataOnMaxPayload`、`TestUnarySendRetriesWithoutTrailersOnMaxPayload`（均用 `natstest.RunServerWithOptions` 缩小 `server.Options.MaxPayload`）。`trustlab` 新增 gate `publish-budget`、claim `C32` 与 4 条变异（`codec-names-per-call`、`end-max-payload-no-retry`、`unary-status-no-retry`、`unary-send-no-retry`），四条全杀；默认规格 34 gate / 48 mutation / 32 claim。

文档同步：`protocol.md` §7.2 规则 5 与 §12.4、`design.md` §6.2/§9、README「已知限制」与 CHANGELOG `[1.0.1]` 统一写成「预算按 `len(data)+len(headers)` 计；首次发布超限时用最小载荷重试一次」。

剩余盲区：重试只覆盖 `ErrMaxPayload`；降级后客户端无法区分「服务端没写 trailer」与「被降级丢弃」；`max_payload` 小于约 30 字节时无可用信号；`rejectUnary`（请求还没成为调用时的协议拒绝）仍只发布一次，失败只记 WARN；证据仍只来自单机 loopback 与进程内 broker。

复杂度口径：库内非测试函数 ≥15 的有 7 个（`options.validate` 28、`keepaliveLoop.step` 25、`unaryCall.Receive` 24、`dispatchUnary` 22、`Mount` 20、`handleReady` 18、`dispatch` 16）；把 `example/` 的 `client.run`（20）与 `otel.run`（16）也算进来才是 9 个。引用这个数字时需注明范围。

## 11. 1.0.0 后复核：逐条三态（2026-12-10）

1.0.0 发布后的外部复核共 9 条。本节按 ADR-053 复盘收紧后的准入条件逐条落表：每一项只能是「已修 / 不修+理由 / 1.x 候选」三态之一，不接受「评审提过但台账没有」。此后每轮评审先在本节落表，再谈代码。

| 评审项 | 三态 | 依据 |
|---|---|---|
| N10 `codecNames()` 每请求分配 | 已修（1.0.1） | §10；ADR-053；变异 `codec-names-per-call` |
| P-1 `end` 帧超限后终态丢失 | 已修（1.0.1） | §10；ADR-053；gate `publish-budget`、claim `C32`、变异 `end-max-payload-no-retry` |
| P-2 一元状态与成功响应超限后丢失 | 已修（1.0.1） | §10；ADR-053；变异 `unary-status-no-retry`、`unary-send-no-retry` |
| N11 `decodeMetadata` 每条消息扫一遍 header | 不修 | §10：这一遍同时完成元数据拷贝与方向校验，去掉它等于去掉检查；无 profile 证据前不引入索引 |
| 计数器（`publishFailures`/`duplicateResponses`/`lateFrames`）应暴露到 `Metrics` | 1.x 候选（部分） | `StreamMetrics.PublishFailures` 登记在 `optimization-plan.md` §3.3，附硬触发；`duplicateResponses` 是防御性计数、`lateFrames` 属池级，明确不暴露 |
| `Close` 无限等待，应提供带超时的关闭 | 不修（已存在） | `Transport.Shutdown(ctx)` 就是带预算的版本；`production-deployment.md` 写明 `Transport.Close()` 无超时等待、有预算时用 `Transport.Shutdown(ctx)`，README 示例用 `Close()` 并注明会等在飞调用释放。不新增 API（ADR-042） |
| `WithShutdownGrace`（排空） | 1.x 候选，ADR-042 不反转 | 先写 ADR supersede ADR-042 定义流与一元的排空边界，再谈选项（`optimization-plan.md` §3.3） |
| 圈复杂度 ≥15 的函数有 9 个 | 不修（口径澄清） | 库内非测试函数 7 个，9 是含 `example/` 的口径；L1 长函数拆分按 `optimization-plan.md` §3.2 步 5 的触发，本来就要改时顺带 |
| `rejectUnary` 仍只发布一次 | 已修（1.0.2） | 见 §12：请求还没成为调用时的协议拒绝、预算/并发/关停拒绝与未知方法现在同样按 `ErrMaxPayload` 降级重试一次；ADR-054 |

本节只是台账：它落库时若只改文档，按 ADR-049 第 3 条无需重跑证据。§12 的修复改动了源码，因此重跑了默认与夜间两份证据。

补记（2026-12-15，只追加，ADR-085）：N11 与计数器两行由 1.0.3 后修复更新。N11 不再「不修」——响应元数据存在性与字节数并入 parseFrame 的 header 规范化同一次遍历，mergeResponseMetadataLocked 不再对每条数据消息二次扫描，封口/预算/方向校验/晚到拒绝语义不变；计数器一行中的 publishFailures 现以 StreamMetrics.PublishFailures 仅在服务端 StreamEnded 暴露（客户端与 StreamStarted 为零），duplicateResponses 与 lateFrames 仍明确不暴露。原表与上述判断保留为当时裁决，不改写。

## 12. 1.0.2 补丁：被拒绝的一元请求降级重试（2026-12-10）

1.0.1 的剩余盲区 `rejectUnary` 在 1.0.2 关闭（ADR-054）。线协议、Go API 与默认值都不变。

| 项 | 内容 |
|---|---|
| 路径 | `rejectUnary`：协议校验、缺 procedure、预算/并发/关停、未知方法 |
| 缺陷 | 只发布一次；拒绝文案嵌入 procedure 与 subject，长 procedure 让 `len(payload)+len(headers)` 超限时，调用方收不到 code，只能等自己的 deadline |
| 修法 | 拆出 `publishRejection(reply, err, withMessage)`；首次报 `ErrMaxPayload` 时用 code-only header 与 `minimalEndPayload(err)` 重试一次；仍放不下时 WARN + 计数 |
| 验证 | `TestUnaryRejectRetriesOnMaxPayload`：300 字符 service 名让「procedure 与 subject 不匹配」的拒绝文案超限，断言 `InvalidArgument` 到达且 message 为空；`trustlab` 新增 gate `reject-publish-budget`、claim `C33`、变异 `unary-reject-no-retry` |
| 文档 | `protocol.md` §7.2 规则 5 与 §12.4、`design.md` §9、CHANGELOG `[1.0.2]`、ADR-054 |
| 剩余 | 只覆盖 `ErrMaxPayload`；降级后调用方无法区分「服务端没写 message」与「被降级丢弃」；`max_payload` 小于 code-only 时无信号 |

## 13. 质量棘轮（2026-12-11）

来源：v1.0.0 第三方综合评测。四项都只影响工程门禁与证据，不改线协议、Go API 与默认值；按 ADR-049 第 3 条，它们落在 1.0.2 的 tag 之后，不重跑 1.0.2 的冻结证据。也因此不发 1.0.3：模块使用者看不到任何变化，`CHANGELOG` 不为内部门禁开版本；改动随下一次有实质内容的发布一起进入 tag。

### 13.1 复杂度棘轮（`gocyclo` / `funlen`）

| 项 | 内容 |
|---|---|
| 现状 | `.golangci.yml` 启用了 `gocyclo` 却没配 `min-complexity`，实际用默认 30；`funlen` 只出现在 `exclusions` 里，从未进 `enable`。两条对生产代码都是空转：外部按近似口径数到 9 个函数 ≥15，实测 7 个（见下行），而 `golangci-lint` 一直是 0 issue |
| 改动 | `gocyclo.min-complexity: 15`；启用 `funlen`（100 行 / 60 语句），测试文件沿用既有排除规则 |
| 命中 | `gocyclo` 7 个：`options.validate` 28、`keepaliveLoop.step` 25、`unaryCall.Receive` 24、`dispatchUnary` 22、`Mount` 20、`handleReady` 18、`Service.dispatch` 16；`funlen` 2 个：`Mount` 71 语句、`dispatchUnary` 112 行。`options.validate` 已在 §13.4 拆开，现存 6 个 |
| 处置 | 每个函数在声明上带 `//nolint:<linter> // 理由`，理由写「为什么拆开更差」；不新增无理由的 `//nolint`。拆分仍按 `optimization-plan.md` §3.2 #6，只在改到该函数时顺带做 |
| 范围 | 只管库本身。CI 的 `examples`/`tools` job 用同一份配置跑子模块，所以配置按路径排除这两个目录的 `gocyclo`/`funlen`：示例是线性脚本、分析器是单遍 AST 遍历，为分数拆开只会更难读。其它 linter 在两个子模块照旧生效（`gosec` 对示例的 `G706` 之前就是这样单独处理的） |
| 判据 | 新增函数超限直接失败；删一条 `//nolint` 必须是真拆小了，不是调阈值 |

### 13.2 分配预算（`TestBenchmarkBudgets`）

| 项 | 内容 |
|---|---|
| 现状 | `trustlab` 的 `bench` 门禁是 `observe: true`，只要求退出码 0 且输出含 `ns/op`；nightly 的 Cluster 基准只跑不比。**在此之前没有任何一项会因为性能变差而失败** |
| 改动 | 新增 `bench_budget_test.go`：用 `testing.Benchmark` 跑三条热路径，断言 `allocs/op` 与 `B/op` 不超过记录值；`ns/op` 只写日志 |
| 记录值 | `BenchmarkParseFrame` 1 / 48 B；`BenchmarkUnary` 78 / ≤5900 B；`BenchmarkBidiPingPong` 46 / ≤2790 B（本机 linux/amd64，两个平台同值） |
| 为什么只判分配 | 分配数跨机器确定，+1 就是失败；时间的噪声大于要抓的漂移，松到不 flake 的上限抓不到值得修的回归 |
| 跳过 | `-race` 下跳过（竞态运行时把自己的分配算进同一计数器），因此 CI 的 `test` job 在 `-race` 全量之前单独跑一次 |
| 剩余 | `trustlab` 的 `bench` 仍是观测项，尚未并成 fail-fast 门禁；时间维度的回归仍靠人工看 nightly 数字 |

### 13.3 锁持有窗口（C6 定量，不在本批修）

| 项 | 内容 |
|---|---|
| 现状 | `R-P1-04`（外部 C6）在 1.0 里登记为「1.0 后」，裁决见 ADR-055。此前只有静态判断：帧式两侧的 `Send` 都在 `mu` 内调用 `publishLocked` → `conn.PublishMsg`。nats.go 平时只把消息追加进 32 KiB 写缓冲，锁通常只持有几微秒；缓冲满或 socket 写不动时，写系统调用发生在调用方 goroutine，也就是这条持锁的 goroutine。一元路径不同：`serverUnaryCall.Send` 在发布前解锁（ADR-041 的 `sending` 守卫要求），所以本条只针对帧式流 |
| 探针 | `lock_scope_test.go` 两条：`TestPublishHoldsStreamLockAcrossSocketWrite` 用 `net.Pipe` 假 broker 完成握手后不再读，32 KiB 响应配 `nats.FlusherTimeout(400ms)`，发布线程持锁、另一线程测 `s.mu` 的等待；`TestStalledPublishStopsTheReader` 在同一窗口里把一帧 ping 交给 `handleInbound`，验证 reader 连第一道 `late()` 都过不去。机制 A/B 另见 ADR-056（`go test -tags c6proto -run TestWriterPrototypeUnblocksReader -v .`，默认不编译） |
| 数据 | 发布在锁内阻塞 400 ms（即写超时本身），并发 `Lock` 等了约 350 ms；同一窗口里一帧 ping 在 reader 里也等了约 350 ms。默认 `FlusherTimeout` 是 1 分钟，最坏窗口同量级 |
| 结论 | 不改变 1.0.2 的行为，也不进 1.0.3：只在「对端不读且写缓冲已满」时出现，且有写超时兜底。但「一个慢消费端拖住同一条流的 `Receive`、`Close`、指标快照，并让 reader 停住」现在有数字，不再只是推断 |
| 触发 | 按 ADR-055（supersede ADR-045 的 C6 行）：真实部署里出现「同进程一个慢消费者让同条流其它操作停顿」的 pprof/trace 证据，**且**原型证明修复能改善它。单机合成停顿不算满足；现场取证步骤见 `production-deployment.md` §12.1 |
| 保护 | 该用例断言的是「当前会持锁」。修复后它必须被反转（探针等待接近 0），不能删掉 |

### 13.4 让 lint 配置真正生效，并清掉 `dupl` 遗留（2026-12-11）

来源：同一份评测报告的第二轮。§13.1 只立了阈值，这一批补「配置写了但没生效」和「已有重复没清」两类。

| 项 | 内容 |
|---|---|
| `godox` | 一直只在 `settings` 里、从未进 `enable`，与当初的 `funlen` 同一类空转。本轮启用，关键字保持 `FIXME`（`TODO` 是计划，`FIXME` 是已知有问题）；全树 0 命中 |
| `nolintlint` | 从未启用，「`//nolint` 必须写理由」此前只是文档约定。本轮开 `require-explanation` 与 `require-specific`：6 条现存 `//nolint` 全部点名 linter 并写了理由，启用即通过；以后没写理由、没点名或已经用不上的直接失败 |
| `dupl` | 阈值从默认 150 降到 100。唯一超线处是 `clientStream.metricsEndInfo` / `serverStream.metricsEndInfo` 的 16 行纯组装，正是 ADR-039「后果」里点名可收敛的那一处。抽 `metrics.go` 的 `endSnapshot` + `apply`，两端各留 5 行（锁内取数、锁外组装）；不压到 80/60，理由见 ADR-039 |
| `options.validate` | 全树最高复杂度 28。拆成 `validateSubjects` / `validateEncoding` / `validateBuffers` / `validateTimeouts`，分组顺序与原实现一致、错误文案逐字保留，`validate` 只剩四次调用（复杂度 4），删掉该函数的 `//nolint:gocyclo`。§13.1 里「分组会掩盖组合冲突」的 nolint 理由因此被推翻，但 §13.1 的记录不改 |
| 现状 | `gocyclo` 6 个（`keepaliveLoop.step` 25、`unaryCall.Receive` 24、`dispatchUnary` 22、`Mount` 20、`handleReady` 18、`Service.dispatch` 16）；`funlen` 2 个（`Mount`、`dispatchUnary`）；`dupl` 0 |
| 判据 | 四道门禁全绿；`TestBenchmarkBudgets` 通过（分配未变）；`options` 既有用例覆盖全部错误文案与检查顺序 |
| 范围外 | 文档防漂移检查在 §13.5 落地（只做仓库内可判定的部分）；6 条 `//nolint` 仍是 §3.2 #6 的推迟拆分 |

### 13.5 文档防漂移（`TestDocumentationConsistency`，2026-12-11）

| 项 | 内容 |
|---|---|
| 现状 | 这一轮手工修过三类不一致：ADR 范围写错、文档里的计数与规格不符、`dupl`/`nolint` 的数字前后对不上。其中 ADR 编号与引用、相对链接、`CHANGELOG` 顺序是仓库自己能判定的，不需要外部规格 |
| 改动 | 新增 `docs_consistency_test.go`，四个子用例：ADR 标题编号唯一、连续、递增；全仓库 `.go`/`.md`（跳过点目录）里的 `ADR-NNN` 引用都有对应标题；README 与 `docs/*.md` 的相对链接目标存在（跳过外链、页内锚点、代码块）；`CHANGELOG` 版本唯一、严格递减、日期不倒挂。CI 的 `test` job 在两条长步骤之前单独跑一次 |
| 反向验证 | 逐条注入漂移后跑对应用例：把 `ADR-057` 改成 `ADR-056`、在 README 加一条不存在的 ADR 引用、加一个不存在的链接、把顶部版本改成重复的 `1.0.1`、把 `1.0.2` 改成 `1.0.0`——五条全部按预期失败，恢复后全过 |
| 为什么不做计数比对 | gate/mutation/claim 的规格在 `trustlab` 仓库，`connectnats-go` 的 CI 看不到它；要查就得联网或复制一份规格，前者是 flake，后者是第二个真相源。这项留在 `trustlab` 侧，这里只做「仓库能自己回答」的部分 |
| 不做 | 不解析中文散文；不校验 `§x.y` 小节号（章节会移动，误报成本高于收益）；不比对 tag（CI 默认浅克隆，取 tag 要额外 fetch） |

### 13.6 一元调用的等待不再常驻 goroutine（2026-12-11）

来源：ADR-045 的 `context.AfterFunc` 行（外部 P1 / `R-P2-03`）。§13.1–§13.5 是质量门禁，这条是门禁落定后第一个动生产路径的维护项。

| 项 | 内容 |
|---|---|
| 触发 | ADR-045 要求「基准证明每调用一个 goroutine 的成本可测」。`TestUnaryInFlightGoroutines` 先在旧实现上量出数字：32 个在途一元调用（caller + handler 已占 64）多出 96 个 goroutine，即每次调用 3 个 |
| 改动 | `unaryCall` 的 `sync.Cond` 换成 `wake chan struct{}` + `wakeOnce`；`Receive` 在 `select { <-wake; <-ctx.Done() }` 上等，醒来后自己检查 `ctx.Err()`；删除 `watchContext`。响应校验抽成 `decodeResponse`，`funlen` 不新增 `//nolint` |
| 为什么不是 `AfterFunc` | 实测 `AfterFunc` 版本把 `BenchmarkUnary` 从 78 抬到 82 `allocs/op`、5900 → 6106 B；回调在 ctx 取消时新起 goroutine，而 `cleanup` 正是先 `cancel()`，正常完成的调用也会触发一次，必须再加 `stop()` 记账（ADR-058「已否决」） |
| 数据 | goroutine：96 → 64（连续 5 次同值，上限 72）；分配：78 → 77 `allocs/op`、5900 → 5735 B，`bench_budget_test.go` 随之收窄到 77 / 5800 B（§13.2 的记录值不再代表当前树）；`gocyclo` 仍是 6 条（`unaryCall.Receive` 24 出榜、`decodeResponse` 16 进榜），`funlen` 仍是 2 条 |
| 判据 | 四道门禁全绿 + `TestBenchmarkBudgets` + 新增 `TestUnaryInFlightGoroutines`；`TestUnarySecondResponseIsCounted` 的裸 `unaryCall` 只装 `wake` |
| 范围外 | 流式两条 `watchContext` 保留：ctx 结束可能发生在两次 `Send`/`Receive` 之间，只有常驻 watcher 能推进终止；一元在 ctx 结束且调用方不 `Receive`/`Close` 时不再自愈，见 ADR-058「做不到的部分」 |
| 不记录 | 不给 `ns/op` 断言：loopback 基准的注释已说明单次采样证明不了时间差，收益落在 goroutine 数与分配数上 |

### 13.7 三条 1.0 后候选项的 profile 裁决（2026-12-11）

ADR-045 里有三项的触发条件本身就是「profile 证明」。这一节把测量补上，三项都关闭（ADR-059、ADR-060），没有代码改动。

| 项 | 内容 |
|---|---|
| 口径 | `BenchmarkUnaryParallel`（i7-13700F，WSL2，进程内 nats-server，loopback）：3 s、320,137 次调用、11,002 ns/op，同时压服务端请求池与客户端响应池 |
| `R-P2-04` `Dropped()` | mutex profile 合计 197.48 s delay：`(*Subscription).Dropped` 0.12 ms（0.00006%）、`runPool` 整个循环 2.94 ms（0.0015%，其中 1.43 ms 是 `signalLocked` 的 `closechan`）；延迟大头是进程内 nats-server 自己的锁（95.37% 在 inline `sync.(*Mutex).Unlock`）。CPU profile：`Dropped` 0 个样本。结论：不降频、不重写 `runPool`，`optimization-plan.md` §3.2 的 `#5 poolSub` 一并关闭 |
| `C8#6` `metricsInfo` | CPU 累计 0.02 s / 19.57 s（0.1%），其中 `Service.SubscriptionCount` 0.02 s；距热点差两个数量级。`closed` 原子化已在 1.0 交付，这一半保持每次调用构造 |
| `R-P2-08` 缓冲池化 | 另取一份 alloc_space（20,000 次调用，`-memprofilerate=1`，合计 115.65 MB）：`encodeMessage` cum 4.29 MB（3.71%，第 9），`bytes.Buffer.grow` 2.13%；identity 解压 0 分配（返回入参切片）。前面是每次调用的构造（两端各约 15%）与 nats.go 的 `readMIMEHeader`（14.78%）。结论：不池化，触发条件改成「压缩占主导且缓冲区进前 5」，重开时用每流 scratch 而非全局池（ADR-060） |
| 复现 | `go test -run '^$' -bench '^BenchmarkUnaryParallel$' -benchtime 3s -mutexprofile m.out -cpuprofile c.out .`；`go tool pprof -top -focus=Dropped m.out`、`-focus=metricsInfo c.out`。分配：`-benchtime 20000x -memprofile m.out -memprofilerate=1`，`go tool pprof -sample_index=alloc_space -top m.out` |
| 为什么不是降频 | 每 N 条或定时器检查会把丢包检测从「每条消息前」变成「最多晚 N 条」，代价没有测量支持；真要改就按 `#5` 单点重写。理由见 ADR-059「已否决」 |
| 边界 | 单机 loopback，交叉验证需要部署侧 profile；mutex profile 只记等锁时间，所以同时看了 CPU profile。慢消费者压满池队列属于 C6，有独立探针 |

### 13.8 每次调用的构造只留必要对象（2026-12-11）

来源：ADR-060「做不到的部分」点名的那条（`R-P2-23`）。这是 profile 归因的直接产物，改动只碰构造路径，不碰线协议与终止语义。

| 项 | 内容 |
|---|---|
| 触发 | `BenchmarkUnaryParallel` 的 alloc_space 里 `newUnaryCall` 15.95%、`newServerUnaryCall` 15.44% cum，仅次于 nats.go 的 `readMIMEHeader` |
| 改动 | `unaryCall`/`clientStream` 的两个 `sync.Once` + 闭包对改为结构体字段 + 方法（每次构造省 4 次分配，结构体仍是 336 B / 688 B，size class 不变）；一元删掉派生 ctx 与 `cancel`，`cleanup` 在锁内关 `wake` 作为唯一唤醒信号；流式保留派生 ctx，服务端构造不动（ADR-061） |
| 数据 | `BenchmarkUnary` 77 → 70 `allocs/op`、5735–5750 → 5449–5494 B/op，预算收窄到 70 / 5500；新增 `BenchmarkBidiOpen`（冷 bidi：open + 一次往返 + close）169–170 → 164 `allocs/op`、约 14.8 → 14.2 kB/op；`BenchmarkBidiPingPong` 46 不变（它不构造流） |
| 逐行归因 | `alloc_objects`（20,000 次调用）：`context.WithCancel` 40,002（2/次）、`slotOnce` 15,340、`releaseSlot` 闭包 20,001、`detachOnce` 19,990、`detach` 闭包 20,001 是全部收益；`&unaryCall{}` 20,001、`respInbox` 20,001、`wake` 20,001、`ClientInfo` 20,002、`ConnectedUrlRedacted` 20,082、`attach` 46,120 全部保留 |
| 判据 | 四道门禁全绿 + `TestBenchmarkBudgets`；`TestUnaryInFlightGoroutines` 仍是 64，构造期没有新增 goroutine |
| 范围外 | 服务端 `CallInfo`/`ServerInfo`（metadata 方向校验与 handler 状态）与 handler ctx 保持；`ServerURL` 不缓存（重连后必须报新地址）；流式保留派生 ctx |
| 不记录 | `BenchmarkBidiOpen` 不进分配预算：`-benchtime` 非整除时 `allocs/op` 会差 1（建流与 setup 的摊销），做成断言就是 flaky |

### 13.9 入站队列不再为每一帧分配数组（2026-12-11）

来源：`BenchmarkBidiPingPong` 的 alloc_objects（`R-P2-24`）。§13.6/§13.8 处理的是每调用的构造，这条是第一个落在稳态收帧路径上的分配。

| 项 | 内容 |
|---|---|
| 触发 | `admitLocked` 的 append 每次往返 2 次分配（两端各一），20,000 次往返 40,006 个对象；`popLocked` 的 `pending[1:]` 在深度 1 时把 cap 降到 0，下一帧只能重新分配 |
| 改动 | `recvFlow` 增加 `head`；`popLocked` 清零槽位后前移，排空时截回 0；`queueLocked` 在队列已满且存在空槽时压实存活消息而不是扩容；`queuedLocked()` 取代 `len(pending)`（ADR-062） |
| 数据 | `BenchmarkBidiPingPong` 46 → 44 `allocs/op`、2740 → 2576–2582 B/op，预算收窄到 44 / 2650；`BenchmarkUnary` 70 / 约 5450 B 不变，`BenchmarkBidiOpen` 164 不变 |
| 反向验证 | 把 `queueLocked` 换回直接 append，新用例 `TestRecvFlowCompactsInsteadOfGrowing` 失败在 153 个槽；恢复后通过。128 次深度 1 的收发后数组不超过 4 个槽 |
| 判据 | 四道门禁全绿 + `TestBenchmarkBudgets`；`received-dequeued == queuedLocked()` 等不变量断言未改，只改了取队列深度的表达式 |
| 边界 | 数组保留到流的高水位（峰值本来就要分配），终止时 `clearLocked` 置 nil；不引入环形缓冲，不改窗口/预算语义 |

### 13.10 每帧 header 值数组按 profile 关闭（2026-12-11）

来源：外部评审 P4（`R-P2-06`）。§13.8/§13.9 是「能省就省」，这条是「量完发现省不下来」——与 §13.7 的 `Dropped()` 同类，先归因再裁决。

| 项 | 内容 |
|---|---|
| 触发 | 评审估计一帧的 header 值切片可合成一个 `[4]string`，每帧省约 3 次分配 |
| 归因 | `BenchmarkBidiPingPong` 20,000 次往返：`setHeader` 80,034 个对象（4/op）、`newFrame` 40,014（2/op）、`FormatInt` 23,088（1.15/op）；接收侧 `parseFrame` 2/op 分配的是 `*frame` 本身 |
| 代价 | `frame` 48 B；嵌 `[4]string` 后 120 B，接收侧每帧白付 72 B，按 2 发 2 收算净 **+192 B/op、约 -6 allocs/op**；换成 `*[4]string` 仍 +96 B/op、-4 allocs/op |
| 唯一双向都赢的改法 | 每流复用一张 header map + 值切片（约 -6 allocs/op、-96 B/op），但依赖 nats.go v1.56.0 `PublishMsg` 在返回前序列化 header 这一未导出行为；ADR-060 已以同一理由拒绝池化 encode 缓冲区 |
| 结论 | 保持现状，`R-P2-06` 关闭；预算 44 / 2650 不动（ADR-062） |
| 范围外 | `FormatInt` 要省只能引入 `unsafe.String`；`bytes.NewReader`/`encodeMessage` 已在 ADR-060 裁决；benchmark 前十仍是 nats.go 的读/解码路径 |
| 后续 | `encodeMessage` 的缓冲池化已对一元调用重开（ADR-069，§13.16）；帧流仍按本条结论每消息新建 |

### 13.11 每调用的小字符串改为查表或单遍扫描（2026-12-11）

来源：`BenchmarkUnary` 的 alloc_objects（`R-P2-25`）。§13.8/§13.9 处理对象本身，这条处理「为了填字段而现算的字符串」。

| 项 | 内容 |
|---|---|
| 触发 | 70 `allocs/op` 里仍有 `queueGroupFor` 1/op（48 B）、`validateInbox` 的 `strings.Split` 1/op 加前缀拼接 0.53/op、`headerList` 的 `strings.Split` 1/op（16 B） |
| 改动 | `Service.queueGroups` 在 `Mount` 的同一轮里按服务填好，`QueueSubscribe` 与两处 `CallInfo` 共用；`validateInbox` 用 `CutPrefix` + 单遍点号扫描，`headerList` 用 `strings.Cut` 循环（ADR-064） |
| 数据 | `BenchmarkUnary` 70 → 66 `allocs/op`、5454 → 5317–5318 B/op，预算收窄到 66 / 5400；`BidiPingPong` 44 / 2580 B、`ParseFrame` 1 / 48 B、`BidiOpen` 164 不变 |
| 反向验证 | 改动后 profile 里 `validateInbox`/`headerList` 的 `strings.Split` 归零，`queueGroupFor` 不再出现在对象列表；`headerList` 剩下的 1/op 是返回给 `negotiateCompression` 的结果切片 |
| 判据 | 四道门禁全绿 + `TestBenchmarkBudgets`；`TestValidateInbox` 的合法/非法用例与 `TestHeaderList` 的表未改，`CallInfo` 字段与校验规则未变 |
| 边界 | 队列组只按注册服务缓存，不随流量增长；`CallInfo` 仍是每调用一个新对象（ADR-061）；不改协议、API、选项默认值 |

### 13.12 测试依赖拆模块：`example/` 已拆，`natstest` 保留（2026-12-11）

来源：外部评审 E4（`R-P2-12`）。ADR-052 拆 `example/` 时否决过 `internal/natstest` 与 `go.work`；这条用 1.0 后的消费者探针与 workspace 探针复核，确认否决仍然成立。

| 项 | 内容 |
|---|---|
| 触发 | 评审要求把只被测试/示例使用的模块移出根 `go.mod`，别放大使用者的依赖图 |
| 消费者现状 | 只 import 库的探针：`go.mod`/`go.sum` 各 0 条 `nats-server`，`go build` 通过；`go list -m all` 24 条，含 `nats-server` 及其链 |
| 只拆 `natstest` 不够 | 10 个根目录测试文件直接 import `nats-server/v2/server` 设置 `MaxPayload`/`MaxSubs`/ACL 用户；要先去 require，必须先隐藏 `*server.Server`/`*server.Options` 再改这 10 个文件 |
| 机制代价 | 嵌套模块 + `go.work`：test/vet/lint 通过，但根模块的 `go mod tidy` 无法解析嵌套模块（tidy 不读 workspace）；`require` + `replace`：tidy 把 `nats-server` 记回 `// indirect`，收益归零 |
| 结论 | 保持现状，`R-P2-12` 关闭（ADR-065）；E4 的 `example/`/OTel 部分已由 ADR-052 完成 |
| 复查条件 | Go 让 `go mod tidy` 感知 workspace，或这 10 个文件统一改走 `natstest` 配置；验收标准是消费者 `go list -m all` 里 `nats-server` 消失且根模块仍能 tidy |

### 13.13 测试文件不合并、重量级用例不加 build tag（2026-12-11）

来源：外部评审 E8（`R-P2-15`）。评审看到的是根目录文件数；这条核对「合并/加 tag」对默认测试与审计链的实际影响。

| 项 | 内容 |
|---|---|
| 现状 | 根目录 112 个 `.go`：80 个 `_test.go`、24,949 行，32 个非测试文件；377 个顶层 `Test*` |
| 默认成本 | `TestSoak`/`TestCluster*` 在环境变量未设时 `t.Skip`，benchmark 只在 `-bench` 时执行；`go test -run '^$' ./...`（含编译）6.26 s |
| 合并不了的硬约束 | 79/80 个测试文件是 `package connectnats`，需要未导出访问，不能搬子目录；61 个测试文件名被 `docs/` 引用，其中 29 个在只追加的 `decisions.md` 里，合并会让审计引用失效 |
| 合并的代价 | 80 个文件并成十几个会产生 1,500–2,500 行的大文件，`git blame`/review 粒度变粗；默认编译与运行成本不变 |
| 结论 | 保持「一个行为领域一个测试文件」，不加 build tag；长用例继续环境变量自跳过（ADR-066），`R-P2-15` 关闭 |
| 复查条件 | 默认 `go test ./...` 编译时间超过 30 s，或测试文件超过 120 个 |

### 13.14 每调用常量 header、procedure 缓存与请求体内嵌（2026-12-11）

来源：1.0 后 profile 复核。ADR-064 之后 `BenchmarkUnary` 仍是 66 `allocs/op`，`setHeader` 与 `newServerUnaryCall` 的请求体分配仍排在分配列表里。

| 项 | 内容 |
|---|---|
| 触发 | `alloc_objects`：`setHeader` 5.0/op（客户端 4 个常量 + 服务端响应 1 个）、服务端 `&streamMessage{}` 1.0/op |
| 改动 | 版本号/布尔 "1"/帧名/stream-type 用包级只读切片；codec 与 coding 值在 `newOptions` 预建；`Transport.routeFor` 把 procedure 头值与 subject 同缓存；`setHeaderValue` 直写；`serverUnaryCall.requestData` 内嵌（ADR-067） |
| 数据 | `BenchmarkUnary` 66 → 60 `allocs/op`、5317 → 5293–5302 B，预算 60 / 5330；`BidiPingPong` 43 → 42、2574 → 2547–2550，预算 42 / 2570；`BidiOpen` 164 → 145（观察项） |
| 反向验证 | 改动后 `setHeader` 从 `alloc_objects` 前列消失；服务端构造的 `streamMessage` 项消失；open/ready 帧的常量值全部命中共享切片 |
| 判据 | 四道门禁全绿 + `TestBenchmarkBudgets`；header 值与协议不变，失败的 procedure 仍不缓存，`subjectFor` 测试未改 |
| 边界 | 共享切片只读（只允许整片赋值）；`ServerInfo` 仍每调用新建；不改协议、API、选项默认值 |

### 13.15 每调用路由表去掉 `sync.Map`（2026-12-11）

来源：ADR-067 之后的 alloc profile。`setHeader` 与构造分配都清掉后，`sync.Map` 的两处 per-call 写入成为下一档。

| 项 | 内容 |
|---|---|
| 触发 | `attach` 的 `routes.Store` 与 `registerUnary` 的 `cancelRoutes.LoadOrStore` 各 1 个 entry 节点 + 1 次 string 键装箱，合计 4.0/op |
| 改动 | 客户端 `routes` 改 `map` + `RWMutex`（demux 只读，attach/detach 写）；服务端 `cancelRoutes` 改 `map`，与 `unaryLive` 共用 `s.mu`；测试改用 `routeCount`/`cancelRouteCount`（ADR-068） |
| 数据 | `BenchmarkUnary` 60 → 56 `allocs/op`、5302 → 5159–5167 B，预算 56 / 5200；`BidiPingPong` 仍 42 / 2546 |
| 反向验证 | `ns/op` 仍在 116–138k 同分布；`registry_ceiling`/`registry_injection`/`termination_matrix`/`unary_collision`/`shutdown_residue` 的计数断言换成锁内读取，语义未改 |
| 判据 | 四道门禁全绿 + 全量 `-race` + `TestBenchmarkBudgets`；锁序固定 `mu → routesMu`，无反向嵌套 |
| 边界 | `subjects` 与 `poolRoutes` 继续用 `sync.Map`；不改协议、API、选项默认值 |

### 13.16 一元调用复用编码缓冲（2026-12-11）

来源：ADR-068 之后的 alloc profile。构造、header、路由表都清掉后，`encodeMessage` 的 `bytes.Buffer` 成为库侧最后一项每调用固定分配。

| 项 | 内容 |
|---|---|
| 触发 | 客户端与服务端各一次 `bytes.Buffer` 逃逸 + 一次 `grow`，合计 4.0/op |
| 改动 | 拆出 `encodeMessageInto(buffer, …)`；一元两处从 `sync.Pool` 取缓冲、`PublishMsg` 返回后归还；池上限 64 KiB；帧流仍每消息新建（ADR-069） |
| 数据 | `BenchmarkUnary` 56 → 52 `allocs/op`、5166 → 4941–4950 B，预算 52 / 5000；`BidiPingPong` 仍 42 / 2548–2550；`BidiOpen` 143（ADR-068 带来，与本条无关） |
| 反向验证 | 全量 `-race` 通过；池化缓冲在 `PublishMsg` 返回前不跨 goroutine 可见 |
| 判据 | 四道门禁全绿 + `TestBenchmarkBudgets`；协议、API、选项默认值不变 |
| 边界 | payload 只在 `PublishMsg` 返回前有效，这是一元的硬前提；若一元发送改走异步队列必须撤销本条。ADR-060 对帧流的结论仍有效 |

## 14. 全量评审：单消息一元路径的三处边界（2026-12-14）

来源：对根包 32 个生产文件（10 462 行）与 `internal/natstest`、`internal/testgate` 生产代码的逐行评审；84 个测试文件（25 590 行）作行为证据抽查。结论：无 blocking 问题；两条 Medium、一条 Low、三条 nit 全部修复，裁决见 ADR-074。线协议、Go API、选项默认值不变，因此 `CHANGELOG` 不改、不发版本。

| 项 | 内容 |
|---|---|
| F-1 取消丢失（Medium） | `publishCancel` 先置 `cancelSent` 再判断跳过，`Send` 发布后才置 `sent`；`Close`/`abort`/ctx 结束落在这段窗口内时取消被记成已发送却没发布，之后所有路径都直接返回。修法：令牌只在真正发布时消费；`Send` 置 `sent` 后重查 `terminal && !cancelSent` 并补发。用例 `TestUnaryCancelSurvivesCloseDuringSend`：阻塞 codec 停在 `PublishMsg` 之前，`Close` 后断言令牌未消费、无取消上线；放开后再断言请求先到、取消随后到。旧实现失败在「Close consumed the cancel token」 |
| F-2 错误态 fail-open（Medium） | 响应侧 `Connect-Error-Code`/`-Message`/`Connect-Content-Encoding`/`Connect-Compressed` 用 `singleHeaderValue`，重复值读成缺失；重复 code 走成功分支，空 body 时 proto 解成空消息，调用方拿到 nil error。修法：四个标量头改 `headerSingle`/`headerBool`，重复或非 `0`/`1` 一律 `CodeInternal`；`singleHeaderValue` 注释收窄为仅限请求侧「缺失即默认」的头。用例 `TestUnaryResponseScalarHeadersAreStrict`、`TestUnaryResponseScalarHeadersAcceptSingles`、`TestUnaryDuplicateErrorCodeIsAProtocolError`；反向验证旧实现分别得到 `decodeResponse = <nil>` 与端到端 `want code internal, got nil error` |
| F-3 丢帧少报（Low） | `frameQueue.deliver` 只在触发溢出的那一帧 `dropped.Add(1)`，溢出后到达的帧早退不计数，一次洪峰里 `DroppedMessages` 恒为 1。修法：早退分支同样计数，字段注释写明范围是「整段洪峰」。用例 `TestFrameQueueCountsEveryDiscardedFrame`：1 槽队列投 4 帧，断言 `dropped = 3`；旧实现为 1 |
| N-1 `Send` 入口 | 不查 ctx，且 `terminalErr == nil` 时返回 nil。修法：抽 `sendBlockerLocked`，已结束报 `io.EOF`、已取消报 `Canceled`、第二次发送报 `Internal`，与 `writeBlockerLocked` 对齐。用例 `TestUnarySendRejectsAFinishedCall` |
| N-2 注释与行为 | `token.go` 注释写「让调用失败」，实际 `crypto/rand.Text` 是 panic 且可发生在 NATS dispatch goroutine 上；改为「进程级故障，故意不 recover 成调用错误」 |
| N-3 错误映射 | 服务端 `publishRawLocked` 补 `ErrConnectionDraining`/`ErrHeadersNotSupported`，与客户端 `publishRawLocked` 及 `mapPublishError` 一致；只影响错误文案与 code，不影响正确性 |
| 已核对无问题 | 锁序（`attach` mu→routesMu、`detach` 先放 routesMu 再取 mu，无反向嵌套）、`pending`/并发槽配平、`Shutdown` 撤订阅→abort→flush→等 drained、`terminate`/`abortWith`/`finalize` 幂等且只发一个 end、keepalive 单 goroutine 共享堆、`canonicalizeHeaders` 撞键拒绝、`validateInbox` 双方向约束、Metrics 回调均在锁外且由 `recoverCallback` 包裹 |
| 测试工程 | 423 个 Test/Benchmark/Fuzz，只有 1 处 `t.Skip`（`bench_budget_test.go`，`-race` 下分配数不可比，理由正当）；不变量/状态矩阵/终止优先级/生命周期四组用例是锁序结论的主要依据 |
| 门禁 | `gofmt -l .` 空、`go vet ./...` 空、`golangci-lint run ./...` 0 issue、`go test -race -count=1 ./...` 全 ok（含 `TestDocumentationConsistency`、`TestBenchmarkBudgets`）；`example` 的 gofmt/vet/build/test 干净 |
| 未覆盖 | 84 个测试文件未逐行评审，只作行为证据抽查；nightly #24 的 1h `soak` 未核对；真实跨机 WAN、route 切换、NATS 服务器间分区与 24h soak 仍只能本机近似 |

## 15. 外部评审复核：请求体释放、锁取舍与队列保留量（2026-12-14）

来源：一份对照 v1.0.0 的外部评审（R-1…R-5），逐条按 `15d298c` 复核。结论：R-1 的代码与测试在 `4529a4c` 已落地，评审快照早于该提交；R-4 成立并已修；R-2/R-3/R-5 是既定裁决，只补记录与使用提示。

| 项 | 内容 |
|---|---|
| R-1 请求体释放（不成立） | 评审称内嵌 `requestData` 让载荷活到调用结束。当前 `unary_server.go:387-398` 在 `Receive` 里除 `c.request = nil` 外，`defer` 还清空 `c.requestData`；`unary_receive_test.go:31` 断言 `requestData.raw == nil`。变异验证：删掉清零后该用例失败（`requestData.raw still holds 2 bytes after Receive`），`unary_test.go:894` 的旧断言仍通过——评审只看到旧断言。旧用例已补上同一断言，覆盖真实调用路径 |
| R-2 取消路由锁（不改） | `cancelRoutes` 复用 `s.mu`（ADR-068 决策 2）。取消订阅不是 queue group（`server.go:251-253`），每个副本都要看到每条取消，但回调只做一次查表，临界区与注册/注销同级；能发取消的账号本来也能发请求拿同一把锁。无 profile 证据，维持现状，复查条件沿用 ADR-068 |
| R-3 客户端路由锁（不改） | `routes` 用 `routesMu sync.RWMutex`（ADR-068 决策 1），demux 每条消息一次 `RLock`。写者优先的短暂读阻塞只在极高建流速率下可能可测；无基准确认前不改 |
| R-4 队列保留量（已修） | `popLocked` 排空时保留底层数组；默认 `window=16` 时上界 16 槽，只有 `WithWindow(0)` + 排空 + 极小消息才会把一次洪峰的数组留到流结束（每槽约 32 B，不计入 `WithStreamMaxBytes`）。修法：`cap > maxRetainedQueueSlots`（1024）置 nil，否则截回 0 复用。用例 `TestRecvFlowDropsALargeQueueWhenItDrains` 同时钉住两半；`design.md` §12.3 补条目开销与收缩口径 |
| R-5 一元语义（记录 + README） | 一元不派生 context、无常驻 watcher（ADR-058 决策 4），ctx 结束在 `Send` 入口与阻塞中的 `Receive` 里观察；直接使用 `NewClientStream` 放弃调用必须 `Close`，否则名额与路由占到 `Transport.Close`。README「已知限制」补一条，`connectnatsstreamclose` 已在编译期抓漏 `Close` |
| 文档同步 | E-5 行改指两个用例；ADR-075 supersede ADR-067 决策 4 的释放机制；`design.md` §12.3 与 README 已知限制同步 |
| 未改 | R-2/R-3 无代码改动；`publishFailures` 只写不读、`Shutdown` 不排空、`Transport.Close` 无超时等遗留不在本轮范围 |

## 16. 外部深审复核：一元终止、压缩标志、帧式 unary 与容量上界（2026-12-14）

来源：一份针对 `f2f4e4b` 的外部深审（3 条 P1 + 3 条 P2），报告声明未运行 `go test`/`-race`/`vet`/Benchmark。逐条对照代码，并用真实 ACL 账号与真实 `max_subscriptions` 临时探针验证。结论：P1-02、P2-01、P2-02、P2-03 成立并已修；P1-01 部分成立（机制属实，报告给的 ACL 复现路径不成立），记录为已知限制。裁决见 ADR-082。

| 项 | 内容 |
|---|---|
| P1-02 一元终止竞态（成立，已修） | `onContextDone` 先 `publishCancel` 再置 `terminal`，`Send` 在 `unary_client.go:366` 的复查读到 false，请求上线后取消永不发布；`Receive` 解锁后才进终止路径，`deliver` 可在间隙置 `received`，响应被 ctx 错误覆盖。修法：检查与终止放入 `Receive` 已持锁的同一临界区，先置 `terminal` 再 `publishCancel`，删除 `onContextDone`。无失败前用例（窗口在两次函数调用之间），靠全量 `-race` 与终止路径用例回归 |
| P2-01 一元请求压缩标志（成立，已修） | `unary_server.go:217` 用 `singleHeaderValue`，重复值读成缺失；压缩体绕过解压、未压缩体标 `true` 被接受。改用 `headerBool`，重复/非布尔值 `CodeInternal`，与帧式 `open`、一元响应一致。用例 `TestUnaryRequestCompressedFlagIsStrict`（修前两个子用例都成功响应） |
| P2-02 帧式 unary 判定（成立，已修） | `server_dispatch.go:79` 按 `req.streamType` 拒绝，而 `protocol.md` §5.3 规定注册表权威。声明 `server` 可让注册 unary 方法走帧式并被服务；声明 `unary` 会让注册 server 流方法被拒。改为 `spec.StreamType`，未注册路径不变；§5.3 拒绝条件同步改写。用例 `TestServerRejectsFrameOpenForRegisteredUnaryDeclaredAsStream`、`TestServerServesRegisteredServerStreamDeclaredAsUnary` |
| P2-03 容量上界（成立，已修） | `validateBuffers` 只有下界；`window/readBuffer + controlSlack` 在 32 位 int 上溢出为负，`make(chan, 负数)` panic；`poolQueueCapacity` 直接拿 `readBuffer` 当容量。新增 `maxBufferCount = maxFrameWindow - controlSlack`，两个选项超界即构造失败。`maxConcurrent` 不溢出：`callLimiter` 是 0 字节元素 channel。用例 `TestMountRejectsInvalidOptions` 新增两子项（修前构造成功、建流时 panic） |
| P1-01 Mount 探针（部分成立，不改） | `flushMount` 只把 `poolSub` 交给 `poolRejection` 属实。但 ACL 复现不成立：nats.go 的权限错误是包装体，`errors.Is(current, previous)` 两个包装体永不相等，本次拒绝仍报 `PermissionDenied`（实测 Mount 失败）。真实缺口只在 `max_subscriptions`：`processTransientError` 存裸哨兵，`errors.Is` 成立，池健康即放行；触发需「连接已满 + 腾出一个槽 + 此前已有同类错误」。方法/取消订阅是队列组，探针可能落到别的副本，`Delivered()` 不可靠，故不改代码，`design.md` §6.1 与 ADR-082 记录边界 |
| 报告事实核对 | 根包生产文件 32 个、测试文件 90 个（含 `example`/`tools`）属实；测试/基准/Fuzz 函数我数到 456（报告 457，差 1）；`README.md:261` 已有 Go 1.27.4 要求；nightly 浮动 `nats:2` 已在 `.github/workflows/nightly.yml:73-76` 注明为有意选择。报告未区分「机制存在」与「给定路径可复现」，P1-01 的定级偏高 |
| 文档同步 | `protocol.md` §5.3 拒绝条件改为按注册表；`design.md` §6.1 写明池探针只覆盖池；ADR-082 追加在 `decisions.md` 末尾。线协议行为、Go API、选项默认值不变，`CHANGELOG` 不动 |
| 门禁 | `gofmt -l .` 空、`go vet ./...` 空、`go test -race -count=1 ./...` 全绿（含 `TestDocumentationConsistency`、`TestBenchmarkBudgets`）；`example` 与 `tools` 子模块同跑 |

## 17. 1.0.3 兼容补丁：1.0.2 后的累积修复（2026-12-15）

来源：`v1.0.2`（`db65f1d`）之后 `main` 累积的 38 个提交（至 `73c32f8`），包括 ADR-057–082。ADR-083 作废各批「不发版本」的按批处置，把这些对模块使用者可见的修复并入 1.0.3；线协议、Go API 与选项默认值不变，C6 与 P1-01 仍排除。发布前冻结修正（Go 1.27.5 下限与热路径分配恢复）见 ADR-084。

| 项 | 内容 |
|---|---|
| 范围 | `v1.0.2..73c32f8`，38 个提交及发布前冻结修正（ADR-084）；库、`example/`、`tools/`、CI 与文档 |
| 修复（可见行为） | 一元取消/终止竞态、并发第二次 `Send`、帧式 `CloseSend` 发布失败可重试、请求压缩与响应标量头严格读取、流式解码用调用方 ctx、帧式 unary 按注册表判定、请求体释放、接收队列收缩、构造期校验（nil codec/compressor、非 token、`/` 前缀、`window`/`readBuffer` 上界、缺失/空 `Connect-Stream`）、帧式拒绝降级重试与池订阅探针、trailer 与 header 清洗、关停窗口 `Unavailable`、codec 回退首项、32 位计数器饱和、micro 扇出继续、`frameQueue` 丢帧全量计数、`StreamTracker.Live` 单次读；见 ADR-074–082 |
| 性能/内部 | 一元无常驻 watcher、常量 header 共享、路由表普通 map、队列复用、编码缓冲池化；分配预算随之下调（ADR-058/061/062/067/068/069） |
| 测试/门禁/示例/工具 | 文档一致性、复杂度与 `nolint` 门禁、分配预算断言、C6 探针、leaf/WAN 可复现测试；`connectnats-vet` 七处判定；`example/` deadline/错误口径/脱敏；CI/nightly 逐节点 varz、soak 上限、三模块漏洞扫描（ADR-077–079） |
| 兼容性 | 多数收紧：非法配置提前到构造期失败、关停窗口返回 `Unavailable`、缺 `Connect-Stream` 为 `InvalidArgument`；放宽仅 `WithCodecs` 未指定发送 codec 时回退列表首项。一元 ctx 结束且调用方不 `Receive`/`Close` 时不再自行释放（README 已知限制），阻塞的自定义 codec 不再看到本地取消；最低 Go 补丁版本提升到 1.27.5（标准库安全修复）；`tools/v1.0.0` 不动 |
| 文档 | `CHANGELOG.md` `[1.0.3]`、ADR-083、ADR-084、README、`docs/README.md`、发布清单 §9；签名 tag `v1.0.3` → `ecd3696` |
| 验证 | 冻结提交 `ecd3696e44e14f091d8e002998ec3dfa109e6ec4`：本地四道门禁、子模块门禁；`trustlab` 默认证据 `20261215T013245Z-ecd3696e44e1`（35 gate 含 1 观测、49 变异全杀、33/33 claim）与夜间证据 `20261215T015850Z-ecd3696e44e1`（8/8/8），`verify` 与 `score -max-rate 0` 通过，源码锚点 `sha256:75cf755d1fd0ab3c2cacb5d5bf6625832b2045a478c3f87d9ab7e1fc48f2d20e`；`ci` run `49439157273` 与 `nightly` run `49439177116`（1h soak）success；Release `482589753`；干净 `GOMODCACHE` 拉取 `@v1.0.3` 并编译空程序通过 |
| 剩余/未验证 | route/leaf 跨主机、route 切换、NATS 间分区、真实跨机器 WAN、24h soak 未验证；C6、P1-01、`Shutdown` 不排空、无调用方身份、`nats:2` 镜像浮动仍登记；nightly `#24` 未核对，本版 1h `soak` 由冻结提交上 run `49439177116` 覆盖 |

## 18. 1.0.3 后低危修复：N12、N13、PublishFailures 暴露与 N11 二次遍历（2026-12-15）

来源：1.0.3 发布后的低危复核（N12、N13、服务端 `publishFailures` 只写不读、N11 复开），以及暴露计数时发现的 `abortWith`/`cleanup` 竞态。裁决见 ADR-085；线协议、选项默认值不变，`StreamMetrics.PublishFailures` 是兼容新增 API 字段，因此下次发布按 SemVer 应为次版本，版本号与发布日期待用户确认，暂不打 tag。

| 项 | 内容 |
|---|---|
| N12 无回复请求的关停告警（已修） | `Service.rejectClosed` 在 `msg.Reply == ""` 时直接返回，不再调用 `rejectUnary`/`reject` 写 `msgDroppedStatus`/`msgDroppedEnd` WARN；正常路径 `dispatchUnary` 本就静默丢弃。带 `Reply` 的请求仍回 `Unavailable`。用例 `TestRejectClosedWithoutReplyIsSilent` |
| N13 一元提前返回保留请求体（已修） | `serverUnaryCall.Receive` 的 `aborted \|\| peerCanceled` 分支清空 `request` 与内嵌 `requestData`；用例 `TestUnaryReceiveEarlyReturnReleasesTheRequestPayload`（两种早退原因） |
| 服务端 `publishFailures` 只写不读（已修） | 新增 `StreamMetrics.PublishFailures`，只在服务端 `StreamEnded` 报告：帧流统计 `headers`/`end` 控制帧失败（一次失败计 1，二者都失败可到 2，含单次 `ErrMaxPayload` 重试后仍失败），一元统计唯一 `status` 失败（最多 1）；`StreamStarted`、客户端回调恒为零；经 `saturateInt` 饱和。不新增回调、不改 wire/默认值；`duplicateResponses`、`lateFrames` 继续不暴露。用例 `TestMetricsPublishFailuresFrameStream`、`TestMetricsPublishFailuresUnaryCall` |
| 计数与 `StreamEnded` 的竞态（已修） | 帧流 `countControlPublishFailure` 在 `timeout`/`abortWith`/`keepaliveIdleExpired` 持有 `mu` 时、`cancel`/`Broadcast` 之前计数，`finalize` 在 `cleanup` 前计数；一元 `abortWith` 设置 `statusPublishDone` 并在 `publishStatus` 后关闭，`cleanup` 在 `StreamEnded` 前等待它。`abortWith` 仍在锁外发布，不新增锁内网络 I/O。用例 `TestUnaryCleanupWaitsForAbortStatusPublish` |
| N11 响应元数据每条消息二次遍历（已修，更新 §10/§11 裁决） | `canonicalizeHeadersWithResponseMetadata` 在 `parseFrame` 既有规范化遍历中统计 `Connect-Res-*` 存在性与 key+value 字节数（规范化后的键、不可解析但前缀匹配的键均计入），缓存到 `frame.responseMetaPresent`/`responseMetaBytes`；`mergeResponseMetadataLocked(*frame)` 不再调用 `responseMetadataUsage`。保留首帧后封口、`WithHeaderMaxBytes` 累计预算、方向校验与晚到拒绝。用例 `TestCanonicalizeHeadersWithResponseMetadata` 与既有响应元数据用例；`responseMetadataUsage` 已删除 |
| 文档 | `docs/protocol.md` §12.4、`docs/design.md` §11、`docs/optimization-plan.md` §3.3、`CHANGELOG.md` `[Unreleased]`、ADR-085；`v1.0.3` 的 `CHANGELOG.md`、README 发布声明与已有证据不改 |
| 验证 | 提交前四道本地门禁（`gofmt`、`go vet`、`golangci-lint`、`go test -race`）、`TestBenchmarkBudgets`（linux/amd64 上限不变：52 allocs/op、5000 B）、`TestDocumentationConsistency`；默认/夜间 `trustlab` 证据与 `ci`/`nightly` 待版本冻结提交生成 |
| 剩余/未验证 | 本次不改变已知限制：C6（无锁外发布）、P1-01、`Shutdown` 不排空、无调用方身份、资源上界默认关闭；route/leaf 跨主机、WAN 与网络分区仍未验证；版本已定为 `v1.1.0`（2026-12-25），tag/Release 待冻结提交证据全绿后执行（§29） |

## 19. 1.0.3 后复核补记：N14 一元 cleanup 等待取舍与 N15 PublishFailures 按尝试计数（2026-12-16）

来源：1.0.3 后复核新发现的两条低危问题。裁决见 ADR-086；不改行为、不改 API/线协议/选项默认值，只补文档口径、代码注释与回归测试。

| 项 | 内容 |
|---|---|
| N14 cleanup 等待 abortWith 状态发布（接受，留痕） | `serverUnaryCall.cleanup` 在 `unregisterUnary`、释放并发名额与上报 `StreamEnded` 前等待 `statusPublishDone`。不会死锁：`cleanup` 只由 handler goroutine 的 `defer` 调用，`done` 由 `abortWith` 自己的 goroutine 关闭，`aborted` 守卫保证只赋值一次。代价：连接背压时名额释放推迟到该次状态发布返回，受 NATS 写超时约束（约一分钟量级）；换取 `StreamEnded` 读到最终 `PublishFailures` 与终态码。`unary_server.go` `cleanup` 注释已写明；不新增超时或异步释放 |
| N15 PublishFailures 计失败尝试而非失败帧（澄清 + 测试） | 帧流上 `abortWith`/`timeout`/`keepaliveIdleExpired` 的 `end` 发布失败不置 `endSent`，`finalize` 会再试一次；两次都失败会计 2。字段口径明确为「失败的终态发布尝试次数」：一次尝试（含单次 `ErrMaxPayload` 降级重试后仍失败）计 1；帧流单次调用最多 3（`headers` 1 + `end` 最多 2），一元最多 1。新增 `TestMetricsPublishFailuresCountsFailedAttempts` 钉住同一 `end` 计 2；§18 与 ADR-085 的原措辞保留，由本行与 ADR-086 澄清 |
| 文档 | `metrics.go` 字段注释、`server_stream.go`/`unary_server.go` 计数注释、`docs/protocol.md` §12.4、`docs/design.md` §11、`docs/optimization-plan.md` §3.3、`CHANGELOG.md` `[Unreleased]`、ADR-086、本 §19；`v1.0.3` 及已发布内容不改 |
| 验证 | `gofmt -l .`、`go vet ./...`、`golangci-lint run ./...`、`go test -race -count=1 ./...`、`TestDocumentationConsistency`、`TestBenchmarkBudgets`（linux/amd64 预算不变）；默认/夜间 `trustlab` 证据仍待版本冻结提交生成 |

## 20. Go 版本策略：拆分 `go` 与 `toolchain`，最低次版本按 n-1 跟随（2026-12-16）

来源：1.0.3 发布后对外部评审 E5 的复核（`docs/code-review-external.md` E5 指出补丁号写入 `go.mod` 会强制下游升级）。ADR-043/084 曾把 `go` 指令当作安全补丁下限，1.0.3 已在 `ecd3696` 以 `go 1.27.5` 发布；本批调整 `main` 的版本策略并升级依赖（`connect/v2` 2.2.0、`nats-server/v2` 2.15.4 等），不改 1.0.3、线协议、Go API 或选项默认值。裁决见 ADR-087。

| 项 | 内容 |
|---|---|
| 三个 `go.mod`（已改） | 根与 `example/`：`go 1.27.0` + `toolchain go1.27.5`（`nats-server/v2 v2.15.4`、`nkeys v0.5.1`、`jwt/v2 v2.9.1` 要求 `go 1.27.0`）；`tools/`：`go 1.26.0` + `toolchain go1.27.5`（依赖最高要求 `1.26.0`，按 n-1 取当前最新稳定 Go 1.27 的前一个次版本） |
| 后续规范（ADR-087） | `go` 行取「n-1（写成 `x.y.0`）」与「依赖 `go` 行最高值」的较大者，不写补丁号；新的稳定次版本发布且依赖不要求更高时才提升到新的 n-1（如 Go 1.28 发布后 `tools/` 升到 `go 1.27.0`）；`toolchain` 跟随验证过的稳定补丁。取代 ADR-043 决策 3/否决表述与 ADR-084 决策 1/后果条款，历史文本保留 |
| 依赖升级（已改） | `connect/v2` 2.1.0 → 2.2.0、`nats-server/v2` 2.15.3 → 2.15.4、`nkeys` 0.4.18 → 0.5.1、`jwt/v2` 2.8.3 → 2.9.1、`klauspost/compress` 1.20.5 → 1.21.0、`x/crypto` 0.60.0 → 0.61.0、`x/sys` 0.50.0 → 0.51.0，`example/` 新增间接依赖 `github.com/coder/websocket v1.8.15`；三个模块 `go mod tidy -diff` 无输出 |
| 安全与工具链 | 库在 `status.go`/`micro_server.go` 使用 `encoding/json`，1.27.0–1.27.4 的标准库带 GO-2026-7037/7038/7039/7049/7051/7052（`net/http`、`encoding/json`、`mime/multipart`）；`toolchain go1.27.5` 使本仓库 CI（`setup-go` v7.1.0 与 `govulncheck-action` 内嵌的 setup-go v6.2.0 在非 `GOTOOLCHAIN=local` 时优先读 `toolchain` 行）、WSL 与证据仍用 1.27.5；README 等文档保留 1.27.5+ 的安全强烈建议 |
| 文档 | README「开发」、`docs/dev-environment.md`、`docs/development-plan.md` §2、`SECURITY.md`、`.github/workflows/ci.yml` 注释、`CHANGELOG.md` `[Unreleased]`、ADR-087、本 §20；`v1.0.3` 的 CHANGELOG、发布清单、既有证据与归档评审原文不改 |
| 验证 | 三个模块 `go mod tidy -diff` 无输出；`gofmt -l .`、`go vet ./...`（含 `example/`、`tools/`）、`golangci-lint run ./...`、`go test -race -count=1 ./...`、`example/` 与 `tools/` 测试、`TestDocumentationConsistency`、`TestBenchmarkBudgets`（linux/amd64 预算不变）、`govulncheck ./...` |
| 剩余/未验证 | 1.0.3 已发布内容与 `tools/v1.0.0` 不动；下一次发布（1.1.0）时按 ADR-048/049 在新冻结提交上重跑默认/夜间 `trustlab` 证据；`GOTOOLCHAIN=local` 的环境仍需自行保证工具链 ≥1.27.5（`setup-go` 此时只读 `go` 行） |



## 21. CI `vuln` job 显式固定 Go 1.27.5：嵌套 `setup-go` 受 `GOTOOLCHAIN=local` 影响回退到 `go` 行（2026-12-18）

来源：`5b9fe61` 的 CI run `50220818516` 中 `vuln` job 失败，报告 17 个标准库漏洞（外加 2 个 imported packages、2 个 required modules 未调用漏洞），退出码 3。裁决见 ADR-088；ADR-087 的 `go`/`toolchain` 拆分政策不变。

| 项 | 内容 |
|---|---|
| 根因 | `vuln` job 顶层 `actions/setup-go` v7.1.0 安装 1.27.5 后导出 `GOTOOLCHAIN=local`；`govulncheck-action` v1.1.0 内嵌的 `setup-go` v6.2.0 在 `parseGoVersionFile` 中见 `GOTOOLCHAIN=local` 即跳过 `toolchain` 行，只读 `go` 行，于是三段扫描实际安装并使用 go1.27.0（根）以及后续按 `tools/go.mod`/`example/go.mod` 的 go 行安装 1.26.0/1.27.0 |
| 复现 | 本地固定 go1.27.0 运行 `govulncheck v1.11.0 ./...`：17 条标准库漏洞，ID 为 GO-2026-6603/6605/6607/6608/6610/6611/6612/6613/6617/6809/6859/7037/7038/7039/7049/7051/7052（修复版本 1.27.2–1.27.5），退出码 3，摘要计数与 CI 完全一致；固定 go1.27.5 时根、`example/`、`tools/` 均为 `No vulnerabilities found` |
| 修改（已改） | `.github/workflows/ci.yml`：`vuln` job 删除顶层 `setup-go`；三次 `govulncheck-action` 均设 `go-version-input: '1.27.5'`，移除 `go-version-file`；保留 checkout、`repo-checkout: false`、覆盖三个 `go.sum` 的缓存键与 `work-dir`；注释说明嵌套 setup-go 与 `GOTOOLCHAIN=local` 的交互 |
| 不变项 | 三个 `go.mod` 的 `go` 行（根与 `example/` 为 `1.27.0`、`tools/` 为 `1.26.0`）与 `toolchain go1.27.5` 不改；不改 Go API、线协议、选项默认值与预算断言；`v1.0.3` tag/Release/证据、`tools/v1.0.0` 不动；暂不打新 tag、不重跑 `trustlab` 证据 |
| 文档 | `.github/workflows/ci.yml` 注释、`CHANGELOG.md` `[Unreleased]`、ADR-088、本 §21；ADR-043/084/087 与 §20 历史文本保留不改 |
| 验证 | 三个模块在 go1.27.5 下 `govulncheck v1.11.0 ./...` 均 `No vulnerabilities found`；go1.27.0 复现 17 条；推送后以 GitHub Actions 新 run 的 `vuln` job 复核 |
| 后续约束 | 升级 `toolchain` 补丁版本时须同步更新三个 `go.mod` 与 `ci.yml` 中三处 `go-version-input`；若 `govulncheck-action` 升级改变内嵌 `setup-go` 语义，另立 ADR |

## 22. 评审复核补丁：帧流终态守卫与一元 cleanup 不再等待失败日志（2026-12-18）

来源：对 `v1.0.3`（`ecd3696`）之后到 `7ef4764` 的代码评审发现两处低危边界。裁决见 ADR-089；不改 Go API、线协议、选项默认值与预算断言，ADR-086 历史文本保留。

| 项 | 内容 |
|---|---|
| 帧流终态守卫（已修） | `finalize` 持锁时先把 `headerErr`/`endErr` 计入 `publishFailures` 再置 `finished`；`timeout`/`abortWith`/`keepaliveIdleExpired`/`keepaliveExpired`/`terminate`/`peerCanceled` 与 `late()` 均检查 `finished`；`metricsEndInfo` 在同一 `mu` 临界区读取 `publishFailures`。`end` 发布失败后迟到的终止路径不再重发 `end` 或追加计数，`StreamEnded` 不会读到终态决定后的变化。帧流上限仍为 3（`headers` 1 + `end` 最多 2，终止路径失败后 `finalize` 仍重试一次），一元仍为 1 |
| 一元 cleanup 等待范围（已修） | `publishStatus` 返回失败发布错误并在其中计数；`abortWith` 在关闭 `statusPublishDone` 前完成计数（内联 `defer close(done)` 保证异常时也释放），关闭后再写失败 WARN；`finish` 与 `finishSend` 仍在计数后同步写 WARN。`cleanup` 只等发布尝试与计数，不再被慢/阻塞的 `slog` handler 拖住，等待受 NATS 写超时约束；`StreamEnded` 仍读到最终 `PublishFailures` 与终态码 |
| 测试（已改/新增） | 新增 `TestFinalizeClaimsTerminalState`（`finalize` 失败后依次触发 `timeout`/`abortWith`/`keepaliveIdleExpired`/`keepaliveExpired`/`terminate`/`peerCanceled` 与迟到入站帧，计数保持 1、状态不变、`lateFrames` 递增）；更新 `TestUnaryCleanupWaitsForAbortStatusPublish`，用阻塞日志 writer 钉住「日志被阻塞时 `cleanup` 已完成且 `StreamEnded.PublishFailures=1`、`abortWith` 尚未返回，释放日志后计数仍为 1」 |
| 文档 | `server_stream.go`/`unary_server.go` 注释、`docs/protocol.md` §12.4、`docs/design.md` §11、`docs/optimization-plan.md` §3.3、`CHANGELOG.md` `[Unreleased]`、ADR-089、本 §22；ADR-085/086/087/088 与 §18/§19/§20/§21 历史文本不改 |
| 验证 | go1.27.5（`GOTOOLCHAIN=local`）下 `gofmt -l .`、`go vet ./...`、`golangci-lint run ./...`、`go test -race -count=1 ./...`、`TestDocumentationConsistency`、`TestBenchmarkBudgets`（预算断言未放宽）；默认/夜间 `trustlab` 证据仍待版本冻结提交生成 |
| 剩余/未验证 | CI 修复沿用 `7ef4764` 及其已通过的 run `50233523619`；本次补丁提交后以新 CI run 复核。`v1.0.3` tag/Release/证据、`tools/v1.0.0` 不动；暂不打新 tag |

## 23. 评审测试缺陷修复：32 位常量溢出、32 位编译门禁与覆盖率补齐（2026-12-18）

来源：最新一轮评审提出的 T1、T2、T3，均属测试、CI 门禁与覆盖率问题，不影响库功能结论。裁决见 ADR-090；不改 Go API、线协议、选项默认值与预算断言，ADR-086/089 与 §18–§22 历史文本保留。

| 项 | 内容 |
|---|---|
| T1 keepalive 时间断言（已修，复验通过） | `5b9fe61` 已把 `TestKeepaliveStampsAreElapsedDurations` 的上界从固定 `time.Minute` 改为 `clock.start` 前后的 `time.Since(keepaliveEpoch)`，避免 `t.Parallel()` 在长进程后续轮次失败；本次复核未再改断言，`go test -count=5 -shuffle=on -run '^TestKeepaliveStampsAreElapsedDurations$' .` 通过 |
| T2 32 位常量溢出（已修） | `size_test.go` 的 `WithStreamMaxBytes(2 << 30)` 在 32 位 `int` 溢出，`GOARCH=386 go vet .` 报 `cannot use 2 << 30 ... (overflows)`。`TestMountWarnsAboutUnboundedMemoryBudget` 的 byte-only 子项改为 `1 << 30`（1 GiB）并保留 `WithMaxConcurrentCalls(4)`：4 GiB 上界仍超过 `memoryBudgetWarnBytes`，无需 build tag 或按 `IntSize` 分支，所有架构均编译并保留该测试意图 |
| CI 32 位编译门禁（已加） | `.github/workflows/ci.yml` 的 `build` job 新增 `CGO_ENABLED=0 GOARCH=386 go vet .`：`go vet` 编译包与测试但不执行 386 测试二进制；`CGO_ENABLED=0` 使 ubuntu-latest 无需 32 位 gcc/libc；既有 amd64 build/vet、test、lint、vuln、tools、examples job 不变 |
| T3 覆盖率与注释（已补） | 客户端 `client_stream.go` 的 `keepaliveIdle`/`keepaliveIdleExpired` 注释明确「设计上不会被调用（never called by design）」，保持空实现与 `keepalivePeer` 接口。新增 `TestTransportShutdownWaitsForPendingSetup`（pending 预约使无 deadline 的 `Shutdown` 等待，`abandon` 后走 `FlushTimeout` 并正常返回）、`TestTransportShutdownHonorsContextWhilePending`（已取消与 50ms 超时 ctx，覆盖 `flushShutdown` 早退与 `FlushWithContext`）、`TestTransportShutdownWithClosedConnection`（连接已关闭时跳过 flush）、`TestMapPublishError`（`ErrMaxPayload`、`ErrHeadersNotSupported`、`ErrConnectionClosed`、`ErrConnectionDraining` 与兜底分支的 code/message/cause） |
| 覆盖结果（amd64） | `go test -coverprofile`：`Transport.Shutdown` 41.7% → 83.3%、`flushShutdown` 66.7% → 100%、`mapPublishError` 40% → 100%；`Shutdown` 剩余未覆盖仅为 `ctx.Done` 与 `drained` 同时完成的等价分支（成功与 ctx 错误两条主路径均已覆盖）。客户端 `keepaliveIdle`/`keepaliveIdleExpired` 仍为 0%，为空实现且注释说明设计上不会调用 |
| 文档 | `client_stream.go` 注释、`.github/workflows/ci.yml` 注释与步骤、`size_test.go`、`transport_close_test.go`、`unary_publish_test.go`、`CHANGELOG.md` `[Unreleased]`、ADR-090、本 §23；`v1.0.3` 的 tag/Release/历史证据与历史文档文本不改 |
| 验证 | go1.27.5 下 `gofmt -l .`、`go vet ./...`、`golangci-lint run ./...`、`go test -race -count=1 ./...`、`TestDocumentationConsistency`、`TestBenchmarkBudgets`（预算断言未放宽）；`CGO_ENABLED=0 GOARCH=386 go vet .`（Windows 与 WSL）；默认/夜间 `trustlab` 证据仍待版本冻结提交生成 |
| 剩余/未验证 | CI 新 run 待推送后复核；`Shutdown` 的「ctx 与 drain 同时完成」等价竞态分支未单测；已知限制不变（`Shutdown` 不排空、C6、P1-01、无调用方身份、资源上界默认关闭）；`tools/v1.0.0` 不动，暂不打新 tag |

## 24. 每消息分配小清理与窗口调优文档：解 reader、帧流编码缓冲、栈上解析帧（2026-12-21）

来源：对 2/3 优化方向的评估复核——不改协议、不改 API、不改默认窗口的前提下的配置/文档优化与三项内部小优化。裁决见 ADR-094；不改 Go API、线协议、选项默认值与 `WithWindow(16)`，ADR-069 旧文不改（由 ADR-094 标注 supersede 范围）。

| 项 | 内容 |
|---|---|
| 解 reader 复用（已改） | `message.go` 新增 `unmarshalReaderPool` 与 `acquireUnmarshalReader`/`releaseUnmarshalReader`（归还前 `Reset(nil)`）；`clientStream.unmarshalMessage`、`serverStream.unmarshalMessage`、`unaryCall.decodeResponse`、`serverUnaryCall.Receive` 四处 `Codec.UnmarshalRead` 改用池化 `*bytes.Reader`。依据 `connect.Codec` 契约：`src` 仅在调用期间有效，codec 返回后不得保留或使用。每消息省 1 alloc/48 B |
| 帧流编码缓冲复用（已改） | `clientStream.Send` 与 `serverStream.Send` 取 `encodeBufferPool` 并 `defer releaseEncodeBuffer`，`encode`/`marshalMessage` 改走 `encodeMessageInto`；`message.go` 池注释更新。依据：两端 `Send` 同步等待 ready/credit 后立即 `PublishMsg`，nats.go `publish` 返回前已把 header/payload 拷进写缓冲；客户端 outbox 两处 append 均只带 `frame`，`outboundFrame` 的未使用 `payload` 字段已删除并在类型注释写明 outbox 只排控制帧、不得存放池化缓冲，`flushOutboxLocked` 传 `nil`。每消息省 1 alloc/112 B |
| 栈上解析帧（已改） | `wire.go` 新增 `parseFrameInto`，`client_stream.go`/`server_stream.go`/`server_dispatch.go` 生产入站路径改用栈上 `var inbound frame`（避免变量名与类型名同名）；`parseFrame` 保留为包装供测试/基准使用 |
| 不做项 | 自定义 `sliceReader`：传进 `io.Reader` 接口仍逃逸（`-gcflags=-m` `moved to heap`），仅 48→24 B 不减 alloc，且多一类型；预分配出站 header map：微基准 2 键 79.55 vs 79.30 ns（均 79 B/6 allocs）、4 键 55.71 vs 55.84 ns（均 64 B/4 allocs），零收益；每流复用 header map 维持 ADR-063 否决；`sync.Pool` 复用 `*frame` 不做（栈帧已消除分配）；默认窗口不改、无自动窗口；库不做透明合批（每个 `Send` 是消息边界，涉及序号/credit/压缩/`MessageStats`/逐消息错误语义） |
| 窗口评估（文档已改） | 默认 `defaultWindow=16` 冻结：实测 1 约 20.5–21.2k msgs/s、16 约 192–201k、64 约 320–333k、0 约 615–632k（1000 条/调用）；16 避开窗口 1 的约 10 倍悬崖且保持默认每流上界（NATS 默认 1 MiB 时 16 MiB，改 64 为 64 MiB）。`docs/production-deployment.md` 新增 §5.1：接收侧按方向配置、64 的重算预算公式、`WithWindow(0)` 仅可信内网且必须配 `WithStreamMaxBytes`、慢消费者 `DataLoss`、应用层 repeated/批量一元合批优先；`docs/design.md` §8.5 增加交叉引用；`transport_bench_test.go` 修正「window 1 是默认」的过期注释 |
| 基准（WSL2 linux/amd64，Go 1.27.5，nats.go v1.56.0，`taskset -c 0-3`，进程内 NATS，`-count=3`） | `BenchmarkUnary` 52 / 4,960–4,963 B → **50 / 4,869–4,876 B**（约 -4%）；`BenchmarkBidiPingPong` 42 / 2,548–2,550 B → **34 / 2,136–2,137 B**（`taskset` 下 41–42/2,531–2,535 → 33–34/2,117–2,120，约 -3%；33/34 随 GOMAXPROCS 变化，预算按上限取 34）；`BenchmarkBidiOpen` 140 / 13,411–13,416 B → **130 / 12,898–12,912 B**（约 -3%）；`BenchmarkServerStreamWindow/window=16` 18,409–18,413 / 约 1.56 MB → **14,278–14,284 / 约 1.35 MB**（-22% 对象、-14% 字节；约 5.02–5.18ms → 4.85–5.00ms，-3%）；`BenchmarkParseFrame` 保持 1 alloc/48 B（包装本身）；`ns/op` 受噪声影响只作记录，分配数为确定值 |
| 预算（已收紧） | `bench_budget_test.go`：`BenchmarkUnary` 52/5000 → **50/4920**，`BenchmarkBidiPingPong` 42/2570 → **34/2170**；`BenchmarkParseFrame` 1/48 不变 |
| 测试（新增/复用） | 新增 `TestReleaseUnmarshalReaderResets`（`message_pool_test.go`，钉住归还后清空）；复用既有流式/一元/压缩/竞态用例；临时原型通过 `go test -short` 与 `go test -race -short`，本树全量 `go test -count=1 ./...`、`go test -race -count=1 ./...`、`TestDocumentationConsistency`、`TestBenchmarkBudgets` 均通过（见验证行） |
| 文档 | `message.go` 注释、`wire.go`、`docs/production-deployment.md` §5.1、`docs/design.md` §8.5、`docs/optimization-plan.md` §3.2、`docs/decisions.md` ADR-094 与状态范围、`CHANGELOG.md` `[Unreleased]`、本 §24；ADR-060/063/067/069 历史文本不改 |
| 验证 | 见下方「验证结果」；默认/夜间 `trustlab` 证据仍待版本冻结提交生成；上游 nats.go `readMIMEHeader`/`DecodeHeadersMsg` 不在本仓库范围，需单独向上游提交 |
| 剩余/未验证 | `v1.0.3` tag/Release/历史证据与 `tools/v1.0.0` 不动，暂不打新 tag；CI 新 run 待推送后复核；不触 `drpc-nats` 等相邻目录 |

### 验证结果

- WSL2 Go 1.27.5：`go test -mod=readonly -count=1 ./...` 通过；`go test -mod=readonly -race -count=1 ./...` 通过；`go vet -mod=readonly ./...` 与 `CGO_ENABLED=0 GOARCH=386 go vet .` 通过；`TestDocumentationConsistency` 通过；改动文件按 LF 规范化后 `gofmt -l` 无输出（仓库原有 CRLF 文件不计）。
- `TestBenchmarkBudgets`：`BenchmarkParseFrame` 1 allocs/op、48 B/op；`BenchmarkUnary` 50 allocs/op、4,870–4,875 B/op；`BenchmarkBidiPingPong` 34 allocs/op、2,136–2,137 B/op（连续 3 次），均在新预算 1/48、50/4920、34/2170 内。

## 25. 服务端流清理兜底与日志 Handler panic 边界隔离（2026-12-22）

来源：核实“服务端 Streaming Logger Panic 清理缺口”审查结论。原 `serverStream.run()` 只有 `defer s.service.finish(s)`，`cleanup()` 仅由正常路径的 `finalize` 调用；自定义 `slog.Handler` 在 `callServer()` 的 `logPanic` 路径再次 panic 时会逃出 `run()`，跳过 `finalize`/`cleanup` 并终止进程。裁决见 ADR-095；不改线协议、Go API、选项默认值或指标。

| 项 | 内容 |
|---|---|
| 清理兜底（已改） | `serverStream.run()` 在 `defer s.service.finish(s)` 后增加无条件 `defer s.cleanup()`；LIFO 下先清理后 finish，`cleanupOnce` 幂等，正常路径仍由 `finalize` 清理。删除 `poolRoutes` 路由、注销 keepalive、取消调用 ctx；`finish` 移除活跃流并释放并发名额 |
| 日志边界（已改） | `log.go` 新增 `options.logWarn`/`options.logError`，在 `logger.Warn/Error` 调用处 `defer recover()` 自定义 `slog.Handler` 的 panic 并丢弃该条记录；`log.go` 8 个日志 helper、`connectnats.go` 4 处构造期 WARN、`server_dispatch.go` `reject` 与 `unary_server.go` `rejectUnary` 丢弃 WARN 全部改走 helper，库内不再直接调用 `logger.Warn/Error` |
| 行为 | handler panic 仍返回固定 `Internal` / `"panic in server"`，panic 值不上线；四类 StreamType 在日志 Handler panic 时仍完成清理且进程不崩；正常日志记录不变；指标回调 panic 隔离与既有测试不变 |
| 测试（新增） | `server_panic_test.go`：`TestServerHandlerPanicCleansUpAllStreamTypes`（四类 StreamType、正常 logger，断言客户端 `Internal`/`panic in server` 及 `streams`/`unaryLive`/`cancelRoutes`/`poolRoutes`/keepalive/`sem`/`SubscriptionCount` 释放）、`TestLoggerHandlerPanicDoesNotSkipServerCleanup`（四类 StreamType + 每次 `Handle` 都 panic 的 handler）、`TestLogHelpersContainHandlerPanic`（Warn/Error 两级） |
| 文档 | `CHANGELOG.md` `[Unreleased]` 修复与证据、ADR-095 与状态范围、`docs/design.md` §6.4/日志段、`docs/stream-lifecycle.md` §4/§5、`docs/production-deployment.md` §10、本 §25；ADR-001~094 历史文本不改 |
| 验证（WSL2 linux/amd64，Go 1.27.5，`GOPROXY=off`） | 改动 Go 文件转 LF 后 `gofmt -l` 无输出；`go vet -mod=readonly ./...`、`CGO_ENABLED=0 GOARCH=386 go vet .` 通过；`TestDocumentationConsistency`、`TestBenchmarkBudgets` 与新增 panic/log 用例通过；`go test -mod=readonly -count=1 .` 通过；`go test -mod=readonly -race -count=1 .` 通过 |
| 剩余/未验证 | 不 commit/push；CI 新 run 待推送后复核；默认/夜间 `trustlab` 证据待版本冻结提交生成 |

## 26. 1.1.0 收口与验证：共享池丢弃的爆炸半径与隔离回归（2026-12-22）

来源：按 ChatGPT 架构评审的 1.1.0「收口与验证」优先级，先补共享池 `Dropped`/`abortStreams` 在断连/慢消费者/消息丢失边界上的回归。仅新增测试与同步文档，不改生产代码、Go API、线协议或选项默认值；不新增 ADR（ADR-001 ~ ADR-095 不变）。

| 项 | 内容 |
|---|---|
| 客户端爆炸半径（新增） | `pool_test.go` 的 `TestTransportPoolDropEndsEveryInflightCall`：同一 `Transport` 上 3 条在飞 bidi 流 + 1 个在飞单消息一元调用，调用 `transport.abortStreams(DataLoss)` 后全部以 `DataLoss` 结束、全部 handler 观察到取消、`transport.streams` 与 `Service` 的 `streams`/`cancelRoutes`/`poolRoutes` 清理归零，`poolClosed` 仍为 false，之后新调用仍返回成功 |
| 客户端隔离（新增） | `TestTransportPoolDropIsIsolatedToTransport`：独立 NATS 连接上的第二个 `Transport` 在第一个 `Transport` 被丢弃后，其已建立的在飞流仍按正常 end 以 `io.EOF` 完成 |
| 服务端爆炸半径（新增） | `server_pool_test.go` 的 `TestServicePoolDropEndsEveryInflightFrameStream`：同一 `Service` 上在飞 bidi、服务端流、客户端流各一条，`service.abortStreams(DataLoss)` 后全部以 `DataLoss` 结束并取消 handler，帧流注册表清空；不经请求池的一元调用不受影响，放开后成功返回；`poolClosed` 仍为 false，之后新调用成功 |
| 服务端隔离（新增） | `TestServicePoolDropIsIsolatedToService`：独立连接/独立 `Service` 上的在飞流不受第一个 `Service` 请求池丢弃影响，放开后正常以 `io.EOF` 完成 |
| 测试边界说明 | 两处丢弃入口直接调用 `runPool` 使用 `abortStreams` 的分支（沿用既有测试理由：nats.go 无法确定性地强制池 channel 溢出）；`nextPoolDrop` 去重由 `TestNextPoolDrop` 覆盖，客户端 `runPool` 接线与只中止一次由 `TestTransportRunPoolAbortsCallsOnNewDropOnce` 覆盖，单流继续接受新调用由 `TestTransportPoolDropKeepsAcceptingCalls`/`TestServicePoolDropKeepsAcceptingCalls` 覆盖，真实每流队列溢出由 `TestTransportPoolOverflowIsIsolated` 覆盖。服务端 `runPool` 直接读 `Dropped` 并调用 `abortStreams` 的接线尚无独立 fake 用例，保留为后续验证项 |
| 文档 | `CHANGELOG.md` `[Unreleased]` 证据、`docs/observability.md` §8、`docs/stream-lifecycle.md` §5 测试地图、`docs/production-deployment.md` §7 容量按连接共享、本 §26；既有 §1–§25 与 ADR-001~095 历史文本不改 |
| 验证（WSL2 linux/amd64，Go 1.27.5，`GOPROXY=off`） | 改动文件保持 LF 且 `gofmt -l .` 无输出；`go vet -mod=readonly ./...` 与 `CGO_ENABLED=0 GOARCH=386 go vet -mod=readonly .` 通过；新增 4 个用例 `-race -count=10` 通过；`TestDocumentationConsistency`、`TestBenchmarkBudgets` 通过；`go test -mod=readonly -count=1 .`（14.689s）与 `go test -mod=readonly -race -count=1 .`（13.559s）通过 |
| 剩余/未验证 | 不 commit/push；CI 新 run 待推送后复核；本轮未改动 ACL/Leaf/集群真实接线、并发终止矩阵扩展或慢消费者尾延迟验证，仍为后续 1.1.0 收口候选；默认/夜间 `trustlab` 证据待版本冻结提交生成 |

## 27. 1.1.0 收口与验证（续）：规模化资源、并发终止、服务端池接线与 ACL/Leaf/集群实测（2026-12-22）

来源：继续按 1.1.0「收口与验证」清单补齐 §26 留下的验证缺口。仅新增测试与同步文档，不改生产代码、Go API、线协议或选项默认值；不新增 ADR（ADR-001 ~ ADR-095 与 `docs/decisions.md` 不变）。

| 验收项 | 内容 |
|---|---|
| #2 并发、取消、Deadline、Shutdown | 新增 `termination_stress_test.go` 的 `TestConcurrentTerminationCausesStress`：四流型各 3 轮，在调用建立后并发触发调用方取消、`Service.Shutdown`、`Transport.Close` 与客户端连接关闭，最后一轮使用 150ms 本地 timeout 并与 `Shutdown` 对撞。断言调用方终止码落在该组允许集合（取消/不可用/Deadline）、帧流第二次 `Receive` 返回相同 code、双端 `StreamStarted`/`StreamEnded` 各恰好一次且 code 与调用方一致、handler 停止、随后再次 `Shutdown`/`Close` 幂等且注册表与订阅清空 |
| #3 大量短 Unary | `unary_goroutine_test.go` 新增 `TestShortUnaryBurstRetiresResources`：32 worker × 100 次带可取消/超时 ctx 的短一元调用（每条都走 AfterFunc 路径），全部成功后服务端 `streams`/`cancelRoutes`/`unaryLive` 与客户端 `routes`/`streams` 归零，goroutine 数回落到基线 +4 内，存活堆增量 ≤8 MiB；既有 `BenchmarkUnary` 预算 50 allocs/4920 B 不变，实测 50 allocs/4869 B |
| #4 并发 Streaming | 新增 `stream_scale_test.go` 的 `TestConcurrentStreamsBoundWindowGoroutinesAndRetire`：64 条并发 bidi 流、`WithWindow(4)`，handler 尝试每流发 8 条而客户端不读，断言服务端总共只能完成 `64×4` 条发送（其余阻塞等 credit，静止 50ms 后不再增长）；在飞 goroutine 增量上限 `5N+N/4`，存活堆增长上限 `N×128 KiB`；全部关闭后注册表归零、goroutine 回落基线 +4 内、堆增量 ≤8 MiB |
| #5 断连、慢消费者、消息丢失 | `server_pool_test.go` 新增 `TestServiceRunPoolAbortsCallsOnNewDrop`：构造仅含 `streams`/`poolFrames`/`poolGone` 等字段的探针 `Service` 并注入真实服务上的在飞流，用 fake `Dropped` 计数递增驱动真实 `runPool` 分支，验证 `abortStreams` 被接线调用、流以 `DataLoss` 结束、handler 收到取消、真实 `Service` 注册表清理、真实与探针 `poolClosed` 均保持 false，且之后新一元调用成功；补上 §26「服务端 `runPool` 读取 `Dropped` 的接线无独立 fake 用例」的缺口。慢消费者尾延迟仍只有本机合成证据 |
| #6 ACL、Leaf、集群 | `leaf_test.go` 新增 `TestLeafNodeCarriesACLPermissions`：真实 hub 与 leaf 进程内连接，hub 上按 `APP` 账号配置收窄的 service/client 用户与 leaf 用户，客户端仅通过 leaf 连接；四流型与取消全部成功，两端 `ErrorHandler` 零权限告警。另在本机 WSL2 用三节点 `nats-server` v2.15.3（route 全互连、`max_subscriptions: 64`）设置 `CONNECTNATS_CLUSTER_URL`/`CONNECTNATS_REQUIRE_CLUSTER=1` 实跑 `TestClusterEndpoints`、`TestClusterPoolCrossNodeUnary`、`TestClusterPoolLowSubscriptionLimit`、`TestClusterPoolFootprintAcrossNodes` 全部通过 |
| #1 生命周期与 Panic 清理 | 维持既有 ADR-091~095 与 `server_panic_test.go`/`client_panic_test.go`/`metrics_panic_test.go`/`shutdown_residue_test.go` 覆盖；C6 仍作为 1.0 后候选，不主动重构 |
| 文档 | `CHANGELOG.md` `[Unreleased]` 证据、`docs/stream-lifecycle.md` §5 测试地图、`docs/observability.md` §8、`docs/production-deployment.md` §2/§12、本 §27；§26 历史文本保留，仅在此标注其服务端接线缺口已关闭 |
| 验证（WSL2 linux/amd64，Go 1.27.5，`GOPROXY=off`） | 改动文件 LF 且 `gofmt -l .` 无输出；`go vet -mod=readonly ./...` 与 `CGO_ENABLED=0 GOARCH=386 go vet -mod=readonly .` 通过；新增 5 个用例 `-race -count=3` 通过；`TestDocumentationConsistency` 与 `TestBenchmarkBudgets`（ParseFrame 1/48 B、Unary 50/4869 B、Bidi 34/2136 B）通过；`go test -mod=readonly -count=1 .`（15.938s）与 `go test -mod=readonly -race -count=1 .`（13.830s）通过；本地三节点集群 4 个 `TestCluster*` 通过（1.423s） |
| 剩余/未验证 | 不 commit/push；CI/nightly 新 run 待推送后复核；本地三节点集群为同机单 host，跨机器 route/leaf、真实部署的 ACL+集群组合、NATS 间网络分区、跨机器慢消费者尾延迟仍未验证；默认/夜间 `trustlab` 证据待版本冻结提交生成 |

## 28. 评审遗留收口：带 deadline 的分配预算、outbox 字段清理与低覆盖分支（2026-12-23）

来源：最新评审「四、遗留与建议」。仅新增测试/基准与同步文档，不改生产行为、Go API、线协议或选项默认值；不新增 ADR（ADR-001 ~ ADR-095 与 `docs/decisions.md` 不变）。

| 项 | 内容 |
|---|---|
| 带 deadline 的分配预算（已补） | `transport_bench_test.go` 新增 `BenchmarkUnaryDeadline`：每次循环 `context.WithTimeout(..., time.Minute)` 后发起一元调用并 `cancel()`，覆盖可取消调用注册的 context watcher（ADR-091）。`bench_budget_test.go` 将其纳入 `TestBenchmarkBudgets`，预算 **65 allocs / 5,976 B**；本机 linux/amd64 实测 65 allocs/op、5,937–5,939 B/op（`-count=3`），预算字节留约 37 B 余量 |
| `outboundFrame.payload` 死字段（已删） | 提交 `bd5c694`：删除 `outboundFrame.payload`，`flushOutboxLocked` 固定以 `nil` 调用 `publishLocked`；类型注释明确 outbox 只排控制帧、不得存放池化编码缓冲。三处入站解析的 `var frame frame` 改名 `inbound`，消除与类型同名。`CHANGELOG.md` 与 §24 记录同步（ADR-069/094 历史文本不改） |
| 低覆盖分支（新增针对用例） | `server_boundary_test.go` 新增 `TestServerStreamReceiveSingleRequestEdges`（已检查返回 `io.EOF`、零消息返回 `Unimplemented`、第二次读取的 ctx 错误原样返回）；`unary_publish_test.go` 新增 `TestUnaryFinishSendPublishesPendingAbort`（`finishSend` 接管并发 `abortWith` 留下的 `abortPending`、发布失败计数与 WARN）；`log_test.go` 新增 `TestLogHelpersIgnoreNilOptionsAndLogger`；`metrics_test.go` 新增 `TestSaturateIntClamps`（64 位仅走直通，钳位分支在 32 位二进制可达） |
| 覆盖结果（amd64，`go test -coverprofile`） | `finishSend` 64.3% → **100%**；`logWarn`/`logError` 80% → **100%**；`serverStream.Receive` 57.1% → **85.7%**；总计 91.5% → **92.0%**。`saturateInt` 保持 60%（64 位钳位分支不可达）；`acquireEncodeBuffer` 保持 75%（类型断言失败分支文档标明不可达）；客户端 `keepaliveIdle`/`keepaliveIdleExpired` 保持 0%（设计上不会被调用，注释已说明） |
| 仍维持文档的限制 | `Shutdown` 立即中止而非排空、关停/清理路径的既有锁内发布等待与日志边界、无调用方身份、`WithMaxConcurrentCalls`/`WithStreamMaxBytes` 等资源上界默认关闭——均为既有已文档设计选择，本轮不改生产代码 |
| 文档 | `CHANGELOG.md` `[Unreleased]` 性能与内部段、证据列表；本 §28 与 §24 滚动记录；ADR-001~095 历史文本不改 |
| 验证（WSL2 linux/amd64，Go 1.27.5，`GOPROXY=off`） | 改动文件保持 LF 且 `gofmt -l .` 无输出；`go vet -mod=readonly ./...` 与 `CGO_ENABLED=0 GOARCH=386 go vet -mod=readonly .` 通过；新增 4 个用例与 `TestBenchmarkBudgets -count=3`（ParseFrame 1/48 B、Unary 50/~4,870 B、UnaryDeadline 65/5,937–5,939 B、Bidi 34/~2,137 B）通过；`go test -mod=readonly -count=1 .`（17.374s，含 `TestDocumentationConsistency`）与 `go test -mod=readonly -race -count=1 .`（14.288s）通过 |
| 剩余/未验证 | 不新增 ADR；`drpc-nats` 既有提交 `2e3d71e` 仍未推送；`connectnats-go` 两笔提交 `bd5c694`、`a1f030f` 已推送到 `origin/main`；CI/nightly 新 run 与默认 `trustlab` 证据仍待推送后复核/版本冻结提交生成（后续见 §29） |

## 29. 1.1.0 发布前准备：版本号、日期、发布说明与流程关口（2026-12-25）

来源：评审结论「可以发 1.1.0，没有发现技术上的阻断项」，按作者发布流程（`docs/v1.0-release-checklist.md` §3.1 与 ADR-049）先定版本号/日期、更新发布说明与安全策略、做冻结提交并重跑证据；**本提交只做发布前文档与流程准备，不在本轮打 tag**。不修改 `docs/decisions.md`（不新增 ADR，ADR-001 ~ ADR-095 历史文本不动）、不改线协议 v1、Go API、选项默认值或 CI 门禁，不改 `v1.0.3`、`tools/v1.0.0` 的既有记录。合并 PR #10 后的 `bc45624` 是本次准备的基线；工作区 `.github/workflows/ci.yml` 的差异经 `git diff --ignore-cr-at-eol` 确认只是 CRLF 行尾噪声，已还原为 LF（不提交任何内容变化）。

| 项 | 内容 |
|---|---|
| 版本与日期 | `v1.1.0`（2026-12-25）：唯一公开 API 变化为新增 `StreamMetrics.PublishFailures`，按 SemVer 为兼容次版本；不是补丁版，也不需要 `2.0.0`；`tools/v1.0.0` 保持不动、不新增 tools tag |
| `CHANGELOG.md` | `[Unreleased]` 改为 `[1.1.0] - 2026-12-25`；把「兼容性说明」前置并先列两处使用方可观察的变化与 Go 安全建议：**ADR-091** 一元调用随调用方 ctx 结束自动清理（`BenchmarkUnaryDeadline` 预算 65 allocs / 5,976 B 对比 `BenchmarkUnary` 50 allocs / 4,920 B；ADR-091 单独量到的 watcher 成本约 +3 allocs / +142 B）；**ADR-092** 连接永久关闭时服务端取消仍在运行的一元 handler ctx；`go 1.27.0–1.27.4` 带 GO-2026-7037/7038/7039/7049/7051/7052，强烈建议下游 1.27.5+；证据行改为「在 `v1.1.0` 冻结提交上重跑，锚点见发布清单 §10」 |
| `README.md` | 状态块更新为 `1.1.0（已发布，2026-12-25）`，标明兼容次版本、唯一新增字段、ADR-091/092 行为变化与 Go 1.27.5+ 建议；快速开始改为 `go get github.com/chenjpu/connectnats@v1.1.0`；文档表更新发布清单说明 |
| `SECURITY.md` | 支持范围明确当前最新 minor 线为 **1.1.x**（`v1.1.0` 2026-12-25；1.0.x 以 `v1.0.3` 收尾），旧分支不承诺回补；供应链段补「下游可用 1.27.0–1.27.4 编译但带上述 6 个标准库漏洞，强烈建议 1.27.5+」 |
| 发布清单与配套文档 | `docs/v1.0-release-checklist.md` 新增 §10（1.1.0 兼容次版本：变更、兼容性、证据/tag/发布后验证/回滚的待办占位与执行记录占位），§2 标注 1.0.0 旧锚点、当前 1.1.0 锚点见 §10；`docs/README.md` 顶部补 `v1.1.0`；`docs/optimization-plan.md` §3.3 版本号由「待定」改为 `v1.1.0`；`docs/dev-environment.md` 分配预算说明补第四条 `UnaryDeadline` 与 ADR-094 后的 `Unary` 50/4920 B、`BidiPingPong` 34/2170 B |
| 台账同步 | §18 的「新版本 tag/Release 待确认」与 §28 的后续状态指向本节；§26/§27 等历史文本不改 |
| 验证（WSL2 linux/amd64，Go 1.27.5，`GOPROXY=off`） | 改动文件保持 LF 且 `gofmt -l .` 无输出；`go build -mod=readonly ./...`、`go vet -mod=readonly ./...`、`CGO_ENABLED=0 GOARCH=386 go vet -mod=readonly .` 通过；`CGO_ENABLED=0 GOARCH=386 go test -mod=readonly -count=1 .`（11.745s）通过；`golangci-lint run ./...` 0 issues；`tools/` 与 `example/` 的 gofmt/build/vet/test/lint 全部通过；加入本节后在最终文档树重跑 `go test -mod=readonly -count=1 .`（17.888s，含 `TestDocumentationConsistency` 与 `TestBenchmarkBudgets`）与 `go test -mod=readonly -race -count=1 .`（14.511s）均通过 |
| 仍待外部/后续完成 | 冻结提交上的 `trustlab check`、默认与夜间 `run`、两份 `verify`、`score -max-rate 0`，以及冻结提交上的 `ci` 与 `nightly`（`workflow_dispatch`）run；全绿后打签名 tag `v1.1.0`、创建 Release，并在干净 `GOMODCACHE` 下用 Go 1.27.0–1.27.5 做消费与 `govulncheck` 验证。本环境未验证真实 Go 1.27.0、`govulncheck` 漏洞库访问、PGP 签名、跨机器/分区拓扑与 1h 以上 soak；评审方报告的 453 tests/1.27.1/1.27.5 等结果仅作外部输入，不替代冻结提交证据（以上待办已在 §30 完成） |

## 30. 1.1.0 发布证据锚点与消费验证（2026-12-25，tag 之后的文档提交）

来源：§29 的发布前准备完成冻结提交 `7ff57784c0860d05745cda059ecadabc3d72fe50` 后，按 `docs/v1.0-release-checklist.md` §3.1 与 ADR-049 在冻结树上补齐证据、打签名 tag、创建 Release 并做发布后消费验证；本节只记录锚点，不改被 tag 的源码树、线协议 v1、Go API、选项默认值、`docs/decisions.md`（仍为 ADR-001 ~ ADR-095）或任何 CI 门禁。

| 项 | 内容 |
|---|---|
| 冻结提交与 tag | `7ff57784c0860d05745cda059ecadabc3d72fe50`（文档提交 `7ff5778`）；签名 tag `v1.1.0` 对象 `85fb21258e80fd3fa8be9d22b637835006d63ad6`（RSA key `3307FBCB216AE5B3590DA64277C7D345C0554C60`，`git tag -v` Good signature）；`v1.0.3` 与 `tools/v1.0.0` 未动 |
| `trustlab` 规格重定位 | `server_stream.go` 的 `finished` 守卫使默认/夜间各两条变异目标过期；按当前代码把 `stream-abort-guard` 与 `state-peer-cancel-not-aborted` 重定位到 `if s.finished || s.endSent || s.terminating != nil` / `if !s.finished && s.terminating == nil && !s.endSent`（`trustlab` 仓库 `2d8a7cd`）。重定位后 `trustlab check` 默认 `35 gate(s), 49 mutation(s), 33 claim(s) OK`、夜间 `8 gate(s), 8 mutation(s), 8 claim(s) OK` |
| 默认 `trustlab` 证据 | 目录 `20261225T110723Z-7ff57784c086`：34 gate + 1 observation 通过、33/33 claims、49/49 变异 killed、escape `0.0000`；`verify` 通过（84 份日志摘要匹配，源码锚点 `sha256:8bb91ad46e5f7dd9cd15c84b680e75269456dd3991313bcf579a99bf25fc6444`），`score -max-rate 0` exit 0 |
| 夜间 `trustlab` 证据 | 目录 `20261225T113219Z-7ff57784c086`：8/8 gate、8/8 claim、8/8 变异 killed、escape `0.0000`；`verify` 通过（16 份日志摘要匹配，源码锚点同上，规格 `sha256:4403d0adbbda4c608a597e114913e0a736c9a5e451736060922a8086e1a1f332`），`score -max-rate 0` exit 0（汇总表最新两行均为该冻结提交 `49/49` 与 `8/8`）。证据文件提交在 `trustlab` 仓库 `011e98c` |
| CI / nightly | `ci` run `51775161816`（`push`，`7ff5778`）6/6 jobs success（`build`/`test`/`lint`/`vuln`/`tools`/`examples`）；`nightly` run `51775321569`（`workflow_dispatch`，`soak_duration=1h`，`7ff5778`）`cluster`（11:07:54→11:09:13）、`wan`（11:08:05→11:09:00）、`soak`（11:07:54→12:09:03 UTC）全部 success；此前在 `bc45624` 上排队的定时 nightly `51772074519` 被本次 `concurrency` 取消，不是证据 |
| Release | GitHub Release `497287473`：https://github.com/chenjpu/connectnats/releases/tag/v1.1.0（非 draft、非 prerelease） |
| 干净缓存消费验证 | 独立临时目录与全新 `GOMODCACHE`/`GOCACHE`：`go get github.com/chenjpu/connectnats@v1.1.0` 成功（经默认代理与校验和库下载依赖），`go list -m` 解析为 `v1.1.0`；空导入主程序在真实 Go **1.27.0、1.27.1、1.27.2、1.27.3、1.27.4、1.27.5**（`GOTOOLCHAIN=goX`，`go version` 逐一确认）下 `go build -mod=readonly` 全部通过；`govulncheck ./...` 在 Go 1.27.5 下 `No vulnerabilities found.`（exit 0），在 Go 1.27.4 下 exit 3（`GO-2026-7052` 命中 `net/http/internal/http2@go1.27.4` 的受影响调用路径，另有 5 个导入包漏洞未调用），与「可用 1.27.0–1.27.4 编译但强烈建议 1.27.5+」一致 |
| 锚点文档树验证 | 本节与发布清单 §10 更新后保持 LF；`gofmt -l .` 无输出；`go test -mod=readonly -count=1 -run '^TestDocumentationConsistency$' .` 通过（本提交仅文档，不重跑冻结树证据） |
| 仍未验证 | 真实跨机器 route/leaf 拓扑、真实跨机 WAN 与 NATS 间网络分区、跨机慢消费者尾延迟、长于 1h 的 soak 仍未验证；已知限制（`Shutdown` 不排空、C6、P1-01、无调用方身份、资源上界默认关闭）不变 |