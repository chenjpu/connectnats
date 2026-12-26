# 流状态不变量

| 项目 | 内容 |
|---|---|
| 状态 | 当前（P18-H，2026-12-08） |
| 对象 | `client_stream.go` 与 `server_stream.go` 中由各自 `mu` 保护的布尔、计数与队列字段 |
| 执行 | `invariants_test.go`；`trustlab` 门禁 `state-invariants`，claim `C25` |
| 关系 | `protocol.md` 规定「某个状态接受哪些帧」；本文规定「合法状态之间必须成立的等式与蕴含」；`stream-lifecycle.md` 规定终止原因与清理顺序 |

## 1. 为什么需要这一层

行为测试证明「给定序列能走通」，证明不了「不可能的组合不会出现」。两端的终止路径都收敛到少数几个写点，但每个写点各自决定清不清队列、动不动窗口、置不置 `peerEnded`；一次调换两行的顺序就可能让某个组合短暂成立，而现有行为用例恰好不会在那个交错上采样。

本文的不变量是**锁内快照之间的等式与蕴含**：只要采样持锁，任何可达状态都必须满足；不被满足的点只有一个原因——实现让一个不该成立的状态成立了。它们不替代规格，也不描述「应该发生什么」，只负责把状态机钉在一个可检查的集合里。

为什么不做成 `state` 枚举：`ready && sendClosed && !terminal`（已握手、请求已半关闭、仍在收响应）与 `opened && !ready && sendClosed`（open 已发、ready 未到、已排队 close-send）都是正常状态，布尔格本身合法；枚举会把合法格压成非法格。不变量检查的正是这种格。

## 2. 客户端（`clientStream`，全部持 `s.mu`）

| ID | 关系 | 拦住的回归 | 覆盖用例 |
|---|---|---|---|
| CI-1 | `closed ⇒ terminal` | `Close` 只置 `closed` 不置终止态，`Receive` 永远等不到唤醒 | 全部终止路径 |
| CI-2 | `peerEnded ⇒ terminal` | 只记「对端发过 end」却没进入终止态，流继续等帧 | end 前/后 ready |
| CI-3 | `cancelSent ⇒ terminal ∧ opened ∧ ready ∧ ¬peerEnded` | 未握手/未 ready/已收到 end 仍发 cancel，对端收到无主取消费 | 本地 Close、ctx 取消、opening 宽限 |
| CI-4 | `terminal ∧ ¬peerEnded ⇒ pending 为空 ∧ pendingBytes = 0` | 本地终止留着队列，`StreamEnded` 的 pending 统计与实际不符 | Close / abort / ctx 取消 |
| CI-5 | `pendingBytes == Σ len(pending[i].raw)` | 入队/出队只改一处字节计数 | 全部用例 |
| CI-6 | `(¬terminal ∨ peerEnded) ⇒ received − dequeued == len(pending)` | 出队忘了 `dequeue()`，或入队忘了 `accept()`，credit 与队列脱钩 | 全部用例 |
| CI-7 | `lastCredited ≤ dequeued ≤ received` | 告知对端的累计值超过本地已消费/已接收的数量 | 全部用例 |
| CI-8 | `responseMetaSealed ⇒ ready` | 首帧封口早于握手，把合法元数据判成迟到 | 带 msg 的用例 |
| CI-9 | `headerMaxBytes > 0 ⇒ responseMetaBytes ≤ headerMaxBytes` | 预算检查放在累加之后、或某条路径漏检，元数据可无限增长 | 元数据用例 |
| CI-10 | `cleanupPending ⇒ ¬armed` | `arm` 之后仍挂起清理请求，`cleanup` 永不执行 | 全部用例（收尾时检查） |
| CI-11 | `sendClosed ⇒ opened ∨ terminal` | `CloseSend` 在未发 open、也未终止时把自己标成已关闭 | 全部用例 |

## 3. 服务端（`serverStream`，全部持 `s.mu`）

| ID | 关系 | 拦住的回归 | 覆盖用例 |
|---|---|---|---|
| SI-1 | `received − dequeued == len(pending)`（无条件） | 服务端从不清队列，但出队忘记记账会让 credit 与队列永久分叉 | 请求排空用例 |
| SI-2 | `pendingBytes == Σ len(pending[i].raw)` | 与 CI-5 同 | 全部用例 |
| SI-3 | `lastCredited ≤ dequeued ≤ received` | 与 CI-7 同 | 全部用例 |
| SI-4 | `aborted ⇒ terminating ≠ nil` | 记了「被中止」却没有原因，`finalize` 会多发一条 end | 对端 cancel 用例 |
| SI-5 | `rxCardinalityDone ⇒ singleRequest` | 基数检查被套到流式请求上，第二次 `Receive` 直接返回 `io.EOF` | 请求排空用例 |
| SI-6 | `window > 0 ⇒ sent − consumed ≤ window` | 发送前没有等在飞额度，越过对端窗口 | 全部用例 |

## 4. 刻意不成立的关系

两条偏差是设计决定，不写成断言；改写实现前先看这里的理由。

| 编号 | 偏差 | 理由 | 影响 |
|---|---|---|---|
| D-1 | 客户端本地终止（`Close`、`abort`、ctx 取消）清空 `pending`，但**不回滚** `recv.received`/`recv.dequeued` | 流已经死了，窗口不会再被广告；回滚只会多一次无意义的写 | CI-6 在 `terminal ∧ ¬peerEnded` 时不成立；此时 `received − dequeued` 仍等于被丢弃的消息数，用例只断言队列为空，不断言这个差值 |
| D-2 | 服务端在 `timeout`、`abortWith`、`keepaliveIdleExpired` 里发 `end` 前**不**先 flush 缓冲的响应 header | 这三条路径都是以失败结束、没有消息的调用，客户端不会读 header；多一帧只会增加失败路径的复杂度 | 不存在 `endSent ⇒ headersFlushed`；`finalize` 才有「先 headers 再 end」 |

另有一条**不收紧**的宽容：`sendWindow.recordConsumed` 接受大于 `sent` 的 `Connect-Consumed`，只增不减可用窗口，不会让本地越界；把它判成 `Internal` 是协议判断，属 1.0 后的候选，不是当前不变量。

## 5. 采样与扩写

- 只在持锁时采样：`sampleClient`/`sampleServer` 各自 `mu.Lock()` 后一次取全部字段，断言在锁外做，避免把断言写进临界区。
- 断言用 `t.Errorf` 而不是 `t.Fatalf`：handler 与 reader 在库的 goroutine 上，`Fatalf` 只能从测试 goroutine 调用。
- 等待终态用 `eventually`（`flow_test.go`），不 `Sleep`；并发用例只在终态稳定后采样，避免读到过渡态。
- 新增状态字段时，先问「它与已有字段的关系是否可写成等式或蕴含」；能写就加一条 ID 并在 `trustlab` 里给它一个变异锚点，写不了就在本文的「刻意不成立」里说明理由，不允许两者都没有。
- 触发 `ensureOpen` 的用例必须先订阅 procedure subject：无人订阅时 NATS 会把 503 状态消息投到响应 inbox，客户端按 `Unavailable` 终止，ready 永远不会到。

## 6. 证据锚点

| 项 | 位置 |
|---|---|
| 用例 | `invariants_test.go`：`TestClientInvariantsAcrossTerminationPaths`（6 条终止路径）、`TestClientInvariantsUnderConcurrentTermination`（24 轮四路竞争）、`TestServerInvariantsAcrossTerminationPaths`（4 条终止路径）、`TestServerInvariantsWhenDrainingRequests`（逐次 `Receive` 采样） |
| 门禁 | `trustlab/specs/connectnats-go.json` 的 `state-invariants`，claim `C25` |
| 变异 | `state-queue-not-dequeued`（删 `recvFlow.popLocked` 的 `f.dequeue()`，两端共用一条）、`state-peer-cancel-not-aborted`（删 `peerCanceled` 的 `aborted = true`） |
| 决策 | `decisions.md` ADR-047、ADR-048 |

2026-12-08：ADR-047 `#4` 已落地（`client_stream.go` 的 `terminateLocked` 统一 `Close`/`abort`/ctx 三条本地入口）。本表的等式与断言一条未改，四条用例全绿；`handleEnd` 的 peer 路径仍保留 pending 供 `Receive` 排空，因此「`terminal ∧ ¬peerEnded ⇒ pending 空`」的适用范围不变。

2026-12-09：ADR-048 把队列、字节预算与窗口记账收进 `recvFlow`（`sendFlow` 收序号与 credit 等待）。本表的等式文字不变，只是维护点从两处变成一处：`pending`/`pendingBytes` 现在是 `recv.pending`/`recv.bytes`，`received`/`dequeued` 的提升访问不变。断言仍逐字未改，只跟了 8 行字段路径；`clearLocked` 的签名里没有回滚窗口的入口，D-1 从「约定」变成「类型不提供」。

2026-12-26：ADR-096 修复 `opening` 阶段本地取消时阻塞 `Receive` 提前 `cleanup` 的问题。修复只调整 `receiveOne` 观察终态后的尾部路由（交给 `stopInOpening` 保留宽限期），没有新增或改名状态字段与等式，CI-1…CI-11 与断言保持不变。

2026-12-26：ADR-097 在 `handleReady`/`handleHeaders` 增加终态检查，防止迟到帧在调用返回后写入 `CallInfo` 响应元数据。没有新增或改名状态字段与等式，CI-1…CI-11 与断言保持不变。

2026-12-26：ADR-098 让显式 `Transport.Close`/`Shutdown` 对 opening 流保留 §10.5 宽限期，并把池订阅保留到 `drained` 后释放；新增的是 Transport 内部 watcher，不改 `clientStream`/`serverStream` 的状态字段与等式，CI-1…CI-11 与断言保持不变。
