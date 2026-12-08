# 复杂度评审与重构计划（1.0 后）

| 项目 | 内容 |
|---|---|
| 来源 | 2026-12-08 第三方复杂度评审（按 `f7d3940` 基线用脚本近似，非 `gocyclo`；沙箱无 Go 工具链） |
| 复核基线 | `5e15a9d`（P18-G2 后） |
| 状态 | 计划；1.0 前**不落任何重构代码**，仅本批的不变量测试（`state-invariants.md`）已实施 |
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
| 1 | 抽 `inbox` + `latch` | 部分已实现 | `inbox` 已由 `frameQueue` 覆盖；`latch` 与 `pump` 归 1.0 后可选微重构，收益约 40 行。`settled`/`finished` 保留 `Once` 是有意的（重入安全由 `cleanup` 的 `claimed` 局部标志保证） |
| 2 | 共享 `flowCore` | **需重开 ADR-039** | ADR-039 已否决「一个大 flow 结构体」，只共享 `awaitCredit`/`stampOutstandingCredit`/`frameQueue`。若重开，拆成 `recvFlow`/`sendFlow` 两个结构，**不**合并 `handleInbound`/`receiveOne`（两端终止语义不同） |
| 3 | 一元与帧式共用信封校验 | 采纳（1.0 后优先） | 真实的双实现漂移风险：E 批加 `Connect-Window`/`Connect-Timeout-Ms` 上限时改了两处。前置条件是先写「同一 header map 在两条路径产生同一错误码与文案」的表驱动测试，再合并 |
| 4 | 客户端终止收敛为 `terminateLocked` | 采纳（1.0 后第 2 步） | 只抽公共前缀（置终止态、快照 pending、清空、广播），三个尾部策略保留。本批不变量 CI-1…CI-4 已把 sticky 语义与队列清空钉住，重构才有「不改变行为」的机器证据 |
| 5 | 响应池抽 `poolSub` | 采纳（1.0 后） | `openPoolSubscription` 已共用，剩余 `runPool`（相似度 0.98）与 `flushShutdown`（0.95）；收益约 50 行，且把 `Dropped()` 检查收敛到一处 |
| 6 | 拆长函数 | 采纳（最低优先） | 不减行、不改行为；只在正好要改这几个函数时顺带做。`unary_server.go` 有 7 条变异锚点，独立为「拆函数」批次不划算 |
| 7 | 删 `armed`/`cleanupPending` | **否决（1.0 前）** | 这两个字段是「`attach` 之后、`StreamStarted`/保活/goroutine 启动之前就有人 `Close`/`Shutdown`」窗口的守卫；`metrics-panic-*` 与 `opening-slot-early-release` 变异正打在这里。要动必须先有构造期并发终止的新测试，且归 1.0 后 |
| 8 | 抽 `callMetrics` | 并入既有项 | 与 ADR-045 的 `C8#6`（指标参数惰性构造，8 处调用点）是同一件事，不新开条目 |

## 3. 执行顺序与前置条件

每步都按仓库既有节奏：一次签名提交 → 重锚定受影响的变异 → 默认 + 夜间两份证据 → `verify`。因此每次重构的真实成本是「改动 + 变异锚点 + 约 40 分钟机器时间」。

| 步 | 内容 | 前置 | 验收 |
|---|---|---|---|
| 0 | 已完成：不变量测试（本批） | — | gate `state-invariants` + claim `C25`；CI/SI 全部通过 |
| 1 | #3 信封校验共用 | 跨路径一致性表驱动测试先绿 | 同一非法 header 在两条路径给出同一 `Code` 与文案；`wire.go`/`unary_server.go` 各自的变异仍被杀 |
| 2 | #4 `terminateLocked` | 步 0 | 不变量测试全绿；`Close`/`abort`/`ctx`/`end` 四条路径的既有用例不改断言 |
| 3 | #5 `poolSub` | 无 | 丢包检测单点化；`pool_test.go` 不改断言 |
| 4 | #2 `recvFlow`/`sendFlow` | **新增 ADR supersede ADR-039** | credit 语义只有一份实现；两端变异各自仍有锚点；`flow_test.go`/`credit_test.go` 不改断言 |
| 5 | #6 拆长函数 / #1 `latch` | 步 4 之后 | 圈复杂度下降可复算；不减行；不新增不变量例外 |

`#7` 不做；`#8` 并入 `C8#6`，随该条目一起处理。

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
| 变异的文本锚点 | 38 条中 9 条在 `client_stream.go`、7 条在 `unary_server.go`、6 条在 `server_stream.go`；建议 2/3/4/8 正好重写这些文件的核心片段，锚点必然要重写 |
| 变异与源码的一致性 | 每次改完先跑 `trustlab check`；`find` 对不上会直接失败，不会拖到证据阶段 |
| 证据 | 默认规格约 17 分钟、夜间约 12–15 分钟；纯文档/测试提交同样要重跑，因为源码锚点变了 |
| 回归基线 | 每步前后 `go test -race -count=3 ./...`，重点 `state_matrix_test`、`termination_matrix_test`、`credit_test`、`flow_test`、`lifetime_test`、`opening_slot_test`、`single_shot_test`、`FuzzProtocolValidation` |

## 6. 结论

评审方向对，但它按旧基线度量，且「先修 N1–N8 再做结构」的前提已经不成立。1.0 前只做零行为改动的不变量测试；结构性重构按上表顺序，从 `#3` 开始，`#2` 必须显式 supersede ADR-039，`#7` 不做。
