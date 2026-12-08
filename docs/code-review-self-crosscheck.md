# 对外部评审的核验与自评

| 项目 | 内容 |
|---|---|
| 日期 | 2026-12-06 |
| 对象 | `code-review-external.md`（外部三轮评审：正确性、安全、性能） |
| 方法 | 逐条对照源码核验，并阅读 `nuid@v1.0.1`、`nats.go@v1.56.0`、`connectgzip@v2.0.0` 的上游实现；本地执行 `go build` / `go test` / `go vet` / `go test -cover` |
| 关系 | 第一轮实现自查见 `code-review-self-implementation.md`；本文是对外部评审的复核 |

> 结论：外部评审质量很高，大部分发现成立，但有若干条被误读或高估，也漏了几处第一轮自查发现的问题。两份结论互补而非冲突。

> **状态头（2026-12-08）**：本文是 2026-12-06 对基线 `f7d3940` 的核验原文，除本状态头外不改写；行号会随修复漂移。条目沿用外部评审的稳定 ID（`C*`/`S*`/`E*`/`P*`）与自查的 `SI-*`，合并后的优先级、批次与修复状态见 [`code-review-tracker.md`](code-review-tracker.md) §2。

---

## 1. 核验总览

| 结论 | 条目 |
|---|---|
| ✅ 成立，建议修 | C1、C2、C4、C6、C8(1/3/5/6)、S1、S2、S4、S5、S6（溢出部分）、S7、P2、P7、P10、E1–E5 |
| ⚠️ 部分成立 / 描述需修正 | C3、C5（1 成立但修法有坑；2/3 成立）、C8(4)、S3、S6（0 值部分是设计口径）、P3、P8（缓冲池化部分） |
| ❌ 不成立 / 与代码不符 | “实现没有在 ping 上携带 credit”、“connectgzip 没有池化压缩器” |
| 📌 外部评审漏掉 | `StreamEnded` 回调中 `Close()` 死锁、seq/sent 在失败前消耗、一元 `abortWith` vs `Send` 双发布、`subjectCount` 并发超额、一元成功路径未校验 inbox、`WithReadBuffer` 文档不一致 |

---

## 2. 逐条核验

### 2.1 确认成立

**C1 `Mount` 期间数据竞态** — 成立。`server.go:192-239` 先建方法订阅、`_cancel` 与 `$SRV` 订阅，`server.go:226` 才写 `service.opts.metrics`，`server.go:242` 才建 pool。`server_dispatch.go:126` 的 `streamStarted` 在订阅回调里读 `opts.metrics`；`metricsInfo()` → `SubscriptionCount()`（`server.go:376-384`）读 `subs`/`poolSub`，而 `subs = append` 在 Mount 中无锁。滚动发布时请求打到新实例即可触发，`-race` 会报。建议（先建 pool、opts 不可变、赋值加锁）正确。

**C2 credit 发布失败后不回滚** — 核心成立。`receiveOne` 在锁内 `markCredited`（`client_stream.go:553-559`、`server_stream.go:494-500`），解锁后 `sendCredit` 的失败被 `_ =` 忽略（`client_stream.go:713-726`、`server_stream.go:696-705`）；`outstandingCredit()`（`flow.go:107-109`）因 `dequeued == lastCredited` 永远不再为真。`docs/decisions.md:99` 的“下一条帧带更大值即可恢复”不成立——发送方被窗口卡住时没有“下一条消费”。需补丢 credit 帧的故障注入测试。

**C4 opening 阶段取消占用名额最长 5s** — 成立。`stopInOpening`（`client_stream.go:1113-1127`）在后台等宽限期，`releaseSlot` 在 `cleanup()`（1159-1177）里由 `t.detach` 释放。5s 内 1024 次超时即可打满 `WithMaxConcurrentCalls`，后续得到 `ResourceExhausted` 而非 `Unavailable`。

**C6 网络 I/O 在状态锁内** — 成立。`publishRawLocked` 在 `s.mu` 持有下调用 `conn.PublishMsg`（`client_stream.go:677-698`、`server_stream.go:720-741`）。连接背压时同流 `readLoop` 的 `mergeConsumed` 被卡，队列填满后以 `DataLoss` 结束。分离 `sendMu` 的建议合理。

**S1 nuid token 可预测** — 成立。核对 `nuid@v1.0.1` 源码：全局生成器共享 12 字节 crypto 前缀（`digits[b%62]`，实际熵约 **71 bit**，非文档所称 96 bit），10 位序列以固定步长递增，步长来自 `math/rand`（33–332，`nuid.go:36-45,63-83`）。合法调用者从自己的 `ready` 即得到 `<instanceToken>.<routeToken>.req` 样本，多样本求差/最大公约数可还原步长并预测后续 token。`docs/decisions.md:1050/1052` 的威胁结论对“完全外部旁观者”成立，对“同为合法调用者的攻击者”不成立。改 `crypto/rand`（Go 1.27 的 `rand.Text()`）的建议正确。

**S5 micro 回复未校验** — 成立。`micro_server.go:60-108` 直接 `msg.Respond`，无 `validateInbox`；`id` 用同一个 `instanceID`（nuid）。默认关闭，风险有限。

**P10 请求体滞留** — 成立。`unary_server.go:340` `request := c.request` 后未置 nil，大请求体被持有到 `cleanup`。

**E4/E5** — 成立。`go.mod` 将测试/示例用的 `nats-server`、`otel*` 列为直接依赖；`go 1.27.4` 因 govulncheck 的 `net/http` 告警而定，但库本身不用 `net/http`，会强制下游升级。

### 2.2 部分成立 / 需要修正

**C3 “Shutdown 不是排空”** — 现象成立但定性偏主观。`server.go:386-397` 的 doc 与 README 已明确“先退订、对在飞调用发 `Unavailable` 并取消 ctx、再等 handler 返回”，是显式设计选择而非隐藏 bug。两阶段排空是合理增强，不是缺陷。

**C5 keepalive 三问题**：

- (1) 条目滞留堆中：成立但有细节。`unregister`（`keepalive.go:181-190`）只置 `active=false` + `notify`；`run`/`step` 只在**堆顶**弹出非活动条目，埋在堆中间的条目确会留到其 due 浮到堆顶，`peer` 引用可滞留约一个 interval/timeout。但外部评审建议的“在 `unregister` 里把 `entry.peer = nil`”**有风险**：`step`（262-266）先弹出条目、解锁后才访问 `entry.peer`，并发下会 nil-deref；修法需把 peer 捕获与 active 检查放在同一把锁内。
- (2) 挂钟时钟：成立。`activityClock` 存 `UnixNano`，`load()` 用 `time.Unix(0, nanos)`，无单调读数，NTP 校时/VM 恢复会误判。
- (3) 单 goroutine 内联 ping：成立，且与 C6 叠加时影响放大。

**C8(4) 空消息处理不一致** — 现象确认：服务端 `server_stream.go:941` 跳过空 payload 的反序列化，客户端 `client_stream.go:1309` 不跳过。风险较小（protobuf 空 payload 解码通常仍重置目标对象，需实测 `connectproto` 的 `UnmarshalRead` 行为），外部评审亦标为低并注明需验证。

**S3 无调用方身份** — 成立，但项目已多处声明“取消不绑定调用者身份，边界是 NATS 账号与 ACL”。建议补“不要信任 `Connect-Req-*` 中的身份 header”一节，属文档增强。

**S6 timeout 溢出** — 成立：`time.Duration(timeoutMillis) * time.Millisecond`（`wire.go:365`、`unary_server.go:169`）对超大 `int64` 会溢出成负值，`WithTimeout` 立即过期；`int(rawWindow)` 在 32 位会截断。`WithReadMaxBytes(0)` 关闭解压限制是文档化的“0=不限”口径，不是漏洞，但标红有价值。

**P2 `Dropped()` 每消息加锁** — 机制确认：nats.go v1.56 的 `Subscription.Dropped()`（`nats.go:6179-6189`）确实 `s.mu.Lock()`，投递路径也持同一锁。是否成为热点需 profile 证明，外部评审自己也注明无法确认，态度正确。

**P8 缓冲池化** — 分两半：`encodeMessage` 的 `bytes.Buffer` 无预估、无池化成立；但 **“connectgzip 没有池化压缩器”不成立**——`connectgzip@v2.0.0` 内部对 writer 与 reader 均有 `sync.Pool`（`connectgzip.go:53-54,72-102,140-183`）。压缩器分配压力没有担心的那么大，该条 P0 建议可降级为“待实测”。

### 2.3 不成立 / 与代码不符

1. “`protocol.md §8.3` 写了 ping SHOULD 携带 consumed，实现没有无条件携带” — 实现通过 `publishLocked` 在**所有**出站帧（含 ping，`client_stream.go:1269`、`server_stream.go:915`）上搭载 `outstandingCredit()`，符合协议的 SHOULD。真正的问题是 C2 的“先 `markCredited` 再发布”，被误扩展为“ping 不携带”。
2. C5.1 的修法（`peer = nil`）如上所述会引入 nil-deref，不能原样采纳。
3. C7 的“注释前后矛盾”（subjects 缓存）其实不算矛盾：注释说的是“不淘汰，只停止接纳新条目”，语义一致，只是表述容易误读。

---

## 3. 外部评审漏掉的问题

详见 `code-review-self-implementation.md` 第 2 节。摘要：

| 严重度 | 问题 | 证据 |
|---|---|---|
| 🔴 高 | `StreamEnded` 回调里调用同一流 `Close()` 死锁 | `metrics.go:128-130` 承诺安全；`StreamEnded` 在 `cleanupOnce.Do` 内调用（`client_stream.go:1167-1177`、`unary_client.go:506-511`），非自身发起的终止场景下 `Close()` 重入同一个 `sync.Once` |
| 🟠 中 | seq/sent 在可失败步骤前消耗 | `server_stream.go:601-615`、`client_stream.go:358-368` |
| 🟠 中 | 一元 `abortWith` 与在途 `Send` 双发布 | `unary_server.go:402-412` 锁外发布，`abortWith`（449-462）可在窗口内发布第二条 |
| 🟡 低 | `subjectCount` 并发超额 | `transport.go:367-374` 的 `Load<4096 → LoadOrStore → Add(1)` 非原子上限 |
| 🟡 低 | 一元成功路径未走 `validateInbox` | `unary_server.go:522` 只检查非空；错误路径 `rejectUnary`（664）反而有校验 |
| 🟡 低 | `WithReadBuffer` 文档与实现不符 | `transport.go:157-164` 无条件用它算池容量 |

---

## 4. 合并后的优先级

**P0（上线前）**：① `StreamEnded` 回调死锁；② S1 token 改 `crypto/rand` 并修正威胁文档；③ C1 `Mount` 竞态；④ C2 credit 失败回滚；⑤ 序号/发送计数回滚；⑥ 一元双发布竞态。

**P1**：C4 名额早释放、C6 锁分离、S2 最长调用/空闲超时、S4 reqInbox 前缀校验、S5 micro 回复校验、keepalive 单调时钟与堆条目释放（注意 nil-deref）、P10 请求体置空、fuzz 扩充与回调 recover。

**P2/P3**：文档口径（C3、S3、E5）、观测性与供应链（E1–E4）、`context.AfterFunc` 优化、结构重构（C8）、内存上界 WARN（P7）。

---

## 5. 自评与验证状态

第一轮自查偏重**功能正确性、状态机与文档一致性**，因此抓到了 `StreamEnded` 死锁、seq 消耗、双发布等“回调/失败路径”问题；但对**并发时序（C1/C4）、威胁模型（S1）、锁粒度（C6）、时钟单调性（C5.2）**覆盖不足——这些正是外部评审的强项。反过来它没有读指标回调与 cleanup 的交互，因此漏了那几处。两份结论互补。

**已验证**：`go build ./...`、`go test -count=1 ./...`（全绿，18.8s）、`go vet ./...`、`go test -cover`（88.8%）。

**未验证**：`-race` 下的 Mount 并发场景、fuzz、benchmark、NTP/时钟注入、丢 credit 帧故障注入。建议按外部评审 §10 的本地命令补跑；C1 与 C2 应先复现再改代码。
