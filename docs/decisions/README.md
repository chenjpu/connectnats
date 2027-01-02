# 设计决策规范（ADR）

本仓库为什么这样工作。`connectnats` 采用**单文件只追加账本**：所有 ADR 都在 [`docs/decisions.md`](../decisions.md) 中，编号 `ADR-001` 起连续递增；本页说明规则、格式、追加流程与索引，不复制 ADR 正文。

> 为什么不像其它仓库那样一决策一个文件？`docs/decisions.md` 已被历史文档、测试与评审台账按编号和行位置引用，且 `docs_consistency_test.go` 直接检查该文件的编号、引用与状态范围。迁移时保留单文件账本可以不改写历史文本与行锚点；规范与索引收敛到本页。

## 找到适用的决策

- 改某个文件前，先看下面的索引与相关 ADR；与既有决策冲突时在 [`docs/decisions.md`](../decisions.md) 末尾**新增**一条 ADR，不要悄悄改旧行为或重写旧记录。
- 后来被什么改了：搜各条内的 `**状态**`、`Supersedes`、`supersede`、`修订` 注记，以及新 ADR 的「被 supersede 的旧记录」段。旧决策原文保留，作废范围由新 ADR 标注。
- 直接依据：协议与 API 以 [`docs/protocol.md`](../protocol.md) 与 [`README.md`](../../README.md) 为准；决策冲突以账本中较新的 ADR 为准。

## 条目格式

每条决策沿用现有账本风格，标题必须是 `## ADR-NNN 标题`（三位零填充、占一行、`##` 后一个空格）：

```markdown
## ADR-NNN 一句话标题

**背景**：问题是什么、由什么触发、涉及什么约束或事实。

**决策**：现在怎么做（编号列表或段落），必要时点名具体文件、函数与字段。

**证据**：实现锚点与验证方式（测试名、基准数字、提交说明）；没有证据的决策不算闭环。

**已否决**：被拒绝的替代方案及原因。

**后果与复查条件**：代价、兼容性、何时需要复审；涉及取代时写明「被 supersede 的旧记录」。
```

要求：

- **背景/决策/已否决/后果**是核心；证据与复查条件按需补充，事实性数字必须来自实际运行或当前树。
- **编号永不复用、不重排**；取最后编号 + 1（当前最后一条为 ADR-106，下一条编号为 107）。在真正追加 107 条目之前，文档、代码注释与提交信息里都不能出现 107 的 `ADR-` 编号引用，否则 `testADRReferences` 会因引用无定义而失败。
- **不改写旧 ADR 原文**：修订或取代时，在新 ADR 中说明范围；在被影响旧条的现有注记位置追加/更新 `> **状态**` 说明指向新编号，但不重写其决策与已否决正文。
- **头部状态范围**：`docs/decisions.md` 表格中的 `ADR-001 ~ ADR-NNN` 必须与最后一条标题一致；新增/版本发布时同步该行（保持行号不变，不插入表头行）。
- **全仓库引用**：代码注释、文档与提交说明中的 `ADR-NNN` 引用都必须在账本中有对应标题；不要写尚未定义的编号。
- **领域参考**：`architecture`（架构/协议/流控）、`api`（Go API/选项默认值）、`storage`（资源/队列/预算）、`security`（边界/认证/错误清洗）、`testing`（测试/故障注入/证据）、`tooling`（CI/工具/发布）、`process`（流程/协作）。需要时在标题或正文中点明领域，不强制 frontmatter。

## 新增或取代决策

1. 确认这不是对既有决策的静默偏离；需要人工评审的 L 级改动先按 [`docs/process/workflow.md`](../process/workflow.md) 走设计确认。
2. 在 [`docs/decisions.md`](../decisions.md) 末尾追加下一条 `## ADR-NNN 标题`，写清背景、决策、被拒绝的替代方案、后果与复查条件；补充实际跑过的证据。
3. 若修订/取代已有决策：新 ADR 写明范围，旧 ADR 只追加 `**状态**` 注记并指向新编号，不改写旧正文。
4. 更新 `docs/decisions.md` 头部状态范围（保持总行数不变）与下面索引。
5. 同步受影响的 `docs/README.md`、`docs/protocol.md`、`docs/design.md`、`README.md`、`CHANGELOG.md` 与 `trustlab` 锚点约定（纯文档提交也会改变源码锚点）。
6. 运行 `go test -run '^TestDocumentationConsistency$' -count=1 .`（或 `task docs` / `make docs`）确认编号、引用、链接与 CHANGELOG 约束通过。

## 索引

完整条目见 [`docs/decisions.md`](../decisions.md)（按编号查找）；状态与取代关系以各条内的注记和后续 ADR 为准。新增条目时在表尾追加一行并保持编号升序。

| 编号 | 主题 |
|---|---|
| ADR-001 | 每个 RPC 使用两条独立 subject |
| ADR-002 | 显式 `ready` 握手 |
| ADR-003 | 一个服务一个订阅，进程内路由 |
| ADR-004 | 流控以消息条数计，不用字节 |
| ADR-005 | credit 可挂载到任意出站帧 |
| ADR-006 | `end` 载荷用 JSON，不用 proto |
| ADR-007 | 双向流进入 v1，标记 experimental |
| ADR-008 | core NATS 优先，JetStream 延后 |
| ADR-009 | 独立模块（现为 `github.com/chenjpu/connectnats`） |
| ADR-010 | 复制 `scrubHandlerError`，先不改 core |
| ADR-011 | `Send` 成功只表示「已交给 NATS」 |
| ADR-012 | 每侧一个后台 reader + 共享 keepalive 循环 |
| ADR-013 | 接收订阅使用 `ChanSubscribe` + 自定义容量 |
| ADR-014 | 服务端 `Mount` 要求注册表已完成 |
| ADR-015 | 不接管 `*nats.Conn` 的生命周期 |
| ADR-016 | v1 不实现 chunk 帧 |
| ADR-017 | `end` 采用 connect 的 end-stream message |
| ADR-018 | Header 词表复用 connect 协议的名字 |
| ADR-019 | 删除 `Half-Close` 与 `Code`，`ready` 之前只发 `open` |
| ADR-020 | 不做 goaway / 连接级 drain 广播 |
| ADR-021 | 允许 `ready` 之前的 `end`（提前终止），并显式识别 NATS 状态消息 |
| ADR-022 | `Transport` 不拥有连接，暂不提供 `Close`（生命周期部分已被 ADR-027 supersede） |
| ADR-023 | 订阅的 closed handler 只做信号，状态与退订交给 reader |
| ADR-024 | `window == 0` 时不发 credit |
| ADR-025 | 客户端流的终止错误是 sticky，一元流重复 `Receive` 返回 `io.EOF` |
| ADR-026 | credit 从任意入站帧解析 |
| ADR-027 | `Transport.Close` / `Shutdown`（supersede ADR-022 第 2、3 条） |
| ADR-028 | 客户端响应 inbox 池化（Q5a，ADR-013 的客户端半边） |
| ADR-029 | 服务端请求 inbox 池化（Q5b，硬切协议 v2） |
| ADR-030 | bidi 退出 experimental（supersede ADR-007） |
| ADR-031 | 重复的活跃 streamID 被拒绝（契约收紧） |
| ADR-032 | handler 不返回只做可观测边界，不做强制回收 |
| ADR-033 | `Transport` 的 procedure 缓存上限 4096 |
| ADR-034 | keepalive 校验收紧为 `timeout ≥ 2×interval` |
| ADR-035 | 一元 deadline 严格模式为 opt-in |
| ADR-036 | 所有路由标识改用 `crypto/rand.Text()` |
| ADR-037 | credit 只在发布成功后记账，ping 在有限窗口下无条件重述累计值 |
| ADR-038 | 边界与防御：回调 panic 隔离在 hook 处，ready 用本地前缀校验，入站数值取实现上限 |
| ADR-039 | 客户端/服务端流式控制流只共享机械部分，状态机保持对偶 |
| ADR-040 | 延迟的 ping 不记已发，空闲进展只认前进，一元也受调用上限 |
| ADR-041 | 一元响应与发送计数只在成功后提交 |
| ADR-042 | `Shutdown` 是立即中止，不是排空 |
| ADR-043 | 预览期不打 tag，1.0.0 才冻结；维持 `go 1.27.4` |
| ADR-044 | 配额与上界选项：默认值不变，`0` 值逐项写清 |
| ADR-045 | 1.0 后重构与工程项的触发条件 |
| ADR-046 | 响应元数据一次交付；end 键、注册失败与错误日志补边界 |
| ADR-047 | 状态机不变量先行；只把两处与正确性相关的重构提前 |
| ADR-048 | 方向记账收进 `recvFlow`/`sendFlow`：所有权留在流上，状态机仍对偶（supersede ADR-039 第 3 条） |
| ADR-049 | 冻结提交的证据锚点：证据取自被 tag 的树，锚点落在 tag 之后一个提交 |
| ADR-050 | `StreamTracker` 放进主包，作为 1.0 的标准交付 |
| ADR-051 | `connectnats-vet` 走 `go vet -vettool`，只装自有规则 |
| ADR-052 | `example/` 拆成独立模块，把 OpenTelemetry 移出库的依赖图 |
| ADR-053 | 发布预算按 payload+header 计；超限后降级重试一次，codec 名构造期缓存 |
| ADR-054 | 被拒绝的一元请求也按 payload+header 预算降级重试一次 |
| ADR-055 | 锁外发布留到 1.1：先把窗口与代价变成可复现的数字（C6） |
| ADR-056 | 锁外发布的机制用 A/B 验证过；顺序与终态的代价还没付（C6） |
| ADR-057 | 补上三处「写了但没生效」的 lint 配置；拆掉全树最复杂的 `options.validate` |
| ADR-058 | 一元调用不再常驻等待 goroutine：`wake` 通道取代 `sync.Cond`（兑现 ADR-045 的 `context.AfterFunc` 行） |
| ADR-059 | 两条 1.0 后候选项按 profile 关闭：`Dropped()` 检查与 `metricsInfo` 惰性构造（supersede ADR-045 的两行） |
| ADR-060 | 编码/解压缓冲保持每消息分配：分配 profile 不支持池化（supersede ADR-045 的「header/缓冲池化」行） |
| ADR-061 | 每次调用的构造只留必要对象：`sync.Once` 字段与一元不派生 ctx（supersede ADR-060「做不到的部分」） |
| ADR-062 | 入站队列排空后复用底层数组（`recvFlow.pending` 的每次收帧分配） |
| ADR-063 | 每帧 header 的值数组不做（`R-P2-06` 按 profile 关闭） |
| ADR-064 | 每调用的小字符串不再现算（QueueGroup、inbox 校验、编码列表） |
| ADR-065 | 测试依赖留在主模块：`internal/natstest` 不拆，不引入 `go.work` |
| ADR-066 | 测试文件不按主题合并，重量级用例继续用环境变量跳过 |
| ADR-067 | 常量 header 值共享，procedure 与 subject 同缓存，服务端请求体内嵌 |
| ADR-068 | 两个每调用路由表改用普通 map + 锁，去掉 `sync.Map` 的节点与键装箱 |
| ADR-069 | 一元调用复用编码缓冲：`PublishMsg` 返回即归还（supersede ADR-060 决策 1 与「已否决」第一条） |
| ADR-070 | 分发串行点的饱和基准：32 条流下吞吐仍随并发增长，暂不分片 |
| ADR-071 | 把 leaf 与 WAN/分区边界补成可复现测试：进程内 leaf + 环回代理，nightly 跑延迟与客户端断链 |
| ADR-072 | 关闭 `latch`/`pump` 的独立重构：8 处 `chan + Once` 复算为净增行数 |
| ADR-073 | profile 复核：帧头内联与流池化只备案，共享 Transport 写进部署建议 |
| ADR-074 | 单消息一元路径与帧路径的严格度对齐：取消令牌只在发布时消费、响应标量头严格读、丢帧全量计数 |
| ADR-075 | 接收队列排空后按阈值收缩，并修正 ADR-067 的请求体释放机制（supersede ADR-067 决策 4 的机制部分） |
| ADR-076 | 一批正确性修复：构造期校验、可重试的 close-send、终态 trailer 过滤、池订阅探针 |
| ADR-077 | `connectnats-vet` 的七处判定修正（细化 ADR-051 第 5、6 条，不改其结论） |
| ADR-078 | CI 与 nightly 的八处门禁修正：逐节点 varz、soak 时长上限、三模块漏洞扫描、并发控制 |
| ADR-079 | `example/` 的十处修正：调用 deadline、错误口径、凭据脱敏与有界 handler |
| ADR-080 | 文档与实现的十三处对齐：发送 codec 回退、上界估算与死状态 |
| ADR-081 | 第六批低危修正：调用方 context、token 校验、关停与统计的一致性 |
| ADR-082 | 外部深审复核：一元终止竞态、请求压缩标志、帧式 unary 判定与队列容量上界 |
| ADR-083 | 1.0.3 发布裁决：1.0.2 后累积的用户可见兼容修复进入单一补丁 |
| ADR-084 | 1.0.3 发布前修复：最低 Go 补丁版本提升到 1.27.5，热路径分配回到预算 |
| ADR-085 | 1.0.3 后四项低危修正：无回复请求静默丢弃、一元提前返回释放请求体、暴露 `StreamMetrics.PublishFailures`、响应元数据预算并入规范化遍历 |
| ADR-086 | 终态发布失败按尝试计数；一元 cleanup 等待状态发布的取舍 |
| ADR-087 | Go 版本策略：拆分 `go` 与 `toolchain`，最低次版本按 n-1 跟随，依赖要求更高时取较高值 |
| ADR-088 | CI `vuln` job 显式指定 Go 1.27.5：嵌套 `setup-go` 在 `GOTOOLCHAIN=local` 时会回退到 `go` 行 |
| ADR-089 | 终态守卫补齐与一元 cleanup 不再等待失败日志 |
| ADR-090 | 评审测试缺陷修复：32 位常量溢出、32 位编译门禁与覆盖率补齐 |
| ADR-091 | 一元调用用 `context.AfterFunc` 兜底被放弃的调用：`received` 优先、不派生 ctx（修订 ADR-058「做不到的部分」与 ADR-075 第 5 条的事实描述） |
| ADR-092 | 服务端一元调用在连接永久关闭时随 `closePool` 自动收尾（修订 `stream-lifecycle` 的 `connection_close` 契约） |
| ADR-093 | 异常终止的残余边界用标准用法 note 与 `Mount` 启动 WARN 表达，不改协议或强制默认上限 |
| ADR-094 | 每消息解 reader 复用、帧流编码缓冲复用与栈上解析帧（supersede ADR-069 事实 3 与决策 4） |
| ADR-095 | 服务端流无条件清理与日志 Handler panic 边界隔离 |
| ADR-096 | `opening` 阶段本地取消时阻塞 `Receive` 保留宽限期路由 |
| ADR-097 | 终态后迟到帧不得改写 `CallInfo` 响应元数据 |
| ADR-098 | `opening` 阶段的 `Transport.Close`/`Shutdown` 保留宽限期并在排空后释放池订阅 |
| ADR-099 | 一元取消广播在请求注册前短暂保留 |
| ADR-100 | 已结束的调用 context 不得发布帧式 `open` |
| ADR-101 | 自定义 codec 名称必须是 token，压缩器不得占用保留名 `identity` |
| ADR-102 | 一元服务在 `WithMaxCallDuration` 到期后拒绝迟到响应并主动发布 `deadline_exceeded` |
| ADR-103 | 一元错误响应也解码 `Connect-Res-*` 到 `CallInfo.ResponseHeader` |
| ADR-104 | 服务端请求解码不得跳过零长度载荷的 codec 校验 |
| ADR-105 | 一元错误响应正文的 end-stream 元数据与校验必须交付 |
| ADR-106 | 满表 `pendingCancels` 的清理扫描限频（N16） |
