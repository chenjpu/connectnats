# 文档索引

`v1.0.0`（2026-12-10）是已发布的第一份冻结版本：协议 v1 的帧格式与 header 冻结，Go API 与默认值同样在 1.x 内冻结（ADR-043）；其后的兼容补丁 `v1.0.1`、`v1.0.2`、`v1.0.3`、`v1.1.1`（2026-12-31）、`v1.1.2`（2027-01-02）与兼容次版本 `v1.1.0`（2026-12-25）见 `CHANGELOG.md`。本页只做导航与状态标注，不重复正文；正文口径以各文档与 `decisions.md` 为准。

| 文档 | 类型 | 状态 | 说明 |
|---|---|---|---|
| [design.md](design.md) | 设计 | 随实现更新 | 总体架构、客户端/服务端、双向流、流控、错误与安全 |
| [protocol.md](protocol.md) | 规范 | 协议 v1 冻结 | 唯一 v1 线协议：单消息一元、流式帧、header、状态载荷、序号与 credit |
| [stream-lifecycle.md](stream-lifecycle.md) | 设计 | 随实现更新 | 四种流型的终止原因、对端通知、清理与注册表不变量 |
| [production-deployment.md](production-deployment.md) | 运维 | 随实现更新 | 账号与 ACL、前缀、inbox、尺寸预算、重连、滚动升级与验收 |
| [micro-adapter.md](micro-adapter.md) | 设计 | 1.0.0 | 默认关闭的 `$SRV` 发现与统计适配器 |
| [observability.md](observability.md) | 使用 | 1.0.0 | 用 `otelconnect` 接入 OpenTelemetry |
| [dev-environment.md](dev-environment.md) | 开发 | 随环境更新 | 工具链、提交前门禁、Windows 坑与 `-race` 的两条路径 |
| [decisions.md](decisions.md) | 决策 | 只追加 | ADR 与问题裁决；新决策不改写旧记录 |
| [decisions/README.md](decisions/README.md) | 决策规范 | 只追加账本配套 | ADR 条目格式、追加/修订/Supersedes 流程、测试守卫与 ADR-001 至 ADR-095 索引 |
| [architecture/tech-stack.md](architecture/tech-stack.md) | 架构 | 随实现更新 | 总体架构、Go/NATS/connect-go 技术栈、目录分层、测试与门禁、未验证边界 |
| [process/workflow.md](process/workflow.md) | 流程 | 当前 | 默认 PR + 按需 Issue、S/M/L 风险分级与设计说明、分支/提交规范、CI 门禁映射 |
| [development-plan.md](development-plan.md) | 计划 | 历史 + 当前批次 | M0–M8 里程碑、V2 批次、验收标准与测试矩阵 |
| [v0.2-gap-analysis.md](v0.2-gap-analysis.md) | 计划 | 历史快照 | v0.2 差异分析；不代表当前实现 |
| [v1.0-release-checklist.md](v1.0-release-checklist.md) | 计划 | 当前 | 发布门禁、已知问题与回滚 |
| [pool-registry-audit.md](pool-registry-audit.md) | 计划 | 历史快照 + 结论 | 池化/注册表审计；三类泄漏边界与证据锚点 |
| [code-review-tracker.md](code-review-tracker.md) | 计划 | 当前 | 三份评审的台账、批次、变异与完成判据 |
| [state-invariants.md](state-invariants.md) | 设计 | 当前 | 两端状态机的锁内等式与蕴含、刻意不成立的偏差、对应用例 |
| [optimization-plan.md](optimization-plan.md) | 计划 | 当前 | 复杂度评审逐条裁决；`#3`、`#4` 均已完成，其余带硬触发排 1.0 后；变异锚点重写成本 |
| [code-review-external.md](code-review-external.md) | 评审原文 | 归档（基线 `f7d3940`） | 外部静态评审；除状态头外不改写，行号会漂移 |
| [code-review-self-implementation.md](code-review-self-implementation.md) | 评审原文 | 归档（基线 `f7d3940`） | 白盒自查；条目 ID `SI-1`–`SI-8` |
| [code-review-self-crosscheck.md](code-review-self-crosscheck.md) | 评审原文 | 归档（基线 `f7d3940`） | 对外部评审的逐条核验 |

约定：

- 编码代理与维护者入口：[`AGENTS.md`](../AGENTS.md)（规则与门禁）、[`skills/connectnats/SKILL.md`](../skills/connectnats/SKILL.md)（工作技能）、[process/workflow.md](process/workflow.md)（协作流程）与 [architecture/tech-stack.md](architecture/tech-stack.md)（技术栈）；`CLAUDE.md` 只引用 `AGENTS.md`。
- 使用者文档（README、`design.md`、`protocol.md`、`production-deployment.md`）用中文，代码注释用英文。
- 基准数字只代表 loopback/单机，不是跨机器承诺；未验证拓扑见 `production-deployment.md` §12。
- 历史评审与计划保持原文，修复状态写进 [code-review-tracker.md](code-review-tracker.md)，避免两处口径分叉。
- 证据目录在 `trustlab/evidence/`，锚定提交哈希；纯文档提交也会改变源码锚点，需重跑默认与夜间证据。冻结提交的锚点节奏见 `decisions.md` ADR-049。
