# 协作流程：默认 PR + 按需 Issue

> 状态：2026-12-26 参考 ForgeAgent 协作规范迁移并适配 connectnats。默认 **PR 描述即规格**；Issue 按需（跨多天、多人/多 Agent 协作、高风险、路线图跟踪、长期 Bug）。平台为 GitHub：Issue/PR/标签/里程碑/分支保护均按 GitHub 实际功能使用。
> 相关：[技术栈](../architecture/tech-stack.md) · [设计决策规范](../decisions/README.md) · [AGENTS.md](../../AGENTS.md) · [技能说明](../../skills/connectnats/SKILL.md)

## 1. 结论

- **默认（M 级）**：不强制建 Issue；PR 描述就是规格，写清目标、变更、验收标准与验证方式，CI 通过后 squash 合并。
- **按需建 Issue**：跨多天/跨会话的路线图任务、多人或多 Agent 协作、高风险改动（线协议/API/默认值、鉴权与安全边界、状态机/资源生命周期、发布与 Go 版本策略、CI 门禁变更）、需要长期跟踪的 Bug、上游/依赖评估。
- **S 级微改**：纯文档/错别字/链接/格式/注释等可直接提交 `main`，不建 Issue、不建 PR；仍需跑相关检查（至少文档一致性测试与 `gofmt`）。
- **L 高风险**：必须人工评审，人工明确确认前不得合并；合并冲突先同步最新 `main` 逐文件解决并重跑门禁，禁止对 `main` 强推或重置历史。

## 2. 流程

**默认路径（M 级，无需 Issue）**

```
从最新 main 建分支 feat/<slug>
  → 写设计说明（并入 PR 描述；约 250–500 字，按 §3.2 裁剪）
  → 开发（小步提交，Conventional Commits；先写失败测试再修复）
  → 开 PR（模板：目标/验收/设计说明/验证/风险）
  → CI 检查 + 自检/评审
  → Squash merge 到 main → 删除分支
```

**按需路径（跨多天 / 多人协作 / 高风险 / 路线图跟踪）**

```
Issue（任务或 Bug 模板，写清验收标准与复现）
  → 检查是否有有效设计：M/L 级先补设计说明；需要人工确认
  → 人工确认设计（人类明确评论确认；AI 不得代确认）
  → 认领并锁定 Issue（assignee + status/in-progress 标签 + 认领评论；同一 Issue 同时只有一个认领人）
  → 建分支 feat/<issue号>-<slug>
  → 开发（提交引用 #<issue号>）
  → 开 PR（Closes #<issue号>，描述链接设计并写偏差）
  → CI 检查 + 评审
  → Squash merge → 删除分支 → Issue 关闭
```

## 3. Issue 规范

- 何时建：跨多天/跨会话的路线图任务、多人并行或需要分工、高风险改动、需要长期跟踪的 Bug、上游/依赖评估。
- 标题：`[<路线图ID>] <一句话目标>`，Bug 用 `[BUG] ...`。
- 模板：`.github/ISSUE_TEMPLATE/task.md` 与 `.github/ISSUE_TEMPLATE/bug_report.md`；安全漏洞不要开公开 Issue，按 [`SECURITY.md`](../../SECURITY.md) 走私密渠道。
- 标签约定：`type/feature`、`type/bug`、`type/docs`、`type/chore`、`type/security`；`area/protocol`、`area/client`、`area/server`、`area/observability`、`area/tooling`、`area/docs`；`priority/P0`–`priority/P4`；`status/in-progress`（按仓库实际创建）。
- 粒度：1 个 Issue 对应 1 个可独立验收的交付（约 0.5–3 人日）。
- Bug Issue 必含：受影响提交/版本、Go 版本、`nats-server -v`、最小复现步骤（优先能落到 `example/` 或独立测试）、期望/实际、影响范围与是否可公开细节。

### 3.1 工单认领与锁定

多人/多 Agent 共用 Issue 池时，**先认领并锁定，再开工**：

- 开工前只读检查：已有非本人 assignee、或已有 `status/in-progress` 且最近认领评论不是自己 → 视为已被他人锁定，不得开工。
- 认领动作：assignee 置为自己 + 加 `status/in-progress` + 留认领评论（认领人、时间、分支名、预计交付、阻塞）+ 关联已确认设计。
- 锁定期间：一个 Issue 同一时间只有一个认领人；关键进展/阻塞及时评论；主动放弃先评论再释放 assignee 与标签。
- 认领后 3 个自然日无分支 push/PR/进展评论视为超时锁定；逾期可由管理员释放。

### 3.2 设计说明（先设计后认领，按 S/M/L 定量）

| 级别 | 参考篇幅（不含图、代码） | 图 | 阅读目标 |
|---|---|---|---|
| **S** 纯文档/错别字/格式/注释 | 0–2 句：改什么、为什么 | 无 | <30 秒 |
| **M** 普通功能/Bug/内部重构/测试/性能收敛 | 约 250–500 字 | 0–1 张；流程 3 步以上、有分支或跨模块时画主流程图/时序图 | 2–3 分钟看懂方案与风险 |
| **L** 线协议/API/默认值、鉴权/安全边界、状态机/资源生命周期、发布、CI 门禁变更 | 约 600–1200 字 | 1–2 张；至少 1 张主流程/时序图或状态转移图 | 5–8 分钟不看代码能判断设计是否成立 |

**M/L 级必含：** 目标与验收、范围与非目标、方案与主流程、边界与异常、验证方式、风险与未决问题。

**L 级另补：** 线协议/帧格式与 v1 兼容性、Go API/选项默认值与 1.x 兼容性、数据/状态模型与清理顺序、权限与安全、失败/回滚/清理、可观测性与指标、测试映射（含 `-race` 与故障/滥用用例）、文档与 ADR 计划。

**人工确认：** 有 Issue 的 M 级与 L 级设计须经人类明确评论确认后才能认领与合并；AI 不得自行添加 `status/design-approved` 或绕过确认。实现变化须同步更新设计，合并前与实现保持一致。

## 4. 分支与提交

- 分支：`feat/<slug>`、`fix/<slug>`、`docs/<slug>`、`chore/<slug>`；有 Issue 带 `<issue号>`（如 `feat/12-stream-budget`）。
- 短生命周期：尽量 ≤ 3 天、≤ 400 行有效 diff（仓库目标是单提交 ≤600 行，生成代码单独说明）；大功能拆为可合入的小步。
- 提交信息：Conventional Commits（`feat:` / `fix:` / `docs:` / `chore:` / `refactor:` / `test:` / `perf:` / `build:`），subject 英文或中文均可；正文可写 `Refs #12`。
- 只显式 `git add <具体文件>`，不要 `git add -A` 或 `git add .`；提交前看 `git diff --cached --stat`。
- 全部提交使用 GPG 签名；PowerShell 提交信息含 `$`（如 `$SRV`）时用单引号，详细坑见 [`docs/dev-environment.md`](../dev-environment.md) §4。
- 合并前 rebase 到最新 `main`；冲突逐文件解决、重跑门禁；禁止 force push 到 `main`。
- 多 Agent/多窗口并行使用独立 worktree；主工作区保持干净 `main`，不在主工作区并发切分支写代码。

## 5. PR 规范

- 模板：`.github/PULL_REQUEST_TEMPLATE.md`。
- 必填：目标与验收标准（默认即规格）、设计说明（按 §3.2 定量）、变更摘要、验证方式、自检清单；有 Issue 关联 `Closes #N`。
- 评审关注：正确性、线协议 v1 与 Go API/默认值兼容性、状态机不变量与锁边界、goroutine/订阅/内存泄漏、错误清洗与安全边界、资源上界与取消语义、测试覆盖（含 `-race` 与故障/滥用用例）、文档/ADR/CHANGELOG 同步、嵌套模块与 CI 门禁是否被绕过。
- 合并方式：**Squash merge**，合并后删除分支。

## 6. 风险分级与 AI 协作

| 级别 | 典型改动 | Issue | PR | 评审与合并 |
|---|---|---|---|---|
| **S 微改** | 错别字/链接/格式、注释、纯文档索引、锁文件小版本 | 不需要 | 可直接提交 `main` | 跑相关检查（文档一致性、`gofmt`） |
| **M 默认** | 普通功能、Bug 修复、测试、内部重构、性能收敛、普通文档/示例 | 单人/探索默认不建（PR 即规格）；跨多天/路线图/多人协作时建 | 分支 + PR；设计说明约 250–500 字、0–1 图 | 无 Issue 时 AI 跑通本地门禁 + 验收清单后可 squash merge；有 Issue 时设计经人工确认后认领 |
| **L 高风险** | 线协议/帧格式/header/credit/keepalive 语义、Go API 或选项默认值、鉴权与安全边界、状态机/资源生命周期、发布与版本策略、Go 版本策略、CI 门禁削弱、大版本依赖 | 必须 | 必须 PR，描述含设计/兼容性/回滚/验证证据，约 600–1200 字 + 1–2 图 | 必须人工评审；人工确认前不得合并；确认无误且门禁通过后由 AI 主动 squash merge |

**人与 AI 的分工：**

1. 人：给目标/确认验收标准；M（有 Issue）/L 级确认设计；高风险改动确认方案。
2. AI/认领人：按流程写设计、认领、建分支、编码、补测试、填模板、跑门禁、给验证结果与风险说明；发现新问题另开 PR，不在本 PR 顺手扩张。
3. 人：合并前抽查 diff（L 级必看），重点看线协议/API 兼容、状态机/资源清理、错误与安全边界、依赖、用户可见行为；L 级评审意见写在 PR 评论。
4. 合并：M 级由 AI 在本地门禁通过且验收项勾选后直接 squash merge；L 级等待人工明确确认后由 AI 主动合并并同步收尾。若 CI 不可用，以本地门禁结果为准并在 PR 验证段注明；**未运行的检查必须写“未运行”，不得暗示全绿**。

## 7. CI 门禁（PR 必过）

权威工作流为 `.github/workflows/ci.yml` 与 `.github/workflows/nightly.yml`；本地快捷入口是 `task check` / `make check`（不替代 CI）：

- **build**：`go build ./...`、`go vet ./...`、`CGO_ENABLED=0 GOARCH=386 go vet .`（32 位编译门禁，ADR-090）。
- **test**：`TestDocumentationConsistency`、`TestBenchmarkBudgets`（linux/amd64）、`go test -race -count=1 -timeout=20m ./...`，以及测试后残留 `nats-server` 进程检查。
- **lint**：`golangci-lint` v2.15.0（含 `gocyclo` 15、`funlen` 100/60、`dupl` 100、`nolintlint` 与 `gci`/`gofmt` 格式化器）。
- **vuln**：`govulncheck` 在 Go 1.27.5 下扫描根、`tools/`、`example/` 三个模块（ADR-088）。
- **tools**：嵌套模块 `tools/` 的 build/vet/test/lint，并用 `connectnats-vet` 反向检查库。
- **examples**：嵌套模块 `example/` 的 build/vet/test（`-race`）/lint，并用 `connectnats-vet` 反向检查示例。
- **nightly**：`cluster`（三节点 Docker NATS 集群 + `CONNECTNATS_REQUIRE_CLUSTER=1`）、`wan`（`CONNECTNATS_WAN=1` 的环回延迟与客户端断链，`-race`）、`soak`（`TestSoak` `-race`，默认 1h，CI 输入上限 75m）。
- 真实依赖缺失时相关测试必须显式 `t.Skip`，PR 验证段写明哪些真正执行；纯文档改动仍必须通过文档一致性测试，不要通过修改 workflow 来跳过门禁（属于 L 级改动）。
- 发布门禁见 [`docs/v1.0-release-checklist.md`](../v1.0-release-checklist.md)，冻结提交的证据锚点规则见 ADR-049。

## 8. 文档与决策

- 改架构/选型同步 [`docs/architecture/tech-stack.md`](../architecture/tech-stack.md)；改流程同步本文件；改目录/门禁同步 [`AGENTS.md`](../../AGENTS.md) 与 [`skills/connectnats/SKILL.md`](../../skills/connectnats/SKILL.md)；新文档更新 [`docs/README.md`](../README.md) 索引。
- 改变 API/线协议/选项默认值/资源边界/门禁/流程约定时，按 [`docs/decisions/README.md`](../decisions/README.md) 在 [`docs/decisions.md`](../decisions.md) 末尾追加下一条 ADR，并更新头部状态范围与 `docs/decisions/README.md` 索引；不重写旧决策原文，用修订/Supersedes 注记表达取代关系，具体规范与索引见该页。
- 同一内容只维护一处：PR 放实现/验证/规格；Issue 放验收/设计确认；长期约定放文档与 ADR；发布说明以 `CHANGELOG.md` 为准。
