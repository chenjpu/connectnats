---
name: connectnats
description: Work in the connectnats repository (connect-go v2 NATS transport: wire protocol v1, unary single-message calls, framed streams with ready/credit/keepalive, Go library plus nested tools/ and example/ modules).
---

# connectnats 仓库工作技能

在 connectnats 仓库中工作时：

1. 先读仓库根目录 [`AGENTS.md`](../../AGENTS.md)（规则与门禁）、[`docs/architecture/tech-stack.md`](../../docs/architecture/tech-stack.md)（技术栈与架构约定）、[`docs/process/workflow.md`](../../docs/process/workflow.md)（协作流程）与 [`docs/decisions/README.md`](../../docs/decisions/README.md)（决策规范与索引）；需要具体决策时查 [`docs/decisions.md`](../../docs/decisions.md)。
2. 线协议 v1 已冻结：只有 `Connect-Protocol-Version: 1`，一元是单消息、流式是帧（`open`/`ready`/`msg`/`headers`/`close-send`/`credit`/`cancel`/`ping`/`end`）。1.x 不改 Go API 与选项默认值；破坏性变更留到 v2.x。改行为必须同步 `docs/protocol.md`、`docs/design.md`、`README.md`、`CHANGELOG.md` 并在 `docs/decisions.md` 追加 ADR。
3. 改状态机/终止/流控/保活/注册表前先读 [`docs/stream-lifecycle.md`](../../docs/stream-lifecycle.md)、[`docs/state-invariants.md`](../../docs/state-invariants.md) 与 [`docs/pool-registry-audit.md`](../../docs/pool-registry-audit.md)；遵守锁边界（`mu`、`routesMu`、普通 map + 锁，不用 `sync.Map`）与不变量 CI/SI，所有 cleanup 幂等且必须释放路由、keepalive 条目、订阅和并发名额。
4. 服务端先 `Register` 再 `Mount`（`Mount` 快照 `Specs()`）；`Transport`/`Service` 不拥有 `*nats.Conn`；`Transport.Close`/`Service.Shutdown` 立即中止在飞调用并释放订阅，不关闭连接、不排空。一元调用必须带 deadline；handler 必须尊重 ctx 并返回；keepalive 双侧对称；`WithMaxConcurrentCalls` 由一元与帧式共用。
5. 保持默认 opt-in：库默认不打印日志；日志只用 `logWarn`/`logError` 隔离 `slog.Handler` panic；指标回调 panic 在 hook 边界隔离，构造期 `StreamStarted` 例外释放后再重抛；`WithMicroDiscovery` 默认关闭且不改变线协议。
6. 测试用 `internal/natstest` 的进程内 NATS（随机 loopback 端口、`NoReconnect`、`t.Cleanup`），默认套件不依赖外部 `nats-server`；`TestMain` 检查 `goleak`、进程内 server 泄漏、堆与 Linux fd 基线。新增测试不要用 `time.Sleep` 轮询；并发改动跑 `-race`（以 Linux/WSL 为准）；门控用例跳过不等于通过。
7. 提交前运行 `task check`（等价 `make check`：fmt-check、docs、budgets、vet、lint、test）；涉及并发/生命周期/协议时再跑 `task race`；涉及 `tools/`、`example/` 时跑 `task tools`、`task examples` 及 CI 的 vettool/govulncheck 命令。任何门禁失败都不得声称完成，不得削弱测试。
8. 分支用 `feat/<slug>` / `fix/<slug>` / `docs/<slug>` / `chore/<slug>`，Conventional Commits；只显式 `git add <file>`；L 级改动（线协议/API/默认值、鉴权与安全边界、状态机/资源生命周期、发布与 Go 版本策略）必须人工评审，设计说明按 S/M/L 定量见 `docs/process/workflow.md`。
