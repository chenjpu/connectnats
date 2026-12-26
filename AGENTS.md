# AGENTS.md

面向编码代理与维护者的 **connectnats** 工作指南。connectnats 是 [connect-go v2](https://connectrpc.com) 的 NATS 传输实现：Go 库（根模块 `github.com/chenjpu/connectnats`，另有嵌套模块 `tools/` 与 `example/`）把 connect 的生成代码、拦截器与 handler 直接接到 NATS，一元调用是「一条请求、一条响应」的单消息，帧式流使用自建的 v1 线协议（`ready` 握手、credit 流控、保活与序号检测）。

`CLAUDE.md` 只引用本文件；技能说明在 [`skills/connectnats/SKILL.md`](skills/connectnats/SKILL.md)；技术栈与架构约定在 [`docs/architecture/tech-stack.md`](docs/architecture/tech-stack.md)；协作流程在 [`docs/process/workflow.md`](docs/process/workflow.md)；决策规范与索引在 [`docs/decisions/README.md`](docs/decisions/README.md)，唯一 ADR 账本是 [`docs/decisions.md`](docs/decisions.md)。

多数改动由编码代理编写和评审。下面两节是规则，不是建议：[开工前必读](#开工前必读) 与 [质量门禁](#质量门禁)。违反其中任何一条的改动都不算完成。

## 开工前必读

1. 先读 [`docs/architecture/tech-stack.md`](docs/architecture/tech-stack.md)、[`docs/process/workflow.md`](docs/process/workflow.md) 与 [`docs/decisions/README.md`](docs/decisions/README.md)，涉及架构、线协议、API 或流程的选择不要静默偏离既有决策；冲突时在 `docs/decisions.md` 末尾追加新 ADR。
2. 线协议只有 `Connect-Protocol-Version: 1` 一个版本，帧格式与 header 已冻结；1.x 只做兼容变更，破坏性变更留到 v2.x（ADR-043）。Go API 与选项默认值同样在 1.x 内冻结（ADR-044）。改变使用方可观察的行为时，同步更新 `docs/protocol.md`、`docs/design.md`、`README.md`、`CHANGELOG.md` 并新增 ADR。
3. 修改流式状态机、终止、流控、保活或注册表前，必读 [`docs/stream-lifecycle.md`](docs/stream-lifecycle.md)、[`docs/state-invariants.md`](docs/state-invariants.md)、[`docs/protocol.md`](docs/protocol.md) §10–§13 与 [`docs/pool-registry-audit.md`](docs/pool-registry-audit.md)；状态字段的等式、蕴含和刻意偏差不能靠猜。
4. 服务端先 `Register` 再 `Mount`：`Mount` 快照 `connect.Server.Specs()` 并安装路由，之后新增的方法不会被路由。`Transport` 与 `Service` 都不拥有 `*nats.Conn`，连接由调用方创建和关闭；`Transport.Close` 结束在飞调用并释放订阅，`Service.Shutdown` 是立即中止而不是排空（ADR-015、ADR-042）。
5. 记住硬契约：一元调用必须带 deadline（开启 `WithUnaryDeadlineRequired` 后缺失 deadline 的一元请求直接 `InvalidArgument`）；handler 必须尊重 ctx 并最终返回；keepalive 必须双侧对称开启；`WithMaxConcurrentCalls` 由一元与帧式共用；默认配置没有服务端调用总时长上界。完整清单见 `README.md` 的「硬限制」与 [`docs/production-deployment.md`](docs/production-deployment.md) §1.1。
6. 从最新 `main` 切短分支；多 Agent/多窗口并行时使用独立 worktree，主工作区保持干净 `main`。只显式 `git add <具体文件>`，不要 `git add -A` 或 `git add .`；提交使用 GPG 签名；PowerShell 提交信息含 `$` 时用单引号（例如 `$SRV`）。
7. 不提交密钥、`.env`、`*.creds`、`*.pem`、`*.key`、个人配置、本地 evidence、`/bin/`、`/dist/` 或构建产物；示例与压测只从环境变量/凭据参数取连接信息，日志输出必须脱敏。

## 质量门禁

提交/推送前按顺序运行；任何一步失败都不得声称完成，也不得削弱或删除测试、门禁或文档一致性检查来变绿：

| 步骤 | 命令 | 失败意味着 |
|---|---|---|
| 1 | `task fmt-check`（等价 `make fmt-check`，即 `gofmt -l .` 无输出） | 有 Go 文件未格式化 |
| 2 | `task docs`（等价 `make docs`：`go test -run '^TestDocumentationConsistency$' -count=1 .`） | ADR 编号不连续、全仓库 `ADR-NNN` 引用无定义、相对链接失效或 CHANGELOG 顺序/日期漂移 |
| 3 | `task budgets`（等价 `make budgets`：`go test -run '^TestBenchmarkBudgets$' -count=1 -v .`） | 热路径分配超过预算（linux/amd64 生效；其他平台与 `-race` 下自跳过，CI 在 linux/amd64 上把关） |
| 4 | `task vet`（等价 `make vet`） | `go vet ./...` 或 `CGO_ENABLED=0 GOARCH=386 go vet .` 失败（32 位常量溢出等） |
| 5 | `task lint`（等价 `make lint`） | `gofmt`、`go vet` 或 `golangci-lint run ./...`（v2.15.0，0 issue）失败 |
| 6 | `task test`（等价 `make test`：`go test -count=1 -timeout=10m ./...`） | 单元/集成测试失败，或 `TestMain` 的 `goleak`、进程内 NATS 泄漏、堆/fd 基线检查失败 |
| 7 | `task race`（等价 `make race`：`go test -race -count=1 -timeout=20m ./...`） | 竞态、超时或泄漏；**验收以 Linux/WSL 为准**，Windows 原生跑法只作预检 |
| 8 | `task check`（等价 `make check`） | 上述 1–6 任一失败（`check` 不包含 `-race`、嵌套模块与 `govulncheck`，这些在 CI/发布前单独跑） |
| 9 | 涉及 `tools/` 或 `example/` 时运行 `task tools` / `task examples`（或按 CI 命令逐项运行） | 嵌套模块 build/vet/test/lint 失败；`tools` 还需用 `go vet -vettool=<connectnats-vet> ./...` 反向检查库 |
| 10 | 涉及依赖或 Go 版本时运行 `task vuln`（或按 CI 命令在 Go 1.27.5 下对根、`tools/`、`example/` 三个模块分别运行 `govulncheck ./...`） | 任一模块有已知漏洞；本地 Go 不是 1.27.5 时结果不能替代 CI `vuln` job |

- CI 是权威门禁：`.github/workflows/ci.yml` 的 `build`、`test`、`lint`、`vuln`、`tools`、`examples` 六个 job；`.github/workflows/nightly.yml` 的 `cluster`、`wan`、`soak` 三个 job。不要为了让 PR 变绿而跳过/削弱 job、测试或预算。
- 测试用进程内 `nats-server`（`internal/natstest`，随机 loopback 端口），默认套件不依赖外部 `nats-server`；重量级用例以环境变量门控（`CONNECTNATS_WAN`、`CONNECTNATS_REQUIRE_CLUSTER`、`CONNECTNATS_SOAK_DURATION`），跳过不等于通过，验证说明必须写明实际执行了哪些。
- 报告实际跑过的步骤与结果；未运行就写“未运行”，不要暗示全绿。
- 修改决策/流程/目录/门禁后，同步更新 `AGENTS.md`、`skills/connectnats/SKILL.md` 与对应文档；新增文档需要更新 [`docs/README.md`](docs/README.md) 索引。

## 硬规则（违反即缺陷）

- **线协议 v1 冻结**：一元是 procedure subject 上的一条请求 + 调用方 `respInbox` 上的一条响应；流式 `open` 走 procedure subject（参与 queue group），之后所有帧走该 RPC 专属的 `reqInbox`/`respInbox`（ADR-001）；流式先显式 `ready` 再收帧；`end` 载荷复用 connect end-stream JSON（ADR-006、ADR-017）；v1 不实现 chunk 帧、JetStream、goaway/连接级 drain（ADR-008、ADR-016、ADR-020）。
- **一个服务一个订阅 + 池化**：`Mount` 按 service 安装一条 queue-group 方法订阅；客户端响应 inbox 与服务端请求 inbox 池化（ADR-003、ADR-028、ADR-029）。订阅足迹不能随并发增长；`SubscriptionCount()` 必须回到基线。
- **API 与默认值冻结**：1.x 不改变 Go API 与选项默认值（`WithWindow(16)`、`WithReadBuffer(1024)`、`WithReadMaxBytes(4 MiB)`、`WithHeaderMaxBytes(64 KiB)`、`WithCompressMinBytes(1024)`、`WithKeepalive(30s, 90s)`、`WithMaxConcurrentCalls(1024)`、subject 前缀 `connect.rpc`、inbox 前缀 `_INBOX`、queue group `connectnats`）。`0` 值语义逐项不同，改选项前先读 `README.md` 的「`0` 值语义」与 ADR-044。
- **流控与保活语义**：credit 以消息条数计、可挂载到任意出站帧、从任意入站帧解析（ADR-004、ADR-005、ADR-026）；credit 只在发布成功后记账（ADR-037）；keepalive 的 `timeout ≥ 2×interval`（ADR-034）；窗口、credit 与保活的改动必须保持两端对偶并补协议级测试。
- **资源上界与清理**：每条流最多 1 个 reader + 1 个 handler goroutine，保活由共享循环承担（ADR-012）；所有 goroutine、订阅、路由、keepalive 条目必须在 `Close`/`Shutdown`/异常退出时释放（ADR-095：`serverStream.run()` 无条件清理）。handler 不返回时库只能做可观测边界，不强删路由（ADR-032）；`Shutdown` 到期返回 ctx 错误并记录残留。
- **状态机与锁边界**：`clientStream`/`serverStream` 的状态字段由各自 `mu` 保护，遵守 `docs/state-invariants.md` 的 CI/SI 不变量与 `lock_scope_test.go` 的锁边界；不要在持锁时调用用户回调或引入新的锁内网络 I/O。路由表是普通 map + 锁（`routesMu`、ADR-068），不是 `sync.Map`。
- **错误与 panic 边界**：库对外只返回 `*connect.Error`，内部错误用 `fmt.Errorf("...: %w")` 包装后映射；handler 错误经 `scrubHandlerError` 口径（普通 error → `Unknown` 且不带原文，panic → 固定 `Internal` / `"panic in server"`，不泄露 panic 值与栈，ADR-010）。运行期指标回调 panic 被隔离并留痕；客户端构造期 `StreamStarted` panic 在释放路由与名额后原样重抛；日志 `slog.Handler` panic 在库边界隔离（ADR-038、ADR-095）。
- **硬限制不兜底**：`max_payload` 与 `WithReadMaxBytes` 决定有效接收上限（默认 4 MiB 常被 NATS 默认 1 MiB 截断）；入站窗口/超时取实现上限（`Connect-Window` ≤ 2147483647、`Connect-Timeout-Ms` ≤ 9223372036854）；`WithWindow(0)` 必须配 `WithStreamMaxBytes`；一元无保活；不返回的 handler 永久占用并发名额直至返回。修改这些边界前先读 `README.md`「硬限制」与 ADR-044。
- **at-most-once**：core NATS 不重传，序号缺口与慢消费者丢帧报告 `DataLoss`（ADR-011）；库不自动重试，也不提供「可安全重试」信号。需要 at-least-once 由使用方用 JetStream 或幂等键解决。
- **可观测性 opt-in**：库默认不打印日志；仅 `WithLogger`/`WithMetrics` 开启；`WithMicroDiscovery` 默认关闭，只实现 `$SRV.PING/INFO/STATS` 发现与统计适配器（`io.nats.micro.v1`），不是 `micro.AddService`，不改变线协议（见 [`docs/micro-adapter.md`](docs/micro-adapter.md)）；类型化 `StreamMetrics` 计数与 `StreamStarted`/`StreamEnded` 一一对应，不能破坏 `StreamTracker`。
- **安全边界**：NATS 账号、ACL、TLS 由部署负责；本库没有调用方身份，`Connect-Req-*` 可伪造，取消不绑定调用者；不把驱动/上游原文或凭据写进错误与日志；fuzz 输入、坏帧与恶意 credit 必须有界处理。漏洞报告走私密渠道 [`SECURITY.md`](SECURITY.md)，不要公开可利用细节。
- **测试用进程内 NATS**：新测试用 `internal/natstest`（随机端口、`NoReconnect` 默认、`t.Cleanup` 关闭）；需要重连/重启语义的用例自行建连。不要引入对本地 `nats-server` 二进制的默认依赖；不要用 `time.Sleep` 轮询，用 `eventually`/通道同步；并发改动跑 `-race`。测试文件不按主题合并（ADR-066）。
- **文档与 ADR**：`docs/decisions.md` 是唯一只追加账本；新 ADR 追加在末尾，标题 `## ADR-NNN 标题`，编号唯一连续递增，不重排不复用；头部状态范围 `ADR-001 ~ ADR-NNN` 必须与最后标题一致；全仓库 `.go`/`.md` 的 `ADR-NNN` 引用都必须有定义；同步更新 `docs/decisions/README.md` 的索引。不重写旧 ADR 原文，用修订/Supersedes 注记表达取代关系（规范见 [`docs/decisions/README.md`](docs/decisions/README.md)）。
- **Go 版本策略**：`go` 行是下游最低版本（根与 `example/` 为 `1.27.0`，`tools/` 为 `1.26.0`），`toolchain` 固定开发/CI/证据的补丁版本 `go1.27.5`（ADR-087）；不要随意把补丁号写进 `go` 行或降低 `toolchain`。CI 的 `vuln` job 三次扫描统一显式指定 Go 1.27.5（ADR-088）。
- **发布与证据**：发布门禁见 [`docs/v1.0-release-checklist.md`](docs/v1.0-release-checklist.md)；冻结提交指向被证据记录的树，锚点文档提交落在 tag 之后（ADR-049）。证据由作者本地 `trustlab` 生成、按需提供，不随仓库分发；`docs/README.md` 已说明纯文档提交也会改变源码锚点。未实际运行的验证（route/leaf 跨主机、跨机器 WAN、网络分区等）不得写成已验证。

## 目录布局

| 路径 | 放什么 |
|---|---|
| `connectnats.go`、`transport.go` | 选项/默认值/校验、`NewTransport`、`Transport.Close`/`Shutdown`、客户端响应池与分发 |
| `server.go`、`server_dispatch.go`、`unary_server.go`、`server_stream.go` | `Mount`、`Service`、方法订阅、并发名额、一元/帧式服务端与终止 |
| `client_stream.go`、`unary_client.go`、`unary.go` | 客户端帧式流、一元调用、open/ready/cancel、reader 与清理 |
| `wire.go`、`header.go`、`metadata.go`、`subject.go`、`status.go`、`flow.go`、`frame_queue.go`、`compression.go`、`envelope.go` | 线协议帧与 header、元数据、subject 校验、end-stream 状态载荷、credit/序号/预算、压缩与请求编码 |
| `keepalive.go`、`message.go`、`errors.go`、`panic.go`、`metrics.go`、`log.go`、`observability.go`、`micro.go`、`micro_server.go`、`tracker.go`、`stall.go`、`semaphore.go`、`token.go` | 共享保活堆、消息编解码与池、错误清洗、panic 边界、指标/日志、`$SRV` micro 适配器、`StreamTracker`、发送阻塞与并发限制 |
| `internal/natstest/` | 进程内 NATS server、随机端口、loopback 故障代理与泄漏登记 |
| `internal/testgate/` | 测试结束时的堆与（Linux）fd 基线检查 |
| `tools/` | 独立模块 `connectnats-vet`：`go vet -vettool` 的 `connectnatsstreamclose`、`connectnatsunaryctx`、`connectnatshandlerctx` 规则 |
| `example/` | 独立模块：`PingService` 四种 RPC 的 server/client/loadgen/otel 示例，`replace` 指回仓库根 |
| `docs/` | `design.md`、`protocol.md`、`stream-lifecycle.md`、`state-invariants.md`、`production-deployment.md`、`dev-environment.md`、`decisions.md`，以及 `process/`、`architecture/`、`decisions/` 规范 |
| `skills/connectnats/SKILL.md` | 教编码代理在本仓库工作的技能说明 |
| `Taskfile.yml`、`Makefile` | 统一本地命令入口（`task` 为主，`make` 等价兼容） |
| `.github/` | GitHub Actions CI/nightly、Dependabot、Issue/PR 模板 |

## 容易出错的地方

- **`Mount` 的时机**：`Register` 之后 `Mount` 之前完成的方法才会被路由；`Mount` 之后新增方法调用落到 unknown handler（`Unimplemented`）。
- **流式 `open`/`ready` 握手**：服务端先建请求路由再返回 `reqInbox`；客户端在 `ready` 前不发送数据帧。取消落在 opening 阶段时，客户端必须保留 `min(keepaliveInterval, 5s)` 宽限期并在迟到 `ready` 时发 `cancel`（`protocol.md` §10.5）；测试观察窗口短于宽限期会偶发失败，见 `docs/dev-environment.md` §5.1。
- **`Close`/`Shutdown` 语义**：`Transport.Close` 与 `Service.Shutdown` 都是立即中止在飞调用并返回 `Unavailable`/`Canceled` 口径，不排空（ADR-042）；它们不关闭 `*nats.Conn`。`Shutdown(ctx)` 到期返回 ctx 错误并记录残留条目，不返回的 handler 仍然占名额。
- **keepalive 与 deadline**：两侧必须对称；一侧 `WithKeepalive(0,0)` 时另一侧会在 timeout 后判死健康流；`WithKeepalive(30s,31s)` 构造失败。一元没有 keepalive，响应丢失时 `Receive` 只能等 deadline、ctx 取消（ADR-091 自动清理本地资源）或连接关闭（ADR-092 服务端一元随连接永久关闭取消 handler ctx）。
- **指标与 panic**：`StreamStarted`/`StreamEnded` 必须一一对应，`StreamTracker` 用差值断言无泄漏；`StreamMetrics.PublishFailures` 只统计失败的终态发布尝试，最多帧流 3 次 / 一元 1 次（ADR-085、ADR-086）。库内所有 logger 调用必须走 `logWarn`/`logError`，不要在 NATS 回调或流 goroutine 中直接 `logger.Warn/Error`（ADR-095）。
- **`max_payload`**：NATS 默认 1 MiB，库默认 `WithReadMaxBytes(4 MiB)`；实际限额是 `min(WithReadMaxBytes, max_payload)`，配置 `WithLogger` 会在 `NewTransport`/`Mount` 记录一条无法达到配置上限的 WARN。超限错误按 `ResourceExhausted` 映射并在发布路径降级重试一次（ADR-053、ADR-054）。
- **`micro`**：`WithMicroDiscovery` 需要 `version` 非空；服务端 ACL 需 `subscribe: $SRV.>` 与应答发布权限（`_INBOX.>` 或 `allow_responses`）；它按 service token 点换横线生成默认名，可用 `MicroConfig.Services[token].Name` 覆写。`Transport` 忽略该选项。
- **`example/` 与 `tools/` 是嵌套模块**：根目录 `go test ./...`、`go build ./...`、`go vet ./...`、`golangci-lint run` 不会走进它们，必须进入各自目录或使用 `go test ./example/...`（不适用，模块边界会拒绝）；CI 有独立 job。
- **Windows 与换行**：仓库无 `.gitattributes`、`core.autocrlf=true`，检出为 CRLF 属正常；PowerShell 不展开 `*.go` 通配，格式化用 `gofmt -w .` 或 `Get-ChildItem` 循环；中文文档经编辑工具读写，控制台先 `chcp 65001`；`git add` 大量 CRLF 警告可忽略。详见 [`docs/dev-environment.md`](docs/dev-environment.md)。
- **Git 与 PR**：分支 `feat/<slug>`、`fix/<slug>`、`docs/<slug>`、`chore/<slug>`；短分支、Conventional Commits（`feat:`/`fix:`/`docs:`/`chore:`/`refactor:`/`test:`/`perf:`/`build:`）、合并前 rebase；禁止对 `main` 强推；PR 按 [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md) 写目标/验收/设计/验证/风险；S/M/L 风险分级见 `docs/process/workflow.md`；L 级改动（线协议/API/默认值、鉴权与安全边界、状态机/资源生命周期、发布与 Go 版本策略）必须人工评审。

## 约定

- **代码风格**：所有 `.go` 文件保留 Apache 2.0 文件头；Go 用 `gofmt`（`gci` 管 import 分组）；提交前只格式化改过的文件，不顺手重排全仓；导出标识符必须有 doc comment，说明流语义与阻塞条件；代码注释英文，文档中文（与所在文件一致）。
- **错误处理**：返回 `*connect.Error`；内部错误 `fmt.Errorf("...: %w")` 包装后映射为合适 code；不要在库内吞错或把内部原文发给对端；日志只在 `WithLogger` 开启时记录协议异常、handler panic 与关停残留。
- **测试**：修 bug 先写失败测试；单元测试不依赖外部服务；需要真实依赖/慢速的用例显式门控并在验证说明注明；新增导出 API 同时补 Godoc 示例或测试；状态字段新增时同步 `invariants_test.go` 与 `docs/state-invariants.md`（写不了等式就在「刻意不成立」说明理由）。
- **决策**：在两种行为间做选择、改变 API/默认值/协议/资源边界/门禁/流程约定时，按 [`docs/decisions/README.md`](docs/decisions/README.md) 在 `docs/decisions.md` 追加下一条 ADR，更新头部状态范围与索引；不重写旧决策原文，用修订/Supersedes 注记表达取代关系。
- **文档同步**：改架构/选型同步 `docs/architecture/tech-stack.md`；改流程同步 `docs/process/workflow.md`；改门禁/目录同步 `AGENTS.md` 与 `skills/connectnats/SKILL.md`；改协议/行为同步 `docs/protocol.md`、`docs/design.md` 与 `CHANGELOG.md`；新文档更新 `docs/README.md`。
- **不确定时先查源码、`docs/protocol.md`、ADR 与测试**，不要用其他 RPC 项目或 `connecthttp` 的经验猜接口。
