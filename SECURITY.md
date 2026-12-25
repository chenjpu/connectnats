# 安全策略

`connectnats` 是 connect-go v2 的 NATS 传输实现。安全边界以 NATS 账号与 ACL 为准；本库不替代 NATS 自身的鉴权、TLS 与账号体系。

## 支持范围

`v1.1.0` 已于 2026-12-25 发布（`v1.0.0` 于 2026-12-10 发布，1.0.x 以 `v1.0.3` 收尾）。安全修复只进入最新 minor 线（当前为 **1.1.x**），不承诺为 1.0.x 或更早分支回补；`main` 上的最新提交始终是可以报告问题的对象。

## 报告漏洞

请不要在公开 issue 里贴可利用细节。用以下任一私密渠道：

- GitHub Security Advisories：仓库 **Security → Report a vulnerability**；
- 邮件：`chenjpu@gmail.com`，标题前缀 `[connectnats security]`。

请附：受影响提交/版本、Go 版本、`nats-server -v`、最小复现、影响判断（保密性/完整性/可用性）。我们会在 3 个工作日内确认收到，并在确认后给出处理计划；修复完成前不公开细节。没有漏洞赏金计划。

## 已知边界（不是漏洞）

- **没有调用方身份**：`Connect-Req-*` 等身份 header 可由任何能发布到方法 subject 的客户端伪造，不能用于授权。
- **取消不绑定调用者**：能看到请求 `Reply` 或 cancel subject 的人就能取消该调用；边界由 ACL 决定。
- **at-most-once**：core NATS 不重传，`DataLoss` 只表示消息缺失，不表示业务未执行。
- **资源上界靠部署**：不返回的 handler、逐次抬高 `Connect-Consumed` 的对端、无限窗口 + 不消费的客户端，都需要 `WithMaxConcurrentCalls` / `WithMaxCallDuration` / `WithStreamMaxBytes` 等显式配置兜底。
- **响应元数据可被单侧推高**：`WithHeaderMaxBytes` 同时约束 `Connect-Res-*` 的累计大小，`0` 表示不限；对端可以在首个消息之前一直发 `headers` 帧，未设上限时 `CallInfo.ResponseHeader` 的规模只受调用时长约束。
- **单条协议错误日志有截断，但不做限流**：每个字段封顶（256 字节 / `error` 1 KiB），但持续发送坏帧仍会持续产生 WARN 记录，速率控制属于部署侧日志策略。

完整清单见 [`README.md`](README.md) 的「硬限制」「已知限制与非目标」与 [`docs/production-deployment.md`](docs/production-deployment.md)。

## 供应链

- GitHub Actions 固定到提交 SHA（`.github/workflows/`），由 Dependabot 每周提更新 PR。
- Go 依赖由 `go.sum` 固定；`govulncheck` 在 CI 的 `vuln` job 与本地门禁中运行。
- Go 版本策略见 ADR-087：`go` 行只声明最低支持版本（按 n-1 规范取最新稳定次版本的前一个次版本，依赖要求更高时取较高值；当前根与 `example/` 为 `go 1.27.0`，`tools/` 为 `go 1.26.0`），`toolchain` 行固定开发、CI 与证据验证的补丁版本（`go1.27.5`）；标准库安全修复通过 `toolchain`、文档提示与 `govulncheck` 门禁落实，不写入 `go` 行强制下游。下游可用 1.27.0–1.27.4 编译，但这些补丁带 GO-2026-7037/7038/7039/7049/7051/7052，`govulncheck` 会判失败，**强烈建议使用 Go 1.27.5+**。
- nightly 的 `nats:2` 仍是浮动 major tag；固定镜像 digest 需要访问镜像仓库，登记为发布清单的已知问题。
