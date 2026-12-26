## 目标与验收标准（默认即规格）

<!-- 这次改什么、为什么、完成后如何验证 -->

- 目标：
- 验收标准：
  - [ ]

## 关联 Issue（可选）

Closes #

## 变更摘要

<!-- 改了什么、为什么；对应路线图/ADR 编号（必须是 docs/decisions.md 中已定义的编号） -->

## 设计说明

<!-- 按 docs/process/workflow.md §3.2 定量：S 0–2 句；M 约 250–500 字、0–1 图；L 约 600–1200 字、1–2 图。
     有 Issue 的 M/L 级须先经人工确认设计；PR 中链接 Issue 设计并写与设计的偏差，不重复粘贴全文。 -->

## 验证

<!-- 实际跑过的命令、结果、是否运行真实依赖/集群/WAN；未运行明确写“未运行” -->

- [ ] `task check` / `make check` 通过（fmt-check、文档一致性、分配预算、vet 含 386、lint、全量测试）
- [ ] 涉及并发/生命周期/协议时 `task race` 通过（Linux/WSL 验收）
- [ ] 涉及 `tools/` 或 `example/` 时 `task tools` / `task examples` 通过（含 connectnats-vet）
- [ ] 涉及依赖或 Go 版本时 `task vuln` 在 Go 1.27.5 下通过
- [ ] 已按 S/M/L 级别完成设计说明并与实现一致
- [ ] L 级改动已获人工确认（未确认不合并）
- [ ] 协议/API/默认值/资源边界或可观测性行为有变化时已更新文档、`docs/decisions.md` 与 `CHANGELOG.md`
- [ ] 未提交密钥、`.env`、个人配置、本地 evidence 或构建产物

## 风险与回滚

<!-- 风险、兼容性（线协议 v1 / Go API / 选项默认值）、回滚方式 -->

## 评审备注

<!-- 希望评审者重点看的地方 -->
